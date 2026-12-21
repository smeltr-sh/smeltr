//! Compaction of a Delta table. The table's assigned worker takes the live files from its newest checkpoint, rewrites
//! each group of a partition's small files (`compact::rewrites`) into one file without the rows their deletion vectors
//! delete, and commits it in place of the group, as data the table already had (`dataChange` false). A row keeps its
//! row id and commit version when the table tracks rows: the new file holds them in the table's materialized columns.
//! Before each commit the log is read since the checkpoint, and a group another writer removed or gave a deletion
//! vector meanwhile is left as it is; the file written for it is an orphan file, which orphan-file removal deletes.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::Array;
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use parquet::arrow::parquet_to_arrow_schema;
use roaring::RoaringTreemap;
use serde_json::{Value, json};

use super::{DeltaCommitter, high_water_mark, size_bytes};
use crate::core::time::now_millis;
use crate::io::compact::{self, By, Inherited, Input};
use crate::io::delta::checkpoint::{self, to_json};
use crate::io::delta::log::{
    Action, Checkpoint, DeletionVector, DomainMetadata, FileAction, commit_name, each_since, line,
};
use crate::io::files::{DataFile, MAX_CONFLICT_RETRIES, Partition};
use crate::io::parquet::{FileWriter, WriteOptions};
use crate::io::table::{self, Maintenance};
use crate::memory_bank::MemoryGrant;

/// The options the destination writes the table's files with, which its rewrites use too.
#[derive(Clone)]
pub(super) struct Rewrites {
    pub(super) options: WriteOptions,
    /// The files' size when the table sets no `delta.targetFileSize`.
    pub(super) file_bytes: usize,
}

/// Merges `field` into `fields`. A struct keeps every field either has, at any depth, because a writer may have added a
/// field since one of the files was written. Of any other two types, the wider wins. A table's column types only
/// widen, so the wider is the table's. A writer that opened the table earlier may still add files of the narrower type.
fn merge(fields: &mut Vec<Field>, field: &Field) {
    let Some(at) = fields.iter().position(|f| f.name() == field.name()) else {
        return fields.push(field.clone());
    };
    let data_type = match (fields[at].data_type(), field.data_type()) {
        (Arrow::Struct(old), Arrow::Struct(new)) => {
            let mut merged: Vec<Field> = old.iter().map(|f| f.as_ref().clone()).collect();
            new.iter().for_each(|f| merge(&mut merged, f));
            Arrow::Struct(merged.into())
        }
        (Arrow::List(old), Arrow::List(new)) => {
            let mut merged = vec![old.as_ref().clone()];
            merge(&mut merged, new);
            Arrow::List(Arc::new(merged.remove(0)))
        }
        (Arrow::Map(old, _), Arrow::Map(new, sorted)) => {
            let mut merged = vec![old.as_ref().clone()];
            let named = Arrow::Struct(compact::named_as(new, old));
            merge(
                &mut merged,
                &new.as_ref().clone().with_name(old.name()).with_data_type(named),
            );
            Arrow::Map(Arc::new(merged.remove(0)), *sorted)
        }
        (Arrow::Decimal128(p, s), Arrow::Decimal128(q, t)) if p >= q && s >= t => fields[at].data_type().clone(),
        (old, new) if old.primitive_width() > new.primitive_width() => old.clone(),
        (_, new) => new.clone(),
    };
    fields[at] = field.clone().with_data_type(data_type);
}

/// The live files compaction may rewrite, and the grant that holds them.
pub(super) struct LiveFiles {
    /// Each file's add action, as the checkpoint has it.
    pub(super) files: Vec<(Live, Value)>,
    pub(super) held: MemoryGrant,
}

/// A live data file, as the checkpoint's add action has it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Live {
    path: String,
    #[serde(default)]
    partition_values: BTreeMap<String, Option<String>>,
    size: u64,
    #[serde(default)]
    deletion_vector: Option<DeletionVector>,
    #[serde(default)]
    base_row_id: Option<i64>,
    #[serde(default)]
    default_row_commit_version: Option<i64>,
}

impl DeltaCommitter {
    /// Rewrites the table's small files as `maintenance` says, from the live files of its newest checkpoint that no
    /// commit since has changed, each group in a commit of its own, starting none after `until`. Gives how many groups
    /// were rewritten. When a group fails, tries every other group, then gives the first failure as Err.
    pub(super) fn compact(&mut self, maintenance: Maintenance, until: Instant) -> Result<usize, String> {
        let Some(Rewrites { options, file_bytes }) = &self.rewrites else {
            return Ok(0);
        };
        let Some(checkpoint) = &self.snapshot.checkpoint else {
            return Ok(0);
        };
        if self.unfit.is_some() {
            return Ok(0);
        }
        let options = options.clone();
        let target = (self.snapshot.metadata.property("delta.targetFileSize"))
            .and_then(size_bytes)
            .unwrap_or(*file_bytes) as u64;
        let LiveFiles { files, held } = self.live_files(checkpoint)?;
        let files = (files.into_iter()).map(|(live, add)| (live.partition_values.clone(), live.size, (live, add)));
        let groups = compact::rewrites(files, target, maintenance);
        let (mut rewritten, mut failed) = (0, None);
        for group in groups {
            if Instant::now() >= until {
                break;
            }
            match self.rewrite(&group, &options) {
                Ok(committed) => rewritten += usize::from(committed),
                // A group that fails does not stop the others.
                Err(why) => failed = failed.or(Some(why)),
            }
        }
        // The live files are given back only once every group is rewritten or skipped.
        drop(held);
        failed.map_or(Ok(rewritten), Err)
    }

    /// The live files of `checkpoint` that no commit since has changed.
    pub(super) fn live_files(&self, checkpoint: &Checkpoint) -> Result<LiveFiles, String> {
        let mut changed = HashSet::new();
        each_since(&self.log, &self.snapshot, |action, _| {
            changed.insert(path_of(action).to_string());
            Ok(())
        })?;
        let mut files = Vec::new();
        let mut held = self.log.grant();
        checkpoint::for_each_file_batch(&self.log, checkpoint, |batch| {
            let Some(adds) = batch.column_by_name("add") else {
                return Ok(());
            };
            for row in (0..adds.len()).filter(|&row| adds.is_valid(row)) {
                let add = to_json(adds, row)?;
                let live: Live =
                    serde_json::from_value(add.clone()).map_err(|e| format!("an add action of a checkpoint: {e}"))?;
                if !changed.contains(&live.path) {
                    // The add's JSON text stands in for the size of its parsed copy, which is not measured.
                    let bytes = add.to_string().len() + size_of::<Live>();
                    self.log.objects().grow(&mut held, bytes)?;
                    files.push((live, add));
                }
            }
            Ok(())
        })?;
        Ok(LiveFiles { files, held })
    }

    /// Rewrites `group`, each file with its add action, into one file, and commits it in their place. Gives whether
    /// the commit succeeded: false when another writer changed one of the files first.
    fn rewrite(&mut self, group: &[(Live, Value)], options: &WriteOptions) -> Result<bool, String> {
        let objects = self.log.objects().clone();
        let (row_id, row_version) = self.materialized();
        let mut inputs = Vec::new();
        let mut schemas = Vec::new();
        // Holds the group's deletion vectors until the group is rewritten.
        let mut vectors_held = objects.memory.grant();
        for (live, _) in group {
            let path = checkpoint::object(&self.root, &live.path)?;
            let mut held = objects.memory.grant();
            let footer = table::footer(&objects, &path, live.size, &mut held)?;
            let arrow = parquet_to_arrow_schema(footer.file_metadata().schema_descr(), None)
                .map_err(|e| format!("{path} is no Parquet file this writer reads: {e}"))?;
            schemas.push(arrow);
            let deleted = match &live.deletion_vector {
                Some(dv) => checkpoint::deleted_rows(&self.log, &self.root, dv)?,
                None => RoaringTreemap::new(),
            };
            objects.grow(&mut vectors_held, deleted.serialized_size())?;
            inputs.push((
                Input {
                    path,
                    size: live.size,
                    deleted,
                    inherited: Vec::new(),
                },
                live,
            ));
        }
        let mut fields: Vec<Field> = Vec::new();
        for field in schemas.iter().flat_map(|arrow| arrow.fields()) {
            merge(&mut fields, field);
        }
        // The table's columns, in its order, as the files hold them: a column the table dropped is left out.
        let physical: Vec<&str> = self.schema.fields.iter().map(|f| f.physical_name()).collect();
        fields.retain(|f| {
            physical.contains(&f.name().as_str()) || [&row_id, &row_version].contains(&&Some(f.name().clone()))
        });
        fields.sort_by_key(|f| physical.iter().position(|p| p == f.name()).unwrap_or(usize::MAX));
        for name in [&row_id, &row_version].into_iter().flatten() {
            if !fields.iter().any(|f| f.name() == name) {
                fields.push(Field::new(name, Arrow::Int64, true));
            }
        }
        let schema = Arc::new(ArrowSchema::new(fields));
        let at = |name: &Option<String>| name.as_ref().and_then(|n| schema.index_of(n).ok());
        let (id_at, version_at) = (at(&row_id), at(&row_version));
        let inputs: Vec<Input> = inputs
            .into_iter()
            .map(|(mut input, live)| {
                if let Some((column, base)) = id_at.zip(live.base_row_id) {
                    input.inherited.push(Inherited {
                        column,
                        base,
                        by_position: true,
                    });
                }
                if let Some((column, base)) = version_at.zip(live.default_row_commit_version) {
                    input.inherited.push(Inherited {
                        column,
                        base,
                        by_position: false,
                    });
                }
                input
            })
            .collect();
        let writer = FileWriter::of_table(schema.clone(), options, &[]);
        let written = compact::rewrite(
            &objects,
            &inputs,
            &schema,
            &By::Name,
            |_, _| Ok(None),
            writer,
            self.log.subject(),
        )?;
        let values = &group[0].0.partition_values;
        // A group whose rows were all deleted is replaced by no file.
        let file = (written.rows > 0).then(|| DataFile {
            path: written.key,
            partition: Partition {
                table: None,
                part: 0,
                path: Vec::new(),
                values: (values.iter())
                    .map(|(k, v)| (k.clone(), v.clone().unwrap_or_default()))
                    .collect(),
            },
            size_bytes: written.size,
            record_count: written.rows,
            metadata: Some(Arc::new(written.metadata)),
        });
        let paths: Vec<&str> = group.iter().map(|(live, _)| live.path.as_str()).collect();
        for _ in 0..=MAX_CONFLICT_RETRIES {
            self.advance()?;
            let mut touched = false;
            each_since(&self.log, &self.snapshot, |action, _| {
                touched |= paths.contains(&path_of(action));
                Ok(())
            })?;
            if touched || self.unfit.is_some() {
                return Ok(false);
            }
            if self.commit_rewrite(group, file.as_ref())? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Commits `file`, or no file when it is None, in place of the files of `group`, at the version after the table's.
    /// Gives whether the commit succeeded: false when another writer's commit took that version.
    fn commit_rewrite(&mut self, group: &[(Live, Value)], file: Option<&DataFile>) -> Result<bool, String> {
        let now = now_millis();
        let version = self.snapshot.version + 1;
        let mut lines = vec![line("commitInfo", &self.snapshot.commit_info(now, "OPTIMIZE"))];
        for (_, add) in group {
            let mut remove = json!({"deletionTimestamp": now, "dataChange": false, "extendedFileMetadata": true});
            for key in [
                "path",
                "partitionValues",
                "size",
                "deletionVector",
                "baseRowId",
                "defaultRowCommitVersion",
            ] {
                if let Some(value) = add.get(key) {
                    remove[key] = value.clone();
                }
            }
            lines.push(line("remove", &remove));
        }
        if let Some(file) = file {
            let mut add = self.add(file, now)?;
            add["dataChange"] = json!(false);
            if let Some(high) = high_water_mark(&self.snapshot)? {
                let high = high + file.record_count as i64;
                add["baseRowId"] = json!(high - file.record_count as i64 + 1);
                add["defaultRowCommitVersion"] = json!(version);
                lines.push(line("add", &add));
                let domain = DomainMetadata {
                    domain: super::ROW_TRACKING.into(),
                    configuration: json!({"rowIdHighWaterMark": high}).to_string(),
                    removed: false,
                };
                lines.push(line("domainMetadata", &domain));
            } else {
                lines.push(line("add", &add));
            }
        }
        let actions = lines
            .iter()
            .map(|l| Action::parse(l))
            .collect::<Result<Vec<_>, String>>()?;
        if !self.log.create(&commit_name(version), lines.join("\n").into_bytes())? {
            return Ok(false);
        }
        self.snapshot.committed(actions);
        Ok(true)
    }

    /// Returns the table's materialized row id and row commit version columns, by physical name, when it tracks rows.
    fn materialized(&self) -> (Option<String>, Option<String>) {
        let tracked = high_water_mark(&self.snapshot).is_ok_and(|h| h.is_some());
        let named = |key: &str| {
            (self.snapshot.metadata.property(key))
                .filter(|_| tracked)
                .map(str::to_string)
        };
        (
            named("delta.rowTracking.materializedRowIdColumnName"),
            named("delta.rowTracking.materializedRowCommitVersionColumnName"),
        )
    }
}

/// The path of the file `action` adds or removes.
fn path_of(action: &FileAction) -> &str {
    action.key.split('\0').next().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_merge_keeps_the_wider_of_two_types_whichever_comes_first() {
        let map_of = |value: Arrow| {
            let entries = vec![Field::new("key", Arrow::Utf8, false), Field::new("value", value, true)];
            Arrow::Map(
                Arc::new(Field::new("key_value", Arrow::Struct(entries.into()), false)),
                false,
            )
        };
        for (wider, narrower) in [
            (Arrow::Float64, Arrow::Float32),
            (Arrow::Int64, Arrow::Int32),
            (Arrow::Decimal128(12, 2), Arrow::Decimal128(10, 2)),
            (Arrow::Decimal128(12, 3), Arrow::Decimal128(10, 2)),
            (map_of(Arrow::Float64), map_of(Arrow::Float32)),
        ] {
            for order in [[&wider, &narrower], [&narrower, &wider]] {
                let mut fields = Vec::new();
                order
                    .iter()
                    .for_each(|t| merge(&mut fields, &Field::new("v", (*t).clone(), true)));
                assert_eq!(fields[0].data_type(), &wider, "{order:?}");
            }
        }
    }

    #[test]
    fn a_merge_matches_a_maps_key_and_value_by_place_whatever_a_file_names_them() {
        let map = |value: Arrow, names: [&str; 3]| {
            let entries = vec![
                Field::new(names[1], Arrow::Utf8, false),
                Field::new(names[2], value, true),
            ];
            let entries = Field::new(names[0], Arrow::Struct(entries.into()), false);
            Field::new("m", Arrow::Map(Arc::new(entries), false), true)
        };
        let mut fields = Vec::new();
        merge(&mut fields, &map(Arrow::Float64, ["key_value", "key", "value"]));
        merge(&mut fields, &map(Arrow::Float32, ["entries", "keys", "values"]));
        assert_eq!(fields, [map(Arrow::Float64, ["key_value", "key", "value"])]);
    }

    #[test]
    fn a_merge_keeps_each_nested_field_any_file_has_whichever_comes_first() {
        let user = |names: &[&str]| {
            let fields: Vec<Field> = names.iter().map(|n| Field::new(*n, Arrow::Utf8, true)).collect();
            Field::new("user", Arrow::Struct(fields.into()), true)
        };
        let users = |names: &[&str]| {
            Field::new_list(
                "users",
                Field::new_list_field(user(names).data_type().clone(), true),
                true,
            )
        };
        // The first file lacks `email`, and the second lacks `name`.
        let mut fields = Vec::new();
        for file in [
            vec![user(&["name"]), users(&["name"])],
            vec![user(&["email"]), users(&["email"])],
        ] {
            file.iter().for_each(|f| merge(&mut fields, f));
        }
        assert_eq!(fields, [user(&["name", "email"]), users(&["name", "email"])]);
    }
}
