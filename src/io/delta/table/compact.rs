//! Compaction of a Delta table. The table's holder takes the live files from its newest checkpoint, rewrites each
//! group of a partition's small files (`compact::rewrites`) into one file without the rows their deletion vectors
//! delete, and commits it in place of the group, as data the table already had (`dataChange` false). A row keeps its
//! row id and commit version where the table tracks rows: the new file holds them in the table's materialized columns.
//! Before each commit the log is read since the checkpoint, and a group another writer removed or gave a deletion
//! vector meanwhile is left as it is; the file written for it is an orphan file, which the sweep removes.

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
use crate::io::compact::{self, By, Failed, Inherited, Input};
use crate::io::delta::checkpoint::{self, to_json};
use crate::io::delta::log::{Action, DeletionVector, DomainMetadata, FileAction, commit_name, each_since, line};
use crate::io::files::{DataFile, MAX_CONFLICT_RETRIES, Partition, Upload};
use crate::io::objects;
use crate::io::parquet::{FileWriter, WriteOptions};
use crate::io::table::{self, Chore};
use crate::memory_bank::Claim;

/// What the destination writes the table's files with, which its rewrites take too.
#[derive(Clone)]
pub(super) struct Rewrites {
    pub(super) options: WriteOptions,
    /// The files' size where the table sets no `delta.targetFileSize`.
    pub(super) file_bytes: usize,
}

/// A live data file, as the checkpoint's add action has it.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Live {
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
    /// Rewrites the table's small files as `chore` says, from the live files of its newest checkpoint that no commit
    /// since has changed, each group in a commit of its own, starting none after `until`. Gives how many groups were
    /// rewritten.
    pub(super) fn compact(&mut self, chore: Chore, until: Instant) -> Result<usize, String> {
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
        let mut changed = HashSet::new();
        each_since(&self.log, &self.snapshot, |action, _| {
            changed.insert(path_of(action).to_string());
            Ok(())
        })?;
        let mut small = Vec::new();
        for file in &checkpoint.files {
            let path = self.log.path(&file.name)?;
            table::for_each_batch(self.log.objects(), &path, file.size, Some(&["add"]), |batch| {
                let Some(adds) = batch.column_by_name("add") else {
                    return Ok(());
                };
                for row in (0..adds.len()).filter(|&row| adds.is_valid(row)) {
                    let add = to_json(adds, row)?;
                    let live: Live = serde_json::from_value(add.clone())
                        .map_err(|e| format!("an add action of a checkpoint: {e}"))?;
                    if !changed.contains(&live.path) {
                        small.push((live.partition_values.clone(), live.size, (live, add)));
                    }
                }
                Ok(())
            })?;
        }
        let groups = compact::rewrites(small, target, chore);
        let (mut rewritten, mut claim) = (0, None);
        for group in groups {
            if Instant::now() >= until {
                break;
            }
            // Refused room, the rewrite starts again once its claim holds what it needed (`memory_bank`, rule 5).
            loop {
                match self.rewrite(&group, &options, claim.as_mut()) {
                    Ok(landed) => {
                        rewritten += usize::from(landed);
                        break;
                    }
                    Err(Failed::NoRoom { need }) => {
                        let account = self.log.objects().memory.clone();
                        account.wait_blocking(&mut claim, need).map_err(|e| e.to_string())?;
                    }
                    Err(Failed::Other(why)) => return Err(why),
                }
            }
        }
        Ok(rewritten)
    }

    /// Rewrites `group`, each file with its add action, into one file, and commits it in their place. Gives whether
    /// the commit landed: false when another writer changed one of the files first.
    fn rewrite(
        &mut self,
        group: &[(Live, Value)],
        options: &WriteOptions,
        claim: Option<&mut Claim>,
    ) -> Result<bool, Failed> {
        let objects = self.log.objects().clone();
        let (row_id, row_version) = self.materialized();
        let mut inputs = Vec::new();
        let mut fields: Vec<Field> = Vec::new();
        for (live, _) in group {
            let path = checkpoint::object(&self.root, &live.path)?;
            let mut held = objects.memory.grant();
            let footer = table::footer(&objects, &path, live.size, &mut held)?;
            let arrow = parquet_to_arrow_schema(footer.file_metadata().schema_descr(), None)
                .map_err(|e| format!("{path} is no Parquet file this writer reads: {e}"))?;
            // A later file's column wins: a column only widens.
            for field in arrow.fields() {
                match fields.iter().position(|f| f.name() == field.name()) {
                    Some(at) => fields[at] = field.as_ref().clone(),
                    None => fields.push(field.as_ref().clone()),
                }
            }
            let deleted = match &live.deletion_vector {
                Some(dv) => checkpoint::deleted_rows(&self.log, &self.root, dv)?,
                None => RoaringTreemap::new(),
            };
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
        let first = inputs[0].path.as_ref();
        let key = match first.rsplit_once('/') {
            Some((folder, _)) => format!("{folder}/{}.parquet", objects::object_id()),
            None => format!("{}.parquet", objects::object_id()),
        };
        let upload = Upload::new(
            objects.store.clone(),
            objects.runtime.clone(),
            objects.stall_after,
            1,
            Default::default(),
            self.log.subject(),
            &key,
        )?;
        let writer = FileWriter::of_table(schema.clone(), options, &[]);
        let output = compact::Output { writer, upload };
        let written = compact::rewrite(&objects, &inputs, &schema, By::Name, |_| Ok(None), output, claim)?;
        let values = &group[0].0.partition_values;
        let file = DataFile {
            path: key,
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
        };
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
            if self.commit_rewrite(group, &file)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Commits `file` in place of the files of `group`, at the version after the table's. Gives whether the commit
    /// landed: false when another writer's commit took that version.
    fn commit_rewrite(&mut self, group: &[(Live, Value)], file: &DataFile) -> Result<bool, String> {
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

    /// The table's materialized row id and row commit version columns, by physical name, where it tracks rows.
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
