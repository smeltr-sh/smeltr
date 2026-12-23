//! Compaction of a Delta table. The table's assigned worker takes the live files from its newest checkpoint, rewrites
//! each group of a partition's small files (`compact::rewrites`) into one file without the rows their deletion vectors
//! delete, and commits it in place of the group, as data the table already had (`dataChange` false). A row keeps its
//! row id and commit version when the table tracks rows: the new file holds them in the table's materialized columns.
//! Before each commit the log is read since the checkpoint, and a group another writer removed or gave a deletion
//! vector meanwhile is left as it is; the file written for it is an orphan file, which orphan-file removal deletes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use roaring::RoaringTreemap;
use serde_json::{Value, json};

use super::{DeltaMaintainer, Fit, add_action, fits, high_water_mark, size_bytes};
use crate::core::time::now_millis;
use crate::io::compact::{self, By, Inherited, Input};
use crate::io::delta::checkpoint::{self, to_json};
use crate::io::delta::log::{
    Action, Checkpoint, DeletionVector, DomainMetadata, FileAction, Snapshot, commit_name, each_since, line,
};
use crate::io::delta::schema::file_field;
use crate::io::files::{CommitError, DataFile, Partition, Retry};
use crate::io::parquet::{FileWriter, WriteOptions};
use crate::io::table::Maintenance;
use crate::memory_bank::MemoryGrant;

/// The options the destination writes the table's files with, which its rewrites use too.
#[derive(Clone)]
pub(super) struct Rewrites {
    pub(super) options: WriteOptions,
    /// The files' size when the table sets no `delta.targetFileSize`.
    pub(super) file_bytes: usize,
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

impl DeltaMaintainer {
    /// Rewrites the small files of the table `fit` shows as `maintenance` says, from the live files of its newest
    /// checkpoint that no commit since has changed, each group in a commit of its own, starting none after `until`.
    /// Gives how many groups were rewritten. When a group fails, tries every other group, then gives the first failure
    /// as Err.
    pub(super) fn compact(&self, fit: &mut Fit, maintenance: Maintenance, until: Instant) -> Result<usize, String> {
        let Some(Rewrites { options, file_bytes }) = &self.rewrites else {
            return Ok(0);
        };
        let Some(checkpoint) = &fit.snapshot.checkpoint else {
            return Ok(0);
        };
        let target = (fit.snapshot.metadata.property("delta.targetFileSize"))
            .and_then(size_bytes)
            .unwrap_or(*file_bytes) as u64;
        let LiveFiles { files, held } = self.live_files(fit, checkpoint)?;
        let files = (files.into_iter()).map(|(live, add)| (live.partition_values.clone(), live.size, (live, add)));
        let groups = compact::rewrites(files, target, maintenance);
        let (mut rewritten, mut failed) = (0, None);
        for group in groups {
            if Instant::now() >= until {
                break;
            }
            // Another writer may have changed the table into one this writer does not support since the last group.
            fits(&fit.snapshot)?;
            match self.rewrite(fit, &group, options) {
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
    pub(super) fn live_files(&self, fit: &Fit, checkpoint: &Checkpoint) -> Result<LiveFiles, String> {
        let mut changed = HashSet::new();
        each_since(&self.log, &fit.snapshot, |action, _| {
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
    fn rewrite(&self, fit: &mut Fit, group: &[(Live, Value)], options: &WriteOptions) -> Result<bool, String> {
        let objects = self.log.objects().clone();
        let (row_id, row_version) = materialized(&fit.snapshot);
        let mut inputs = Vec::new();
        // Holds the group's deletion vectors until the group is rewritten.
        let mut vectors_held = objects.memory.grant();
        for (live, _) in group {
            let path = checkpoint::object(&self.root, &live.path)?;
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
        // The table's columns, in its order, as its files hold them. A partition column's values are in the log, and
        // in each file too when the table materializes them. A file another writer wrote may not hold them.
        let partitions = &fit.snapshot.metadata.partition_columns;
        let materialized = (fit.snapshot.protocol.writer_features.iter().flatten())
            .any(|f| ["materializePartitionColumns", "icebergCompatV2"].contains(&f.as_str()));
        let values = &group[0].0.partition_values;
        let mut initial = HashMap::new();
        let mut fields = Vec::new();
        for column in fit.schema.fields.iter() {
            let field = file_field(column)?;
            if partitions.contains(&column.name) {
                if !materialized {
                    continue;
                }
                let value = values.get(column.physical_name()).cloned().flatten();
                let parsed = partition_value(value.as_deref(), field.data_type())
                    .map_err(|e| format!("the partition value of {}: {e}", column.name))?;
                initial.insert(column.physical_name().to_string(), parsed);
            }
            fields.push(field);
        }
        for name in [&row_id, &row_version].into_iter().flatten() {
            fields.push(Field::new(name, Arrow::Int64, true));
        }
        // A Parquet file of no columns holds no rows, so the group's rows would be lost.
        if fields.is_empty() {
            return Ok(false);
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
            &By::Name { initial },
            |_, _| Ok(None),
            writer,
            self.log.subject(),
        )?;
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
        let mut retry = Retry::new(Instant::now(), self.log.stall_after());
        loop {
            fit.advance(&self.log)?;
            let mut touched = false;
            each_since(&self.log, &fit.snapshot, |action, _| {
                touched |= paths.contains(&path_of(action));
                Ok(())
            })?;
            if touched {
                return Ok(false);
            }
            if self.commit_rewrite(fit, group, file.as_ref())? {
                return Ok(true);
            }
            let Some(wait) = retry.next(&CommitError::Conflict, Instant::now()) else {
                return Ok(false);
            };
            std::thread::sleep(wait);
        }
    }

    /// Commits `file`, or no file when it is None, in place of the files of `group`, at the version after the table's.
    /// Gives whether the commit succeeded: false when another writer's commit took that version.
    fn commit_rewrite(&self, fit: &mut Fit, group: &[(Live, Value)], file: Option<&DataFile>) -> Result<bool, String> {
        let now = now_millis();
        let version = fit.snapshot.version + 1;
        let mut lines = vec![line("commitInfo", &fit.snapshot.commit_info(now, "OPTIMIZE"))];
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
            let mut add = add_action(&self.root, &fit.snapshot, &fit.schema, file, now)?;
            add["dataChange"] = json!(false);
            if let Some(high) = high_water_mark(&fit.snapshot)? {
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
        fit.snapshot.committed(actions);
        Ok(true)
    }
}

/// Returns the materialized row id and row commit version columns of the table `snapshot` shows, by physical name, when
/// it tracks rows.
fn materialized(snapshot: &Snapshot) -> (Option<String>, Option<String>) {
    let tracked = high_water_mark(snapshot).is_ok_and(|h| h.is_some());
    let named = |key: &str| snapshot.metadata.property(key).filter(|_| tracked).map(str::to_string);
    (
        named("delta.rowTracking.materializedRowIdColumnName"),
        named("delta.rowTracking.materializedRowCommitVersionColumnName"),
    )
}

/// The partition value `value`, as the log writes it, as one row of `to`; an empty value is null
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization). A zoned timestamp's value
/// that names no zone is read as UTC, because the log does not say which zone its writer used. delta-kernel-rs reads it
/// the same way
/// (https://github.com/delta-io/delta-kernel-rs/blob/e3581cf0079cd1353fb68c5b2fb53f974ead40fb/kernel/src/expressions/scalars.rs#L1015).
/// Err when `value` does not parse as the type of `to`.
fn partition_value(value: Option<&str>, to: &Arrow) -> Result<ArrayRef, String> {
    let value = value.filter(|v| !v.is_empty());
    let fails = arrow_cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    let parse = |to: &Arrow| {
        arrow_cast::cast_with_options(&StringArray::from(vec![value]), to, &fails).map_err(|e| e.to_string())
    };
    let Arrow::Timestamp(unit, Some(_)) = to else {
        return parse(to);
    };
    // Arrow reads a time zone it is given by name only with `chrono-tz`: the UTC time is read, then named.
    let utc = parse(&Arrow::Timestamp(*unit, None))?
        .into_data()
        .into_builder()
        .data_type(to.clone());
    Ok(arrow_array::make_array(utc.build().map_err(|e| e.to_string())?))
}

/// The path of the file `action` adds or removes.
fn path_of(action: &FileAction) -> &str {
    action.key.split('\0').next().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::TimestampMicrosecondType;
    use arrow_schema::TimeUnit::Microsecond;

    #[test]
    fn a_partition_value_is_read_as_its_columns_type() {
        let utc = Arrow::Timestamp(Microsecond, Some("UTC".into()));
        let at = partition_value(Some("1970-01-01T00:00:01.5Z"), &utc).unwrap();
        assert_eq!(at.data_type(), &utc);
        assert_eq!(at.as_primitive::<TimestampMicrosecondType>().value(0), 1_500_000);
        let wall = partition_value(Some("1970-01-01 00:00:01"), &Arrow::Timestamp(Microsecond, None)).unwrap();
        assert_eq!(wall.as_primitive::<TimestampMicrosecondType>().value(0), 1_000_000);
        let unzoned = partition_value(Some("1970-01-01 00:00:01"), &utc).unwrap();
        assert_eq!(
            unzoned.as_primitive::<TimestampMicrosecondType>().value(0),
            1_000_000,
            "read as UTC"
        );
        let offset = partition_value(Some("1970-01-01T01:00:01+01:00"), &utc).unwrap();
        assert_eq!(offset.as_primitive::<TimestampMicrosecondType>().value(0), 1_000_000);
        assert!(partition_value(Some(""), &Arrow::Int32).unwrap().is_null(0));
        assert!(partition_value(Some("x"), &Arrow::Int32).is_err());
    }
}
