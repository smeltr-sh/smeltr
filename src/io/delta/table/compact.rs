//! Compaction of a Delta table. The table's assigned worker takes the live files from its newest checkpoint, and
//! rewrites each group of a partition's small files (`compact::rewrites`) into one file without the rows their deletion
//! vectors delete. A row keeps its row id and commit version when the table tracks rows: the new file holds them in the
//! table's materialized columns.
//!
//! Groups are committed together, their new files in place of the files they replace, as data the table already had
//! (`dataChange` false). Before each commit the log is read since the checkpoint, and a group another writer removed or
//! gave a deletion vector meanwhile is left as it is; the file written for it is an orphan file, which orphan-file
//! removal deletes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};

use super::{DeltaMaintainer, Fit, add_action, fits, high_water_mark, size_bytes};
use crate::core::time::now_millis;
use crate::io::compact::{self, By, Inherited, Input, Rewrite};
use crate::io::delta::checkpoint;
use crate::io::delta::log::{Action, Checkpoint, DomainMetadata, Live, Snapshot, commit_name, each_since, line};
use crate::io::delta::schema::file_field;
use crate::io::files::{CommitError, DataFile, Partition, Retry};
use crate::io::parquet::FileWriter;
use crate::io::table::{Maintenance, ROW_GROUPS};
use crate::memory_bank::MemoryGrant;

/// The options the destination writes the table's files with, which its rewrites use too.
#[derive(Clone)]
pub(super) struct Rewrites {
    pub(super) options: WriterProperties,
    /// The files' size when the table sets no `delta.targetFileSize`.
    pub(super) file_bytes: usize,
}

/// Files of a group, rewritten and not yet committed.
struct Replacement {
    /// Each with its add action.
    replaced: Vec<(Live, Value)>,
    file: Option<NewFile>,
}

/// The file written in place of a group's files.
struct NewFile {
    add: Value,
    bytes: u64,
    rows: i64,
}

/// The live files compaction may rewrite, and the grant that holds them.
pub(super) struct LiveFiles {
    /// Each file's add action, as the checkpoint has it.
    pub(super) files: Vec<(Live, Value)>,
    pub(super) held: MemoryGrant,
}

impl DeltaMaintainer {
    /// Rewrites the small files of the table `fit` shows as `maintenance` says, from the live files of its newest
    /// checkpoint that no commit since has changed. Commits the groups rewritten each time their new files add up to
    /// the target file size, so a table of many partitions takes few commits. Gives how many groups were rewritten.
    /// When a group fails, tries every other group, then gives the first failure as Err.
    pub(super) fn compact(&self, fit: &mut Fit, maintenance: Maintenance) -> Result<usize, String> {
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
        let groups = compact::rewrites(files, target, maintenance, |_| 2);
        let mut batch: Vec<Replacement> = Vec::new();
        let mut done = Vec::new();
        for group in groups {
            // Another writer may have changed the table into one this writer does not support since the last commit.
            fits(&fit.snapshot)?;
            match self.rewrite(fit, group, options) {
                Ok(replacement) => batch.push(replacement),
                // A group that fails does not stop the others.
                Err(why) => done.push(Err(why)),
            }
            if batch.iter().flat_map(|r| &r.file).map(|f| f.bytes).sum::<u64>() >= target {
                done.push(self.commit(fit, std::mem::take(&mut batch)));
            }
        }
        done.push(self.commit(fit, batch));
        // The live files are given back only once every group is rewritten or skipped.
        drop(held);
        done.into_iter().sum()
    }

    /// The live files of `checkpoint` that no commit since has changed.
    pub(super) fn live_files(&self, fit: &Fit, checkpoint: &Checkpoint) -> Result<LiveFiles, String> {
        let changed = self.changed(fit)?;
        let mut files = Vec::new();
        let mut held = self.log.grant();
        checkpoint::for_each_live(&self.log, checkpoint, |live, add| {
            if !changed.contains(&live.path) {
                // The add's JSON text stands in for the size of its parsed copy, which is not measured.
                let bytes = add.to_string().len() + size_of::<Live>();
                self.log.objects().grow(&mut held, bytes)?;
                files.push((live, add));
            }
            Ok(())
        })?;
        Ok(LiveFiles { files, held })
    }

    /// The path of each file that a commit since the table's newest checkpoint added or removed.
    fn changed(&self, fit: &Fit) -> Result<HashSet<String>, String> {
        let mut changed = HashSet::new();
        each_since(&self.log, &fit.snapshot, |action, _| {
            changed.insert(action.path().to_string());
            Ok(())
        })?;
        Ok(changed)
    }

    /// Rewrites `group`, whose files each come with their add action, into one file.
    fn rewrite(&self, fit: &Fit, group: Vec<(Live, Value)>, options: &WriterProperties) -> Result<Replacement, String> {
        let objects = self.log.objects().clone();
        let (row_id, row_version) = materialized(&fit.snapshot);
        let mut inputs = Vec::new();
        // Holds the group's deletion vectors until the group is rewritten.
        let mut vectors_held = objects.memory.grant();
        for (live, _) in &group {
            let input = checkpoint::input(&self.log, &self.root, live, &mut vectors_held)?;
            inputs.push((input, live));
        }
        // The table's columns, in its order, partition columns too, as the destination's own files hold them. A file
        // another writer wrote may lack a partition column, so that column's value is taken from the log.
        let partitions = &fit.snapshot.metadata.partition_columns;
        let values = &group[0].0.partition_values;
        let mut initial = HashMap::new();
        let mut fields = Vec::new();
        for column in fit.schema.fields.iter() {
            let field = file_field(column)?;
            if partitions.contains(&column.name) {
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
        let writer = FileWriter::of_table(schema.clone(), options, &[], None, ROW_GROUPS);
        let rewrite = Rewrite {
            objects: &objects,
            inputs: &inputs,
            schema: &schema,
            by: &By::Name { initial },
            kept: |_, _: &RecordBatch| Ok(None),
            sorter: None,
            subject: self.log.subject(),
        };
        let written = rewrite.write(writer)?;
        let file = match written.rows {
            // A group whose rows were all deleted is replaced by no file.
            0 => None,
            rows => {
                let file = DataFile {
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
                    record_count: rows,
                    metadata: Some(Arc::new(written.metadata)),
                    sketches: Vec::new(),
                };
                let mut add = add_action(&self.root, &fit.snapshot, &fit.schema, &file, now_millis())?;
                add["dataChange"] = json!(false);
                Some(NewFile {
                    add,
                    bytes: written.size,
                    rows: rows as i64,
                })
            }
        };
        Ok(Replacement { replaced: group, file })
    }

    /// Commits `batch` in one commit, leaving out each replacement whose files another writer changed first. Returns
    /// how many of `batch` were committed.
    fn commit(&self, fit: &mut Fit, mut batch: Vec<Replacement>) -> Result<usize, String> {
        let mut retry = Retry::new(Instant::now(), self.log.stall_after());
        while !batch.is_empty() {
            fit.advance(&self.log)?;
            let changed = self.changed(fit)?;
            batch.retain(|r| r.replaced.iter().all(|(live, _)| !changed.contains(&live.path)));
            if batch.is_empty() || self.commit_together(fit, &batch)? {
                break;
            }
            let Some(wait) = retry.next(&CommitError::Conflict, Instant::now()) else {
                return Ok(0);
            };
            std::thread::sleep(wait);
        }
        Ok(batch.len())
    }

    /// Commits `batch` at the version after the table's. Returns whether the commit succeeded: false when another
    /// writer's commit took that version.
    fn commit_together(&self, fit: &mut Fit, batch: &[Replacement]) -> Result<bool, String> {
        let now = now_millis();
        let version = fit.snapshot.version + 1;
        let mut lines = vec![line("commitInfo", &fit.snapshot.commit_info(now, "OPTIMIZE"))];
        for (_, add) in batch.iter().flat_map(|r| &r.replaced) {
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
        let mut high_water_mark = high_water_mark(&fit.snapshot)?;
        for file in batch.iter().flat_map(|r| &r.file) {
            let mut add = file.add.clone();
            if let Some(high) = &mut high_water_mark {
                add["baseRowId"] = json!(*high + 1);
                add["defaultRowCommitVersion"] = json!(version);
                *high += file.rows;
            }
            lines.push(line("add", &add));
        }
        if let Some(high) = high_water_mark {
            let domain = DomainMetadata {
                domain: super::ROW_TRACKING.into(),
                configuration: json!({"rowIdHighWaterMark": high}).to_string(),
                removed: false,
            };
            lines.push(line("domainMetadata", &domain));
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
pub(crate) fn partition_value(value: Option<&str>, to: &Arrow) -> Result<ArrayRef, String> {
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
