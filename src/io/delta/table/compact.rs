//! Compaction of a Delta table. Each worker takes the live files it merges (`io::writers`) from the table's newest
//! checkpoint, and rewrites each group of a partition's files (`compact::rewrites`) without the rows their deletion
//! vectors delete. A group becomes one file, or several when one file would pass twice the target file size. A row keeps
//! its row id and commit version when the table tracks rows: the new file has them in the table's materialized columns.
//!
//! In a table with a sort order (`sort`), files tagged with that order are merged, and any others are sorted, in groups
//! of their own. A new file is tagged only when its rows came out in order, so a wrong tag on an input costs the new
//! file its tag, and loses no row.
//!
//! A file that names another clustering provider is left as it is, whatever its size and however many of its rows are
//! deleted: its own engine clusters it again.
//!
//! Groups are committed together, their new files in place of the files they replace, as data the table already had
//! (`dataChange` false). Before each commit, the run reads the commits made since it last read the log. It leaves a
//! group as it is when another writer has removed one of the group's files or given it a deletion vector. The file
//! written for that group is an orphan file, which orphan-file removal deletes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use serde_json::{Value, json};

use super::{
    Added, DeltaMaintainer, Fit, Next, add_action, add_lines, change, clustering_columns, fits, high_water_mark,
    leaves_out_partitions, options, shredding, size_bytes,
};
use crate::core::time::{at_millis, now_millis};
use crate::io::IoError;
use crate::io::compact::{self, By, Group, Inherited, Rewrite, Rewritten, Run};
use crate::io::delta::checkpoint;
use crate::io::delta::log::{Action, Live, Log, Metadata, Protocol, Snapshot, each_from, line};
use crate::io::delta::schema::{StructField, file_field, mapping_mode, reads_changes};
use crate::io::delta::sort;
use crate::io::files::{CommitError, DataFile, Partition, Retry};
use crate::io::parquet::FileWriter;
use crate::io::sort::SortOrder;
use crate::io::sort::curve::{self, Day};
use crate::io::table::{Maintenance, ROW_GROUPS};
use crate::io::writers::merges;
use crate::memory_bank::MemoryGrant;

/// The table properties that name the materialized columns: each row's id, then its commit version.
const MATERIALIZED: [&str; 2] = [
    "delta.rowTracking.materializedRowIdColumnName",
    "delta.rowTracking.materializedRowCommitVersionColumnName",
];

/// Files rewritten and not yet committed, each with its add action.
type Replacement = compact::Replacement<(Live, Value), Added>;

/// The live files compaction may rewrite, the grant that holds them, and the files left out because a commit changed
/// them.
pub(super) struct LiveFiles {
    /// Each file's add action, as the checkpoint has it.
    pub(super) files: Vec<(Live, Value)>,
    pub(super) held: MemoryGrant,
    pub(super) changed: Changed,
}

/// The path of each file that a commit after the table's newest checkpoint added or removed.
pub(super) struct Changed {
    pub(super) paths: HashSet<String>,
    /// The version of the last commit whose files are in `paths`.
    through: i64,
    held: MemoryGrant,
}

impl Changed {
    /// Adds the files of the commits `snapshot` has read since the last call.
    pub(super) fn read(&mut self, log: &Log, snapshot: &Snapshot) -> Result<(), String> {
        each_from(log, snapshot, self.through + 1, |action| {
            let path = action.path();
            if self.paths.insert(path.to_string()) {
                self.held.take_more(path.len() + size_of::<String>())?;
            }
            Ok(())
        })?;
        self.through = snapshot.version;
        Ok(())
    }
}

impl DeltaMaintainer {
    /// Rewrites the files that are due for `maintenance` in the table `fit` shows, from the live files of its newest
    /// checkpoint that no commit since has changed (`compact::run`). Gives how many groups were rewritten.
    pub(super) fn compact(&mut self, fit: &mut Fit, maintenance: Maintenance) -> Result<usize, String> {
        let Some(checkpoint) = &fit.snapshot.checkpoint else {
            return Ok(0);
        };
        let target = (fit.snapshot.metadata.property("delta.targetFileSize"))
            .and_then(size_bytes)
            .unwrap_or(self.config.max_object_bytes) as u64;
        let read_at = checkpoint.version;
        reads_changes(&fit.snapshot.protocol, &fit.schema)?;
        let LiveFiles {
            files,
            held,
            mut changed,
        } = self.live_files(fit, read_at)?;
        let order = sort::order(&fit.snapshot, &fit.schema, self.config.table.name());
        let written = |add: &Value| add["modificationTime"].as_i64();
        files.iter().for_each(|(live, _)| self.writers.saw(&live.path));
        let (caretaker, now) = (self.writers.caretaker_is(&self.writer), SystemTime::now());
        let files = (files.into_iter())
            .map(|(live, add)| (live.partition_values.clone(), live.size, written(&add), (live, add)))
            .filter(|(_, _, written, (live, _))| {
                merges(&self.writer, caretaker, &live.path, written.map(at_millis), now)
            });
        let (writer, writers) = (self.writer.clone(), self.writers.clone());
        let worn = |(live, add): &(Live, Value)| worn(maintenance, add) && writers.drops_deleted(&writer, &live.path);
        let cluster_bytes = compact::cluster_bytes(self.config.changes.sorted_file_cluster_bytes, target);
        let run = Run::new(writer.clone(), target, cluster_bytes, std::mem::take(&mut self.day));
        let file_order = |(_, add): &(Live, Value)| sort::file_order(add, &order);
        let groups = run.rewrites(files, maintenance, &order, file_order, worn, |(live, _)| &live.path);
        let rewrite = |fit: &mut Fit, group: &Group<(Live, Value)>| {
            // Another writer may have changed the table since the last commit.
            unmoved(fit, read_at)?;
            self.rewrite(fit, group, &order, &run)
        };
        let commit = |fit: &mut Fit, batch| self.commit(fit, batch, read_at, &mut changed);
        let rewritten = compact::run(fit, groups, target, worn, rewrite, commit);
        // The live files are given back only once every group is rewritten or skipped.
        drop(held);
        self.day = run.day.into_inner();
        let set = self.set_ranges(fit, &order, maintenance, cluster_bytes);
        rewritten.and_then(|rewritten| set.map(|()| rewritten))
    }

    /// Adds the files that maintenance has read to the table's ranges (`Day::property`).
    pub(super) fn set_ranges(
        &mut self,
        fit: &mut Fit,
        order: &SortOrder,
        maintenance: Maintenance,
        cluster_bytes: u64,
    ) -> Result<(), String> {
        let mut added = None;
        let set = change(&self.log, &mut fit.snapshot, "the sort ranges", |table| {
            fits(table).map_err(IoError::rejected)?;
            // As the table has it now, because another worker may have added its new files to the
            // spreads since.
            let stored = table.metadata.property(curve::PROPERTY);
            if added.is_some() && added.as_deref() == stored {
                return Ok(Next::Done(()));
            }
            let daily = maintenance == Maintenance::Daily;
            added = self.day.property(stored, order, daily, cluster_bytes);
            Ok(added.clone().map_or(Next::Done(()), |ranges| {
                let mut metadata = table.metadata.clone();
                (metadata.configuration).insert(curve::PROPERTY.into(), ranges);
                Next::Commit("SET TBLPROPERTIES", Box::new(metadata))
            }))
        });
        set.map_err(|e| e.to_string())?;
        if added.is_some() {
            self.day = Day::default();
        }
        Ok(())
    }

    /// The live files of the table's newest checkpoint, at version `read_at`, that no commit since has changed
    /// and no other engine has clustered.
    pub(super) fn live_files(&self, fit: &Fit, read_at: i64) -> Result<LiveFiles, String> {
        let mut changed = Changed {
            paths: HashSet::new(),
            through: read_at,
            held: self.log.grant(),
        };
        changed.read(&self.log, &fit.snapshot)?;
        let mut files = Vec::new();
        let mut held = self.log.grant();
        checkpoint::for_each_live(&self.log, &fit.snapshot, |live, add| {
            if !changed.paths.contains(&live.path) && !sort::is_anothers(&add) {
                // The add's JSON text stands in for the size of its parsed copy, which is not measured.
                let bytes = add.to_string().len() + size_of::<Live>();
                held.take_more(bytes)?;
                files.push((live, add));
            }
            Ok(())
        })?;
        Ok(LiveFiles { files, held, changed })
    }

    /// Rewrites `group`, whose files each come with their add action.
    fn rewrite(
        &self,
        fit: &Fit,
        group: &Group<(Live, Value)>,
        order: &SortOrder,
        run: &Run,
    ) -> Result<Rewritten<Added>, String> {
        let objects = self.log.objects().clone();
        let object = |live: &Live| checkpoint::object(&self.root, &live.path);
        let first = &group.clusters[0][0].0;
        let [row_id, row_version] = materialized(&fit.snapshot);
        // The table's columns, in its order. The partition columns are taken out below where its files leave them out.
        let values = &first.partition_values;
        let Snapshot { protocol, metadata, .. } = &fit.snapshot;
        let (mut fields, by) = in_file(protocol, metadata, &fit.schema.fields, first)?;
        for name in [&row_id, &row_version].into_iter().flatten() {
            fields.push(Field::new(name, Arrow::Int64, true));
        }
        let is_kept = |field: &Field| !values.contains_key(field.name());
        // A Parquet file with no column has no rows.
        if leaves_out_partitions(&fit.snapshot) && fields.iter().any(is_kept) {
            fields.retain(is_kept);
        }
        let schema = Arc::new(ArrowSchema::new(fields));
        let at = |name: &Option<String>| name.as_ref().and_then(|n| schema.index_of(n).ok());
        let (id_at, version_at) = (at(&row_id), at(&row_version));
        let inherited = |column: Option<usize>, base: Option<i64>, by_position| {
            (column.zip(base)).map(|(column, base)| Inherited {
                column,
                base,
                by_position,
            })
        };
        // Holds the group's deletion vectors until the group is rewritten.
        let mut vectors_held = objects.memory.grant();
        let mut input = |(live, _): &(Live, Value)| {
            let mut input = checkpoint::input(&self.log, &self.root, live, &mut vectors_held)?;
            (input.inherited).extend(inherited(id_at, live.base_row_id, true));
            (input.inherited).extend(inherited(version_at, live.default_row_commit_version, false));
            Ok((input, |_: &RecordBatch| Ok(None)))
        };
        let inputs = group
            .clusters
            .iter()
            .map(|cluster| cluster.iter().map(&mut input).collect());
        let (order, in_order) = group.order(
            order,
            &objects,
            |(_, add)| sort::file_order(add, order),
            |(live, _)| Ok((object(live)?, live.size)),
        )?;
        // Files merged from sorted files are in order from one to the next, so they are clustered. Any other file names no
        // provider, so that another engine can still cluster it.
        let clustering = json!(clustering_columns(&fit.snapshot)?).to_string();
        let clustered = in_order && group.clusters.len() > 1 && sort::text(&order) == clustering;
        let rewrite = Rewrite {
            objects: &objects,
            beside: &object(first)?,
            schema: &schema,
            by: &by,
            order: &order,
            in_order,
            run,
            parts_in_flight: self.config.in_flight,
            subject: self.log.subject(),
        };
        let options = options(metadata, self.config.compression, None).build();
        let shredding = shredding(&fit.snapshot, &self.log, &options);
        let writer = || FileWriter::of_table(schema.clone(), &options, &[], shredding, ROW_GROUPS);
        rewrite.write(inputs, writer, |written| {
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
                record_count: written.rows,
                metadata: Some(Arc::new(written.metadata)),
                sketches: Vec::new(),
                sort_order: written.order.clone(),
            };
            let mut added = add_action(&self.root, &fit.snapshot, &fit.schema, &file, now_millis(), false)?;
            if file.sort_order.is_some() && clustered {
                added.action["clusteringProvider"] = json!(sort::CLUSTERING_PROVIDER);
            }
            Ok(added)
        })
    }

    /// Commits `batch`, whose files were read from the checkpoint at version `read_at`, in one commit. Leaves out each
    /// replacement whose files another writer changed first. Returns how many of `batch` were committed.
    fn commit(
        &self,
        fit: &mut Fit,
        mut batch: Vec<Replacement>,
        read_at: i64,
        changed: &mut Changed,
    ) -> Result<usize, String> {
        let mut retry = Retry::new(Instant::now(), self.log.stall_after());
        while !batch.is_empty() {
            fit.advance(&self.log)?;
            unmoved(fit, read_at)?;
            changed.read(&self.log, &fit.snapshot)?;
            batch.retain(|r| (r.replaced.iter()).all(|(live, _)| !changed.paths.contains(&live.path)));
            if batch.is_empty() || self.commit_together(fit, &batch)? {
                break;
            }
            let Some(wait) = retry.next(&CommitError::Conflict, Instant::now()) else {
                return Err(retry.conflicted());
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
        lines.extend(add_lines(&fit.snapshot, version, batch.iter().flat_map(|r| &r.files))?);
        let actions = lines
            .iter()
            .map(|l| Action::parse(l))
            .collect::<Result<Vec<_>, String>>()?;
        if !self.log.commit(&fit.snapshot, lines.join("\n"))? {
            return Ok(false);
        }
        fit.snapshot.committed(actions);
        Ok(true)
    }
}

/// Err when a run that read its files from the checkpoint at version `read_at` must stop: this writer does not support
/// the table `fit` shows, or `fit` was read again from a later checkpoint. The commits since the later checkpoint do not
/// show every change to the run's files, so a commit could bring back rows another writer deleted.
fn unmoved(fit: &Fit, read_at: i64) -> Result<(), String> {
    if fit.snapshot.checkpoint.as_ref().map(|c| c.version) != Some(read_at) {
        return Err("another writer wrote a newer checkpoint during the run".to_string());
    }
    fits(&fit.snapshot)
}

/// Whether the `maintenance` run rewrites the file that the add action `add` adds, for the rows the file has lost
/// (`compact::worn`). The file's statistics give its number of rows, including the deleted rows
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics).
pub(super) fn worn(maintenance: Maintenance, add: &Value) -> bool {
    let Some(deleted) = add["deletionVector"]["cardinality"].as_i64() else {
        return false;
    };
    let stats: Option<Value> = (add["stats"].as_str()).and_then(|stats| serde_json::from_str(stats).ok());
    (stats.and_then(|stats| stats["numRecords"].as_i64())).is_some_and(|rows| compact::worn(maintenance, deleted, rows))
}

/// Returns the materialized row id and row commit version columns of the table `snapshot` shows, by physical name, when
/// it tracks rows.
fn materialized(snapshot: &Snapshot) -> [Option<String>; 2] {
    let tracked = high_water_mark(snapshot).is_ok_and(|h| h.is_some());
    MATERIALIZED.map(|key| snapshot.metadata.property(key).filter(|_| tracked).map(str::to_string))
}

/// Returns `columns` as the data file `live` of the table `metadata` describes has them, and how the file's columns
/// are matched to them. A partition column the file lacks takes its partition value from the log. In a table that maps
/// columns by id, a file's column is found by its field id
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#reader-requirements-for-column-mapping).
pub(crate) fn in_file(
    protocol: &Protocol,
    metadata: &Metadata,
    columns: &[StructField],
    live: &Live,
) -> Result<(Vec<Field>, By), String> {
    let by_id = mapping_mode(protocol, metadata) == "id";
    let mut initial = HashMap::new();
    let mut fields = Vec::new();
    for column in columns {
        let field = file_field(column)?;
        // A partition column's value is in the log. Its file may hold it too.
        if let Some(value) = live.partition_values.get(column.physical_name()) {
            let value = partition_values(&[value.as_deref()], field.data_type(), false)
                .map_err(|e| format!("the partition value of {}: {e}", column.name))?;
            let id = column.column_id().filter(|_| by_id).map(|id| id.to_string());
            initial.insert(id.unwrap_or_else(|| column.physical_name().to_string()), value);
        }
        fields.push(field);
    }
    let by = match by_id {
        true => By::ColumnId {
            initial,
            // `_change_type` is in the change data feed's files and may be in data files. It is never in the table's
            // schema.
            unmapped: (MATERIALIZED.iter().filter_map(|key| metadata.property(key)))
                .chain(["_change_type"])
                .map(str::to_string)
                .collect(),
        },
        false => By::Name { initial },
    };
    Ok((fields, by))
}

/// The partition values `values`, as the log writes them, as a column of type `to`; an empty value is null
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization). A zoned timestamp's value
/// that names no zone is read as UTC, because the log does not say which zone its writer used. delta-kernel-rs reads it
/// the same way
/// (https://github.com/delta-io/delta-kernel-rs/blob/e3581cf0079cd1353fb68c5b2fb53f974ead40fb/kernel/src/expressions/scalars.rs#L1015).
/// A value that does not parse as the type of `to` is null when `lenient`, and Err otherwise.
pub(crate) fn partition_values(values: &[Option<&str>], to: &Arrow, lenient: bool) -> Result<ArrayRef, String> {
    let texts: StringArray = values.iter().map(|value| value.filter(|v| !v.is_empty())).collect();
    let fails = arrow_cast::CastOptions {
        safe: lenient,
        ..Default::default()
    };
    let parse = |to: &Arrow| arrow_cast::cast_with_options(&texts, to, &fails).map_err(|e| e.to_string());
    let Arrow::Timestamp(unit, Some(_)) = to else {
        return parse(to);
    };
    // Arrow reads a time zone it is given by name only with `chrono-tz`: the UTC time is read, then named.
    // The tests have that feature, through `delta_kernel`, and smeltr does not, so the tests would still pass if this
    // were removed.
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
    use arrow_array::types::{Int32Type, TimestampMicrosecondType};
    use arrow_schema::TimeUnit::Microsecond;

    #[test]
    fn a_partition_value_is_read_as_its_columns_type() {
        let utc = Arrow::Timestamp(Microsecond, Some("UTC".into()));
        let at = partition_values(&[Some("1970-01-01T00:00:01.5Z")], &utc, false).unwrap();
        assert_eq!(at.data_type(), &utc);
        assert_eq!(at.as_primitive::<TimestampMicrosecondType>().value(0), 1_500_000);
        let wall = partition_values(
            &[Some("1970-01-01 00:00:01")],
            &Arrow::Timestamp(Microsecond, None),
            false,
        )
        .unwrap();
        assert_eq!(wall.as_primitive::<TimestampMicrosecondType>().value(0), 1_000_000);
        let unzoned = partition_values(&[Some("1970-01-01 00:00:01")], &utc, false).unwrap();
        assert_eq!(
            unzoned.as_primitive::<TimestampMicrosecondType>().value(0),
            1_000_000,
            "read as UTC"
        );
        let offset = partition_values(&[Some("1970-01-01T01:00:01+01:00")], &utc, false).unwrap();
        assert_eq!(offset.as_primitive::<TimestampMicrosecondType>().value(0), 1_000_000);
        assert!(partition_values(&[Some("")], &Arrow::Int32, false).unwrap().is_null(0));
        assert!(partition_values(&[Some("x")], &Arrow::Int32, false).is_err());
        let lenient = partition_values(&[Some("x"), Some("1"), None], &Arrow::Int32, true).unwrap();
        assert_eq!(
            lenient.as_primitive::<Int32Type>().iter().collect::<Vec<_>>(),
            [None, Some(1), None]
        );
    }
}
