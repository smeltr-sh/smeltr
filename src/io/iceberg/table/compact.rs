//! Compaction of an Iceberg table. The table's assigned worker reads the live data files of its current snapshot that
//! its default spec partitions, and the delete files that apply to them, as the spec's scan planning says. It rewrites
//! each group of a partition's small files (`compact::rewrites`) into one file without their deleted rows, and commits
//! it in a `replace` snapshot that deletes the group's files and their deletion vectors. The new file takes the data
//! sequence number of the snapshot it read, so a delete committed after it still applies to its rows. When the table
//! tracks row lineage, each row keeps its row id and last updated sequence number in the file's own columns for them. A
//! group another writer changed meanwhile is left as it is; the file written for it is an orphan file, which
//! orphan-file removal deletes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use roaring::RoaringTreemap;

use super::{Fit, IcebergMaintainer, WriteSettings, add_totals, snapshot_id};
use crate::io::compact::{self, By, Inherited, Input};
use crate::io::files::{CommitError, Retry};
use crate::io::iceberg::catalog::CommitFailure;
use crate::io::iceberg::manifest::{self, DataFileEntry, FileContent, Status};
use crate::io::iceberg::metadata::Snapshot;
use crate::io::iceberg::schema::{initial_defaults, parquet_annotations, with_field_ids};
use crate::io::parquet::FileWriter;
use crate::io::table::{self, Literal, Maintenance};
use crate::memory_bank::MemoryGrant;

/// The field ids the spec reserves for a row's lineage, and for a position delete file's columns.
const ROW_ID: i32 = 2147483540;
const LAST_UPDATED_SEQUENCE_NUMBER: i32 = 2147483539;
const DELETED_FILE_PATH: i32 = 2147483546;
const DELETED_POS: i32 = 2147483545;

/// A file of the current snapshot, with the id of the spec its manifest is partitioned by.
struct Listed {
    spec_id: i32,
    entry: DataFileEntry,
}

impl Listed {
    /// Returns the file's partition as text, by which compaction groups files and matches deletes to them. Every NaN
    /// prints alike, and -0.0 prints apart from 0.0.
    fn partition(&self) -> String {
        format!("{:?}", self.entry.partition)
    }

    /// Whether `delete`'s partition value, in this file's spec, has another type than this file's.
    fn typed_apart(&self, delete: &Listed) -> bool {
        let pairs = delete.entry.partition.iter().zip(&self.entry.partition);
        let apart = |(d, f): (&Option<Literal>, &Option<Literal>)| matches!((d, f), (Some(d), Some(f)) if std::mem::discriminant(d) != std::mem::discriminant(f));
        delete.spec_id == self.spec_id && pairs.into_iter().any(apart)
    }

    /// Whether a delete of `delete` applies to this data file: by the spec's scan planning, a position delete to an
    /// older or same file of its partition, an equality delete to an older file of its partition, or of any partition
    /// when it is unpartitioned.
    fn deleted_by(&self, delete: &Listed, unpartitioned: &HashSet<i32>) -> bool {
        let (data, deletes) = (self.entry.sequence_number, delete.entry.sequence_number);
        let same_partition = delete.spec_id == self.spec_id && delete.partition() == self.partition();
        match delete.entry.content {
            FileContent::Data => false,
            FileContent::PositionDeletes => {
                same_partition
                    && data <= deletes
                    && (delete.entry.referenced_data_file.as_ref()).is_none_or(|f| *f == self.entry.file_path)
            }
            FileContent::EqualityDeletes => {
                data < deletes && (same_partition || unpartitioned.contains(&delete.spec_id))
            }
        }
    }
}

/// The place of the column with field id `id` in `schema`.
fn column_of(schema: &ArrowSchema, id: i32) -> Option<usize> {
    let id = id.to_string();
    (schema.fields().iter()).position(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(&id))
}

/// The column with field id `id` of a batch read from the file at `path`.
fn read_column(batch: &RecordBatch, id: i32, path: &object_store::path::Path) -> Result<ArrayRef, String> {
    let at = column_of(&batch.schema(), id).ok_or_else(|| format!("the delete file {path} has no column {id}"))?;
    Ok(batch.column(at).clone())
}

/// The values of the columns an equality delete names, a row's key among those it deletes.
type Deleted = HashSet<Vec<Option<Vec<u8>>>>;

impl IcebergMaintainer {
    /// Rewrites the table's small files as `maintenance` says, each group in a snapshot of its own, starting none after
    /// `until`. Gives how many groups were rewritten. When a group fails, tries every other group, then gives the
    /// first failure as Err.
    pub(super) fn compact(&mut self, fit: &mut Fit, maintenance: Maintenance, until: Instant) -> Result<usize, String> {
        let Some(read) = fit.metadata.current_snapshot().cloned() else {
            return Ok(0);
        };
        let (listed, held) = fit.listed(&read)?;
        let unpartitioned: HashSet<i32> = (fit.metadata.partition_specs.iter())
            .filter(|s| s.fields.is_empty())
            .map(|s| s.spec_id)
            .collect();
        let (data, deletes): (Vec<Listed>, Vec<Listed>) =
            listed.into_iter().partition(|l| l.entry.content == FileContent::Data);
        let target = WriteSettings::of(&fit.metadata.properties, &self.config).file_bytes as u64;
        let small = (data.into_iter())
            .filter(|l| l.spec_id == fit.spec.spec_id)
            .map(|l| (l.partition(), l.entry.file_size_in_bytes as u64, l));
        let (mut rewritten, mut failed) = (0, None);
        for group in compact::rewrites(small, target, maintenance) {
            if Instant::now() >= until {
                break;
            }
            // A delete's partition text and a data file's may differ for one value, and the delete would then not be
            // applied.
            if let Some(d) = deletes.iter().find(|d| group.iter().any(|f| f.typed_apart(d))) {
                let why = format!(
                    "the delete file {} holds its partition as other types than a data file",
                    d.entry.file_path
                );
                failed = failed.or(Some(why));
                continue;
            }
            let applying: Vec<Vec<&Listed>> = (group.iter())
                .map(|file| deletes.iter().filter(|d| file.deleted_by(d, &unpartitioned)).collect())
                .collect();
            match self.rewrite(fit, &read, &group, &applying) {
                Ok(committed) => rewritten += usize::from(committed),
                // A group that fails does not stop the others.
                Err(why) => failed = failed.or(Some(why)),
            }
        }
        // The listed files are given back only once every group is rewritten or skipped.
        drop(held);
        failed.map_or(Ok(rewritten), Err)
    }

    /// Rewrites `group`, read in `read`, without the rows `deletes` delete of each, into one file, and commits it in
    /// their place. Gives whether the commit succeeded: false when another writer changed one of the files first.
    fn rewrite(
        &mut self,
        fit: &mut Fit,
        read: &Snapshot,
        group: &[Listed],
        deletes: &[Vec<&Listed>],
    ) -> Result<bool, String> {
        let lineage = fit.metadata.next_row_id().is_some();
        let (written, _) = with_field_ids(&ArrowSchema::empty(), &fit.schema)?;
        let mut fields: Vec<Field> = written.fields().iter().map(|f| f.as_ref().clone()).collect();
        if lineage {
            for (name, id) in [
                ("_row_id", ROW_ID),
                ("_last_updated_sequence_number", LAST_UPDATED_SEQUENCE_NUMBER),
            ] {
                let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
                fields.push(Field::new(name, Arrow::Int64, true).with_metadata(id));
            }
        }
        let by = By::FieldId {
            initial: initial_defaults(written.fields(), &fit.schema.fields, "")?,
        };
        let schema = Arc::new(ArrowSchema::new(fields));
        let at_id = |id: i32| column_of(&schema, id);
        let mut inputs = Vec::new();
        let mut equality: Vec<Vec<(Vec<usize>, Deleted)>> = Vec::new();
        // Holds the deletes read for the group until the group is rewritten.
        let mut held = fit.objects.memory.grant();
        for (file, deletes) in group.iter().zip(deletes) {
            let path = fit.location.key_of(&file.entry.file_path)?;
            let size = file.entry.file_size_in_bytes as u64;
            let mut inherited = Vec::new();
            if let (Some(column), Some(base)) = (at_id(ROW_ID), file.entry.first_row_id) {
                inherited.push(Inherited {
                    column,
                    base,
                    by_position: true,
                });
            }
            if let (Some(column), Some(base)) = (at_id(LAST_UPDATED_SEQUENCE_NUMBER), file.entry.sequence_number) {
                inherited.push(Inherited {
                    column,
                    base,
                    by_position: false,
                });
            }
            let mut by_values = Vec::new();
            for delete in deletes
                .iter()
                .filter(|d| d.entry.content == FileContent::EqualityDeletes)
            {
                let columns = (delete.entry.equality_ids.iter())
                    .map(|&id| {
                        at_id(id)
                            .ok_or_else(|| format!("an equality delete names column {id}, not one of the table's own"))
                    })
                    .collect::<Result<Vec<usize>, String>>()?;
                let types: Vec<&Arrow> = columns.iter().map(|&c| schema.field(c).data_type()).collect();
                by_values.push((columns, fit.equality_deleted(&delete.entry, &types, &by, &mut held)?));
            }
            equality.push(by_values);
            let deleted = fit.positions_deleted(&file.entry, deletes)?;
            fit.objects.grow(&mut held, deleted.serialized_size())?;
            inputs.push(Input {
                deleted,
                path,
                size,
                inherited,
            });
        }
        let kept = |at: usize, batch: &RecordBatch| -> Result<Option<BooleanArray>, String> {
            if equality[at].is_empty() {
                return Ok(None);
            }
            let mut kept = vec![true; batch.num_rows()];
            for (columns, deleted) in &equality[at] {
                let arrays: Vec<&ArrayRef> = columns.iter().map(|&c| batch.column(c)).collect();
                for (row, kept) in kept.iter_mut().enumerate() {
                    let key = arrays
                        .iter()
                        .map(|a| value(a, row))
                        .collect::<Result<Vec<_>, String>>()?;
                    *kept &= !deleted.contains(&key);
                }
            }
            Ok(Some(BooleanArray::from(kept)))
        };
        let settings = WriteSettings::of(&fit.metadata.properties, &self.config);
        let writer = FileWriter::of_table(
            schema.clone(),
            &settings.options,
            &parquet_annotations(&fit.schema),
            fit.shredding(&settings),
            settings.row_groups,
        );
        let written = compact::rewrite(&fit.objects, &inputs, &schema, &by, kept, writer, &self.subject)?;
        let uri = fit.location.at(&written.key);
        let inputs: HashSet<&str> = group.iter().map(|f| f.entry.file_path.as_str()).collect();
        let mut retry = Retry::new(Instant::now(), fit.objects.stall_after);
        loop {
            let snapshot_id = snapshot_id();
            // A group whose rows were all deleted is replaced by no file.
            let entry = (written.rows > 0).then(|| {
                let mut entry = DataFileEntry::added(
                    snapshot_id,
                    uri.clone(),
                    group[0].entry.partition.clone(),
                    written.rows as i64,
                    written.size as i64,
                    manifest::stats(&written.metadata, &fit.schema, &fit.metrics),
                );
                entry.sequence_number = Some(read.sequence_number);
                entry
            });
            let Some(snapshot) = fit.replace(snapshot_id, read, &inputs, entry, group)? else {
                return Ok(false);
            };
            match fit.commit_snapshot(&mut self.catalog, &self.config, snapshot) {
                Ok(()) => return Ok(true),
                Err(CommitFailure::Conflict) => {}
                Err(CommitFailure::Unknown(why) | CommitFailure::Failed(why)) => return Err(why),
            }
            let Some(wait) = retry.next(&CommitError::Conflict, Instant::now()) else {
                return Ok(false);
            };
            std::thread::sleep(wait);
            *fit = self.read()?;
        }
    }
}

/// Every column of a delete file.
const EVERY: fn(&Field) -> bool = |_| true;

impl Fit {
    /// The live files of `snapshot`, data and deletes, their sequence numbers explicit, and the grant that holds them.
    fn listed(&self, snapshot: &Snapshot) -> Result<(Vec<Listed>, MemoryGrant), String> {
        let mut held = self.objects.memory.grant();
        let list = manifest::read_manifest_list(&self.get(&snapshot.manifest_list, &mut held)?)?;
        let mut listed = Vec::new();
        for m in &list {
            let entries = manifest::read_manifest(&self.get(&m.manifest_path, &mut held)?, m)?;
            self.objects.grow(&mut held, size_of_val(entries.as_slice()))?;
            listed.extend(
                (entries.into_iter())
                    .filter(|e| e.status != Status::Deleted)
                    .map(|entry| Listed {
                        spec_id: m.partition_spec_id,
                        entry,
                    }),
            );
        }
        Ok((listed, held))
    }

    /// The snapshot `snapshot_id` on the table's current one, with `entry` (no file when it is None) in place of the
    /// files `inputs` names and the deletion vectors of them. The result is None when one of `inputs` is no longer
    /// live, or another writer added a position delete that may name one since `read`: rewriting it would lose that
    /// delete.
    fn replace(
        &self,
        snapshot_id: i64,
        read: &Snapshot,
        inputs: &HashSet<&str>,
        entry: Option<DataFileEntry>,
        group: &[Listed],
    ) -> Result<Option<Snapshot>, String> {
        let Some(parent) = self.metadata.current_snapshot() else {
            return Ok(None);
        };
        let mut held = self.objects.memory.grant();
        let list = manifest::read_manifest_list(&self.get(&parent.manifest_list, &mut held)?)?;
        let spec_of = |id: i32| {
            (self.metadata.partition_specs.iter())
                .find(|s| s.spec_id == id)
                .ok_or_else(|| format!("the table has no partition spec {id}"))
        };
        // The group's own spec: another writer may have changed the table's default since `read`.
        let mut manifests = (entry.iter())
            .map(|e| self.put_manifest(spec_of(group[0].spec_id)?, snapshot_id, std::slice::from_ref(e)))
            .collect::<Result<Vec<_>, String>>()?;
        let (mut found, mut removed) = (0, Vec::new());
        for m in list {
            let entries = manifest::read_manifest(&self.get(&m.manifest_path, &mut held)?, &m)?;
            let names = |e: &DataFileEntry| match e.content {
                FileContent::Data => inputs.contains(e.file_path.as_str()),
                // A deletion vector of a rewritten file is deleted with it.
                _ => {
                    e.content_offset.is_some()
                        && (e.referenced_data_file.as_deref()).is_some_and(|f| inputs.contains(f))
                }
            };
            for e in entries.iter().filter(|e| e.status != Status::Deleted) {
                let newer = e.sequence_number.is_some_and(|s| s > read.sequence_number);
                if e.content == FileContent::PositionDeletes
                    && newer
                    && (e.referenced_data_file.as_deref()).is_none_or(|f| inputs.contains(f))
                {
                    return Ok(None);
                }
                found += usize::from(e.content == FileContent::Data && inputs.contains(e.file_path.as_str()));
            }
            if !entries.iter().any(|e| e.status != Status::Deleted && names(e)) {
                manifests.push(m);
                continue;
            }
            let spec = spec_of(m.partition_spec_id)?;
            let rewritten: Vec<DataFileEntry> = manifest::merge(entries, snapshot_id)
                .into_iter()
                .map(|mut e| {
                    if names(&e) {
                        (e.status, e.snapshot_id) = (Status::Deleted, Some(snapshot_id));
                        removed.push(e.clone());
                    }
                    e
                })
                .collect();
            manifests.push(self.put_manifest(spec, snapshot_id, &rewritten)?);
        }
        if found != group.len() {
            return Ok(None);
        }
        self.snapshot_of(snapshot_id, manifests, replaced(entry.as_ref(), &removed, parent))
            .map(Some)
    }

    /// The positions `deletes` delete of `file`: those of its deletion vector when it has one, else those of its
    /// position delete files.
    fn positions_deleted(&self, file: &DataFileEntry, deletes: &[&Listed]) -> Result<RoaringTreemap, String> {
        let positional = deletes
            .iter()
            .filter(|d| d.entry.content == FileContent::PositionDeletes);
        let (vectors, files): (Vec<&&Listed>, Vec<&&Listed>) =
            positional.partition(|d| d.entry.content_offset.is_some());
        if let Some(vector) = vectors.first() {
            return self.vector(&vector.entry);
        }
        let mut deleted = RoaringTreemap::new();
        for delete in files {
            let path = self.location.key_of(&delete.entry.file_path)?;
            let size = delete.entry.file_size_in_bytes as u64;
            table::for_each_batch(&self.objects, &path, size, EVERY, |batch| {
                let (paths, positions) = (
                    read_column(&batch, DELETED_FILE_PATH, &path)?,
                    read_column(&batch, DELETED_POS, &path)?,
                );
                let (Some(paths), Some(positions)) =
                    (paths.as_string_opt::<i32>(), positions.as_primitive_opt::<Int64Type>())
                else {
                    return Err(format!(
                        "the position delete file {path} holds no string paths and long positions"
                    ));
                };
                for row in 0..batch.num_rows() {
                    if paths.value(row) == file.file_path {
                        deleted.insert(u64::try_from(positions.value(row)).map_err(|e| e.to_string())?);
                    }
                }
                Ok(())
            })?;
        }
        Ok(deleted)
    }

    /// The positions the deletion vector `dv` names. Its blob is the vector Delta stores, and then a CRC
    /// (https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type).
    fn vector(&self, dv: &DataFileEntry) -> Result<RoaringTreemap, String> {
        let path = self.location.key_of(&dv.file_path)?;
        let offset = dv.content_offset.unwrap_or_default();
        let bad = || format!("the deletion vector at {offset} in {path} is not one this writer reads");
        let start = u64::try_from(offset).map_err(|_| bad())?;
        // The blob's size counts the vector's own size and its CRC, 4 bytes each.
        let size = (dv.content_size_in_bytes.and_then(|s| u32::try_from(s - 8).ok())).ok_or_else(bad)?;
        let mut held = self.objects.memory.grant();
        let serialized = compact::stored_vector(&self.objects, &path, start, size, &mut held)?.ok_or_else(bad)?;
        compact::deleted_positions(&serialized).ok_or_else(bad)
    }

    /// Returns the keys of the rows the equality delete file `delete` deletes, by its `equality_ids` in their order.
    /// Each value is widened to its column's type in `types`, the table's, as the rows it is compared with are
    /// (`By::widen`). `held` grows by the bytes the keys take. Err when the file cannot be read, a value does not
    /// widen to its type, or the account has no room.
    fn equality_deleted(
        &self,
        delete: &DataFileEntry,
        types: &[&Arrow],
        by: &By,
        held: &mut MemoryGrant,
    ) -> Result<Deleted, String> {
        let path = self.location.key_of(&delete.file_path)?;
        let mut deleted = Deleted::new();
        table::for_each_batch(&self.objects, &path, delete.file_size_in_bytes as u64, EVERY, |batch| {
            let columns = (delete.equality_ids.iter().zip(types))
                .map(|(&id, to)| by.conform(&read_column(&batch, id, &path)?, to))
                .collect::<Result<Vec<ArrayRef>, String>>()?;
            for row in 0..batch.num_rows() {
                let key = columns
                    .iter()
                    .map(|c| value(c, row))
                    .collect::<Result<Vec<_>, String>>()?;
                let bytes = key.iter().flatten().map(Vec::len).sum::<usize>();
                if deleted.insert(key) {
                    self.objects.grow(held, bytes + size_of::<Vec<Option<Vec<u8>>>>())?;
                }
            }
            Ok(())
        })?;
        Ok(deleted)
    }
}

/// The value at `row` of `array`, as bytes two equal values share; None for a null, which an equality delete matches
/// as `IS NULL`. Err for a type no equality delete column takes.
fn value(array: &ArrayRef, row: usize) -> Result<Option<Vec<u8>>, String> {
    if array.is_null(row) {
        return Ok(None);
    }
    Ok(Some(match array.data_type() {
        Arrow::Boolean => vec![u8::from(array.as_boolean().value(row))],
        Arrow::Utf8 => array.as_string::<i32>().value(row).as_bytes().to_vec(),
        Arrow::LargeUtf8 => array.as_string::<i64>().value(row).as_bytes().to_vec(),
        Arrow::Binary => array.as_binary::<i32>().value(row).to_vec(),
        Arrow::LargeBinary => array.as_binary::<i64>().value(row).to_vec(),
        Arrow::FixedSizeBinary(_) => array.as_fixed_size_binary().value(row).to_vec(),
        // A number, date, time or timestamp: the bytes of its value.
        other => {
            let width = other.primitive_width().ok_or_else(|| {
                format!("an equality delete names a column of type {other}, which this writer cannot compare")
            })?;
            let data = array.to_data();
            let at = (data.offset() + row) * width;
            data.buffers()[0].as_slice()[at..at + width].to_vec()
        }
    }))
}

/// A `replace` snapshot's summary: `added`, or no file when it is None, in place of `removed`, the totals carried from
/// `parent`'s.
fn replaced(added: Option<&DataFileEntry>, removed: &[DataFileEntry], parent: &Snapshot) -> BTreeMap<String, String> {
    let (added_files, added_records) = (added.iter().count() as i64, added.map_or(0, |a| a.record_count));
    let added_size = added.map_or(0, |a| a.file_size_in_bytes);
    let data = || removed.iter().filter(|e| e.content == FileContent::Data);
    let (files, deletes) = (data().count() as i64, (removed.len() - data().count()) as i64);
    let records: i64 = data().map(|e| e.record_count).sum();
    let size: i64 = removed.iter().map(|e| e.file_size_in_bytes).sum();
    let mut summary = BTreeMap::from([
        ("operation".to_string(), "replace".to_string()),
        ("added-data-files".to_string(), added_files.to_string()),
        ("deleted-data-files".to_string(), files.to_string()),
        ("added-records".to_string(), added_records.to_string()),
        ("deleted-records".to_string(), records.to_string()),
        ("added-files-size".to_string(), added_size.to_string()),
        ("removed-files-size".to_string(), size.to_string()),
        ("removed-delete-files".to_string(), deletes.to_string()),
    ]);
    let totals = [
        ("total-data-files", added_files - files),
        ("total-records", added_records - records),
        ("total-files-size", added_size - size),
        ("total-delete-files", -deletes),
    ];
    add_totals(&mut summary, Some(parent), &totals);
    summary
}

#[cfg(test)]
pub(super) mod tests {
    use std::time::Duration;

    use arrow_array::{Int64Array, StringArray};
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use parquet::arrow::ArrowWriter;

    use super::super::tests::{Fake, committer, compaction, config, live_files, serve, st};
    use super::*;
    use crate::core::column::DataType;
    use crate::io::files::Committer;
    use crate::io::files::{DataFile, Partition};
    use crate::io::iceberg::metadata::Literal;
    use crate::io::iceberg::table::IcebergCommitter;
    use crate::io::objects;
    use crate::sync::Mutex;

    fn an_hour() -> Instant {
        Instant::now() + Duration::from_secs(3600)
    }

    pub(in crate::io::iceberg::table) fn put(store: &InMemory, key: &str, bytes: Vec<u8>) {
        let runtime = objects::runtime().unwrap();
        (runtime.block_on(store.put(&key.into(), PutPayload::from(bytes)))).unwrap();
    }

    pub(in crate::io::iceberg::table) fn parquet(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    /// A data file of host `host` holding rows of `ids`, put in `store` and committed in a snapshot of its own.
    fn commit_rows(committer: &mut IcebergCommitter, store: &InMemory, host: &str, ids: &[i64]) -> String {
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        let columns: Vec<ArrayRef> = (schema.fields().iter())
            .map(|f| match f.name().as_str() {
                "id" => Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
                "host" => Arc::new(StringArray::from(vec![host; ids.len()])),
                _ => Arc::new(StringArray::from(vec!["e"; ids.len()])),
            })
            .collect();
        let bytes = parquet(&RecordBatch::try_new(schema, columns).unwrap());
        let partition = Partition {
            table: None,
            part: 0,
            path: vec![format!("host={host}")],
            values: vec![("host".into(), host.into())],
        };
        let path = committer.file_path(&partition, &objects::object_id());
        let file = DataFile {
            path: path.clone(),
            partition,
            size_bytes: bytes.len() as u64,
            record_count: ids.len() as u64,
            metadata: None,
        };
        put(store, &path, bytes);
        committer.commit(&[file]).unwrap();
        committer.fit.location.at(&path)
    }

    /// Commits `deletes`, each with its bytes put at its key, in a snapshot of their own.
    pub(in crate::io::iceberg::table) fn commit_deletes(
        committer: &mut IcebergCommitter,
        store: &InMemory,
        deletes: Vec<(DataFileEntry, Vec<u8>)>,
    ) {
        let id = snapshot_id();
        let mut entries = Vec::new();
        for (mut entry, bytes) in deletes {
            let key = committer.fit.location.key_of(&entry.file_path).unwrap();
            put(store, key.as_ref(), bytes);
            entry.snapshot_id = Some(id);
            entries.push(entry);
        }
        let parent = committer.fit.metadata.current_snapshot().unwrap().clone();
        let mut manifests = vec![committer.fit.put_manifest(&committer.fit.spec, id, &entries).unwrap()];
        manifests.extend(committer.fit.carried(&parent, id).unwrap());
        let snapshot = committer.fit.snapshot_of(id, manifests, BTreeMap::new()).unwrap();
        (committer.fit)
            .commit_snapshot(&mut committer.catalog, &committer.config, snapshot)
            .unwrap();
    }

    fn host(host: &str) -> Vec<Option<Literal>> {
        vec![Some(Literal::String(host.into()))]
    }

    /// A delete file of `content` in `partition`, of `bytes` bytes, named `name` under the table's data.
    fn delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        content: FileContent,
        name: &str,
        records: i64,
        bytes: usize,
    ) -> DataFileEntry {
        let uri = committer.fit.location.at(&committer.fit.data.key(name));
        let mut entry = DataFileEntry::added(0, uri, partition, records, bytes as i64, Default::default());
        entry.content = content;
        entry
    }

    /// An equality delete of the rows of `partition` whose id is one of `ids`.
    pub(in crate::io::iceberg::table) fn equality_delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        ids: &[i64],
    ) -> (DataFileEntry, Vec<u8>) {
        let id_field = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema)
            .unwrap()
            .0
            .field_with_name("id")
            .unwrap()
            .clone();
        let field_id: i32 = id_field.metadata()[PARQUET_FIELD_ID_META_KEY].parse().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![id_field]));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap());
        let name = format!("{}-eq.parquet", objects::object_id());
        let records = ids.len() as i64;
        let mut entry = delete(
            committer,
            partition,
            FileContent::EqualityDeletes,
            &name,
            records,
            bytes.len(),
        );
        entry.equality_ids = vec![field_id];
        (entry, bytes)
    }

    /// A deletion vector of `positions` of the data file `file` of `partition`, its blob after 8 bytes of a Puffin
    /// file's own.
    pub(in crate::io::iceberg::table) fn deletion_vector(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        file: &str,
        positions: &[u64],
    ) -> (DataFileEntry, Vec<u8>) {
        let mut vector = 1681511377u32.to_le_bytes().to_vec();
        RoaringTreemap::from_iter(positions.iter().copied())
            .serialize_into(&mut vector)
            .unwrap();
        let mut puffin = b"PFA1....".to_vec();
        puffin.extend((vector.len() as u32).to_be_bytes());
        puffin.extend(&vector);
        puffin.extend([0; 4]);
        let name = format!("{}-dv.puffin", objects::object_id());
        let mut entry = delete(
            committer,
            partition,
            FileContent::PositionDeletes,
            &name,
            positions.len() as i64,
            puffin.len(),
        );
        (entry.referenced_data_file, entry.content_offset) = (Some(file.to_string()), Some(8));
        entry.content_size_in_bytes = Some(vector.len() as i64 + 8);
        (entry, puffin)
    }

    /// A position delete file of `partition` that deletes each position of each data file `deleted` names.
    pub(in crate::io::iceberg::table) fn position_delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        deleted: &[(&str, i64)],
    ) -> (DataFileEntry, Vec<u8>) {
        let id = |name: &str, id: i32| {
            let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
            let ty = if name == "pos" { Arrow::Int64 } else { Arrow::Utf8 };
            Field::new(name, ty, false).with_metadata(id)
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            id("file_path", DELETED_FILE_PATH),
            id("pos", DELETED_POS),
        ]));
        let paths: ArrayRef = Arc::new(StringArray::from_iter_values(deleted.iter().map(|(path, _)| *path)));
        let positions: ArrayRef = Arc::new(Int64Array::from_iter_values(deleted.iter().map(|(_, pos)| *pos)));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![paths, positions]).unwrap());
        let name = format!("{}-deletes.parquet", objects::object_id());
        let records = deleted.len() as i64;
        let entry = delete(
            committer,
            partition,
            FileContent::PositionDeletes,
            &name,
            records,
            bytes.len(),
        );
        (entry, bytes)
    }

    /// The rows of the data file at `uri`: each column's values, by name.
    fn rows(committer: &IcebergCommitter, store: &InMemory, uri: &str) -> BTreeMap<String, Vec<Option<i64>>> {
        let key = committer.fit.location.key_of(uri).unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        let mut rows: BTreeMap<String, Vec<Option<i64>>> = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                if let Some(longs) = column.as_primitive_opt::<Int64Type>() {
                    rows.entry(field.name().clone()).or_default().extend(longs.iter());
                }
            }
        }
        rows
    }

    fn data_of<'a>(live: &'a [DataFileEntry], host: &str) -> Vec<&'a DataFileEntry> {
        let partition = self::host(host);
        live.iter()
            .filter(|e| e.content == FileContent::Data && e.partition == partition)
            .collect()
    }

    #[test]
    fn a_column_added_after_a_file_was_written_takes_its_initial_default_in_the_rewritten_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        // Another writer adds `env` and the struct `ctx` after both files were written.
        let added = serde_json::json!([
            {"id": 100, "name": "env", "required": false, "type": "string", "initial-default": "prod"},
            {"id": 101, "name": "ctx", "required": false, "initial-default": {}, "type": {"type": "struct", "fields": [
                {"id": 102, "name": "zone", "required": false, "type": "string", "initial-default": "z1"},
                {"id": 103, "name": "rack", "required": false, "type": "string"}
            ]}}
        ]);
        let added: Vec<crate::io::iceberg::metadata::NestedField> = serde_json::from_value(added).unwrap();
        let mut held = fake.lock();
        let metadata = held.table.as_mut().unwrap();
        let current = metadata.current_schema_id;
        let schema = metadata.schemas.iter_mut().find(|s| s.schema_id == current).unwrap();
        schema.fields.extend(added);
        drop(held);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let strings = |column: &ArrayRef| -> Vec<Option<String>> {
            column
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(str::to_string))
                .collect()
        };
        let prod = Some("prod".to_string());
        assert_eq!(strings(batch.column_by_name("env").unwrap()), [prod.clone(), prod]);
        let ctx = batch.column_by_name("ctx").unwrap().as_struct();
        assert_eq!(ctx.null_count(), 0, "`ctx` reads as `{{}}`, not null");
        let z1 = Some("z1".to_string());
        assert_eq!(strings(ctx.column_by_name("zone").unwrap()), [z1.clone(), z1]);
        assert_eq!(strings(ctx.column_by_name("rack").unwrap()), [None, None]);
    }

    #[test]
    fn a_field_added_to_a_struct_in_a_list_takes_its_initial_default_in_the_rewritten_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let item = DataType::Struct(vec![("zone".into(), DataType::Str)], false);
        let record = st(&[
            ("id", DataType::I64),
            ("host", DataType::Str),
            ("items", DataType::Array(Box::new(item))),
        ]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        for id in [1, 2] {
            let columns: Vec<ArrayRef> = (schema.fields().iter())
                .map(|f| match f.data_type() {
                    Arrow::List(element) => {
                        let Arrow::Struct(fields) = element.data_type() else {
                            unreachable!("items holds structs")
                        };
                        let zones: ArrayRef = Arc::new(StringArray::from(vec!["z1"]));
                        let values = arrow_array::StructArray::new(fields.clone(), vec![zones], None);
                        let offsets = arrow_buffer::OffsetBuffer::from_lengths([1]);
                        Arc::new(arrow_array::ListArray::new(
                            element.clone(),
                            offsets,
                            Arc::new(values),
                            None,
                        )) as ArrayRef
                    }
                    Arrow::Int64 => Arc::new(Int64Array::from(vec![id])),
                    _ => Arc::new(StringArray::from(vec!["a"])),
                })
                .collect();
            let bytes = parquet(&RecordBatch::try_new(schema.clone(), columns).unwrap());
            let partition = Partition {
                table: None,
                part: 0,
                path: vec!["host=a".into()],
                values: vec![("host".into(), "a".into())],
            };
            let path = committer.file_path(&partition, &objects::object_id());
            let file = DataFile {
                path: path.clone(),
                partition,
                size_bytes: bytes.len() as u64,
                record_count: 1,
                metadata: None,
            };
            put(&store, &path, bytes);
            committer.commit(&[file]).unwrap();
        }
        // Another writer adds `rack`, with an initial default, to the structs `items` holds.
        let rack: crate::io::iceberg::metadata::NestedField = serde_json::from_value(serde_json::json!(
            {"id": 200, "name": "rack", "required": false, "type": "string", "initial-default": "r1"}
        ))
        .unwrap();
        let mut held = fake.lock();
        let metadata = held.table.as_mut().unwrap();
        let current = metadata.current_schema_id;
        let schema = metadata.schemas.iter_mut().find(|s| s.schema_id == current).unwrap();
        let items = schema.fields.iter_mut().find(|f| f.name == "items").unwrap();
        let crate::io::iceberg::metadata::Type::List(list) = &mut items.field_type else {
            unreachable!("items is a list")
        };
        let crate::io::iceberg::metadata::Type::Struct(element) = list.element.as_mut() else {
            unreachable!("items holds structs")
        };
        element.fields.push(rack);
        drop(held);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let items = batch.column_by_name("items").unwrap().as_list::<i32>();
        let racks: Vec<Option<&str>> = items
            .values()
            .as_struct()
            .column_by_name("rack")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .collect();
        assert_eq!(racks, [Some("r1"), Some("r1")]);
    }

    #[test]
    fn a_delete_applies_to_a_nan_partition_and_keeps_a_negative_zero_partition_apart_from_zero() {
        let listed = |value: f64, content: FileContent, sequence_number: i64| {
            let partition = vec![Some(Literal::Double(value))];
            let mut entry = DataFileEntry::added(0, "f".into(), partition, 1, 1, Default::default());
            (entry.content, entry.sequence_number) = (content, Some(sequence_number));
            Listed { spec_id: 0, entry }
        };
        let delete = |value: f64| listed(value, FileContent::EqualityDeletes, 2);
        let none = HashSet::new();
        assert!(listed(f64::NAN, FileContent::Data, 1).deleted_by(&delete(-f64::NAN), &none));
        assert!(!listed(0.0, FileContent::Data, 1).deleted_by(&delete(-0.0), &none));
        assert!(listed(-0.0, FileContent::Data, 1).deleted_by(&delete(-0.0), &none));
    }

    #[test]
    fn a_group_whose_rows_are_all_deleted_is_replaced_by_no_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        let delete = equality_delete(&committer, host("a"), &[1, 2, 3]);
        commit_deletes(&mut committer, &store, vec![delete]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        assert!(data_of(&live_files(&committer), "a").is_empty());
        let summary = &committer.fit.metadata.current_snapshot().unwrap().summary;
        assert_eq!(summary.get("added-data-files").map(String::as_str), Some("0"));
        assert_eq!(summary.get("deleted-data-files").map(String::as_str), Some("2"));
        let runtime = objects::runtime().unwrap();
        let listed = runtime.block_on(futures_util::StreamExt::collect::<Vec<_>>(
            object_store::ObjectStore::list(store.as_ref(), None),
        ));
        let keys: Vec<String> = listed.into_iter().map(|m| m.unwrap().location.to_string()).collect();
        let live = live_files(&committer);
        let parquet = keys
            .iter()
            .filter(|k| k.ends_with(".parquet") && !k.ends_with("-eq.parquet"));
        assert_eq!(
            parquet.count(),
            2,
            "storage holds {keys:?}; expected only the two files compaction replaced, which stay for expiry to remove"
        );
        assert!(live.iter().all(|e| e.content != FileContent::Data));
    }

    #[test]
    fn a_rewritten_file_s_row_groups_end_where_the_table_says() {
        let host = "a".repeat(200);
        let ids: Vec<i64> = (0..1000).collect();
        // Each file's rows are over 200,000 bytes uncompressed, and under 50,000 with the host in a dictionary.
        for (tracked, groups) in [("false", 1), ("true", 2)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let config = config(&url, &["host"]);
            drop(committer(&url, &config, &record, &store));
            fake.lock().table.as_mut().unwrap().properties.extend([
                ("write.parquet.row-group-size-bytes".to_string(), "50000".to_string()),
                (
                    "write.parquet.row-group-size-track-uncompressed".to_string(),
                    tracked.to_string(),
                ),
            ]);
            let mut committer = committer(&url, &config, &record, &store);
            commit_rows(&mut committer, &store, &host, &ids);
            commit_rows(&mut committer, &store, &host, &ids);

            assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

            let live = live_files(&committer);
            let key = (committer.fit.location)
                .key_of(&data_of(&live, &host)[0].file_path)
                .unwrap();
            let runtime = objects::runtime().unwrap();
            let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
            let footer = parquet::file::metadata::ParquetMetaDataReader::new()
                .parse_and_finish(&bytes)
                .unwrap();
            assert_eq!(footer.num_row_groups(), groups, "counted uncompressed: {tracked}");
        }
    }

    #[test]
    fn an_equality_delete_written_before_its_column_was_widened_still_deletes_its_rows() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        // The delete file holds `id` as the 32-bit integer it was before the table widened it.
        let (mut entry, bytes) = equality_delete(&committer, host("a"), &[2]);
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let field = read.schema().field(0).clone().with_data_type(Arrow::Int32);
        let ints = arrow_array::Int32Array::from(vec![2]);
        let bytes =
            parquet(&RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(ints)]).unwrap());
        entry.file_size_in_bytes = bytes.len() as i64;
        commit_deletes(&mut committer, &store, vec![(entry, bytes)]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        let rows = rows(&committer, &store, &a[0].file_path);
        let mut ids: Vec<_> = rows["id"].iter().map(|id| id.unwrap()).collect();
        ids.sort();
        assert_eq!(ids, [1, 3]);
    }

    #[test]
    fn a_partition_s_small_files_are_rewritten_without_their_deleted_rows_keeping_their_lineage() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        drop(committer(&url, &config, &record, &store));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
        }
        let mut committer = committer(&url, &config, &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2, 3]);
        commit_rows(&mut committer, &store, "b", &[6]);
        // Older than the file holding 4, so its row stays.
        let older = equality_delete(&committer, host("a"), &[4]);
        commit_deletes(&mut committer, &store, vec![older]);
        let second = commit_rows(&mut committer, &store, "a", &[4, 5]);
        let dv = deletion_vector(&committer, host("a"), &first, &[1]);
        let newer = equality_delete(&committer, host("a"), &[5]);
        commit_deletes(&mut committer, &store, vec![dv, newer]);
        let read = committer.fit.metadata.current_snapshot().unwrap().sequence_number;
        let live = live_files(&committer);
        let lineage = |uri: &str| {
            let file = live.iter().find(|e| e.file_path == uri).unwrap();
            (file.first_row_id.unwrap(), file.sequence_number.unwrap())
        };
        let ((first_row, first_seq), (second_row, second_seq)) = (lineage(&first), lineage(&second));

        assert_eq!(
            compaction(&mut committer, Maintenance::Daily, Instant::now()),
            Ok(0),
            "no group starts after the deadline"
        );
        assert_eq!(
            compaction(&mut committer, Maintenance::Hourly, an_hour()),
            Ok(0),
            "two small files do not add up to the target"
        );
        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        assert_eq!(a.len(), 1, "host a's files are one");
        assert_eq!(data_of(&live, "b").len(), 1, "host b's one file is left as it is");
        assert_eq!(
            a[0].sequence_number,
            Some(read),
            "the file takes the sequence number of the snapshot it read"
        );
        let deletes: Vec<_> = live.iter().filter(|e| e.content != FileContent::Data).collect();
        assert_eq!(
            deletes.len(),
            2,
            "the deletion vector goes with its file, the equality deletes stay"
        );
        assert!(deletes.iter().all(|e| e.content == FileContent::EqualityDeletes));
        let rows = rows(&committer, &store, &a[0].file_path);
        let mut kept: Vec<_> = (rows["id"]
            .iter()
            .zip(&rows["_row_id"])
            .zip(&rows["_last_updated_sequence_number"]))
        .map(|((id, row), seq)| (id.unwrap(), row.unwrap(), seq.unwrap()))
        .collect();
        kept.sort();
        let expected = [
            (1, first_row, first_seq),
            (3, first_row + 2, first_seq),
            (4, second_row, second_seq),
        ];
        assert_eq!(
            kept, expected,
            "each row kept has its id, row id and last updated sequence number"
        );
        let summary = &committer.fit.metadata.current_snapshot().unwrap().summary;
        assert_eq!(summary["operation"], "replace");
        assert_eq!(summary["deleted-data-files"], "2");
        assert_eq!(summary["removed-delete-files"], "1");
    }

    #[test]
    fn a_position_delete_file_s_rows_are_left_out_of_the_files_it_names() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2]);
        let second = commit_rows(&mut committer, &store, "a", &[3, 4]);
        let deletes = position_delete(&committer, host("a"), &[(&first, 0), (&second, 1)]);
        commit_deletes(&mut committer, &store, vec![deletes]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        assert_eq!(a.len(), 1);
        let mut ids = rows(&committer, &store, &a[0].file_path)["id"].clone();
        ids.sort();
        assert_eq!(ids, [Some(2), Some(3)]);
    }

    #[test]
    fn a_position_delete_file_whose_writer_embedded_large_strings_still_deletes_its_rows() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        // A writer that embeds an Arrow schema of `LargeUtf8` paths in its position delete file.
        let (entry, _) = position_delete(&committer, host("a"), &[(&first, 0)]);
        let id = |name: &str, ty: Arrow, id: i32| {
            let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
            Field::new(name, ty, false).with_metadata(id)
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            id("file_path", Arrow::LargeUtf8, DELETED_FILE_PATH),
            id("pos", Arrow::Int64, DELETED_POS),
        ]));
        let paths: ArrayRef = Arc::new(arrow_array::LargeStringArray::from(vec![first.as_str()]));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![paths, Arc::new(Int64Array::from(vec![0]))]).unwrap());
        let mut entry = entry;
        entry.file_size_in_bytes = bytes.len() as i64;
        commit_deletes(&mut committer, &store, vec![(entry, bytes)]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let mut ids = rows(&committer, &store, &data_of(&live, "a")[0].file_path)["id"].clone();
        ids.sort();
        assert_eq!(ids, [Some(2), Some(3)]);
    }

    #[test]
    fn a_delete_that_holds_its_partition_as_another_type_is_told_apart() {
        let listed = |spec_id: i32, partition: Vec<Option<Literal>>| Listed {
            spec_id,
            entry: DataFileEntry::added(1, "f".into(), partition, 1, 1, Default::default()),
        };
        let file = listed(0, vec![Some(Literal::Long(5)), Some(Literal::String("a".into()))]);
        for (delete, apart) in [
            (
                listed(0, vec![Some(Literal::Int(5)), Some(Literal::String("a".into()))]),
                true,
            ),
            (
                listed(0, vec![Some(Literal::Long(6)), Some(Literal::String("b".into()))]),
                false,
            ),
            (listed(0, vec![None, Some(Literal::String("a".into()))]), false),
            (
                listed(1, vec![Some(Literal::Int(5)), Some(Literal::String("a".into()))]),
                false,
            ),
        ] {
            assert_eq!(file.typed_apart(&delete), apart, "{:?}", delete.entry.partition);
        }
    }

    #[test]
    fn a_group_with_a_nested_field_that_carries_no_field_id_is_left_as_it_is() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let ctx = DataType::Struct(vec![("zone".into(), DataType::Str)], false);
        let record = st(&[("id", DataType::I64), ("host", DataType::Str), ("ctx", ctx)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        // Another writer's files carry ids on their columns but not on `ctx`'s field `zone`.
        let fields: Vec<Field> = (schema.fields().iter())
            .map(|f| match f.data_type() {
                Arrow::Struct(nested) => {
                    let bare: Vec<Field> = nested
                        .iter()
                        .map(|n| n.as_ref().clone().with_metadata(HashMap::new()))
                        .collect();
                    f.as_ref().clone().with_data_type(Arrow::Struct(bare.into()))
                }
                _ => f.as_ref().clone(),
            })
            .collect();
        let schema = Arc::new(ArrowSchema::new(fields));
        for id in [1, 2] {
            let columns: Vec<ArrayRef> = (schema.fields().iter())
                .map(|f| match f.data_type() {
                    Arrow::Struct(nested) => Arc::new(arrow_array::StructArray::new(
                        nested.clone(),
                        vec![Arc::new(StringArray::from(vec!["z1"])) as ArrayRef],
                        None,
                    )) as ArrayRef,
                    Arrow::Int64 => Arc::new(Int64Array::from(vec![id])),
                    _ => Arc::new(StringArray::from(vec!["a"])),
                })
                .collect();
            let bytes = parquet(&RecordBatch::try_new(schema.clone(), columns).unwrap());
            let partition = Partition {
                table: None,
                part: 0,
                path: vec!["host=a".into()],
                values: vec![("host".into(), "a".into())],
            };
            let path = committer.file_path(&partition, &objects::object_id());
            let file = DataFile {
                path: path.clone(),
                partition,
                size_bytes: bytes.len() as u64,
                record_count: 1,
                metadata: None,
            };
            put(&store, &path, bytes);
            committer.commit(&[file]).unwrap();
        }

        assert!(compaction(&mut committer, Maintenance::Daily, an_hour()).is_err());

        assert_eq!(data_of(&live_files(&committer), "a").len(), 2, "both files stay");
    }

    #[test]
    fn a_group_another_writer_deletes_from_meanwhile_is_left_as_it_is() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
        }
        let mut maintainer = committer.maintainer();
        let mut fit = maintainer.read().unwrap();
        let mut other = self::committer(&url, &config, &record, &store);
        let dv = deletion_vector(&other, host("a"), &first, &[0]);
        commit_deletes(&mut other, &store, vec![dv]);

        // The maintainer read the table before the other's delete.
        assert_eq!(maintainer.compact(&mut fit, Maintenance::Daily, an_hour()), Ok(0));

        committer.reload().unwrap();
        let live = live_files(&committer);
        assert_eq!(data_of(&live, "a").len(), 2, "both files stay");
        assert_eq!(live.len(), 3, "and the other writer's deletion vector");
    }

    #[test]
    fn a_group_that_cannot_be_rewritten_leaves_the_other_partitions_to_be() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        commit_rows(&mut committer, &store, "b", &[3]);
        commit_rows(&mut committer, &store, "b", &[4]);
        // Gone from the store, as when another tool deleted it.
        let gone = committer.fit.location.key_of(&first).unwrap();
        objects::runtime().unwrap().block_on(store.delete(&gone)).unwrap();

        let failed = compaction(&mut committer, Maintenance::Daily, an_hour()).unwrap_err();

        assert!(failed.contains(gone.as_ref()), "{failed}");
        let live = live_files(&committer);
        assert_eq!(data_of(&live, "a").len(), 2, "host a's files stay");
        assert_eq!(data_of(&live, "b").len(), 1, "host b's are rewritten all the same");
    }

    #[test]
    fn the_listed_files_stay_charged_while_they_are_held() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "b", &[2]);
        let read = committer.fit.metadata.current_snapshot().unwrap().clone();

        let (listed, held) = committer.fit.listed(&read).unwrap();
        assert_eq!(listed.len(), 2);
        assert!(held.bytes() >= size_of_val(listed.as_slice()), "{}", held.bytes());
    }

    #[test]
    fn a_rewrite_keeps_a_column_added_since_the_maintenance_copy_was_made() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = crate::io::settings::IcebergDestinationConfig {
            other_keys: crate::plan::config::OtherKeys::Each,
            ..config(&url, &["host"])
        };
        let route = DataType::Struct(vec![("id".into(), DataType::I64), ("host".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        // The destination's own committer adds a column for a key that arrived.
        let mut writing = self::committer(&url, &config, &route, &store);
        let mut widened = route.clone();
        if let DataType::Struct(fields, _) = &mut widened {
            fields.push(("extra".into(), DataType::Variant));
        }
        writing.widen(&config, &route, &widened).unwrap();
        commit_rows(&mut writing, &store, "a", &[2]);
        committer.reload().unwrap();

        assert_eq!(compaction(&mut committer, Maintenance::Daily, an_hour()), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let mut kept: Vec<(i64, Option<String>)> = Vec::new();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let (ids, extra) = (
                batch.column_by_name("id").unwrap(),
                batch.column_by_name("extra").unwrap(),
            );
            let (ids, extra) = (ids.as_primitive::<Int64Type>(), extra.as_string::<i32>());
            kept.extend((ids.iter().zip(extra.iter())).map(|(id, e)| (id.unwrap(), e.map(String::from))));
        }
        kept.sort();
        assert_eq!(kept, [(1, None), (2, Some("e".to_string()))]);
    }
}
