//! Compaction of an Iceberg table. The table's holder reads the live data files of its current snapshot that its
//! default spec partitions, and the delete files that apply to them, as the spec's scan planning says. It rewrites each
//! group of a partition's small files (`compact::rewrites`) into one file without their deleted rows, and commits it
//! in a `replace` snapshot that deletes the group's files and their deletion vectors. The new file takes the data
//! sequence number of the snapshot it read, so a delete committed after it still applies to its rows. Where the table
//! tracks row lineage, each row keeps its row id and last updated sequence number in the file's own columns for them.
//! A group another writer changed meanwhile is left as it is; the file written for it is an orphan file, which the
//! sweep removes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, parquet_to_arrow_schema};
use roaring::RoaringTreemap;

use super::{IcebergCommitter, WriteSettings, add_totals, snapshot_id};
use crate::io::compact::{self, By, Inherited, Input};
use crate::io::files::MAX_CONFLICT_RETRIES;
use crate::io::iceberg::catalog::CommitFailure;
use crate::io::iceberg::manifest::{self, DataFileEntry, FileContent, Status};
use crate::io::iceberg::metadata::Snapshot;
use crate::io::iceberg::schema::{parquet_annotations, with_field_ids};
use crate::io::parquet::FileWriter;
use crate::io::table::{self, Chore};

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
    /// Whether a delete of `delete` applies to this data file: by the spec's scan planning, a position delete to an
    /// older or same file of its partition, an equality delete to an older file of its partition, or of any partition
    /// when it is unpartitioned.
    fn deleted_by(&self, delete: &Listed, unpartitioned: &HashSet<i32>) -> bool {
        let (data, deletes) = (self.entry.sequence_number, delete.entry.sequence_number);
        let same_partition = delete.spec_id == self.spec_id && delete.entry.partition == self.entry.partition;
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

impl IcebergCommitter {
    /// Rewrites the table's small files as `chore` says, each group in a snapshot of its own, starting none after
    /// `until`. Gives how many groups were rewritten.
    pub(super) fn compact(&mut self, chore: Chore, until: Instant) -> Result<usize, String> {
        let Some(read) = self.metadata.current_snapshot().cloned() else {
            return Ok(0);
        };
        let listed = self.listed(&read)?;
        let unpartitioned: HashSet<i32> = (self.metadata.partition_specs.iter())
            .filter(|s| s.fields.is_empty())
            .map(|s| s.spec_id)
            .collect();
        let (data, deletes): (Vec<Listed>, Vec<Listed>) =
            listed.into_iter().partition(|l| l.entry.content == FileContent::Data);
        let target = WriteSettings::of(&self.metadata.properties, &self.config).file_bytes as u64;
        let small = (data.into_iter())
            .filter(|l| l.spec_id == self.spec.spec_id)
            .map(|l| (format!("{:?}", l.entry.partition), l.entry.file_size_in_bytes as u64, l));
        let mut rewritten = 0;
        for group in compact::rewrites(small, target, chore) {
            if Instant::now() >= until {
                break;
            }
            let applying: Vec<Vec<&Listed>> = (group.iter())
                .map(|file| deletes.iter().filter(|d| file.deleted_by(d, &unpartitioned)).collect())
                .collect();
            if self.rewrite(&read, &group, &applying)? {
                rewritten += 1;
            }
        }
        Ok(rewritten)
    }

    /// The live files of `snapshot`, data and deletes, their sequence numbers explicit.
    fn listed(&self, snapshot: &Snapshot) -> Result<Vec<Listed>, String> {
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
        Ok(listed)
    }

    /// Rewrites `group`, read in `read`, without the rows `deletes` delete of each, into one file, and commits it in
    /// their place. Gives whether the commit landed: false when another writer changed one of the files first.
    fn rewrite(&mut self, read: &Snapshot, group: &[Listed], deletes: &[Vec<&Listed>]) -> Result<bool, String> {
        let lineage = self.metadata.next_row_id().is_some();
        let (written, _) = with_field_ids(&ArrowSchema::empty(), &self.schema)?;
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
        let schema = Arc::new(ArrowSchema::new(fields));
        let at_id = |id: i32| column_of(&schema, id);
        let mut inputs = Vec::new();
        let mut equality: Vec<Vec<(Vec<usize>, Deleted)>> = Vec::new();
        for (file, deletes) in group.iter().zip(deletes) {
            let path = self.location.key_of(&file.entry.file_path)?;
            let size = file.entry.file_size_in_bytes as u64;
            self.has_field_ids(&path, size)?;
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
                by_values.push((columns, self.equality_deleted(&delete.entry)?));
            }
            equality.push(by_values);
            inputs.push(Input {
                deleted: self.positions_deleted(&file.entry, deletes)?,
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
        let settings = WriteSettings::of(&self.metadata.properties, &self.config);
        let writer = FileWriter::of_table(schema.clone(), &settings.options, &parquet_annotations(&self.schema));
        let written = compact::rewrite(
            &self.objects,
            &inputs,
            &schema,
            By::FieldId,
            kept,
            writer,
            &self.subject,
        )?;
        let uri = self.location.at(&written.key);
        let inputs: HashSet<&str> = group.iter().map(|f| f.entry.file_path.as_str()).collect();
        for _ in 0..=MAX_CONFLICT_RETRIES {
            let snapshot_id = snapshot_id();
            let mut entry = DataFileEntry::added(
                snapshot_id,
                uri.clone(),
                group[0].entry.partition.clone(),
                written.rows as i64,
                written.size as i64,
                manifest::stats(&written.metadata, &self.schema, &self.metrics),
            );
            entry.sequence_number = Some(read.sequence_number);
            let Some(snapshot) = self.replace(snapshot_id, read, &inputs, entry, group)? else {
                return Ok(false);
            };
            match self.commit_snapshot(snapshot) {
                Ok(()) => return Ok(true),
                Err(CommitFailure::Conflict) => self.reload()?,
                Err(CommitFailure::Unknown(why) | CommitFailure::Failed(why)) => return Err(why),
            }
        }
        Ok(false)
    }

    /// The snapshot `snapshot_id` on the table's current one, with `entry` in place of the files `inputs` names and the
    /// deletion vectors of them. None when one of `inputs` is no longer live, or another writer added a position delete
    /// that may name one since `read`: rewriting it would lose that delete.
    fn replace(
        &self,
        snapshot_id: i64,
        read: &Snapshot,
        inputs: &HashSet<&str>,
        entry: DataFileEntry,
        group: &[Listed],
    ) -> Result<Option<Snapshot>, String> {
        let Some(parent) = self.metadata.current_snapshot() else {
            return Ok(None);
        };
        let mut held = self.objects.memory.grant();
        let list = manifest::read_manifest_list(&self.get(&parent.manifest_list, &mut held)?)?;
        let mut manifests = vec![self.put_manifest(&self.spec, snapshot_id, std::slice::from_ref(&entry))?];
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
            let spec = (self.metadata.partition_specs.iter())
                .find(|s| s.spec_id == m.partition_spec_id)
                .ok_or_else(|| format!("the table has no partition spec {}", m.partition_spec_id))?;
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
        self.snapshot_of(snapshot_id, manifests, replaced(&entry, &removed, parent))
            .map(Some)
    }

    /// Err when a column of the data file at `path` carries no field id: its rows would be read as nulls.
    fn has_field_ids(&self, path: &object_store::path::Path, size: u64) -> Result<(), String> {
        let mut held = self.objects.memory.grant();
        let footer = table::footer(&self.objects, path, size, &mut held)?;
        let arrow = parquet_to_arrow_schema(footer.file_metadata().schema_descr(), None)
            .map_err(|e| format!("{path} is no Parquet file this writer reads: {e}"))?;
        match arrow
            .fields()
            .iter()
            .find(|f| !f.metadata().contains_key(PARQUET_FIELD_ID_META_KEY))
        {
            Some(field) => Err(format!(
                "{path} holds the column {}, which carries no field id",
                field.name()
            )),
            None => Ok(()),
        }
    }

    /// The positions `deletes` delete of `file`: those of its deletion vector where it has one, else those of its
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
            table::for_each_batch(&self.objects, &path, size, None, |batch| {
                let (paths, positions) = (
                    read_column(&batch, DELETED_FILE_PATH, &path)?,
                    read_column(&batch, DELETED_POS, &path)?,
                );
                let (paths, positions) = (paths.as_string::<i32>(), positions.as_primitive::<Int64Type>());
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

    /// The keys of the rows the equality delete file `delete` deletes, by its `equality_ids` in their order.
    fn equality_deleted(&self, delete: &DataFileEntry) -> Result<Deleted, String> {
        let path = self.location.key_of(&delete.file_path)?;
        let mut deleted = Deleted::new();
        let mut held = self.objects.memory.grant();
        table::for_each_batch(&self.objects, &path, delete.file_size_in_bytes as u64, None, |batch| {
            let columns = (delete.equality_ids.iter())
                .map(|&id| read_column(&batch, id, &path))
                .collect::<Result<Vec<ArrayRef>, String>>()?;
            for row in 0..batch.num_rows() {
                let key = columns
                    .iter()
                    .map(|c| value(c, row))
                    .collect::<Result<Vec<_>, String>>()?;
                let bytes = key.iter().flatten().map(Vec::len).sum::<usize>();
                if deleted.insert(key) {
                    self.objects
                        .grow(&mut held, bytes + size_of::<Vec<Option<Vec<u8>>>>())?;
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

/// A `replace` snapshot's summary: `added` in place of `removed`, the totals carried from `parent`'s.
fn replaced(added: &DataFileEntry, removed: &[DataFileEntry], parent: &Snapshot) -> BTreeMap<String, String> {
    let data = || removed.iter().filter(|e| e.content == FileContent::Data);
    let (files, deletes) = (data().count() as i64, (removed.len() - data().count()) as i64);
    let records: i64 = data().map(|e| e.record_count).sum();
    let size: i64 = removed.iter().map(|e| e.file_size_in_bytes).sum();
    let mut summary = BTreeMap::from([
        ("operation".to_string(), "replace".to_string()),
        ("added-data-files".to_string(), "1".to_string()),
        ("deleted-data-files".to_string(), files.to_string()),
        ("added-records".to_string(), added.record_count.to_string()),
        ("deleted-records".to_string(), records.to_string()),
        ("added-files-size".to_string(), added.file_size_in_bytes.to_string()),
        ("removed-files-size".to_string(), size.to_string()),
        ("removed-delete-files".to_string(), deletes.to_string()),
    ]);
    let totals = [
        ("total-data-files", 1 - files),
        ("total-records", added.record_count - records),
        ("total-files-size", added.file_size_in_bytes - size),
        ("total-delete-files", -deletes),
    ];
    add_totals(&mut summary, Some(parent), &totals);
    summary
}
