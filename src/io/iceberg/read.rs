//! Reading a table's files as a snapshot names them: its manifests, its data files, and the delete files that apply to
//! each. Compaction reads a table to rewrite its files, and a source to send its rows.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use futures_util::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use roaring::RoaringTreemap;

use super::manifest::{self, DataFileEntry, FileContent, ManifestFile};
use super::metadata::{Snapshot, TableMetadata};
use crate::io::compact::{self, By, Inherited, Input};
use crate::io::object_source;
use crate::io::objects::{Location, Objects};
use crate::io::table::{self, Literal};
use crate::memory_bank::MemoryGrant;

/// The most a manifest or manifest list read from the table may hold. Iceberg's writers roll a manifest at 8 MiB by
/// default, and the whole object is held while it is decoded.
const MAX_METADATA_BYTES: u64 = 64 * 1024 * 1024;

/// The most manifests read or written at once for one commit. A merge or a compaction can need many, and each request
/// is a round trip in which another writer may commit first.
pub(super) const REQUESTS_AT_ONCE: usize = 32;

/// The field ids the spec reserves for a row's lineage, and for a position delete file's columns.
const ROW_ID: i32 = 2147483540;
const LAST_UPDATED_SEQUENCE_NUMBER: i32 = 2147483539;
pub(super) const DELETED_FILE_PATH: i32 = 2147483546;
pub(super) const DELETED_POS: i32 = 2147483545;

/// The column a row's last updated sequence number is read into, null where the row inherits it.
pub(super) fn last_updated() -> Field {
    lineage("_last_updated_sequence_number", LAST_UPDATED_SEQUENCE_NUMBER)
}

/// The column a row's id is read into, null where the row inherits it.
pub(super) fn row_id() -> Field {
    lineage("_row_id", ROW_ID)
}

fn lineage(name: &str, id: i32) -> Field {
    let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
    Field::new(name, Arrow::Int64, true).with_metadata(id)
}

/// A file of a snapshot, with the id of the spec its manifest is partitioned by.
pub(super) struct Listed {
    pub(super) spec_id: i32,
    pub(super) entry: DataFileEntry,
}

impl Listed {
    /// Returns the file's partition as text, by which compaction groups files and matches deletes to them. Every NaN
    /// prints alike, and -0.0 prints apart from 0.0.
    pub(super) fn partition(&self) -> String {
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

/// The delete files of a snapshot, by which each of its data files is read without its deleted rows.
pub(super) struct Deletes {
    files: Vec<Listed>,
    /// The specs that partition by nothing.
    unpartitioned: HashSet<i32>,
}

impl Deletes {
    /// `files`, the delete files of a snapshot of `table`.
    pub(super) fn new(files: Vec<Listed>, table: &TableMetadata) -> Deletes {
        let unpartitioned = (table.partition_specs.iter())
            .filter(|s| s.fields.is_empty())
            .map(|s| s.spec_id)
            .collect();
        Deletes { files, unpartitioned }
    }

    /// Those that apply to `file`. Err when one holds its partition as other types than `file` does: its partition's
    /// text may then differ from the file's for one value, and it would not be applied.
    pub(super) fn of(&self, file: &Listed) -> Result<Vec<&Listed>, String> {
        if let Some(delete) = self.files.iter().find(|d| file.typed_apart(d)) {
            return Err(format!(
                "the delete file {} holds its partition as other types than a data file",
                delete.entry.file_path
            ));
        }
        Ok((self.files.iter())
            .filter(|d| file.deleted_by(d, &self.unpartitioned))
            .collect())
    }

    /// How many rows of each data file are known to be deleted, by the file's path. A delete that may cover several
    /// files does not say how many rows it deletes in each, so it is not counted.
    pub(super) fn counts(&self) -> HashMap<&str, i64> {
        let mut counts = HashMap::new();
        for delete in &self.files {
            if let Some(path) = &delete.entry.referenced_data_file {
                *counts.entry(path.as_str()).or_default() += delete.entry.record_count;
            }
        }
        counts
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
type Keys = HashSet<Vec<Option<Vec<u8>>>>;

/// The rows a data file's equality deletes delete: for each delete, the places of its columns in the schema the file is
/// read as, and their values in the rows it deletes.
pub(super) struct EqualityDeleted(Vec<(Vec<usize>, Keys)>);

impl EqualityDeleted {
    /// Which rows of `batch` are not deleted, or None when no equality delete applies to its file.
    pub(super) fn kept(&self, batch: &RecordBatch) -> Result<Option<BooleanArray>, String> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let mut kept = vec![true; batch.num_rows()];
        for (columns, deleted) in &self.0 {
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
    }
}

/// Every column of a delete file.
const EVERY: fn(&Field) -> bool = |_| true;

/// Why an object of the table could not be read.
#[derive(Debug)]
pub(crate) enum ReadFailure {
    /// It is missing or damaged, so no later read can succeed.
    Lost(String),
    /// A later read may succeed.
    Later(String),
}

impl From<ReadFailure> for String {
    fn from(failure: ReadFailure) -> String {
        match failure {
            ReadFailure::Lost(why) | ReadFailure::Later(why) => why,
        }
    }
}

/// A table's files, in the store its location is in.
#[derive(Clone, Copy)]
pub(super) struct Files<'a> {
    pub(super) objects: &'a Objects,
    pub(super) location: &'a Location,
}

impl Files<'_> {
    /// The object at `uri`, whole; its bytes are added to what `held` counts.
    pub(super) fn get(&self, uri: &str, held: &mut MemoryGrant) -> Result<Vec<u8>, ReadFailure> {
        self.objects.runtime.block_on(self.read(uri, &RefCell::new(held)))
    }

    /// The objects at `uris`, in their order. Up to [`REQUESTS_AT_ONCE`] are read at once. Otherwise as [`Files::get`].
    /// Err is the first failure.
    pub(super) fn get_each<'u>(
        &self,
        uris: impl Iterator<Item = &'u str>,
        held: &mut MemoryGrant,
    ) -> Result<Vec<Vec<u8>>, ReadFailure> {
        let held = RefCell::new(held);
        let reads = futures_util::stream::iter(uris.map(|uri| self.read(uri, &held)));
        (self.objects.runtime).block_on(reads.buffered(REQUESTS_AT_ONCE).try_collect())
    }

    async fn read(&self, uri: &str, held: &RefCell<&mut MemoryGrant>) -> Result<Vec<u8>, ReadFailure> {
        let path = self.location.key_of(uri).map_err(ReadFailure::Later)?;
        let store = self.objects.store.clone();
        let reading = |why: &dyn std::fmt::Display| format!("reading {uri}: {why}");
        let read = async {
            let got = store.get(&path).await.map_err(|e| match e {
                object_store::Error::NotFound { .. } => ReadFailure::Lost(reading(&e)),
                _ => ReadFailure::Later(reading(&e)),
            })?;
            if got.meta.size > MAX_METADATA_BYTES {
                let too_large = format!(
                    "holds {} bytes, more than the {MAX_METADATA_BYTES} a manifest may",
                    got.meta.size
                );
                return Err(ReadFailure::Lost(reading(&too_large)));
            }
            // `size as usize` is exact: it is at most MAX_METADATA_BYTES.
            let grown = held.borrow_mut().take_more(got.meta.size as usize);
            grown.map_err(|why| ReadFailure::Later(reading(&why)))?;
            let bytes = got.bytes().await.map_err(|e| ReadFailure::Later(reading(&e)))?;
            Ok(bytes.to_vec())
        };
        let answered = object_source::within(self.objects.stall_after, read).await;
        answered.unwrap_or_else(|why| Err(ReadFailure::Later(reading(&why))))
    }

    /// The manifests `snapshot` lists.
    pub(super) fn manifests(&self, snapshot: &Snapshot, held: &mut MemoryGrant) -> Result<Vec<ManifestFile>, String> {
        manifest::read_manifest_list(&self.get(&snapshot.manifest_list, held)?)
    }

    /// The files `manifest` lists, deleted ones too, their sequence numbers explicit.
    pub(super) fn listed(&self, manifest: &ManifestFile, held: &mut MemoryGrant) -> Result<Vec<Listed>, String> {
        let entries = manifest::read_manifest(&self.get(&manifest.manifest_path, held)?, manifest)?;
        held.take_more(size_of_val(entries.as_slice()))?;
        Ok((entries.into_iter())
            .map(|entry| Listed {
                spec_id: manifest.partition_spec_id,
                entry: entry.without_stats(),
            })
            .collect())
    }

    /// How `file` is read as rows of `schema`, without the rows `deletes` delete, whose size `held` grows by.
    pub(super) fn input(
        &self,
        file: &DataFileEntry,
        deletes: &[&Listed],
        schema: &ArrowSchema,
        by: &By,
        held: &mut MemoryGrant,
    ) -> Result<(Input, EqualityDeleted), String> {
        if !file.file_format.eq_ignore_ascii_case("parquet") {
            return Err(format!(
                "{} is a file of {}, not Parquet",
                file.file_path, file.file_format
            ));
        }
        let at_id = |id: i32| column_of(schema, id);
        let inherited = [
            (ROW_ID, file.first_row_id, true),
            (LAST_UPDATED_SEQUENCE_NUMBER, file.sequence_number, false),
        ];
        let inherited = (inherited.into_iter())
            .filter_map(|(id, base, by_position)| {
                Some(Inherited {
                    column: at_id(id)?,
                    base: base?,
                    by_position,
                })
            })
            .collect();
        let mut by_values = Vec::new();
        for delete in (deletes.iter()).filter(|d| d.entry.content == FileContent::EqualityDeletes) {
            let columns = (delete.entry.equality_ids.iter())
                .map(|&id| {
                    at_id(id).ok_or_else(|| format!("an equality delete names column {id}, not one of the table's own"))
                })
                .collect::<Result<Vec<usize>, String>>()?;
            let types: Vec<&Arrow> = columns.iter().map(|&c| schema.field(c).data_type()).collect();
            by_values.push((columns, self.equality_deleted(&delete.entry, &types, by, held)?));
        }
        let deleted = self.positions_deleted(file, deletes)?;
        held.take_more(deleted.serialized_size())?;
        let input = Input {
            deleted,
            path: self.location.key_of(&file.file_path)?,
            size: file.file_size_in_bytes as u64,
            inherited,
        };
        Ok((input, EqualityDeleted(by_values)))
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
            table::for_each_batch(self.objects, &path, size, EVERY, |batch| {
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
        let bad = || format!("the deletion vector at {offset} in {path} is not one smeltr reads");
        let start = u64::try_from(offset).map_err(|_| bad())?;
        // The blob's size counts the vector's own size and its CRC, 4 bytes each.
        let size = (dv.content_size_in_bytes.and_then(|s| u32::try_from(s - 8).ok())).ok_or_else(bad)?;
        let mut held = self.objects.memory.grant();
        let serialized = compact::stored_vector(self.objects, &path, start, size, &mut held)?.ok_or_else(bad)?;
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
    ) -> Result<Keys, String> {
        let path = self.location.key_of(&delete.file_path)?;
        let mut deleted = Keys::new();
        table::for_each_batch(self.objects, &path, delete.file_size_in_bytes as u64, EVERY, |batch| {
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
                    held.take_more(bytes + size_of::<Vec<Option<Vec<u8>>>>())?;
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
                format!("an equality delete names a column of type {other}, which smeltr cannot compare")
            })?;
            let data = array.to_data();
            let at = (data.offset() + row) * width;
            data.buffers()[0].as_slice()[at..at + width].to_vec()
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
