//! Compaction, as every table format does it: which of a table's data files to rewrite together, and the rewrite
//! itself. A rewrite reads the files, leaves out their deleted rows, fills in the row lineage their rows inherit,
//! conforms their columns to the table's, and writes the rows through the destination's own Parquet writer. It reads
//! sorted files side by side, a row group of each at a time, and merges them into one sorted file (`io::sort`). It
//! reads any others one after another. Each format finds the files, reads their deletes and commits the files that
//! replace them. A table source reads its data files the same way ([`Reading`]) and rewrites none.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt32Array, new_null_array,
};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use object_store::path::Path;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::metadata::ParquetMetaData;
use roaring::RoaringTreemap;
use tokio_util::bytes::Bytes;

use crate::io::files::{PART_BYTES, Upload};
use crate::io::objects::{self, Objects};
use crate::io::parquet::{FileWriter, variant_group};
use crate::io::parquet_variant;
use crate::io::sort::Sorter;
use crate::io::table::{self, Batches, Maintenance};
use crate::memory_bank::{MemoryAccount, MemoryGrant};

/// The data files of `files` to rewrite together. Each group is at most `target` bytes, unless its first `fewest` files
/// add up to more. `files` gives each one's partition, size in bytes, when it was written, and name. A file under three
/// quarters of the target is small, as in Iceberg's own compaction
/// (https://iceberg.apache.org/docs/latest/maintenance/#compact-data-files). A partition's small files are rewritten
/// once they add up to the target or, on the daily run, once there are as many as `fewest` says for it. A file that is
/// `worn` is rewritten too, of any size and even alone. A partition's small files are grouped in the order they were
/// written, so that a new file's rows are close in time, and a query for a time range can skip the other files.
pub(crate) fn rewrites<P: Ord, W: Ord + Copy, F>(
    files: impl IntoIterator<Item = (P, u64, W, F)>,
    target: u64,
    maintenance: Maintenance,
    fewest: impl Fn(&P) -> usize,
    worn: impl Fn(&F) -> bool,
) -> Vec<Vec<F>> {
    let small = target / 4 * 3;
    let mut candidates: BTreeMap<P, Vec<(u64, W, F)>> = BTreeMap::new();
    for (partition, bytes, written, file) in files {
        if bytes < small || worn(&file) {
            candidates.entry(partition).or_default().push((bytes, written, file));
        }
    }
    let mut groups = Vec::new();
    for (partition, mut files) in candidates {
        let fewest = fewest(&partition);
        if maintenance == Maintenance::Hourly && files.iter().map(|(bytes, ..)| bytes).sum::<u64>() < target {
            continue;
        }
        // The files that are not small come last, so that they do not split the small ones into smaller groups.
        files.sort_by_key(|(bytes, written, _)| (*bytes >= small, *written));
        let mut group: Vec<F> = Vec::new();
        let mut filled = 0;
        for (bytes, _, file) in files {
            // A file that is not small is here because it is worn, so it makes a group alone.
            let alone = group.len() == 1 && filled >= small;
            if filled + bytes > target && (group.len() >= fewest || alone) {
                groups.push(std::mem::take(&mut group));
                filled = 0;
            }
            filled += bytes;
            group.push(file);
        }
        if group.len() >= fewest || group.iter().any(&worn) {
            groups.push(group);
        }
    }
    groups
}

/// Whether the `maintenance` run rewrites a file that has lost `deleted` of its `rows`. Only the daily run does, once
/// more than 5% are deleted, as in Delta's own compaction
/// (https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/sources/DeltaSQLConf.scala).
pub(crate) fn worn(maintenance: Maintenance, deleted: i64, rows: i64) -> bool {
    maintenance == Maintenance::Daily && deleted > rows / 20
}

/// How a file's column is found among the table's, and what a column the file lacks reads as: the value `initial`
/// has in one row under its key, or null when it has none.
#[derive(Debug)]
pub(crate) enum By {
    /// By physical name, as Delta does. `initial` has the partition values.
    Name { initial: HashMap<String, ArrayRef> },
    /// By field id, as Iceberg does. `initial` has the initial defaults.
    FieldId { initial: HashMap<String, ArrayRef> },
    /// By field id, as Delta does in a table that maps columns by id. `initial` has the partition values. A column
    /// named in `unmapped` has no field id and is found by that name.
    ColumnId {
        initial: HashMap<String, ArrayRef>,
        unmapped: Vec<String>,
    },
}

impl By {
    fn key<'a>(&self, field: &'a Field) -> Option<&'a str> {
        match self {
            By::Name { .. } => Some(field.name()),
            By::ColumnId { unmapped, .. } if unmapped.contains(field.name()) => Some(field.name()),
            By::FieldId { .. } | By::ColumnId { .. } => {
                field.metadata().get(PARQUET_FIELD_ID_META_KEY).map(String::as_str)
            }
        }
    }

    /// Returns the column `field`, filled for `rows` rows, for a file that lacks it, as `By` says.
    fn lacking(&self, field: &Field, rows: usize) -> Result<ArrayRef, String> {
        let (By::Name { initial } | By::FieldId { initial } | By::ColumnId { initial, .. }) = self;
        let Some(one) = self.key(field).and_then(|key| initial.get(key)) else {
            return Ok(new_null_array(field.data_type(), rows));
        };
        let repeated =
            arrow_select::take::take(one, &UInt32Array::from(vec![0; rows]), None).map_err(|e| e.to_string())?;
        // A struct's initial default is `{}`, whose fields each take their own initial default
        // (`iceberg::schema::initial_defaults`).
        self.conform(&repeated, field.data_type())
    }

    /// Returns `array` as a column of type `to`, as the table's format reads a file's column (`conform`, widening as
    /// `widen` says).
    pub(crate) fn conform(&self, array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
        conform(array, to, self, &|a, to| self.widen(a, to))
    }

    /// Returns `array`, a column of a file written before the table widened its type, as the table's type `to`. Err when
    /// the table's format does not allow that widening (`widens`), or a value does not fit `to`.
    fn widen(&self, array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
        let from = array.data_type();
        if !widens(from, to, !matches!(self, By::FieldId { .. })) {
            return Err(format!(
                "a column is {from} in a file and {to} in the table, which does not widen it so"
            ));
        }
        cast(array, to)
    }
}

/// Whether a column of type `from` may become the wider type `to`: in Delta, when `delta`, by its type widening
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#type-widening), and otherwise in Iceberg, by its type
/// promotion (https://iceberg.apache.org/spec/#schema-evolution). A narrower integer becomes a wider one in both.
pub(crate) fn widens(from: &Arrow, to: &Arrow, delta: bool) -> bool {
    use Arrow::{Date32, Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, Null, Timestamp};
    use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
    match (from, to) {
        (Int8, Int16 | Int32 | Int64) | (Int16, Int32 | Int64) | (Int32, Int64) | (Float32, Float64) => true,
        // Delta's `Decimal(p + k1, s + k2)` where `k1 >= k2 >= 0`, and Iceberg's wider precision with the same scale.
        (Decimal128(p, s), Decimal128(q, t)) if delta => {
            t >= s && i16::from(*q) - i16::from(*p) >= i16::from(*t) - i16::from(*s)
        }
        (Decimal128(p, s), Decimal128(q, t)) => q > p && s == t,
        (Int8 | Int16 | Int32, Float64) | (Date32, Timestamp(Microsecond, None)) => delta,
        // Delta's `Decimal(10 + k1, k2)` and `Decimal(20 + k1, k2)` where `k1 >= k2 >= 0`.
        (Int8 | Int16 | Int32, Decimal128(p, s)) => delta && i16::from(*p) - i16::from(*s) >= 10,
        (Int64, Decimal128(p, s)) => delta && i16::from(*p) - i16::from(*s) >= 20,
        (Date32, Timestamp(Nanosecond, None)) | (Null, _) => !delta,
        _ => false,
    }
}

/// Returns `array`, a file's column, as the table's type `to`. Err when a value does not fit it.
pub(crate) fn cast(array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
    let fails = arrow_cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    arrow_cast::cast_with_options(array, to, &fails).map_err(|e| {
        format!(
            "a file has a column of type {} that cannot be read as {to}: {e}",
            array.data_type()
        )
    })
}

/// Returns `array` as a column of type `to`. Fields are matched `by`. A struct field `array` lacks takes what `by`
/// gives it, and one `to` lacks is dropped. Any other difference of type is `differ`'s to settle, and Err is `differ`'s.
/// Err too when a struct field of `array` has no key to be matched by.
pub(crate) fn conform(
    array: &ArrayRef,
    to: &Arrow,
    by: &By,
    differ: &impl Fn(&ArrayRef, &Arrow) -> Result<ArrayRef, String>,
) -> Result<ArrayRef, String> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    match (array.data_type(), to) {
        (Arrow::Struct(_), Arrow::Struct(_)) if *to == variant_group() => {
            parquet_variant::whole(array).map_err(|e| format!("a variant column: {e}"))
        }
        (Arrow::Struct(from), Arrow::Struct(fields)) => {
            let s = array.as_struct();
            // Its values would be lost: no field of `to` matches it.
            if let Some(unkeyed) = from.iter().find(|c| by.key(c).is_none()) {
                return Err(format!("a file's field {} carries no field id", unkeyed.name()));
            }
            let children = (fields.iter())
                .map(
                    |f| match from.iter().position(|c| by.key(c).is_some() && by.key(c) == by.key(f)) {
                        Some(at) => conform(s.column(at), f.data_type(), by, differ),
                        None => by.lacking(f, s.len()),
                    },
                )
                .collect::<Result<Vec<_>, String>>()?;
            let conformed = StructArray::try_new_with_length(fields.clone(), children, s.nulls().cloned(), s.len())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        // A list's or a map's struct fields are matched as a struct column's are. A cast would match them by place,
        // which could put an old field's values in a new one.
        (Arrow::List(_), Arrow::List(element)) => {
            let list = array.as_list::<i32>();
            let values = conform(list.values(), element.data_type(), by, differ)?;
            let conformed = ListArray::try_new(element.clone(), list.offsets().clone(), values, list.nulls().cloned())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        (Arrow::Map(..), Arrow::Map(entries, sorted)) => {
            let Arrow::Struct(parts) = entries.data_type() else {
                unreachable!("a map's entries are a struct");
            };
            let map = array.as_map();
            // By place, because a file may give a map's key and value any name, and Delta need not give them field ids.
            let columns = (map.entries().columns().iter().zip(parts))
                .map(|(column, part)| conform(column, part.data_type(), by, differ))
                .collect::<Result<Vec<_>, String>>()?;
            let conformed = StructArray::try_new(parts.clone(), columns, map.entries().nulls().cloned())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            let conformed = MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                conformed,
                map.nulls().cloned(),
                *sorted,
            )
            .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        _ => differ(array, to),
    }
}

/// A column a table fills in for each row that holds null: Iceberg's row lineage, or Delta's row tracking.
#[derive(Clone, Debug)]
pub(crate) struct Inherited {
    /// The column's place in the table's schema.
    pub(crate) column: usize,
    /// What a null takes: `base` plus the row's position in its file, or `base` alone.
    pub(crate) base: i64,
    pub(crate) by_position: bool,
}

/// The number a serialized deletion vector starts with, little-endian. Iceberg's deletion vectors take Delta's format
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-format).
const DV_MAGIC: u32 = 1681511377;

/// Returns the positions a serialized deletion vector names. The vector is the magic, then a 64-bit Roaring bitmap in
/// its portable format. None when `serialized` is no deletion vector.
pub(crate) fn deleted_positions(serialized: &[u8]) -> Option<RoaringTreemap> {
    let bitmap = serialized.strip_prefix(&DV_MAGIC.to_le_bytes()[..])?;
    RoaringTreemap::deserialize_from(bitmap).ok()
}

/// Returns the `size` bytes of the deletion vector stored at `start` of the object at `path`, which follow a 4-byte
/// big-endian size. None when that size is not `size`.
pub(crate) fn stored_vector(
    objects: &Objects,
    path: &Path,
    start: u64,
    size: u32,
    held: &mut MemoryGrant,
) -> Result<Option<Bytes>, String> {
    let range = start..start + 4 + u64::from(size);
    let bytes = objects
        .ranges(path, std::slice::from_ref(&range), held)?
        .pop()
        .unwrap_or_default();
    Ok((bytes.get(..4) == Some(&size.to_be_bytes()[..])).then(|| bytes.slice(4..)))
}

/// One data file to read.
pub(crate) struct Input {
    pub(crate) path: Path,
    pub(crate) size: u64,
    /// The positions of the file's deleted rows.
    pub(crate) deleted: RoaringTreemap,
    /// The columns whose nulls the file's rows inherit a value for.
    pub(crate) inherited: Vec<Inherited>,
}

/// How a table reads one of its data files.
pub(crate) struct Reading<'a, K> {
    pub(crate) input: &'a Input,
    /// The columns to read, as the table types them.
    pub(crate) schema: &'a Arc<ArrowSchema>,
    /// How the file's columns are matched to `schema`'s.
    pub(crate) by: &'a By,
    /// The most rows a batch holds.
    pub(crate) rows_per_batch: usize,
    /// Whether a timestamp of any unit is read into a timestamp column of the table, one with no zone being in UTC.
    /// Writers store a table's timestamps in units and with zones the table's own type does not name. A rewrite leaves
    /// this off and refuses a file whose timestamps are of another type than the table's. An INT96 timestamp is read as
    /// microseconds with no zone, so a rewrite accepts an INT96 file in a column of that type.
    pub(crate) any_timestamp: bool,
    /// Which rows of a batch of `schema` to keep of those `input` does not delete, or None for all of them.
    pub(crate) kept: K,
}

impl<K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>> Reading<'_, K> {
    /// Calls `each` with the file's live rows, a batch at a time, as rows of `schema`: neither deleted nor dropped by
    /// `kept`. A batch may be empty. `hold` is told what the read holds, as [`Batches::open`] says. Err when the file
    /// cannot be read or conformed.
    pub(crate) fn rows<E: From<String>>(
        &self,
        objects: &Objects,
        mut hold: impl FnMut(usize) -> Result<(), E>,
        mut each: impl FnMut(RecordBatch) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut live = self.open(objects, &mut hold)?;
        while let Some(batch) = live.next(&mut hold)? {
            each(batch)?;
        }
        Ok(())
    }

    /// Opens the file for its live rows to be read as [`Reading::rows`] reads them.
    fn open<'a, E: From<String>>(
        &'a self,
        objects: &'a Objects,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Live<'a, K>, E> {
        // A column with no key is read, so `conform` refuses the file rather than lose its values.
        let wanted = |column: &Field| {
            let key = self.by.key(column);
            key.is_none() || self.schema.fields().iter().any(|f| self.by.key(f) == key)
        };
        let (path, size) = (&self.input.path, self.input.size);
        Ok(Live {
            batches: Batches::open(objects, path, size, wanted, self.rows_per_batch, hold)?,
            reading: self,
            table: Arrow::Struct(self.schema.fields().clone()),
            position: 0,
        })
    }

    /// The live rows of `batch`, whose first row is at position `from` of its file, as rows of `table`.
    fn live(&self, batch: RecordBatch, from: u64, table: &Arrow) -> Result<RecordBatch, String> {
        let batch: ArrayRef = Arc::new(StructArray::from(batch));
        let batch = conform(&batch, table, self.by, &|array, to| match (array.data_type(), to) {
            (Arrow::Timestamp(_, zone), Arrow::Timestamp(unit, _)) if self.any_timestamp => {
                let units = cast(array, &Arrow::Timestamp(*unit, zone.clone()))?;
                // A file's timestamp is in UTC, or has no zone and is read as if it were, so its count stands.
                let zoned = units.into_data().into_builder().data_type(to.clone()).build();
                zoned.map(arrow_array::make_array).map_err(|e| e.to_string())
            }
            _ => self.by.widen(array, to),
        })?;
        let mut columns = batch.as_struct().columns().to_vec();
        for inherited in &self.input.inherited {
            columns[inherited.column] = filled(&columns[inherited.column], inherited, from);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.len()));
        let batch =
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options).map_err(|e| e.to_string())?;
        let kept = (self.kept)(&batch)?;
        let live: BooleanArray = (0..batch.num_rows())
            .map(|row| {
                let deleted = self.input.deleted.contains(from + row as u64);
                Some(!deleted && kept.as_ref().is_none_or(|k| k.value(row)))
            })
            .collect();
        arrow_select::filter::filter_record_batch(&batch, &live).map_err(|e| e.to_string())
    }
}

/// A file's live rows, read a batch at a time.
struct Live<'a, K> {
    reading: &'a Reading<'a, K>,
    batches: Batches<'a>,
    /// The table's columns, as a struct.
    table: Arrow,
    /// The place in the file of the next batch's first row.
    position: u64,
}

impl<K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>> Live<'_, K> {
    fn next<E: From<String>>(
        &mut self,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Option<RecordBatch>, E> {
        let Some(batch) = self.batches.next(hold)? else {
            return Ok(None);
        };
        let from = self.position;
        self.position += batch.num_rows() as u64;
        Ok(Some(self.reading.live(batch, from, &self.table)?))
    }
}

/// A file a rewrite wrote: its key, size, rows and Parquet metadata.
pub(crate) struct Rewritten {
    pub(crate) key: String,
    pub(crate) size: u64,
    pub(crate) rows: u64,
    /// How many of [`Rewrite::inputs`], from the first, its rewrite took: all of them, or, for sorted ones, as many as
    /// fit in memory beside the file being written, and at least two.
    pub(crate) inputs: usize,
    /// Whether its rows are in the table's order.
    pub(crate) sorted: bool,
    pub(crate) metadata: ParquetMetaData,
}

/// The most sorted files one rewrite merges.
pub(crate) const MERGED_FILES: usize = 32;

/// The most memory a rewrite's row group uses before it ends, even if the table sets a larger row group size. A rewrite
/// that asked for more memory than the worker has would fail every time. The upload and the inputs use the rest.
fn most_of_row_group(memory: &MemoryAccount) -> usize {
    memory.most() / 4
}

/// A rewrite of `inputs`: their live rows, as rows of `schema` matched by `by`, without each row `kept`
/// drops. `kept` is given each input's place.
pub(crate) struct Rewrite<'a, K> {
    pub(crate) objects: &'a Objects,
    pub(crate) inputs: &'a [Input],
    pub(crate) schema: &'a Arc<ArrowSchema>,
    pub(crate) by: &'a By,
    pub(crate) kept: K,
    /// The order every input is sorted in, which the file keeps; None to write the inputs one after another.
    pub(crate) sorter: Option<&'a Sorter>,
    /// The destination, as its lines name it.
    pub(crate) subject: &'a str,
}

impl<K: Fn(usize, &RecordBatch) -> Result<Option<BooleanArray>, String>> Rewrite<'_, K> {
    /// Writes the rows through `writer` to a new file beside the first input. Returns the file written. A file of no rows
    /// is deleted again, because no commit adds it, and is returned with 0 rows. Err when an input cannot be read or
    /// conformed, or the file cannot be written or deleted.
    pub(crate) fn write(&self, writer: FileWriter) -> Result<Rewritten, String> {
        let memory = &self.objects.memory;
        // The row group in progress and its codecs, and in the upload the one before it and a part that is not full yet.
        let row_group = writer.row_group_room().min(most_of_row_group(memory));
        let file_holds = 2 * row_group + writer.most_codec_bytes() + PART_BYTES;
        // The memory a refused try asked for counts as in use (`Objects::waiting`), so the next try merges fewer files.
        let room = memory.largest().saturating_sub(memory.held() + file_holds);
        let mut file = self.new_file(writer)?;
        let write = |batch| file.write(batch).map(|_| ());
        let (inputs, sorted) = match self.sorter {
            Some(sorter) => self.merge(sorter, room, write)?,
            None => self.append(write).map(|()| (self.inputs.len(), false))?,
        };
        let written = file.finish(inputs, sorted)?;
        if written.rows == 0 {
            self.objects.delete(&Path::from(written.key.as_str()))?;
        }
        Ok(written)
    }

    /// Writes the rows to new files beside the first input, each through a writer from `writer`, which sorts its rows. A
    /// file ends when its row group does, so each is sorted as a whole. Returns the files written, none when there are no
    /// rows. Err as for [`Rewrite::write`].
    pub(crate) fn sort(&self, writer: impl Fn() -> FileWriter) -> Result<Vec<Rewritten>, String> {
        let mut written = Vec::new();
        let mut open: Option<NewFile> = None;
        self.append(|batch| {
            if batch.num_rows() == 0 {
                return Ok(());
            }
            let mut file = match open.take() {
                Some(file) => file,
                None => self.new_file(writer())?,
            };
            match file.write(batch)? {
                true => written.push(file.finish(self.inputs.len(), true)?),
                false => open = Some(file),
            }
            Ok(())
        })?;
        if let Some(file) = open {
            written.push(file.finish(self.inputs.len(), true)?);
        }
        Ok(written)
    }

    /// Starts a new file beside the first input, written through `writer`.
    fn new_file(&self, writer: FileWriter) -> Result<NewFile<'_>, String> {
        let objects = self.objects;
        let key = match self.inputs[0].path.as_ref().rsplit_once('/') {
            Some((folder, _)) => format!("{folder}/{}.parquet", objects::object_id()),
            None => format!("{}.parquet", objects::object_id()),
        };
        let upload = Upload::new(
            objects.store.clone(),
            objects.runtime.clone(),
            objects.stall_after,
            1,
            Default::default(),
            self.subject,
            &key,
        )?;
        Ok(NewFile {
            objects,
            held: objects.memory.grant(),
            key,
            writer,
            upload,
            size: 0,
        })
    }

    /// How the input at `at` is read.
    fn reading(
        &self,
        at: usize,
        rows_per_batch: usize,
    ) -> Reading<'_, impl Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>> {
        Reading {
            input: &self.inputs[at],
            schema: self.schema,
            by: self.by,
            rows_per_batch,
            any_timestamp: false,
            kept: move |batch: &RecordBatch| (self.kept)(at, batch),
        }
    }

    /// Gives `write` the inputs' rows, one input after another.
    fn append(&self, mut write: impl FnMut(RecordBatch) -> Result<(), String>) -> Result<(), String> {
        for at in 0..self.inputs.len() {
            let mut read = self.objects.memory.grant();
            let hold = |bytes| self.objects.resize(&mut read, bytes);
            self.reading(at, table::ROWS_PER_BATCH)
                .rows(self.objects, hold, &mut write)?;
        }
        Ok(())
    }

    /// Gives `write` the rows of the first inputs merged in `sorter`'s order. Returns how many inputs it merged, as many
    /// as fit in `room` bytes with a part of each in memory at once, and whether their rows came out sorted
    /// ([`Sorter::merge`]).
    fn merge(
        &self,
        sorter: &Sorter,
        mut room: usize,
        write: impl FnMut(RecordBatch) -> Result<(), String>,
    ) -> Result<(usize, bool), String> {
        let rows_per_batch = (8 * table::ROWS_PER_BATCH / self.inputs.len()).min(table::ROWS_PER_BATCH);
        let readings: Vec<_> = (0..self.inputs.len())
            .map(|at| self.reading(at, rows_per_batch))
            .collect();
        let mut inputs = Vec::new();
        for reading in &readings {
            let mut read = self.objects.memory.grant();
            let live = reading.open(self.objects, &mut |bytes| self.objects.resize(&mut read, bytes))?;
            let (decoded, most) = (live.batches.decoded_bytes(), live.batches.most_bytes());
            if inputs.len() >= 2 && most > room {
                break;
            }
            room = room.saturating_sub(most);
            inputs.push((live, read, decoded));
        }
        let merged = inputs.len();
        let next = |at: usize| {
            let (live, read, decoded) = &mut inputs[at];
            live.next(&mut |bytes| self.objects.resize(read, bytes + *decoded))
        };
        Ok((merged, sorter.merge(merged, next, write)?))
    }
}

/// A file a rewrite is writing.
struct NewFile<'a> {
    objects: &'a Objects,
    key: String,
    writer: FileWriter,
    upload: Upload,
    /// The bytes given to `upload` so far.
    size: usize,
    held: MemoryGrant,
}

impl NewFile<'_> {
    /// Writes `batch`. Returns whether it filled the row group in progress. That row group then ends here, except when the
    /// writer sorts its rows: then the caller must end the whole file.
    fn write(&mut self, batch: RecordBatch) -> Result<bool, String> {
        let most = most_of_row_group(&self.objects.memory);
        self.writer.write_batch(batch);
        let full = self.writer.row_group_room() == 0 || self.writer.in_progress_bytes() >= most;
        if full && !self.writer.is_sorted() {
            let group = self.writer.take_row_group();
            self.size += group.len();
            self.upload.write(group)?;
        }
        let in_progress = self.writer.in_progress_bytes();
        // Rows stay in memory until their sorted copy is written.
        let copy = if self.writer.is_sorted() { in_progress } else { 0 };
        let holds = in_progress + copy + self.writer.codec_bytes() + self.upload.pending();
        self.objects.resize(&mut self.held, holds)?;
        Ok(full)
    }

    /// Ends the file. It has the rows of the first `inputs` inputs, in the table's order when `sorted`.
    fn finish(mut self, inputs: usize, sorted: bool) -> Result<Rewritten, String> {
        let rows = self.writer.rows();
        let (tail, written) = self.writer.finish();
        self.size += tail.len();
        self.upload.write(tail)?;
        self.upload.finish()?;
        Ok(Rewritten {
            key: self.key,
            size: self.size as u64,
            rows,
            inputs,
            sorted,
            metadata: written.metadata,
        })
    }
}

/// Returns `column`, a 64-bit integer column, with its nulls filled as `inherited` says, for rows from position `from`
/// of their file on.
fn filled(column: &ArrayRef, inherited: &Inherited, from: u64) -> ArrayRef {
    let longs = column.as_primitive::<Int64Type>();
    let values: Int64Array = (0..longs.len())
        .map(|row| match longs.is_valid(row) {
            true => Some(longs.value(row)),
            false if inherited.by_position => Some(inherited.base + (from + row as u64) as i64),
            false => Some(inherited.base),
        })
        .collect();
    Arc::new(values)
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use object_store::ObjectStoreExt;

    use super::*;
    use crate::io::parquet::RowGroups;
    use crate::io::table::ROW_GROUPS;

    #[test]
    fn variants_another_engine_shredded_are_made_whole() {
        use ::parquet_variant::{Variant, VariantBuilderExt};
        use parquet_variant_compute::{VariantArray, VariantArrayBuilder, shred_variant};
        let mut variants = VariantArrayBuilder::new(4);
        // `a` fits its typed column, and `b` stays in the value beside it.
        (variants.new_object().with_field("a", 1i64).with_field("b", "x")).finish();
        // `a` does not fit it.
        variants.new_object().with_field("a", "one").finish();
        variants.append_variant(Variant::from("no object"));
        variants.append_null();
        let variants = variants.build();
        let a = Arrow::Struct(vec![Field::new("a", Arrow::Int64, true)].into());
        let shredded: ArrayRef = Arc::new(shred_variant(&variants, &a).unwrap().into_inner());
        assert!(shredded.as_struct().column_by_name("typed_value").is_some());

        for by in [
            By::Name {
                initial: HashMap::new(),
            },
            By::FieldId {
                initial: HashMap::new(),
            },
        ] {
            let whole = by.conform(&shredded, &variant_group()).unwrap();
            assert_eq!(whole.data_type(), &variant_group());
            let whole = VariantArray::try_new(&whole).unwrap();
            assert!(whole.iter().eq(variants.iter()), "{by:?}");
        }
    }

    #[test]
    fn a_worn_file_of_any_size_is_rewritten_even_alone() {
        let worn = |file: &&str| file.starts_with("worn");
        let files = [
            ("a", 200, 1, "worn large"),
            ("a", 200, 2, "large"),
            ("b", 10, 3, "worn small"),
            // A worn file joins the small files of its partition, up to the target, and comes after them.
            ("c", 80, 4, "worn 1"),
            ("c", 10, 5, "small 1"),
            ("c", 90, 6, "worn 2"),
            ("c", 5, 7, "small 2"),
            // A small file that is worn waits for the next one, as any small file does.
            ("d", 40, 8, "worn 3"),
            ("d", 70, 9, "small 3"),
        ];
        assert_eq!(
            rewrites(files, 100, Maintenance::Daily, |_| 2, worn),
            [
                vec!["worn large"],
                vec!["worn small"],
                vec!["small 1", "small 2", "worn 1"],
                vec!["worn 2"],
                vec!["worn 3", "small 3"]
            ]
        );
        // Where no file is small, each worn file is rewritten alone.
        assert_eq!(
            rewrites(files, 1, Maintenance::Daily, |_| 2, worn),
            [["worn large"], ["worn small"], ["worn 1"], ["worn 2"], ["worn 3"]]
        );
    }

    #[test]
    fn a_file_is_worn_daily_once_more_than_5_percent_of_its_rows_are_deleted() {
        for (deleted, rows, expected) in [
            (5, 100, false),
            (6, 100, true),
            (1, 20, false),
            (1, 19, true),
            (0, 1, false),
        ] {
            let worn = |maintenance| worn(maintenance, deleted, rows);
            assert_eq!(worn(Maintenance::Daily), expected, "{deleted} of {rows}");
            assert!(!worn(Maintenance::Hourly), "{deleted} of {rows}");
        }
    }

    #[test]
    fn small_files_are_rewritten_by_partition_hourly_once_they_fill_the_target_and_daily_once_there_are_two() {
        let files = [
            // Small, filling the target of 100 between them.
            ("a", 40, 1, "a1"),
            ("a", 30, 2, "a2"),
            ("a", 20, 3, "a3"),
            ("a", 10, 4, "a4"),
            // Not small.
            ("a", 75, 5, "a5"),
            // Two small files short of the target.
            ("b", 10, 1, "b1"),
            ("b", 20, 2, "b2"),
            // A small file alone.
            ("c", 10, 1, "c1"),
        ];
        assert_eq!(
            rewrites(files, 100, Maintenance::Hourly, |_| 2, |_| false),
            [vec!["a1", "a2", "a3", "a4"]]
        );
        assert_eq!(
            rewrites(files, 100, Maintenance::Daily, |_| 2, |_| false),
            [vec!["a1", "a2", "a3", "a4"], vec!["b1", "b2"]]
        );
        // A group closes before the file that would take it past the target, and a file left alone stays.
        let files = [("a", 60, 1, "a1"), ("a", 60, 2, "a2"), ("a", 60, 3, "a3")];
        assert_eq!(
            rewrites(files, 100, Maintenance::Hourly, |_| 2, |_| false),
            [vec!["a1", "a2"]]
        );
        // Where one file is worth rewriting, it is due daily, and is taken from the end of a larger group too.
        let files = files.into_iter().chain([("b", 10, 1, "b1"), ("c", 80, 1, "c1")]);
        assert_eq!(
            rewrites(files.clone(), 100, Maintenance::Daily, |_| 1, |_| false),
            [vec!["a1"], vec!["a2"], vec!["a3"], vec!["b1"]]
        );
        assert_eq!(
            rewrites(files, 100, Maintenance::Hourly, |_| 1, |_| false),
            [vec!["a1"], vec!["a2"], vec!["a3"]]
        );
    }

    #[test]
    fn a_partition_s_files_are_grouped_in_the_order_they_were_written() {
        let files = [
            ("a", 60, 5, "a5"),
            ("a", 10, 4, "a4"),
            ("a", 60, 1, "a1"),
            ("a", 10, 6, "a6"),
            ("b", 60, 3, "b3"),
            ("a", 60, 3, "a3"),
            ("b", 10, 1, "b1"),
            ("a", 10, 2, "a2"),
        ];
        assert_eq!(
            rewrites(files, 100, Maintenance::Daily, |_| 2, |_| false),
            [vec!["a1", "a2"], vec!["a3", "a4"], vec!["a5", "a6"], vec!["b1", "b3"]]
        );
    }

    fn objects() -> Objects {
        Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: std::time::Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
            room: None,
        }
    }

    fn put(objects: &Objects, name: &str, batch: &RecordBatch) -> Input {
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        put_bytes(objects, name, bytes)
    }

    fn put_bytes(objects: &Objects, name: &str, bytes: Vec<u8>) -> Input {
        let size = bytes.len() as u64;
        let path = Path::from(name);
        objects
            .runtime
            .block_on(objects.store.put(&path, bytes.into()))
            .unwrap();
        Input {
            path,
            size,
            deleted: RoaringTreemap::new(),
            inherited: Vec::new(),
        }
    }

    /// The Iceberg and Delta pages quote this text under Compaction errors.
    #[test]
    fn a_damaged_file_gives_an_error_that_the_docs_quote() {
        let schema = Arc::new(ArrowSchema::new(vec![longs("n")]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))]).unwrap();
        let snappy = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build();
        let mut whole = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut whole, batch.schema(), Some(snappy)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let end = whole.len();
        let objects = objects();
        for damaged in [
            // The page's header, then its compressed values.
            4..24,
            end / 4..end / 2,
            // The metadata, then the magic number after it.
            end - 100..end - 8,
            end - 4..end,
        ] {
            let mut bytes = whole.clone();
            bytes[damaged.clone()].fill(0xff);
            let input = put_bytes(&objects, "t/damaged.parquet", bytes);
            let read = table::for_each_batch(&objects, &input.path, input.size, |_| true, |_| Ok(()));
            let why = read.unwrap_err();
            let quoted = "could not read t/damaged.parquet as Parquet: ";
            assert!(why.starts_with(quoted), "{damaged:?} of {end}: {why}");
        }
    }

    fn longs(name: &str) -> Field {
        Field::new(name, Arrow::Int64, true)
    }

    #[test]
    fn a_maps_key_and_value_are_matched_by_place_whatever_a_file_names_them() {
        let entries = |key: &str, value: &str| {
            let parts = vec![
                Field::new(key, Arrow::Utf8, false),
                Field::new(value, Arrow::Int64, true),
            ];
            Arc::new(Field::new("entries", Arrow::Struct(parts.into()), false))
        };
        let (file, table) = (entries("keys", "values"), entries("key", "value"));
        let Arrow::Struct(parts) = file.data_type() else {
            unreachable!("entries are a struct");
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(arrow_array::StringArray::from(vec!["k"])),
            Arc::new(Int64Array::from(vec![7])),
        ];
        let entries_array = StructArray::new(parts.clone(), columns, None);
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([1]);
        let map = MapArray::try_new(file, offsets, entries_array, None, false).unwrap();
        for by in [
            By::Name {
                initial: HashMap::new(),
            },
            By::FieldId {
                initial: HashMap::new(),
            },
        ] {
            let to = Arrow::Map(table.clone(), false);
            let conformed = by.conform(&(Arc::new(map.clone()) as ArrayRef), &to).unwrap();
            let entries = conformed.as_map().entries();
            assert_eq!(entries.column(0).as_string::<i32>().value(0), "k", "{by:?}");
            assert_eq!(
                entries.column(1).as_primitive::<Int64Type>().values().to_vec(),
                [7],
                "{by:?}"
            );
        }
    }

    #[test]
    fn a_struct_in_a_list_or_a_map_has_its_fields_matched_by_name_or_field_id() {
        let with_id = |name: &str, id: &str| {
            let field = Field::new(name, Arrow::Utf8, true);
            field.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]))
        };
        let strings = |values: &[&str]| Arc::new(arrow_array::StringArray::from(values.to_vec())) as ArrayRef;
        // A file's struct `{a, b}`. The table dropped `b` and added `c`. Matched by field id, the table also renamed
        // `a` to `x`.
        let file = [with_id("a", "1"), with_id("b", "2")];
        let row = |fields: &[Field]| arrow_schema::Fields::from(fields.to_vec());
        let structs = StructArray::new(row(&file), vec![strings(&["a0", "a1"]), strings(&["b0", "b1"])], None);
        let list_of = |fields: &[Field]| Field::new_list_field(Arrow::Struct(row(fields)), true);
        let list = ListArray::try_new(
            Arc::new(list_of(&file)),
            arrow_buffer::OffsetBuffer::from_lengths([2]),
            Arc::new(structs.clone()),
            None,
        )
        .unwrap();
        let entries_of = |fields: &[Field]| {
            let id = |field: Field, id: &str| {
                field.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]))
            };
            let value = id(Field::new("value", Arrow::Struct(row(fields)), true), "11");
            Arc::new(Field::new(
                "entries",
                Arrow::Struct(vec![id(Field::new("key", Arrow::Utf8, false), "10"), value].into()),
                false,
            ))
        };
        let entries = StructArray::new(
            match entries_of(&file).data_type() {
                Arrow::Struct(fields) => fields.clone(),
                _ => unreachable!("entries are a struct"),
            },
            vec![strings(&["k0", "k1"]), Arc::new(structs)],
            None,
        );
        let map = MapArray::try_new(
            entries_of(&file),
            arrow_buffer::OffsetBuffer::from_lengths([2]),
            entries,
            None,
            false,
        )
        .unwrap();
        for (by, table) in [
            (
                By::Name {
                    initial: HashMap::new(),
                },
                [with_id("a", "1"), with_id("c", "3")],
            ),
            (
                By::FieldId {
                    initial: HashMap::new(),
                },
                [with_id("x", "1"), with_id("c", "3")],
            ),
        ] {
            let lists = by
                .conform(
                    &(Arc::new(list.clone()) as ArrayRef),
                    &Arrow::List(Arc::new(list_of(&table))),
                )
                .unwrap();
            let maps = by
                .conform(
                    &(Arc::new(map.clone()) as ArrayRef),
                    &Arrow::Map(entries_of(&table), false),
                )
                .unwrap();
            for values in [
                lists.as_list::<i32>().values().clone(),
                maps.as_map().entries().column(1).clone(),
            ] {
                let values = values.as_struct();
                let kept: Vec<_> = values.column(0).as_string::<i32>().iter().collect();
                assert_eq!(kept, [Some("a0"), Some("a1")], "{by:?}");
                assert_eq!(values.column(1).null_count(), 2, "`c` is not `b`: {by:?}");
            }
        }
    }

    #[test]
    fn a_rewrite_keeps_live_rows_in_the_tables_columns_with_their_inherited_values() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id"), longs("added")]));
        let older = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![longs("v")])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let newer = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![4, 5, 6])),
                Arc::new(Int64Array::from(vec![Some(40), None, None])),
                Arc::new(Int64Array::from(vec![Some(7), Some(7), None])),
            ],
        )
        .unwrap();
        // The older file lacks the lineage columns, so every row inherits; its second row is deleted.
        let mut older = put(&objects, "t/a.parquet", &older);
        older.deleted.insert(1);
        older.inherited = vec![
            Inherited {
                column: 1,
                base: 100,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 3,
                by_position: false,
            },
        ];
        let mut newer = put(&objects, "t/b.parquet", &newer);
        newer.inherited = vec![
            Inherited {
                column: 1,
                base: 200,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 8,
                by_position: false,
            },
        ];
        let writer = FileWriter::of_table(
            schema.clone(),
            &crate::io::settings::Compression::Snappy.into(),
            &[],
            None,
            ROW_GROUPS,
        );
        // An equality delete drops v = 5.
        let kept = |_: usize, batch: &RecordBatch| {
            let v = batch.column(0).as_primitive::<Int64Type>();
            Ok(Some(v.iter().map(|v| Some(v != Some(5))).collect()))
        };
        let inputs = [older, newer];
        let written = Rewrite {
            objects: &objects,
            inputs: &inputs,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            kept,
            sorter: None,
            subject: "lake",
        }
        .write(writer)
        .unwrap();
        assert_eq!(written.rows, 4);
        let bytes = objects
            .runtime
            .block_on(async {
                objects
                    .store
                    .get(&Path::from(written.key.as_str()))
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
        assert_eq!(written.size, bytes.len() as u64);
        let read: Vec<RecordBatch> = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let column = |i: usize| -> Vec<i64> {
            read.iter()
                .flat_map(|b| b.column(i).as_primitive::<Int64Type>().values().to_vec())
                .collect()
        };
        assert_eq!(column(0), [1, 3, 4, 6]);
        assert_eq!(column(1), [100, 102, 40, 202]);
        assert_eq!(column(2), [3, 3, 7, 8]);
    }

    /// The rows `reading` gives, and the most bytes it held at once.
    fn read<K>(objects: &Objects, reading: Reading<K>) -> (Vec<RecordBatch>, usize)
    where
        K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>,
    {
        let (mut batches, mut most) = (Vec::new(), 0);
        let hold = |bytes| {
            most = most.max(bytes);
            Ok::<_, String>(())
        };
        let each = |batch| {
            batches.push(batch);
            Ok(())
        };
        reading.rows(objects, hold, each).unwrap();
        (batches, most)
    }

    /// Spark stores a timestamp as INT96 unless told otherwise, and Trino in milliseconds with no zone. A date past
    /// 2262 has no count of nanoseconds in 64 bits.
    #[test]
    fn a_timestamp_of_any_unit_is_read_as_the_tables_and_a_rewrite_refuses_another_type() {
        use parquet::data_type::{Int64Type as Longs, Int96, Int96Type};
        const MESSAGE: &str = "message m { optional int96 spark; optional int64 trino (TIMESTAMP(MILLIS,false));
                               optional group within { optional int64 n; optional int96 at; } }";
        const END_OF_9999: i64 = 253_402_300_799_000_000;
        let objects = objects();
        let mut bytes = Vec::new();
        let schema = Arc::new(parquet::schema::parser::parse_message_type(MESSAGE).unwrap());
        let mut writer =
            parquet::file::writer::SerializedFileWriter::new(&mut bytes, schema, Default::default()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        // The last second of the year 9999: its nanoseconds in the day, then its Julian day.
        let (nanos, day) = (86_399_000_000_000u64, 2_440_588 + 2_932_896);
        let mut last = Int96::new();
        last.set_data(nanos as u32, (nanos >> 32) as u32, day);
        for depth in [1, 1, 2, 2] {
            let mut column = group.next_column().unwrap().unwrap();
            match column.untyped() {
                parquet::column::writer::ColumnWriter::Int96ColumnWriter(_) => {
                    column.typed::<Int96Type>().write_batch(&[last], Some(&[depth]), None)
                }
                _ => column.typed::<Longs>().write_batch(&[7], Some(&[depth]), None),
            }
            .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();
        let input = put_bytes(&objects, "t/a.parquet", bytes);

        let utc = |name: &str| {
            Field::new(
                name,
                Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            )
        };
        let within = Field::new("within", Arrow::Struct(vec![longs("n"), utc("at")].into()), true);
        let schema = Arc::new(ArrowSchema::new(vec![utc("spark"), utc("trino"), within]));
        let by = By::Name {
            initial: HashMap::new(),
        };
        let reading = |any_timestamp| Reading {
            input: &input,
            schema: &schema,
            by: &by,
            rows_per_batch: table::ROWS_PER_BATCH,
            any_timestamp,
            kept: |_: &RecordBatch| Ok(None),
        };
        let (batches, _) = read(&objects, reading(true));
        let micros = |column: &ArrayRef| {
            column
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(0)
        };
        assert_eq!(micros(batches[0].column(0)), END_OF_9999);
        assert_eq!(micros(batches[0].column(1)), 7_000);
        assert_eq!(micros(batches[0].column(2).as_struct().column(1)), END_OF_9999);

        let refused = reading(false).rows(&objects, |_| Ok::<_, String>(()), |_| Ok(()));
        assert!(refused.unwrap_err().contains("does not widen it so"));
        // An INT96 timestamp reads as the type of a column with no zone.
        let unzoned = Field::new(
            "spark",
            Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            true,
        );
        let schema = Arc::new(ArrowSchema::new(vec![unzoned]));
        let rewrite = Reading {
            schema: &schema,
            ..reading(false)
        };
        assert_eq!(micros(read(&objects, rewrite).0[0].column(0)), END_OF_9999);
    }

    #[test]
    fn only_the_columns_asked_for_are_fetched() {
        const UNREAD: usize = 1 << 20;
        let objects = objects();
        // Random bytes, so the file holds them at their size.
        let mut unread = vec![0; UNREAD];
        aws_lc_rs::rand::fill(&mut unread).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(arrow_array::BinaryArray::from(vec![unread.as_slice()])),
            Arc::new(Int64Array::from(vec![7])),
        ];
        let fields = vec![Field::new("unread", Arrow::Binary, true), longs("v")];
        let file = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let input = put(&objects, "t/a.parquet", &file);
        let (batches, most) = read(
            &objects,
            Reading {
                input: &input,
                schema: &Arc::new(ArrowSchema::new(vec![longs("v")])),
                by: &By::Name {
                    initial: HashMap::new(),
                },
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                kept: |_: &RecordBatch| Ok(None),
            },
        );
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().values().to_vec(), [7]);
        assert!(most < UNREAD, "it held {most} bytes, so it fetched the other column");
    }

    #[test]
    fn a_file_with_none_of_the_columns_still_gives_its_live_rows() {
        let objects = objects();
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![1, 2, 3]))];
        let file = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![longs("old")])), columns).unwrap();
        let mut input = put(&objects, "t/a.parquet", &file);
        input.deleted.insert(1);
        let nine = Arc::new(Int64Array::from(vec![9])) as ArrayRef;
        let (batches, _) = read(
            &objects,
            Reading {
                input: &input,
                schema: &Arc::new(ArrowSchema::new(vec![longs("new")])),
                by: &By::Name {
                    initial: HashMap::from([("new".to_string(), nine)]),
                },
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                kept: |_: &RecordBatch| Ok(None),
            },
        );
        assert_eq!(
            batches[0].column(0).as_primitive::<Int64Type>().values().to_vec(),
            [9, 9]
        );
    }

    #[test]
    fn a_column_written_before_the_table_widened_it_is_cast_to_the_tables_type() {
        let objects = objects();
        let file = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Int32, true)])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        let inputs = [put(&objects, "t/a.parquet", &file)];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let writer = FileWriter::of_table(
            schema.clone(),
            &crate::io::settings::Compression::Snappy.into(),
            &[],
            None,
            ROW_GROUPS,
        );
        let written = Rewrite {
            objects: &objects,
            inputs: &inputs,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            kept: |_, _: &RecordBatch| Ok(None),
            sorter: None,
            subject: "lake",
        }
        .write(writer)
        .unwrap();
        let bytes = (objects.runtime)
            .block_on(async {
                objects
                    .store
                    .get(&Path::from(written.key.as_str()))
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(read.column(0).as_primitive::<Int64Type>().values().to_vec(), [1]);
    }

    #[test]
    fn a_maps_key_and_value_are_matched_by_place_when_they_have_no_field_ids() {
        use arrow_array::Int32Array;
        let id = |id: &str| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
        let map = |value: Vec<Field>| {
            let entries = vec![
                Field::new("key", Arrow::Int32, false),
                Field::new("value", Arrow::Struct(value.into()), true),
            ];
            Field::new("key_value", Arrow::Struct(entries.into()), false)
        };
        let n = |ty: Arrow| Field::new("n", ty, true).with_metadata(id("2"));
        let (from, to) = (
            map(vec![n(Arrow::Int32)]),
            map(vec![
                n(Arrow::Int64),
                Field::new("added", Arrow::Int64, true).with_metadata(id("3")),
            ]),
        );
        let ints = |values: Vec<i32>| Arc::new(Int32Array::from(values)) as ArrayRef;
        let Arrow::Struct(parts) = from.data_type().clone() else {
            unreachable!()
        };
        let Arrow::Struct(value) = parts[1].data_type().clone() else {
            unreachable!()
        };
        let values = Arc::new(StructArray::new(value, vec![ints(vec![7, 8])], None));
        let entries = StructArray::new(parts, vec![ints(vec![1, 2]), values], None);
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([2]);
        let array = Arc::new(MapArray::new(Arc::new(from), offsets, entries, None, false)) as ArrayRef;
        let by = By::ColumnId {
            initial: HashMap::new(),
            unmapped: Vec::new(),
        };
        let read = by.conform(&array, &Arrow::Map(Arc::new(to), false)).unwrap();
        let read = read.as_map();
        assert_eq!(
            read.keys()
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .to_vec(),
            [1, 2]
        );
        let value = read.values().as_struct();
        assert_eq!(value.column(0).as_primitive::<Int64Type>().values().to_vec(), [7, 8]);
        assert_eq!(value.column(1).null_count(), 2);
    }

    #[test]
    fn a_column_widens_only_as_its_tables_format_reads_it() {
        use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
        let iceberg = By::FieldId {
            initial: HashMap::new(),
        };
        let (named, mapped) = (
            By::Name {
                initial: HashMap::new(),
            },
            By::ColumnId {
                initial: HashMap::new(),
                unmapped: Vec::new(),
            },
        );
        let widens = |by: &By, from: ArrayRef, to: Arrow| by.widen(&from, &to).is_ok();
        let ints = || Arc::new(arrow_array::Int32Array::from(vec![7])) as ArrayRef;
        let dates = || Arc::new(arrow_array::Date32Array::from(vec![7])) as ArrayRef;
        let decimals = || {
            Arc::new(
                arrow_array::Decimal128Array::from(vec![7])
                    .with_precision_and_scale(5, 1)
                    .unwrap(),
            ) as ArrayRef
        };
        for delta in [named, mapped] {
            for (to, in_delta, in_iceberg) in [
                (Arrow::Int64, true, true),
                (Arrow::Float64, true, false),
                (Arrow::Decimal128(10, 0), true, false),
                (Arrow::Decimal128(9, 0), false, false),
                (Arrow::Utf8, false, false),
            ] {
                assert_eq!(widens(&delta, ints(), to.clone()), in_delta, "Delta, int to {to}");
                assert_eq!(widens(&iceberg, ints(), to.clone()), in_iceberg, "Iceberg, int to {to}");
            }
            for (to, in_delta, in_iceberg) in [
                (Arrow::Decimal128(7, 1), true, true),
                (Arrow::Decimal128(7, 2), true, false),
                (Arrow::Decimal128(6, 2), true, false),
                (Arrow::Decimal128(6, 3), false, false),
            ] {
                assert_eq!(
                    widens(&delta, decimals(), to.clone()),
                    in_delta,
                    "Delta, decimal(5, 1) to {to}"
                );
                assert_eq!(
                    widens(&iceberg, decimals(), to.clone()),
                    in_iceberg,
                    "Iceberg, decimal(5, 1) to {to}"
                );
            }
            assert!(widens(&delta, dates(), Arrow::Timestamp(Microsecond, None)));
            assert!(!widens(&delta, dates(), Arrow::Timestamp(Nanosecond, None)));
            assert!(widens(&iceberg, dates(), Arrow::Timestamp(Nanosecond, None)));
            // Neither format narrows nanoseconds to microseconds.
            let nanos = Arc::new(arrow_array::TimestampNanosecondArray::from(vec![7])) as ArrayRef;
            assert!(!widens(&delta, nanos.clone(), Arrow::Timestamp(Microsecond, None)));
            assert!(!widens(&iceberg, nanos, Arrow::Timestamp(Microsecond, None)));
        }
    }

    /// The rows of the file at `key`, a value of each of its columns.
    fn rows_of(objects: &Objects, key: &str) -> Vec<Vec<i64>> {
        let bytes = (objects.runtime)
            .block_on(async { objects.store.get(&Path::from(key)).await?.bytes().await })
            .unwrap();
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let mut rows = Vec::new();
        for batch in read.build().unwrap() {
            let batch = batch.unwrap();
            let value = |column: &ArrayRef, at: usize| column.as_primitive::<Int64Type>().value(at);
            rows.extend(
                (0..batch.num_rows()).map(|at| batch.columns().iter().map(|c| value(c, at)).collect::<Vec<_>>()),
            );
        }
        rows
    }

    /// Three sorted files of `rows` rows, each of three row groups.
    fn sorted_files(objects: &Objects, schema: &Arc<ArrowSchema>, rows: i64) -> Vec<Input> {
        (0..3i64)
            .map(|file| {
                let properties = parquet::file::properties::WriterProperties::builder()
                    .set_max_row_group_row_count(Some(rows as usize * 2 / 5))
                    .build();
                let mut bytes = Vec::new();
                let mut writer =
                    parquet::arrow::ArrowWriter::try_new(&mut bytes, schema.clone(), Some(properties)).unwrap();
                // Every key is in each file, twice in a row.
                let v: Int64Array = (0..rows).map(|i| i / 2).collect();
                let none = arrow_array::new_null_array(&Arrow::Int64, rows as usize);
                writer
                    .write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(v), none]).unwrap())
                    .unwrap();
                writer.close().unwrap();
                let mut input = put_bytes(objects, &format!("t/{file}.parquet"), bytes);
                input.deleted.extend((0..rows as u64).filter(|i| i % 7 == 0));
                input.inherited = vec![Inherited {
                    column: 1,
                    base: file * rows,
                    by_position: true,
                }];
                input
            })
            .collect()
    }

    #[test]
    fn unsorted_files_are_sorted_into_several_without_their_deleted_rows_keeping_their_row_ids() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id")]));
        let sorter = Arc::new(Sorter::new(&crate::io::sort::tests::ascending(1, &["v"]), &schema).unwrap());
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut expected = Vec::new();
        let rows = 50_000;
        let inputs: Vec<Input> = (0..3i64)
            .map(|file| {
                let v: Vec<i64> = (0..rows).map(|_| rng.next_u64() as i64).collect();
                expected.extend(
                    (0..rows)
                        .filter(|i| i % 7 != 0)
                        .map(|i| vec![v[i as usize], file * rows + i]),
                );
                let columns = vec![
                    Arc::new(Int64Array::from(v)) as ArrayRef,
                    new_null_array(&Arrow::Int64, rows as usize),
                ];
                let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
                let mut input = put(&objects, &format!("t/{file}.parquet"), &batch);
                input.deleted.extend((0..rows as u64).filter(|i| i % 7 == 0));
                input.inherited = vec![Inherited {
                    column: 1,
                    base: file * rows,
                    by_position: true,
                }];
                input
            })
            .collect();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: true,
        };
        let writer = || {
            let codec = &crate::io::settings::Compression::Snappy.into();
            FileWriter::of_table(schema.clone(), codec, &[], None, row_groups).sorted_by(sorter.clone())
        };
        let by = By::Name {
            initial: HashMap::new(),
        };
        let sorted = |kept: bool| {
            let rewrite = Rewrite {
                objects: &objects,
                inputs: &inputs,
                schema: &schema,
                by: &by,
                kept: move |_, batch: &RecordBatch| Ok(Some(BooleanArray::from(vec![kept; batch.num_rows()]))),
                sorter: None,
                subject: "lake",
            };
            rewrite.sort(writer).unwrap()
        };

        let written = sorted(true);
        // 16 bytes a row, in files of 1 MiB.
        assert_eq!(written.len(), 2);
        let mut found = Vec::new();
        for file in &written {
            let rows = rows_of(&objects, &file.key);
            assert!(file.sorted && rows.is_sorted_by_key(|row| row[0]));
            assert_eq!((file.rows, file.inputs), (rows.len() as u64, 3));
            assert_eq!(file.metadata.num_row_groups(), 1);
            found.extend(rows);
        }
        found.sort();
        expected.sort();
        assert_eq!(found, expected);

        assert!(sorted(false).is_empty(), "no rows, no file");
        assert_eq!(objects.memory.held(), 0);
    }

    #[test]
    fn a_worker_with_little_memory_sorts_into_smaller_files() {
        let rows = 1 << 20;
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let v: Int64Array = (0..rows).map(|_| rng.next_u64() as i64).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(v)]).unwrap();
        let sorter = Arc::new(Sorter::new(&crate::io::sort::tests::ascending(1, &["v"]), &schema).unwrap());
        let files = |mib: usize| {
            let objects = Objects {
                memory: crate::memory_bank::MemoryBank::new(mib << 20).open(0),
                ..objects()
            };
            let rewrite = Rewrite {
                objects: &objects,
                inputs: &[put(&objects, "t/a.parquet", &batch)],
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                kept: |_, _: &RecordBatch| Ok(None),
                sorter: None,
                subject: "lake",
            };
            let codec = &crate::io::settings::Compression::Snappy.into();
            let writer =
                || FileWriter::of_table(schema.clone(), codec, &[], None, ROW_GROUPS).sorted_by(sorter.clone());
            let written = rewrite.sort(writer).unwrap();
            assert_eq!(written.iter().map(|file| file.rows).sum::<u64>(), rows as u64);
            written.len()
        };
        // 8 MiB of rows, and as much again as the file holds them in Parquet.
        assert_eq!(files(1024), 1);
        assert!(files(24) > 1);
    }

    #[test]
    fn sorted_files_are_merged_into_one_without_their_deleted_rows_keeping_their_row_ids() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id")]));
        let sorter = Sorter::new(&crate::io::sort::tests::ascending(1, &["v"]), &schema).unwrap();
        let rewritten = |inputs: &[Input], sorter: Option<&Sorter>| {
            let rewrite = Rewrite {
                objects: &objects,
                inputs,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                kept: |_, _: &RecordBatch| Ok(None),
                sorter,
                subject: "lake",
            };
            let writer = FileWriter::of_table(
                schema.clone(),
                &crate::io::settings::Compression::Snappy.into(),
                &[],
                None,
                ROW_GROUPS,
            );
            let written = rewrite.write(writer).unwrap();
            (rows_of(&objects, &written.key), written.sorted)
        };
        let mut inputs = sorted_files(&objects, &schema, 5_000);
        let (mut appended, sorted) = rewritten(&inputs, None);
        assert!(!sorted && !appended.is_sorted_by_key(|row| row[0]));
        let (mut merged, sorted) = rewritten(&inputs, Some(&sorter));
        assert!(sorted && merged.is_sorted_by_key(|row| row[0]));
        appended.sort();
        merged.sort();
        assert_eq!(merged, appended);
        assert_eq!(merged.len(), 3 * (0..5_000).filter(|i| i % 7 != 0).count());

        // A file its table says is sorted, and is not.
        let rows = vec![Arc::new(Int64Array::from(vec![50, 1])) as ArrayRef];
        let unsorted = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![longs("v")])), rows).unwrap();
        inputs.truncate(1);
        inputs.push(put(&objects, "t/unsorted.parquet", &unsorted));
        let (merged, sorted) = rewritten(&inputs, Some(&sorter));
        assert!(!sorted, "a file is said to be sorted only when it is");
        assert_eq!(merged.len(), (0..5_000).filter(|i| i % 7 != 0).count() + 2);
    }

    #[test]
    fn a_worker_merges_as_many_sorted_files_as_its_memory_holds_two_at_the_least() {
        use crate::io::settings::Compression;
        /// How many of six files of `columns` columns, each over a MiB, a worker with `mib` MiB merges into row groups
        /// of `row_group` MiB written with `codec`, while it holds `others` MiB for something else.
        fn merged(mib: usize, row_group: usize, codec: Compression, columns: usize, others: usize) -> usize {
            let memory = crate::memory_bank::MemoryBank::new(mib << 20).open(0);
            let _others = memory.try_take(others << 20).unwrap().unwrap();
            let objects = Objects { memory, ..objects() };
            let fields: Vec<Field> = (0..columns).map(|c| longs(&format!("c{c}"))).collect();
            let schema = Arc::new(ArrowSchema::new(fields));
            let mut rng = crate::fuzz::Rng::seeded(1);
            let mut column = |c: usize| {
                let mut values: Vec<i64> = (0..160 << 10).map(|_| rng.next_u64() as i64).collect();
                if c == 0 {
                    values.sort();
                }
                Arc::new(Int64Array::from(values)) as ArrayRef
            };
            let file = RecordBatch::try_new(schema.clone(), (0..columns).map(&mut column).collect()).unwrap();
            let inputs = [0, 1, 2, 3, 4, 5].map(|file_at| put(&objects, &format!("t/{file_at}.parquet"), &file));
            let sorter = Sorter::new(&crate::io::sort::tests::ascending(1, &["c0"]), &schema).unwrap();
            let rewrite = Rewrite {
                objects: &objects,
                inputs: &inputs,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                kept: |_, _: &RecordBatch| Ok(None),
                sorter: Some(&sorter),
                subject: "lake",
            };
            let row_groups = RowGroups {
                bytes: row_group << 20,
                uncompressed: false,
            };
            let written = rewrite
                .write(FileWriter::of_table(
                    schema.clone(),
                    &codec.into(),
                    &[],
                    None,
                    row_groups,
                ))
                .unwrap();
            assert!(written.sorted);
            assert_eq!(written.rows, written.inputs as u64 * (160 << 10));
            written.inputs
        }
        let (zstd, snappy) = (Compression::Zstd(3), Compression::Snappy);
        assert_eq!(merged(64, 128, zstd, 4, 0), 2);
        assert_eq!(merged(64, 1, zstd, 4, 0), 4, "smaller row groups leave more room");
        assert_eq!(merged(64, 1, snappy, 4, 0), 5, "so does a codec that holds nothing");
        assert_eq!(
            merged(64, 1, zstd, 4, 20),
            2,
            "what the worker already holds is no room"
        );
        assert_eq!(merged(64, 128, zstd, 1, 0), 6, "narrower files take less");
        // Reading one of these takes more than writing the new file, so there is no room to try a third.
        assert_eq!(merged(58, 1, snappy, 8, 0), 2);
    }

    #[test]
    fn a_read_counts_the_columns_a_variant_is_shredded_into() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("doc", variant_group(), true)]));
        let docs = parquet_variant::tests::docs(&[r#"{"a":"one","b":"two"}"#, r#"{"a":"three","b":"four"}"#]);
        let batch = RecordBatch::try_new(schema.clone(), vec![parquet_variant::whole(&docs).unwrap()]).unwrap();
        let shredding = crate::io::parquet::Shredding { rows: 1, columns: 10 };
        let codec = &crate::io::settings::Compression::Snappy.into();
        let mut writer = FileWriter::of_table(schema.clone(), codec, &[], Some(shredding), ROW_GROUPS);
        writer.write_batch(batch);
        let (bytes, written) = writer.finish();
        let columns = written.metadata.row_group(0).columns();
        assert_eq!(columns.len(), 6, "metadata, value, and two for each key");
        let input = put_bytes(&objects, "t/shredded.parquet", bytes);
        let by = By::Name {
            initial: HashMap::new(),
        };
        let reading = Reading {
            input: &input,
            schema: &schema,
            by: &by,
            rows_per_batch: 1,
            any_timestamp: false,
            kept: |_: &RecordBatch| Ok(None),
        };
        let live = reading.open::<String>(&objects, &mut |_| Ok(())).unwrap();
        let uncompressed: i64 = columns.iter().map(|c| c.uncompressed_size()).sum();
        assert_eq!(live.batches.decoded_bytes(), uncompressed as usize);
    }

    #[test]
    fn a_reads_estimate_counts_nulls_and_repeated_values_in_full() {
        let objects = objects();
        let rows = 32 << 10;
        let mut rng = crate::fuzz::Rng::seeded(1);
        let sparse = |row: i64| (row % 1000 == 0).then_some(row);
        let columns: [(&str, ArrayRef); 4] = [
            ("empty numbers", Arc::new((0..rows).map(sparse).collect::<Int64Array>())),
            (
                "empty text",
                Arc::new(
                    (0..rows)
                        .map(|row| sparse(row).map(|n| n.to_string()))
                        .collect::<StringArray>(),
                ),
            ),
            (
                "repeated text",
                Arc::new(
                    (0..rows)
                        .map(|row| Some(format!("{:060}", row % 50)))
                        .collect::<StringArray>(),
                ),
            ),
            (
                "distinct numbers",
                Arc::new((0..rows).map(|_| Some(rng.next_u64() as i64)).collect::<Int64Array>()),
            ),
        ];
        for (name, column) in columns {
            let field = Field::new("c", column.data_type().clone(), true);
            let schema = Arc::new(ArrowSchema::new(vec![field]));
            let file = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
            let input = put(&objects, "t/file.parquet", &file);
            let by = By::Name {
                initial: HashMap::new(),
            };
            let reading = Reading {
                input: &input,
                schema: &schema,
                by: &by,
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                kept: |_: &RecordBatch| Ok(None),
            };
            let mut most_held = 0;
            let mut hold = |bytes: usize| {
                most_held = most_held.max(bytes);
                Ok::<(), String>(())
            };
            let mut live = reading.open(&objects, &mut hold).unwrap();
            while live.next(&mut hold).unwrap().is_some() {}
            let used = most_held + live.batches.decoded_bytes();
            let estimated = live.batches.most_bytes();
            assert!(estimated * 10 >= used * 9, "{name}: estimated {estimated}, used {used}");
            assert!(estimated <= used * 2, "{name}: estimated {estimated}, used {used}");
        }
    }

    #[test]
    fn a_row_group_larger_than_the_memory_ends_early() {
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(32 << 20).open(0),
            ..objects()
        };
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Binary, true)]));
        // Bytes no codec shrinks: 48 MiB of them, half again what the worker may hold.
        let mut rng = crate::fuzz::Rng::seeded(1);
        let inputs = [(); 4].map(|()| {
            let values: Vec<Vec<u8>> = (0..48 << 10)
                .map(|_| (0..32).flat_map(|_| rng.next_u64().to_le_bytes()).collect())
                .collect();
            let values = arrow_array::BinaryArray::from_iter_values(values);
            let file = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
            put(&objects, &format!("t/{}.parquet", objects::object_id()), &file)
        });
        let row_groups = RowGroups {
            bytes: 1 << 30,
            uncompressed: false,
        };
        let codec = &crate::io::settings::Compression::None.into();
        let writer = FileWriter::of_table(schema.clone(), codec, &[], None, row_groups);
        let by = By::Name {
            initial: HashMap::new(),
        };
        let rewrite = Rewrite {
            objects: &objects,
            inputs: &inputs,
            schema: &schema,
            by: &by,
            kept: |_, _: &RecordBatch| Ok(None),
            sorter: None,
            subject: "lake",
        };
        let written = rewrite.write(writer).unwrap();
        assert_eq!(written.rows, 4 * (48 << 10));
        assert!(written.metadata.num_row_groups() > 1);
    }

    #[test]
    fn a_column_of_a_type_that_does_not_widen_to_the_tables_fails_the_rewrite() {
        let objects = objects();
        let file = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Utf8, true)])),
            vec![Arc::new(arrow_array::StringArray::from(vec!["x"]))],
        )
        .unwrap();
        let inputs = [put(&objects, "t/a.parquet", &file)];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let writer = FileWriter::of_table(
            schema.clone(),
            &crate::io::settings::Compression::Snappy.into(),
            &[],
            None,
            ROW_GROUPS,
        );
        let Err(refused) = Rewrite {
            objects: &objects,
            inputs: &inputs,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            kept: |_, _: &RecordBatch| Ok(None),
            sorter: None,
            subject: "lake",
        }
        .write(writer) else {
            panic!("a string was written as a 64-bit integer");
        };
        assert!(
            refused.contains("a column is Utf8 in a file and Int64 in the table"),
            "{refused}"
        );
    }
}
