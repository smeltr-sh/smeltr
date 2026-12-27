//! What every table format reads the same way: a partition column's value in a row, and a written file's column
//! statistics from its Parquet footer. Each format names its own types and writes these values its own way.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType as Arrow, Field, FieldRef, Fields, Schema, TimeUnit};
use object_store::path::Path;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::{LogicalType, TimeUnit as ParquetTimeUnit, Type as PhysicalType};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescPtr;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio_util::bytes::{Buf, Bytes};

use crate::core::column::DataType;
use crate::core::variant;
use crate::format::bytes_text::BytesForm;
use crate::heartbeat::TableKey;
use crate::io::iceberg::manifest::truncate_string;
use crate::io::objects::{Fetching, Objects, fetched_bytes};
use crate::io::parquet::{OTHER_KEYS, RowGroups};
use crate::io::parquet_variant;
use crate::memory_bank::MemoryAccount;
use crate::ops::civil::{MICROS_PER_DAY, civil_from_days, valid_date_days};
use crate::plan::config::OtherKeys;
use crate::plan::tree::spell_quoted;

/// Rows read or converted at a time.
pub(crate) const ROWS_PER_BATCH: usize = 8192;

/// The most memory that one decoded page and one decoded dictionary of a column are assumed to use.
const DECODED_COLUMN_BYTES: i64 = 1024 * 1024;

/// Bytes read from a Parquet file's end in the hope of its whole footer.
const FOOTER_GUESS: u64 = 64 * 1024;

/// Where a file's row groups end when its table does not say: Iceberg's default, and Spark's for Delta.
pub(crate) const ROW_GROUPS: RowGroups = RowGroups {
    bytes: 128 * 1024 * 1024,
    uncompressed: false,
};

/// A primitive column type, as both formats have it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Kind {
    Boolean,
    /// Delta's 8-bit integer.
    Byte,
    /// Delta's 16-bit integer.
    Short,
    Int,
    Long,
    Float,
    Double,
    Date,
    /// Microseconds, without a time zone.
    Timestamp,
    /// Microseconds since 1970-01-01T00:00:00Z.
    Timestamptz,
    String,
    Binary,
    /// An Iceberg uuid, held as its 16 bytes, big-endian.
    Uuid,
    /// An Iceberg fixed column of bytes of this length.
    Fixed(usize),
}

impl Kind {
    /// The Parquet type a column of this kind is written as, where it is narrower than any record type (`parquet::narrows`).
    pub(crate) fn narrowed(&self) -> Option<Arrow> {
        Some(match self {
            Kind::Byte => Arrow::Int8,
            Kind::Short => Arrow::Int16,
            Kind::Int => Arrow::Int32,
            Kind::Float => Arrow::Float32,
            Kind::Date => Arrow::Date32,
            Kind::Timestamp => Arrow::Timestamp(TimeUnit::Microsecond, None),
            Kind::Uuid => Arrow::FixedSizeBinary(16),
            Kind::Fixed(n) => Arrow::FixedSizeBinary(i32::try_from(*n).ok()?),
            _ => return None,
        })
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Boolean => "boolean",
            Kind::Byte => "byte",
            Kind::Short => "short",
            Kind::Int => "int",
            Kind::Long => "long",
            Kind::Float => "float",
            Kind::Double => "double",
            Kind::Date => "date",
            Kind::Timestamp => "timestamp",
            Kind::Timestamptz => "timestamptz",
            Kind::String => "string",
            Kind::Binary => "binary",
            Kind::Uuid => "uuid",
            Kind::Fixed(n) => return write!(f, "fixed[{n}]"),
        })
    }
}

/// One value of a primitive type, as a partition holds it. The column's type says how it is written: an `Int` of a
/// byte column, a `Double` of a float column, `Micros` of a timestamp with or without zone.
#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Double(f64),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01T00:00:00Z. A time without zone is its wall clock in UTC.
    Micros(i64),
    String(String),
    Binary(Vec<u8>),
}

/// What a table's assigned worker does on the maintenance thread, each at most once a period.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Maintenance {
    /// Does what Hourly does. It also removes orphan files. It rewrites any partition's small files once
    /// there are two, and any file with more than 5% of its rows deleted.
    Daily,
    /// Expires what the table's retention lets go. It rewrites a partition's small files once they add up to the
    /// table's target file size.
    Hourly,
    /// Writes a Delta table's checkpoint once one is due, and writes its compacted commits and version checksum files,
    /// as the other two variants also do.
    EveryMinute,
}

impl Maintenance {
    /// How long this process waits after doing it before it does it again.
    fn every(self) -> Duration {
        match self {
            Maintenance::Daily => Duration::from_secs(24 * 60 * 60),
            Maintenance::Hourly => Duration::from_secs(60 * 60),
            Maintenance::EveryMinute => MAINTENANCE_PAUSE,
        }
    }
}

/// How long the maintenance thread waits between its runs.
const MAINTENANCE_PAUSE: Duration = Duration::from_secs(60);

/// Maintains one table with a copy of its committer, which commits as another writer of the table would, so no commit
/// of the destination waits on maintenance.
pub(crate) trait Maintain: Send {
    /// Runs `maintenance` on the table as it is now, to the end, in `memory`. It logs what it leaves undone.
    fn maintain(&mut self, maintenance: Maintenance, memory: &Arc<MemoryAccount>);
}

/// What this process knows of one table it may maintain.
#[derive(Default)]
struct MaintainedTable {
    /// How many committers here have it open.
    open: usize,
    /// Whether the leader has assigned the table to this worker.
    assigned: bool,
    /// When this process last ran each kind of maintenance.
    done: BTreeMap<Maintenance, Instant>,
    /// The newest open committer's copy, while one is open; None too while the maintenance thread runs it.
    keeper: Option<Box<dyn Maintain>>,
}

impl MaintainedTable {
    /// Returns the kind of maintenance due now, and counts it as done. A kind includes each more frequent kind, so those
    /// count as done too.
    fn due(&mut self) -> Option<Maintenance> {
        let kinds = [Maintenance::Daily, Maintenance::Hourly, Maintenance::EveryMinute];
        let due = |kind: &Maintenance| self.done.get(kind).is_none_or(|at| at.elapsed() >= kind.every());
        let first = kinds.iter().position(due)?;
        let now = Instant::now();
        self.done.extend(kinds[first..].iter().map(|&kind| (kind, now)));
        Some(kinds[first])
    }
}

/// Every table this process may maintain. It outlives a committer, which closes when its table goes idle. If a thread
/// panics holding the lock, what it holds is still used.
static TABLES: crate::sync::Mutex<BTreeMap<TableKey, MaintainedTable>> = crate::sync::Mutex::new(BTreeMap::new());

/// A table a committer here writes and maintains, listed to the leader for as long as the committer lives, so this
/// worker may be assigned it.
pub(crate) struct Listed(TableKey);

impl Listed {
    /// Lists `key`, which `keeper` maintains while it is assigned to this worker.
    pub(crate) fn new(key: TableKey, keeper: Box<dyn Maintain>) -> Listed {
        let mut tables = TABLES.lock();
        let table = tables.entry(key.clone()).or_default();
        table.open += 1;
        table.keeper = Some(keeper);
        Listed(key)
    }
}

impl Drop for Listed {
    fn drop(&mut self) {
        let mut tables = TABLES.lock();
        if let Some(table) = tables.get_mut(&self.0) {
            table.open -= 1;
            if table.open == 0 {
                table.keeper = None;
            }
        }
    }
}

/// Every table a committer here has open and maintains.
pub fn listed() -> Vec<TableKey> {
    TABLES
        .lock()
        .iter()
        .filter(|(_, t)| t.open > 0)
        .map(|(key, _)| key.clone())
        .collect()
}

/// Starts the thread that maintains the tables assigned to this worker, in turn, for as long as the process lives. Its
/// runs take their memory from `memory`, whose reserve no destination can hold.
pub(crate) fn start_maintaining(memory: Arc<MemoryAccount>) -> std::io::Result<()> {
    crate::sync::spawn("smeltr-table-maintenance", move || {
        loop {
            std::thread::sleep(MAINTENANCE_PAUSE);
            maintain_assigned(&memory);
        }
    })
    .map(drop)
}

/// Runs the maintenance due on each table assigned to this worker, one table at a time.
pub(crate) fn maintain_assigned(memory: &Arc<MemoryAccount>) {
    maintain_each(memory, MaintainedTable::due);
}

/// Runs on each table assigned to this worker the kind of maintenance `due` gives it, one table at a time. The table's
/// copy is run outside the lock, so its committers open and close meanwhile; a copy whose table closed meanwhile, or
/// was opened again, is let go.
fn maintain_each(memory: &Arc<MemoryAccount>, mut due: impl FnMut(&mut MaintainedTable) -> Option<Maintenance>) {
    let assigned: Vec<TableKey> = (TABLES.lock().iter())
        .filter(|(_, t)| t.assigned && t.keeper.is_some())
        .map(|(key, _)| key.clone())
        .collect();
    for key in assigned {
        let taken = (TABLES.lock().get_mut(&key))
            .filter(|t| t.assigned && t.keeper.is_some())
            .and_then(|t| Some((due(t)?, t.keeper.take()?)));
        let Some((maintenance, mut keeper)) = taken else {
            continue;
        };
        // A panic fails this table's run only. The keeper reads the table again at the start of each run, so it is
        // kept for the next.
        let started = Instant::now();
        // Each line the run logs names the table.
        let _about = tracing::trace_span!(target: "destinations", "a table's maintenance", destination = %key.destination, place = %key.place).entered();
        let run = std::panic::AssertUnwindSafe(|| keeper.maintain(maintenance, memory));
        if let Err(panic) = std::panic::catch_unwind(run) {
            let panic = crate::logs::panic_text(&*panic);
            tracing::error!(name: "table_maintenance_panicked", target: "destinations", destination = %key.destination, place = %key.place, %panic, "the table's maintenance failed: the worker tries again at its next run");
        }
        ran(&key, started.elapsed());
        if let Some(table) = TABLES.lock().get_mut(&key)
            && table.open > 0
            && table.keeper.is_none()
        {
            table.keeper = Some(keeper);
        }
    }
}

/// Warns when one run on `key` took longer than an hour: the table's next run, and every other table's on this worker,
/// started late.
fn ran(key: &TableKey, took: Duration) {
    if took > Maintenance::Hourly.every() {
        tracing::warn!(name: "table_maintenance_slow", target: "destinations", destination = %key.destination, place = %key.place, took_secs = took.as_secs(), "the table's maintenance ran for more than an hour, so its next run and the other tables' runs on this worker started late");
    }
}

/// Runs `maintenance` on each table assigned to this worker, due or not.
pub fn maintain_now(maintenance: Maintenance, memory: &Arc<MemoryAccount>) {
    maintain_each(memory, |_| Some(maintenance));
}

/// Takes the tables the leader has assigned to this worker, whole: each one this leaves out is no longer assigned to
/// it.
pub fn assign(tables: Vec<TableKey>) {
    let mut known = TABLES.lock();
    for table in known.values_mut() {
        table.assigned = false;
    }
    for key in tables {
        known.entry(key).or_default().assigned = true;
    }
}

/// Deletes every object under `places` for which `keep` is false and that was last written before `before`, and
/// returns how many it deleted. A newer file may belong to a commit still being made.
pub(crate) fn sweep(
    objects: &Objects,
    places: &[Path],
    keep: impl Fn(&Path) -> bool,
    before: SystemTime,
) -> Result<usize, String> {
    let mut deleted = 0;
    let mut failed = None;
    for place in places {
        objects.list(place, None, |meta| {
            if SystemTime::from(meta.last_modified) >= before || keep(&meta.location) {
                return true;
            }
            match objects.delete(&meta.location) {
                Ok(()) => deleted += 1,
                Err(why) => failed = Some(why),
            }
            failed.is_none()
        })?;
        if let Some(why) = failed {
            return Err(why);
        }
    }
    Ok(deleted)
}

/// Calls `each` with the rows of the Parquet file at `path`, as [`Batches`] reads them, what the read holds counted on
/// `objects`' account.
pub(crate) fn for_each_batch(
    objects: &Objects,
    path: &Path,
    size: u64,
    wanted: impl Fn(&Field) -> bool,
    mut each: impl FnMut(RecordBatch) -> Result<(), String>,
) -> Result<(), String> {
    let mut held = objects.memory.grant();
    let mut hold = |bytes| held.resize(bytes);
    let mut batches = Batches::open(objects, path, size, wanted, ROWS_PER_BATCH, &mut hold)?;
    while let Some(batch) = batches.next(&mut hold)? {
        each(batch)?;
    }
    Ok(())
}

/// The rows of a Parquet file, read from the store a batch at a time. Only the footer and the columns wanted are
/// fetched, a row group at a time.
pub(crate) struct Batches<'a> {
    objects: &'a Objects,
    path: Path,
    size: u64,
    metadata: ArrowReaderMetadata,
    /// The root columns read, by index.
    picked: Vec<usize>,
    rows_per_batch: usize,
    /// The row groups not yet fetched.
    groups: Range<usize>,
    /// The rows fetched and not yet read.
    rows: Option<ParquetRecordBatchReader>,
    /// The next row group, when its fetch has started ([`Batches::fetch_ahead`]).
    ahead: Option<Fetching>,
    /// What the read holds besides a batch.
    held: usize,
}

impl<'a> Batches<'a> {
    /// The rows of the file at `path`, `size` bytes long, up to `rows_per_batch` at a time, with the root columns
    /// `wanted` picks. A batch of none of them still has its rows. `hold`, here and in [`Batches::next`], is told how
    /// many bytes the read holds in all: before it fetches them, and once a batch is decoded.
    pub(crate) fn open<E: From<String>>(
        objects: &'a Objects,
        path: &Path,
        size: u64,
        wanted: impl Fn(&Field) -> bool,
        rows_per_batch: usize,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Batches<'a>, E> {
        let footer = Arc::new(footer(objects, path, size, hold)?);
        // A column reads as its Parquet type says, whatever Arrow type a writer embedded: a string is always `Utf8`.
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let mut metadata = ArrowReaderMetadata::try_new(footer.clone(), options).map_err(|e| unread(path, e))?;
        let columns = footer.file_metadata().schema_descr().columns();
        if columns.iter().any(|c| c.physical_type() == PhysicalType::INT96) {
            let mut leaves = columns.iter();
            let fields: Fields = (metadata.schema().fields().iter())
                .map(|field| int96_as_micros(field, &mut leaves))
                .collect();
            let options = ArrowReaderOptions::new().with_schema(Arc::new(Schema::new(fields)));
            metadata = ArrowReaderMetadata::try_new(footer.clone(), options).map_err(|e| unread(path, e))?;
        }
        let picked = (metadata.schema().fields().iter().enumerate())
            .filter(|(_, field)| wanted(field))
            .map(|(i, _)| i)
            .collect();
        Ok(Batches {
            objects,
            path: path.clone(),
            size,
            metadata,
            picked,
            rows_per_batch,
            groups: 0..footer.num_row_groups(),
            rows: None,
            ahead: None,
            held: 0,
        })
    }

    /// The file's footer.
    pub(crate) fn footer(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    /// How many rows the file has.
    pub(crate) fn rows(&self) -> u64 {
        u64::try_from(self.metadata.metadata().file_metadata().num_rows()).unwrap_or(0)
    }

    /// An estimate of the most memory its decoded pages and dictionaries use at once: one of each for every column read,
    /// and never more than the column takes uncompressed.
    pub(crate) fn decoded_bytes(&self) -> usize {
        self.most_of_group(|_, column| column.uncompressed_size().min(DECODED_COLUMN_BYTES))
    }

    /// An estimate of the most memory the read uses at once: the file's metadata, a row group's columns as fetched, what
    /// is decoded of them ([`Batches::decoded_bytes`]), and a batch. It is never less than the size of the tail that the
    /// read fetches first, to find the footer.
    pub(crate) fn most_bytes(&self) -> usize {
        let metadata = self.metadata.metadata().memory_size();
        let rows = self.most_of_group(|rows, column| {
            let uncompressed = column.uncompressed_size();
            // Nulls and repeated values take little space in the file, but their full size in a batch.
            let in_arrow = uncompressed.max(8 * rows + column.unencoded_byte_array_data_bytes().unwrap_or(0));
            let batch = in_arrow * rows.min(self.rows_per_batch as i64) / rows.max(1);
            column.compressed_size() + uncompressed.min(DECODED_COLUMN_BYTES) + batch
        });
        let tail = usize::try_from(FOOTER_GUESS.min(self.size)).unwrap_or(usize::MAX);
        (metadata + rows).max(tail)
    }

    /// The largest sum, over all row groups, of `bytes` for each column read. `bytes` is given the group's row count and
    /// the column's metadata.
    fn most_of_group(&self, bytes: impl Fn(i64, &ColumnChunkMetaData) -> i64) -> usize {
        let metadata = self.metadata.metadata();
        let columns = metadata.file_metadata().schema_descr();
        let of_group = |group: &RowGroupMetaData| {
            (group.columns().iter().enumerate())
                .filter(|(c, _)| self.picked.contains(&columns.get_column_root_idx(*c)))
                .map(|(_, column)| bytes(group.num_rows(), column))
                .sum::<i64>()
        };
        let most = metadata.row_groups().iter().map(of_group).max();
        most.map_or(0, |most| usize::try_from(most).unwrap_or(0))
    }

    /// The next rows, or None after the file's last.
    pub(crate) fn next<E: From<String>>(
        &mut self,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Option<RecordBatch>, E> {
        loop {
            if let Some(batch) = self.rows.as_mut().and_then(Iterator::next) {
                let batch = batch.map_err(|e| unread(&self.path, e))?;
                hold(self.held.saturating_add(batch.get_array_memory_size()))?;
                return Ok(Some(batch));
            }
            // Let go before the next row group is fetched.
            self.rows = None;
            let Some(group) = self.next_group() else {
                return Ok(None);
            };
            self.groups.start = group + 1;
            self.rows = Some(self.fetch(group, hold)?);
        }
    }

    /// The first row group not yet read that has a row.
    fn next_group(&self) -> Option<usize> {
        let metadata = self.metadata.metadata();
        self.groups.clone().find(|&at| metadata.row_group(at).num_rows() > 0)
    }

    /// Starts to fetch the next row group, so that the read does not wait for all of it. Returns whether there is one.
    /// The caller counts its memory until the read comes to it.
    pub(crate) fn fetch_ahead(&mut self) -> bool {
        self.ahead = (self.next_group()).map(|group| self.objects.start_fetch(&self.path, self.ranges(group)));
        self.ahead.is_some()
    }

    /// Whether [`Batches::fetch_ahead`] fetched a row group that the read has not come to.
    pub(crate) fn is_ahead(&self) -> bool {
        self.ahead.is_some()
    }

    /// The byte ranges in the file of the columns that are read from row group `at`.
    fn ranges(&self, at: usize) -> Vec<Range<u64>> {
        let metadata = self.metadata.metadata();
        let (group, descr) = (metadata.row_group(at), metadata.file_metadata().schema_descr());
        (0..group.num_columns())
            .filter(|&c| self.picked.contains(&descr.get_column_root_idx(c)))
            .map(|c| {
                let (start, length) = group.column(c).byte_range();
                start..start + length
            })
            .collect()
    }

    /// Fetches row group `at`.
    fn fetch<E: From<String>>(
        &mut self,
        at: usize,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<ParquetRecordBatchReader, E> {
        let metadata = self.metadata.metadata();
        let (ranges, descr) = (self.ranges(at), metadata.file_metadata().schema_descr());
        self.held = fetched_bytes(&ranges).saturating_add(metadata.memory_size());
        hold(self.held)?;
        let ahead = self.ahead.take();
        let fetching = ahead.unwrap_or_else(|| self.objects.start_fetch(&self.path, ranges.clone()));
        let pieces = self.objects.fetched(&self.path, fetching)?;
        let fetched = Fetched {
            len: self.size,
            pieces: ranges.iter().map(|r| r.start).zip(pieces).collect(),
        };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(fetched, self.metadata.clone())
            .with_row_groups(vec![at])
            .with_projection(ProjectionMask::roots(descr, self.picked.iter().copied()))
            .with_batch_size(self.rows_per_batch);
        Ok(reader.build().map_err(|e| unread(&self.path, e))?)
    }
}

fn unread(path: &Path, why: impl std::fmt::Display) -> String {
    format!("could not read {path} as Parquet: {why}")
}

/// Returns `field`, a file's column, with each INT96 timestamp in microseconds: in nanoseconds, as it reads otherwise,
/// a date after 2262 wraps around to another. `leaves` are the columns of values in `field`, in order.
fn int96_as_micros<'a>(field: &FieldRef, leaves: &mut impl Iterator<Item = &'a ColumnDescPtr>) -> FieldRef {
    let ty = match field.data_type() {
        Arrow::Struct(fields) => Arrow::Struct(fields.iter().map(|f| int96_as_micros(f, leaves)).collect()),
        Arrow::List(element) => Arrow::List(int96_as_micros(element, leaves)),
        Arrow::Map(entries, sorted) => Arrow::Map(int96_as_micros(entries, leaves), *sorted),
        ty => match leaves.next().map(|leaf| leaf.physical_type()) {
            Some(PhysicalType::INT96) => Arrow::Timestamp(TimeUnit::Microsecond, None),
            _ => ty.clone(),
        },
    };
    Arc::new(field.as_ref().clone().with_data_type(ty))
}

/// The footer of the Parquet file at `path`, `size` bytes long; `hold` is told the bytes it holds.
pub(crate) fn footer<E: From<String>>(
    objects: &Objects,
    path: &Path,
    size: u64,
    mut hold: impl FnMut(usize) -> Result<(), E>,
) -> Result<ParquetMetaData, E> {
    let mut tail = FOOTER_GUESS.min(size);
    loop {
        let start = size - tail;
        hold(usize::try_from(tail).unwrap_or(usize::MAX))?;
        let fetched = objects.fetch(path, std::slice::from_ref(&(start..size)))?.remove(0);
        let mut reader = ParquetMetaDataReader::new();
        match reader.try_parse_sized(&fetched, size).and_then(|()| reader.finish()) {
            Ok(metadata) => {
                hold(metadata.memory_size())?;
                return Ok(metadata);
            }
            Err(ParquetError::NeedMoreData(needed)) if (needed as u64) > tail && (needed as u64) <= size => {
                tail = needed as u64;
            }
            Err(e) => return Err(unread(path, e).into()),
        }
    }
}

/// Parts of a file fetched from the store, read as the whole file is.
struct Fetched {
    len: u64,
    /// Each part's offset in the file, and its bytes.
    pieces: Vec<(u64, Bytes)>,
}

impl Fetched {
    fn slice(&self, start: u64, length: Option<usize>) -> parquet::errors::Result<Bytes> {
        for (offset, bytes) in &self.pieces {
            let end = offset + bytes.len() as u64;
            if (*offset..end).contains(&start) {
                let from = (start - offset) as usize;
                let to = length.map_or(bytes.len(), |l| from + l);
                if to <= bytes.len() {
                    return Ok(bytes.slice(from..to));
                }
            }
        }
        Err(ParquetError::NeedMoreData((self.len - start) as usize))
    }
}

impl Length for Fetched {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for Fetched {
    type T = tokio_util::bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.slice(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.slice(start, Some(length))
    }
}

/// Why a missing table is not written: its destination may not create it (`TableChanges::auto_create`).
pub(crate) const NOT_CREATED: &str =
    "the table does not exist, and `auto-create` is off. Create the table, or turn on `auto-create`";

/// Why a table lacking the record's `columns` is not written: its destination may not change its schema
/// (`TableChanges::evolve_schema`).
pub(crate) fn not_evolved(columns: &[String]) -> String {
    format!(
        "the record has fields the table has no columns for: {}. `evolve schema` is off, so remove those fields from \
         the pipeline, add the columns to the table, or turn on `evolve schema`",
        columns.join(", ")
    )
}

/// Returns why a table's column at `path`, of type `table`, does not take the record's field of type `record`, which a
/// file writes as `written`.
pub(crate) fn mismatch(path: &str, table: impl fmt::Display, record: &DataType, written: &str) -> String {
    format!(
        "{path} is {table} in the table, and the record writes {} there as {written}; rename the field in the \
         pipeline or the column in the table",
        record.spell()
    )
}

/// Returns why a table's column at `path`, which `term` says holds no null, does not take a field the record may leave
/// null.
pub(crate) fn left_null(path: &str, term: &str) -> String {
    format!("the table's column {path} is {term}, and the record may leave it null")
}

/// Returns whether a table's column takes the record's leaf `t`: `own` says whether the column's own type is `t`'s
/// type, and `narrow` is the narrower type the column is written as, or `None` (`parquet::narrows`).
pub(crate) fn takes_leaf(t: &DataType, own: impl FnOnce(&DataType) -> bool, narrow: Option<Arrow>) -> bool {
    !matches!(t, DataType::Array(_) | DataType::Struct(..))
        && (own(t) || narrow.is_some_and(|to| crate::io::parquet::narrows(t, &to)))
}

/// The most bytes a table's or column's comment has. It is the most that AWS Glue takes for a column's
/// (https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-catalog-tables.html).
const COMMENT_BYTES: usize = 255;

/// The comment for the column at `path`: the description `schemas` give its field, on one line and at most
/// `COMMENT_BYTES` long. None when they give none.
pub(crate) fn comment(schemas: &[Arc<crate::schema::Schema>], path: &str) -> Option<String> {
    one_line(crate::schema::description(schemas, path)?)
}

/// `description` as a comment: on one line and at most `COMMENT_BYTES` long. None when it is blank.
pub(crate) fn one_line(description: &str) -> Option<String> {
    let words: Vec<&str> = description.split_whitespace().collect();
    let mut text = words.join(" ");
    text.truncate(text.floor_char_boundary(COMMENT_BYTES));
    (!text.is_empty()).then_some(text)
}

/// Logs whether `destination` gave `table` or its columns comments. Records are written with or without them.
pub(crate) fn log_commented(destination: &str, table: &str, commented: Result<bool, String>) {
    match commented {
        Ok(true) => {
            tracing::info!(name: "comments_added", target: "destinations", destination, table, "descriptions from the pipeline were added as comments to a table or its columns")
        }
        Ok(false) => {}
        Err(why) => {
            tracing::warn!(name: "comments_not_added", target: "destinations", destination, table, error = %why, "comments could not be added to a table or its columns; the destination tries again when it next opens the table")
        }
    }
}

/// Why compile refuses a table destination whose routes writing its default table write different records.
pub(crate) const MIXED_RECORDS: &str = "the routes writing here write different records, and a table has one schema";

/// Returns whether a map column at `path` takes the record's `t`. `strings` says its values are strings; otherwise
/// `takes` says whether a leaf fits its value type. It takes a struct whose fields' values each fit, a variant, and,
/// in a map of strings, a column of other keys (`other_keys`, as `parquet::other_keys_columns` names them). A
/// variant's values and the other keys' are checked row by row (`parquet::Schema::unfit`); a map of strings takes any
/// value's text.
pub(crate) fn fills_map(
    t: &DataType,
    path: &str,
    other_keys: &[String],
    strings: bool,
    takes: impl Fn(&DataType) -> bool,
) -> bool {
    let other = |path: &str| other_keys.iter().any(|c| c == path);
    match t {
        DataType::Variant => true,
        DataType::Str if other(path) => strings,
        DataType::Struct(fields, _) => crate::io::parquet::columns(fields).iter().all(|(name, t)| match t {
            _ if strings => true,
            DataType::Variant => true,
            DataType::Str if other(&crate::io::parquet::at(path, name)) => true,
            t => takes(t),
        }),
        _ => false,
    }
}

/// `names`, a path of the table's columns, as the chunk of `record` names it: where the table's column holds an open
/// struct's other keys, the chunk's is `OTHER_KEYS` (`OtherKeys::Column`); where it holds one of them as a column of
/// its own (`OtherKeys::Each`), the chunk's is that key in `OTHER_KEYS`.
pub(crate) fn in_chunk(record: &DataType, other_keys: &OtherKeys, names: &[String]) -> Vec<String> {
    let mut ty = Some(record);
    (names.iter())
        .flat_map(|name| match ty {
            Some(DataType::Struct(fields, open)) => match fields.iter().find(|(n, _)| n == name) {
                Some((_, t)) => {
                    ty = Some(t);
                    vec![name.clone()]
                }
                None => {
                    ty = None;
                    match other_keys {
                        OtherKeys::Column(column) if *open && **column == **name => vec![OTHER_KEYS.to_string()],
                        OtherKeys::Each if *open => vec![OTHER_KEYS.to_string(), name.clone()],
                        _ => vec![name.clone()],
                    }
                }
            },
            _ => {
                ty = None;
                vec![name.clone()]
            }
        })
        .collect()
}

/// The column at `names` in `batch` and the row of it that row `at` reads: row `at`, or row 0 of the one-row column of
/// a key of `OTHER_KEYS`. None when the record does not write it, a struct on the way to it is null on row `at`, or the
/// row holds no such key: a column the table keeps and the record does not write is null in its files.
pub(crate) fn column_at(
    batch: &arrow_array::RecordBatch,
    names: &[String],
    at: usize,
) -> Result<Option<(ArrayRef, usize)>, String> {
    let Some(mut column) = batch.column_by_name(&names[0]).cloned() else {
        return Ok(None);
    };
    for (k, name) in names.iter().enumerate().skip(1) {
        if column.is_null(at) {
            return Ok(None);
        }
        if names[k - 1] == OTHER_KEYS {
            let key = crate::io::parquet::other_key(column.as_string::<i32>().value(at), name);
            return Ok(key.filter(|_| k + 1 == names.len()).map(|key| (key, 0)));
        }
        let Some(parent) = column.as_struct_opt() else {
            return Err(format!(
                "the row's {} is no struct, and the table's partition reads {} in it",
                names[..names.len() - 1].join("."),
                names.join(".")
            ));
        };
        match parent.column_by_name(name) {
            Some(child) => column = child.clone(),
            None => return Ok(None),
        }
    }
    Ok(Some((column, at)))
}

/// `valid_date_days` for parts read as signed numbers; None for a negative or oversized one.
pub(crate) fn date_days(y: i64, m: i64, d: i64) -> Option<i64> {
    valid_date_days(y, u32::try_from(m).ok()?, u32::try_from(d).ok()?)
}

/// `want` numbers joined by `-`, the first of which may carry a sign.
pub(crate) fn signed_parts(s: &str, want: usize) -> Option<Vec<i64>> {
    let (negative, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let mut parts = body
        .split('-')
        .map(|p| (!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())).then(|| p.parse().ok())?)
        .collect::<Option<Vec<i64>>>()?;
    if parts.len() != want {
        return None;
    }
    if negative {
        parts[0] = -parts[0];
    }
    Some(parts)
}

/// Returns the 16 bytes of the UUID that `text` spells, in the 8-4-4-4-12 form of `f79c3e09-677c-4bbd-a479-3f349cb785e7`,
/// its digits in either case. Returns `None` when `text` is not in that form.
pub(crate) fn uuid_bytes(text: &str) -> Option<Vec<u8>> {
    let dashes = text.char_indices().filter(|(_, c)| *c == '-').map(|(i, _)| i);
    (text.len() == 36 && dashes.eq([8, 13, 18, 23])).then_some(())?;
    BytesForm::Hex.bytes(text.replace('-', "").as_bytes())
}

/// Returns `bytes`, a UUID's 16, as text in that form.
pub(crate) fn uuid_text(bytes: &[u8]) -> String {
    let hex = BytesForm::Hex.text(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// Days since 1970-01-01 of `2026-10-10`, its year signed.
pub(crate) fn parse_date(s: &str) -> Option<i64> {
    let [y, m, d] = signed_parts(s, 3)?[..] else {
        return None;
    };
    date_days(y, m, d)
}

/// Microseconds of `2026-10-10T13:05:09.000123`; the fraction may have up to six digits, or be left out.
pub(crate) fn parse_timestamp(s: &str) -> Option<i64> {
    let (date, time) = s.split_once('T')?;
    let (hms, fraction) = time.split_once('.').unwrap_or((time, ""));
    let [h, m, sec] = hms
        .split(':')
        .map(|p| (p.len() == 2).then(|| p.parse::<i64>().ok())?)
        .collect::<Option<Vec<_>>>()?[..]
    else {
        return None;
    };
    if h > 23 || m > 59 || sec > 59 || fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let micros = format!("{fraction:0<6}").parse::<i64>().ok()?;
    let day = parse_date(date)?;
    day.checked_mul(MICROS_PER_DAY)?
        .checked_add(((h * 60 + m) * 60 + sec) * 1_000_000 + micros)
}

/// Row `at` of `column` as a value of the table's `kind`; None when null.
pub(crate) fn read(column: &ArrayRef, at: usize, kind: &Kind, names: &[String]) -> Result<Option<Literal>, String> {
    if column.is_null(at) {
        return Ok(None);
    }
    let value = match (kind, column.data_type()) {
        (Kind::Boolean, Arrow::Boolean) => Literal::Boolean(column.as_boolean().value(at)),
        (Kind::Long, Arrow::Int64) => Literal::Long(column.as_primitive::<Int64Type>().value(at)),
        (Kind::Int, Arrow::Int32) => Literal::Int(column.as_primitive::<Int32Type>().value(at)),
        // A column's default is of the table's type.
        (Kind::Byte, Arrow::Int8) => Literal::Int(column.as_primitive::<Int8Type>().value(at).into()),
        (Kind::Short, Arrow::Int16) => Literal::Int(column.as_primitive::<Int16Type>().value(at).into()),
        // A row's column is the record's, wider than a table may hold it (`parquet::narrows`).
        (Kind::Byte | Kind::Short | Kind::Int, Arrow::Int64)
        | (Kind::Float, Arrow::Float64)
        | (Kind::Uuid, Arrow::Utf8)
        | (Kind::Fixed(_), Arrow::Binary) => {
            let to = kind.narrowed().expect("a narrower kind");
            if let Some(why) = crate::io::parquet::misfit(column, at, &to) {
                return Err(format!("{} {why}", names.join(".")));
            }
            match column.data_type() {
                Arrow::Int64 => Literal::Int(column.as_primitive::<Int64Type>().value(at) as i32),
                Arrow::Utf8 | Arrow::Binary => {
                    Literal::Binary(crate::io::parquet::fixed_bytes(column, at).expect("a value `misfit` passes"))
                }
                // Rounded: what a float column is.
                _ => Literal::Double(column.as_primitive::<Float64Type>().value(at) as f32 as f64),
            }
        }
        (Kind::Date, Arrow::Timestamp(TimeUnit::Microsecond, Some(_))) => {
            let us = column.as_primitive::<TimestampMicrosecondType>().value(at);
            // Every day an i64 of microseconds reaches is an i32.
            Literal::Date(us.div_euclid(crate::ops::civil::MICROS_PER_DAY) as i32)
        }
        (Kind::Float, Arrow::Float32) => Literal::Double(column.as_primitive::<Float32Type>().value(at) as f64),
        (Kind::Double, Arrow::Float64) => Literal::Double(column.as_primitive::<Float64Type>().value(at)),
        (Kind::Date, Arrow::Date32) => Literal::Date(column.as_primitive::<Date32Type>().value(at)),
        (Kind::Timestamp | Kind::Timestamptz, Arrow::Timestamp(TimeUnit::Microsecond, _)) => {
            Literal::Micros(column.as_primitive::<TimestampMicrosecondType>().value(at))
        }
        (Kind::String, Arrow::Utf8) => Literal::String(column.as_string::<i32>().value(at).to_string()),
        (Kind::Binary, Arrow::Binary) => Literal::Binary(column.as_binary::<i32>().value(at).to_vec()),
        // A column's default arrives as fixed-size bytes.
        (Kind::Uuid | Kind::Fixed(_), Arrow::FixedSizeBinary(_)) => {
            Literal::Binary(column.as_fixed_size_binary().value(at).to_vec())
        }
        (_, arrow) => {
            return Err(format!(
                "the column {} is {arrow} in the row, and the table's partition reads it as {kind}",
                names.join(".")
            ));
        }
    };
    Ok(Some(value))
}

/// Escapes `s` as Java's `URLEncoder` does: letters, digits and `.-*_` as they are, a space as `+`, every other byte
/// of its UTF-8 as `%XX`.
pub(crate) fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => out.push(b as char),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// A date as Java's LocalDate writes it: four digits of year, more with a `+` past 9999.
pub(crate) fn iso_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    let year = match y {
        10_000.. => format!("+{y}"),
        0..10_000 => format!("{y:04}"),
        _ => format!("-{:04}", -y),
    };
    format!("{year}-{m:02}-{d:02}")
}

/// A row group's min or max as the footer holds it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Bound {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
}

impl Bound {
    /// The order of bounds of one variant, None across two. A float's is IEEE 754 totalOrder, where -0.0 comes
    /// before 0.0, as Iceberg orders its bounds; `PartialOrd` would take them as equal.
    fn order(&self, other: &Bound) -> Option<Ordering> {
        use Bound as B;
        match (self, other) {
            (B::Boolean(a), B::Boolean(b)) => Some(a.cmp(b)),
            (B::Int(a), B::Int(b)) => Some(a.cmp(b)),
            (B::Long(a), B::Long(b)) => Some(a.cmp(b)),
            (B::Float(a), B::Float(b)) => Some(a.total_cmp(b)),
            (B::Double(a), B::Double(b)) => Some(a.total_cmp(b)),
            (B::Bytes(a), B::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// One leaf column's statistics across a file's row groups.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ColumnStats {
    /// Compressed bytes.
    pub(crate) size: i64,
    /// Values, nulls included.
    pub(crate) values: i64,
    /// `None` when a row group does not count them.
    pub(crate) nulls: Option<i64>,
    /// The least and the greatest value. `None` when the column takes no bounds or a row group with values lacks them.
    pub(crate) bounds: Option<(Bound, Bound)>,
}

/// The statistics of leaf `column` of the file `metadata` describes. `kind` is its type when the format keeps bounds
/// for it; a leaf inside a list or a map, and a timestamp not in microseconds, has none.
pub(crate) fn column_stats(metadata: &ParquetMetaData, column: usize, kind: Option<&Kind>) -> ColumnStats {
    let descr = metadata.file_metadata().schema_descr().column(column);
    let micros = match descr.logical_type_ref() {
        Some(LogicalType::Timestamp(t)) => matches!(t.unit, ParquetTimeUnit::MICROS),
        _ => true,
    };
    let bound_kind = kind.filter(|_| descr.max_rep_level() == 0 && micros);

    let (mut size, mut values, mut nulls) = (0i64, 0i64, Some(0i64));
    // `None` once a row group with values has no min or max: then the file has no bounds for the column.
    let mut bounds: Option<Option<(Bound, Bound)>> = bound_kind.map(|_| None);
    for row_group in metadata.row_groups() {
        let chunk = row_group.column(column);
        size += chunk.compressed_size();
        values += chunk.num_values();
        let statistics = chunk.statistics();
        let null_count = statistics.and_then(|s| s.null_count_opt());
        nulls = nulls.zip(null_count).map(|(n, more)| n + more as i64);
        let (Some(kind), Some(so_far)) = (bound_kind, bounds.take()) else {
            continue;
        };
        bounds = match (statistics.and_then(|s| min_max(s, kind)), so_far) {
            (Some(here), None) => Some(Some(here)),
            (Some((lo, hi)), Some((low, high))) => Some(Some((
                if lo.order(&low) == Some(Ordering::Less) {
                    lo
                } else {
                    low
                },
                if hi.order(&high) == Some(Ordering::Greater) {
                    hi
                } else {
                    high
                },
            ))),
            (None, so_far) if null_count == Some(chunk.num_values() as u64) => Some(so_far),
            (None, _) => None,
        };
    }
    ColumnStats {
        size,
        values,
        nulls,
        bounds: bounds.flatten(),
    }
}

/// The lowest and the highest values of the shredded keys of a variant column, whose metadata is leaf `column` of the
/// file, as both formats store them: each is a variant's metadata and then its value, an object from a key's path to
/// the bound. A string is cut to `length` code points. `None` when no key has bounds.
///
/// A key has bounds when each of its values is an integer, a float, a time or a string, all of one type, and none is
/// NaN. A variant that is not an object has no keys, so it does not change their bounds.
pub(crate) fn variant_bounds(file: &ParquetMetaData, column: usize, length: usize) -> Option<(Vec<u8>, Vec<u8>)> {
    let schema = file.file_metadata().schema_descr();
    let metadata = schema.column(column);
    let (_, variant) = metadata.path().parts().split_last()?;
    let (mut lows, mut highs) = (Vec::new(), Vec::new());
    for typed in column + 1..schema.num_columns() {
        let descr = schema.column(typed);
        let Some(within) = descr.path().parts().strip_prefix(variant) else {
            break;
        };
        let kind = match (descr.physical_type(), descr.logical_type_ref()) {
            (PhysicalType::INT64, None) => Kind::Long,
            (PhysicalType::INT64, Some(LogicalType::Timestamp(_))) => Kind::Timestamptz,
            (PhysicalType::DOUBLE, None) => Kind::Double,
            (PhysicalType::BYTE_ARRAY, Some(LogicalType::String)) => Kind::String,
            _ => continue,
        };
        // The leaf before a typed one has the key's values of other types.
        let untyped = column_stats(file, typed - 1, None);
        let every_one_typed = untyped.nulls == Some(untyped.values);
        let Some((low, high)) = column_stats(file, typed, Some(&kind)).bounds else {
            continue;
        };
        if every_one_typed {
            let path = normalized_path(within);
            lows.extend(variant_bound(low, &kind, length, false).map(|low| (path.clone(), low)));
            highs.extend(variant_bound(high, &kind, length, true).map(|high| (path, high)));
        }
    }
    let object = |bounds: Vec<(String, Vec<u8>)>| {
        let mut object = Vec::new();
        let open = variant::begin_object(&mut object);
        for (path, bound) in &bounds {
            variant::put_key(&mut object, path);
            object.extend(bound);
        }
        variant::end(&mut object, open, bounds.len());
        let (metadata, value) = parquet_variant::encode(variant::Encoded::check(&object));
        [metadata, value].concat()
    };
    (!lows.is_empty() || !highs.is_empty()).then(|| (object(lows), object(highs)))
}

/// Returns `bound`, of a shredded key, as a variant, with a string cut to `length` code points. `None` for a highest
/// value when no string of that length is above it.
fn variant_bound(bound: Bound, kind: &Kind, length: usize, highest: bool) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    match (bound, kind) {
        (Bound::Long(micros), Kind::Timestamptz) => variant::put_datetime(&mut out, micros),
        (Bound::Long(v), _) => variant::put_i64(&mut out, v),
        (Bound::Double(v), _) => variant::put_f64(&mut out, v),
        (Bound::Bytes(text), _) => {
            let text = String::from_utf8(text).ok()?;
            variant::put_str(&mut out, &truncate_string(&text, length, highest)?);
        }
        _ => return None,
    }
    Some(out)
}

/// The normalized JSON path (<https://www.rfc-editor.org/rfc/rfc9535.html#name-normalized-paths>) of the shredded key
/// whose typed column is at `within` in its variant. The Parquet path has a `typed_value` before each key and at its
/// end.
fn normalized_path(within: &[String]) -> String {
    let keys = within.iter().skip(1).step_by(2).map(|key| {
        // JSON escapes the same characters in the same way, except for the quotes.
        let quoted = spell_quoted(key);
        let escaped = quoted[1..quoted.len() - 1].replace("\\\"", "\"").replace('\'', "\\'");
        format!("['{escaped}']")
    });
    format!("${}", keys.collect::<String>())
}

fn min_max(statistics: &Statistics, kind: &Kind) -> Option<(Bound, Bound)> {
    use Kind as K;
    match (kind, statistics) {
        (K::Boolean, Statistics::Boolean(s)) => Some((Bound::Boolean(*s.min_opt()?), Bound::Boolean(*s.max_opt()?))),
        (K::Byte | K::Short | K::Int | K::Date, Statistics::Int32(s)) => {
            Some((Bound::Int(*s.min_opt()?), Bound::Int(*s.max_opt()?)))
        }
        (K::Long | K::Timestamp | K::Timestamptz, Statistics::Int64(s)) => {
            Some((Bound::Long(*s.min_opt()?), Bound::Long(*s.max_opt()?)))
        }
        (K::Float, Statistics::Float(s)) => {
            let (min, max) = (*s.min_opt()?, *s.max_opt()?);
            (s.nan_count_opt() == Some(0)).then_some((Bound::Float(min), Bound::Float(max)))
        }
        (K::Double, Statistics::Double(s)) => {
            let (min, max) = (*s.min_opt()?, *s.max_opt()?);
            (s.nan_count_opt() == Some(0)).then_some((Bound::Double(min), Bound::Double(max)))
        }
        // A deprecated min/max was ordered as signed bytes, which is not the order of a string or a binary.
        (K::String | K::Binary, Statistics::ByteArray(s)) if !statistics.is_min_max_deprecated() => Some((
            Bound::Bytes(s.min_opt()?.data().to_vec()),
            Bound::Bytes(s.max_opt()?.data().to_vec()),
        )),
        (K::Uuid | K::Fixed(_), Statistics::FixedLenByteArray(s)) if !statistics.is_min_max_deprecated() => Some((
            Bound::Bytes(s.min_opt()?.data().to_vec()),
            Bound::Bytes(s.max_opt()?.data().to_vec()),
        )),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use arrow_array::{
        BinaryArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int64Array, RecordBatch, StringArray,
        TimestampMicrosecondArray,
    };
    use object_store::ObjectStoreExt;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::fuzz::Rng;

    #[test]
    fn a_column_takes_its_own_type_or_one_it_holds_narrower_and_never_a_nested_type() {
        let own = |_: &DataType| true;
        let other = |_: &DataType| false;
        assert!(takes_leaf(&DataType::I64, own, None));
        assert!(
            takes_leaf(&DataType::I64, other, Some(Arrow::Int32)),
            "an int column takes a long narrower"
        );
        assert!(!takes_leaf(&DataType::Str, other, Some(Arrow::Int32)));
        assert!(!takes_leaf(&DataType::I64, other, None));
        let array = DataType::Array(Box::new(DataType::I64));
        assert!(!takes_leaf(&array, own, None), "a nested type is no leaf");
    }

    /// A column's bounds as `variant_bounds` gives them, each key's path with its bound.
    pub(crate) fn read_bounds(bounds: &[u8]) -> BTreeMap<String, String> {
        // The header of the metadata gives the width of its offsets. The last offset gives how many bytes the keys take.
        let width = usize::from(bounds[0] >> 6) + 1;
        let uint = |at: usize| (0..width).fold(0, |sum, i| sum | usize::from(bounds[at + i]) << (8 * i));
        let keys = uint(1);
        let offsets = 1 + width;
        let (metadata, value) = bounds.split_at(offsets + (keys + 1) * width + uint(offsets + keys * width));
        let read = ::parquet_variant::Variant::try_new(metadata, value).unwrap();
        let object = read.as_object().expect("the bounds are an object");
        let text = |v: ::parquet_variant::Variant| match v {
            ::parquet_variant::Variant::Int64(v) => format!("{v}"),
            ::parquet_variant::Variant::Double(v) => format!("{v:?}"),
            ::parquet_variant::Variant::TimestampMicros(v) => format!("at {}", v.timestamp_micros()),
            other => serde_json::json!(other.as_string().expect("a string")).to_string(),
        };
        (object.iter())
            .map(|(path, bound)| (path.to_string(), text(bound)))
            .collect()
    }

    /// A comment is one line, cut at the last character that fits. A blank description makes none.
    #[test]
    fn a_description_is_cut_to_one_line_that_fits() {
        assert_eq!(one_line("two\n  lines ").as_deref(), Some("two lines"));
        assert_eq!(one_line(&"é".repeat(300)), Some("é".repeat(127)));
        assert_eq!(one_line(" \n "), None);
    }

    /// One or two schemas that each describe some of `record`'s fields, at any depth, in the kinds of text a person
    /// writes: blank, on several lines, or too long for a comment.
    pub(crate) fn describing_some(rng: &mut Rng, record: &DataType) -> Vec<Arc<crate::schema::Schema>> {
        fn walk(t: &DataType, path: &str, out: &mut Vec<String>) {
            match t {
                DataType::Struct(fields, _) => {
                    for (name, t) in fields {
                        let path = crate::io::parquet::at(path, name);
                        walk(t, &path, out);
                        out.push(path);
                    }
                }
                DataType::Array(element) => walk(element, path, out),
                _ => {}
            }
        }
        let mut paths = Vec::new();
        walk(record, "", &mut paths);
        (0..1 + rng.below(2))
            .map(|_| {
                let mut rows: Vec<(&str, &str, String)> = Vec::new();
                for path in &paths {
                    let text = match rng.below(6) {
                        0 => continue,
                        1 => " \n ".to_string(),
                        2 => format!("the {path}\n\tof  a <b>record</b>"),
                        3 => "é".repeat(120 + rng.below(20)),
                        4 => "word ".repeat(45 + rng.below(20)),
                        _ => format!("{} {}", rng.next_u64(), path),
                    };
                    rows.push((path, "{...}", text));
                }
                let rows: Vec<_> = rows
                    .iter()
                    .map(|(path, ty, text)| (*path, *ty, text.as_str()))
                    .collect();
                crate::schema::tests::describing(&rows)
            })
            .collect()
    }

    /// Whether `after` is the comment a table should have, when its comment was `before` and its rows gave `comment`.
    /// An empty string stands for no comment.
    pub(crate) fn table_as_described(comment: Option<&str>, before: &str, after: &str) -> Result<(), String> {
        let expected = if before.is_empty() {
            comment.unwrap_or_default()
        } else {
            before
        };
        match after == expected {
            true => Ok(()),
            false => Err(format!("the table's comment is {after:?}, not {expected:?}")),
        }
    }

    /// Whether `after`, each column's comment by its path, is `before` once `schemas` gave the columns without a
    /// comment theirs. A column without one has an empty one here.
    pub(crate) fn as_described(
        schemas: &[Arc<crate::schema::Schema>],
        before: &BTreeMap<String, String>,
        after: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        if !before.keys().eq(after.keys()) {
            return Err(format!("the columns {before:?} became {after:?}"));
        }
        for (path, now) in after {
            let had = &before[path];
            let words: Vec<&str> = (crate::schema::description(schemas, path).into_iter())
                .flat_map(str::split_whitespace)
                .collect();
            let description = words.join(" ");
            let right = match had.is_empty() {
                false => now == had,
                true if description.len() <= 255 => *now == description,
                // Cut at the last character that fits, and none is over 4 bytes.
                true => description.starts_with(now) && (252..=255).contains(&now.len()),
            };
            if !right {
                return Err(format!(
                    "{path} had the comment {had:?}, its description is {description:?}, and it has {now:?}"
                ));
            }
        }
        Ok(())
    }

    /// The footer of a file whose one column, `field`, has the variants `rows`, each in smeltr's own encoding. It is
    /// shredded, and has `group` rows in each row group.
    pub(crate) fn variant_file(
        field: Field,
        annotations: &[(i32, LogicalType)],
        rows: &[Vec<u8>],
        group: usize,
    ) -> ParquetMetaData {
        use crate::io::parquet::{FileWriter, Shredding};
        let (metadata, value): (Vec<_>, Vec<_>) = (rows.iter())
            .map(|row| parquet_variant::encode(variant::Encoded::check(row)))
            .unzip();
        let parts = [metadata, value].map(|part| Arc::new(BinaryArray::from_iter_values(part)) as ArrayRef);
        let Arrow::Struct(fields) = field.data_type().clone() else {
            panic!("{field} is no variant group")
        };
        let docs: ArrayRef = Arc::new(arrow_array::StructArray::new(fields, parts.into(), None));
        let schema = Arc::new(Schema::new(vec![field]));
        let shredding = Some(Shredding {
            rows: 100,
            columns: 100,
        });
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group))
            .build();
        let mut writer = FileWriter::of_table(schema.clone(), &props, annotations, shredding, ROW_GROUPS);
        for row in 0..rows.len() {
            writer.write_batch(RecordBatch::try_new(schema.clone(), vec![docs.slice(row, 1)]).unwrap());
        }
        writer.finish().1.metadata
    }

    /// The bounds of the variants `rows` in a file with `group` rows in each row group.
    fn bounds_of(rows: &[Vec<u8>], group: usize, length: usize) -> Option<[BTreeMap<String, String>; 2]> {
        let field = Field::new("doc", crate::io::parquet::variant_group(), true);
        let (low, high) = variant_bounds(&variant_file(field, &[], rows, group), 0, length)?;
        Some([read_bounds(&low), read_bounds(&high)])
    }

    /// The JSON objects `docs` in smeltr's own encoding.
    pub(crate) fn encoded(docs: &[&str]) -> Vec<Vec<u8>> {
        (docs.iter())
            .map(|doc| crate::format::row_value::variant_of(doc).get().bytes().to_vec())
            .collect()
    }

    #[test]
    fn a_shredded_key_has_bounds_when_all_its_values_are_of_one_type() {
        let rows = encoded(&[
            r#"{"n": 5, "s": "beta", "in": {"f": 1.5}, "mixed": 1, "it's \"\\": 1, "list": [1]}"#,
            r#"{"n": -2, "s": "alphabet", "in": {"f": 0.5}, "mixed": "x", "it's \"\\": 2, "list": [2]}"#,
            r#"{"s": "gamma ray", "in": {}, "it's \"\\": 3}"#,
        ]);
        let expected = |bounds: [(&str, &str); 4]| BTreeMap::from(bounds.map(|(k, v)| (k.to_string(), v.to_string())));
        for group in [1, 2, 100] {
            let [low, high] = bounds_of(&rows, group, 5).unwrap();
            let escaped = r#"$['it\'s "\\']"#;
            assert_eq!(
                low,
                expected([
                    ("$['in']['f']", "0.5"),
                    (escaped, "1"),
                    ("$['n']", "-2"),
                    ("$['s']", "\"alpha\"")
                ])
            );
            assert_eq!(
                high,
                expected([
                    ("$['in']['f']", "1.5"),
                    (escaped, "3"),
                    ("$['n']", "5"),
                    ("$['s']", "\"gammb\"")
                ])
            );
        }
        let [low, high] = bounds_of(&encoded(&["3", "7"]), 100, 5).unwrap();
        assert_eq!((low["$"].as_str(), high["$"].as_str()), ("3", "7"));
        assert_eq!(
            bounds_of(&encoded(&[r#"{"a": true}"#, r#"{"a": false}"#]), 100, 5),
            None
        );
    }

    #[test]
    fn a_variant_that_is_not_an_object_leaves_the_keys_bounds() {
        let sampled = [r#"{"n": 1}"#; 100];
        for odd in ["7", "\"text\"", "[1]", "null"] {
            let rows = encoded(&[&sampled[..], &[odd, r#"{"n": 9}"#]].concat());
            for group in [1, 1000] {
                let [low, high] = bounds_of(&rows, group, 16).unwrap();
                let only_n = |bound: &str| BTreeMap::from([("$['n']".to_string(), bound.to_string())]);
                assert_eq!((low, high), (only_n("1"), only_n("9")), "{odd}");
            }
        }
    }

    #[test]
    fn a_key_with_a_time_kept_as_text_has_no_bounds_and_the_other_keys_do() {
        let row = |n: i64, at: i64| {
            let mut row = Vec::new();
            let open = variant::begin_object(&mut row);
            variant::put_key(&mut row, "at");
            variant::put_datetime(&mut row, at);
            variant::put_key(&mut row, "n");
            variant::put_i64(&mut row, n);
            variant::end(&mut row, open, 2);
            row
        };
        let [low, high] = bounds_of(&[row(1, 0), row(2, 1), row(1000, i64::MAX)], 100, 16).unwrap();
        let only_n = |bound: &str| BTreeMap::from([("$['n']".to_string(), bound.to_string())]);
        assert_eq!((low, high), (only_n("1"), only_n("1000")));
    }

    #[test]
    fn a_shredded_key_with_a_nan_has_no_bounds() {
        let mut rows = encoded(&[r#"{"f": 1.0, "n": 1}"#, r#"{"f": 3.0, "n": 2}"#]);
        assert_eq!(bounds_of(&rows, 100, 16).unwrap()[0].len(), 2);
        let mut nan = Vec::new();
        let open = variant::begin_object(&mut nan);
        variant::put_key(&mut nan, "f");
        variant::put_f64(&mut nan, f64::NAN);
        variant::end(&mut nan, open, 1);
        rows.push(nan);
        for group in [1, 100] {
            let [low, high] = bounds_of(&rows, group, 16).unwrap();
            assert_eq!(low, BTreeMap::from([("$['n']".to_string(), "1".to_string())]));
            assert_eq!(high, BTreeMap::from([("$['n']".to_string(), "2".to_string())]));
        }
    }

    /// Adds to `into` every value of `v` that only objects enclose, under its path, with its type.
    fn walk(v: variant::Encoded, path: String, into: &mut BTreeMap<String, Vec<(&'static str, Bound)>>) {
        use variant::Value as V;
        let held = match variant::read(v) {
            V::Object(entries) => {
                for (key, value) in entries {
                    let escaped = |c: char| match c {
                        '\'' | '\\' => format!("\\{c}"),
                        '\n' => "\\n".to_string(),
                        '\u{1}' => "\\u0001".to_string(),
                        c => c.to_string(),
                    };
                    let key: String = key.chars().map(escaped).collect();
                    walk(value, format!("{path}['{key}']"), into);
                }
                ("object", Bound::Boolean(true))
            }
            V::I64(v) => ("integer", Bound::Long(v)),
            V::F64(v) => ("float", Bound::Double(v)),
            V::DateTime(FAR) => ("string", Bound::Bytes(FAR_TEXT.as_bytes().to_vec())),
            V::DateTime(v) => ("time", Bound::Long(v)),
            V::Str(v) => ("string", Bound::Bytes(v.as_bytes().to_vec())),
            _ => ("other", Bound::Boolean(true)),
        };
        into.entry(path).or_default().push(held);
    }

    /// A time that a variant keeps as text.
    const FAR: i64 = i64::MAX - 5;
    const FAR_TEXT: &str = "294247-01-10T04:00:54.775802Z";

    #[test]
    fn variant_bounds_fuzz_hold_every_value_of_their_key() {
        use crate::fuzz::{Coverage, Rng, run};

        const KEYS: [&str; 7] = ["a", "it's", "q\"", "\\", "\n\u{1}", "typed_value", "value"];

        /// Appends a value for a key, most of whose values are of type `kind`.
        fn put(rng: &mut Rng, kind: usize, depth: usize, out: &mut Vec<u8>) {
            let kind = if rng.chance(60) { rng.below(8) } else { kind };
            match kind {
                0 => variant::put_i64(out, *rng.pick(&[i64::MIN, -7, 0, 12, 300, i64::MAX])),
                1 => variant::put_f64(out, *rng.pick(&[-1.5, -0.0, 0.0, 2.25, 1e300, f64::NAN])),
                2 => variant::put_datetime(
                    out,
                    if rng.chance(40) {
                        FAR
                    } else {
                        rng.below(5_000_000) as i64
                    },
                ),
                3 | 4 => variant::put_str(
                    out,
                    rng.pick(&["", "beta", "alphabet", "\u{10ffff}\u{10ffff}\u{10ffff}x", "żółw"]),
                ),
                5 | 6 if depth > 0 => object(rng, depth - 1, out),
                5 | 6 => variant::put_i64(out, 1),
                _ => variant::put_null(out),
            }
        }

        fn object(rng: &mut Rng, depth: usize, out: &mut Vec<u8>) {
            let open = variant::begin_object(out);
            let mut count = 0;
            for (at, key) in KEYS.iter().enumerate() {
                if !rng.chance(5) {
                    variant::put_key(out, key);
                    put(rng, (at + depth) % 7, depth, out);
                    count += 1;
                }
            }
            variant::end(out, open, count);
        }

        let mut coverage = Coverage::new([
            "integer",
            "float",
            "time",
            "string",
            "lowest without a highest",
            "nested",
            "root",
            "time kept as text",
        ]);
        run(1..301, |seed| {
            let mut rng = Rng::seeded(seed);
            let scalars = rng.chance(8).then(|| rng.below(5));
            let rows: Vec<Vec<u8>> = (0..1 + rng.below(12))
                .map(|_| {
                    let mut row = Vec::new();
                    match scalars {
                        Some(kind) => put(&mut rng, kind, 0, &mut row),
                        None => object(&mut rng, 2, &mut row),
                    }
                    row
                })
                .collect();
            let mut held = BTreeMap::new();
            for row in &rows {
                walk(variant::Encoded::check(row), "$".to_string(), &mut held);
            }
            let far = ("string", Bound::Bytes(FAR_TEXT.as_bytes().to_vec()));
            if held.values().flatten().any(|v| *v == far) {
                coverage.reach("time kept as text");
            }
            let length = 1 + rng.below(4);
            let Some([low, high]) = bounds_of(&rows, 1 + rng.below(4), length) else {
                return Ok(());
            };
            for (path, text) in &low {
                let values = &held[path];
                let kind = values[0].0;
                if values.iter().any(|(other, _)| *other != kind) {
                    return Err(format!("{path} has bounds and values of several types: {values:?}"));
                }
                let least = |a: &&Bound, b: &&Bound| a.order(b).unwrap();
                let (min, max) = (
                    values.iter().map(|(_, v)| v).min_by(least).unwrap(),
                    values.iter().map(|(_, v)| v).max_by(least).unwrap(),
                );
                let said = |v: &Bound| match v {
                    Bound::Long(v) if kind == "time" => format!("at {v}"),
                    Bound::Long(v) => format!("{v}"),
                    Bound::Double(v) => format!("{v:?}"),
                    other => format!("{other:?}"),
                };
                let holds = match (min, max) {
                    (Bound::Bytes(min), Bound::Bytes(max)) => {
                        let text_of = |b: &String| serde_json::from_str::<String>(b).unwrap();
                        let (low, high) = (text_of(text), high.get(path).map(text_of));
                        if high.is_none() {
                            coverage.reach("lowest without a highest");
                        }
                        low.as_bytes() <= min.as_slice()
                            && low.chars().count() <= length
                            && high
                                .is_none_or(|high| high.as_bytes() >= max.as_slice() && high.chars().count() <= length)
                    }
                    (min, max) => *text == said(min) && high.get(path) == Some(&said(max)),
                };
                if !holds {
                    return Err(format!(
                        "{path}, of {values:?}, has bounds {text} and {:?}",
                        high.get(path)
                    ));
                }
                coverage.reach(kind);
                if path == "$" {
                    coverage.reach("root");
                } else if path.matches("['").count() > 1 {
                    coverage.reach("nested");
                }
            }
            Ok(())
        });
        coverage.assert_complete();
    }

    #[test]
    fn a_sweep_deletes_old_unreachable_objects_and_keeps_the_rest() {
        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        };
        let keys = [
            "t/data/kept",
            "t/data/lost",
            "t/metadata/lost",
            "t/database/lost",
            "u/lost",
        ]
        .map(Path::from);
        let runtime = objects.runtime.clone();
        for key in &keys {
            runtime.block_on(objects.store.put(key, vec![0].into())).unwrap();
        }
        let reachable = std::collections::HashSet::from([keys[0].clone()]);
        // `t/database` is under `t`, not `t/data`, and a place under another is listed again harmlessly.
        let places = ["t/data", "t"].map(Path::from);
        assert_eq!(
            sweep(
                &objects,
                &places,
                |p| reachable.contains(p),
                SystemTime::now() - Duration::from_secs(60)
            ),
            Ok(0)
        );
        assert_eq!(
            sweep(
                &objects,
                &places,
                |p| reachable.contains(p),
                SystemTime::now() + Duration::from_secs(1)
            ),
            Ok(3)
        );
        let left: Vec<bool> = keys
            .iter()
            .map(|k| runtime.block_on(objects.store.head(k)).is_ok())
            .collect();
        assert_eq!(left, [true, false, false, false, true]);
    }

    fn table(place: &str) -> TableKey {
        TableKey {
            destination: "lake".into(),
            place: place.into(),
        }
    }

    /// Maintenance of a table that only notes each kind it is asked to run.
    struct Noted(Arc<crate::sync::Mutex<Vec<Maintenance>>>);

    impl Maintain for Noted {
        fn maintain(&mut self, maintenance: Maintenance, _: &Arc<MemoryAccount>) {
            self.0.lock().push(maintenance);
        }
    }

    fn noted() -> (Box<dyn Maintain>, Arc<crate::sync::Mutex<Vec<Maintenance>>>) {
        let runs = Arc::new(crate::sync::Mutex::new(Vec::new()));
        (Box::new(Noted(runs.clone())), runs)
    }

    #[test]
    fn the_assigned_worker_maintains_a_table_daily_hourly_and_every_minute_while_a_committer_has_it_open() {
        let (keeper, runs) = noted();
        let listed = Listed::new(table("s3://b/maintained"), keeper);
        let (other, others) = noted();
        let _other = Listed::new(table("s3://b/maintained-elsewhere"), other);
        maintain_assigned(&crate::memory_bank::ample());
        assert!(runs.lock().is_empty(), "no maintenance before the assignment");
        assign(vec![table("s3://b/maintained")]);
        maintain_assigned(&crate::memory_bank::ample());
        maintain_assigned(&crate::memory_bank::ample());
        assert_eq!(
            *runs.lock(),
            [Maintenance::Daily],
            "a daily run counts as the more frequent ones"
        );
        let ago = |maintenance: Maintenance| Instant::now().checked_sub(maintenance.every()).unwrap();
        let backdate = |maintenance: Maintenance| {
            let mut tables = TABLES.lock();
            tables
                .get_mut(&table("s3://b/maintained"))
                .unwrap()
                .done
                .insert(maintenance, ago(maintenance));
        };
        backdate(Maintenance::Hourly);
        maintain_assigned(&crate::memory_bank::ample());
        backdate(Maintenance::Daily);
        backdate(Maintenance::Hourly);
        maintain_assigned(&crate::memory_bank::ample());
        assert_eq!(
            *runs.lock(),
            [Maintenance::Daily, Maintenance::Hourly, Maintenance::Daily]
        );
        backdate(Maintenance::EveryMinute);
        maintain_assigned(&crate::memory_bank::ample());
        assert_eq!(runs.lock().last(), Some(&Maintenance::EveryMinute));
        assert!(others.lock().is_empty(), "a table assigned to another worker");
        drop(listed);
        backdate(Maintenance::Hourly);
        maintain_assigned(&crate::memory_bank::ample());
        assert_eq!(runs.lock().len(), 4, "a table no committer has open");
    }

    #[test]
    fn a_line_that_a_run_logs_names_its_table() {
        struct Warns;
        impl Maintain for Warns {
            fn maintain(&mut self, _: Maintenance, _: &Arc<MemoryAccount>) {
                tracing::warn!(name: "noted", target: "destinations", "a line");
            }
        }
        let _listed = Listed::new(table("s3://b/warns"), Box::new(Warns));
        assign(vec![table("s3://b/warns")]);
        let events = crate::logs::handed(|| maintain_now(Maintenance::Hourly, &crate::memory_bank::ample()));
        let line = events.iter().find(|event| event.r#type == "noted").expect("the line");
        let has = |name: &str, value: &str| {
            (line.fields.iter()).any(|(n, v)| n == name && *v == crate::logs::Value::Str(value.into()))
        };
        assert!(has("destination", "lake") && has("place", "s3://b/warns"));
    }

    /// Maintenance of a table that panics, counting its runs.
    struct Panics(Arc<crate::sync::Mutex<usize>>);

    impl Maintain for Panics {
        fn maintain(&mut self, _: Maintenance, _: &Arc<MemoryAccount>) {
            *self.0.lock() += 1;
            panic!("a file no rule reads");
        }
    }

    #[test]
    fn a_run_longer_than_an_hour_is_warned_of_and_one_within_the_hour_is_not() {
        let key = table("s3://b/slow");
        let slow = |took| {
            crate::logs::said(|| ran(&key, took))
                .iter()
                .filter(|(level, _, name, _)| *level == tracing::Level::WARN && name == "table_maintenance_slow")
                .count()
        };
        assert_eq!(slow(Duration::from_secs(60 * 60 + 1)), 1);
        assert_eq!(slow(Duration::from_secs(60 * 60)), 0);
    }

    #[test]
    fn a_panic_in_one_tables_maintenance_fails_its_run_and_the_others_still_run() {
        let runs = Arc::new(crate::sync::Mutex::new(0));
        let _panics = Listed::new(table("s3://b/panics"), Box::new(Panics(runs.clone())));
        let (keeper, noted) = noted();
        let _noted = Listed::new(table("s3://b/runs"), keeper);
        assign(vec![table("s3://b/panics"), table("s3://b/runs")]);

        maintain_now(Maintenance::Hourly, &crate::memory_bank::ample());
        assert_eq!(*noted.lock(), [Maintenance::Hourly]);
        maintain_now(Maintenance::Hourly, &crate::memory_bank::ample());
        assert_eq!(*runs.lock(), 2, "the table is tried again on a later run");
    }

    #[test]
    fn a_table_is_listed_while_a_committer_has_it_open() {
        let place = "s3://b/listed";
        let first = Listed::new(table(place), noted().0);
        let second = Listed::new(table(place), noted().0);
        assert!(listed().contains(&table(place)));
        drop(first);
        assert!(listed().contains(&table(place)));
        drop(second);
        assert!(!listed().contains(&table(place)));
    }

    /// A partition on the name of the other keys' column is read from the chunk's `OTHER_KEYS` at that open struct, and
    /// under `each` a partition on a key's name is read from that key in `OTHER_KEYS`; every other name is read as it
    /// is.
    #[test]
    fn the_other_keys_column_is_read_from_the_chunk_s_own() {
        let names = |path: &[&str]| path.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let o = DataType::Struct(vec![("k".into(), DataType::I64)], true);
        let record = DataType::Struct(vec![("o".into(), o), ("a".into(), DataType::Str)], true);
        let column = OtherKeys::Column("extra".into());
        assert_eq!(in_chunk(&record, &column, &names(&["extra"])), [OTHER_KEYS]);
        assert_eq!(in_chunk(&record, &column, &names(&["o", "extra"])), ["o", OTHER_KEYS]);
        assert_eq!(in_chunk(&record, &column, &names(&["o", "k"])), ["o", "k"]);
        assert_eq!(in_chunk(&record, &OtherKeys::Drop, &names(&["extra"])), ["extra"]);
        let each = OtherKeys::Each;
        assert_eq!(in_chunk(&record, &each, &names(&["extra"])), [OTHER_KEYS, "extra"]);
        assert_eq!(
            in_chunk(&record, &each, &names(&["o", "extra"])),
            ["o", OTHER_KEYS, "extra"]
        );
        assert_eq!(in_chunk(&record, &each, &names(&["o", "k"])), ["o", "k"]);
        let closed = DataType::Struct(vec![("a".into(), DataType::Str)], false);
        assert_eq!(in_chunk(&closed, &column, &names(&["extra"])), ["extra"]);
        assert_eq!(in_chunk(&closed, &each, &names(&["extra"])), ["extra"]);
    }

    #[test]
    fn a_column_with_a_nan_has_no_bounds() {
        let bounds = |kind: Kind, values: ArrayRef| {
            let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            column_stats(&writer.close().unwrap(), 0, Some(&kind)).bounds
        };
        for (last, bounded) in [(3.0, true), (f64::NAN, false)] {
            let doubles = Float64Array::from(vec![Some(1.0), None, Some(last)]);
            assert_eq!(bounds(Kind::Double, Arc::new(doubles)).is_some(), bounded);
            let floats = Float32Array::from(vec![Some(1.0), None, Some(last as f32)]);
            assert_eq!(bounds(Kind::Float, Arc::new(floats)).is_some(), bounded);
        }
    }

    #[test]
    fn bounds_across_row_groups_put_negative_zero_below_zero() {
        let bounds = |values: Vec<f64>| {
            let batch = RecordBatch::try_from_iter([("v", Arc::new(Float64Array::from(values)) as ArrayRef)]).unwrap();
            let properties = WriterProperties::builder().set_max_row_group_row_count(Some(1)).build();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            let metadata = writer.close().unwrap();
            assert_eq!(metadata.num_row_groups(), 3);
            match column_stats(&metadata, 0, Some(&Kind::Double)).bounds {
                Some((Bound::Double(lo), Bound::Double(hi))) => (lo.to_bits(), hi.to_bits()),
                other => panic!("bounds {other:?}"),
            }
        };
        let zeros = ((-0.0f64).to_bits(), 0.0f64.to_bits());
        assert_eq!(bounds(vec![0.0, -0.0, 0.0]), zeros);
        assert_eq!(bounds(vec![-0.0, 0.0, -0.0]), zeros);
    }

    #[test]
    fn a_partition_value_is_read_as_the_table_holds_it_or_refused_where_it_cannot() {
        let names = ["v".to_string()];
        let longs: ArrayRef = Arc::new(Int64Array::from(vec![127, 128, -32_768, 40_000]));
        let at = |kind: Kind, row| read(&longs, row, &kind, &names);
        assert_eq!(at(Kind::Byte, 0), Ok(Some(Literal::Int(127))));
        assert_eq!(
            at(Kind::Byte, 1),
            Err("v is 128, which an 8-bit integer column cannot hold".into())
        );
        assert_eq!(at(Kind::Short, 2), Ok(Some(Literal::Int(-32_768))));
        assert_eq!(
            at(Kind::Short, 3),
            Err("v is 40000, which a 16-bit integer column cannot hold".into())
        );
        assert_eq!(at(Kind::Int, 3), Ok(Some(Literal::Int(40_000))));

        let doubles: ArrayRef = Arc::new(Float64Array::from(vec![0.1, 1e300, f64::NAN]));
        let at = |row| read(&doubles, row, &Kind::Float, &names);
        assert_eq!(at(0), Ok(Some(Literal::Double(0.1f32 as f64))));
        assert_eq!(at(1), Err("v is 1e300, beyond a 32-bit float column's range".into()));
        assert!(matches!(at(2), Ok(Some(Literal::Double(v))) if v.is_nan()));

        let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![-1]).with_timezone("UTC"));
        assert_eq!(read(&times, 0, &Kind::Timestamp, &names), Ok(Some(Literal::Micros(-1))));

        let id = "F79C3E09-677C-4BBD-A479-3F349CB785E7";
        let uuid = uuid_bytes(id).unwrap();
        assert_eq!(uuid_text(&uuid), id.to_ascii_lowercase());
        let strings: ArrayRef = Arc::new(StringArray::from(vec![id, "f79c3e09677c4bbda4793f349cb785e7"]));
        assert_eq!(read(&strings, 0, &Kind::Uuid, &names), Ok(Some(Literal::Binary(uuid))));
        assert_eq!(
            read(&strings, 1, &Kind::Uuid, &names),
            Err("v is \"f79c3e09677c4bbda4793f349cb785e7\", which a uuid column cannot hold: write a uuid as 8-4-4-4-12 hex digits".into())
        );
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&[1u8, 2][..], &[1, 2, 3][..]]));
        assert_eq!(
            read(&bytes, 0, &Kind::Fixed(2), &names),
            Ok(Some(Literal::Binary(vec![1, 2])))
        );
        assert_eq!(
            read(&bytes, 1, &Kind::Fixed(2), &names),
            Err("v is 3 bytes, which a 2-byte fixed column cannot hold".into())
        );
    }

    #[test]
    fn a_uuid_or_a_fixed_column_takes_its_bounds_from_the_footer() {
        let values = FixedSizeBinaryArray::try_from_iter([[9u8, 0], [1, 255], [5, 5]].into_iter()).unwrap();
        let batch = RecordBatch::try_from_iter([("v", Arc::new(values) as ArrayRef)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();
        assert_eq!(
            column_stats(&metadata, 0, Some(&Kind::Fixed(2))).bounds,
            Some((Bound::Bytes(vec![1, 255]), Bound::Bytes(vec![9, 0])))
        );
    }

    #[test]
    fn a_file_compressed_with_any_codec_another_writer_has_is_read() {
        use parquet::basic::Compression as Codec;
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef)]).unwrap();
        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        };
        let path = Path::from("t/a.parquet");
        for codec in [
            Codec::UNCOMPRESSED,
            Codec::SNAPPY,
            Codec::GZIP(Default::default()),
            Codec::BROTLI(Default::default()),
            Codec::LZ4,
            Codec::LZ4_RAW,
            Codec::ZSTD(Default::default()),
        ] {
            let properties = WriterProperties::builder().set_compression(codec).build();
            let mut file = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let size = file.len() as u64;
            objects.runtime.block_on(objects.store.put(&path, file.into())).unwrap();
            let mut read = Vec::new();
            for_each_batch(
                &objects,
                &path,
                size,
                |_| true,
                |batch| {
                    read.push(batch);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(read, std::slice::from_ref(&batch), "{codec:?}");
        }
    }

    #[test]
    fn a_footer_longer_than_the_first_read_is_read_whole() {
        let column = Arc::new(Int64Array::from(vec![7])) as ArrayRef;
        let wide = RecordBatch::try_from_iter((0..900).map(|i| (format!("c{i}"), column.clone()))).unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, wide.schema(), None).unwrap();
        writer.write(&wide).unwrap();
        writer.close().unwrap();
        let length = u32::from_le_bytes(file[file.len() - 8..file.len() - 4].try_into().unwrap());
        assert!(u64::from(length) > FOOTER_GUESS, "{length} bytes");

        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        };
        let (path, size) = (Path::from("wide.parquet"), file.len() as u64);
        (objects.runtime)
            .block_on(objects.store.put(&path, file.into()))
            .unwrap();
        let footer = footer(&objects, &path, size, |_| Ok::<_, String>(())).unwrap();
        assert_eq!(footer.row_group(0).num_columns(), 900);
    }

    #[test]
    fn a_read_that_skips_a_large_column_counts_the_tail_it_fetches_for_the_footer() {
        let few = Arc::new(Int64Array::from(vec![7])) as ArrayRef;
        let mut rng = crate::fuzz::Rng::seeded(1);
        let large: Vec<u8> = (0..2 * FOOTER_GUESS).map(|_| rng.next_u64() as u8).collect();
        let large = Arc::new(BinaryArray::from(vec![&large[..]])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("few", few), ("large", large)]).unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        };
        let (path, size) = (Path::from("large.parquet"), file.len() as u64);
        (objects.runtime)
            .block_on(objects.store.put(&path, file.into()))
            .unwrap();
        let most_held = std::cell::Cell::new(0);
        let mut hold = |bytes: usize| {
            most_held.set(most_held.get().max(bytes));
            Ok::<_, String>(())
        };
        let mut batches = Batches::open(&objects, &path, size, |f| f.name() == "few", 1, &mut hold).unwrap();
        while batches.next(&mut hold).unwrap().is_some() {}
        assert_eq!(most_held.get() as u64, FOOTER_GUESS);
        assert!(batches.most_bytes() >= most_held.get());
    }
}
