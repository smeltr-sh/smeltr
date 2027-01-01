//! The file destination: data files that stay open across batches, written into object storage in a [`FileFormat`] and
//! handed to a [`Committer`], each batch acknowledged once the commit that holds its last row succeeds. An object store
//! destination is one, in any format, whose committer only names its files; each table format (Iceberg, Delta) is a
//! committer that records them in the table.
//!
//! ```mermaid
//! flowchart LR
//!   E[egress thread<br/>send] -->|Job: batch, rows by partition| W[writer thread]
//!   W -->|one partition's rows| N[encoder threads]
//!   N -->|encoded bytes| U[put, or multipart upload<br/>object_store]
//!   W -->|on interval, buffer or barrier:<br/>every encoder closes its files| C[Committer::commit files]
//!   C -->|Ok| D[completions for every batch in those files]
//!   D --> P[poll_completions]
//! ```
//!
//! Encoding is CPU work, so a busy destination spreads it over encoder threads, each with its own files. An encoder
//! is behind when a poll's worth of rows waits for it. The writer sends a partition's rows to the encoder that took
//! its last ones while that one is not behind, so a destination that one encoder serves writes at most one file per
//! partition per commit, more only where a file fills or the open-file limit closes one. It starts another encoder
//! only when every one it has is behind and a core of the worker's thread limit is free, so a partition's rows may go
//! to several files.
//!
//! A row is refused only at `send`: it is `unfit`, the partitioner refuses it, or the format does not admit it (for
//! Parquet: it carries no columns, names a part the destination has no schema for, or its chunk is not its part's
//! schema). After that a failure is of a file or the commit, and transient: open uploads are aborted, closed files
//! are deleted, best effort, `poll_completions` answers the error once and egress hands every in-flight batch over
//! again. A batch delivered twice is its rows twice in the table, as for every at-least-once destination.
//!
//! Every open file closes at the commit, so the batches a commit completes are exactly the ones delivered before it
//! began. The commit happens when the interval has passed since the last one, when the egress queue's account reaches
//! [`commit_at`], when its files keep a claim from the memory it waits for ([`MemoryAccount::blocks_claim`]), or once
//! the destination is told to finish. The account still counts a commit's batches until egress releases them, so until
//! then it does not bring on the next commit. The first interval is shorter by
//! [`FileConfig::head_start`].

use crate::io::ListedColumns;
use crate::io::settings::{Compression, DestinationConfig, GzipLevel};
use crate::io::sort::SortOrder;
use crate::memory_bank::MemoryAccount;
use crate::sync::{Mutex, RwLock};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use object_store::path::Path;
use object_store::{
    Attributes, MultipartUpload, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    UploadPart, WriteMultipart,
};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use tokio_util::bytes::Bytes;

use super::other_keys::Parts;
use super::parquet::{Columns, FileWriter, Schema, Written};
use super::sketch::Sketch;
use super::{BatchCompletion, BatchId, Destination, IoError, OwnedRecord, Rejection, Unsent, compact};
use crate::core::column::DataType;
use crate::io::settings::{Records, WrittenRecord};
use crate::io::table::one_line;
use crate::plan::config::Payload;
use crate::runtime::egress::POLL_INTERVAL;

/// Files open per destination, across its encoders. An encoder that has files open and would open one more closes its
/// least recently written first; one with none opens one whatever the others hold.
pub(crate) const MAX_OPEN_FILES: usize = 64;

/// An encoder is behind when this many bytes of rows wait for it: a poll's worth.
const BEHIND_BYTES: usize = crate::worker::deploy::TICK_MAX_BYTES;

/// Bytes an encoder buffers before its output goes to the upload: a Parquet row group, or that much of lines. What
/// the worker reserves for each open file.
pub const TAKE_BYTES: usize = 32 * 1024 * 1024;

/// What a snappy frame encoder holds besides its output. `io::lines` holds this and [`LZ4_BYTES`] to what the allocator
/// counts (`codec_bytes_hold_what_each_codec_holds`).
const SNAPPY_BYTES: usize = 173 * 1024;

/// What an lz4 frame encoder holds besides its output.
const LZ4_BYTES: usize = 151 * 1024;

/// What compressing a stream with `codec` holds besides its output: the codec's tables and window, for as long as the
/// stream is open.
pub(crate) fn stream_codec_bytes(codec: Compression) -> usize {
    match codec {
        Compression::None => 0,
        Compression::Gzip(GzipLevel::Igzip(level)) => crate::io::gzip::stream_bytes(level),
        Compression::Gzip(GzipLevel::Zlib(_)) => {
            unreachable!("a file smeltr writes is gzipped by smeltr, at an igzip level")
        }
        Compression::Snappy => SNAPPY_BYTES,
        Compression::Lz4(_) => LZ4_BYTES,
        Compression::Zstd(level) => zstd_bytes(level.into(), None),
    }
}

/// What a zstd context holds once it has compressed at `level`: a stream of unknown length, or one block of `block`
/// bytes. zstd sizes its context to the level and the input, and allocates it outside Rust's allocator, so it is asked
/// rather than counted, once for each level and block.
pub(crate) fn zstd_bytes(level: i32, block: Option<usize>) -> usize {
    use zstd::zstd_safe::{CCtx, CParameter, InBuffer, OutBuffer, zstd_sys::ZSTD_EndDirective};
    /// A level and block zstd was asked about.
    type Asked = (i32, Option<usize>);
    static ASKED: Mutex<Vec<(Asked, usize)>> = Mutex::new(Vec::new());
    if let Some(&(_, bytes)) = ASKED.lock().iter().find(|(asked, _)| *asked == (level, block)) {
        return bytes;
    }
    let mut context = CCtx::create();
    let mut out = Vec::with_capacity(block.unwrap_or(0) / 2 + 1024);
    // The level was checked at load and the block fits zstd's bound, so only a context zstd could not allocate fails,
    // and that one holds nothing.
    let _ = context.set_parameter(CParameter::CompressionLevel(level));
    let _ = match block {
        Some(block) => context.compress2(&mut out, &vec![0; block]).map(|_| ()),
        None => context
            .compress_stream2(
                &mut OutBuffer::around(&mut out),
                &mut InBuffer::around(&[0]),
                ZSTD_EndDirective::ZSTD_e_continue,
            )
            .map(|_| ()),
    };
    let bytes = context.sizeof();
    ASKED.lock().push(((level, block), bytes));
    bytes
}

/// Bytes of one multipart part. A file that ends within one goes up as a single put.
pub(crate) const PART_BYTES: usize = 8 * 1024 * 1024;

/// Bounds of the wait between retries of a failed commit.
const BACKOFF_MIN: Duration = Duration::from_millis(200);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// The longest wait after a `Conflict`. A longer wait could leave the table free with writers still to commit.
const CONFLICT_WAIT_MAX: Duration = Duration::from_secs(2);

/// What a commit leaves free of the egress budget: room for three batches of 4 MiB, in rows of 1 KiB or more, or for
/// two that still keep their source records. Smaller rows take more room for the same bytes. A batch is counted as the
/// queue's account counts it: its rows, their source records and `encoded`. Egress refuses a batch past the budget, so
/// a writer that waited for the budget to fill would never see the batch that fills it, and its sources would wait out
/// the commit interval.
const COMMIT_ROOM: usize = 5 * 2 * crate::worker::deploy::TICK_MAX_BYTES;

/// A table is closed only once its files are committed (`Writer::next_interval`) or deleted (`Writer::fail`).
const STAY_OPEN: &str = "a table stays open while it has files closed and not committed";

/// How often the writer measures its open files when no batch comes.
const MEASURE_EVERY: Duration = Duration::from_secs(1);

/// The bytes held at which a commit is forced: all of `bound` but [`COMMIT_ROOM`], and never under half of it.
fn commit_at(bound: usize) -> usize {
    bound.saturating_sub(COMMIT_ROOM).max(bound / 2)
}

/// What the open files that encode `rows` hold until they commit, as the egress queue's account counts it: as much as
/// the rows themselves.
fn encoded(rows: &[OwnedRecord]) -> usize {
    super::held_bytes(rows) - super::source_bytes(rows)
}

/// A table's partition for one row: the schema its file holds, the directory its file goes under, and the values a
/// commit records.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Partition {
    /// The table a row names (`__destination.table`), or `None` for the default table. The file writer sets it.
    pub table: Option<Arc<str>>,
    /// Which of the format's records this partition's files hold (for Parquet, an index into its schemas). 0 for a
    /// table, which has one.
    pub part: usize,
    /// Path segments under the data location, Hive style: `["dt=2026-10-10", "host=a"]`. Empty for an
    /// unpartitioned table.
    pub path: Vec<String>,
    /// Each partition field's name and value as a string, in the spec's order.
    pub values: Vec<(String, String)>,
}

/// Decides a row's partition.
pub trait Partitioner: Send + Sync + 'static {
    /// The partition of `row`, which is not `unfit`. `Err` is why the row cannot be partitioned, and refuses it.
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String>;
}

/// Every row in one partition.
pub struct Unpartitioned;

impl Partitioner for Unpartitioned {
    fn partition(&self, _row: &OwnedRecord) -> Result<Partition, String> {
        Ok(Partition::default())
    }
}

/// One data file written and closed, ready to be committed.
#[derive(Clone, Debug)]
pub struct DataFile {
    /// Where the file is, as the committer (`Committer::file_path`) or a rewrite named it.
    pub path: String,
    pub partition: Partition,
    pub size_bytes: u64,
    pub record_count: u64,
    /// The file's Parquet metadata, when it is Parquet: a table format derives its statistics from it.
    pub metadata: Option<Arc<ParquetMetaData>>,
    /// The distinct values of the columns its format sketched (`Schema::with_sketched`).
    pub(crate) sketches: Vec<Sketch>,
    /// The table's sort order that its rows are in; None when they are in none.
    pub(crate) sort_order: Option<SortOrder>,
}

/// Why a commit did not land.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitError {
    /// Another writer committed first. The same files may be committed again.
    Conflict,
    /// Anything else that may pass.
    Transient(String),
    /// The commit may have landed: its answer was lost, or the store refused it and the log could not be read to look
    /// for it. Retried as `Transient`; the committer looks for it in the table before committing again. A destination
    /// that gives up after one keeps its files, which the table may name.
    Unknown(String),
    /// The commit would be refused again, as when another writer changed the table so these files do not fit it. Never
    /// retried: the file writer closes the table and deletes the files, unless an earlier try of the commit was
    /// `Unknown`, because then the table may name them. The rows sent again open the table as it is then.
    Unfit(String),
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommitError::Conflict => f.write_str("other writers committed first"),
            CommitError::Transient(why) | CommitError::Unknown(why) | CommitError::Unfit(why) => f.write_str(why),
        }
    }
}

impl From<IoError> for CommitError {
    fn from(e: IoError) -> CommitError {
        match e.is_rejection() {
            true => CommitError::Unfit(e.to_string()),
            false => CommitError::Transient(e.to_string()),
        }
    }
}

/// The table: where its files go and how they are committed. One per destination, owned by the writer thread.
pub trait Committer: Send + 'static {
    /// The object store path of a new data file of `partition`, under the table's location. `id` is 32 hex
    /// characters, unique.
    fn file_path(&self, partition: &Partition, id: &str) -> String;
    /// Makes `files` part of the table, atomically. Called from the writer thread, which waits for it with nothing
    /// else running: every call it makes must have a timeout of its own, as `io::http` and `io::objects` give theirs,
    /// so a network that goes quiet comes back as `Transient` and not as a hang of the destination.
    fn commit(&mut self, files: &[DataFile]) -> Result<(), CommitError>;
}

/// A committer a table's format shares, to widen the table as a new key arrives (`OtherKeys::Each`).
impl<C: Committer> Committer for Arc<Mutex<C>> {
    fn file_path(&self, partition: &Partition, id: &str) -> String {
        self.lock().file_path(partition, id)
    }

    fn commit(&mut self, files: &[DataFile]) -> Result<(), CommitError> {
        self.lock().commit(files)
    }
}

/// One admitted row as its file's encoder takes it.
#[derive(Clone, Debug)]
pub enum FileRow {
    /// A row of a Parquet chunk, cut to its part's schema.
    Columns(Columns),
    /// A row as transform wrote it, without a separator (the encoder adds framing): a line, or an Avro value.
    Line(Vec<u8>),
}

impl FileRow {
    /// What the row holds in memory; bounds a slice against the encoder's take size and the file's limit.
    pub(crate) fn bytes(&self) -> usize {
        match self {
            FileRow::Columns(c) => c.chunk.row_bytes(c.row),
            FileRow::Line(line) => line.len() + 1,
        }
    }
}

/// Why a format does not take a row.
#[derive(Clone, Debug, PartialEq)]
pub enum Refused {
    /// The row is bad: it cannot be written, and it is refused.
    Row(String),
    /// No row can be written until the table is opened again, because another writer changed or replaced it. The table
    /// is closed, and the batch is sent again.
    Unfit(String),
    /// There is no column yet for a key of the row, or no value reserved for one of its columns.
    /// [`FileFormat::prepare`] adds the column or reserves the value. Names what the row waits for.
    Waits(String),
}

/// A commit that would be refused again means the table must be opened again. After any other failure, the row waits
/// until the table is asked again.
impl From<CommitError> for Refused {
    fn from(e: CommitError) -> Refused {
        match e {
            CommitError::Unfit(why) => Refused::Unfit(why),
            e => Refused::Waits(e.to_string()),
        }
    }
}

impl From<String> for Refused {
    fn from(why: String) -> Refused {
        Refused::Row(why)
    }
}

/// Only a rejection is about the row. After any other failure, the row waits until the table is asked again.
impl From<IoError> for Refused {
    fn from(e: IoError) -> Refused {
        match e.is_rejection() {
            true => Refused::Row(e.to_string()),
            false => Refused::Waits(e.to_string()),
        }
    }
}

impl From<Refused> for String {
    fn from(refused: Refused) -> String {
        let (Refused::Row(why) | Refused::Unfit(why) | Refused::Waits(why)) = refused;
        why
    }
}

/// How rows become a destination's files.
pub trait FileFormat: Send + Sync + 'static {
    /// `row`, whose partition is `partition`, as its file takes it; `Err` is why it is not.
    /// The format may move the row to another of its parts, as a widening does (`other_keys::Parts`).
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused>;
    /// Does the work that `admit` of `row` leaves to it, which may wait on the network. `rows` is the size of the row's
    /// batch. Err when the work could not be done yet. Otherwise `admit` says how it went.
    fn prepare(&self, _row: &OwnedRecord, _partition: &Partition, _rows: u64) -> Result<(), IoError> {
        Ok(())
    }
    /// A new file's encoder for `partition`.
    fn open(&self, partition: &Partition) -> Box<dyn FileEncoder>;
    /// The most that one open file's codecs hold besides the bytes they encode. For Parquet, that includes its columns'
    /// dictionaries and bloom filters, and its sketches.
    fn codec_bytes(&self) -> usize;
    /// Takes how each file opened from now on is written, and what sorts it in place of its schema's own order. A format
    /// that is not Parquet has no such options.
    fn set_options(&self, _options: WriterProperties, _order: Option<SortOrder>) {}
}

/// One file being written.
pub trait FileEncoder: Send {
    /// A new name for the file, without its extension.
    fn new_name(&self) -> String {
        super::objects::object_id()
    }
    /// Appends `rows`, each admitted by this encoder's format for its partition.
    fn write(&mut self, rows: &[FileRow]);
    /// Bytes buffered since the last `take`: for Parquet as they are encoded, otherwise as rows hold them.
    fn in_progress_bytes(&self) -> usize;
    /// How many more bytes it buffers before its output goes to the upload: for Parquet, what the row group in progress
    /// has left. Less when the open files together reach their room (`Shared::files_room`).
    fn take_room(&self) -> usize {
        TAKE_BYTES.saturating_sub(self.in_progress_bytes())
    }
    /// All the memory it uses now: only what it buffers, unless it says otherwise.
    fn memory_bytes(&self) -> usize {
        self.in_progress_bytes()
    }
    /// The most memory that `take` adds until it returns: none, unless it says otherwise.
    fn take_bytes(&self) -> usize {
        0
    }
    /// Every encoded byte not yet taken, ending a Parquet row group. Empty when nothing is buffered.
    fn take(&mut self) -> Vec<u8>;
    /// Whether the file ends at its first take: each take is sorted by itself, so a second would leave the file unsorted.
    fn ends_at_take(&self) -> bool {
        false
    }
    /// The bytes the finished file will have had so far: taken, plus an estimate of what is buffered.
    fn bytes_written(&self) -> usize;
    /// Rows written, buffered included.
    fn rows(&self) -> u64;
    /// The file's remaining bytes, and what was written when it is Parquet.
    fn finish(self: Box<Self>) -> (Vec<u8>, Option<Written>);
}

/// Parquet files, one schema per part (`other_keys::Parts`): each row's chunk is cut to its record type's schema, and
/// its file is written with its part's.
pub struct ParquetFormat {
    /// The schemas the destination writes, a part for each record type at first. A table has one record type.
    parts: Parts<Schema>,
    /// Under `each`, what builds the schema of record type `i` widened by the keys seen (`other_keys::widened`), and
    /// the route schema of each record type. A row is cut to its route schema, and its other keys are read by it
    /// (`keys_of_row`). A record type Parquet cannot write has no route schema, and its part refuses its rows.
    widen: Option<(Widen, Vec<Option<Schema>>)>,
    options: RwLock<(WriterProperties, Option<SortOrder>)>,
    /// The memory that one file's column codecs, dictionaries and bloom filters use, taken from the record type whose
    /// files use the most. It rises when shredding a file's variants gives the file more columns, and when the table
    /// gains a bloom filter.
    codec_bytes: Arc<AtomicUsize>,
}

/// Why a row whose columns are not its part's is refused.
const NOT_ITS_SCHEMA: &str = "the row's columns are not its part's schema";

/// Builds the schema of a record type, by its index, widened to the record given.
type Widen = Box<dyn Fn(usize, &DataType) -> Result<Schema, Refused> + Send + Sync>;

impl ParquetFormat {
    /// The format of `schemas`, one for each record type, which never widen.
    pub fn new(schemas: Vec<Schema>, options: WriterProperties) -> ParquetFormat {
        let codec_bytes = (schemas.iter())
            .map(|schema| super::parquet::codec_bytes(schema, &options))
            .max()
            .unwrap_or(0);
        ParquetFormat {
            parts: Parts::fixed(schemas),
            widen: None,
            options: RwLock::new((options, None)),
            codec_bytes: Arc::new(AtomicUsize::new(codec_bytes)),
        }
    }

    /// The format of `records`, each widened by the keys its rows bring (`OtherKeys::Each`): `widen` builds record
    /// type `i`'s schema for its record widened. A widening's columns raise the room for the destination's open files
    /// (`Shared::files_room`).
    pub fn widening(records: &[&DataType], widen: Widen, options: WriterProperties) -> ParquetFormat {
        let codec_bytes = Arc::new(AtomicUsize::new(0));
        let mut at = 0;
        let parts = Parts::new(records, true, |record| {
            let built = widen(at, record).inspect(|s| {
                codec_bytes.fetch_max(super::parquet::codec_bytes(s, &options), Ordering::Relaxed);
            });
            at += 1;
            built
        });
        ParquetFormat {
            parts,
            widen: Some((widen, records.iter().map(|r| Schema::route(r).ok()).collect())),
            options: RwLock::new((options, None)),
            codec_bytes,
        }
    }
}

/// `row` as a file of a row format takes it: the line or value transform wrote, when it was written as `payload` and
/// its partition is of one of the `parts` record types.
pub(crate) fn admit_line(
    row: &OwnedRecord,
    partition: &Partition,
    payload: &Payload,
    parts: usize,
) -> Result<FileRow, String> {
    if row.payload != *payload {
        return Err(format!("the row is written as {:?}, not {payload:?}", row.payload));
    }
    if partition.part >= parts {
        return Err(format!(
            "the row's partition is of part {}, and the destination has {parts} record types",
            partition.part
        ));
    }
    Ok(FileRow::Line(row.value.clone()))
}

impl FileFormat for ParquetFormat {
    /// `row`'s columns, cut to its record type's schema; under `each`, written to its record type's newest part, once
    /// that part has widened by the row's keys.
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        let Some(columns) = &row.columns else {
            return Err("the row has no columns".to_string().into());
        };
        let record = partition.part;
        let (part, schema) = match &self.widen {
            None => (record, self.parts.schema(record)?),
            Some((_, routes)) => {
                // A part's columns are its route's (`Schema::with_keys`), so this check stands for the part's below.
                let route = routes.get(record).and_then(Option::as_ref);
                if route.is_some_and(|r| !r.matches(columns)) {
                    return Err(NOT_ITS_SCHEMA.to_string().into());
                }
                let keys = route.map_or_else(Vec::new, |r| super::parquet::keys_of_row(r, columns));
                self.parts.current(record, &keys)?
            }
        };
        if self.widen.is_none() && !schema.matches(columns) {
            return Err(NOT_ITS_SCHEMA.to_string().into());
        }
        if schema.writes_nothing() {
            return Err(super::other_keys::NOTHING.to_string().into());
        }
        if let Some(why) = schema.unfit(columns) {
            return Err(why.into());
        }
        // Egress made the row in this destination's form; a row the cut could not fit is marked in its chunk.
        if let Some(why) = columns.chunk.unfit(columns.row) {
            return Err(why.to_string().into());
        }
        // Last, as a computed column may set a value aside for each row it admits.
        schema.admit(columns)?;
        partition.part = part;
        Ok(FileRow::Columns(columns.clone()))
    }

    fn prepare(&self, row: &OwnedRecord, partition: &Partition, rows: u64) -> Result<(), IoError> {
        let record = partition.part;
        if let (Some((widen, routes)), Some(columns)) = (&self.widen, &row.columns)
            && let Some(Some(route)) = routes.get(record)
            && route.matches(columns)
        {
            let keys = super::parquet::keys_of_row(route, columns);
            self.parts.widen(record, &keys, |widened| {
                widen(record, widened).inspect(|s| {
                    (self.codec_bytes).fetch_max(
                        super::parquet::codec_bytes(s, &self.options.read().0),
                        Ordering::Relaxed,
                    );
                })
            })?;
        }
        match self.parts.current(record, &[]) {
            Ok((_, schema)) => schema.prepare(rows),
            Err(_) => Ok(()),
        }
    }

    fn open(&self, partition: &Partition) -> Box<dyn FileEncoder> {
        let schema = (self.parts.schema(partition.part)).expect("`admit` let through only parts with a schema");
        let (options, order) = &*self.options.read();
        let sorted = order.as_ref().and_then(|order| {
            // A widened schema may sort by a column that was missing when `order` was read, so it keeps its own columns
            // of the same id.
            let own = schema.sort_order().filter(|own| own.id == order.id);
            if own.is_some_and(|own| own.ranges_id() == order.ranges_id()) {
                return None;
            }
            let order = SortOrder {
                ranges: order.ranges.clone(),
                ..own.unwrap_or(order).clone()
            };
            (*schema).clone().with_sorted(&order).ok()
        });
        let file = FileWriter::of_partition(sorted.as_ref().unwrap_or(&schema), options, &partition.values);
        Box::new(ParquetEncoder {
            writer: file,
            most_codec_bytes: self.codec_bytes.clone(),
        })
    }

    fn codec_bytes(&self) -> usize {
        self.codec_bytes.load(Ordering::Relaxed)
    }

    fn set_options(&self, options: WriterProperties, order: Option<SortOrder>) {
        *self.options.write() = (options, order);
    }
}

/// A Parquet file being written; `take` ends a row group.
pub(crate) struct ParquetEncoder {
    pub(crate) writer: FileWriter,
    /// The most memory, in bytes, that the codecs of any file of its format hold (`ParquetFormat::codec_bytes`). The file
    /// raises it when its own codecs hold more.
    pub(crate) most_codec_bytes: Arc<AtomicUsize>,
}

impl ParquetEncoder {
    /// Shapes the file by the rows it has, before it ends a row group, so that its codecs are counted.
    fn shape(&mut self) {
        self.writer.opened();
        self.most_codec_bytes
            .fetch_max(self.writer.codec_bytes(), Ordering::Relaxed);
    }
}

impl FileEncoder for ParquetEncoder {
    fn new_name(&self) -> String {
        compact::name_alone(self.writer.sort_order())
    }

    fn write(&mut self, rows: &[FileRow]) {
        self.writer.write(rows.iter().map(|row| match row {
            FileRow::Columns(c) => c,
            FileRow::Line(_) => unreachable!("ParquetFormat admits only columns"),
        }));
        self.most_codec_bytes
            .fetch_max(self.writer.codec_bytes(), Ordering::Relaxed);
    }

    fn in_progress_bytes(&self) -> usize {
        self.writer.in_progress_bytes()
    }

    fn take_room(&self) -> usize {
        self.writer.row_group_room()
    }

    fn memory_bytes(&self) -> usize {
        self.writer.memory_bytes()
    }

    fn take_bytes(&self) -> usize {
        self.writer.take_bytes()
    }

    fn take(&mut self) -> Vec<u8> {
        self.shape();
        self.writer.take_row_group()
    }

    fn ends_at_take(&self) -> bool {
        self.writer.is_sorted()
    }

    fn bytes_written(&self) -> usize {
        self.writer.bytes_written()
    }

    fn rows(&self) -> u64 {
        self.writer.rows()
    }

    fn finish(mut self: Box<Self>) -> (Vec<u8>, Option<Written>) {
        self.shape();
        let (tail, written) = self.writer.finish();
        (tail, Some(written))
    }
}

pub struct FileConfig {
    /// How often open files are closed and committed.
    pub commit_interval: Duration,
    /// How much sooner than a whole `commit_interval` the first commit comes.
    pub head_start: Duration,
    /// How long a commit may take, retries included, before the destination fails.
    pub stall_after: Duration,
    /// Set on every data file's upload: content type, storage class. Empty for a table.
    pub attributes: Attributes,
    /// The most encoder threads the destination runs. It starts one, and another whenever every one it has is behind
    /// and a core is free (`crate::resources::take_spare_core`), up to this number.
    pub encoders: usize,
    /// Parts of one file uploading at once. A take waits for room, so a slow store holds the writer back rather than
    /// growing a queue of parts.
    pub parts_in_flight: usize,
}

impl FileConfig {
    /// The files of destination `d`: committed every `commit_interval`, `parts_in_flight` parts of one uploading at
    /// once, encoded on up to the worker's thread limit, with no attributes.
    pub(crate) fn new(d: &DestinationConfig, commit_interval: Duration, parts_in_flight: usize) -> FileConfig {
        FileConfig {
            commit_interval,
            // Workers start a deployment together and write the same tables, and a table takes one commit at a time.
            head_start: crate::crypto::random_up_to(commit_interval),
            stall_after: d.stall_after,
            attributes: Attributes::new(),
            encoders: crate::startup_config::worker_thread_limit(),
            parts_in_flight,
        }
    }
}

/// Asks the table for the bloom filters and the sort order that rows list, and gives the format how files are written
/// from then on ([`FileFormat::set_options`]).
pub type Ask = Box<dyn Fn(&ListedColumns, &dyn FileFormat) + Send + Sync>;

/// How rows become files: their format, and the partition each goes to.
pub struct Layout {
    pub format: Arc<dyn FileFormat>,
    pub partitioner: Arc<dyn Partitioner>,
}

/// Why a row whose record type the destination does not write is refused.
pub(crate) const UNKNOWN_RECORD: &str =
    "this row's record type is not one this destination writes, so it has no columns here";

/// Where a file destination writes: one target, open from the start, or tables, each opened when the first row
/// for it arrives.
pub enum Writes {
    One(Target),
    Tables(Tables),
}

/// The tables rows write: the default one, and any other a row names (`__destination.table`).
pub struct Tables {
    /// The default table's name: a row that names it goes to the default table.
    pub default: String,
    /// The record types the rows have; a table is opened for the record type of the first row for it.
    pub records: Records,
    /// The sort order of a table opened for rows that name none. Empty leaves the table's as it is.
    pub sort_order: Vec<String>,
    pub open: Opener,
}

/// Opens the table with this name for rows of a record type, with the comment they give it. A table it creates has the
/// bloom filters and the sort order listed. A rejection refuses the table's rows until the next commit; any other error
/// holds their batch, which egress hands over again.
pub type Opener =
    Box<dyn Fn(&str, &WrittenRecord, &ListedColumns, Option<String>) -> Result<Target, IoError> + Send + Sync>;

/// One table the destination writes: how its rows become files, where the files go, and how they are committed.
pub struct Target {
    layout: Layout,
    /// None for a destination whose tables take nothing a row lists.
    ask: Option<Ask>,
    /// What `ask` was asked for. A pipeline writes its lists out, so they are few.
    asked: RwLock<HashSet<ListedColumns>>,
    store: Arc<dyn ObjectStore>,
    /// Names each file as an encoder opens it. The writer commits the files through it, while every encoder is idle.
    committer: Mutex<Box<dyn Committer>>,
    /// Bytes a data file may reach before it is closed early.
    max_file_bytes: usize,
    /// Whether a batch had rows for the table since the last commit. A table with none is closed then.
    used: AtomicBool,
}

impl Target {
    /// The table whose files go to `store`, of `max_file_bytes` at most.
    pub fn new(
        layout: Layout,
        store: Arc<dyn ObjectStore>,
        committer: Box<dyn Committer>,
        max_file_bytes: usize,
    ) -> Target {
        Target {
            layout,
            ask: None,
            asked: RwLock::default(),
            store,
            committer: Mutex::new(committer),
            max_file_bytes,
            used: AtomicBool::new(true),
        }
    }

    /// The table, asked through `ask` for what its rows list.
    pub fn asking(mut self, ask: Ask) -> Target {
        self.ask = Some(ask);
        self
    }

    /// Whether the table was asked for all that `row` lists, or takes nothing a row lists.
    fn was_asked(&self, row: &OwnedRecord) -> bool {
        let Some(listed) = &row.listed else { return true };
        self.ask.is_none() || self.asked.read().contains(&**listed)
    }

    /// Asks the table for each of `lists` it was not asked for yet.
    fn ask(&self, lists: &[Arc<ListedColumns>]) {
        let Some(ask) = &self.ask else { return };
        for listed in lists {
            // Read apart, so the lock is free while a catalog is asked.
            let asked = self.asked.read().contains(&**listed);
            if !asked {
                ask(listed, &*self.layout.format);
                self.asked.write().insert((**listed).clone());
            }
        }
    }
}

/// The tables open, by the name rows give them; `None` is the default table, or the one target. A table that could
/// not be opened holds why, and its rows are refused until the next commit.
type Open = HashMap<Option<Arc<str>>, Result<Arc<Target>, String>>;

/// The tables a destination writes to.
struct Targets {
    open: RwLock<Open>,
    /// Held while `prepare` opens a batch's tables, which may take longer than a commit interval. No table is closed
    /// for lack of rows meanwhile, so the first is still open when the last one opens.
    preparing: Mutex<()>,
}

/// One table partition's rows in a job.
struct Group {
    target: Arc<Target>,
    partition: Partition,
    rows: Vec<FileRow>,
}

/// One batch's rows that passed admission, by partition, and what they hold of the egress budget.
struct Job {
    batch: BatchId,
    groups: Vec<Group>,
    /// The destination's generation when the job was handed over. A failure ends a generation: egress hands every
    /// batch of it over again, so a job of that generation still in the inbox is one the writer must not write.
    generation: u64,
    /// The table the writer must close, and why the format takes none of the batch's rows until it is opened again.
    unfit: Option<(Arc<Target>, String)>,
}

pub struct FileDestination {
    shared: Arc<Shared>,
    tables: Option<Tables>,
    /// `None` once dropping has closed the channel, which ends the writer thread. Unbounded: what the jobs hold is
    /// the grant's, taken before each is handed over.
    jobs: Option<Sender<Job>>,
    polled: Mutex<Polled>,
    /// Batches with nothing for the table, answered at the next poll.
    ready: Mutex<Vec<BatchCompletion>>,
    thread: Option<JoinHandle<()>>,
    /// Counts the failures reported to the caller; each job carries the count at its hand-over.
    generation: AtomicU64,
}

impl FileDestination {
    /// Starts the writer thread, writing the targets `writes` names. `runtime` is the tables' stores'
    /// (`io::objects::runtime`); `name` names the destination's kind in errors, `subject` the destination in its
    /// lines; `account` is its egress queue's.
    pub fn new(
        name: &'static str,
        subject: &str,
        config: FileConfig,
        writes: Writes,
        runtime: Arc<tokio::runtime::Runtime>,
        account: Arc<MemoryAccount>,
    ) -> FileDestination {
        let (opened, tables) = match writes {
            Writes::One(target) => (HashMap::from([(None, Ok(Arc::new(target)))]), None),
            Writes::Tables(tables) => (HashMap::new(), Some(tables)),
        };
        let shared = Arc::new(Shared {
            name,
            subject: subject.to_string(),
            config,
            targets: Targets {
                open: RwLock::new(opened),
                preparing: Mutex::new(()),
            },
            runtime,
            open_files: AtomicUsize::new(0),
            started: AtomicUsize::new(0),
            fault: Mutex::new(None),
            open_bytes: AtomicUsize::new(0),
            finishing: AtomicBool::new(false),
            unreleased: AtomicUsize::new(0),
            account,
        });
        let (jobs, inbox) = channel();
        let (reports, results) = channel();
        let writing = shared.clone();
        let thread = crate::sync::spawn(format!("{name}-file-writer"), move || {
            let mut writer = Writer {
                shared: writing,
                encoders: Vec::new(),
                home: HashMap::new(),
                closed: Vec::new(),
                pending: Vec::new(),
                next_commit: Instant::now(),
                reset_said: crate::logs::Repeat::new(),
                seen: 0,
                ended: None,
                unfit: None,
            };
            writer.next_commit += writer.shared.config.commit_interval - writer.shared.config.head_start;
            writer.run(inbox, reports);
        })
        .expect("a thread for the table writer");
        FileDestination {
            shared,
            tables,
            jobs: Some(jobs),
            polled: Mutex::new(Polled {
                results,
                failed: None,
                returned: 0,
            }),
            ready: Mutex::new(Vec::new()),
            thread: Some(thread),
            generation: AtomicU64::new(0),
        }
    }

    fn stopped(&self) -> IoError {
        IoError::transient("the table writer thread has stopped")
    }

    /// A failure on its way to the caller, who takes every batch in flight back: the generation ends with it.
    fn report(&self, e: IoError) -> IoError {
        self.generation.fetch_add(1, Ordering::Relaxed);
        e
    }

    /// Opens the tables `records` write that are not open, each for the record type of the first row for it, and asks
    /// each for what its rows list.
    fn open_tables(&self, records: &[OwnedRecord]) -> Result<(), IoError> {
        let Some(tables) = &self.tables else {
            return Ok(());
        };
        // A row whose record type the destination does not write does not decide its table's record type: a table
        // opens for the first row naming it whose record type is written, and is refused, with its rows, when no row
        // has one.
        let mut named = HashMap::new();
        for row in records {
            let record = row.record_of.and_then(|of| tables.records.get(&of));
            let (first, lists, comment) = named.entry(self.table(row)).or_insert((record, Vec::new(), None));
            *first = first.or(record);
            *comment = comment.take().or_else(|| one_line(row.table_description.as_deref()?));
            if let Some(listed) = &row.listed
                && !lists.contains(listed)
            {
                lists.push(listed.clone());
            }
        }
        for (table, (record, mut lists, comment)) in named {
            let name = table.map(Arc::from);
            // Read apart, so the lock is free while a catalog is asked: a commit takes it with the table's own held.
            let opened = self.shared.targets.open.read().get(&name).cloned();
            if let Some(opened) = opened {
                if let Ok(target) = opened {
                    target.used.store(true, Ordering::Relaxed);
                    target.ask(&lists);
                }
                continue;
            }
            let record = record.ok_or_else(|| IoError::rejected(UNKNOWN_RECORD));
            if !tables.sort_order.is_empty() && lists.iter().all(|l| l.sort_order.is_none()) {
                lists.push(Arc::new(ListedColumns {
                    sort_order: Some(tables.sort_order.clone()),
                    ..Default::default()
                }));
            }
            let listed = ListedColumns::joined(&lists);
            let opened = match record
                .and_then(|record| (tables.open)(table.unwrap_or(&tables.default), record, &listed, comment))
            {
                Ok(target) => {
                    target.ask(&lists);
                    Ok(Arc::new(target))
                }
                Err(e) if e.is_rejection() => Err(e.to_string()),
                Err(e) => return Err(e),
            };
            self.shared.targets.open.write().insert(name, opened);
        }
        Ok(())
    }

    /// The table `row` names, or None for the default table.
    fn table<'r>(&self, row: &'r OwnedRecord) -> Option<&'r str> {
        let tables = self.tables.as_ref()?;
        row.placement.as_deref().filter(|table| *table != tables.default)
    }
}

/// What the writer reported and `poll_completions` has not yet returned.
struct Polled {
    results: Receiver<Result<Vec<BatchCompletion>, IoError>>,
    /// A failure read in the same poll as completions: the completions are returned first, and the failure is held
    /// for the next call.
    failed: Option<IoError>,
    /// The commits whose completions the last call returned. Egress has released their batches by the next call.
    returned: usize,
}

impl Destination for FileDestination {
    /// Admits each row and hands the batch to the writer thread by partition. A batch with no row admitted is
    /// answered at the next poll. A batch with rows for a table that is not open, or that list what the table was not
    /// asked for, or that bring a key with no column yet, waits for `prepare`.
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent> {
        let mut refused = Vec::new();
        let mut groups: Vec<Group> = Vec::new();
        let mut at: HashMap<Partition, usize> = HashMap::new();
        // Each table the rows name, and its target.
        let mut tables = HashMap::new();
        let mut unfit = None;
        for (i, row) in rows.iter().enumerate() {
            if let Some(why) = &row.unfit {
                refused.push(Rejection::of(rows, i, why.clone()));
                continue;
            }
            let table = self.table(row);
            let (name, target) = match tables.entry(table) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => {
                    let name = table.map(Arc::from);
                    match self.shared.targets.open.read().get(&name) {
                        None => return Err(Unsent::Waits),
                        Some(Err(why)) => {
                            refused.push(Rejection::of(rows, i, why.clone()));
                            continue;
                        }
                        Some(Ok(target)) => {
                            // Under the lock, so the table is not closed between here and the job's commit.
                            target.used.store(true, Ordering::Relaxed);
                            new.insert((name, target.clone()))
                        }
                    }
                }
            };
            if !target.was_asked(row) {
                return Err(Unsent::Waits);
            }
            let mut partition = match target.layout.partitioner.partition(row) {
                Ok(p) => p,
                Err(why) => {
                    refused.push(Rejection::of(rows, i, why));
                    continue;
                }
            };
            partition.table = name.clone();
            let admitted = match target.layout.format.admit(row, &mut partition) {
                Ok(r) => r,
                Err(Refused::Row(why)) => {
                    refused.push(Rejection::of(rows, i, why));
                    continue;
                }
                Err(Refused::Unfit(why)) => {
                    // The whole batch is sent again, its refusals with it.
                    (groups, refused, unfit) = (Vec::new(), Vec::new(), Some((target.clone(), why)));
                    break;
                }
                Err(Refused::Waits(_)) => return Err(Unsent::Waits),
            };
            let group = *at.entry(partition.clone()).or_insert_with(|| {
                let target = target.clone();
                groups.push(Group {
                    target,
                    partition,
                    rows: Vec::new(),
                });
                groups.len() - 1
            });
            groups[group].rows.push(admitted);
        }
        // Out of their polls, so that each refused row keeps no more than its own.
        super::own_sources(refused.iter_mut().flat_map(|r| &mut r.record));
        // Nothing for the table, so nothing to wait for: the refusals go back now.
        if groups.is_empty() && unfit.is_none() {
            self.ready.lock().push(BatchCompletion::answered(batch, Vec::new()));
            return Ok(refused);
        }
        let jobs = self.jobs.as_ref().ok_or_else(|| self.stopped())?;
        let generation = self.generation.load(Ordering::Relaxed);
        jobs.send(Job {
            batch,
            groups,
            generation,
            unfit,
        })
        .map_err(|_| self.stopped())?;
        Ok(refused)
    }

    /// Opens the tables `records` write (`open_tables`), and adds a column to each for the keys its rows bring.
    fn prepare(&self, records: &[OwnedRecord]) -> Result<(), IoError> {
        let _preparing = self.shared.targets.preparing.lock();
        self.open_tables(records)?;
        for row in records.iter().filter(|row| row.unfit.is_none()) {
            let Some(target) = self.shared.target(&self.table(row).map(Arc::from)) else {
                continue;
            };
            let layout = &target.layout;
            if let Ok(partition) = layout.partitioner.partition(row) {
                layout.format.prepare(row, &partition, records.len() as u64)?;
            }
        }
        Ok(())
    }

    fn open_bytes(&self) -> Option<usize> {
        Some(self.shared.open_bytes.load(Ordering::Relaxed))
    }

    /// The open files hold as much again as the rows they encode, until the files commit.
    fn sending_cost(&self) -> Option<crate::io::SendingCost> {
        Some(Arc::new(encoded))
    }

    /// The writer sees it within `MEASURE_EVERY`. A flag rather than a message, so it never waits on a full queue.
    fn finish(&self) {
        self.shared.finishing.store(true, Ordering::Relaxed);
    }

    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut polled = self.polled.lock();
        let released = std::mem::take(&mut polled.returned);
        self.shared.unreleased.fetch_sub(released, Ordering::Relaxed);
        if let Some(e) = polled.failed.take() {
            return Err(self.report(e));
        }
        let mut done = std::mem::take(&mut *self.ready.lock());
        loop {
            match polled.results.try_recv() {
                Ok(Ok(more)) => {
                    done.extend(more);
                    polled.returned += 1;
                }
                // Completions beside the failure are real commits; a failure returned now would take them back, so it
                // waits for the next call.
                Ok(Err(e)) if done.is_empty() => return Err(self.report(e)),
                Ok(Err(e)) => {
                    polled.failed = Some(e);
                    return Ok(done);
                }
                Err(TryRecvError::Empty) => return Ok(done),
                Err(TryRecvError::Disconnected) if done.is_empty() => {
                    let e = self.stopped();
                    return Err(self.report(e));
                }
                Err(TryRecvError::Disconnected) => return Ok(done),
            }
        }
    }
}

impl Drop for FileDestination {
    fn drop(&mut self) {
        // Closing the job channel ends the writer loop, which aborts what is open.
        self.jobs = None;
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// A file being written: its encoder's output going out as one put, or as multipart parts once it outgrows one.
pub(crate) struct OpenFile<E: FileEncoder + ?Sized = dyn FileEncoder> {
    pub(crate) encoder: Box<E>,
    pub(crate) upload: Upload,
    pub(crate) path: String,
    pub(crate) partition: Partition,
    /// Bytes handed to the upload so far.
    pub(crate) uploaded: usize,
}

impl<E: FileEncoder + ?Sized> OpenFile<E> {
    /// The memory it holds: its encoder's, and what it wrote that is not in the store yet.
    pub(crate) fn holds(&self) -> usize {
        self.encoder.memory_bytes() + self.upload.pending()
    }

    /// The most memory it holds while its take is under way.
    pub(crate) fn holds_at_take(&self) -> usize {
        self.holds() + self.encoder.take_bytes()
    }
}

impl OpenFile {
    /// Whether the file takes no more rows: it is within a 64th of `max_bytes`, where a slice would be a few rows at a
    /// time, or it ended at its take. A file with no rows is never full, so every file gets at least one row, whatever
    /// `max_bytes` is.
    fn is_full(&self, max_bytes: usize) -> bool {
        let ended = self.encoder.ends_at_take() && self.uploaded > 0;
        self.encoder.rows() > 0 && (ended || self.encoder.bytes_written() + max_bytes / 64 >= max_bytes)
    }
}

/// A file that a destination's encoder thread has open.
struct EncoderFile {
    file: OpenFile,
    last_written: Instant,
    _slot: Slot,
}

/// What the destination, its writer and its encoders share.
struct Shared {
    name: &'static str,
    /// The destination, as its author named it, for its lines.
    subject: String,
    config: FileConfig,
    targets: Targets,
    runtime: Arc<tokio::runtime::Runtime>,
    /// Files open across every encoder.
    open_files: AtomicUsize,
    /// Encoders started, which share the open files' room evenly (`Encoder::make_room`).
    started: AtomicUsize,
    /// The first failure of an encoder's write, which the writer fails the destination with.
    fault: Mutex<Option<String>>,
    /// The memory every encoder's open files hold, as each last measured.
    open_bytes: AtomicUsize,
    /// Set by `finish`: the writer commits what it holds from then on, without waiting for its interval.
    finishing: AtomicBool,
    /// The number of commits reported whose batches egress may not have released yet. The account still counts those
    /// batches.
    unreleased: AtomicUsize,
    /// The destination's egress queue's account: its share of memory bounds what it holds (`Shared::bound`).
    account: Arc<MemoryAccount>,
}

impl Shared {
    /// The most the destination may hold: its queue's share of memory. A commit is forced before it is reached
    /// (`commit_at`).
    fn bound(&self) -> usize {
        self.account.most()
    }

    fn target(&self, table: &Option<Arc<str>>) -> Option<Arc<Target>> {
        self.targets.open.read().get(table)?.as_ref().ok().cloned()
    }

    /// The most the codecs of any open table's format hold.
    fn codec_bytes(&self) -> usize {
        let targets = self.targets.open.read();
        let formats = targets.values().flatten().map(|t| t.layout.format.codec_bytes());
        formats.max().unwrap_or(0)
    }

    /// What the open files may hold now: half of `bound`, since the account charges each row's bytes twice, once for
    /// the row and once for the files that encode it (`encoded`), or twice what one file's codecs hold where that is
    /// more. So the room always holds the codecs of the file an encoder is writing. A widening Parquet part raises it as
    /// its columns arrive.
    fn files_room(&self) -> usize {
        (self.bound() / 2).max(2 * self.codec_bytes())
    }
}

/// One of `Shared::open_files`, counted while it is held.
struct Slot(Arc<Shared>);

impl Slot {
    fn new(shared: Arc<Shared>) -> Slot {
        shared.open_files.fetch_add(1, Ordering::Relaxed);
        Slot(shared)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.open_files.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What the writer sends an encoder. An encoder takes them in order, so a `Close` closes every file the rows sent
/// before it went into.
enum Order {
    /// One batch's rows of one partition of a table.
    Write(Arc<Target>, Partition, Vec<FileRow>),
    /// Close every open file and answer with every file closed since the last `Close`.
    Close(Sender<Result<Vec<DataFile>, String>>),
    /// Abort every open file and answer with the closed ones, for the writer to delete.
    Abort(Sender<Vec<DataFile>>),
}

/// The writer's end of one encoder.
struct Lane {
    orders: Sender<Order>,
    /// Bytes of rows sent to the encoder and not yet written.
    queued: Arc<AtomicUsize>,
    thread: JoinHandle<()>,
}

/// The writer thread's state. Commits through the committer in `Shared`, and owns every batch until its commit and
/// every file between its close and its commit; its encoders own the files open.
struct Writer {
    shared: Arc<Shared>,
    encoders: Vec<Lane>,
    /// The encoder each partition's rows last went to. Forgotten at each commit and abort.
    home: HashMap<Partition, usize>,
    /// Closed since the last commit.
    closed: Vec<DataFile>,
    /// Batches handed over since the last commit; they complete together.
    pending: Vec<BatchId>,
    /// When the interval next commits what is pending.
    next_commit: Instant,
    /// The newest generation a job carried, and the generation the last failure ended: a job of that one or an older
    /// one is a batch egress has already taken back.
    seen: u64,
    ended: Option<u64>,
    /// The table the writer closes when it starts over, because its files no longer fit the table.
    unfit: Option<Arc<Target>>,
    /// Each reset's error names its own file, so a reset is told by time: once, then on the interval until a commit
    /// lands.
    reset_said: crate::logs::Repeat,
}

impl Writer {
    fn run(&mut self, inbox: Receiver<Job>, reports: Sender<Result<Vec<BatchCompletion>, IoError>>) {
        // A job taken from the inbox ahead of a commit, handled before any other.
        let mut next = None;
        // Whether the last look found commits whose batches egress may not have released yet. The next wait goes by that
        // look, because the count may have fallen since.
        let mut unreleased = false;
        loop {
            // Woken at least every `MEASURE_EVERY`, so a `finish` is seen. A finishing writer's commit is always due,
            // so with nothing to commit it waits for a batch rather than spinning.
            let finishing = self.shared.finishing.load(Ordering::Relaxed);
            let wait = match (finishing, self.holds_nothing()) {
                (true, true) => MEASURE_EVERY,
                (true, false) => Duration::ZERO,
                // Batches can fill the account again before the count of commits falls, and then no batch comes to
                // wake the writer.
                (false, _) if unreleased => POLL_INTERVAL,
                (false, _) => self
                    .next_commit
                    .saturating_duration_since(Instant::now())
                    .min(MEASURE_EVERY),
            };
            let job = match next.take() {
                Some(job) => Ok(job),
                None => inbox.recv_timeout(wait),
            };
            let failed = match job {
                Ok(job) => self.take(job).err(),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            let fault = self.shared.fault.lock().take();
            if let Some(why) = failed.or(fault) {
                let e = self.fail(why);
                if reports.send(Err(e)).is_err() {
                    break;
                }
            }
            // Read before the account: egress lowers the account before the count, so a count of zero means the account no
            // longer has the released batches.
            unreleased = self.shared.unreleased.load(Ordering::Relaxed) > 0;
            let (held, bound) = (self.shared.account.held(), self.shared.bound());
            let due_for_room = held >= commit_at(bound) || self.shared.account.blocks_claim();
            let full = due_for_room && !unreleased && !self.holds_nothing();
            let mut due = full || finishing || Instant::now() >= self.next_commit;
            // What is already queued is counted in the account, so the writer takes it before the commit, and it lands
            // with this commit rather than in one of its own.
            if due && let Ok(job) = inbox.try_recv() {
                next = Some(job);
                due = false;
            }
            if due && full && !finishing && Instant::now() < self.next_commit {
                tracing::debug!(name: "committed_for_room", target: "destinations", destination = %self.shared.subject, held, bound, "the files were committed before the interval, because their records reached the commit point, which is below what the destination may use, or because a claim waited for their memory");
            }
            if due {
                if self.holds_nothing() {
                    // Nothing to commit: the interval runs from now.
                    self.next_interval();
                } else if reports.send(self.commit()).is_err() {
                    break;
                }
            }
        }
        // Stopped with files between a close and their commit: as on a failure, nothing of them is kept.
        self.abort_encoders();
        self.delete_closed();
        for lane in self.encoders.drain(..) {
            drop(lane.orders);
            let _ = lane.thread.join();
        }
    }

    fn holds_nothing(&self) -> bool {
        self.pending.is_empty() && self.closed.is_empty() && self.shared.open_files.load(Ordering::Relaxed) == 0
    }

    /// Sends one batch's rows to the encoders by partition. A job of an ended generation is skipped: its batch comes
    /// again under a new one. A job for a table that was closed after the job was made fails the
    /// writer, so its batch comes again too.
    fn take(&mut self, job: Job) -> Result<(), String> {
        if self.ended.is_some_and(|ended| job.generation <= ended) {
            return Ok(());
        }
        self.seen = self.seen.max(job.generation);
        let is_open = |target, table| (self.shared.target(table)).is_some_and(|open| Arc::ptr_eq(&open, target));
        if !job.groups.iter().all(|g| is_open(&g.target, &g.partition.table)) {
            return Err(
                "the table was closed after this batch's rows were prepared, so the batch is sent again".into(),
            );
        }
        if let Some((target, why)) = job.unfit {
            self.unfit = Some(target);
            return Err(why);
        }
        for group in job.groups {
            self.dispatch(group.target, group.partition, group.rows)?;
        }
        self.pending.push(job.batch);
        Ok(())
    }

    /// Sends one partition's rows to an encoder: the one its rows last went to, unless it is behind; else the least
    /// behind, unless every one is and the destination may start another.
    fn dispatch(&mut self, target: Arc<Target>, partition: Partition, rows: Vec<FileRow>) -> Result<(), String> {
        let queued = |lane: &Lane| lane.queued.load(Ordering::Relaxed);
        let home = (self.home.get(&partition).copied()).filter(|&i| queued(&self.encoders[i]) < BEHIND_BYTES);
        let least = (0..self.encoders.len()).min_by_key(|&i| queued(&self.encoders[i]));
        let to = match (home, least) {
            (Some(i), _) => i,
            (None, Some(i))
                if queued(&self.encoders[i]) < BEHIND_BYTES
                    || self.encoders.len() >= self.shared.config.encoders.max(1)
                    || 2 * self.shared.codec_bytes() > self.shared.files_room() / (self.encoders.len() + 1)
                    // While no core is free, a new encoder would only share a core with the one that is behind.
                    || !crate::resources::take_spare_core() =>
            {
                i
            }
            _ => self.start_encoder()?,
        };
        let lane = &self.encoders[to];
        let bytes = rows.iter().map(FileRow::bytes).sum();
        lane.queued.fetch_add(bytes, Ordering::Relaxed);
        (lane.orders.send(Order::Write(target, partition.clone(), rows)))
            .map_err(|_| "an encoder has stopped".to_string())?;
        self.home.insert(partition, to);
        Ok(())
    }

    fn start_encoder(&mut self) -> Result<usize, String> {
        let (orders, inbox) = channel();
        let queued = Arc::<AtomicUsize>::default();
        let mut encoder = Encoder {
            shared: self.shared.clone(),
            queued: queued.clone(),
            open: HashMap::new(),
            closed: Vec::new(),
            broken: false,
            measured: 0,
        };
        let thread = crate::sync::spawn(format!("{}-file-encoder", self.shared.name), move || encoder.run(inbox))
            .map_err(|e| format!("starting an encoder: {e}"))?;
        self.encoders.push(Lane { orders, queued, thread });
        self.shared.started.fetch_add(1, Ordering::Relaxed);
        Ok(self.encoders.len() - 1)
    }

    /// Sends `order` to every encoder and gathers their answers.
    fn every_encoder<T>(&self, order: impl Fn(Sender<T>) -> Order) -> Vec<Option<T>> {
        let answers: Vec<_> = (self.encoders.iter())
            .map(|lane| {
                let (reply, answer) = channel();
                let _ = lane.orders.send(order(reply));
                answer
            })
            .collect();
        answers.into_iter().map(|answer| answer.recv().ok()).collect()
    }

    /// Closes every open file and commits them with what was closed before; every pending batch completes. `Err`
    /// is the destination failed: nothing is open, closed or pending any more.
    fn commit(&mut self) -> Result<Vec<BatchCompletion>, IoError> {
        match self.try_commit() {
            Ok(()) => {
                self.next_interval();
                self.shared.unreleased.fetch_add(1, Ordering::Relaxed);
                Ok(self
                    .pending
                    .drain(..)
                    .map(|batch| BatchCompletion::answered(batch, Vec::new()))
                    .collect())
            }
            Err(e) => Err(self.fail(e)),
        }
    }

    /// Starts the next commit interval. A table that took no rows since the last commit is closed, and one that could
    /// not be opened is opened again when a row names it. While `prepare` opens a batch's tables, neither happens.
    fn next_interval(&mut self) {
        self.next_commit = Instant::now() + self.shared.config.commit_interval;
        let Some(_no_prepare) = self.shared.targets.preparing.try_lock() else {
            return;
        };
        self.shared.targets.open.write().retain(|table, target| {
            // A job still queued holds the target too, so its table stays open for the files it is yet to write. The
            // default table is not closed for lack of rows.
            (table.is_none() && target.is_ok())
                || target
                    .as_ref()
                    .is_ok_and(|t| t.used.swap(false, Ordering::Relaxed) || Arc::strong_count(t) > 1)
        });
    }

    fn try_commit(&mut self) -> Result<(), String> {
        self.home.clear();
        let mut failed = None;
        for answer in self.every_encoder(Order::Close) {
            match answer {
                Some(Ok(files)) => self.closed.extend(files),
                Some(Err(why)) => failed = failed.or(Some(why)),
                None => failed = failed.or(Some("an encoder has stopped".to_string())),
            }
        }
        if let Some(why) = failed {
            return Err(why);
        }
        if self.closed.is_empty() {
            // A batch with nothing for the table completes at hand-over, so nothing is pending either.
            return Ok(());
        }
        let config = &self.shared.config;
        let subject = self.shared.subject.clone();
        let mut retry = Retry::new(Instant::now(), config.stall_after);
        // The tables whose commit answer was lost: a snapshot that landed may name their files.
        let mut unsure = HashSet::new();
        // Tries that failed other than by a conflict.
        let mut failing = crate::logs::Relog::new();
        // Each table's files commit through its own committer, and a table whose files landed drops out of the tries.
        self.closed.sort_by(|a, b| a.partition.table.cmp(&b.partition.table));
        let (files, rows) = (
            self.closed.len(),
            self.closed.iter().map(|f| f.record_count).sum::<u64>(),
        );
        loop {
            let (mut landed, mut failed) = (Vec::new(), None);
            for files in self.closed.chunk_by(|a, b| a.partition.table == b.partition.table) {
                let table = &files[0].partition.table;
                let target = self.shared.target(table).expect(STAY_OPEN);
                match target.committer.lock().commit(files) {
                    Ok(()) => {
                        landed.push(table.clone());
                        // The commit read the table, so the next files follow a sort order or property another writer
                        // changed.
                        if let Some(ask) = &target.ask {
                            ask(&ListedColumns::default(), &*target.layout.format);
                        }
                    }
                    Err(e) => {
                        if matches!(e, CommitError::Unknown(_)) {
                            unsure.insert(table.clone());
                        }
                        failed = failed.or(Some((target.clone(), e)))
                    }
                }
            }
            self.closed.retain(|f| !landed.contains(&f.partition.table));
            let Some((target, error)) = failed else {
                tracing::debug!(
                    name: "committed", target: "destinations",
                    destination = %subject,
                    files,
                    rows,
                    "files were committed to the destination"
                );
                // `committed` is at debug, so tell an administrator who saw the `commit_failed` warning, at info,
                // that the failure has ended.
                crate::recovered!(
                    failing.clear(),
                    name: "recovered", target: "destinations",
                    "a destination recovered",
                    destination = %subject
                );
                self.reset_said.clear();
                return Ok(());
            };
            match retry.next(&error, Instant::now()) {
                Some(wait) => {
                    match &error {
                        // Another writer committed first: ordinary for a shared table, so no warning.
                        CommitError::Conflict => tracing::debug!(
                            name: "commit_conflict", target: "destinations",
                            destination = %subject,
                            "another writer committed first; committing again"
                        ),
                        CommitError::Transient(why) | CommitError::Unknown(why) => {
                            crate::retry_failed!(
                                failing.fail_due(why.clone()),
                                name: "commit_failed", target: "destinations",
                                "a commit failed; trying again until the destination stalls",
                                destination = %subject,
                                stall_after_secs = config.stall_after.as_secs()
                            );
                        }
                        CommitError::Unfit(_) => {}
                    }
                    std::thread::sleep(wait)
                }
                None => {
                    let why = match error {
                        CommitError::Unfit(why) => {
                            self.unfit = Some(target);
                            why
                        }
                        error => format!("commit did not land within {:?}: {error}", config.stall_after),
                    };
                    // Only this line can say the rows may land twice: the stall that follows says the commit failed.
                    tracing::error!(
                        name: "commit_abandoned", target: "destinations",
                        destination = %subject,
                        files = self.closed.len(),
                        rows = self.closed.iter().map(|f| f.record_count).sum::<u64>(),
                        maybe_landed = !unsure.is_empty(),
                        error = %why,
                        "a commit was given up on, so its rows are sent again; a commit whose answer was lost may \
                         have landed, and then the rows are in the table twice"
                    );
                    // A snapshot that landed names these files: deleting them would leave the table naming files that
                    // are gone. Their rows are sent again, and may be in the table twice.
                    self.closed.retain(|f| !unsure.contains(&f.partition.table));
                    return Err(why);
                }
            }
        }
    }

    /// The destination failed: aborts and forgets everything, so the batches sent again start clean. A closed file is
    /// deleted, best effort; one the store keeps is an orphan the table's own cleanup removes.
    fn fail(&mut self, why: String) -> IoError {
        let open = self.shared.open_files.load(Ordering::Relaxed);
        self.abort_encoders();
        if self.reset_said.due() {
            tracing::warn!(
                name: "writer_reset", target: "destinations",
                destination = %self.shared.subject,
                files_aborted = open,
                files_deleted = self.closed.len(),
                batches = self.pending.len(),
                error = %why,
                "the writer started over: its open uploads are aborted, its closed files deleted and its batches sent again"
            );
        }
        self.delete_closed();
        // Only now, because the closed files are deleted through their open tables. The next row for the table opens it
        // again.
        if let Some(unfit) = self.unfit.take() {
            let mut open = self.shared.targets.open.write();
            open.retain(|_, target| !target.as_ref().is_ok_and(|target| Arc::ptr_eq(target, &unfit)));
        }
        // A fault an encoder met before it was aborted is this failure's.
        self.shared.fault.lock().take();
        self.ended = Some(self.seen);
        self.pending.clear();
        self.next_commit = Instant::now() + self.shared.config.commit_interval;
        IoError::transient(format!("{}: {why}", self.shared.name))
    }

    /// Aborts every encoder's open files and takes the files they closed, for `delete_closed`.
    fn abort_encoders(&mut self) {
        self.home.clear();
        for closed in self.every_encoder(Order::Abort).into_iter().flatten() {
            self.closed.extend(closed);
        }
    }

    /// Deletes the closed files side by side, so a store that does not answer holds the writer `stall_after` in all.
    fn delete_closed(&mut self) {
        let closed = std::mem::take(&mut self.closed);
        let targets: Vec<_> = closed
            .iter()
            .map(|file| self.shared.target(&file.partition.table))
            .collect();
        let deletes = closed.iter().zip(&targets).map(|(file, target)| {
            let location = Path::parse(&file.path);
            async move { target.as_ref().expect(STAY_OPEN).store.delete(&location?).await }
        });
        let deleted = wait_each(&self.shared.runtime, self.shared.config.stall_after, deletes);
        let left: Vec<_> = (closed.iter().zip(deleted))
            .filter_map(|(file, deleted)| deleted.err().map(|e| format!("{}: {e}", file.path)))
            .collect();
        if let Some(error) = left.first() {
            tracing::warn!(
                name: "orphans_left", target: "destinations",
                destination = %self.shared.subject,
                count = left.len(),
                error,
                "files of a commit that did not land could not be deleted, so the store keeps them as orphans"
            );
        }
    }
}

/// One encoder thread's state: the files it has open, and those it closed since the last `Close`.
struct Encoder {
    shared: Arc<Shared>,
    /// See `Lane::queued`.
    queued: Arc<AtomicUsize>,
    open: HashMap<Partition, EncoderFile>,
    closed: Vec<DataFile>,
    /// A write failed: the writes after it are skipped until the writer aborts this encoder.
    broken: bool,
    /// Its share of `Shared::open_bytes`.
    measured: usize,
}

impl Encoder {
    fn run(&mut self, orders: Receiver<Order>) {
        loop {
            // Woken at least every `MEASURE_EVERY`, so what lands while no rows come shows as it lands.
            let order = match orders.recv_timeout(MEASURE_EVERY) {
                Ok(order) => Some(order),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            match order {
                None => {}
                Some(Order::Write(target, partition, rows)) => {
                    if !self.broken
                        && let Err(why) = self.write(&target, partition, &rows)
                    {
                        self.broken = true;
                        Upload::abort(
                            &self.shared.runtime,
                            self.open.drain().map(|(_, open)| open.file.upload),
                        );
                        self.shared.fault.lock().get_or_insert(why);
                    }
                    let bytes = rows.iter().map(FileRow::bytes).sum();
                    self.queued.fetch_sub(bytes, Ordering::Relaxed);
                }
                Some(Order::Close(reply)) => {
                    let closed = match self.broken {
                        // The writer has not seen the fault yet, or it would have aborted this encoder first.
                        true => Err((self.shared.fault.lock().take())
                            .unwrap_or_else(|| "a file could not be written".to_string())),
                        false => {
                            let open = std::mem::take(&mut self.open).into_values().collect();
                            self.close(open).map(|()| std::mem::take(&mut self.closed))
                        }
                    };
                    let _ = reply.send(closed);
                }
                Some(Order::Abort(reply)) => {
                    Upload::abort(
                        &self.shared.runtime,
                        self.open.drain().map(|(_, open)| open.file.upload),
                    );
                    self.broken = false;
                    let _ = reply.send(std::mem::take(&mut self.closed));
                }
            }
            let open = (self.open.values()).map(|open| open.file.holds()).sum();
            self.shared.open_bytes.fetch_add(open, Ordering::Relaxed);
            self.shared
                .open_bytes
                .fetch_sub(std::mem::replace(&mut self.measured, open), Ordering::Relaxed);
        }
        self.shared.open_bytes.fetch_sub(self.measured, Ordering::Relaxed);
    }

    fn write(&mut self, target: &Target, partition: Partition, rows: &[FileRow]) -> Result<(), String> {
        // A group goes in slices, each filling what is left of the take in progress and of the file by the rows' own
        // sizes, so each file holds about one take and ends near its limit whatever the batch brought. A row's own
        // size is at least what it adds encoded, so a file passes its limit only by its framing (for Parquet, page
        // headers and footer).
        let mut rest = rows;
        while !rest.is_empty() {
            if !self.open.contains_key(&partition) {
                // An encoder with no file open opens one whatever the others hold, so the destination may pass the
                // limit by one file per encoder.
                if !self.open.is_empty() && self.shared.open_files.load(Ordering::Relaxed) >= MAX_OPEN_FILES {
                    let oldest = self
                        .open
                        .iter()
                        .min_by_key(|(_, f)| f.last_written)
                        .map(|(p, _)| p.clone())
                        .expect("a full map has an oldest file");
                    let file = self.open.remove(&oldest).expect("found just now");
                    tracing::debug!(name: "rotated", target: "destinations", destination = %self.shared.subject, open = MAX_OPEN_FILES, "the oldest open file was closed to make room for another partition's file");
                    self.close(vec![file])?;
                }
                let file = self.open_file(target, partition.clone())?;
                self.open.insert(partition.clone(), file);
            }
            let pooled = self.make_room(&partition)?;
            // Making room took what the file held, which ends a file whose takes are each sorted.
            if self.close_full(target, &partition)? {
                continue;
            }
            let open = self.open.get_mut(&partition).expect("opened above");
            open.last_written = Instant::now();
            let file = &mut open.file;
            let room = (file.encoder.take_room())
                .min(pooled)
                .min(target.max_file_bytes.saturating_sub(file.encoder.bytes_written()));
            let mut end = 1;
            let mut bytes = rest[0].bytes();
            while end < rest.len() && bytes + rest[end].bytes() <= room {
                bytes += rest[end].bytes();
                end += 1;
            }
            let (slice, later) = rest.split_at(end);
            file.encoder.write(slice);
            rest = later;
            if file.encoder.take_room() == 0 {
                upload_taken(file)?;
            }
            // The estimate counts what a codec still holds as written; a take measures it.
            if file.is_full(target.max_file_bytes) && file.encoder.in_progress_bytes() > 0 {
                upload_taken(file)?;
            }
            self.close_full(target, &partition)?;
        }
        Ok(())
    }

    /// Closes the open file of `partition` when it is full, and returns whether it did.
    fn close_full(&mut self, target: &Target, partition: &Partition) -> Result<bool, String> {
        if !self.open[partition].file.is_full(target.max_file_bytes) {
            return Ok(false);
        }
        let file = self.open.remove(partition).expect("found just now");
        self.close(vec![file])?;
        Ok(true)
    }

    /// How much more this encoder's open files may hold, within its share of the destination's room for open files
    /// (`Shared::files_room`). The share also keeps room for the one take that needs the most, since an encoder takes one
    /// file at a time. While the files and that take fill the share, the file that holds most gives back: its take is
    /// uploaded, and its parts land, or with nothing to upload, it is closed. The file `writing` is never closed here, so
    /// each encoder always keeps the file it is writing. That file always gets a quarter of the share. Without that, what it
    /// uploaded could fill the share, and the file would be written one row at a time.
    fn make_room(&mut self, writing: &Partition) -> Result<usize, String> {
        let share = self.shared.files_room() / self.shared.started.load(Ordering::Relaxed).max(1);
        let held = |open: &EncoderFile| open.file.holds();
        loop {
            let taking = self.open.values().map(|open| open.file.encoder.take_bytes()).max();
            let total = self.open.values().map(held).sum::<usize>() + taking.unwrap_or(0);
            let most = (self.open.iter())
                .filter(|(p, f)| held(f) > 0 && (*p != writing || f.file.encoder.in_progress_bytes() > 0))
                .max_by_key(|(_, f)| held(f))
                .map(|(p, _)| p.clone());
            let Some(most) = most.filter(|_| total >= share) else {
                return Ok(share.saturating_sub(total).max(share / 4));
            };
            let file = &mut self.open.get_mut(&most).expect("found just now").file;
            if file.encoder.in_progress_bytes() > 0 {
                upload_taken(file)?;
                file.upload.land_parts()?;
            } else {
                tracing::debug!(name: "closed_for_room", target: "destinations", destination = %self.shared.subject, "an open file with nothing to upload was closed early: the open files' rows, codecs, dictionaries, Bloom filters and unfinished uploads filled the encoder's share of the buffer");
                let file = self.open.remove(&most).expect("found just now");
                self.close(vec![file])?;
            }
        }
    }

    fn open_file(&mut self, target: &Target, partition: Partition) -> Result<EncoderFile, String> {
        let shared = &self.shared;
        let encoder = target.layout.format.open(&partition);
        let path = (target.committer.lock()).file_path(&partition, &encoder.new_name());
        let upload = Upload::new(
            target.store.clone(),
            shared.runtime.clone(),
            shared.config.stall_after,
            shared.config.parts_in_flight,
            shared.config.attributes.clone(),
            &shared.subject,
            &path,
        )?;
        Ok(EncoderFile {
            file: OpenFile {
                encoder,
                upload,
                path,
                partition,
                uploaded: 0,
            },
            last_written: Instant::now(),
            _slot: Slot::new(shared.clone()),
        })
    }

    /// Ends `files` and their uploads, which land side by side; the files wait closed for the next commit. A file whose
    /// upload failed, or did not answer within `stall_after`, is left out of `closed`.
    fn close(&mut self, files: Vec<EncoderFile>) -> Result<(), String> {
        // Every file is sealed before any starts to land, so a seal that fails drops every upload of this close, which
        // aborts it.
        let sealed: Vec<_> = files
            .into_iter()
            .map(|open| seal(open.file))
            .collect::<Result<_, _>>()?;
        let (sealed, uploads): (Vec<_>, Vec<_>) = sealed.into_iter().unzip();
        // Each upload waits up to `stall_after` on its own, so the ones that landed are kept when another does not
        // answer.
        let landing = uploads.into_iter().map(Upload::landing);
        let landed = wait_each(&self.shared.runtime, self.shared.config.stall_after, landing);
        let mut failed = None;
        for (closed, landed) in sealed.into_iter().zip(landed) {
            match landed {
                Ok(()) => self.closed.push(closed),
                Err(why) => failed = failed.or(Some(why)),
            }
        }
        failed.map_or(Ok(()), Err)
    }
}

/// Ends `file`'s encoding and hands its tail to its upload, which is left to land.
pub(crate) fn seal<E: FileEncoder + ?Sized>(file: OpenFile<E>) -> Result<(DataFile, Upload), String> {
    let record_count = file.encoder.rows();
    let (tail, written) = file.encoder.finish();
    let (metadata, sketches, sort_order) = match written {
        Some(written) => (Some(Arc::new(written.metadata)), written.sketches, written.sort_order),
        None => (None, Vec::new(), None),
    };
    let size_bytes = (file.uploaded + tail.len()) as u64;
    let mut upload = file.upload;
    upload.write(tail)?;
    let closed = DataFile {
        path: file.path,
        partition: file.partition,
        size_bytes,
        record_count,
        metadata,
        sketches,
        sort_order,
    };
    Ok((closed, upload))
}

/// When a failed commit is tried again: after a wait that doubles from `BACKOFF_MIN` to `BACKOFF_MAX`, until
/// `stall_after` from the first attempt. After a `Conflict` the wait is a random part of that, up to
/// `CONFLICT_WAIT_MAX`, so the writers that collided try again at different times.
pub(crate) struct Retry {
    deadline: Instant,
    stall_after: Duration,
    backoff: Duration,
    failed: u32,
}

impl Retry {
    pub(crate) fn new(first_attempt: Instant, stall_after: Duration) -> Retry {
        Retry {
            deadline: first_attempt + stall_after,
            stall_after,
            backoff: BACKOFF_MIN,
            failed: 0,
        }
    }

    /// Makes `attempt` until it succeeds, and waits after each failure (`again`). Err is why it was given up.
    pub(crate) fn run<T>(
        stall_after: Duration,
        mut attempt: impl FnMut() -> Result<T, CommitError>,
    ) -> Result<T, IoError> {
        let mut retry = Retry::new(Instant::now(), stall_after);
        loop {
            match attempt() {
                Ok(done) => return Ok(done),
                Err(error) => retry.again(error)?,
            }
        }
    }

    /// How long to wait before the next attempt, or `None` to give up.
    fn next(&mut self, error: &CommitError, now: Instant) -> Option<Duration> {
        self.failed += 1;
        if now >= self.deadline {
            return None;
        }
        // No attempt is later than the deadline.
        let wait = self.backoff.min(self.deadline - now);
        self.backoff = (self.backoff * 2).min(BACKOFF_MAX);
        match error {
            CommitError::Conflict => Some(crate::crypto::random_up_to(wait.min(CONFLICT_WAIT_MAX))),
            CommitError::Transient(_) | CommitError::Unknown(_) => Some(wait),
            CommitError::Unfit(_) => None,
        }
    }

    /// Waits until the next attempt. Err is why there is none.
    pub(crate) fn again(&mut self, error: CommitError) -> Result<(), IoError> {
        if let Some(wait) = self.next(&error, Instant::now()) {
            std::thread::sleep(wait);
            return Ok(());
        }
        let (within, failed) = (self.stall_after, self.failed);
        let times = if failed == 1 { "time" } else { "times" };
        Err(match error {
            CommitError::Conflict => IoError::transient(format!(
                "commit did not land within {within:?}: other writer commits interrupted the write {failed} {times}"
            )),
            CommitError::Transient(why) | CommitError::Unknown(why) => IoError::transient(why),
            CommitError::Unfit(why) => IoError::rejected(why),
        })
    }
}

/// An object written as it is made: its bytes held until they fill a part, then a multipart upload sent a part at a
/// time, each part started once fewer than `parts_in_flight` are uploading. One dropped before it finishes is aborted,
/// so the store keeps none of its parts.
pub(crate) struct Upload {
    store: Arc<dyn ObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
    stall_after: Duration,
    parts_in_flight: usize,
    attributes: Attributes,
    /// The destination, as its author named it, for its lines.
    subject: String,
    /// The object's name in messages.
    name: String,
    location: Path,
    held: Vec<Bytes>,
    held_bytes: usize,
    parts: Option<WriteMultipart>,
    /// Bytes written and not yet in the store: held, waiting for a part, or in a part on its way.
    pending: Arc<AtomicUsize>,
}

impl Upload {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        runtime: Arc<tokio::runtime::Runtime>,
        stall_after: Duration,
        parts_in_flight: usize,
        attributes: Attributes,
        subject: &str,
        name: &str,
    ) -> Result<Upload, String> {
        let location = Path::parse(name).map_err(|e| format!("{name:?} is no path: {e}"))?;
        Ok(Upload {
            store,
            runtime,
            stall_after,
            parts_in_flight,
            attributes,
            subject: subject.to_string(),
            name: name.to_string(),
            location,
            held: Vec::new(),
            held_bytes: 0,
            parts: None,
            pending: Arc::default(),
        })
    }

    /// Bytes written and not yet in the store.
    pub(crate) fn pending(&self) -> usize {
        self.pending.load(Ordering::Relaxed)
    }

    /// Adds `bytes`, taken whole: no copy of them is made.
    pub(crate) fn write(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.pending.fetch_add(bytes.len(), Ordering::Relaxed);
        self.held_bytes += bytes.len();
        self.held.push(Bytes::from(bytes));
        if self.parts.is_none() && self.held_bytes < PART_BYTES {
            return Ok(());
        }
        let parts = match &mut self.parts {
            Some(parts) => parts,
            None => {
                let options = PutMultipartOptions {
                    attributes: self.attributes.clone(),
                    ..PutMultipartOptions::default()
                };
                let opened = self.store.put_multipart_opts(&self.location, options);
                let parts =
                    wait(&self.runtime, self.stall_after, opened).map_err(|e| format!("opening {}: {e}", self.name))?;
                let parts = Box::new(Counted {
                    inner: parts,
                    pending: self.pending.clone(),
                });
                self.parts
                    .insert(WriteMultipart::new_with_chunk_size(parts, PART_BYTES))
            }
        };
        self.held_bytes = 0;
        for mut bytes in std::mem::take(&mut self.held) {
            while !bytes.is_empty() {
                // A part that failed on the way is found here, before more is written behind it. At most a part's
                // worth starts at most one part.
                wait(
                    &self.runtime,
                    self.stall_after,
                    parts.wait_for_capacity(self.parts_in_flight),
                )
                .map_err(|e| format!("uploading {}: {e}", self.name))?;
                let piece = bytes.split_to(bytes.len().min(PART_BYTES));
                // Parts start as tasks on the runtime.
                let _enter = self.runtime.enter();
                parts.put(piece);
            }
        }
        Ok(())
    }

    /// Waits for the parts on their way to the store, which frees their memory.
    pub(crate) fn land_parts(&mut self) -> Result<(), String> {
        if let Some(parts) = &mut self.parts {
            wait(&self.runtime, self.stall_after, parts.wait_for_capacity(1))
                .map_err(|e| format!("uploading {}: {e}", self.name))?;
        }
        Ok(())
    }

    /// Ends the upload: the object is in the store.
    pub(crate) fn finish(self) -> Result<(), String> {
        let (runtime, after) = (self.runtime.clone(), self.stall_after);
        wait(&runtime, after, self.landing())
    }

    /// Aborts `uploads` side by side, each within its `stall_after`, so a store that does not answer holds the caller
    /// `stall_after` in all. Each upload's parts are taken, so dropping it afterwards aborts nothing.
    fn abort(runtime: &tokio::runtime::Runtime, uploads: impl IntoIterator<Item = Upload>) {
        let mut uploads: Vec<_> = uploads.into_iter().collect();
        let aborting = (uploads.iter_mut()).filter_map(|upload| {
            let parts = upload.parts.take()?;
            Some(upload.abort_parts(parts))
        });
        runtime.block_on(futures_util::future::join_all(aborting));
    }

    async fn abort_parts(&self, parts: WriteMultipart) {
        if let Err(e) = timed(self.stall_after, parts.abort()).await {
            // A part left behind is an orphan the store's own lifecycle removes.
            tracing::debug!(name: "upload_not_aborted", target: "destinations", destination = %self.subject, object = %self.name, error = %e, "an upload could not be aborted, so the store keeps its parts until its lifecycle removes them");
        }
    }

    /// Ends the upload, which lands as the future runs. Dropped before it lands, the object is not in the store, and
    /// a multipart upload's parts are left for the store's lifecycle to remove.
    fn landing(mut self) -> impl Future<Output = Result<(), String>> + use<> {
        let held = std::mem::take(&mut self.held);
        let parts = self.parts.take();
        let (store, location, name) = (self.store.clone(), self.location.clone(), self.name.clone());
        let attributes = self.attributes.clone();
        async move {
            match parts {
                None => {
                    let options = PutOptions {
                        attributes,
                        ..PutOptions::default()
                    };
                    let put = store.put_opts(&location, held.into_iter().collect(), options).await;
                    put.map(drop).map_err(|e| format!("writing {name}: {e}"))
                }
                Some(mut parts) => {
                    for bytes in held {
                        parts.put(bytes);
                    }
                    // A finish that fails aborts the upload itself.
                    let finished = parts.finish().await;
                    finished.map(drop).map_err(|e| format!("finishing {name}: {e}"))
                }
            }
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(parts) = self.parts.take() {
            self.runtime.block_on(self.abort_parts(parts));
        }
    }
}

/// A multipart upload that takes each part out of its upload's pending bytes once the part lands.
#[derive(Debug)]
struct Counted {
    inner: Box<dyn MultipartUpload>,
    pending: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MultipartUpload for Counted {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let bytes = data.content_length();
        let part = self.inner.put_part(data);
        let pending = self.pending.clone();
        Box::pin(async move {
            let landed = part.await;
            pending.fetch_sub(bytes, Ordering::Relaxed);
            landed
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

/// Takes what `file`'s encoder has encoded and sends it to the upload.
pub(crate) fn upload_taken<E: FileEncoder + ?Sized>(file: &mut OpenFile<E>) -> Result<(), String> {
    let bytes = file.encoder.take();
    file.uploaded += bytes.len();
    file.upload.write(bytes)
}

/// Runs one store call on `runtime`, for at most `after`: a store that stops answering fails the destination rather
/// than holding the writer, and egress behind it, for good.
pub(crate) fn wait<T, E: std::fmt::Display>(
    runtime: &tokio::runtime::Runtime,
    after: Duration,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    runtime.block_on(timed(after, call))
}

/// Runs `calls` side by side on `runtime`, each failing when it has not answered within `after`. The answers are in
/// the calls' order.
pub(crate) fn wait_each<T, E: std::fmt::Display, F: Future<Output = Result<T, E>>>(
    runtime: &tokio::runtime::Runtime,
    after: Duration,
    calls: impl IntoIterator<Item = F>,
) -> Vec<Result<T, String>> {
    let timed = calls.into_iter().map(|call| timed(after, call));
    runtime.block_on(futures_util::future::join_all(timed))
}

/// `call`'s answer, or a failure when it has not answered within `after`. Awaited only inside a runtime, which is
/// where a timer may be made.
async fn timed<T, E: std::fmt::Display>(
    after: Duration,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    super::object_source::within(after, call)
        .await?
        .map_err(|e| e.to_string())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::io::RecordOf;
    use futures_util::stream::BoxStream;
    use object_store::{CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta};

    /// Under `each`, a row whose open struct declares a field named like the other keys' column widens its part by
    /// the keys in the other keys' column, and the declared field stays a column of its own.
    #[test]
    fn under_each_a_field_named_like_the_other_keys_column_is_not_read_as_them() {
        use crate::io::parquet::tests::{record_with_a_field_named_other_keys, row_with_a_field_named_other_keys};
        let record = record_with_a_field_named_other_keys(&[]);
        let route = record.clone();
        let widen = move |_: usize, widened: &DataType| Ok(Schema::route(&route)?.with_keys(widened)?);
        let format = ParquetFormat::widening(&[&record], Box::new(widen), Compression::None.into());
        let route = Schema::route(&record).unwrap();
        let row = OwnedRecord {
            columns: Some(row_with_a_field_named_other_keys(&route)),
            ..Default::default()
        };
        let mut partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };
        format.prepare(&row, &partition, 1).unwrap();
        assert!(matches!(format.admit(&row, &mut partition), Ok(FileRow::Columns(_))));
        assert_eq!(
            partition.part, 1,
            "the row's key `j` widens the record type to a new part"
        );
        let widened = format.parts.schema(1).unwrap();
        let arrow_schema::DataType::Struct(o) = widened.named().field(0).data_type() else {
            panic!("o is a struct")
        };
        let names: Vec<&str> = o.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, [super::super::parquet::OTHER_KEYS, "j"]);
    }

    /// Admitting a row never waits on the table, not even while a new key's column is being added.
    #[test]
    fn under_each_rows_are_admitted_while_a_new_keys_column_is_added() {
        use crate::io::parquet::tests::{record_with_other_keys, row_with_other_keys};
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let row = |others: &str| OwnedRecord {
            columns: Some(row_with_other_keys(&route, 2, others)),
            ..Default::default()
        };
        let partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };
        let (asked, asks) = channel();
        let (answer, answers) = channel();
        let answers = Mutex::new(answers);
        const DEADLINE: Duration = Duration::from_secs(10);
        let (built, calls) = (Schema::route(&record).unwrap(), AtomicUsize::new(0));
        // The table takes the record, then the key `x` that every row has. It is asked for any other key.
        let widen = move |_: usize, widened: &DataType| match calls.fetch_add(1, Ordering::Relaxed) {
            0 | 1 => Ok(built.clone().with_keys(widened)?),
            _ => {
                asked.send(()).unwrap();
                answers.lock().recv_timeout(DEADLINE).unwrap()
            }
        };
        let format = ParquetFormat::widening(&[&record], Box::new(widen), Compression::None.into());
        let admit = |others: &str| format.admit(&row(others), &mut partition.clone()).map(|_| ());
        let waits = |others: &str| matches!(admit(others), Err(Refused::Waits(_)));

        format.prepare(&row("{}"), &partition, 1).unwrap();
        assert!(waits(r#"{"j":3}"#));
        std::thread::scope(|scope| {
            let prepared = scope.spawn(|| format.prepare(&row(r#"{"j":3}"#), &partition, 1));
            asks.recv_timeout(DEADLINE).unwrap();
            assert_eq!(admit("{}"), Ok(()), "a row with no new key");
            assert!(waits(r#"{"j":3}"#));
            answer.send(Err(Refused::Waits("down".into()))).unwrap();
            assert_eq!(prepared.join().unwrap().unwrap_err().message, "down");
        });
        assert!(waits(r#"{"j":3}"#), "an outage is not remembered");
        answer.send(Err(Refused::Unfit("changed".into()))).unwrap();
        format.prepare(&row(r#"{"j":3}"#), &partition, 1).unwrap();
        assert_eq!(admit(r#"{"j":3}"#), Err(Refused::Unfit("changed".into())));
        assert_eq!(admit("{}"), Ok(()));
    }

    #[test]
    fn a_refused_rows_new_key_adds_no_column() {
        use crate::io::parquet::tests::{record_with_other_keys, row_with_other_keys};
        let record = record_with_other_keys();
        let route = Schema::route(&record).unwrap();
        let (schema, asked) = (route.clone(), Arc::new(Mutex::new(Vec::new())));
        let record_types = asked.clone();
        let widen = move |_: usize, widened: &DataType| {
            record_types.lock().push(format!("{widened:?}"));
            Ok(schema.clone().with_keys(widened)?)
        };
        let format = ParquetFormat::widening(&[&record], Box::new(widen), Compression::None.into());
        let share = 1 << 20;
        let account = crate::memory_bank::MemoryBank::new(share).open(share);
        let destination = every_ten_minutes(Arc::new(format), account);
        let row = |others: &str, unfit: Option<&str>| OwnedRecord {
            columns: Some(row_with_other_keys(&route, 2, others)),
            unfit: unfit.map(str::to_string),
            ..OwnedRecord::default()
        };
        let rows = [
            row(r#"{"bad":1}"#, Some("it is not a record")),
            row(r#"{"good":1}"#, None),
        ];
        destination.prepare(&rows).unwrap();
        let asked = asked.lock();
        assert!(asked.iter().any(|record| record.contains("good")), "{asked:?}");
        assert!(!asked.iter().any(|record| record.contains("bad")), "{asked:?}");
    }

    /// A destination starts encoders by the columns its files gained when shredded, not by the most they may gain.
    #[test]
    fn a_format_counts_the_columns_a_shredded_file_gained() {
        use crate::format::tag::{self, Tag};
        use crate::io::parquet::{Shredding, columns_codec_bytes};
        let record = DataType::Struct(vec![("v".into(), DataType::Variant)], false);
        let schema = Schema::new(&record).unwrap().with_native_variants();
        let options: WriterProperties = Compression::Zstd(3).into();
        let mut pool = crate::core::buffer::BufferPool::default();
        let v = tag::encode_column(&[Some(Tag::Object(vec![("a".into(), Tag::I64(1))]))], &mut pool);
        let view = crate::format::record::RecordView::from_named([("v", &v)]);
        let chunk = Arc::new(super::super::parquet::Chunk::cut(
            &schema,
            &[(&view, &[0])],
            0,
            &mut pool,
        ));
        drop(view);
        v.reclaim(&mut pool);
        let partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };
        enum Ends {
            Sample,
            RowGroup,
            File,
        }
        // The one row is all of a sample of 1. A sample of 2 is cut short when a row group or the file ends.
        for (rows, ends) in [(1, Ends::Sample), (2, Ends::RowGroup), (2, Ends::File)] {
            let schema = (schema.clone()).with_shredding(Some(Shredding { rows, columns: 600 }));
            let format = ParquetFormat::new(vec![schema], options.clone());
            assert_eq!(format.codec_bytes(), columns_codec_bytes(2, &options));
            let mut file = format.open(&partition);
            let chunk = chunk.clone();
            file.write(&[FileRow::Columns(Columns { chunk, row: 0 })]);
            match ends {
                Ends::Sample => (),
                Ends::RowGroup => drop(file.take()),
                Ends::File => drop(file.finish()),
            }
            assert_eq!(format.codec_bytes(), columns_codec_bytes(4, &options));
        }
    }

    /// Under `each`, a row cut to a record other than its part's is refused, by its route's check alone.
    #[test]
    fn under_each_a_row_of_another_record_is_refused() {
        use crate::io::parquet::tests::{
            record_with_a_field_named_other_keys, record_with_other_keys, row_with_other_keys,
        };
        let record = record_with_a_field_named_other_keys(&[]);
        let route = record.clone();
        let widen = move |_: usize, widened: &DataType| Ok(Schema::route(&route)?.with_keys(widened)?);
        let format = ParquetFormat::widening(&[&record], Box::new(widen), Compression::None.into());
        let other = Schema::route(&record_with_other_keys()).unwrap();
        let row = OwnedRecord {
            columns: Some(row_with_other_keys(&other, 2, r#"{"j":3}"#)),
            ..Default::default()
        };
        let mut partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };
        let Err(Refused::Row(why)) = format.admit(&row, &mut partition) else {
            panic!("a row of another record is refused")
        };
        assert_eq!(why, NOT_ITS_SCHEMA);
        assert_eq!(partition.part, 0, "the row's keys widen nothing");
    }

    /// `wait` gives a store call's answer, its refusal as text, or an error naming the bound when the call does not
    /// answer within it.
    #[test]
    fn a_store_call_answers_or_fails_within_its_bound() {
        let runtime = super::super::objects::runtime().unwrap();
        let bound = Duration::from_millis(50);
        assert_eq!(wait(&runtime, bound, async { Ok::<_, String>(7) }), Ok(7));
        assert_eq!(
            wait(&runtime, bound, async { Err::<(), _>("refused") }),
            Err("refused".to_string())
        );
        let silent = wait(&runtime, bound, std::future::pending::<Result<(), String>>());
        assert_eq!(silent, Err(format!("no answer within {bound:?}")));
    }

    #[test]
    fn an_upload_counts_what_is_not_yet_in_the_store() {
        let mut upload = Upload::new(
            Arc::new(object_store::memory::InMemory::new()),
            super::super::objects::runtime().unwrap(),
            Duration::from_secs(5),
            2,
            Attributes::new(),
            "d",
            "a/file",
        )
        .unwrap();
        upload.write(vec![0; 10]).unwrap();
        assert_eq!(upload.pending(), 10, "held before any part starts");
        upload.write(vec![0; PART_BYTES + 5]).unwrap();
        // One part goes up; the rest waits to fill the next.
        upload.land_parts().unwrap();
        assert_eq!(upload.pending(), 15);
        upload.finish().unwrap();
    }

    /// A store whose multipart uploads take every part and never answer an abort.
    #[derive(Debug)]
    struct Unaborted;

    impl std::fmt::Display for Unaborted {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Unaborted")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Unaborted {
        async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> object_store::Result<PutResult> {
            unreachable!("only multipart uploads")
        }

        async fn put_multipart_opts(
            &self,
            _: &Path,
            _: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            Ok(Box::new(Unaborted))
        }

        async fn get_opts(&self, _: &Path, _: GetOptions) -> object_store::Result<GetResult> {
            unreachable!("only multipart uploads")
        }

        fn delete_stream(
            &self,
            _: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            unreachable!("only multipart uploads")
        }

        fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            unreachable!("only multipart uploads")
        }

        async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
            unreachable!("only multipart uploads")
        }

        async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
            unreachable!("only multipart uploads")
        }
    }

    #[async_trait::async_trait]
    impl MultipartUpload for Unaborted {
        fn put_part(&mut self, _: PutPayload) -> UploadPart {
            Box::pin(async { Ok(()) })
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            unreachable!("every upload is aborted")
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            std::future::pending().await
        }
    }

    #[test]
    fn uploads_abort_side_by_side() {
        let runtime = super::super::objects::runtime().unwrap();
        let after = Duration::from_millis(500);
        let uploads: Vec<_> = (0..4)
            .map(|i| {
                let store = Arc::new(Unaborted);
                let name = format!("a/{i}");
                let mut upload = Upload::new(store, runtime.clone(), after, 2, Attributes::new(), "d", &name).unwrap();
                upload.write(vec![0; PART_BYTES + 1]).unwrap();
                upload
            })
            .collect();

        let started = Instant::now();
        Upload::abort(&runtime, uploads);
        let took = started.elapsed();
        // Each abort waits `after` and none answers; one after another they would take four times that.
        assert!(took >= after && took < after * 2, "took {took:?}");
    }

    #[test]
    fn a_commit_leaves_room_for_the_batches_on_their_way() {
        let mib = 1024 * 1024;
        assert_eq!(commit_at(512 * mib), 512 * mib - COMMIT_ROOM);
        // A buffer smaller than twice the room commits at half of it.
        assert_eq!(commit_at(4 * mib), 2 * mib);
    }

    /// Commits any files, under names of their ids.
    struct Anything;

    impl Committer for Anything {
        fn file_path(&self, _: &Partition, id: &str) -> String {
            id.to_string()
        }

        fn commit(&mut self, _: &[DataFile]) -> Result<(), CommitError> {
            Ok(())
        }
    }

    /// Writes `row` to the table that `open` opens, changes the table with `meanwhile`, and writes the row again. The
    /// second commit fails, so the batch is handed over once more, as the egress thread does. Returns why the second
    /// commit failed, and how many times the table was opened.
    pub(crate) fn written_again(
        record: &DataType,
        row: Columns,
        open: impl Fn() -> Result<Target, IoError> + Send + Sync + 'static,
        meanwhile: impl FnOnce(),
    ) -> (IoError, usize) {
        let opens = Arc::new(AtomicUsize::new(0));
        let tables = Tables {
            default: "t".into(),
            records: Records::from([(RecordOf::Route(0), record.clone().into())]),
            sort_order: Vec::new(),
            open: Box::new({
                let opens = opens.clone();
                move |_, _, _, _| {
                    opens.fetch_add(1, Ordering::Relaxed);
                    open()
                }
            }),
        };
        let dest = FileDestination::new(
            "table",
            "d",
            FileConfig {
                commit_interval: Duration::from_millis(100),
                head_start: Duration::ZERO,
                stall_after: Duration::from_secs(10),
                attributes: Attributes::new(),
                encoders: 1,
                parts_in_flight: 1,
            },
            Writes::Tables(tables),
            crate::io::objects::runtime().unwrap(),
            crate::memory_bank::ample(),
        );
        let rows = [OwnedRecord {
            record_of: Some(RecordOf::Route(0)),
            columns: Some(row),
            ..Default::default()
        }];
        let write = |batch| {
            crate::fake::hand_over(&dest, batch, &rows).unwrap();
            crate::fake::answered(&dest, 1)
        };
        write(1).unwrap();
        meanwhile();
        let why = write(2).unwrap_err();
        write(3).unwrap();
        (why, opens.load(Ordering::Relaxed))
    }

    /// A destination that writes lines, with an interval too long to pass in a test. `account` is its egress queue's.
    fn lines_every_ten_minutes(account: Arc<MemoryAccount>) -> FileDestination {
        let format = crate::io::lines::LineFormat::new(
            crate::io::settings::ObjectFormat::Ndjson,
            crate::io::settings::Compression::None,
        );
        every_ten_minutes(Arc::new(format), account)
    }

    fn every_ten_minutes(format: Arc<dyn FileFormat>, account: Arc<MemoryAccount>) -> FileDestination {
        let layout = Layout {
            format,
            partitioner: Arc::new(Unpartitioned),
        };
        let store = Arc::new(object_store::memory::InMemory::new());
        FileDestination::new(
            "files",
            "d",
            FileConfig {
                commit_interval: Duration::from_secs(600),
                head_start: Duration::ZERO,
                stall_after: Duration::from_secs(30),
                attributes: Attributes::new(),
                encoders: 1,
                parts_in_flight: 1,
            },
            Writes::One(Target::new(layout, store, Box::new(Anything), 1 << 20)),
            crate::io::objects::runtime().unwrap(),
            account,
        )
    }

    fn row() -> [OwnedRecord; 1] {
        [OwnedRecord {
            value: b"row".to_vec(),
            ..OwnedRecord::default()
        }]
    }

    /// The batches of the next commit.
    fn next_commit(destination: &FileDestination) -> Vec<BatchId> {
        let done = crate::wait::wait_for("the commit", Duration::from_secs(10), || {
            Some(destination.poll_completions().unwrap()).filter(|done| !done.is_empty())
        });
        done.unwrap().iter().map(|done| done.batch).collect()
    }

    /// Rows the destination refused and egress keeps count against its queue's account after their batch commits, so
    /// they bring on a commit as rows in flight do. Each keeps its source record, copied out of its poll.
    #[test]
    fn refused_rows_that_egress_keeps_force_a_commit_before_the_interval() {
        const SOURCE: usize = 4096;
        let mut poll = crate::io::RecordChunkBuilder::new(&[], 10 * SOURCE);
        for _ in 0..10 {
            poll.push(&[&[b'x'; SOURCE]], &[]);
        }
        let chunk = Arc::new(poll.into_chunk());
        let mut rows: Vec<OwnedRecord> = (0..10)
            .map(|row| OwnedRecord {
                value: b"row".to_vec(),
                source: Some(crate::io::SourceRow {
                    record: crate::io::SourceRecord {
                        chunk: chunk.clone(),
                        row,
                    },
                    nth: 0,
                }),
                ..OwnedRecord::default()
            })
            .collect();
        rows[3].unfit = Some("it is not a record".into());
        let share = 1 << 20;
        let account = crate::memory_bank::MemoryBank::new(share).open(share);
        // What egress keeps of batches refused before this one.
        let _kept = account.try_take(commit_at(share)).unwrap().expect("there is room");
        let destination = lines_every_ten_minutes(account);
        let refused = destination.send(1, &rows).unwrap();
        assert_eq!(refused.len(), 1);
        let kept = refused[0].record.as_ref().unwrap().source.as_ref().unwrap();
        assert!(
            !Arc::ptr_eq(&kept.record.chunk, &chunk),
            "the refusal keeps the whole poll"
        );
        assert_eq!(next_commit(&destination), [1]);
    }

    /// The account counts a committed batch until egress releases it, and until then the batch does not bring on the
    /// next commit.
    #[test]
    fn a_batch_sent_before_egress_releases_the_last_commit_waits_for_a_commit_of_its_own_size() {
        /// Long enough for the writer to commit what it holds.
        const SETTLED: Duration = Duration::from_millis(200);
        let share = 1 << 20;
        let account = crate::memory_bank::MemoryBank::new(share).open(share);
        let destination = lines_every_ten_minutes(account.clone());
        let committed = account.try_take(commit_at(share)).unwrap().expect("there is room");
        destination.send(1, &row()).unwrap();
        assert_eq!(next_commit(&destination), [1]);
        destination.send(2, &row()).unwrap();
        std::thread::sleep(SETTLED);
        drop(committed);
        let done = destination.poll_completions().unwrap();
        assert!(done.is_empty(), "the second batch was committed by itself");
        // Sent before the account fills, because the writer commits the second batch alone if it wakes in between.
        destination.send(3, &row()).unwrap();
        let _full = account.try_take(commit_at(share)).unwrap().expect("the commit's room");
        assert_eq!(next_commit(&destination), [2, 3]);
    }

    /// Batches that wait for room take what a commit gives back at once, before the poll that tells the writer of it.
    /// They fill the account, so no other batch comes to wake the writer.
    #[test]
    fn a_batch_that_fills_the_account_as_a_commit_is_released_is_committed_at_once() {
        /// Long enough for the writer to take a batch and wait for the next.
        const TAKEN: Duration = Duration::from_millis(50);
        let share = 1 << 20;
        let account = crate::memory_bank::MemoryBank::new(share).open(share);
        let destination = lines_every_ten_minutes(account.clone());
        let committed = account.try_take(commit_at(share)).unwrap().expect("there is room");
        destination.send(1, &row()).unwrap();
        assert_eq!(next_commit(&destination), [1]);
        drop(committed);
        let _full = account.try_take(commit_at(share)).unwrap().expect("the commit's room");
        destination.send(2, &row()).unwrap();
        std::thread::sleep(TAKEN);
        let released = Instant::now();
        assert_eq!(next_commit(&destination), [2]);
        let waited = released.elapsed();
        assert!(waited < MEASURE_EVERY * 3 / 4, "the writer slept {waited:?}");
    }

    /// Long enough for the writer to commit what it holds.
    const SETTLED: Duration = Duration::from_millis(1200);

    /// A claim keeps every other account from borrowing, so files that use the memory it waits for would never grow to
    /// their commit point. Files that leave it room wait for their interval.
    #[test]
    fn files_commit_early_only_when_they_keep_a_claim_from_its_memory() {
        let bank = crate::memory_bank::MemoryBank::new(1 << 20);
        let (account, other) = (bank.open(0), bank.open(0));
        let _files = account.try_take(100 << 10).unwrap().expect("there is room");
        let _others = other.try_take(500 << 10).unwrap().expect("there is room");
        let destination = lines_every_ten_minutes(account);
        destination.send(1, &row()).unwrap();
        let mut claim = other.claim();
        assert_eq!(claim.try_fill(500 << 10), Ok(false));
        std::thread::sleep(SETTLED);
        let done = destination.poll_completions().unwrap();
        assert!(
            done.is_empty(),
            "the claim has room once the other's own memory comes back"
        );
        assert_eq!(claim.try_fill(1 << 20), Ok(false));
        assert_eq!(next_commit(&destination), [1]);
    }

    /// Committing them would give a claim nothing, because a reserve is never lent.
    #[test]
    fn files_within_their_reserve_do_not_commit_for_a_claim() {
        const RESERVE: usize = 200 << 10;
        let bank = crate::memory_bank::MemoryBank::new(1 << 20);
        let (account, other) = (bank.open(RESERVE), bank.open(0));
        let _files = account.try_take(RESERVE / 2).unwrap().expect("there is room");
        let _others = other.try_take(500 << 10).unwrap().expect("there is room");
        let destination = lines_every_ten_minutes(account);
        destination.send(1, &row()).unwrap();
        let mut claim = other.claim();
        assert_eq!(claim.try_fill((1 << 20) - RESERVE), Ok(false));
        std::thread::sleep(SETTLED);
        assert!(destination.poll_completions().unwrap().is_empty());
    }

    #[test]
    fn writers_that_collide_wait_random_growing_times_until_the_deadline() {
        let start = Instant::now();
        let stall_after = Duration::from_secs(60);
        // The waits of 100 writers after their first conflict, their second, and so on.
        let mut writers: Vec<Retry> = (0..100).map(|_| Retry::new(start, stall_after)).collect();
        for most in [200, 400, 800, 1600, 2000, 2000].map(Duration::from_millis) {
            let waits: Vec<Duration> = (writers.iter_mut())
                .map(|w| w.next(&CommitError::Conflict, start).expect("before the deadline"))
                .collect();
            let (least, longest) = (waits.iter().min().unwrap(), waits.iter().max().unwrap());
            assert!(*longest <= most, "{longest:?} is over {most:?}");
            // 100 draws leave a half of the range empty once in 2^99.
            assert!(
                *least < most / 2 && *longest > most / 2,
                "{least:?} to {longest:?} of {most:?}"
            );
        }
        assert_eq!(writers[0].next(&CommitError::Conflict, start + stall_after), None);
    }

    #[test]
    fn transient_backs_off_doubling_to_the_cap_until_the_deadline() {
        let start = Instant::now();
        let stall_after = Duration::from_secs(30);
        let mut retry = Retry::new(start, stall_after);
        let transient = CommitError::Transient("down".into());
        let mut now = start;
        let mut waits = Vec::new();
        while let Some(wait) = retry.next(&transient, now) {
            waits.push(wait);
            now += wait;
        }
        assert_eq!(
            &waits[..6],
            &[200, 400, 800, 1600, 3200, 5000].map(Duration::from_millis)
        );
        assert!(waits[6..].iter().all(|w| *w <= BACKOFF_MAX));
        assert_eq!(now, start + stall_after, "the last attempt is at the deadline");
    }
}
