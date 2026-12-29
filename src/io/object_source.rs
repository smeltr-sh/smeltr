//! A source of the objects a queue announces: each object read whole, decompressed, and split into records, and each
//! message deleted only once every record of every object it names is committed.
//!
//! ```text
//!   receive ──► message: objects ──► GET in ranges ──► decompress by its magic ──► lines, events or the whole object
//!                  │                                                                        │
//!                  └──── extended while held ◄──── deleted once every object is committed ◄─┘
//! ```
//!
//! Several objects are fetched at once, and the reader takes whichever chunk of records comes first. So the records of
//! different objects interleave, and each object's own come in order. A record's offset is its place in the object. An
//! object is finished once it is read to the end and every batch holding its records is done, whatever the others do
//! (`io::pending`, each on its own). The cloud is the [`Queue`]'s business and the bucket's store's; everything here
//! holds for every cloud.

use crate::sync::{Condvar, Mutex, MutexGuard};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore};

use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{Fields as ArrowFields, Schema as ArrowSchema};

use crate::core::column::DataType;
use crate::io::arrow_values;
use crate::io::avro;
use crate::io::avro::SchemaId;
use crate::io::avro::container::Container;
use crate::io::compact::{By, Input, Reading};
use crate::io::framing::{Framed, Framer, Framing, unreadable};
use crate::io::objects::Objects;
use crate::io::pacer::Backoff;
use crate::io::pending::Pending;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{AfterCommit, ListPlace, ObjectQueue, ObjectSourceConfig, Tls};
use crate::io::values::chunk;
use crate::io::{
    BatchId, ChunkRows, IoError, Meta, PAYLOAD_RESERVE, PartitionLag, Progress, RecordChunk, Source, SourceColumn,
    SourceRecord, TopicPartition,
};
use crate::logs::Relog;
use crate::memory_bank::{Claim, GrowingGrant, MemoryAccount, MemoryBank, MemoryGrant, Refused};

/// How much of an object one GET fetches: what the source holds of an object at most, before decompression.
const CHUNK: u64 = 8 * 1024 * 1024;

/// The most of an object's bytes one push hands its framer.
const READ_AHEAD: usize = 64 * 1024;

/// The most objects fetched, decompressed and cut ahead of the one being read, each on a thread of its own, so round
/// trips, decompression and framing overlap the reader and each other. A source starts with one and fetches more only
/// while its reader waits for records (`ObjectSource::ahead_target`).
const AHEAD: usize = 8;

/// The bytes of records an object fetched ahead holds before its fetch waits for the reader. It always holds at least
/// one chunk, so a record longer than this still passes. Together with [`CHUNK`] and [`AHEAD`], it bounds a source's
/// memory.
const QUEUED: u64 = 4 * 1024 * 1024;

/// The most of a table's rows made records at a time, which limits how many values are in memory at once.
const ROWS_PER_CHUNK: usize = 1024;

/// How long one GET may take before the object counts as unreadable.
const GET_TIMEOUT: Duration = Duration::from_secs(60);

/// How many times a queue that keeps its own list hands out one object, or one version of it, before it counts as
/// unreadable.
pub(crate) const MAX_LAPSES: u32 = 5;

/// The most messages one receive asks for. SQS's own limit.
const RECEIVE_MAX: usize = 10;

/// How often a queue is asked for its depth. Kafka's lag sampler's cadence, so a queue's lag reads like a topic's.
const LAG_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// How long one receive waits for a message to arrive. SQS's own limit: it answers as soon as one does.
const RECEIVE_WAIT: Duration = Duration::from_secs(20);

/// What the objects fetched ahead of the one being read may hold together: their chunks, decoders, framers, the records
/// they frame and those they queued. A fetch ahead waits for room.
pub(crate) const ROOM: u64 = AHEAD as u64 * (CHUNK + QUEUED);

/// What gzip's decoder holds: igzip's state, the 8 KiB buffer it is read through, and 1 KiB for the readers around that
/// buffer.
const GZIP_DECODER: u64 = crate::io::gzip::INFLATE_STATE_BYTES as u64 + 9 * 1024;

/// What snappy's frame decoder holds, with the buffer it is read through, measured in this build.
const SNAPPY_DECODER: u64 = 160 * 1024;

/// What zstd's decoder holds beyond its window, measured in this build.
pub(crate) const ZSTD_DECODER: u64 = 512 * 1024;

/// The largest window zstd decodes by default.
const ZSTD_WINDOW: u64 = 1 << 27;

/// What a decoder holds at most: zstd's at its largest window.
const LARGEST_DECODER: u64 = ZSTD_WINDOW + ZSTD_DECODER;

/// What the object being read holds at most with a record of `record` bytes: its read from the store, its queue, its decoder at its
/// largest, and, twice over, the record with the push that ends it: once in its framer and once framed.
pub(crate) const fn reading(record: u64) -> u64 {
    CHUNK + QUEUED + LARGEST_DECODER + 2 * (record + READ_AHEAD as u64)
}

/// The longest record the object being read holds in `bytes`: [`reading`] turned around.
fn longest_record(bytes: u64) -> u64 {
    (bytes.saturating_sub(CHUNK + QUEUED + LARGEST_DECODER) / 2).saturating_sub(READ_AHEAD as u64)
}

/// What a queue announces and is told: received messages, kept hidden while held, deleted when done.
/// Shared, because a receive waits on a thread of its own while the source extends and deletes.
pub trait Queue: Send + Sync {
    /// Up to `max` messages, each hidden for `visibility` from now, waiting up to `wait` for the first.
    fn receive(&self, max: usize, wait: Duration, visibility: Duration) -> Result<Vec<Message>, IoError>;

    /// Hides each of `handles` for `visibility` from now; zero shows them again at once. Answers each handle it could
    /// not, and why.
    fn extend(&self, handles: &[String], visibility: Duration) -> Vec<(String, String)>;

    /// Every record the message `handle` names is committed. Notes that in memory at once, for
    /// [`Queue::take_progress`], and answers whether the message is still to be deleted. By default it is.
    fn record(&self, _handle: &str) -> bool {
        true
    }

    /// Deletes each of `handles`, the ones `record` answered true for. Answers each handle it could not, and why.
    fn delete(&self, handles: &[String]) -> Vec<(String, String)>;
    /// What an operator calls this queue: its URL or subscription, for the lines about it.
    fn name(&self) -> &str;

    /// What this queue has had deleted since the last call, for [`Source::take_progress`]. None for a queue whose
    /// transport keeps its own progress.
    fn take_progress(&self) -> Option<Progress> {
        None
    }

    /// Resume from what an earlier assigned worker's [`Queue::take_progress`] gave, before the first receive, in
    /// parts, as [`Source::resume`] takes it.
    fn resume(&self, _from: Progress) -> Result<(), IoError> {
        Ok(())
    }

    /// The source is closing: a receive under way, or made after this, ends early, with the messages it already has
    /// or an error. Other calls are still answered.
    fn stop(&self) {}

    /// This queue's lag (E6): every message it holds, those hidden while held among them, as one partition named for
    /// the queue. A table's queue counts the commits not finished instead. None for a queue that cannot count them,
    /// [`Unread`] for one that did not this time. A call to the queue's service, so it is made off the reader's thread.
    fn depth(&self) -> Option<Result<PartitionLag, Unread>> {
        None
    }

    /// How much of what [`Queue::depth`] counts was finished since the last call. None for a queue whose depth
    /// is in messages, as the source counts the finished ones itself.
    fn take_finished(&self) -> Option<u64> {
        None
    }
}

/// Why a queue's depth went unread.
pub enum Unread {
    /// The credentials lack the permission to read it, which is optional: it is not asked for again.
    Denied(String),
    /// It could not be read this time.
    Failed(String),
}

/// The longest pause between two asks that found nothing. A service without long poll answers an empty queue at
/// once, so an idle receive asks again, less often the longer the queue stays empty.
const IDLE_MAX: Duration = Duration::from_secs(5);

/// A receive on a service without long poll: `ask` is asked again until it answers messages or `wait` is up, with a
/// `pause` between asks. `pause` answers whether the source is closing, and when it does the receive ends.
pub(crate) fn receive_polling(
    wait: Duration,
    pause: impl Fn(Duration) -> bool,
    mut ask: impl FnMut() -> Result<Vec<Message>, IoError>,
) -> Result<Vec<Message>, IoError> {
    let deadline = Instant::now() + wait;
    let mut idle = Duration::from_millis(500);
    loop {
        let messages = ask()?;
        let now = Instant::now();
        if !messages.is_empty() || now >= deadline || pause(idle.min(deadline - now)) {
            return Ok(messages);
        }
        idle = (idle * 2).min(IDLE_MAX);
    }
}

/// A queue's lag of `depth` messages, as the one partition named for the queue: the last part of its URL.
pub(crate) fn queue_lag(queue_url: &str, depth: i64) -> PartitionLag {
    let name = queue_url.trim_end_matches('/').rsplit('/').next().unwrap_or(queue_url);
    PartitionLag {
        partition: TopicPartition::new(Arc::from(name), 0),
        lag: depth,
    }
}

/// One received message.
#[derive(Clone, Debug)]
pub struct Message {
    /// What extends and deletes it.
    pub handle: String,
    /// The objects it announces to read, or why it is no announcement. Empty is a message with nothing to read, deleted
    /// as it is.
    pub objects: Result<Vec<ObjectRef>, String>,
}

/// An object to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub bucket: String,
    pub key: String,
    /// The version announced, read rather than whatever the key holds now. None in a bucket without versioning.
    pub version: Option<String>,
}

/// Opens `config` as a live source, its clients speaking `tls`.
pub fn open(
    config: &ObjectSourceConfig,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    sources: &Arc<MemoryBank>,
    ledgers: &std::path::Path,
) -> Result<Box<dyn Source>, IoError> {
    let runtime = crate::io::objects::runtime()?;
    let entered = runtime.clone();
    let (queue, stores): (Arc<dyn Queue>, Stores) = match &config.queue {
        ObjectQueue::Sqs { queue_url, access } => {
            // The bundle's region, else the queue URL's, else the host's: S3 notifies only a queue in its bucket's
            // region, so the queue's region is the buckets' too, and it is the one SQS must be signed for.
            let mut access = access.clone();
            access.region = access
                .region
                .or_else(|| crate::io::sqs::region(queue_url).map(str::to_string));
            let aws = crate::io::objects::Aws::new(&access, tls, secrets, &runtime)?;
            let queue = crate::io::sqs::Sqs::new(queue_url, aws.clone(), runtime.clone())?;
            let stores = move |bucket: &str| {
                let _entered = entered.enter();
                aws.bucket(bucket)
            };
            (Arc::new(queue), Box::new(stores))
        }
        ObjectQueue::List {
            place,
            prefix,
            poll_interval,
            start,
            after_commit,
            read_when,
            connections,
        } => {
            let (store, bucket) = match place {
                ListPlace::S3 { bucket, access } => {
                    let aws = crate::io::objects::Aws::new(access, tls, secrets, &runtime)?;
                    let _entered = runtime.enter();
                    (aws.bucket(bucket)?, bucket)
                }
                ListPlace::Gcs(g) => {
                    let gcp = crate::io::objects::Gcp::new(&g.access, tls, secrets, &runtime)?;
                    let _entered = runtime.enter();
                    (gcp.bucket(&g.bucket)?, &g.bucket)
                }
                ListPlace::Azure(a) => {
                    let azure = crate::io::objects::Azure::new(&a.access, tls, secrets, &runtime)?;
                    let _entered = runtime.enter();
                    (azure.container(&a.container)?, &a.container)
                }
                ListPlace::Sftp(f) => {
                    let sftp: Arc<dyn ObjectStore> = Arc::new(crate::io::sftp::Sftp::new(
                        f,
                        prefix,
                        *after_commit != AfterCommit::Keep,
                        secrets,
                    )?);
                    (sftp, &f.directory)
                }
            };
            let settings = crate::io::listing::Settings {
                poll_interval: *poll_interval,
                start: *start,
                after_commit: after_commit.clone(),
                read_when: *read_when,
                connections: *connections,
            };
            let queue = crate::io::listing::Listing::new(
                store.clone(),
                bucket,
                prefix,
                settings,
                runtime.clone(),
                sources,
                ledgers,
            )?;
            let stores = move |_: &str| Ok(store.clone());
            (Arc::new(queue), Box::new(stores))
        }
        ObjectQueue::StorageQueue {
            queue_url,
            access,
            max_deliveries,
        } => {
            let azure = crate::io::objects::Azure::new(access, tls, secrets, &runtime)?;
            let queue = crate::io::storage_queue::StorageQueue::new(
                queue_url,
                access,
                *max_deliveries,
                azure.clone(),
                runtime.clone(),
            )?;
            let stores = move |container: &str| {
                let _entered = entered.enter();
                azure.container(container)
            };
            (Arc::new(queue), Box::new(stores))
        }
        ObjectQueue::PubSub {
            subscription,
            endpoint,
            access,
        } => {
            let gcp = crate::io::objects::Gcp::new(access, tls, secrets, &runtime)?;
            let queue =
                crate::io::pubsub::PubSub::new(subscription, endpoint.as_deref(), gcp.clone(), runtime.clone())?;
            let stores = move |bucket: &str| {
                let _entered = entered.enter();
                gcp.bucket(bucket)
            };
            (Arc::new(queue), Box::new(stores))
        }
    };
    let source = ObjectSource::new(
        queue,
        stores,
        runtime,
        Contents::of(config),
        config.visibility,
        sources,
        PAYLOAD_RESERVE,
    )?;
    Ok(Box::new(source))
}

/// The store a bucket is read from, built on its first object.
type Stores = Box<dyn FnMut(&str) -> Result<Arc<dyn ObjectStore>, IoError> + Send>;

/// A message received and not yet recorded or deleted. It is kept hidden until it is recorded and, where the queue still deletes
/// it, its delete succeeds, so no one reads it again.
struct Held {
    handle: String,
    /// When it shows again to every other worker unless extended.
    until: Instant,
    /// Its objects not yet read to the end and committed. At none, the message is finished: it is recorded, and then waits for its delete if the queue deletes it.
    open: usize,
    /// The backoff of its failed delete: when it is tried again.
    delete: Backoff,
}

impl Held {
    /// Whether it is read and committed, so it waits only for its delete.
    fn finished(&self) -> bool {
        self.open == 0
    }

    /// Whether it is finished and not waiting out a failed delete.
    fn due(&self) -> bool {
        self.finished() && !self.delete.retrying()
    }
}

/// One call to the queue under way on a thread of its own, so the reader never waits on the queue: when it started,
/// and where its answer arrives. A call that panics ends the process, so every call answers.
type Call<T> = (Instant, Receiver<T>);

/// Runs `body` on a thread named `name`, and answers where its result arrives.
fn call<T: Send + 'static>(name: &str, body: impl FnOnce() -> T + Send + 'static) -> Result<Call<T>, IoError> {
    let (tx, answer) = std::sync::mpsc::channel();
    crate::sync::spawn(name, move || tx.send(body()))
        .map_err(|e| IoError::transient(format!("could not start {name}: {e}")))?;
    Ok((Instant::now(), answer))
}

/// How many messages a delete deleted, and the handles it failed on, each with the reason.
type Deleted = (usize, Vec<(String, String)>);

/// Messages held, by this source's number for each. Shared with the thread that extends them.
type HeldMap = Arc<Mutex<HashMap<u64, Held>>>;

/// A table's data file, as its table reads it. The queue that announced the file gives this.
pub(crate) struct TableFile {
    /// The record's fields, each read from the column at its place in `schema`.
    pub(crate) fields: Arc<[(String, DataType)]>,
    /// The columns of `fields`, each of its type in `schema`, named at every depth as the table names them.
    pub(crate) columns: ArrowFields,
    /// The columns to read, as the table types them: one for each of `fields`, then any only `kept` asks for.
    pub(crate) schema: Arc<ArrowSchema>,
    pub(crate) by: By,
    pub(crate) input: Input,
    /// Which rows of a batch of `schema` to keep of those `input` does not delete, or None for all of them.
    pub(crate) kept: Kept,
    /// Counts the positions of the deleted rows in `input`.
    pub(crate) _held: MemoryGrant,
}

pub(crate) type Kept = Box<dyn Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>>;

/// Answers how its table reads each data file a queue announces. Called on the file's fetch, so it may read the store.
/// Asked again when a read that was refused room starts over, and must then give the same rows, since those already
/// sent are skipped by count.
pub(crate) type TableFiles = Arc<dyn Fn(&ObjectRef) -> Result<TableFile, String> + Send + Sync>;

/// What an [`ObjectSource`] reads each object as.
pub struct Contents(Kind);

enum Kind {
    /// Records, as this framing cuts them.
    Frames(Framing),
    /// An Avro container file, by the id the next object's schema is framed with. Each object's chunks carry its
    /// schema, so the id need only tell apart the objects of one batch.
    Avro(u32),
    /// A table's data file, as this answers for it.
    Table(TableFiles),
}

impl Contents {
    /// What `config`'s source reads each object as.
    pub fn of(config: &ObjectSourceConfig) -> Contents {
        match &config.avro {
            Some(_) => Contents(Kind::Avro(0)),
            None => Contents::frames(config.framing.clone()),
        }
    }

    /// Records, as `framing` cuts them.
    pub fn frames(framing: Framing) -> Contents {
        Contents(Kind::Frames(framing))
    }

    /// A table's data file, as `files` answers for it.
    pub(crate) fn table(files: TableFiles) -> Contents {
        Contents(Kind::Table(files))
    }
}

/// The objects a [`Queue`] announces, as records.
pub struct ObjectSource {
    queue: Arc<dyn Queue>,
    stores: Stores,
    built: HashMap<String, Arc<dyn ObjectStore>>,
    runtime: Arc<tokio::runtime::Runtime>,
    contents: Contents,
    visibility: Duration,
    held: HeldMap,
    /// Stops the thread that extends `held` when dropped, and that thread.
    keeper: Option<(Sender<()>, std::thread::JoinHandle<()>)>,
    /// The queue's latest depth not yet taken, from the thread that asks for it.
    lag: Arc<Mutex<Vec<PartitionLag>>>,
    /// Stops the thread that asks for the queue's depth when dropped. That thread is not joined: it may be waiting on
    /// the queue's service, and what it holds is its own.
    _sampler: Sender<()>,
    /// Messages finished since the last [`Source::take_finished`].
    messages_finished: u64,
    next_message: u64,
    /// Objects received and not yet fetched, with the message that named each.
    waiting: VecDeque<(u64, ObjectRef)>,
    /// The objects being fetched, by the number of their reads. The oldest counts as the one being read: its fetch
    /// takes memory from `account`, and the fetches ahead of it take theirs from `room`.
    fetching: BTreeMap<u64, Fetched>,
    /// The channel every fetch sends its chunks on: the sender each fetch gets a copy of, and the reader's end.
    fetches: (Sender<FromFetch>, Receiver<FromFetch>),
    next_read: u64,
    /// The rows of the chunk taken last, and the number of its read.
    rows: Option<(u64, ChunkRows)>,
    /// The room the objects fetched ahead share, a bank of their own: what they hold never waits on another source.
    room: Arc<MemoryAccount>,
    /// What the object being read holds: its reserve, and what it borrows of the sources' bank.
    account: Arc<MemoryAccount>,
    /// How many objects to fetch ahead, from 1 to [`AHEAD`]. It doubles when no fetch has records ready for the reader,
    /// and falls by one at the end of an object whose fetch had to wait for the reader.
    ahead_target: usize,
    /// Each object being fetched or read, finished once read to the end and every batch holding its records is done,
    /// whatever the others do. It carries its message.
    reads: Pending<u64, u64>,
    blocked: bool,
    /// Its deployment is stopping: it receives nothing more and starts no fetch.
    stopping: bool,
    /// Objects and messages this source could not read since it opened, carried by each report of one.
    unreadable: u64,
    /// Why the last receive failed, until one succeeds.
    receive_error: Option<String>,
    /// Whether the last receive answered no message.
    received_none: bool,
    /// Why the last object given up could not be read.
    gave_up: Option<String>,
    /// The one receive waiting on the queue. It waits on a thread of its own so an idle source asks rarely, while
    /// the reader keeps polling at its own pace.
    receiving: Option<Call<Result<Vec<Message>, IoError>>>,
    /// The one delete of finished messages under way, on a thread of its own: a delete can take minutes.
    deleting: Option<Call<Deleted>>,
    /// Receiving failing.
    receive_failing: Relog,
    /// Deleting finished messages failing.
    delete_failing: Relog,
}

impl ObjectSource {
    /// Reads what `queue` announces from the store `stores` gives for each bucket, on `runtime`. A message is received
    /// hidden for `visibility`, and extended before that runs out while it is held. Its reserve in `sources` holds the
    /// object being read with a record of `reserved_record` bytes; a longer record borrows, and one longer than it
    /// could ever hold makes its object unreadable, which leaves its message to the queue's redrive policy.
    pub fn new(
        queue: Arc<dyn Queue>,
        stores: Stores,
        runtime: Arc<tokio::runtime::Runtime>,
        contents: Contents,
        visibility: Duration,
        sources: &Arc<MemoryBank>,
        reserved_record: u64,
    ) -> Result<ObjectSource, IoError> {
        let held = HeldMap::default();
        let (stop, stopped) = std::sync::mpsc::channel();
        let (q, h) = (queue.clone(), held.clone());
        let thread = crate::sync::spawn("object-source-keep", move || keep(&*q, &h, visibility, &stopped))
            .map_err(|e| IoError::transient(format!("could not start extending held messages: {e}")))?;
        let lag = Arc::new(Mutex::new(Vec::new()));
        let (sampler, stopped) = std::sync::mpsc::channel();
        let (q, l) = (queue.clone(), lag.clone());
        crate::sync::spawn("object-source-lag", move || sample_lag(&*q, &l, &stopped))
            .map_err(|e| IoError::transient(format!("could not start sampling the queue's depth: {e}")))?;
        Ok(ObjectSource {
            queue,
            stores,
            built: HashMap::new(),
            runtime,
            contents,
            visibility,
            held,
            keeper: Some((stop, thread)),
            lag,
            _sampler: sampler,
            messages_finished: 0,
            next_message: 0,
            waiting: VecDeque::new(),
            fetching: BTreeMap::new(),
            fetches: std::sync::mpsc::channel(),
            next_read: 0,
            rows: None,
            room: MemoryBank::new(ROOM as usize).open(0),
            // A reserve fits in `usize` wherever a record of it could be held.
            account: sources.open(usize::try_from(reading(reserved_record)).unwrap_or(usize::MAX)),
            ahead_target: 1,
            reads: Pending::default(),
            blocked: false,
            stopping: false,
            unreadable: 0,
            receive_error: None,
            received_none: false,
            gave_up: None,
            receiving: None,
            deleting: None,
            receive_failing: Relog::default(),
            delete_failing: Relog::default(),
        })
    }

    /// Answers once it has handed out every record of what its queue held. Err names an object it could not read.
    pub(crate) fn read_once(&self) -> Option<Result<(), String>> {
        let read = self.received_none && self.waiting.is_empty() && self.fetching.is_empty();
        read.then(|| self.gave_up.clone().map_or(Ok(()), Err))
    }

    /// Takes a receive that answered meanwhile, and deletes what is finished.
    fn tend(&mut self) {
        if let Err(e) = self.receive(Duration::ZERO, false) {
            crate::retry_failed!(self.receive_failing.fail_due(e.message.clone()), name: "receive_failed", target: "sources", "a source could not receive from its queue; trying again", queue = %self.queue.name());
        } else {
            crate::recovered!(self.receive_failing.clear(), name: "receive_recovered", target: "sources", "the queue answers receives again", queue = %self.queue.name());
        }
        self.delete_finished();
    }

    /// Takes what the delete under way answered, then, if none is under way, starts a delete of every finished
    /// message not waiting out its backoff. A delete whose thread cannot start backs off each message it would have
    /// deleted.
    fn delete_finished(&mut self) {
        if let Some(deleting) = &self.deleting {
            let Ok(deleted) = deleting.1.try_recv() else {
                return;
            };
            self.deleting = None;
            self.deleted(deleted);
        }
        if self.held.lock().values().any(Held::due) {
            let (queue, held) = (self.queue.clone(), self.held.clone());
            match call("object-source-delete", move || delete(&*queue, &held, Held::due)) {
                Ok(deleting) => self.deleting = Some(deleting),
                Err(e) => {
                    self.held
                        .lock()
                        .values_mut()
                        .filter(|h| h.due())
                        .for_each(|h| h.delete.failed(None));
                    tracing::warn!(name: "delete_failed", target: "sources", error = %e.message,
                        "a source could not start deleting its finished messages; trying again");
                }
            }
        }
    }

    /// Counts what a delete deleted, and reports the ones that failed. A message whose delete failed stays kept
    /// hidden, and a tend tries it again once its own backoff has passed.
    fn deleted(&mut self, (deleted, failed): Deleted) {
        self.messages_finished += deleted as u64;
        match failed.first() {
            Some((_, why)) => {
                crate::retry_failed!(
                    self.delete_failing.fail_due(why.clone()),
                    name: "delete_failed", target: "sources",
                    "a source could not delete its finished messages; trying again",
                    queue = %self.queue.name(),
                    count = failed.len()
                );
            }
            None => {
                self.delete_failing.clear();
            }
        }
    }

    /// Takes what the receive under way answers within `timeout` into `held` and `waiting`, starting one first if
    /// `ask` and none is.
    fn receive(&mut self, timeout: Duration, ask: bool) -> Result<(), IoError> {
        if self.receiving.is_none() && ask && !self.stopping {
            let (queue, visibility) = (self.queue.clone(), self.visibility);
            let receive = move || queue.receive(RECEIVE_MAX, RECEIVE_WAIT, visibility);
            self.receiving = Some(call("object-source-receive", receive)?);
        }
        let Some((started, rx)) = &self.receiving else {
            return Ok(());
        };
        let Ok(answer) = rx.recv_timeout(timeout) else {
            return Ok(());
        };
        // Visibility runs from when the receive began, the earliest SQS can have started it.
        let until = *started + self.visibility;
        self.receiving = None;
        let messages = match answer {
            Ok(messages) => messages,
            Err(e) => {
                self.receive_error = Some(e.message.clone());
                return Err(e);
            }
        };
        self.receive_error = None;
        self.received_none = messages.is_empty();
        for message in messages {
            let objects = match message.objects {
                Ok(objects) => objects,
                Err(why) => {
                    // Left unextended, so the queue shows it again and in time dead-letters it.
                    self.unreadable += 1;
                    tracing::warn!(
                        name: "object_unreadable", target: "sources",
                        error = %why,
                        unreadable = self.unreadable,
                        "a message announces no objects; it is left on the queue"
                    );
                    continue;
                }
            };
            // A message that names no object is finished at once, as `settle` finishes a message when it has read the last
            // of its objects.
            if objects.is_empty() && !self.queue.record(&message.handle) {
                self.messages_finished += 1;
                continue;
            }
            let id = self.next_message;
            self.next_message += 1;
            self.held.lock().insert(
                id,
                Held {
                    handle: message.handle,
                    until,
                    open: objects.len(),
                    delete: Backoff::default(),
                },
            );
            self.waiting.extend(objects.into_iter().map(|o| (id, o)));
        }
        Ok(())
    }

    /// Starts fetching waiting objects until `ahead_target` are being fetched beside the one being read. One whose fetch
    /// cannot be started gives up its message.
    fn fetch_ahead(&mut self) {
        while !self.stopping
            && self.fetching.len() <= self.ahead_target
            && let Some((message, object)) = self.waiting.pop_front()
        {
            if !self.held.lock().contains_key(&message) {
                continue;
            }
            match self.start_fetch(message, &object) {
                Ok(fetched) => {
                    self.reads.open(self.next_read, message);
                    self.fetching.insert(self.next_read, fetched);
                    self.next_read += 1;
                }
                Err(why) => self.give_up(message, &object, &why),
            }
        }
        if let Some((_, first)) = self.fetching.first_key_value() {
            first.shared.make_current();
        }
    }

    /// Takes into `rows` the next chunk any fetch sent, waiting until `deadline`. False when none came, or no object is
    /// left to fetch.
    fn next_rows(&mut self, deadline: Instant) -> bool {
        loop {
            self.fetch_ahead();
            let sent = self.fetches.1.try_recv().or_else(|_| {
                if self.fetching.is_empty() {
                    return Err(RecvTimeoutError::Timeout);
                }
                self.ahead_target = (self.ahead_target * 2).min(AHEAD);
                self.fetch_ahead();
                let wait = deadline.saturating_duration_since(Instant::now());
                self.fetches.1.recv_timeout(wait)
            });
            let Ok((read, fetch)) = sent else {
                return false;
            };
            // Its message was given up meanwhile.
            let Some(fetched) = self.fetching.get(&read) else {
                continue;
            };
            match fetch {
                Ok(Fetch::Rows(chunk, size)) => {
                    fetched.shared.take_queued(size as u64);
                    self.rows = Some((read, ChunkRows::new(Arc::new(chunk))));
                    return true;
                }
                Ok(Fetch::End) => {
                    if fetched.shared.stalled.load(Ordering::Relaxed) {
                        self.ahead_target = self.ahead_target.saturating_sub(1).max(1);
                    }
                    self.fetching.remove(&read);
                    self.reads.end(read);
                    self.settle();
                }
                Err(why) => {
                    let (message, object) = (fetched.message, fetched.object.clone());
                    self.give_up(message, &object, &why);
                }
            }
        }
    }

    /// Starts fetching `object` on a thread of its own, which also cuts it into records.
    fn start_fetch(&mut self, message: u64, object: &ObjectRef) -> Result<Fetched, String> {
        let store = match self.built.get(&object.bucket) {
            Some(store) => store.clone(),
            None => {
                let store = (self.stores)(&object.bucket).map_err(|e| e.message)?;
                self.built.insert(object.bucket.clone(), store.clone());
                store
            }
        };
        let longest = longest_record(self.account.largest() as u64);
        let cutting = match &mut self.contents.0 {
            Kind::Frames(framing) => Cutting::Frames(framing.clone(), usize::try_from(longest).unwrap_or(usize::MAX)),
            Kind::Avro(next) => {
                let id = SchemaId::new(*next);
                *next = next.wrapping_add(1);
                Cutting::Avro(id, longest)
            }
            Kind::Table(files) => Cutting::Table(files.clone()),
        };
        let shared = Arc::new(Shared::new(self.room.clone(), self.account.clone()));
        let fetched = Fetched {
            message,
            object: object.clone(),
            shared: shared.clone(),
        };
        let (runtime, object) = (self.runtime.clone(), object.clone());
        let (tx, read) = (self.fetches.0.clone(), self.next_read);
        std::thread::Builder::new()
            .name("object-source-fetch".to_string())
            .spawn(move || {
                let send = |sent| tx.send((read, sent)).is_ok();
                let fetched = AssertUnwindSafe(|| fetch(store, runtime, &object, cutting, &send, shared));
                if catch_unwind(fetched).is_err() {
                    send(Err("its fetch stopped before the end of the object".to_string()));
                }
            })
            .map_err(|e| format!("could not start its fetch: {e}"))?;
        Ok(fetched)
    }

    /// Reports `object` unreadable and lets its message go back to the queue: no longer extended, never deleted. Every
    /// fetch of an object the message names ends.
    fn give_up(&mut self, message: u64, object: &ObjectRef, why: &str) {
        self.unreadable += 1;
        tracing::warn!(
            name: "object_unreadable", target: "sources",
            bucket = object.bucket,
            key = object.key,
            error = why,
            unreadable = self.unreadable,
            "an object could not be read; its message is left on the queue"
        );
        self.gave_up = Some(format!("{} could not be read: {why}", object.key));
        self.held.lock().remove(&message);
        for (read, _) in self.fetching.extract_if(.., |_, fetched| fetched.message == message) {
            self.reads.remove(read);
        }
    }

    /// Drops each finished object's read, and finishes its message if that was its last open object.
    fn settle(&mut self) {
        for (_, message) in self.reads.take_each() {
            let mut held = self.held.lock();
            if let Some(h) = held.get_mut(&message) {
                h.open -= 1;
                if h.open == 0 && !self.queue.record(&h.handle) {
                    held.remove(&message);
                    self.messages_finished += 1;
                }
            }
        }
    }
}

impl Drop for ObjectSource {
    /// Shows every message this source holds again at once, rather than when its visibility lapses, those a receive
    /// still under way returns among them.
    fn drop(&mut self) {
        // The delete under way, then a delete of what finished meanwhile, while the keeper still extends.
        if let Some((_, deleting)) = self.deleting.take()
            && let Ok(deleted) = deleting.recv()
        {
            self.deleted(deleted);
        }
        let deleted = delete(&*self.queue, &self.held, Held::finished);
        self.deleted(deleted);
        // The keeper stops before the rest is shown again below, so it extends none of it.
        if let Some((stop, thread)) = self.keeper.take() {
            drop(stop);
            let _ = thread.join();
        }
        let mut handles = Vec::new();
        self.queue.stop();
        if let Some((_, rx)) = self.receiving.take()
            // Returns soon: the stop above ended any wait, so what is left is a call that does not wait.
            && let Ok(Ok(messages)) = rx.recv()
        {
            handles.extend(messages.into_iter().map(|m| m.handle));
        }
        // A finished message whose delete failed is not given back: it is committed, and shows again only when its
        // visibility runs out.
        handles.extend(
            self.held
                .lock()
                .drain()
                .filter(|(_, h)| h.open > 0)
                .map(|(_, h)| h.handle),
        );
        if let Some((_, why)) = self.queue.extend(&handles, Duration::ZERO).first() {
            tracing::warn!(
                name: "extend", target: "sources",
                error = %why,
                "held messages were not shown again; they show when their visibility lapses"
            );
        }
    }
}

/// Deletes each message in `held` that `which` picks, and drops each one deleted from `held` at once, so the keeper never
/// extends a message already deleted; one that failed waits its backoff. Returns how many it deleted, and which ones
/// failed.
fn delete(queue: &dyn Queue, held: &Mutex<HashMap<u64, Held>>, which: fn(&Held) -> bool) -> Deleted {
    let (ids, handles): (Vec<u64>, Vec<String>) = (held.lock().iter().filter(|(_, h)| which(h)))
        .map(|(id, h)| (*id, h.handle.clone()))
        .unzip();
    let failed = queue.delete(&handles);
    let undeleted: HashSet<&String> = failed.iter().map(|(h, _)| h).collect();
    let mut held = held.lock();
    let mut deleted = 0;
    for (id, handle) in ids.iter().zip(&handles) {
        if !undeleted.contains(handle) {
            deleted += usize::from(held.remove(id).is_some());
        } else if let Some(h) = held.get_mut(id) {
            h.delete.failed(None);
        }
    }
    (deleted, failed)
}

/// Extends each message in `held` before it shows again, until `stop` disconnects. On a thread of its own, so a read
/// blocked on the store cannot let them lapse.
fn keep(queue: &dyn Queue, held: &Mutex<HashMap<u64, Held>>, visibility: Duration, stop: &Receiver<()>) {
    let mut failing = Relog::default();
    // A quarter, so each is looked at at least once while between half and a quarter of its time is left.
    while let Err(RecvTimeoutError::Timeout) = stop.recv_timeout(visibility / 4) {
        let now = Instant::now();
        let due: Vec<String> = held
            .lock()
            .values()
            .filter(|h| h.until.saturating_duration_since(now) < visibility / 2)
            .map(|h| h.handle.clone())
            .collect();
        if due.is_empty() {
            continue;
        }
        let failed = queue.extend(&due, visibility);
        for h in held.lock().values_mut() {
            if due.contains(&h.handle) && !failed.iter().any(|(f, _)| *f == h.handle) {
                h.until = now + visibility;
            }
        }
        if let Some((_, why)) = failed.first() {
            crate::retry_failed!(
                failing.fail_due(why.clone()),
                name: "extend", target: "sources",
                "held messages were not extended; trying again",
                failed = failed.len()
            );
        } else {
            failing.clear();
        }
    }
}

/// Puts `queue`'s depth in `lag` every [`LAG_SAMPLE_INTERVAL`], the first at once, until `stop` disconnects. Ends at
/// once for a queue that cannot count its messages or may not.
fn sample_lag(queue: &dyn Queue, lag: &Mutex<Vec<PartitionLag>>, stop: &Receiver<()>) {
    let mut failing = Relog::default();
    loop {
        match queue.depth() {
            None => return,
            Some(Err(Unread::Denied(why))) => {
                tracing::warn!(
                    name: "depth_unread", target: "sources",
                    queue = %queue.name(),
                    error = %why,
                    "the queue's depth could not be read, so its lag is not reported"
                );
                return;
            }
            Some(Ok(depth)) => {
                crate::recovered!(failing.clear(), name: "depth_unread", target: "sources", "the queue's depth is read again");
                *lag.lock() = vec![depth];
            }
            Some(Err(Unread::Failed(why))) => {
                crate::retry_failed!(
                    failing.fail_due(why),
                    name: "depth_unread", target: "sources",
                    "the queue's depth could not be read, so its lag is not reported"
                );
            }
        }
        if !matches!(stop.recv_timeout(LAG_SAMPLE_INTERVAL), Err(RecvTimeoutError::Timeout)) {
            return;
        }
    }
}

impl Source for ObjectSource {
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        let deadline = Instant::now() + timeout;
        self.tend();
        if self.blocked {
            // Held messages are kept, and extended meanwhile; nothing new is read, not even the rest of an object.
            std::thread::sleep(timeout);
            return Ok(Vec::new());
        }
        // Receive again before the waiting objects run out, so the next ones arrive while these are fetched and read.
        if self.waiting.len() <= AHEAD {
            self.receive(Duration::ZERO, true)?;
        }
        let mut records = Vec::new();
        let mut bytes = 0;
        while records.len() < max_rows && (records.is_empty() || Instant::now() < deadline) {
            let Some((read, rows)) = self.rows.as_mut().filter(|(_, rows)| !rows.is_done()) else {
                if self.next_rows(deadline) {
                    continue;
                }
                if !records.is_empty() || !self.waiting.is_empty() || self.stopping || Instant::now() >= deadline {
                    break;
                }
                self.receive(deadline.saturating_duration_since(Instant::now()), true)?;
                continue;
            };
            let size = rows.next_size();
            if !records.is_empty() && bytes + size > max_bytes {
                break;
            }
            // A batch of typed records is decoded from the one chunk they are all in.
            if matches!(self.contents.0, Kind::Table(_)) && records.last().is_some_and(|r| !rows.are_of(r)) {
                break;
            }
            self.reads.hold(batch, *read);
            records.push(rows.take());
            bytes += size;
        }
        Ok(records)
    }

    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        for &batch in done {
            self.reads.done(batch);
        }
        self.settle();
        self.tend();
        Ok(())
    }

    fn block(&mut self) -> Result<(), IoError> {
        self.blocked = true;
        Ok(())
    }

    fn held(&mut self, max_rows: usize) -> Vec<SourceRecord> {
        let rows = self.rows.iter().flat_map(|(_, rows)| rows.rest());
        rows.take(max_rows).collect()
    }

    fn release(&mut self) -> Result<(), IoError> {
        self.blocked = false;
        Ok(())
    }

    /// Answers true until it has handed out every record of the objects it had started to fetch. The messages of the
    /// other objects show again on the queue after the source is dropped.
    fn stop_taking(&mut self) -> bool {
        self.stopping = true;
        !self.fetching.is_empty()
    }

    fn keep_membership(&mut self, _timeout: Duration) -> Result<(), IoError> {
        self.tend();
        Ok(())
    }

    fn connection_error(&self) -> Option<String> {
        self.receive_error.clone()
    }

    fn wanted(&self, down: bool) -> bool {
        self.account.wanted(down)
    }

    /// What the objects hold outside their readers: the rows the reader has not yet handed out, and what each fetch has
    /// queued and holds besides.
    fn held_bytes(&self) -> Option<u64> {
        let untaken = self.rows.as_ref().map_or(0, |(_, rows)| rows.untaken()) as u64;
        let fetches = self.fetching.values().map(|f| f.shared.waiting().held());
        Some(untaken + fetches.sum::<u64>())
    }

    /// The queue's depth, as its sampler last measured it. Never a call to the queue on this thread.
    fn lag(&mut self) -> Vec<PartitionLag> {
        std::mem::take(&mut *self.lag.lock())
    }

    fn counts_messages(&self) -> bool {
        true
    }

    fn take_finished(&mut self) -> u64 {
        let messages = std::mem::take(&mut self.messages_finished);
        self.queue.take_finished().unwrap_or(messages)
    }

    fn take_progress(&mut self) -> Option<Progress> {
        self.queue.take_progress()
    }

    fn resume(&mut self, from: Progress) -> Result<(), IoError> {
        self.queue.resume(from)
    }
}

/// What a fetch sent, with the number of its read. Err says why the object is unreadable.
type FromFetch = (u64, Result<Fetch, String>);

/// What a fetch sends its reader, in order: an object's records, cut.
enum Fetch {
    /// Its next records, and what they hold.
    Rows(RecordChunk, usize),
    End,
}

/// How a fetch cuts an object into records.
#[derive(Clone)]
enum Cutting {
    /// As this framing cuts it, no record longer than this many bytes.
    Frames(Framing, usize),
    /// As an Avro container file: each value framed with this id for its schema, none longer than this many bytes.
    Avro(SchemaId, u64),
    /// As a table's data file: each live row a record of typed fields.
    Table(TableFiles),
}

/// Why a fetch stops before its object's end. Carried through [`Read`] as itself, inside an [`std::io::Error`], so a
/// hold refused while a decoder reads can be told from a stream that does not decompress.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Stop {
    /// Its reader is gone, so nothing it reads is wanted: it ends without an error.
    ReaderGone,
    /// Why its object is unreadable.
    Unreadable(String),
    /// The object being read got no room past its reserve: it gives back what it holds and is read again once it has
    /// `need` bytes ([`Shared::wait_for_room`]).
    NoRoom { need: usize },
}

impl Stop {
    /// `e`, a read's error: the stop it carries, or else unreadable as `describe` says.
    pub(crate) fn reading(e: std::io::Error, describe: impl FnOnce(std::io::Error) -> String) -> Stop {
        match e.downcast::<Stop>() {
            Ok(stop) => stop,
            Err(e) => Stop::Unreadable(describe(e)),
        }
    }
}

impl From<String> for Stop {
    fn from(why: String) -> Stop {
        Stop::Unreadable(why)
    }
}

impl From<&str> for Stop {
    fn from(why: &str) -> Stop {
        Stop::Unreadable(why.to_string())
    }
}

impl From<std::io::Error> for Stop {
    fn from(e: std::io::Error) -> Stop {
        Stop::reading(e, |e| e.to_string())
    }
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Stop::ReaderGone => f.write_str("its reader is gone"),
            Stop::Unreadable(why) => f.write_str(why),
            Stop::NoRoom { need } => write!(f, "no room for {need} bytes now"),
        }
    }
}

impl std::error::Error for Stop {}

/// Reads `object` to its end, decompressed, frames it as `cutting` says and hands it to `tell`, each record with its
/// bucket, key and place in the object, counting in `shared` the bytes sent and not yet taken, whether it waited for
/// the reader, and what it holds besides. An error, after the records before it, says why it is unreadable. Ends early
/// once `tell` answers that the reader is gone.
fn fetch(
    store: Arc<dyn ObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
    object: &ObjectRef,
    cutting: Cutting,
    tell: &impl Fn(Result<Fetch, String>) -> bool,
    shared: Arc<Shared>,
) {
    let records_sent = Sent::default();
    let send = |fetch: Fetch| -> Result<(), Stop> {
        let fetch = match fetch {
            Fetch::Rows(chunk, payloads) => {
                let from = records_sent.sent.get();
                let to = from + chunk.len();
                // A count of records in memory or sent, far below what an `i64` holds.
                let offsets = (from as i64..to as i64).map(Meta::I64);
                let chunk = (chunk.with_constant("__source.bucket", Meta::Str(object.bucket.as_bytes())))
                    .with_constant("__source.key", Meta::Str(object.key.as_bytes()))
                    .with_source(SourceColumn::of("__source.offset", DataType::I64, offsets));
                // What the payloads hold is held already; what the fields beside them hold is not.
                let size = (0..chunk.len()).map(|row| chunk.row_size(row)).sum::<usize>();
                shared.hold(size.saturating_sub(payloads) as u64, &runtime)?;
                shared.wait_for_reader()?;
                shared.queue(size as u64)?;
                // Counted only now: records refused room are not sent, so the next read of the file sends them.
                records_sent.sent.set(to);
                Fetch::Rows(chunk, size)
            }
            Fetch::End => Fetch::End,
        };
        tell(Ok(fetch)).then_some(()).ok_or(Stop::ReaderGone)
    };
    let hold = {
        let (shared, runtime) = (shared.clone(), runtime.clone());
        move |bytes: u64| shared.hold(bytes, &runtime)
    };
    let mut e_tag = None;
    let cut = loop {
        let mut lines = || {
            let path = Path::parse(&object.key).map_err(|e| format!("the key is no path the store can read: {e}"))?;
            hold(CHUNK)?;
            let (store, version) = (store.clone(), object.version.clone());
            open_object(store, runtime.clone(), path, version, &mut e_tag, hold.clone())
        };
        let cut = match &cutting {
            Cutting::Frames(framing, longest) => lines().and_then(|mut lines| {
                let framer = Framer::refusing(framing.clone(), *longest);
                frames(&mut *lines, framer, &send, &records_sent, &shared, &runtime)
            }),
            Cutting::Avro(id, max_record) => lines()
                .and_then(|mut lines| values(&mut *lines, *id, *max_record, &send, &records_sent, &shared, &runtime)),
            Cutting::Table(table) => table(object)
                .map_err(Stop::from)
                .and_then(|file| rows(&file, &store, &send, &records_sent, &shared, &runtime)),
        };
        shared.release();
        match cut {
            // The object is read again from its start once there is room, and the records already sent are skipped by
            // count. The read is pinned to the object's version or ETag. A store that gives neither cannot pin the
            // read, so an object that changed between the reads loses or repeats records. A table's file is not
            // pinned, since a table never changes a data file.
            Err(Stop::NoRoom { need }) => match shared.wait_for_room(need, &runtime) {
                Ok(()) => records_sent.restart(),
                Err(stop) => break Err(stop),
            },
            cut => break cut,
        }
    };
    shared.end_claim();
    match cut {
        Ok(()) => drop(send(Fetch::End)),
        Err(Stop::ReaderGone) => {}
        Err(stop @ (Stop::Unreadable(_) | Stop::NoRoom { .. })) => {
            tell(Err(stop.to_string()));
        }
    }
}

/// How many records a fetch has sent of its object, and how many of the next records it skips because an earlier read
/// from the start sent them.
#[derive(Default)]
struct Sent {
    sent: std::cell::Cell<usize>,
    skip: std::cell::Cell<usize>,
}

impl Sent {
    /// `records`, less those a read from the start already sent before.
    fn unsent(&self, records: Framed) -> Framed {
        match self.sent_before(records.len()) {
            0 => records,
            skip => records.without_first(skip),
        }
    }

    /// How many of the next `records` a read from the start already sent before.
    fn sent_before(&self, records: usize) -> usize {
        let skip = self.skip.get().min(records);
        self.skip.set(self.skip.get() - skip);
        skip
    }

    /// The object is read again from its start: every record sent so far is sent no more.
    fn restart(&self) {
        self.skip.set(self.sent.get());
    }
}

/// Frames `lines` into records with `framer`, sending each block's records as they are framed, and first taking what
/// they hold of what `shared` may hold. Err says why the object is unreadable: a record the framer refuses, one over the longest, or one the
/// object ends partway through.
fn frames(
    lines: &mut dyn BufRead,
    mut framer: Framer,
    send: &impl Fn(Fetch) -> Result<(), Stop>,
    sent: &Sent,
    shared: &Shared,
    runtime: &tokio::runtime::Runtime,
) -> Result<(), Stop> {
    loop {
        let ready = lines.fill_buf()?;
        let n = ready.len().min(READ_AHEAD);
        if n > 0 {
            shared.hold(framer.growth(n) as u64, runtime)?;
            framer.push(&ready[..n]);
            lines.consume(n);
        }
        // The records framed are a copy of what the framer holds, sent once the reader has room for them.
        shared.wait_for_reader()?;
        let copy = framer.held() as u64;
        shared.hold(copy, runtime)?;
        let mut records = Framed::default();
        let cut = match n {
            0 => framer.finish(&mut records),
            _ => framer.cut(&mut records).map(|()| 0),
        };
        let records = sent.unsent(records);
        shared.free(copy - records.payload_bytes() as u64);
        send_rows(records, send)?;
        unreadable(cut)?;
        if n == 0 {
            return Ok(());
        }
    }
}

/// Reads `lines` as an Avro container file, its values framed with `id` about [`READ_AHEAD`] bytes of them at a time,
/// in chunks that carry the file's schema, first taking what each block and its records hold of `shared`. A block
/// whose values outnumber its bytes makes the object unreadable if the surplus values, framed, would take more than
/// `max_record` bytes. An empty object sends nothing.
fn values(
    lines: &mut dyn BufRead,
    id: SchemaId,
    max_record: u64,
    send: &impl Fn(Fetch) -> Result<(), Stop>,
    sent: &Sent,
    shared: &Shared,
    runtime: &tokio::runtime::Runtime,
) -> Result<(), Stop> {
    if lines.fill_buf()?.is_empty() {
        return Ok(());
    }
    let container = Container::open(lines)?;
    // Each chunk carries the file's schema, so the schema is held only while the file's records are.
    let rows = |records: Framed| {
        let framed = records.payload_bytes();
        let out = sent.unsent(records);
        shared.free((framed - out.payload_bytes()) as u64);
        if out.is_empty() {
            return Ok(());
        }
        let size = out.payload_bytes();
        send(Fetch::Rows(
            out.into_chunk().written_with(id, container.schema.clone()),
            size,
        ))
    };
    let prefix = avro::prefix(id);
    while let Some(block) = container.block(lines, max_record, &|bytes| shared.hold(bytes, runtime))? {
        shared.free(block.gone);
        // A value may take no bytes, so a block's count alone can ask for any number of records. Each value beyond one a
        // byte frames to a header alone, and those must fit the longest record.
        let empty = block.count().saturating_sub(block.bytes()) as u64;
        if empty.saturating_mul(avro::HEADER as u64) > max_record {
            return Err(format!(
                "an Avro block of {} values in {} bytes, too many to frame within {max_record} bytes",
                block.count(),
                block.bytes()
            )
            .into());
        }
        // Bytes held for values not yet framed, taken READ_AHEAD at a time so one hold serves many.
        let mut ahead = 0;
        let mut records = Framed::default();
        container.values(&block, |value| {
            let size = (avro::HEADER + value.len()) as u64;
            if size > ahead {
                let more = size.max(READ_AHEAD as u64);
                shared.hold(more, runtime)?;
                ahead += more;
            }
            ahead -= size;
            records.push_parts(&[&prefix, value]);
            match records.payload_bytes() >= READ_AHEAD {
                true => rows(std::mem::take(&mut records)),
                false => Ok(()),
            }
        })?;
        rows(records)?;
        shared.free(ahead + block.held);
    }
    Ok(())
}

/// Reads `file` from `store`, sending its live rows as records of its fields, [`ROWS_PER_CHUNK`] at a time, and first
/// taking from `shared` the memory the read holds.
fn rows(
    file: &TableFile,
    store: &Arc<dyn ObjectStore>,
    send: &impl Fn(Fetch) -> Result<(), Stop>,
    sent: &Sent,
    shared: &Shared,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<(), Stop> {
    let objects = Objects {
        store: store.clone(),
        runtime: runtime.clone(),
        stall_after: GET_TIMEOUT,
        memory: shared.reading.clone(),
    };
    let mut held = 0;
    let hold = |bytes: usize| {
        match bytes.checked_sub(held) {
            Some(more) => shared.hold(more as u64, runtime)?,
            None => shared.free((held - bytes) as u64),
        }
        held = bytes;
        Ok(())
    };
    let reading = Reading {
        input: &file.input,
        schema: &file.schema,
        by: &file.by,
        rows_per_batch: ROWS_PER_CHUNK,
        any_timestamp: true,
        counted: None,
        kept: &file.kept,
    };
    reading.rows(&objects, hold, |batch| {
        let skip = sent.sent_before(batch.num_rows());
        if skip == batch.num_rows() {
            return Ok(());
        }
        let rows = batch.slice(skip, batch.num_rows() - skip);
        let columns = (file.columns.iter().zip(rows.columns()))
            .map(|(field, column)| arrow_values::values(field, column))
            .collect::<Result<Vec<_>, String>>()?;
        send(Fetch::Rows(chunk(&file.fields, columns), 0))
    })
}

/// Sends the records pushed to `out` as one chunk, if there are any.
fn send_rows(out: Framed, send: &impl Fn(Fetch) -> Result<(), Stop>) -> Result<(), Stop> {
    if out.is_empty() {
        return Ok(());
    }
    let size = out.payload_bytes();
    send(Fetch::Rows(out.into_chunk(), size))
}

/// The object at `path`, read at the version named and the ETag its head returned, decompressed as its first bytes
/// say, once `hold` has room for its decoder. `e_tag` is the ETag a read of it before returned, which a read again
/// must match, so a read again sees the same bytes; else it is set to the one this read returned.
fn open_object(
    store: Arc<dyn ObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
    path: Path,
    version: Option<String>,
    e_tag: &mut Option<String>,
    hold: impl Fn(u64) -> Result<(), Stop> + Send + 'static,
) -> Result<Box<dyn BufRead + Send>, Stop> {
    // One GET reads the first chunk, and the whole of an object no larger, with the size and version the ranges after
    // it need. Unranged, since a range of an empty object is refused, and some stores answer a range with all of it.
    let get = GetOptions {
        if_match: e_tag.clone(),
        version: version.clone(),
        ..GetOptions::default()
    };
    let first = async {
        let got = store.get_opts(&path, get).await?;
        let first = got.meta.size.min(CHUNK) as usize;
        let (meta, mut body, mut chunk) = (got.meta.clone(), got.into_stream(), Vec::with_capacity(first));
        // Only the first chunk is kept, so the buffer never grows past what the fetch holds room for.
        while chunk.len() < first
            && let Some(bytes) = body.next().await
        {
            let bytes = bytes?;
            chunk.extend_from_slice(&bytes[..bytes.len().min(first - chunk.len())]);
        }
        Ok::<_, object_store::Error>((meta, chunk))
    };
    let (meta, chunk) = runtime
        .block_on(within(GET_TIMEOUT, first))?
        .map_err(|e| e.to_string())?;
    e_tag.clone_from(&meta.e_tag);
    let mut raw = Ranges {
        store,
        runtime,
        path,
        e_tag: meta.e_tag,
        version,
        at: chunk.len() as u64,
        size: meta.size,
        chunk: chunk.into(),
        taken: 0,
    };
    skip_skippable(&mut raw)?;
    let magic = raw.fill_buf()?;
    hold(decoder_bytes(magic))?;
    Ok(if magic.starts_with(&[0x1f, 0x8b]) {
        Box::new(BufReader::new(crate::io::gzip::Inflating::new(
            raw,
            crate::io::gzip::Wrap::Gzip,
        )))
    } else if magic.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        Box::new(BufReader::new(zstd_frames(raw, hold)))
    } else if magic.starts_with(&[0x04, 0x22, 0x4d, 0x18]) || magic.starts_with(&[0x02, 0x21, 0x4c, 0x18]) {
        Box::new(BufReader::new(Lz4Frames(lz4_flex::frame::FrameDecoder::new(raw))))
    } else if magic.starts_with(b"\xff\x06\x00\x00sNaPpY") {
        Box::new(BufReader::new(snap::read::FrameDecoder::new(raw)))
    } else {
        Box::new(raw)
    })
}

/// Skips the skippable frames `raw` starts with, which lz4 and zstd share, so the object's decoder is picked by the
/// frame after them.
fn skip_skippable(raw: &mut impl BufRead) -> std::io::Result<()> {
    loop {
        match raw.fill_buf()? {
            [0x50..=0x5f, 0x2a, 0x4d, 0x18, ..] => {}
            _ => return Ok(()),
        }
        let mut header = [0; 8];
        raw.read_exact(&mut header)?;
        let len = u64::from(u32::from_le_bytes([header[4], header[5], header[6], header[7]]));
        if std::io::copy(&mut (&mut *raw).take(len), &mut std::io::sink())? < len {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
    }
}

/// What an object's fetch and its reader share.
struct Shared {
    waiting: Mutex<Waiting>,
    /// Told when the reader takes a chunk or is gone.
    taken: Condvar,
    /// Told when its object becomes the one read, or its reader is gone: a fetch waiting for room looks again.
    changed: tokio::sync::Notify,
    /// The fetch found [`QUEUED`] bytes waiting and waited for the reader to take some.
    stalled: AtomicBool,
    /// Whether its object is the one being read, which takes of `reading` rather than `ahead`.
    current: AtomicBool,
    /// The room the objects its source fetches ahead share.
    ahead: Arc<MemoryAccount>,
    /// What the object being read takes of the sources' bank, above its reserve.
    reading: Arc<MemoryAccount>,
}

struct Waiting {
    /// The bytes of records sent and not yet taken.
    bytes: u64,
    /// The reader is dropped, so nothing more is taken.
    gone: bool,
    /// What the fetch took while its object was fetched ahead: what it holds, and the records it sent and are not yet
    /// taken.
    ahead: MemoryGrant,
    /// What it took once its object was the one read.
    reading: GrowingGrant,
    /// The claim that holds the source's place in line for room past its reserve, from a read that got none until its
    /// object is read whole.
    claim: Option<Claim>,
}

impl Waiting {
    fn held(&self) -> u64 {
        (self.ahead.bytes() + self.reading.bytes()) as u64
    }

    /// Gives back `bytes` it holds, what it took ahead first, so the room ahead is free for the next fetch soonest.
    /// While the reader holds a claim, the bytes it gives back return to the claim, so a read again reaches the record
    /// that had no room with all the room the claim was granted.
    fn give(&mut self, bytes: u64) {
        let bytes = usize::try_from(bytes).expect("it gives back no more than it holds");
        let ahead = bytes.min(self.ahead.bytes());
        drop(self.ahead.split(ahead));
        let read = self.reading.split(bytes - ahead);
        match self.claim.as_mut() {
            Some(claim) => claim.keep(read),
            None => drop(read),
        }
    }
}

impl Shared {
    fn new(ahead: Arc<MemoryAccount>, reading: Arc<MemoryAccount>) -> Shared {
        Shared {
            waiting: Mutex::new(Waiting {
                bytes: 0,
                gone: false,
                ahead: ahead.grant(),
                reading: reading.growing_grant(),
                claim: None,
            }),
            taken: Condvar::default(),
            changed: tokio::sync::Notify::new(),
            stalled: AtomicBool::default(),
            current: AtomicBool::default(),
            ahead,
            reading,
        }
    }

    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock()
    }

    /// Takes `bytes` more, waiting on `runtime` until they fit: while its object is fetched ahead, in the room ahead;
    /// once it is the one read, of its reserve and what it may borrow from the sources' bank. Err once its reader is
    /// gone, or when the object being read needs more than its source could ever hold.
    fn hold(&self, bytes: u64, runtime: &tokio::runtime::Runtime) -> Result<(), Stop> {
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
        loop {
            // Enabled before it looks, so a change between the look and the wait still wakes it.
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            let mut freed = std::pin::pin!(self.reading.freed());
            freed.as_mut().enable();
            let current = self.current.load(Ordering::Relaxed);
            if current {
                // The object's one grant grows in place, under the lock its reader gives back through, taking what its
                // claim was granted first.
                {
                    let mut waiting = self.waiting();
                    if waiting.gone {
                        return Err(Stop::ReaderGone);
                    }
                    let Waiting { reading, claim, .. } = &mut *waiting;
                    match reading.try_grow_from(claim.as_mut(), bytes) {
                        Ok(()) => return Ok(()),
                        Err(Refused::TooLarge(e)) => return Err(Stop::from(e.to_string())),
                        // Past its reserve it never waits holding what it took (`memory_bank`, rule 5): it gives back
                        // all but the records it queued, which its reader takes meanwhile, and is read again.
                        Err(Refused::NoRoom { need }) if need > self.reading.reserve() => {
                            let besides = usize::try_from(waiting.held() - waiting.bytes).unwrap_or(usize::MAX);
                            return Err(Stop::NoRoom { need: besides + bytes });
                        }
                        Err(Refused::NoRoom { .. }) => {}
                    }
                }
                runtime.block_on(async {
                    tokio::select! {
                        () = freed.as_mut() => {}
                        () = changed.as_mut() => {}
                    }
                });
                continue;
            }
            if self.waiting().gone {
                return Err(Stop::ReaderGone);
            }
            // The room ahead is a bank of its own, which only fetches ahead take of, and the object being read gives
            // its room back as it reads: a fetch ahead waits for it holding what it took.
            let mut ahead_freed = std::pin::pin!(self.ahead.freed());
            ahead_freed.as_mut().enable();
            match self.ahead.try_take(bytes) {
                Ok(Some(grant)) => {
                    let mut waiting = self.waiting();
                    if waiting.gone {
                        return Err(Stop::ReaderGone);
                    }
                    waiting.ahead.join(grant);
                    return Ok(());
                }
                Ok(None) => runtime.block_on(async {
                    tokio::select! {
                        () = ahead_freed.as_mut() => {}
                        () = changed.as_mut() => {}
                    }
                }),
                // More than the room ahead: it waits to be the one read.
                Err(_) => runtime.block_on(changed),
            }
        }
    }

    /// Gives back `bytes` it held.
    fn free(&self, bytes: u64) {
        let mut waiting = self.waiting();
        // Once its reader is gone, everything it held is given back already.
        if !waiting.gone {
            waiting.give(bytes);
        }
    }

    /// Queues `bytes` of records it holds for the reader. Err once the reader is gone.
    fn queue(&self, bytes: u64) -> Result<(), Stop> {
        let mut waiting = self.waiting();
        if waiting.gone {
            return Err(Stop::ReaderGone);
        }
        waiting.bytes += bytes;
        Ok(())
    }

    /// Waits while [`QUEUED`] bytes of records wait for the reader. Err once it is gone.
    fn wait_for_reader(&self) -> Result<(), Stop> {
        let mut waiting = self.waiting();
        if waiting.bytes >= QUEUED {
            self.stalled.store(true, Ordering::Relaxed);
        }
        while waiting.bytes >= QUEUED && !waiting.gone {
            waiting = self.taken.wait(waiting);
        }
        match waiting.gone {
            true => Err(Stop::ReaderGone),
            false => Ok(()),
        }
    }

    /// Its object is the one being read now, so it takes of its reserve and the sources' bank.
    fn make_current(&self) {
        if !self.current.swap(true, Ordering::Relaxed) {
            self.changed.notify_waiters();
        }
    }

    /// The reader took `bytes` of records it sent.
    fn take_queued(&self, bytes: u64) {
        let mut waiting = self.waiting();
        waiting.bytes -= bytes;
        waiting.give(bytes);
        drop(waiting);
        self.taken.notify_one();
    }

    /// Its fetch has ended: what it held besides the records it queued is given back.
    fn release(&self) {
        let mut waiting = self.waiting();
        if waiting.gone {
            return;
        }
        let held = waiting.held() - waiting.bytes;
        waiting.give(held);
    }

    /// Waits in line for `need` bytes of room, holding only the records it queued, which its reader takes and gives
    /// back meanwhile. Err once the reader is gone, or when `need` could never fit.
    fn wait_for_room(&self, need: usize, runtime: &tokio::runtime::Runtime) -> Result<(), Stop> {
        let mut claim = self.waiting().claim.take().unwrap_or_else(|| self.reading.claim());
        loop {
            // Enabled before it looks, so a reader gone between the look and the wait still wakes it.
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            let mut waiting = self.waiting();
            if waiting.gone {
                return Err(Stop::ReaderGone);
            }
            drop(waiting);
            let waited = runtime.block_on(async {
                tokio::select! {
                    waited = claim.wait(need) => Some(waited),
                    () = changed.as_mut() => None,
                }
            });
            match waited {
                Some(Ok(())) => {
                    waiting = self.waiting();
                    waiting.claim = Some(claim);
                    return Ok(());
                }
                Some(Err(e)) => return Err(Stop::from(e.to_string())),
                None => {}
            }
        }
    }

    /// Its object is read whole, or no more: what its claim was granted and it did not take goes back.
    fn end_claim(&self) {
        self.waiting().claim = None;
    }

    /// Its reader is gone: everything it took is given back, what it queued dropped, and its fetch, should it wait for
    /// room or the reader, ends.
    fn forget(&self) {
        let mut waiting = self.waiting();
        waiting.gone = true;
        waiting.bytes = 0;
        waiting.ahead = self.ahead.grant();
        waiting.reading = self.reading.growing_grant();
        waiting.claim = None;
        drop(waiting);
        self.changed.notify_waiters();
        self.taken.notify_one();
    }
}

/// An object being fetched, and the message that named it.
struct Fetched {
    message: u64,
    object: ObjectRef,
    shared: Arc<Shared>,
}

impl Drop for Fetched {
    /// Lets a fetch waiting for room end.
    fn drop(&mut self) {
        self.shared.forget();
    }
}

/// What the decoder for a stream whose first bytes are `magic` holds. A frame whose header is cut short is taken at
/// its largest.
fn decoder_bytes(magic: &[u8]) -> u64 {
    if magic.starts_with(&[0x1f, 0x8b]) {
        GZIP_DECODER
    } else if magic.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        // The object's windows are held frame by frame (`ZstdFrames`).
        ZSTD_DECODER
    } else if magic.starts_with(&[0x04, 0x22, 0x4d, 0x18]) || magic.starts_with(&[0x02, 0x21, 0x4c, 0x18]) {
        // lz4_flex holds the compressed block it has read and the blocks it decodes into: for linked blocks, two decoded
        // blocks and the 64 KiB window they may refer to. A standard frame's blocks are at most 4 MiB, a legacy frame's
        // 8 MiB, and any frame may follow another, so what it holds is sized for 8 MiB blocks.
        2 * (8 << 20) + 64 * 1024 + 16 * 1024
    } else if magic.starts_with(b"\xff\x06\x00\x00sNaPpY") {
        SNAPPY_DECODER
    } else {
        0
    }
}

/// `raw`, zstd frames one after another, decoded one frame at a time. Before a frame that states a larger window than
/// any before it is decoded, that window is taken of `hold`.
pub(crate) fn zstd_frames<R: BufRead>(raw: R, hold: impl Fn(u64) -> Result<(), Stop>) -> impl Read {
    ZstdFrames {
        frame: Some(Frame::Between(raw)),
        header: Vec::new(),
        window: 0,
        hold,
    }
}

/// A zstd object, decoded one frame at a time. Before a frame that states a larger window than any before it is decoded,
/// room is held for that window.
struct ZstdFrames<R: BufRead, H> {
    frame: Option<Frame<R>>,
    /// The bytes taken from the object and not yet decoded: the next frame's header, which may span two ranges.
    header: Vec<u8>,
    /// The largest window held so far.
    window: u64,
    hold: H,
}

/// The most bytes a zstd frame's header takes: its magic number, descriptor, window, dictionary id and content size.
const ZSTD_HEADER: usize = 18;

enum Frame<R: BufRead> {
    Between(R),
    Within(zstd::stream::read::Decoder<'static, std::io::Chain<std::io::Cursor<Vec<u8>>, R>>),
}

impl<R: BufRead, H: Fn(u64) -> Result<(), Stop>> Read for ZstdFrames<R, H> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(frame) = self.frame.take() else {
                return Err(std::io::Error::other("its zstd decoder could not be made"));
            };
            match frame {
                Frame::Within(mut decoder) => {
                    let n = decoder.read(out);
                    if matches!(n, Ok(0)) && !out.is_empty() {
                        // A frame shorter than a header leaves the next frame's first bytes in `header`, taken and not yet decoded.
                        let (header, raw) = decoder.finish().into_inner();
                        let at = usize::try_from(header.position()).expect("within a header's bytes");
                        self.header = header.into_inner().split_off(at);
                        self.frame = Some(Frame::Between(raw));
                        continue;
                    }
                    self.frame = Some(Frame::Within(decoder));
                    return n;
                }
                Frame::Between(mut raw) => match self.begin(&mut raw) {
                    Ok(true) => {
                        let header = std::io::Cursor::new(std::mem::take(&mut self.header));
                        self.frame = Some(Frame::Within(
                            zstd::stream::read::Decoder::with_buffer(header.chain(raw))?.single_frame(),
                        ));
                    }
                    ended => {
                        self.frame = Some(Frame::Between(raw));
                        return ended.map(|_| 0);
                    }
                },
            }
        }
    }
}

impl<R: BufRead, H: Fn(u64) -> Result<(), Stop>> ZstdFrames<R, H> {
    /// Takes the next frame's header from `raw` and holds its window. False once the object has ended.
    fn begin(&mut self, raw: &mut R) -> std::io::Result<bool> {
        fill_header(raw, &mut self.header)?;
        if self.header.is_empty() {
            return Ok(false);
        }
        // A skippable frame states no window. A header that ends early is taken at the largest window the decoder
        // accepts, since the decoder refuses a larger one.
        let window = match self.header.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            true => zstd_window(&self.header[4..]).unwrap_or(ZSTD_WINDOW).min(ZSTD_WINDOW),
            false => 0,
        };
        if window > self.window {
            (self.hold)(window - self.window).map_err(std::io::Error::other)?;
            self.window = window;
        }
        Ok(true)
    }
}

/// Takes from `raw` into `header` until it holds a whole zstd frame header or the object ends.
fn fill_header(raw: &mut impl BufRead, header: &mut Vec<u8>) -> std::io::Result<()> {
    while header.len() < ZSTD_HEADER {
        let next = raw.fill_buf()?;
        if next.is_empty() {
            break;
        }
        let n = next.len().min(ZSTD_HEADER - header.len());
        header.extend_from_slice(&next[..n]);
        raw.consume(n);
    }
    Ok(())
}

/// An lz4 object of one or more frames, legacy and skippable frames among them. lz4_flex's decoder reports the end of the stream
/// at the end of each frame, and reads the next frame when asked again. At a skippable frame it fails, having read the
/// skippable frame's header, so what the decoder's reader holds next is that frame's data.
struct Lz4Frames<R: BufRead>(lz4_flex::frame::FrameDecoder<R>);

impl<R: BufRead> Read for Lz4Frames<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let n = match self.0.read(out) {
                Ok(n) => n,
                Err(e) => match e.get_ref().and_then(|e| e.downcast_ref::<lz4_flex::frame::Error>()) {
                    Some(&lz4_flex::frame::Error::SkippableFrame(len)) => {
                        let raw = self.0.get_mut();
                        if std::io::copy(&mut raw.take(u64::from(len)), &mut std::io::sink())? < u64::from(len) {
                            return Err(std::io::ErrorKind::UnexpectedEof.into());
                        }
                        continue;
                    }
                    _ => return Err(e),
                },
            };
            if n > 0 || out.is_empty() || self.0.get_mut().fill_buf()?.is_empty() {
                return Ok(n);
            }
        }
    }
}

/// The window a zstd frame states in `header`, its bytes after the magic number (RFC 8878, 3.1.1.1). A frame in one
/// segment needs a window as large as its content.
fn zstd_window(header: &[u8]) -> Option<u64> {
    let descriptor = *header.first()?;
    if descriptor & 0x20 == 0 {
        let window = *header.get(1)?;
        let base = 1u64 << (10 + (window >> 3));
        return Some(base + base / 8 * u64::from(window & 7));
    }
    let dictionary = [0, 1, 2, 4][usize::from(descriptor & 3)];
    let at = 1 + dictionary;
    let size = |n: usize| {
        header
            .get(at..at + n)
            .map(|b| b.iter().rev().fold(0u64, |v, &b| v << 8 | u64::from(b)))
    };
    match descriptor >> 6 {
        0 => size(1),
        1 => size(2).map(|v| v + 256),
        2 => size(4),
        _ => size(8),
    }
}

/// [`Read::read`] for a reader whose [`BufRead`] is its own.
fn read_buffered(from: &mut impl BufRead, out: &mut [u8]) -> std::io::Result<usize> {
    let ready = from.fill_buf()?;
    let n = ready.len().min(out.len());
    out[..n].copy_from_slice(&ready[..n]);
    from.consume(n);
    Ok(n)
}

/// What `call` answers, or why it gave none within `limit`.
pub(crate) async fn within<T>(limit: Duration, call: impl std::future::Future<Output = T>) -> Result<T, String> {
    let answer = tokio::time::timeout(limit, call).await;
    answer.map_err(|_| format!("no answer within {limit:?}"))
}

/// An object read one ranged GET at a time, each pinned to the version first seen: one replaced mid-read fails rather
/// than splicing two versions.
struct Ranges {
    store: Arc<dyn ObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
    path: Path,
    e_tag: Option<String>,
    version: Option<String>,
    /// Where the next GET starts.
    at: u64,
    size: u64,
    chunk: bytes::Bytes,
    taken: usize,
}

impl Read for Ranges {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        read_buffered(self, out)
    }
}

impl BufRead for Ranges {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if self.taken == self.chunk.len() && self.at < self.size {
            let options = GetOptions {
                if_match: self.e_tag.clone(),
                version: self.version.clone(),
                range: Some(GetRange::Bounded(self.at..(self.at + CHUNK).min(self.size))),
                ..GetOptions::default()
            };
            // The chunk read is let go first, so only one is held at a time.
            self.chunk = bytes::Bytes::new();
            let get = async { self.store.get_opts(&self.path, options).await?.bytes().await };
            let chunk = self
                .runtime
                .block_on(within(GET_TIMEOUT, get))
                .map_err(std::io::Error::other)?
                .map_err(std::io::Error::other)?;
            if chunk.is_empty() {
                return Err(std::io::Error::other("the object ended before its size"));
            }
            self.at += chunk.len() as u64;
            self.chunk = chunk;
            self.taken = 0;
        }
        Ok(&self.chunk[self.taken..])
    }

    fn consume(&mut self, amount: usize) {
        self.taken += amount;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// A polling receive asks until a pause says the source is closing, and answers what it has then.
    #[test]
    fn a_polling_receive_ends_when_a_pause_says_its_source_is_closing() {
        let asks = std::cell::Cell::new(0);
        let pauses = std::cell::Cell::new(0);
        let pause = |_| {
            pauses.set(pauses.get() + 1);
            pauses.get() == 2
        };
        let ask = || {
            asks.set(asks.get() + 1);
            Ok(Vec::new())
        };
        let answer = receive_polling(Duration::from_secs(3600), pause, ask).unwrap();
        assert!(answer.is_empty());
        assert_eq!((asks.get(), pauses.get()), (2, 2));
    }

    /// What one source's fetches hold: the room ahead and the account of the object being read.
    struct Accounts(Arc<MemoryAccount>, Arc<MemoryAccount>);

    impl Accounts {
        fn held(&self) -> u64 {
            (self.0.held() + self.1.held()) as u64
        }
    }

    /// Fetches of one source, whose object being read holds its reserve and nothing more, and the runtime they wait
    /// on.
    fn fetches() -> (Accounts, Arc<Shared>, Arc<Shared>, Arc<tokio::runtime::Runtime>) {
        let room = MemoryBank::new(ROOM as usize).open(0);
        let account = MemoryBank::new(0).open(reading(PAYLOAD_RESERVE) as usize);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        (
            Accounts(room.clone(), account.clone()),
            Arc::new(Shared::new(room.clone(), account.clone())),
            Arc::new(Shared::new(room, account)),
            Arc::new(runtime),
        )
    }

    /// Hands out `messages` once, and keeps each handle deleted.
    #[derive(Default)]
    struct Announced {
        messages: Mutex<Vec<Message>>,
        deleted: Mutex<Vec<String>>,
    }

    impl Queue for Announced {
        fn receive(&self, _: usize, _: Duration, _: Duration) -> Result<Vec<Message>, IoError> {
            Ok(std::mem::take(&mut *self.messages.lock()))
        }

        fn extend(&self, _: &[String], _: Duration) -> Vec<(String, String)> {
            Vec::new()
        }

        fn delete(&self, handles: &[String]) -> Vec<(String, String)> {
            self.deleted.lock().extend_from_slice(handles);
            Vec::new()
        }

        fn name(&self) -> &str {
            "table"
        }
    }

    /// A queue that extends a message only the third time it is asked, and stops its keeper the fourth.
    struct ExtendsThird(Mutex<(usize, Option<std::sync::mpsc::Sender<()>>)>);

    impl Queue for ExtendsThird {
        fn receive(&self, _: usize, _: Duration, _: Duration) -> Result<Vec<Message>, IoError> {
            Ok(Vec::new())
        }
        fn extend(&self, handles: &[String], _: Duration) -> Vec<(String, String)> {
            let mut calls = self.0.lock();
            calls.0 += 1;
            if calls.0 == 3 {
                return Vec::new();
            }
            if calls.0 == 4 {
                calls.1 = None;
            }
            handles.iter().map(|h| (h.clone(), "refused".to_string())).collect()
        }
        fn delete(&self, _: &[String]) -> Vec<(String, String)> {
            Vec::new()
        }
        fn name(&self) -> &str {
            "extends"
        }
    }

    #[test]
    fn messages_that_cannot_be_extended_are_logged_once_until_they_are() {
        let (stop, stopped) = std::sync::mpsc::channel();
        let queue = ExtendsThird(Mutex::new((0, Some(stop))));
        let held = Mutex::new(HashMap::from([(
            0,
            Held {
                handle: "m".to_string(),
                until: Instant::now(),
                open: 1,
                delete: Backoff::default(),
            },
        )]));
        assert_eq!(
            crate::logs::tried(|| keep(&queue, &held, Duration::from_millis(40), &stopped)),
            [("extend".to_string(), Some(1)), ("extend".to_string(), Some(1))]
        );
    }

    /// Rows `0..rows` of a table: `id`, the row, `body`, that number as text, padded to `width`, and `ids`, a list of
    /// it alone.
    fn table_rows(rows: i64, width: usize) -> RecordBatch {
        use arrow_array::types::Int64Type;
        let lists = (0..rows).map(|id| Some([Some(id)]));
        let bodies = (0..rows).map(|id| format!("{id:0width$}"));
        RecordBatch::try_new(
            table_schema(),
            vec![
                Arc::new(arrow_array::Int64Array::from_iter_values(0..rows)),
                Arc::new(arrow_array::StringArray::from_iter_values(bodies)),
                Arc::new(list_named(
                    arrow_array::ListArray::from_iter_primitive::<Int64Type, _, _>(lists),
                )),
            ],
        )
        .unwrap()
    }

    fn table_schema() -> Arc<ArrowSchema> {
        use arrow_schema::{DataType as Arrow, Field};
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", Arrow::Int64, true),
            Field::new("body", Arrow::Utf8, true),
            Field::new(
                "ids",
                Arrow::List(Arc::new(Field::new("element", Arrow::Int64, true))),
                true,
            ),
        ]))
    }

    /// `list` with its element named as Parquet names it.
    fn list_named(list: arrow_array::ListArray) -> arrow_array::ListArray {
        let element = Arc::new(arrow_schema::Field::new("element", arrow_schema::DataType::Int64, true));
        let (_, offsets, values, nulls) = list.into_parts();
        arrow_array::ListArray::new(element, offsets, values, nulls)
    }

    /// A store that holds `files`, each its key and its rows, the runtime it is read on, and how a table reads them:
    /// the rows whose `id` is 1 are deleted, and those whose `id` is 2 are not kept.
    fn table(files: &[(&str, RecordBatch)]) -> (Arc<dyn ObjectStore>, Arc<tokio::runtime::Runtime>, TableFiles) {
        use object_store::ObjectStoreExt;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = crate::io::objects::runtime().unwrap();
        let mut sizes = HashMap::new();
        for (key, rows) in files {
            let mut bytes = Vec::new();
            let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, rows.schema(), None).unwrap();
            writer.write(rows).unwrap();
            writer.close().unwrap();
            sizes.insert(key.to_string(), bytes.len() as u64);
            runtime.block_on(store.put(&Path::from(*key), bytes.into())).unwrap();
        }
        let table = move |object: &ObjectRef| {
            let size = *sizes.get(&object.key).ok_or("the table has no such file")?;
            Ok(TableFile {
                fields: Arc::from([
                    ("id".to_string(), DataType::I64),
                    ("body".to_string(), DataType::Str),
                    ("ids".to_string(), DataType::Array(Box::new(DataType::I64))),
                ]),
                columns: table_schema().fields().clone(),
                schema: table_schema(),
                by: By::Name {
                    initial: HashMap::new(),
                },
                input: Input {
                    path: Path::from(object.key.as_str()),
                    size,
                    deleted: [1].into_iter().collect(),
                    inherited: Vec::new(),
                },
                kept: Box::new(|batch| {
                    use arrow_array::cast::AsArray;
                    let ids = batch.column(0).as_primitive::<arrow_array::types::Int64Type>();
                    Ok(Some(ids.iter().map(|id| Some(id != Some(2))).collect()))
                }),
                _held: MemoryBank::new(0).open(0).grant(),
            })
        };
        (store, runtime, Arc::new(table))
    }

    fn lake_object(key: &str) -> ObjectRef {
        ObjectRef {
            bucket: "lake".to_string(),
            key: key.to_string(),
            version: None,
        }
    }

    /// A source of one [`table`] of `files` whose queue announces the objects `keys`, each in a message of its own, and
    /// the queue.
    fn table_source(files: &[(&str, RecordBatch)], keys: &[&str]) -> (ObjectSource, Arc<Announced>) {
        let messages: Vec<&[&str]> = keys.chunks(1).collect();
        source_of(table(files), &messages)
    }

    /// A source of `table` whose queue announces `messages`, each the keys of its objects and named by the first, and
    /// the queue.
    fn source_of(
        (store, runtime, table): (Arc<dyn ObjectStore>, Arc<tokio::runtime::Runtime>, TableFiles),
        messages: &[&[&str]],
    ) -> (ObjectSource, Arc<Announced>) {
        let queue = Arc::new(Announced::default());
        queue.messages.lock().extend(messages.iter().map(|keys| Message {
            handle: keys[0].to_string(),
            objects: Ok(keys.iter().map(|key| lake_object(key)).collect()),
        }));
        let source = ObjectSource::new(
            queue.clone(),
            Box::new(move |_| Ok(store.clone())),
            runtime,
            Contents::table(table),
            Duration::from_secs(3600),
            &MemoryBank::new(0),
            1 << 20,
        )
        .unwrap();
        (source, queue)
    }

    /// The `id` and `body` of `rows` records `source` hands over, committed as they come.
    fn read_table(source: &mut ObjectSource, rows: usize) -> Vec<(i64, String)> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut read = Vec::new();
        while read.len() < rows {
            assert!(Instant::now() < deadline, "{} of {rows} rows came", read.len());
            let batch = crate::fake::poll(source, 1000, 1 << 20, Duration::from_millis(50)).unwrap();
            for r in &batch.records {
                assert!(Arc::ptr_eq(&r.chunk, &batch.records[0].chunk), "a poll is of one chunk");
                let row = r.row as usize;
                let id = r.chunk.column(0).i64().unwrap().values[row];
                let ids = r.chunk.column(2).list().unwrap();
                let (from, to) = (ids.offsets[row] as usize, ids.offsets[row + 1] as usize);
                assert_eq!(ids.child.i64().unwrap().values[from..to], [id]);
                let body = r.chunk.column(1).var().unwrap().get(row).to_vec();
                read.push((id, String::from_utf8(body).unwrap()));
            }
            source.commit(&batch.ids).unwrap();
        }
        read
    }

    /// A blocked source of a table's files, as a Delta or an Iceberg source is, shows copies of the rows it keeps, and
    /// still hands over each.
    #[test]
    fn a_blocked_source_shows_the_rows_it_holds_and_keeps_them() {
        let (mut source, _queue) = table_source(&[("a.parquet", table_rows(6, 0))], &["a.parquet"]);
        assert!(source.held(10).is_empty(), "it has read nothing");
        let deadline = Instant::now() + Duration::from_secs(30);
        while crate::fake::poll(&mut source, 1, 1 << 20, Duration::from_millis(50))
            .unwrap()
            .is_empty()
        {
            assert!(Instant::now() < deadline, "no row came");
        }
        source.block().unwrap();
        let held = source.held(10);
        // Row 1 is deleted and row 2 not kept.
        let ids: Vec<i64> = (held.iter())
            .map(|r| r.chunk.column(0).i64().unwrap().values[r.row as usize])
            .collect();
        assert_eq!(ids, [3, 4, 5]);
        source.release().unwrap();
        let read = read_table(&mut source, 3);
        assert_eq!(read.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [3, 4, 5]);
    }

    #[test]
    fn a_tables_file_is_read_as_typed_records_and_its_message_deleted_once_they_commit() {
        let (mut source, queue) = table_source(&[("a.parquet", table_rows(3000, 0))], &["a.parquet"]);
        let deadline = Instant::now() + Duration::from_secs(30);
        let batch = loop {
            assert!(Instant::now() < deadline, "no row came");
            let batch = crate::fake::poll(&mut source, 1, 1 << 20, Duration::from_millis(50)).unwrap();
            if !batch.is_empty() {
                break batch;
            }
        };
        let first = &batch.records[0];
        assert_eq!(first.text("__source.key").as_deref(), Some("a.parquet"));
        assert_eq!(first.int("__source.offset"), Some(0));
        let read = read_table(&mut source, 2997);
        // Row 1 is deleted and row 2 not kept.
        let expected: Vec<(i64, String)> = (3..3000).map(|id| (id, id.to_string())).collect();
        assert_eq!(read, expected);
        std::thread::sleep(SETTLE);
        source.keep_membership(Duration::ZERO).unwrap();
        assert!(queue.deleted.lock().is_empty(), "its first record is not committed");
        source.commit(&batch.ids).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while queue.deleted.lock().is_empty() {
            assert!(Instant::now() < deadline, "the message was not deleted");
            source.keep_membership(Duration::from_millis(10)).unwrap();
        }
    }

    /// What `fetch` sends of `object`, each record's offset and its text in `column`, while another source holds all
    /// but `room` bytes of the bank until this fetch waits. The records are taken only once it waits. Also whether it
    /// was refused room partway, and so read the object again.
    fn fetched_with_room(
        store: &Arc<dyn ObjectStore>,
        runtime: &Arc<tokio::runtime::Runtime>,
        object: &ObjectRef,
        cutting: Cutting,
        column: usize,
        room: usize,
    ) -> (Vec<(i64, String)>, bool) {
        const BANK: usize = 64 << 20;
        /// How long nothing is sent before the fetch counts as waiting.
        const QUIET: Duration = Duration::from_millis(50);
        let bank = MemoryBank::new(BANK);
        let other = bank.open(0);
        let mut taken = other.grant();
        taken.resize(BANK - room).unwrap();
        let shared = Arc::new(Shared::new(MemoryBank::new(0).open(0), bank.open(0)));
        shared.make_current();
        let (tx, rx) = std::sync::mpsc::channel();
        let (mut records, mut untaken, mut refused) = (Vec::new(), 0, false);
        std::thread::scope(|threads| {
            let shared_by = shared.clone();
            threads.spawn(move || {
                fetch(
                    store.clone(),
                    runtime.clone(),
                    object,
                    cutting,
                    &|sent| tx.send(sent).is_ok(),
                    shared_by,
                )
            });
            loop {
                match rx.recv_timeout(QUIET) {
                    Ok(Ok(Fetch::Rows(chunk, size))) => {
                        untaken += size as u64;
                        for row in 0..chunk.len() {
                            let offset = chunk.source_column("__source.offset").unwrap().column.int_at(row);
                            let text = chunk.column(column).var().unwrap().get(row).to_vec();
                            records.push((offset.unwrap(), String::from_utf8(text).unwrap()));
                        }
                    }
                    Ok(Ok(Fetch::End)) => break,
                    Ok(Err(why)) => panic!("{why}"),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        // A fetch in line for room holds only the records it sent.
                        refused |= untaken > 0 && shared.waiting().held() == untaken;
                        shared.take_queued(std::mem::take(&mut untaken));
                        taken.resize(0).unwrap();
                    }
                    Err(e) => panic!("the fetch ended without a word: {e}"),
                }
            }
        });
        (records, refused)
    }

    /// Fetches `object`, whose records are the text of `ids`, with each of `rooms`: wherever a read is refused room, it
    /// reads again and sends each record once, the next offset on each.
    fn assert_each_is_sent_once(
        (store, runtime): (&Arc<dyn ObjectStore>, &Arc<tokio::runtime::Runtime>),
        object: &ObjectRef,
        (cutting, column): (&Cutting, usize),
        rooms: impl Iterator<Item = usize>,
        ids: impl Iterator<Item = i64>,
    ) {
        let all: Vec<(i64, String)> = (0..).zip(ids.map(|id| format!("{id:0500}"))).collect();
        let mut refusals = 0;
        for room in rooms {
            let (records, refused) = fetched_with_room(store, runtime, object, cutting.clone(), column, room);
            assert_eq!(records.len(), all.len(), "with {room} bytes of room");
            assert!(
                records == all,
                "other records than the object's with {room} bytes of room"
            );
            refusals += usize::from(refused);
        }
        assert!(refusals > 0, "no read was refused room partway");
    }

    /// A key whose text weighs on every record beside its payload, so room runs out as records are sent, too.
    fn heavy_key() -> String {
        "k".repeat(1000)
    }

    #[test]
    fn a_tables_file_refused_room_partway_sends_each_row_once() {
        let key = heavy_key();
        let (store, runtime, table) = table(&[(&key, table_rows(3000, 500))]);
        assert_each_is_sent_once(
            (&store, &runtime),
            &lake_object(&key),
            (&Cutting::Table(table), 1),
            (1 << 20..6 << 20).step_by(256 << 10),
            (0..3000).filter(|id| ![1, 2].contains(id)),
        );
    }

    #[test]
    fn an_object_of_lines_refused_room_partway_sends_each_line_once() {
        use object_store::ObjectStoreExt;
        let (key, (store, runtime, _)) = (heavy_key(), table(&[]));
        let lines: String = (0..3000).map(|id| format!("{id:0500}\n")).collect();
        runtime
            .block_on(store.put(&Path::from(key.as_str()), lines.into()))
            .unwrap();
        assert_each_is_sent_once(
            (&store, &runtime),
            &lake_object(&key),
            (&Cutting::Frames(Framing::Lines, 1 << 20), 0),
            (0..4 << 20).step_by(200 << 10).map(|more| CHUNK as usize + more),
            0..3000,
        );
    }

    #[test]
    fn a_tables_file_that_does_not_read_leaves_its_message_and_the_next_is_read() {
        let files = [("b.parquet", table_rows(4, 0))];
        let (mut source, queue) = table_source(&files, &["gone.parquet", "b.parquet"]);
        let read = read_table(&mut source, 2);
        assert_eq!(read, [(0, "0".to_string()), (3, "3".to_string())]);
        source.commit(&[]).unwrap();
        assert!(!queue.deleted.lock().contains(&"gone.parquet".to_string()));
        assert_eq!(source.unreadable, 1);
    }

    /// [`table`] of `files`. Calls `first` with a file's key before reading the file.
    fn table_after(
        files: &[(&str, RecordBatch)],
        first: impl Fn(&str) + Send + Sync + 'static,
    ) -> (Arc<dyn ObjectStore>, Arc<tokio::runtime::Runtime>, TableFiles) {
        let (store, runtime, table) = table(files);
        let after = move |object: &ObjectRef| {
            first(&object.key);
            table(object)
        };
        (store, runtime, Arc::new(after))
    }

    #[test]
    fn a_files_records_are_handed_out_while_the_one_before_it_has_none_ready() {
        let files = [("a.parquet", table_rows(4, 0)), ("b.parquet", table_rows(5, 0))];
        let (go, held) = std::sync::mpsc::channel::<()>();
        let held = Mutex::new(held);
        let table = table_after(&files, move |key| {
            if key == "a.parquet" {
                let _ = held.lock().recv();
            }
        });
        let (mut source, _) = source_of(table, &[&["a.parquet"], &["b.parquet"]]);
        let ids = |read: Vec<(i64, String)>| read.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
        assert_eq!(ids(read_table(&mut source, 3)), [0, 3, 4], "the second file's rows");
        let waited = crate::fake::poll(&mut source, 1, 1 << 20, SETTLE).unwrap();
        assert!(
            waited.is_empty(),
            "a poll ends at its deadline while every fetch still works"
        );
        go.send(()).unwrap();
        assert_eq!(ids(read_table(&mut source, 2)), [0, 3], "the first file's rows");
    }

    #[test]
    fn a_source_receives_again_while_every_fetch_still_works() {
        let (go, held) = std::sync::mpsc::channel::<()>();
        let held = Mutex::new(held);
        let table = table_after(&[("a.parquet", table_rows(4, 0))], move |_| {
            let _ = held.lock().recv();
        });
        let message: &[&str] = &["a.parquet"];
        let (mut source, queue) = source_of(table, &[message; 10]);
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut poll_until = |done: &dyn Fn(&ObjectSource) -> bool, what: &str| {
            while !done(&source) {
                assert!(Instant::now() < deadline, "{what}");
                let batch = crate::fake::poll(&mut source, 1, 1 << 20, Duration::from_millis(10)).unwrap();
                assert!(batch.is_empty(), "a fetch gave a record");
            }
        };
        poll_until(
            &|source| source.fetching.len() == AHEAD + 1,
            "it did not fetch all it may",
        );
        queue.messages.lock().push(Message {
            handle: "next".to_string(),
            objects: Ok(vec![lake_object("a.parquet")]),
        });
        poll_until(&|_| queue.messages.lock().is_empty(), "it did not receive again");
        drop(go);
    }

    #[test]
    fn an_unreadable_file_ends_every_fetch_of_its_message() {
        // More rows than a fetch queues, so `a.parquet` is still being fetched when the other file fails.
        let files = [("a.parquet", table_rows(20_000, 1000))];
        let (go, held) = std::sync::mpsc::channel::<()>();
        let held = Mutex::new(held);
        let table = table_after(&files, move |key| {
            if key == "gone.parquet" {
                let _ = held.lock().recv();
            }
        });
        let (mut source, queue) = source_of(table, &[&["a.parquet", "gone.parquet"]]);
        let deadline = Instant::now() + Duration::from_secs(30);
        let poll = |source: &mut ObjectSource| {
            assert!(Instant::now() < deadline, "the source never got there");
            let batch = crate::fake::poll(source, 1, 1 << 20, Duration::from_millis(50)).unwrap();
            source.commit(&batch.ids).unwrap();
        };
        while source.fetching.is_empty() {
            poll(&mut source);
        }
        let fetch = Arc::downgrade(&source.fetching[&0].shared);
        while source.fetching[&0].shared.waiting().bytes < QUEUED {
            assert!(
                Instant::now() < deadline,
                "the first file's fetch did not queue its fill"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        go.send(()).unwrap();
        while source.unreadable == 0 {
            poll(&mut source);
        }
        while fetch.strong_count() > 0 {
            poll(&mut source);
        }
        poll(&mut source);
        assert!(source.fetching.is_empty(), "a fetch of the message given up goes on");
        assert!(
            source.fetches.1.try_recv().is_err(),
            "what a fetch given up sent is kept"
        );
        assert_eq!(source.room.held(), 0, "what a fetch given up held is not given back");
        assert!(queue.deleted.lock().is_empty());
    }

    #[test]
    fn a_stopping_source_hands_out_the_files_it_started_and_no_other() {
        let keys: Vec<String> = (0..12).map(|i| format!("{i}.parquet")).collect();
        // More rows than a fetch queues, so the files started are still being fetched when the source stops.
        let files: Vec<(&str, RecordBatch)> = keys.iter().map(|k| (k.as_str(), table_rows(6000, 1000))).collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let (mut source, queue) = table_source(&files, &keys);
        let poll = |source: &mut ObjectSource| {
            let batch = crate::fake::poll(source, 1000, 1 << 20, Duration::from_millis(50)).unwrap();
            source.commit(&batch.ids).unwrap();
            batch.records.len()
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut read = 0;
        while read == 0 {
            assert!(Instant::now() < deadline, "no row came");
            read = poll(&mut source);
        }
        let started = source.fetching.len();
        assert!((1..keys.len()).contains(&started), "{started} files started");
        while source.stop_taking() {
            assert!(
                Instant::now() < deadline,
                "the files started were not read to their end"
            );
            read += poll(&mut source);
        }
        // Row 1 of each file is deleted and row 2 not kept.
        assert_eq!(read, started * 5998);
        assert_eq!(poll(&mut source), 0, "it starts no other file");
        drop(source);
        assert_eq!(queue.deleted.lock().len(), started, "only the files read are finished");
    }

    #[test]
    fn a_fetch_that_panics_leaves_its_message_and_the_next_is_read() {
        let table = table_after(&[("b.parquet", table_rows(4, 0))], |key| {
            assert_ne!(key, "bad.parquet", "a fetch panics");
        });
        let (mut source, queue) = source_of(table, &[&["bad.parquet"], &["b.parquet"]]);
        assert_eq!(read_table(&mut source, 2).len(), 2);
        let deadline = Instant::now() + Duration::from_secs(30);
        while source.unreadable == 0 {
            assert!(Instant::now() < deadline, "the file was not given up");
            crate::fake::poll(&mut source, 1000, 1 << 20, Duration::from_millis(50)).unwrap();
        }
        assert!(!queue.deleted.lock().contains(&"bad.parquet".to_string()));
    }

    /// How long a fetch is given to show it does not wait, or that it does.
    const SETTLE: Duration = Duration::from_millis(200);

    #[test]
    fn a_fetch_ahead_waits_for_room_until_its_object_is_read() {
        let (accounts, first, second, runtime) = fetches();
        first.hold(ROOM - CHUNK, &runtime).unwrap();
        let waiter = {
            let (second, runtime) = (second.clone(), runtime.clone());
            std::thread::spawn(move || second.hold(2 * CHUNK, &runtime))
        };
        std::thread::sleep(SETTLE);
        assert!(!waiter.is_finished(), "a fetch ahead took more than the room");
        second.make_current();
        waiter.join().unwrap().unwrap();
        assert_eq!(accounts.held(), ROOM + CHUNK, "the object read holds above the room");
        first.release();
        second.release();
        assert_eq!(accounts.held(), 0);
    }

    #[test]
    fn a_fetch_ahead_waiting_for_room_ends_once_its_reader_is_gone() {
        let (accounts, first, second, runtime) = fetches();
        first.hold(ROOM, &runtime).unwrap();
        first.waiting().bytes += ROOM;
        let waiter = {
            let (second, runtime) = (second.clone(), runtime.clone());
            std::thread::spawn(move || second.hold(1, &runtime))
        };
        std::thread::sleep(SETTLE);
        second.forget();
        assert_eq!(waiter.join().unwrap(), Err(Stop::ReaderGone));
        first.release();
        assert_eq!(accounts.held(), ROOM, "records queued are held until taken");
        first.forget();
        assert_eq!(accounts.held(), 0, "what a reader never took is given back with it");
    }

    /// Two sources each reading an object past its reserve: the one refused room waits for none holding what it took.
    /// It stops, gives back all but the records it queued, and waits in line for what it needs to read again.
    #[test]
    fn an_object_read_refused_room_past_its_reserve_waits_in_line_holding_nothing() {
        const RESERVE: usize = 10;
        let bank = MemoryBank::new(2 * RESERVE + 100);
        let room = MemoryBank::new(0).open(0);
        let (a, b) = (bank.open(RESERVE), bank.open(RESERVE));
        let first = Arc::new(Shared::new(room.clone(), a));
        let second = Arc::new(Shared::new(room, b));
        let runtime = Arc::new(tokio::runtime::Builder::new_current_thread().build().unwrap());
        first.make_current();
        second.make_current();
        first.hold(RESERVE as u64 + 50, &runtime).unwrap();
        second.hold(RESERVE as u64 + 50, &runtime).unwrap();
        assert_eq!(
            second.hold(1, &runtime),
            Err(Stop::NoRoom { need: RESERVE + 51 }),
            "past its half of the bank"
        );
        second.release();
        first.hold(40, &runtime).unwrap();
        assert_eq!(bank.borrowed(), 90, "the second gave back all it took");
        let waiter = {
            let (second, runtime) = (second.clone(), runtime.clone());
            std::thread::spawn(move || second.wait_for_room(RESERVE + 51, &runtime))
        };
        std::thread::sleep(SETTLE);
        assert!(!waiter.is_finished(), "the first holds all but 10 of the bank");
        assert_eq!(bank.borrowed(), 90, "the second waits holding nothing");
        first.release();
        waiter.join().unwrap().unwrap();
        second.hold(RESERVE as u64 + 51, &runtime).unwrap();
        assert_eq!(bank.borrowed(), 51, "it read into the room its claim was granted");
        second.end_claim();
        second.release();
        assert_eq!(bank.borrowed(), 0);
    }

    /// While a read again skips the records it already sent, the bytes it takes and gives back return to its claim, so
    /// the read gets past the record that had no room, even while another source borrows.
    #[test]
    fn a_read_again_keeps_its_claims_room_while_it_skips() {
        const RESERVE: usize = 10;
        let bank = MemoryBank::new(2 * RESERVE + 100);
        let room = MemoryBank::new(0).open(0);
        let (a, b) = (bank.open(RESERVE), bank.open(RESERVE));
        let first = Arc::new(Shared::new(room.clone(), a));
        let second = Arc::new(Shared::new(room, b));
        let runtime = Arc::new(tokio::runtime::Builder::new_current_thread().build().unwrap());
        first.make_current();
        second.make_current();
        second.wait_for_room(RESERVE + 51, &runtime).unwrap();
        second.hold(30, &runtime).unwrap();
        second.free(30);
        first.hold(RESERVE as u64 + 40, &runtime).unwrap();
        assert_eq!(
            second.hold(RESERVE as u64 + 51, &runtime),
            Ok(()),
            "the claim still holds all it was granted"
        );
        second.end_claim();
        second.release();
        first.release();
        assert_eq!(bank.borrowed(), 0);
    }

    /// An object read again from its start sends none of the records it sent before.
    #[test]
    fn a_read_again_sends_none_of_the_records_sent_before() {
        let framed = |lines: &[&str]| Framed::of(|f| lines.iter().for_each(|l| f.push(l.as_bytes())));
        let sent = Sent::default();
        assert_eq!(sent.unsent(framed(&["a", "b"])).strings(), ["a", "b"]);
        sent.sent.set(2);
        sent.restart();
        assert!(sent.unsent(framed(&["a"])).is_empty(), "sent before");
        assert_eq!(
            sent.unsent(framed(&["b", "c"])).strings(),
            ["c"],
            "b was sent before, c was not"
        );
        sent.sent.set(3);
        sent.restart();
        assert!(
            sent.unsent(framed(&["a", "b", "c"])).is_empty(),
            "all three were sent before"
        );
        assert_eq!(sent.unsent(framed(&["d"])).strings(), ["d"]);
    }

    #[test]
    fn a_fetch_that_could_never_hold_what_it_needs_ends() {
        let (accounts, first, _, runtime) = fetches();
        first.make_current();
        first.hold(reading(PAYLOAD_RESERVE), &runtime).unwrap();
        assert!(first.hold(ROOM + 1, &runtime).is_err(), "it would wait forever");
        first.forget();
        assert_eq!(accounts.held(), 0);
    }

    #[test]
    fn a_fetch_whose_reader_went_while_it_framed_gives_back_nothing_twice() {
        let (accounts, first, _, runtime) = fetches();
        first.hold(CHUNK, &runtime).unwrap();
        first.forget();
        first.free(CHUNK);
        assert_eq!(first.queue(1), Err(Stop::ReaderGone));
        first.release();
        assert_eq!(accounts.held(), 0);
    }

    #[test]
    fn what_the_reader_takes_makes_room_for_a_fetch_ahead() {
        let (accounts, first, second, runtime) = fetches();
        first.hold(ROOM, &runtime).unwrap();
        first.waiting().bytes += ROOM;
        let waiter = {
            let (second, runtime) = (second.clone(), runtime.clone());
            std::thread::spawn(move || second.hold(CHUNK, &runtime))
        };
        std::thread::sleep(SETTLE);
        assert!(!waiter.is_finished(), "a fetch ahead took more than the room");
        first.take_queued(CHUNK);
        waiter.join().unwrap().unwrap();
        assert_eq!(accounts.held(), ROOM);
    }

    #[test]
    fn a_zstd_frame_states_its_window() {
        let data = vec![7u8; 1 << 16];
        let mut stream = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        stream.window_log(20).unwrap();
        stream.write_all(&data).unwrap();
        let streamed = stream.finish().unwrap();
        assert_eq!(zstd_window(&streamed[4..]), Some(1 << 20));
        // As `objects_too_large_to_decode_ahead_are_read_in_turn` writes its objects: a window larger than the room.
        let mut stream = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        stream.window_log(27).unwrap();
        stream.write_all(b"0.zst\n").unwrap();
        let tiny = stream.finish().unwrap();
        assert!(zstd_window(&tiny[4..]).unwrap() > ROOM);
        // One segment, its size known before: the window is the content.
        let whole = zstd::bulk::compress(&data, 3).unwrap();
        assert_eq!(zstd_window(&whole[4..]), Some(1 << 16));
    }

    /// Before each frame is decoded, its window is held, as far as it exceeds the largest held for the frames before it.
    #[test]
    fn a_later_zstd_frame_with_a_larger_window_is_held_for() {
        let frame = |window_log, data: &[u8]| {
            let mut stream = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
            stream.window_log(window_log).unwrap();
            stream.write_all(data).unwrap();
            stream.finish().unwrap()
        };
        let mut skippable = vec![0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0];
        skippable.extend_from_slice(b"pad");
        let object = [
            frame(20, b"first\n"),
            skippable,
            frame(22, b"second\n"),
            frame(21, b"third\n"),
        ]
        .concat();
        // What reading `raw` holds, and what it decodes.
        fn read(raw: impl BufRead) -> (Vec<u64>, String) {
            let held = Arc::new(Mutex::new(Vec::new()));
            let mut frames = ZstdFrames {
                frame: Some(Frame::Between(raw)),
                header: Vec::new(),
                window: 0,
                hold: {
                    let held = held.clone();
                    move |bytes| {
                        held.lock().push(bytes);
                        Ok(())
                    }
                },
            };
            let mut out = String::new();
            frames.read_to_string(&mut out).unwrap();
            let held = held.lock().clone();
            (held, out)
        }
        let whole = (
            vec![1 << 20, (1 << 22) - (1 << 20)],
            "first\nsecond\nthird\n".to_string(),
        );
        assert_eq!(read(&object[..]), whole);
        // Each header split across reads, as the end of one range and the start of the next split it.
        assert_eq!(read(BufReader::with_capacity(3, &object[..])), whole);
    }

    /// Every frame of an lz4 object is read, not only the first.
    #[test]
    fn an_lz4_object_of_several_frames_reads_whole() {
        let frame = |text: &[u8]| {
            let mut lz4 = lz4_flex::frame::FrameEncoder::new(Vec::new());
            lz4.write_all(text).unwrap();
            lz4.finish().unwrap()
        };
        let object = [frame(b"first\n"), frame(b"second\n")].concat();
        let mut out = String::new();
        BufReader::new(Lz4Frames(lz4_flex::frame::FrameDecoder::new(&object[..])))
            .read_to_string(&mut out)
            .unwrap();
        assert_eq!(out, "first\nsecond\n");
    }

    #[test]
    fn an_lz4_objects_skippable_frames_are_skipped() {
        let frame = |text: &[u8]| {
            let mut lz4 = lz4_flex::frame::FrameEncoder::new(Vec::new());
            lz4.write_all(text).unwrap();
            lz4.finish().unwrap()
        };
        // A skippable frame: a magic number from 0x184D2A50 to 0x184D2A5F, the length of its data, and the data.
        let skippable =
            |magic: u32, data: &[u8]| [&magic.to_le_bytes()[..], &(data.len() as u32).to_le_bytes(), data].concat();
        let object = [
            skippable(0x184D_2A50, b"ignored"),
            frame(b"first\n"),
            skippable(0x184D_2A5F, &[0; 70_000]),
            frame(b"second\n"),
            skippable(0x184D_2A55, b""),
        ]
        .concat();
        for capacity in [3, 8192] {
            let mut out = String::new();
            let raw = BufReader::with_capacity(capacity, &object[..]);
            BufReader::new(Lz4Frames(lz4_flex::frame::FrameDecoder::new(raw)))
                .read_to_string(&mut out)
                .unwrap();
            assert_eq!(out, "first\nsecond\n");
        }
        // An object that ends inside a skippable frame's data ends early.
        let cut = skippable(0x184D_2A50, b"longer");
        let mut out = Vec::new();
        let read = Lz4Frames(lz4_flex::frame::FrameDecoder::new(&cut[..cut.len() - 2])).read_to_end(&mut out);
        assert_eq!(read.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn each_decoder_holds_no_more_than_said() {
        let data: Vec<u8> = (0..8u32 << 20).map(|i| (i % 251) as u8 ^ (i >> 13) as u8).collect();
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
        gzip.write_all(&data).unwrap();
        let gzip = gzip.finish().unwrap();
        let mut snappy = snap::write::FrameEncoder::new(Vec::new());
        snappy.write_all(&data).unwrap();
        let snappy = snappy.into_inner().unwrap();
        let lz4 = |block| {
            let info = lz4_flex::frame::FrameInfo::new().block_size(block);
            let mut lz4 = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
            lz4.write_all(&data).unwrap();
            lz4.finish().unwrap()
        };
        let large = lz4(lz4_flex::frame::BlockSize::Max4MB);
        // A frame of 4 MiB blocks, then a legacy frame: its magic number, then each block of up to 8 MiB, preceded by its
        // compressed length.
        let block = lz4_flex::block::compress(&data);
        let legacy = [
            &0x184C_2102_u32.to_le_bytes()[..],
            &u32::try_from(block.len()).unwrap().to_le_bytes(),
            &block,
        ];
        let both = [&large[..], &legacy.concat()].concat();
        let mut read = Vec::new();
        Lz4Frames(lz4_flex::frame::FrameDecoder::new(&both[..]))
            .read_to_end(&mut read)
            .unwrap();
        assert!(read == [&data[..], &data].concat(), "both frames read whole");

        /// Opens a decoder over an object.
        type Open = fn(&'static [u8]) -> Box<dyn BufRead>;
        let lz4_frames: Open = |o| Box::new(BufReader::new(Lz4Frames(lz4_flex::frame::FrameDecoder::new(o))));
        let decoders: [(&[u8], Open); 3] = [
            (&gzip, |o| {
                Box::new(BufReader::new(crate::io::gzip::Inflating::new(
                    o,
                    crate::io::gzip::Wrap::Gzip,
                )))
            }),
            (&snappy, |o| Box::new(BufReader::new(snap::read::FrameDecoder::new(o)))),
            (&both, lz4_frames),
        ];
        for (object, open) in decoders {
            let said = decoder_bytes(object) as usize;
            let object: &'static [u8] = Box::leak(object.to_vec().into_boxed_slice());
            let before = crate::core::buffer::allocated_bytes();
            let mut decoder = open(object);
            let mut most = 0;
            loop {
                let n = decoder.fill_buf().unwrap().len();
                if n == 0 {
                    break;
                }
                decoder.consume(n);
                most = most.max(crate::core::buffer::allocated_bytes().saturating_sub(before));
            }
            assert!(
                (said / 2..=said).contains(&most),
                "a decoder held {most} bytes, said {said}"
            );
        }
    }

    /// An Avro container file of `schema`, uncompressed, of one block of `count` values in `data`.
    fn avro_file(schema: &str, count: u64, data: &[u8]) -> Vec<u8> {
        avro_file_of("null", schema, count, data)
    }

    /// An Avro container file with `schema` and one block of `count` values, whose `data` is already compressed with
    /// `codec`.
    fn avro_file_of(codec: &str, schema: &str, count: u64, data: &[u8]) -> Vec<u8> {
        /// An Avro long, positive: zig-zag, then base-128 varint.
        fn long(out: &mut Vec<u8>, n: u64) {
            let mut z = n << 1;
            while z >= 0x80 {
                out.push(z as u8 | 0x80);
                z >>= 7;
            }
            out.push(z as u8);
        }
        let sync = [9; 16];
        let mut file = crate::io::avro::container::header(schema, codec, &[], &sync);
        long(&mut file, count);
        long(&mut file, data.len() as u64);
        file.extend_from_slice(data);
        file.extend_from_slice(&sync);
        file
    }

    /// The size of each batch `values` sends of `file`, each taken off the queue as soon as it is sent. Err says why the
    /// file is unreadable. Asserts that every batch sent is held, and that nothing is held once the fetch ends.
    fn avro_values(file: &[u8]) -> Result<Vec<u64>, String> {
        let (accounts, shared, _, runtime) = fetches();
        shared.make_current();
        let sizes = std::cell::RefCell::new(Vec::new());
        let send = |fetch: Fetch| {
            if let Fetch::Rows(_, size) = fetch {
                shared.waiting().bytes += size as u64;
                assert!(
                    accounts.held() >= size as u64,
                    "a batch of {size} bytes was sent unheld"
                );
                shared.take_queued(size as u64);
                sizes.borrow_mut().push(size as u64);
            }
            Ok(())
        };
        let read = values(
            &mut &file[..],
            SchemaId::new(1),
            PAYLOAD_RESERVE,
            &send,
            &Sent::default(),
            &shared,
            &runtime,
        );
        shared.release();
        assert_eq!(accounts.held(), 0, "what it held is given back");
        read.map(|()| sizes.into_inner()).map_err(|e| e.to_string())
    }

    #[test]
    fn avro_values_are_sent_held_a_bounded_batch_at_a_time() {
        // A long of 0 is one byte, framed six.
        let file = avro_file(r#""long""#, 100_000, &[0; 100_000]);
        let sizes = avro_values(&file).unwrap();
        assert_eq!(sizes.iter().sum::<u64>(), 600_000);
        assert!(sizes.iter().all(|&s| s < READ_AHEAD as u64 + 6), "{sizes:?}");
    }

    #[test]
    fn an_avro_block_of_too_many_values_that_take_no_bytes_is_unreadable() {
        // A null takes no bytes, so a block of no bytes may count any number of them.
        let file = avro_file(r#""null""#, 1 << 60, &[]);
        assert!(avro_values(&file).unwrap_err().contains("values in 0 bytes"));
    }

    /// How long a fetch is given to reach a hold it must wait on.
    const REACH: Duration = Duration::from_secs(10);

    /// What a fetch of `file`, framed as `cutting` says, sent before its reader went while it waited for a zstd window
    /// there is no room for, once it held more than `before`. Asserts that it waited, and that everything it held is
    /// given back.
    fn sent_once_the_reader_goes(file: Vec<u8>, cutting: Cutting, before: u64) -> Vec<Result<Fetch, String>> {
        let (accounts, first, second, runtime) = fetches();
        // Room for the chunk, a block and the decoder, not for a 32 MiB window.
        first.hold(ROOM - 2 * CHUNK, &runtime).unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("object");
        runtime
            .block_on(object_store::ObjectStoreExt::put(&*store, &path, file.into()))
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let fetching = {
            let (second, runtime) = (second.clone(), runtime.clone());
            let object = ObjectRef {
                bucket: "bucket".into(),
                key: "object".into(),
                version: None,
            };
            std::thread::spawn(move || fetch(store, runtime, &object, cutting, &|sent| tx.send(sent).is_ok(), second))
        };
        let deadline = Instant::now() + REACH;
        while second.waiting().held() <= before {
            assert!(Instant::now() < deadline, "the fetch never reached the window");
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(SETTLE);
        assert!(!fetching.is_finished(), "the fetch took a window there is no room for");
        second.forget();
        fetching.join().unwrap();
        first.release();
        assert_eq!(accounts.held(), 0);
        rx.try_iter().collect()
    }

    /// `data` compressed as one zstd frame that states a 32 MiB window.
    fn zstd_with_a_large_window(data: &[u8]) -> Vec<u8> {
        let mut frame = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        frame.window_log(25).unwrap();
        frame.write_all(data).unwrap();
        frame.finish().unwrap()
    }

    #[test]
    fn an_avro_fetch_whose_reader_goes_while_it_waits_for_a_zstd_window_ends_without_an_error() {
        let block = zstd_with_a_large_window(&[0; 1000]);
        let file = avro_file_of("zstandard", r#""long""#, 1000, &block);
        let sent = sent_once_the_reader_goes(
            file,
            Cutting::Avro(SchemaId::new(1), PAYLOAD_RESERVE),
            CHUNK + ZSTD_DECODER,
        );
        // The fetch sends nothing: no error, and no end.
        assert!(
            sent.is_empty(),
            "a fetch whose reader had gone sent {:?}",
            sent.iter().map(|f| f.as_ref().map(|_| ())).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_zstd_object_whose_reader_goes_while_it_waits_for_its_window_ends_without_an_error() {
        let file = zstd_with_a_large_window(b"a\nb\n");
        let sent = sent_once_the_reader_goes(file, Cutting::Frames(Framing::Lines, 1024), CHUNK);
        assert!(
            sent.is_empty(),
            "a fetch whose reader had gone sent {:?}",
            sent.iter().map(|f| f.as_ref().map(|_| ())).collect::<Vec<_>>()
        );
    }
}
