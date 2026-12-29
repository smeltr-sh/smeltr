//! `Source` and `Destination`: the boundary the runtime is built against (design doc, Runtime stages: Source,
//! Destination). `kafka`, `logs`, `http` (with `elastic`, `splunk` and `http_post` its protocols) and
//! `objects` (on the file destination, `files`) are the live implementations; `fake` serves every test that needs no
//! broker.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use self::parquet::Columns;
pub use self::settings::RecordOf;
use crate::core::FoldHashMap;
use crate::core::buffer::allocated;
use crate::core::column::DataType;
use crate::core::id::DestId;
use crate::plan::config::{OtherKeys, Payload};
use std::sync::Arc;
use std::time::Duration;

pub mod api;
mod app_sign_in;
mod arn;
mod arrow_values;
pub mod avro;
mod batch_wait;
mod chunk;
pub(crate) use chunk::{ChunkRows, SourceColumn, gather_source, own_rows};
pub use chunk::{Meta, RecordChunk, RecordChunkBuilder, SourceRecord};
pub(crate) mod client_credentials;
mod columns;
pub(crate) mod compact;
pub(crate) use columns::str_column;
pub use columns::{DecodedBatch, Noted};
pub mod connections;
mod csv;
pub mod delta;
pub(crate) mod discovery;
pub mod elastic;
pub mod elastic_mapping;
pub mod elastic_nodes;
mod elastic_receiver;
pub(crate) mod elastic_templates;
pub(crate) mod entra;
pub mod files;
pub mod forms;
pub mod framing;
mod gzip;
pub(crate) mod hec;
pub mod http;
mod http_api;
pub mod http_post;
pub mod iceberg;
pub mod kafka;
pub(crate) mod ledger;
pub mod line_breaker;
pub mod lines;
pub mod listing;
pub mod logs;
pub mod mysql;
mod oauth;
pub mod object_source;
pub mod objects;
mod okta;
pub(crate) mod other_keys;
pub mod otlp;
mod pacer;
pub mod parquet;
mod parquet_variant;
pub mod pending;
pub mod pipelined;
pub mod postgres;
pub mod prometheus;
pub mod pubsub;
pub mod raw;
mod reads;
pub mod receiver;
pub mod remote_write;
pub(crate) mod roles_anywhere;
pub mod s2s;
mod s2s_receiver;
pub mod secrets;
pub mod senders;
pub mod settings;
pub mod sftp;
pub(crate) mod sketch;
mod socket_receiver;
pub(crate) mod sort;
pub mod splunk;
pub mod sql;
pub mod sql_connection;
pub mod sql_source;
pub mod sqs;
pub mod storage_queue;
mod stored;
pub mod table;
pub(crate) mod table_source;
pub mod trust;
pub mod values;
mod vended;
pub(crate) mod writers;

pub use stored::{Cells, RecordObject, SourceFields, raw_object, unclaimed_of, value_at};

/// The largest payload every worker takes from one source: what a source's reserve is sized to hold whatever the
/// others hold. A larger payload borrows the rest from the sources' memory bank.
pub const PAYLOAD_RESERVE: u64 = 64 * 1024 * 1024;

/// Builds a source or a destination, each time it is opened.
pub type Opener<T> = Box<dyn FnMut() -> Result<Box<T>, IoError> + Send>;

/// Opens `source` as a live source. `secrets` is what this worker can obtain a credential from; one it cannot is an
/// error here, never a connection that silently fails to authenticate. A metrics source labels its subjects by the
/// names in `subjects`. A receiver borrows above its reserve from `sources`, the bank the deployment's sources share. A
/// source that keeps a ledger, and a receiver whose buffers survive a restart, keep it under `state`, a folder on the
/// worker's disk.
pub fn build_source(
    source: &crate::io::settings::SourceConfig,
    registry: &std::sync::Arc<crate::metrics::Metrics>,
    subjects: &std::sync::Arc<crate::metrics::Subjects>,
    secrets: &crate::io::secrets::HeldSecrets,
    sources: &std::sync::Arc<crate::memory_bank::MemoryBank>,
    state: &std::path::Path,
) -> Result<Box<dyn Source>, IoError> {
    use crate::io::settings::SourceKind;
    let ledgers = &state.join(ledger::FOLDER);
    let tls = source.tls.as_ref();
    match &source.kind {
        SourceKind::Kafka(cfg) => Ok(Box::new(kafka::KafkaSource::new(cfg, tls, secrets)?)),
        SourceKind::Metrics(cfg) => Ok(Box::new(
            crate::metrics::MetricsSource::new(registry.clone(), *cfg).with_subjects(subjects.clone()),
        )),
        SourceKind::Logs(cfg) => Ok(Box::new(logs::LogsSource::new(*cfg))),
        SourceKind::Objects(cfg) => object_source::open(cfg, tls, secrets, sources, ledgers),
        SourceKind::Api(cfg) => api::open(cfg, tls, secrets, sources),
        SourceKind::Receiver(cfg) => {
            let saved = receiver::Saved::new(state, &source.name);
            receiver::open(cfg, tls, secrets, sources, saved)
        }
        SourceKind::Delta(cfg) => table_source::open::<delta::source::DeltaLog>(cfg, tls, secrets, sources, ledgers),
        SourceKind::Iceberg(cfg) => {
            table_source::open::<iceberg::source::IcebergLog>(cfg, tls, secrets, sources, ledgers)
        }
        SourceKind::Sql(cfg) => match &cfg.database {
            crate::io::settings::SqlDatabase::Postgres(connection) => Ok(Box::new(sql_source::SqlSource::new(
                postgres::PostgresDriver::new(connection.clone(), tls, secrets)?,
                cfg.source.clone(),
                sources,
                ledgers,
            ))),
            crate::io::settings::SqlDatabase::MySql(connection) => Ok(Box::new(sql_source::SqlSource::new(
                mysql::MySqlDriver::new(connection.clone(), tls, secrets)?,
                cfg.source.clone(),
                sources,
                ledgers,
            ))),
        },
        SourceKind::Refused => unreachable!("`check_refused` fails first"),
    }
}

/// Fails the opening of a source or destination whose configuration has the errors `refused`.
pub(crate) fn check_refused(refused: &std::collections::BTreeSet<String>) -> Result<(), IoError> {
    if refused.is_empty() {
        return Ok(());
    }
    let errors: Vec<&str> = refused.iter().map(String::as_str).collect();
    Err(IoError::transient(errors.join("; ")))
}

/// What sending a delivery unit's rows holds beside the rows themselves until they are acknowledged, measured from the
/// rows: see [`Destination::sending_cost`].
pub type SendingCost = std::sync::Arc<dyn Fn(&[OwnedRecord]) -> usize + Send + Sync>;

/// Opens `destination` as a live destination whose memory is held on `account`, its egress queue's: a Kafka producer's
/// own queue is bounded at what the account may hold, a file destination commits within its share, and the senders an
/// HTTP destination spawns past those it starts with take their memory from it. `records` is what it writes, route by
/// route, which only a Parquet destination needs (`CompiledTopology::records`). Every kind is compiled into every
/// build, so any binary can run any bundle.
///
/// `metrics` reaches a transport that reports on itself: librdkafka's statistics arrive on its own thread, and an HTTP
/// destination's senders each run on one, not on the egress thread that owns this client. What an Elasticsearch or
/// Prometheus store says it did not write is in its answer, which only the protocol reads.
pub fn build_destination(
    destination: &crate::io::settings::DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &crate::io::secrets::HeldSecrets,
    records: Option<&crate::io::settings::Records>,
) -> Result<Box<dyn Destination>, IoError> {
    use crate::io::settings::DestinationKind;
    let d = destination;
    check_refused(&d.refused)?;
    match &d.kind {
        DestinationKind::Kafka(_) => Ok(Box::new(kafka::KafkaDestination::new(
            d,
            account.largest(),
            metrics,
            secrets,
            records,
        )?)),
        DestinationKind::Elasticsearch(c) => elastic::open(c, d, account, metrics, secrets),
        DestinationKind::SplunkHec(c) => splunk::open(c, d, account, metrics, secrets),
        DestinationKind::Http(c) => http_post::open(c, d, account, metrics, secrets),
        DestinationKind::LogAnalytics(c) => http_post::open_log_analytics(c, d, account, metrics, secrets),
        DestinationKind::Otlp(c) => otlp::export::open(c, d, account, metrics, secrets),
        DestinationKind::Prometheus(c) => remote_write::open(c, d, account, metrics, secrets),
        DestinationKind::Objects(c) => objects::open(c, d, account, records, secrets),
        DestinationKind::Iceberg(c) => Ok(Box::new(iceberg::table::destination(c, d, account, records, secrets)?)),
        DestinationKind::Delta(c) => Ok(Box::new(delta::table::destination(c, d, account, records, secrets)?)),
        DestinationKind::Postgres(c) => Ok(Box::new(postgres::table::destination(c, d, account, records, secrets)?)),
        DestinationKind::Refused => unreachable!("`check_refused` fails first"),
    }
}

/// Which topic-partition an offset belongs to. Keyed on the partition alone, two topics sharing a number would commit
/// over each other.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicPartition {
    pub topic: Arc<str>,
    pub partition: i32,
}

impl TopicPartition {
    pub fn new(topic: Arc<str>, partition: i32) -> TopicPartition {
        TopicPartition { topic, partition }
    }
}

impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}:{}", self.topic, self.partition)
    }
}

/// Per-topic-partition watermark to commit.
pub type CommitMap = HashMap<TopicPartition, i64>;

/// What a single-worker source has delivered, in one of two shapes or both. A cursor is one position, for a source
/// whose own protocol orders what it holds. A ledger names each item read, for one that does not: `added` replaces
/// an item's entry, `removed` forgets an item the source no longer holds, and removals apply first. A change carries
/// only what is new; a resume carries the whole, and so has nothing `removed`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<crate::heartbeat::LedgerEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
}

impl Progress {
    /// Drops what is over the limits a ledger keeps (`heartbeat::MAX_CURSOR`, `MAX_LEDGER_ITEM`,
    /// `MAX_LEDGER_ENTRY`), and answers whether the cursor went and how many entries did. What is dropped is read
    /// again by the next assigned worker: duplicates, never lost rows.
    pub(crate) fn admit(&mut self) -> (bool, usize) {
        use crate::heartbeat::{MAX_CURSOR, MAX_LEDGER_ENTRY, MAX_LEDGER_ITEM};
        let cursor_refused = self.cursor.as_ref().is_some_and(|c| c.len() > MAX_CURSOR);
        if cursor_refused {
            self.cursor = None;
        }
        let before = self.added.len() + self.removed.len();
        self.added
            .retain(|e| e.item.len() <= MAX_LEDGER_ITEM && e.entry.len() <= MAX_LEDGER_ENTRY);
        // An item past the limit was never kept, so there is nothing to forget.
        self.removed.retain(|item| item.len() <= MAX_LEDGER_ITEM);
        (cursor_refused, before - self.added.len() - self.removed.len())
    }
}

/// One partition's lag, as a source last sampled it: what the source has yet to finish there (E6 -- lag as an operator
/// would confirm it, not the in-flight read position). For Kafka, the broker's high-watermark minus the committed
/// offset; for a queue, every message it holds, as one partition named for the queue; for a table, every commit not
/// finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionLag {
    pub partition: TopicPartition,
    pub lag: i64,
}

/// Something went wrong talking to the outside world.
#[derive(Clone, Debug)]
pub struct IoError {
    pub message: String,
    kind: IoErrorKind,
}

/// Whether retrying the same data could ever succeed. A destination that cannot be reached is waited for: at-least-once
/// forbids committing past unacked data. One that has looked at a record and refused it will refuse it identically
/// forever, and retrying that wedges the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
enum IoErrorKind {
    /// Unreachable, timed out, busy, queue full. Retried indefinitely, and reported through
    /// `smeltr_destination_healthy`.
    #[default]
    Transient,
    /// The destination examined this record and refused it. Never retried; the destination's answer to `Refused`
    /// decides.
    Rejected,
    /// What a source reads was replaced. The source is opened again, with no progress.
    Replaced,
    /// The service refused the credentials the request was sent with. It is a rejection, because the service gives the
    /// same answer until the credentials change, and egress names the secrets the destination signs in with.
    SignInRefused,
    /// The answer was larger than the worker holds. The same request draws the same answer, so it is never sent again
    /// whole: a batch is split, and one record is refused.
    Oversized,
    /// The service asked to be sent less, and to wait at least this long before asking again. Not a stall: the
    /// service answered. Egress sends the rows again once the wait is over, and the pacing model counts them lost.
    Throttled(Duration),
}

impl IoError {
    pub fn transient(message: impl Into<String>) -> IoError {
        IoError {
            message: message.into(),
            kind: IoErrorKind::Transient,
        }
    }

    /// What a source reads was replaced. So its progress is of no use.
    pub(crate) fn replaced(message: impl Into<String>) -> IoError {
        IoError {
            message: message.into(),
            kind: IoErrorKind::Replaced,
        }
    }

    pub(crate) fn is_replaced(&self) -> bool {
        self.kind == IoErrorKind::Replaced
    }

    /// The destination refused this record and always will.
    pub fn rejected(message: impl Into<String>) -> IoError {
        IoError {
            message: message.into(),
            kind: IoErrorKind::Rejected,
        }
    }

    /// What a service's answer of `status` means, when nothing else in the answer says: a 4xx is a rejection, since the
    /// service answers alike until someone changes what the request is sent with; any other status, and a 408 or 429,
    /// which say to wait, is transient.
    pub(crate) fn of_status(status: u16, message: String) -> IoError {
        match status {
            408 | 429 => IoError::transient(message),
            401 | 403 => IoError {
                message,
                kind: IoErrorKind::SignInRefused,
            },
            400..=499 => IoError::rejected(message),
            _ => IoError::transient(message),
        }
    }

    pub fn is_rejection(&self) -> bool {
        matches!(self.kind, IoErrorKind::Rejected | IoErrorKind::SignInRefused)
    }

    pub(crate) fn sign_in_refused(&self) -> bool {
        self.kind == IoErrorKind::SignInRefused
    }

    /// The same error, its message led by `what`.
    pub(crate) fn prefixed(self, what: &str) -> IoError {
        IoError {
            message: format!("{what}: {}", self.message),
            ..self
        }
    }

    /// The answer could not be held whole.
    pub fn oversized(message: impl Into<String>) -> IoError {
        IoError {
            message: message.into(),
            kind: IoErrorKind::Oversized,
        }
    }

    fn is_oversized(&self) -> bool {
        self.kind == IoErrorKind::Oversized
    }

    /// The service asked to be sent less, and to wait `wait` first.
    pub fn throttled(message: impl Into<String>, wait: Duration) -> IoError {
        IoError {
            message: message.into(),
            kind: IoErrorKind::Throttled(wait),
        }
    }

    /// The wait the service asked for, when it asked to be sent less.
    pub fn throttled_wait(&self) -> Option<Duration> {
        match self.kind {
            IoErrorKind::Throttled(wait) => Some(wait),
            _ => None,
        }
    }
}

/// Where Entra signs in a client of the Azure service at `address`, a host or a URL: in the national cloud whose
/// domain its host is under, else in Azure's public cloud.
pub(crate) fn entra_authority(address: &str) -> &'static str {
    const CLOUDS: &[(&str, &str)] = &[
        (".usgovcloudapi.net", "https://login.microsoftonline.us"),
        (".azure.us", "https://login.microsoftonline.us"),
        (".chinacloudapi.cn", "https://login.chinacloudapi.cn"),
        (".azure.cn", "https://login.chinacloudapi.cn"),
    ];
    let address = address.trim();
    let url = address
        .contains("://")
        .then(|| reqwest::Url::parse(address).ok())
        .flatten();
    let host = match &url {
        Some(url) => url.host_str().unwrap_or_default(),
        None => address,
    };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    CLOUDS
        .iter()
        .find(|(domain, _)| host.ends_with(domain))
        .map_or("https://login.microsoftonline.com", |(_, authority)| authority)
}

/// The value of the credential `what` takes from the setting labelled `name` on its form. One this worker cannot
/// obtain is an error, in the one sentence every connector gives for it, never a connection that silently goes without.
fn held(
    secrets: &crate::io::secrets::HeldSecrets,
    reference: &crate::io::settings::SecretRef,
    what: &str,
    name: &str,
) -> Result<String, IoError> {
    secrets.value(reference).ok_or_else(|| {
        IoError::transient(format!(
            "{what} takes its `{name}` from {}, which this worker does not have, or whose value is blank",
            reference.describe()
        ))
    })
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

/// One record a destination refused, by its position in the records sent to that destination for the batch. A
/// destination whose acknowledgment is batched refuses after `send` has returned, and the position is enough to
/// find the record again.
#[derive(Clone, Debug)]
pub struct Rejection {
    pub doc: usize,
    pub reason: String,
    pub kind: RejectionKind,
    /// The record as it was sent, from whoever still held it when the refusal came back: `send` has it,
    /// and so does egress; a completion from a transport does not. What a DLQ is sent.
    pub record: Option<OwnedRecord>,
}

impl std::error::Error for IoError {}

/// A source of records, driven by one reader thread. `Send` so it may be built on one thread and run on another.
///
/// # A source must bring its own work assignment
///
/// Nothing in smeltr decides which worker reads which shard: every worker in a group runs the same bundle, so a source
/// whose shards are not divided by something outside smeltr is read in full by every worker -- permanent N-fold
/// duplication, not redelivery. An implementation must satisfy one of: the transport assigns (Kafka's group protocol,
/// SQS's visibility timeout); the store can be made to assign (a lease claimed where the data lives -- timeouts, not
/// fencing, since a split-brain reader only duplicates); or its kind declares itself single-worker
/// (`SourceKind::single_worker`), the leader assigns it to one worker of the group, and it hands its progress over
/// through `take_progress` and `resume`.
pub trait Source: Send {
    /// Blocking. Up to `max_rows` records and `max_bytes` of raw payload, whichever binds first; a single record over
    /// `max_bytes` still comes back alone, since refusing it would stall the partition forever. Returns what it has
    /// once no more is ready, without waiting to fill the batch; with nothing, gives up after `timeout`.
    ///
    /// What it returns is `batch`: the source keeps what that batch read under this id until the batch is done and
    /// comes back through [`commit`](Self::commit). A poll that returns nothing makes no batch.
    ///
    /// Bytes are the real cap. `max_rows` is a backstop: per-row overhead is fixed and independent of payload, so a
    /// batch of many tiny records blows past a byte budget in column and tracking memory while still measuring small.
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError>;

    /// The batches in `done` are done: transform has finished with each, and every delivery unit of it is
    /// acknowledged. The source commits what they read by its own rule (`io::pending`): in order, each on its own, or
    /// not at all. A source may answer before
    /// what it commits is durable and report the refusal on a later call.
    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError>;

    /// Stop supplying without leaving the group: the reader keeps calling `poll_batch` and gets nothing. Pausing the
    /// partitions rather than stopping the poll is the point -- a consumer that stops polling is evicted after
    /// `max.poll.interval.ms`, and the rebalance spreads one destination's problem across every partition the group
    /// owns. Idempotent; a source with no membership does nothing.
    fn block(&mut self) -> Result<(), IoError> {
        Ok(())
    }

    /// Copies of the records it keeps and has not handed over, oldest first: up to `max_rows` of them. A capture
    /// of the source is shown them while it is blocked. It still hands over every one. The default is none: a source that
    /// keeps nothing between polls, or whose records a capture can read again itself.
    fn held(&mut self, _max_rows: usize) -> Vec<SourceRecord> {
        Vec::new()
    }

    /// Resume after `block`. Idempotent.
    fn release(&mut self) -> Result<(), IoError> {
        Ok(())
    }

    /// Its deployment is stopping: take nothing more from outside, and say whether it still holds what it took and
    /// must hand over before it ends. The reader polls it while it says so. The default holds nothing: a source that
    /// reads at its own pace reads again after a restart.
    fn stop_taking(&mut self) -> bool {
        false
    }

    /// Whether it holds memory borrowed from the sources' bank that another source wants, asked on every turn. `down` is
    /// whether this source is down now. The default is no: a source that borrows none keeps nobody waiting.
    fn wanted(&self, _down: bool) -> bool {
        false
    }

    /// Gives back the memory of what it holds and has not handed over, asked while it is down and
    /// [`wanted`](Self::wanted). What only this worker holds is lost. By default the source is opened again.
    fn give_back(&mut self) -> Result<GivenBack, IoError> {
        Ok(GivenBack::Reopen)
    }

    /// The batches in `given_up`, each with how many rows of it, will not be delivered as read: a destination that is
    /// down gave them up. The source reads them again, has their sender send them again, or loses them. None of them
    /// is ever in a [`commit`](Self::commit) before this. By default the source is opened again.
    fn read_again(&mut self, _given_up: &[(BatchId, u64)]) -> Result<GivenBack, IoError> {
        Ok(GivenBack::Reopen)
    }

    /// Records the source let go before they were read, since the last call: ones a sender could not be made to wait
    /// for, which arrived while the source had no room. The default is none: a source that can wait never lets go.
    fn take_dropped(&mut self) -> u64 {
        0
    }

    /// How often, since the last call, the source had no room for what a sender offered: a request it answered busy,
    /// or a connection it stopped reading. A receiver's memory, not its sender, set the pace each time. The default is
    /// never.
    fn take_full(&mut self) -> u64 {
        0
    }

    /// How many done batches read something the source still holds, finished and waiting to commit behind something
    /// read before it (`io::pending`). The reader counts these batches as outstanding. The default is none.
    fn waiting(&self) -> usize {
        0
    }

    /// The bytes it holds now: what senders sent a receiver and its reader has not taken, its reserve's and what it
    /// shares, what a poll or an object read and has not handed out, and its ledger.
    /// `None` for a source that holds nothing of its own.
    fn held_bytes(&self) -> Option<u64> {
        None
    }

    /// Whether [`Source::lag`] goes down by what [`Source::take_finished`] reports, rather than by the records read.
    /// The default is no.
    fn counts_messages(&self) -> bool {
        false
    }

    /// How much of its lag the source finished since the last call, in messages or a table's commits. The default is
    /// none.
    fn take_finished(&mut self) -> u64 {
        0
    }

    /// Requests the source answered with a refusal since the last call, counted by reason: a sender with the wrong
    /// token, a body it cannot read. The default is none: only a source that senders talk to can refuse one.
    fn take_refused(&mut self) -> Vec<(&'static str, u64)> {
        Vec::new()
    }

    /// Copy what arrives to `tap` before it is framed, while it is watching. Only a receiver has bytes a sender
    /// sent before they are records, so the default copies nothing.
    fn tap_raw(&mut self, _tap: std::sync::Arc<dyn raw::RawTap>) {}

    /// Whether to fill `SourceRecord::headers` from now on. Copying them costs an allocation per header, so a source
    /// leaves them out until a reader asks. A source whose records have no headers does nothing.
    fn keep_headers(&mut self, _keep: bool) {}

    /// Take nothing, and serve for up to `timeout` what the source's protocol asks of a member: called in place of
    /// `poll_batch` while the reader can take no more work, so a source with group membership neither holds up its
    /// group's rebalances nor is evicted. What a source supplies anyway is kept for the next `poll_batch`. The default
    /// does nothing: a source with no membership has nothing to keep.
    fn keep_membership(&mut self, _timeout: Duration) -> Result<(), IoError> {
        Ok(())
    }

    /// Every `(topic, partition)` this source owns, for the heartbeat.
    fn assigned_partitions(&self) -> Vec<(String, i32)> {
        Vec::new()
    }

    /// This call's lag samples (E6): a source kind declares whether it can report lag at all by overriding this,
    /// and only those that can show it. The default answers "cannot". A sample costs a call to the broker or the
    /// queue's service, which a live source kind pays on its own cadence and never on the caller's thread, so an empty
    /// result also covers "can, but nothing new since the last sample."
    fn lag(&mut self) -> Vec<PartitionLag> {
        Vec::new()
    }

    /// What this source has delivered since the last call, for a single-worker source to resume from on whichever
    /// worker holds it next. Read after each poll and each commit. The default is none: a source whose progress lives
    /// in its transport keeps it there.
    fn take_progress(&mut self) -> Option<Progress> {
        None
    }

    /// Resume from what an earlier assigned worker delivered, before the first `poll_batch`, on a source just opened. A
    /// large ledger comes in parts, one call for each, and every part has the cursor. The default ignores it.
    fn resume(&mut self, _from: Progress) -> Result<(), IoError> {
        Ok(())
    }

    /// Why this source cannot read, if it has not read since the failure (E4): what it reads from could not be
    /// reached, or was reached and failed. Without this reason, a source that cannot read looks the same as one with
    /// nothing to read. The warning quotes the reason as the source worded it. `None` for a source kind that cannot
    /// observe this, or one that is healthy; the common case, so this costs nothing for most polls and for every source
    /// kind that has not overridden it.
    fn connection_error(&self) -> Option<String> {
        None
    }

    /// How transform threads fill this source's batches themselves, in place of its reader polling them. Asked before
    /// each `poll_batch` until it answers. The default is none: its reader polls every batch.
    fn filler(&self) -> Option<std::sync::Arc<dyn Fill>> {
        None
    }

    /// The reader's turn for a source whose batches transform threads fill ([`Source::filler`]): what only the thread
    /// that holds the source may do, such as a rebalance, a placement or a schema to ask for. Takes no record.
    fn serve(&mut self) -> Result<(), IoError> {
        Ok(())
    }
}

/// What became of records a source gave back, or that a destination gave up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GivenBack {
    /// They come again once the source is closed and opened from what it committed.
    Reopen,
    /// The source goes on as it is. It lost this many records, which nothing can send again.
    Lost(u64),
}

/// Fills a source's batches on transform threads (`design doc, Runtime stages`). Each batch is its id's: the source
/// records what the batch read under it, as `poll_batch` would, and commits it once the reader hands the id back.
pub trait Fill: Send + Sync {
    /// Takes up to `max_rows` records, and up to `max_bytes` past the first, into batch `batch`, without waiting.
    fn fill(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Filled;

    /// Has the source call `wake` when it has records to fill a batch with.
    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>);
}

/// What one fill took.
#[derive(Default)]
pub struct Filled {
    pub records: Vec<SourceRecord>,
    /// The source needs its reader's turn ([`Source::serve`]) before it can fill on.
    pub serve: bool,
}

/// One record on its way out. `key` and `doc_id` are separate channels: a partition key changes how every record on a
/// Kafka destination is placed, and a document identity must never be routed into it.
#[derive(Clone, Debug)]
pub struct OutgoingRecord<'a> {
    pub value: &'a [u8],
    /// What `value` is: what the destination it is bound for writes.
    pub payload: &'a Payload,
    /// Why the row has no `payload` to write, so its destination refuses it.
    pub unfit: Option<Cow<'a, str>>,
    /// The row's value of the `Placement` this destination reads: its topic, index or key prefix. `None` leaves the
    /// destination on its configured one.
    pub placement: Option<&'a str>,
    /// `__destination.id`, for a destination that can key a document on one.
    doc_id: Option<&'a str>,
    /// `__destination.tableDescription`, for a destination that writes tables.
    table_description: Option<&'a str>,
    /// The columns it lists for the table it goes to, for a destination that writes tables.
    listed: Option<&'a Arc<ListedColumns>>,
    /// The partition key. Nothing in the pipeline sets it yet.
    pub key: Option<&'a [u8]>,
    /// A record another destination refused, on its way to a DLQ. The DLQ's own answer to `Refused` answers if it
    /// refuses it too; dropped there, it is counted lost.
    salvaged: bool,
    /// Every DLQ down its destination's chain, and how a refusal of this record reaches each. `None` sends it to
    /// every DLQ its destination names, keyed as here.
    salvage_to: Option<&'a [SalvageTarget]>,
    /// The row in the forms the DLQs down its destination's chain write. Its own form can be among them only after a
    /// destination has refused the row.
    kept: &'a [(Payload, Arc<[u8]>)],
    /// Whose record type this record has. A destination that writes a schema writes the record against it. `None`
    /// for a record built by hand, which such a destination refuses.
    record_of: Option<RecordOf>,
    /// The record as Parquet columns, for a destination that writes them (`io::parquet`). Cut at egress for a row
    /// whose destinations, or the DLQs down their chains, write columns.
    columns: Option<&'a Columns>,
}

/// The columns a record lists for the table it goes to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct ListedColumns {
    /// `__destination.bloomFilters`, empty where the record has none.
    pub bloom_filters: Vec<String>,
    /// `__destination.sortOrder`. An empty list asks for no sort order, and `None` for the destination's.
    pub sort_order: Option<Vec<String>>,
}

impl ListedColumns {
    /// What the records of `lists` together list for one table: every bloom filter, and the first sort order.
    pub(crate) fn joined(lists: &[Arc<ListedColumns>]) -> ListedColumns {
        ListedColumns {
            bloom_filters: lists.iter().flat_map(|l| l.bloom_filters.iter().cloned()).collect(),
            sort_order: (lists.iter().filter_map(|l| l.sort_order.as_ref()))
                .find(|order| !order.is_empty())
                .cloned(),
        }
    }
}

/// One DLQ a refused record may be sent to, as worked out while the row's fields were still at hand.
#[derive(Clone, Debug, PartialEq)]
pub struct SalvageTarget {
    pub dlq: DestId,
    /// The identity the record is keyed on there.
    pub doc_id: Option<String>,
    /// The record's value of the `__destination` field the DLQ reads: where in the DLQ the record goes. `None` when the
    /// DLQ reads none, or the record has no value for it.
    pub placement: Option<String>,
    /// A delivery rule already sent the record there, so a refusal does not send it again.
    pub reached: bool,
}

impl<'a> OutgoingRecord<'a> {
    pub fn new(value: &'a [u8]) -> Self {
        OutgoingRecord {
            value,
            payload: &Payload::Record,
            unfit: None,
            placement: None,
            doc_id: None,
            table_description: None,
            listed: None,
            key: None,
            salvaged: false,
            salvage_to: None,
            kept: &[],
            record_of: None,
            columns: None,
        }
    }

    pub fn with_salvage_to(mut self, plan: Option<&'a [SalvageTarget]>) -> Self {
        self.salvage_to = plan;
        self
    }

    pub fn salvaged(mut self) -> Self {
        self.salvaged = true;
        self
    }

    pub fn with_placement(mut self, placement: Option<&'a str>) -> Self {
        self.placement = placement;
        self
    }

    pub fn with_doc_id(mut self, doc_id: Option<&'a str>) -> Self {
        self.doc_id = doc_id;
        self
    }

    pub fn with_key(mut self, key: Option<&'a [u8]>) -> Self {
        self.key = key;
        self
    }
}

/// One of the records that decoding a source's payload makes.
#[derive(Clone, Debug)]
pub struct SourceRow {
    pub record: SourceRecord,
    /// Its place among the records of `record`'s payload.
    pub(crate) nth: usize,
}

/// An [`OutgoingRecord`] held past the batch it borrows from: queued for a destination on another thread, or handed
/// back with its refusal.
#[derive(Clone, Debug, Default)]
pub struct OwnedRecord {
    pub value: Vec<u8>,
    pub payload: Payload,
    pub unfit: Option<String>,
    pub placement: Option<String>,
    pub doc_id: Option<String>,
    pub table_description: Option<String>,
    pub listed: Option<Arc<ListedColumns>>,
    pub key: Option<Vec<u8>>,
    pub salvaged: bool,
    pub salvage_to: Option<Vec<SalvageTarget>>,
    pub kept: Vec<(Payload, Arc<[u8]>)>,
    pub record_of: Option<RecordOf>,
    pub columns: Option<Columns>,
    /// The other rows of this record's source record, sent to a DLQ that writes source bytes as this one copy. They
    /// have no value of their own. If the DLQ refuses it, each goes on as itself, with the value in its `kept`, one copy
    /// for all.
    pub riders: Vec<OwnedRecord>,
    /// The source record it was made from, for a capture of original records at the destination to show if it refuses
    /// this record. Kept only on a record bound for a destination set to block, or with a DLQ set to block.
    pub source: Option<SourceRow>,
}

impl OwnedRecord {
    /// The rows this record stands for: itself and its riders.
    pub(crate) fn rows(&self) -> u64 {
        1 + self.riders.len() as u64
    }

    pub fn from(r: &OutgoingRecord<'_>) -> Self {
        OwnedRecord {
            value: r.value.to_vec(),
            payload: r.payload.clone(),
            unfit: r.unfit.as_deref().map(str::to_string),
            placement: r.placement.map(str::to_string),
            doc_id: r.doc_id.map(str::to_string),
            table_description: r.table_description.map(str::to_string),
            listed: r.listed.cloned(),
            key: r.key.map(<[u8]>::to_vec),
            salvaged: r.salvaged,
            salvage_to: r.salvage_to.map(<[_]>::to_vec),
            kept: r.kept.to_vec(),
            record_of: r.record_of,
            columns: r.columns.cloned(),
            riders: Vec::new(),
            source: None,
        }
    }

    fn as_outgoing(&self) -> OutgoingRecord<'_> {
        OutgoingRecord {
            value: &self.value,
            payload: &self.payload,
            unfit: self.unfit.as_deref().map(Cow::Borrowed),
            placement: self.placement.as_deref(),
            doc_id: self.doc_id.as_deref(),
            table_description: self.table_description.as_deref(),
            listed: self.listed.as_ref(),
            key: self.key.as_deref(),
            salvaged: self.salvaged,
            salvage_to: self.salvage_to.as_deref(),
            kept: &self.kept,
            record_of: self.record_of,
            columns: self.columns.as_ref(),
        }
    }

    /// This record as `dlq`, which writes `payload`, is sent it in salvage: keyed as its plan says, or `None` when a
    /// delivery rule already sent it there. A DLQ the plan does not know of is sent it keyed as here. The plan goes
    /// along, for the next DLQ down the chain if `dlq` refuses it too. The record goes where the plan places it in `dlq`,
    /// or to `dlq`'s default topic, index, prefix or table when the plan has no placement for `dlq`.
    pub(crate) fn salvage_for<'s>(&'s self, dlq: DestId, payload: &'s Payload) -> Option<OutgoingRecord<'s>> {
        let (doc_id, placement) = match self.salvage_to.iter().flatten().find(|t| t.dlq == dlq) {
            Some(t) if t.reached => return None,
            Some(t) => (t.doc_id.as_deref(), t.placement.as_deref()),
            None => (self.doc_id.as_deref(), None),
        };
        let (value, unfit) = match self.kept.iter().find(|(p, _)| p == payload) {
            Some((_, kept)) => (&kept[..], None),
            None if *payload == self.payload => (&self.value[..], self.unfit.as_deref().map(Cow::Borrowed)),
            None => (&[][..], Some(Cow::Owned(no_form(payload)))),
        };
        Some(OutgoingRecord {
            value,
            payload,
            unfit,
            placement,
            doc_id,
            // It describes the table the record was meant for, not the one `dlq` writes.
            table_description: None,
            listed: self.listed.as_ref(),
            key: self.key.as_deref(),
            salvaged: true,
            salvage_to: self.salvage_to.as_deref(),
            kept: &self.kept,
            record_of: self.record_of,
            columns: self.columns.as_ref(),
        })
    }

    /// What this record holds, less what it shares with other records. [`held_bytes`] counts the chunk its columns point
    /// into and the source forms it kept. Its listed columns are not counted. An identity, a placement or a salvage
    /// plan is held as long as the record is. A plan names every DLQ down the chain, so a long chain can outweigh a
    /// small record.
    fn bytes(&self) -> usize {
        let salvage_to = self.salvage_to.as_deref().unwrap_or_default();
        let salvage_texts = salvage_to.iter().flat_map(|target| [&target.doc_id, &target.placement]);
        let texts = [&self.placement, &self.doc_id, &self.table_description, &self.unfit];
        let texts = texts.into_iter().chain(salvage_texts);
        std::mem::size_of::<OwnedRecord>()
            + allocated(self.value.capacity())
            + self.key.as_ref().map_or(0, |key| allocated(key.capacity()))
            + allocated(self.kept.capacity() * std::mem::size_of::<(Payload, Arc<[u8]>)>())
            + (self.riders.capacity() - self.riders.len()) * std::mem::size_of::<OwnedRecord>()
            + allocated(std::mem::size_of_val(salvage_to))
            + texts.flatten().map(|text| allocated(text.capacity())).sum::<usize>()
    }

    /// What the record sends: its encoded bytes, or its row of columns.
    pub(crate) fn sent_bytes(&self) -> usize {
        self.value.len() + self.columns.as_ref().map_or(0, |c| c.chunk.row_bytes(c.row))
    }
}

/// Why a row has no `payload` form to write. Only a text field the row lacks is missing from a row egress made.
pub(crate) fn no_form(payload: &Payload) -> String {
    match payload {
        Payload::Text { field, .. } => format!("it has no {field} to write as text"),
        Payload::Record
        | Payload::Otlp { .. }
        | Payload::RemoteWrite
        | Payload::Avro { .. }
        | Payload::Csv { .. }
        | Payload::Hec { .. } => "it carries no record".to_string(),
        Payload::Bytes { field, .. } => format!("it has no {field} to write as bytes"),
    }
}

/// A route's record type as each row format that writes it needs it, for each other keys setting a destination on the
/// route writes it with: Avro's schema, CSV's cells. Err says why the format cannot write the record that way.
#[derive(Debug, Default)]
pub(crate) struct RowSchemas {
    avro: HashMap<OtherKeys, Result<avro::row::RowSchema, String>>,
    csv: HashMap<OtherKeys, Result<csv::CsvSchema, String>>,
}

impl RowSchemas {
    /// `record` as each of `payloads` that writes with it needs it.
    pub(crate) fn of(record: &DataType, payloads: &[Payload]) -> RowSchemas {
        let mut schemas = RowSchemas::default();
        for payload in payloads {
            match payload {
                // Written as one variant on transform, and as the destination's widened record where it is delivered.
                Payload::Avro {
                    other_keys: OtherKeys::Each,
                }
                | Payload::Csv {
                    other_keys: OtherKeys::Each,
                } => {}
                Payload::Avro { other_keys } => {
                    (schemas.avro.entry(other_keys.clone()))
                        .or_insert_with(|| avro::row::RowSchema::of(record, other_keys));
                }
                Payload::Csv { other_keys } => {
                    (schemas.csv.entry(other_keys.clone())).or_insert_with(|| csv::CsvSchema::of(record, other_keys));
                }
                _ => {}
            }
        }
        schemas
    }
}

/// What `rows` hold in memory: each row's own bytes, and everything rows share -- a chunk their columns point into, a
/// source form they kept -- whole and once. One row left in a queue holds all it shares, whoever else let go of it.
/// Spare room in the list of rows is not counted, so a queue trims its lists.
pub fn held_bytes(rows: &[OwnedRecord]) -> usize {
    let mut chunks: Vec<&Arc<parquet::Chunk>> = Vec::new();
    // By address: most rows keep forms of their own, so a delivery unit can hold as many as it has rows.
    let mut kept: HashMap<*const u8, usize> = HashMap::new();
    let sources = source_bytes(rows);
    let rows = || rows.iter().flat_map(|r| std::iter::once(r).chain(&r.riders));
    for r in rows() {
        if let Some(c) = &r.columns
            && !chunks.iter().any(|held| Arc::ptr_eq(held, &c.chunk))
        {
            chunks.push(&c.chunk);
        }
        for (_, form) in &r.kept {
            // Shared bytes have two reference counts in front of them.
            kept.insert(form.as_ptr(), allocated(2 * std::mem::size_of::<usize>() + form.len()));
        }
    }
    rows().map(OwnedRecord::bytes).sum::<usize>()
        + chunks.iter().map(|c| c.bytes()).sum::<usize>()
        + kept.values().sum::<usize>()
        + sources
}

/// The part of [`held_bytes`] that is the source records of `rows`: their chunks, each counted once.
pub(crate) fn source_bytes(rows: &[OwnedRecord]) -> usize {
    let mut chunks: FoldHashMap<*const chunk::RecordChunk, usize> = FoldHashMap::default();
    for source in rows
        .iter()
        .flat_map(|r| std::iter::once(r).chain(&r.riders))
        .filter_map(|r| r.source.as_ref())
    {
        let chunk = &source.record.chunk;
        chunks.entry(Arc::as_ptr(chunk)).or_insert_with(|| chunk.held());
    }
    chunks.values().sum()
}

/// The `source` of each of `rows` and their riders.
fn sources<'a>(rows: impl IntoIterator<Item = &'a mut OwnedRecord>) -> impl Iterator<Item = &'a mut Option<SourceRow>> {
    rows.into_iter()
        .flat_map(|r| std::iter::once(&mut r.source).chain(r.riders.iter_mut().map(|rider| &mut rider.source)))
}

/// Copies the source records of `rows` out of their polls, as [`own_rows`] does for records.
pub(crate) fn own_sources<'a>(rows: impl IntoIterator<Item = &'a mut OwnedRecord>) {
    own_rows(sources(rows).flatten().map(|source| &mut source.record));
}

/// Let go of the source records of `rows`, which only a capture reads. False when there were none.
pub(crate) fn drop_sources(rows: &mut [OwnedRecord]) -> bool {
    sources(rows).filter_map(Option::take).count() > 0
}

/// Gives `rows` chunks of their own, so that keeping them keeps none of the rows they shared a chunk with in memory.
/// Returns whether they shared one.
pub(crate) fn unshare_chunks(rows: &mut [OwnedRecord]) -> bool {
    let mut shared = false;
    let chunk = |r: &OwnedRecord| r.columns.as_ref().map(|c| Arc::as_ptr(&c.chunk));
    for of_one in rows.chunk_by_mut(|a, b| chunk(a) == chunk(b)) {
        let at: Vec<u32> = of_one.iter().filter_map(|r| Some(r.columns.as_ref()?.row)).collect();
        if let Some(Columns { chunk, .. }) = &of_one[0].columns
            && at.len() < chunk.batch().num_rows()
        {
            shared = true;
            let chunk = Arc::new(chunk.take(&at));
            for (row, r) in (0..).zip(of_one) {
                let chunk = chunk.clone();
                r.columns = Some(Columns { chunk, row });
            }
        }
    }
    shared
}

/// Names one batch: what a source read in one poll, and every delivery unit made of it, so each report and
/// acknowledgment is recognized when it arrives. A source keeps what the batch read under it.
pub type BatchId = u64;

/// A batch id no batch of any reader has had. Unique across the process rather than per reader: a report carries only
/// the id, and a transform thread draining more than one reader has to tell whose batch it is.
pub fn next_batch_id() -> BatchId {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// One batch a destination has finished with, and what it refused. The rejections travel with the completion because
/// their indices are into that batch's records.
#[derive(Debug)]
pub struct BatchCompletion {
    pub batch: BatchId,
    pub rejections: Vec<Rejection>,
    /// The destination asked to be sent less while sending it: the pacing model cuts what it may hold.
    pub throttled: bool,
    /// Records that were not delivered, for the caller to send again; the rest of the batch was delivered or refused.
    /// `None` is a batch wholly answered for.
    pub undelivered: Option<Undelivered>,
}

impl BatchCompletion {
    /// `batch` answered for: every record delivered, or refused as `rejections` say.
    pub fn answered(batch: BatchId, rejections: Vec<Rejection>) -> BatchCompletion {
        BatchCompletion {
            batch,
            rejections,
            throttled: false,
            undelivered: None,
        }
    }
}

/// What of a batch was not delivered, and why.
#[derive(Debug)]
pub struct Undelivered {
    pub error: IoError,
    /// Positions in the batch's rows, as a [`Rejection`]'s `doc` is.
    pub rows: Vec<usize>,
}

/// A destination for payloads. Any thread may hand it a batch; one egress thread polls it for what was answered.
///
/// # Hand over, report
///
/// `send` takes one batch's records whole and returns without waiting on the network, and `poll_completions` reports
/// every batch it took once it is answered, in any order: one with nothing to send is answered at the next poll. A
/// record the destination examined and refused is not a failed send: it comes back against its position in the
/// records sent, from `send` if it is known then and with the batch's completion if not.
///
/// A failed send loses no record: whatever was not acknowledged goes again, and where a completion names the
/// records that were not delivered, only they do. The re-send can carry a record the destination already holds, so a
/// record may arrive more than once -- at-least-once.
pub trait Destination: Send + Sync {
    /// Hand over `batch`'s records and start sending them, without waiting on the network: a hand-over that would
    /// wait returns [`Unsent::Waits`] having handed over nothing, and `prepare` is what it waits for. A destination
    /// ignores whichever of `OwnedRecord`'s fields it has no notion of; the caller keeps `records` to send again.
    ///
    /// Answers the refusals known now, each carrying its record; the rest come with the completion. `Failed` is a
    /// failed send of this batch alone: nothing of it may be committed, and the caller hands it over again. What is
    /// already in flight is still answered for by `poll_completions`, by a completion or by its `Err`.
    fn send(&self, batch: BatchId, records: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent>;

    /// Does what a hand-over of `records` would wait on the network for, so the next `send` of them need not, such as
    /// registering a new Avro schema. Run by the egress thread. The default does nothing: a destination whose `send`
    /// never waits has nothing to prepare.
    fn prepare(&self, _records: &[OwnedRecord]) -> Result<(), IoError> {
        Ok(())
    }

    /// Batches answered for since the last call, in any order. A completion naming `undelivered` records says the
    /// destination delivered the rest: only those go again. `Err` means a send failed: nothing in flight may be
    /// committed.
    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError>;

    /// How much of its egress queue's account the senders it spawned past those it started with hold, which its
    /// delivery units cannot take. 0 for a destination that spawns none.
    fn senders_held(&self) -> usize {
        0
    }

    /// What sending a delivery unit's rows holds beside them, such as the copies Kafka's client keeps until they are
    /// acknowledged, or the open files a file destination encodes them into. Its egress queue takes it with the rows, in
    /// the delivery unit's one grant, so a delivery unit is handed over only with room for its own sending. `None` from
    /// one that holds nothing beside its rows.
    fn sending_cost(&self) -> Option<SendingCost> {
        None
    }

    /// Its deployment is stopping: from now on, finish what it holds as soon as it can, rather than when its own
    /// interval says. Returns at once; what is delivered is reported by `poll_completions`. The default does nothing: a
    /// destination that acknowledges as it delivers has nothing to finish sooner.
    fn finish(&self) {}

    /// How many requests this destination has open, for a transport that opens them itself. `None` from one whose
    /// requests are not its own to report -- librdkafka's are inside librdkafka.
    fn concurrency(&self) -> Option<usize> {
        None
    }

    /// The memory its open files hold, for a destination that writes files. `None` for one that writes none.
    fn open_bytes(&self) -> Option<usize> {
        None
    }

    /// Why this destination reaches nothing right now, when its client knows before any send fails: a broker that
    /// does not resolve, refuses the connection, or rejects the credentials. `None` for one that is reachable, or a
    /// kind that learns it only from a send. Asked by the egress thread on every pass.
    fn connection_error(&self) -> Option<String> {
        None
    }
}

/// Why [`Destination::send`] did not hand a batch over.
#[derive(Debug)]
pub enum Unsent {
    /// It would wait on the network, as a new Avro schema waits on its registry. The egress thread runs
    /// [`Destination::prepare`] and hands it over again.
    Waits,
    /// It failed: nothing of it may be committed, and it goes again.
    Failed(IoError),
}

impl From<IoError> for Unsent {
    fn from(e: IoError) -> Unsent {
        Unsent::Failed(e)
    }
}

/// Why a destination did not take a record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RejectionKind {
    /// The destination refused it: its group's `Refused` answer takes it.
    #[default]
    Refused,
    /// The destination refused the credentials it was sent with, so every record of the request was refused: its group's
    /// `Refused` answer takes it.
    SignInRefused,
    /// It costs more alone than the destination could ever hold: its group's `Unprocessable` answer takes it.
    TooLarge,
}

impl Rejection {
    /// The rows this refusal stands for: its record's, or one when it kept none.
    pub(crate) fn rows(&self) -> u64 {
        self.record.as_ref().map_or(1, OwnedRecord::rows)
    }

    /// A refusal of `rows[doc]`, carrying the row.
    pub fn of(rows: &[OwnedRecord], doc: usize, reason: impl Into<String>) -> Rejection {
        Rejection {
            doc,
            reason: reason.into(),
            kind: RejectionKind::Refused,
            record: rows.get(doc).cloned(),
        }
    }

    /// As [`Rejection::of`], for `rows[doc]`, which costs more alone than the destination could ever hold.
    pub fn too_large(rows: &[OwnedRecord], doc: usize, reason: impl Into<String>) -> Rejection {
        Rejection {
            kind: RejectionKind::TooLarge,
            ..Rejection::of(rows, doc, reason)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `held_bytes` counts all that rows allocate, and at most a quarter more for what the allocator rounds up. The
    /// test's row sets every field, so that a new one has to be counted.
    #[test]
    fn rows_are_counted_at_what_they_allocate() {
        let payload = Payload::source_bytes();
        let plan = [SalvageTarget {
            dlq: DestId::new(1),
            doc_id: Some("identity".repeat(4)),
            placement: Some("table".repeat(8)),
            reached: false,
        }];
        let row = |value: &[u8]| {
            let mut row = OwnedRecord {
                value: value.to_vec(),
                payload: payload.clone(),
                unfit: Some("why".repeat(10)),
                placement: Some("place".repeat(5)),
                doc_id: Some("id".repeat(20)),
                table_description: Some("described".repeat(50)),
                listed: None,
                key: Some(vec![b'k'; 40]),
                salvaged: false,
                salvage_to: Some(plan.to_vec()),
                kept: Vec::new(),
                record_of: None,
                columns: None,
                riders: Vec::new(),
                source: None,
            };
            // Pushed as `offer_salvage` does, which leaves spare room in the list.
            row.kept.push((payload.clone(), value.into()));
            row
        };
        for length in [0, 1, 100, 200, 500, 2_000, 40_000] {
            let value = vec![b'x'; length];
            let before = crate::core::buffer::thread_allocated_bytes();
            let rows: Vec<OwnedRecord> = (0..100)
                .map(|_| {
                    let mut carrier = row(&value);
                    carrier.riders.push(row(&[]));
                    carrier
                })
                .collect();
            let allocated = usize::try_from(crate::core::buffer::thread_allocated_bytes() - before).unwrap();
            let held = held_bytes(&rows);
            assert!(
                (allocated..=allocated + allocated / 4).contains(&held),
                "values of {length} bytes: {held} counted, {allocated} allocated"
            );
        }
    }

    /// The chunk of a poll's records is counted once, however many rows were made from them, riders included.
    #[test]
    fn a_chunk_rows_were_made_from_is_counted_once() {
        let source = SourceRecord::of_topic([b'x'; 4096], "t", 0, 0);
        let made = |source: Option<SourceRecord>| OwnedRecord {
            source: source.map(|record| SourceRow { record, nth: 0 }),
            ..OwnedRecord::default()
        };
        let rows = |source: Option<SourceRecord>| {
            let mut rows = vec![made(source.clone()); 2];
            rows[1].riders.push(made(source));
            rows
        };
        assert_eq!(
            held_bytes(&rows(Some(source.clone()))),
            held_bytes(&rows(None)) + source.chunk.held()
        );
    }

    #[test]
    fn entra_signs_in_in_the_cloud_a_host_is_in() {
        assert_eq!(
            entra_authority("acme.servicebus.windows.net"),
            "https://login.microsoftonline.com"
        );
        assert_eq!(
            entra_authority("acme.blob.core.usgovcloudapi.net"),
            "https://login.microsoftonline.us"
        );
        assert_eq!(
            entra_authority(" ACME.servicebus.usgovcloudapi.net. "),
            "https://login.microsoftonline.us"
        );
        assert_eq!(
            entra_authority("acme.servicebus.chinacloudapi.cn"),
            "https://login.chinacloudapi.cn"
        );
        assert_eq!(
            entra_authority("https://dce.usgovvirginia-1.ingest.monitor.azure.us"),
            "https://login.microsoftonline.us"
        );
        assert_eq!(
            entra_authority("https://monitor.azure.cn"),
            "https://login.chinacloudapi.cn"
        );
        assert_eq!(
            entra_authority("usgovcloudapi.net.evil"),
            "https://login.microsoftonline.com"
        );
        assert_eq!(entra_authority("127.0.0.1"), "https://login.microsoftonline.com");
        assert_eq!(
            entra_authority("https://acme.servicebus.usgovcloudapi.net/.default"),
            "https://login.microsoftonline.us"
        );
    }

    /// A 401 or 403 refuses what was sent, as any 4xx does, and says it was the credentials, so egress can name them.
    #[test]
    fn a_refused_sign_in_is_a_rejection_that_says_so() {
        for status in [401, 403] {
            let e = IoError::of_status(status, String::new());
            assert!(e.is_rejection() && e.sign_in_refused(), "{status}");
        }
        for status in [400, 404, 429, 500] {
            assert!(!IoError::of_status(status, String::new()).sign_in_refused(), "{status}");
        }
    }
}
