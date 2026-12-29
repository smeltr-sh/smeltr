//! Kafka `Source` and `Destination` on `rdkafka`'s blocking clients (`BaseConsumer`, `BaseProducer`): no async runtime
//! in the data plane.

use crate::core::buffer::allocated;
use crate::sync::Mutex;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rdkafka::ClientContext;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::bindings;
use rdkafka::client::{DefaultClientContext, OAuthToken};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{IsError, KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Headers, Message};
use rdkafka::producer::{BaseProducer, DeliveryResult, Producer, ProducerContext};
use rdkafka::statistics::Statistics;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::io::pending::Pending;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    DestinationConfig, DestinationKind, KafkaDelivery, KafkaProps, KafkaSourceConfig, StopPosition, Tls,
};
use crate::io::{
    BatchCompletion, BatchId, CommitMap, Destination, IoError, OutgoingRecord, OwnedRecord, PartitionLag, Rejection,
    Source, SourceRecord, TopicPartition, Undelivered, Unsent,
};
use crate::metrics::MetricsHandle;

mod client;
mod entra;
mod kerberos;

pub use client::Clients;
pub use kerberos::cache_in_memory;

/// How long each of a reader's questions to the broker about where its waiting partitions start may take. While the
/// broker does not answer them, the reader asks again at most every `PLACE_RETRY_EVERY`.
const PLACE_TIMEOUT: Duration = Duration::from_secs(5);
const PLACE_RETRY_EVERY: Duration = Duration::from_secs(5);

/// How long a reader may go without reading before its topics leave the subscription, and the group gives their
/// partitions to members that read (`client::note_stalls`).
const READER_STALL_AFTER: Duration = Duration::from_secs(300);

/// How often a source's lag sampler pays for a broker round trip. The read positions are the client's own, but
/// `fetch_watermarks` has no batched form -- one call per assigned partition, every interval. E2's window is
/// minutes wide, so nothing needs this fresher than a chart does, and `leader::warnings` reads lag in ten-second
/// buckets: one bucket, one sample.
const LAG_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// Budget for one lag query. The sampler runs on its own thread, so a slow broker costs one late sample and nothing
/// on the reader. Dropping a source waits for the query in flight, so this also bounds that.
const LAG_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

// `session.timeout.ms`, `heartbeat.interval.ms` and `queued.min.messages` stay at librdkafka's defaults. The fetch
// sizes follow `fetch_bytes`. The producer's batch, linger and requests in flight stay at librdkafka's own; its record
// may be as large as the broker takes, and its batch is lowered to that where it is less (`message_ceiling`).
// Compression and security are the operator's, through `apply_props`.

/// What smeltr calls itself to a broker.
const CLIENT_ID: &str = "smeltr";

/// Budget for the question a destination asks its broker before its producer is built (`message_ceiling`). For a broker
/// that cannot answer in this time, the destination uses librdkafka's defaults. Each destination asks on its own egress
/// thread, so an unreachable broker delays only that destination.
const MESSAGE_CEILING_TIMEOUT: Duration = Duration::from_secs(5);

/// librdkafka's own `batch.size` and `message.max.bytes`. A producer keeps this batch unless its broker takes less.
const DEFAULT_BATCH_BYTES: usize = 1_000_000;

/// What librdkafka holds for each queued record beyond its payload and key, part of what the record costs
/// (`RecordCost::queued`). librdkafka's own bounds count payloads alone, or records whatever their size.
/// `per_message_overhead` keeps it true across librdkafka upgrades.
const MESSAGE_OVERHEAD_BYTES: usize = 225;

/// librdkafka's defaults for `message.copy.max.bytes` and `batch.num.messages`.
const DEFAULT_COPY_MAX_BYTES: usize = 0xffff;
const DEFAULT_BATCH_RECORDS: usize = 10_000;

/// The most bytes librdkafka writes for one record's own fields in a request, apart from its key, headers and payload
/// (`RD_KAFKAP_MESSAGE_V2_MAX_OVERHEAD`).
const REQUEST_RECORD_BYTES: usize = 36;

/// What librdkafka sets aside in a request for each piece it may be written in (`rd_segment_t`). A request has room
/// for one piece per two records it may carry, and ten more pieces.
const REQUEST_PIECE_BYTES: usize = 72;

/// How many batches' worth of a request's buffer is resident at most, where `message.max.bytes` allows a larger one.
/// librdkafka sizes the buffer up to `message.max.bytes` but fills only one batch of it. Measured, not read from
/// librdkafka: at an 8 MB limit and a 1 MB batch, a request held about twice its batch.
const REQUEST_BATCHES: usize = 2;

/// The most report events one `poll` runs after its timeout, so a producer whose reports never stop coming still
/// returns to its caller.
const REPORT_EVENTS_A_POLL: usize = 1024;

/// What a record costs the producer's share of its queue budget while librdkafka holds it, measured as the memory it
/// takes. librdkafka holds the record in its queue until its delivery report, and in the request that carries it until
/// the broker answers. Each request holds a buffer as large as `message.max.bytes`, up to `REQUEST_BATCHES` batches,
/// whenever it may copy payloads into it (`message.copy.max.bytes` above 0), and a record pays its share of it:
/// its fraction of a batch's bytes (`batch.size`) or of a batch's records (`batch.num.messages`), whichever is larger.
/// A compressed request also holds the compressed batch, which is never larger than what it compresses, since
/// librdkafka sends a batch uncompressed when compressing would grow it. `per_message_overhead` and
/// `requests_in_flight_hold_what_records_are_counted_at` keep this true across librdkafka upgrades.
#[derive(Clone, Copy, Debug)]
struct RecordCost {
    /// What one request allocates.
    request_bytes: usize,
    /// The most bytes of records one request carries: `batch.size`, within `message.max.bytes`.
    batch_bytes: usize,
    /// The most records one request carries: `batch.num.messages`.
    batch_records: usize,
    /// Whether the producer compresses its requests.
    compressed: bool,
}

impl RecordCost {
    /// Read from the producer's configuration, so call it after that sets `message.max.bytes`, `batch.size` and
    /// `batch.num.messages`.
    fn of(producer_config: &ClientConfig, compression: crate::io::settings::Compression) -> RecordCost {
        let size = |key, default: usize| {
            (producer_config.get(key))
                .and_then(|bytes| bytes.parse::<usize>().ok())
                .unwrap_or(default)
                .max(1)
        };
        let message_bytes = size("message.max.bytes", DEFAULT_BATCH_BYTES);
        let batch_records = size("batch.num.messages", DEFAULT_BATCH_RECORDS);
        let copies = producer_config
            .get("message.copy.max.bytes")
            .and_then(|bytes| bytes.parse::<usize>().ok())
            .unwrap_or(DEFAULT_COPY_MAX_BYTES)
            > 0;
        let batch_bytes = size("batch.size", DEFAULT_BATCH_BYTES).min(message_bytes);
        let buffer = if copies {
            message_bytes.min(REQUEST_BATCHES * batch_bytes)
        } else {
            (REQUEST_RECORD_BYTES * batch_records).min(message_bytes)
        };
        RecordCost {
            request_bytes: allocated(buffer + (batch_records / 2 + 10) * REQUEST_PIECE_BYTES),
            batch_bytes,
            batch_records,
            compressed: compression != crate::io::settings::Compression::None,
        }
    }

    /// What a record of this payload and key holds, queued and in its request.
    fn held(self, value: usize, key: usize) -> usize {
        Self::queued(value, key) + self.in_request(value, key)
    }

    /// What a record holds in librdkafka's queue.
    fn queued(value: usize, key: usize) -> usize {
        allocated(value + key + MESSAGE_OVERHEAD_BYTES)
    }

    /// What a record holds in the request that carries it.
    fn in_request(self, value: usize, key: usize) -> usize {
        let written = value + key + REQUEST_RECORD_BYTES;
        let by_bytes = written.saturating_mul(self.request_bytes).div_ceil(self.batch_bytes);
        let by_records = self.request_bytes.div_ceil(self.batch_records);
        let compressed = if self.compressed { allocated(written) } else { 0 };
        by_bytes.max(by_records).min(self.request_bytes) + compressed
    }
}

/// What one queued record carries back to its delivery report, packed into the integer librdkafka keeps with it, so
/// a record costs no allocation of its own: its batch's send-sequence, so the acknowledgment is attributed to the
/// batch, and its position in the rows the batch was handed over with, so a failure names it. A batch has fewer rows
/// than `u32` counts. What it holds is read back from the message itself.
fn sent(seq: Seq, row: usize) -> usize {
    ((seq as usize) << 32) | (row & 0xffff_ffff)
}

/// The send-sequence and row `sent` packed.
fn unpack(sent: usize) -> (Seq, usize) {
    ((sent >> 32) as Seq, sent & 0xffff_ffff)
}

/// A batch's send-sequence. Wraps: a sequence comes round again only after four billion hand-overs, long after its
/// batch has completed.
type Seq = u32;

/// The range librdkafka lets `message.max.bytes` take. A broker ceiling outside it is brought inside: a producer built
/// outside the range never comes up at all.
const MIN_MESSAGE_BYTES: usize = 1_000;
const MAX_MESSAGE_BYTES: usize = 1_000_000_000;

impl From<KafkaError> for IoError {
    fn from(e: KafkaError) -> IoError {
        if is_rejection(&e) {
            IoError::rejected(e.to_string())
        } else {
            IoError::transient(e.to_string())
        }
    }
}

/// Whether the broker looked at this record and refused it, as opposed to being unreachable or busy. An allowlist: an
/// unrecognized code is transient, which costs a stall but never discards a record.
fn is_rejection(e: &KafkaError) -> bool {
    let code = match e {
        KafkaError::MessageProduction(c) => *c,
        _ => return false,
    };
    matches!(
        code,
        RDKafkaErrorCode::MessageSizeTooLarge
            | RDKafkaErrorCode::InvalidTopic
            | RDKafkaErrorCode::UnknownTopic
            | RDKafkaErrorCode::UnknownTopicOrPartition
            | RDKafkaErrorCode::InvalidMessage
            | RDKafkaErrorCode::InvalidMessageSize
            | RDKafkaErrorCode::InvalidRecord
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed
    )
}

/// Whether a commit failed because the group rebalanced or the topic was deleted, so this consumer no longer owns what
/// it is committing. The records were delivered and the new owner resumes from the last commit, so the commit is
/// dropped rather than retried.
/// An allowlist: an unrecognized code stays an error.
fn is_stale_commit(e: &KafkaError) -> bool {
    let code = match e {
        KafkaError::ConsumerCommit(c) => *c,
        _ => return false,
    };
    matches!(
        code,
        RDKafkaErrorCode::IllegalGeneration
            | RDKafkaErrorCode::UnknownMemberId
            | RDKafkaErrorCode::RebalanceInProgress
            // The topic was deleted: its partitions leave this consumer at the next listing.
            | RDKafkaErrorCode::UnknownTopicOrPartition
    )
}

/// The pattern `topic` names, when it names one: a topic that starts with `^` reads every topic of the cluster whose
/// whole name matches it, as the `regex` crate reads it.
pub(crate) fn topic_pattern(topic: &str) -> Option<Result<regex::Regex, regex::Error>> {
    let pattern = topic.strip_prefix('^')?;
    Some(regex::Regex::new(&format!("^(?:{pattern})$")))
}

/// Checks operator-supplied literal properties against the linked librdkafka, one message per bad pair.
///
/// librdkafka is asked rather than a list kept here, so the check matches what this build supports, covers values as
/// well as names, and reports librdkafka's own message. One config per pair, so every bad property is named. Nothing
/// connects and no thread starts.
///
/// `credentials` is not checked here: its values are not knowable at save time, and probing with a placeholder
/// would refuse numeric and enum properties whose real value is fine. A typo there surfaces when the client is built
/// (`apply_props`).
pub(crate) fn validate_literal_props(props: &KafkaProps, what: &str, errors: &mut Vec<String>) {
    for (key, value) in &props.literal {
        let mut probe = ClientConfig::new();
        probe.set(key, value);
        if let Err(e) = probe.create_native_config() {
            errors.push(format!("{what} sets {key:?}: {e}"));
        }
    }

    // The loop above cannot catch this one. librdkafka marks a property whose value needs a compiled-in feature --
    // `compression.type` names the codecs it has -- but `sasl.mechanisms` is a plain string it accepts whatever it
    // links, choosing a provider only when a client is built. Asking here keeps the promise the rest of this function
    // makes.
    let literal = |key: &str| props.literal.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str());
    if kerberos::selects(literal) && !supports_gssapi() {
        errors.push(format!(
            "{what} sets SASL GSSAPI (Kerberos), which this build does not carry"
        ));
    }
}

/// A producer property librdkafka holds to idempotence: it refuses to build a producer whose value breaks the rule
/// (`rd_kafka_conf_finalize`), so a save refuses it first.
struct IdempotenceRule {
    /// The property's name, then its alias.
    names: &'static [&'static str],
    /// Whether `value`, as librdkafka reads it back, may stand on a producer that is idempotent or one that is not.
    allowed: fn(idempotent: bool, value: &str) -> bool,
    /// What the value must be, for a refusal to say.
    needs: &'static str,
}

/// librdkafka's own limit on requests in flight to one broker for an idempotent producer (`RD_KAFKA_IDEMP_MAX_INFLIGHT`).
const IDEMPOTENT_MAX_IN_FLIGHT: u32 = 5;

const IDEMPOTENCE_RULES: &[IdempotenceRule] = &[
    IdempotenceRule {
        names: &["max.in.flight.requests.per.connection", "max.in.flight"],
        allowed: |on, v| !on || v.parse::<u32>().is_ok_and(|n| n <= IDEMPOTENT_MAX_IN_FLIGHT),
        needs: "at most 5 on an idempotent destination",
    },
    IdempotenceRule {
        names: &["message.send.max.retries", "retries"],
        allowed: |on, v| !on || v != "0",
        needs: "at least 1 on an idempotent destination",
    },
    IdempotenceRule {
        names: &["queue.buffering.backpressure.threshold"],
        allowed: |on, v| !on || v == "1",
        needs: "1 on an idempotent destination",
    },
    IdempotenceRule {
        names: &["queuing.strategy"],
        allowed: |on, v| !on || v == "fifo",
        needs: "fifo on an idempotent destination",
    },
    IdempotenceRule {
        names: &["enable.gapless.guarantee"],
        allowed: |on, v| on || v == "false",
        needs: "false unless the destination is idempotent",
    },
];

/// For each property in `props` that librdkafka refuses on a producer with this `idempotent` setting, a sentence naming
/// the property and the value it needs. A value librdkafka cannot read at all is left to [`validate_literal_props`].
pub(crate) fn idempotence_refusals(props: &KafkaProps, idempotent: bool, what: &str) -> Vec<String> {
    let mut refused = Vec::new();
    for (key, value) in &props.literal {
        let Some(rule) = IDEMPOTENCE_RULES.iter().find(|r| r.names.contains(&key.as_str())) else {
            continue;
        };
        // Read back under the property's own name, so an alias and every spelling librdkafka takes are judged alike.
        let mut probe = ClientConfig::new();
        probe.set(key, value);
        let Ok(read) = probe.create_native_config().and_then(|c| c.get(rule.names[0])) else {
            continue;
        };
        if !(rule.allowed)(idempotent, &read) {
            refused.push(format!(
                "{what} sets {key:?} to {value:?}, which must be {}",
                rule.needs
            ));
        }
    }
    refused
}

/// The SASL mechanisms this build can select, in the order a form offers them. Every librdkafka build carries the
/// first four; GSSAPI needs a provider linked at build time (`supports_gssapi`).
pub(crate) fn available_sasl_mechanisms() -> Vec<&'static str> {
    let mut mechanisms = vec!["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"];
    if supports_gssapi() {
        mechanisms.push("GSSAPI");
    }
    mechanisms
}

/// Whether this build links a GSSAPI provider. `Cargo.toml` decides it per platform (its Kerberos section): Linux
/// links Cyrus SASL and krb5, Windows has SSPI with nothing linked, and no other target carries one. librdkafka's
/// `builtin.features` cannot say -- the cmake build defines `WITH_SASL_CYRUS` as 0 rather than leaving it undefined,
/// and that table tests `defined()`, so it lists `sasl_gssapi` on every build.
fn supports_gssapi() -> bool {
    cfg!(any(windows, target_os = "linux"))
}

/// Everything an operator configured about this client, over smeltr's own keys: the TLS it speaks,
/// then the properties.
///
/// One function, so a consumer and a producer cannot be set up differently. The properties come last because
/// `ClientConfig::set` keeps the last value: an operator's own TLS lists replace smeltr's (`crypto::KAFKA_TLS`).
/// Load-time validation refuses a property that names what the TLS settings also name.
fn apply_client_config(
    config: &mut ClientConfig,
    props: &KafkaProps,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
) -> Result<(), IoError> {
    apply_client_config_on(config, props, tls, secrets, entra::in_workload())
}

/// [`apply_client_config`] on a host that is, or is not, a pod with a workload identity.
fn apply_client_config_on(
    config: &mut ClientConfig,
    props: &KafkaProps,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    in_workload: bool,
) -> Result<(), IoError> {
    for (name, list) in crate::crypto::KAFKA_TLS {
        config.set(name, list);
    }
    apply_tls(config, tls, secrets)?;
    // Speaking no TLS of its own, librdkafka would trust the host's store alone. A client given its own roots keeps
    // them.
    let own_roots = props.literal.iter().any(|(k, _)| k.starts_with("ssl.ca."))
        || props.credentials.iter().any(|(k, _)| k.starts_with("ssl.ca."));
    let ssl = props
        .literal
        .iter()
        .any(|(k, v)| k == "security.protocol" && v.to_ascii_uppercase().ends_with("SSL"));
    if tls.is_none() && ssl && !own_roots {
        config.set("ssl.ca.pem", super::trust::pem(None)?);
    }
    // librdkafka asks a token endpoint over its own HTTPS client, which trusts nothing it is not given. A token
    // endpoint is a public identity provider, not the brokers, so it gets the platform's roots, and only where the
    // brokers do: a connector's private authorities are the brokers' business.
    let oidc = props
        .literal
        .iter()
        .any(|(k, v)| k == "sasl.oauthbearer.method" && v == "oidc");
    let own_https_roots = props.literal.iter().any(|(k, _)| k.starts_with("https.ca."))
        || props.credentials.iter().any(|(k, _)| k.starts_with("https.ca."));
    let workload = entra::workload_config(props).filter(|_| in_workload);
    if tls.is_none() && oidc && workload.is_none() && !own_https_roots {
        config.set("https.ca.pem", super::trust::pem(None)?);
    }
    apply_props(config, props, secrets)?;
    // smeltr gets the Kerberos ticket itself (`kerberos`), so librdkafka runs no `kinit`, which needs a shell.
    if kerberos::selected(config) {
        config.set("sasl.kerberos.min.time.before.relogin", "0");
    }
    if let Some(workload) = workload {
        // librdkafka's own sign-in steps aside, so it asks the client's context for each token.
        config
            .remove("sasl.oauthbearer.method")
            .remove("sasl.oauthbearer.metadata.authentication.type")
            .set("sasl.oauthbearer.config", workload);
    } else if let Some(query) = managed_identity_query(props, super::entra::managed_identity_client_id().as_deref()) {
        config.set("sasl.oauthbearer.config", query);
    }
    Ok(())
}

/// The `sasl.oauthbearer.config` a client signing in as the host's Azure managed identity takes, when the host names
/// which of its identities that is: Azure's own clients read `AZURE_CLIENT_ID` for a user-assigned identity, and so
/// does this one. `None` leaves the properties as they are: no managed identity, one the properties already name,
/// or a host naming none, which is its system-assigned identity.
fn managed_identity_query(props: &KafkaProps, client_id: Option<&str>) -> Option<String> {
    let client_id = client_id.map(str::trim).filter(|c| !c.is_empty())?;
    let literal = |key: &str| props.literal.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str());
    if literal("sasl.oauthbearer.metadata.authentication.type") != Some("azure_imds") {
        return None;
    }
    let config = literal("sasl.oauthbearer.config")?;
    let query = config.strip_prefix("query=").filter(|q| !q.contains(','))?;
    if query.split('&').any(|pair| pair.starts_with("client_id=")) {
        return None;
    }
    Some(format!("{config}&client_id={client_id}"))
}

/// Sets the inline PEM properties the connector's TLS carries. librdkafka reads each of these from memory, so
/// nothing is written to the worker's disk. The chain and key come through `trust::presented`, so one librdkafka
/// could not read is refused in the words every other client uses, before any handshake.
///
/// The security protocol is not set here: the TLS says what this client presents and trusts, not whether SASL is
/// also in play, and load-time validation has already refused TLS of the connector's own under a protocol that
/// negotiates none.
fn apply_tls(config: &mut ClientConfig, tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<(), IoError> {
    let Some(tls) = tls else { return Ok(()) };
    config.set("ssl.ca.pem", super::trust::pem(Some(tls))?);
    if let Some(presented) = super::trust::presented(tls, secrets)? {
        config.set("ssl.certificate.pem", presented.chain_pem);
        config.set("ssl.key.pem", presented.key_pem);
    }
    Ok(())
}

/// Applies an operator's librdkafka properties, resolving the credentials against what this worker holds. One it
/// cannot obtain is an error, not a skipped property: a credential silently dropped would look exactly like a broker
/// refusing it.
fn apply_props(config: &mut ClientConfig, props: &KafkaProps, secrets: &HeldSecrets) -> Result<(), IoError> {
    for (k, v) in &props.literal {
        config.set(k, v);
    }
    for (k, reference) in &props.credentials {
        config.set(
            k,
            super::held(secrets, reference, &format!("kafka property {k:?}"), "value")?,
        );
    }
    Ok(())
}

/// A Kafka source: its topics, read through the deployment's shared client (`client`) under ordinary group
/// membership, so the group's members share the partitions. `KafkaSourceConfig::start` places each partition the group
/// hands over (`client::resolve_starts`); `stop`, when set, ends each partition at it. Offsets are keyed by
/// `io::TopicPartition`, so topics sharing a partition number commit independently.
pub struct KafkaSource {
    client: Arc<client::Client>,
    /// What this source, its fills and the client thread share: its fill queues, what its batches read, its partitions,
    /// and what the group did to them.
    slot: Arc<client::Slot>,
    topic: String,
    /// Where each partition ends, before the record there. `None` never ends.
    stop: Option<StopPosition>,
    /// When `place_waiting` may next ask the broker.
    place_retry_at: Instant,
    /// Placing the waiting partitions failing.
    place_failing: crate::logs::Relog,
    /// Commits dropped because the group had moved on (`is_stale_commit`).
    stale_commits: crate::logs::Relog,
    /// The broker's latest word on this source's commits: `Ok` once one landed or was dropped as stale, the refusal
    /// otherwise. `commit` answers with it, so a refusal is reported on every call until a later commit lands.
    commit_verdict: Result<(), KafkaError>,
    /// Where it asks for the writers' schemas its payloads name, where they are Avro.
    avro: Option<crate::io::avro::AvroReader>,
}

/// The `__source` fields a Kafka source reads beside each record's payload, in the order it pushes them.
pub(crate) const FIELDS: &[(&str, crate::core::column::DataType)] = &[
    ("__source.topic", crate::core::column::DataType::Str),
    ("__source.partition", crate::core::column::DataType::I64),
    ("__source.offset", crate::core::column::DataType::I64),
    ("__source.time", crate::core::column::DataType::DateTime),
    ("__source.headers", crate::core::column::DataType::Variant),
];

/// Writes `msg`'s headers as one variant object onto `out`, when `keep` asks for them, and returns whether a value was
/// not UTF-8. A header with no value is left out.
fn headers_of(msg: &impl Message, keep: bool, out: &mut Vec<u8>) -> Option<bool> {
    out.clear();
    keep.then(|| {
        let headers = msg.headers();
        let pairs = headers
            .iter()
            .flat_map(|h| h.iter())
            .filter_map(|h| Some((h.key, h.value?)));
        crate::io::chunk::text_object(out, pairs)
    })
}

/// What a Kafka source's batches read and have not committed: each partition's batches in flight, keyed by the last
/// offset each read there. A partition commits through an offset once every batch holding its records up to it is
/// done (`io::pending`, in order), under the assignment they were read in: a partition the group moves away drops its
/// batches, since a commit there would move its new owner's offset back.
#[derive(Default)]
pub struct Offsets {
    partitions: HashMap<TopicPartition, Pending<i64, ()>>,
}

impl Offsets {
    /// `batch` holds `records`, each partition's in order. A record read at no offset is not committed.
    pub fn read(&mut self, batch: BatchId, records: &[SourceRecord]) {
        let mut read = Vec::new();
        fn at(r: &SourceRecord) -> (Option<std::borrow::Cow<'_, str>>, Option<i64>) {
            (r.text("__source.topic"), r.int("__source.partition"))
        }
        for run in records.chunk_by(|a, b| at(a) == at(b)) {
            let Some(last) = run.iter().filter_map(|r| r.int("__source.offset")).max() else {
                continue;
            };
            let (topic, partition) = at(&run[0]);
            // A partition is read as the `i32` Kafka numbers it with.
            let partition = partition.and_then(|p| i32::try_from(p).ok()).unwrap_or(0);
            read.push((
                TopicPartition::new(Arc::from(topic.as_deref().unwrap_or_default()), partition),
                last,
            ));
        }
        self.hold(batch, &read);
    }

    /// `batch` read each partition of `read` through its offset. A partition's batches are held in the order they
    /// read it.
    pub(crate) fn hold(&mut self, batch: BatchId, read: &[(TopicPartition, i64)]) {
        for (tp, last) in read {
            let pending = self.partitions.entry(tp.clone()).or_default();
            pending.open(*last, ());
            pending.hold(batch, *last);
            pending.end(*last);
        }
    }

    /// The group moved `tp` away: nothing read from it before now commits.
    pub fn lose(&mut self, tp: &TopicPartition) {
        self.partitions.remove(tp);
    }

    /// The batches in `done` are done: the offset each partition now commits through, where it moved.
    pub fn done(&mut self, done: &[BatchId]) -> CommitMap {
        let mut through = CommitMap::new();
        for (tp, pending) in &mut self.partitions {
            for &batch in done {
                pending.done(batch);
            }
            if let Some((last, ())) = pending.take_in_order().pop() {
                through.insert(tp.clone(), last);
            }
        }
        self.partitions.retain(|_, pending| !pending.is_empty());
        through
    }

    /// Whether every batch handed over is committed or lost.
    pub fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    /// How many done batches read something that waits to commit behind an earlier batch of its partition.
    pub fn waiting(&self) -> usize {
        let batches: HashSet<BatchId> = self.partitions.values().flat_map(Pending::waiting).collect();
        batches.len()
    }
}

impl KafkaSource {
    /// A source on a client of its own, speaking `tls`.
    pub fn new(config: &KafkaSourceConfig, tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<KafkaSource, IoError> {
        KafkaSource::open(config, tls, secrets, &Arc::new(Clients::default()))
    }

    /// `true` while this source owns partitions, every one is at its stop, and its fill queues hold nothing a fill
    /// left. Always `false` with no stop.
    pub fn is_exhausted(&self) -> bool {
        if self.stop.is_none() {
            return false;
        }
        let done = {
            let state = self.slot.lock();
            !state.owned.is_empty()
                && (state.owned.values()).all(|at| matches!(at, client::Partition::Placed { at_stop: true, .. }))
        };
        done && self.slot.left() == 0
    }

    /// A source on the client in `clients` that its configuration and `tls` call for.
    pub fn open(
        config: &KafkaSourceConfig,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        clients: &Arc<Clients>,
    ) -> Result<KafkaSource, IoError> {
        if config.topics.is_empty() {
            return Err(IoError::transient("a source must name at least one topic".to_string()));
        }
        let avro = (config.avro.as_ref())
            .map(|a| crate::io::avro::AvroReader::new(a, tls, secrets))
            .transpose()?;
        let (client, slot) = clients.attach(config, tls, secrets)?;
        Ok(KafkaSource {
            avro,
            client,
            slot,
            topic: config.topics[0].clone(),
            stop: config.stop,
            place_retry_at: Instant::now(),
            place_failing: crate::logs::Relog::new(),
            stale_commits: crate::logs::Relog::new(),
            commit_verdict: Ok(()),
        })
    }

    fn consumer(&self) -> Arc<BaseConsumer<client::Routes>> {
        self.client.consumer()
    }

    /// Settles this source for its client's resize once a commit covers everything it handed over, and rebuilds the
    /// client once every source on it has settled (`Client::resize_if_settled`).
    fn settle_if_due(&mut self) -> Result<(), IoError> {
        if !self.slot.offsets.lock().is_empty() {
            return Ok(());
        }
        {
            let mut state = self.slot.lock();
            if !state.settling {
                return Ok(());
            }
            state.settled = true;
        }
        self.client.resize_if_settled()
    }

    /// The reader is reading. A source whose reader had stopped goes back into the subscription.
    fn touch(&self) {
        if self.slot.touch() {
            tracing::info!(
                name: "reader_resumed", target: "sources",
                topic = %self.topic,
                "a Kafka source's reader is reading again; its topics rejoin the subscription"
            );
            self.client.routes.changed();
        }
    }

    /// Places the partitions that wait for their start, asking the broker at most every `PLACE_RETRY_EVERY` while it
    /// does not answer.
    fn place_waiting(&mut self) {
        if Instant::now() < self.place_retry_at {
            return;
        }
        let Err(e) = self.slot.place_waiting(&self.consumer()) else {
            self.place_failing.clear();
            return;
        };
        self.place_retry_at = Instant::now() + PLACE_RETRY_EVERY;
        crate::retry_failed!(
            self.place_failing.fail_due(e.to_string()),
            name: "placement_failed", target: "sources",
            "a source could not place every partition it was assigned, and does not read the rest until it can; trying again",
            group = %self.client.routes.group(), topic = %self.topic
        );
    }

    /// Hands `tpl` to librdkafka with the consumer's own queue as the reply queue, so the broker's answer comes back
    /// through the client thread's `poll` as an offset-commit event, which the client hands to
    /// `Routes::commit_callback`. The client's own asynchronous commit mode names no reply queue, and librdkafka
    /// then posts the answer only to a legacy callback the client never registers: nobody would hear it.
    fn commit_async(&self, tpl: &TopicPartitionList) -> Result<(), KafkaError> {
        let consumer = self.consumer();
        let rk = consumer.client().native_ptr();
        // SAFETY: `rk` is the live client `consumer` holds, and `tpl` outlives the call, which copies the list
        // before it returns. The queue handle is one more reference to the consumer queue, taken and released here;
        // the answer goes to the queue itself, which lives as long as the consumer.
        let err = unsafe {
            let queue = bindings::rd_kafka_queue_get_consumer(rk);
            if queue.is_null() {
                return Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::UnknownGroup));
            }
            let err = bindings::rd_kafka_commit_queue(rk, tpl.ptr(), queue, None, std::ptr::null_mut());
            bindings::rd_kafka_queue_destroy(queue);
            err
        };
        if err.is_error() {
            Err(KafkaError::ConsumerCommit(err.into()))
        } else {
            Ok(())
        }
    }

    /// One commit's answer. A landed commit ends a stale burst; a stale one is dropped and goes to the stale-commit
    /// log; anything else is a refusal, kept as the verdict and handed back to the call that read it.
    fn settle_commit(&mut self, answer: Result<(), KafkaError>) -> Option<KafkaError> {
        self.commit_verdict = match answer {
            Ok(()) => {
                crate::recovered!(
                    self.stale_commits.clear(),
                    name: "commit_current", target: "sources",
                    "commits are landing again after some were dropped while the consumer group rebalanced",
                    topic = %self.topic
                );
                Ok(())
            }
            // Dropped, not failed: the group moved on and these partitions are no longer this consumer's. Failing would
            // pause the source over an ordinary rebalance and gain nothing: these batches are already gone from the
            // source's books, so the commit cannot be tried again.
            Err(e) if is_stale_commit(&e) => {
                if let Some(due) = self.stale_commits.fail_due(e.to_string()) {
                    tracing::info!(
                        name: "commit_stale", target: "sources",
                        topic = %self.topic,
                        error = due.error,
                        "dropping an offset commit: the consumer group rebalanced and these partitions are no \
                         longer this consumer's. Their new owner resumes from the last committed offset, so \
                         records between it and here are redelivered rather than lost."
                    );
                }
                Ok(())
            }
            Err(e) => Err(e),
        };
        self.commit_verdict.clone().err()
    }
}

impl Drop for KafkaSource {
    /// Leaves the client: its topics leave the subscription. The last source to leave closes the client.
    fn drop(&mut self) {
        self.client.detach(&self.slot);
    }
}

impl Source for KafkaSource {
    fn waiting(&self) -> usize {
        self.slot.offsets.lock().waiting()
    }

    /// Every partition this source owns.
    fn assigned_partitions(&self) -> Vec<(String, i32)> {
        self.slot.lock().owned.keys().cloned().collect()
    }

    /// Serves the source, then fills a batch as a transform thread does, waiting up to `timeout` for records.
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        let deadline = Instant::now() + timeout;
        loop {
            self.serve()?;
            let filled = self.client.routes.fill(&self.slot, batch, max_rows, max_bytes);
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !filled.records.is_empty() || remaining.is_zero() {
                return Ok(filled.records);
            }
            self.slot.arrived.wait(remaining);
        }
    }

    fn filler(&self) -> Option<Arc<dyn crate::io::Fill>> {
        Some(Arc::new(client::Filler {
            routes: self.client.routes.clone(),
            slot: Arc::downgrade(&self.slot),
        }))
    }

    /// Settles it for a resize, brings it back from keeping its membership, places its waiting partitions, pauses those
    /// its fills found at their stop, and asks the registry for the Avro schemas they found records naming. What it
    /// changes that lets fills take again wakes them.
    fn serve(&mut self) -> Result<(), IoError> {
        self.settle_if_due()?;
        self.touch();
        let (asks, wake) = {
            let mut state = self.slot.lock();
            if let Some(e) = state.fatal.clone() {
                return Err(e.into());
            }
            let resume = std::mem::take(&mut state.keeping);
            if resume || std::mem::take(&mut state.resync) {
                self.slot.sync(&self.consumer(), &state)?;
            }
            (std::mem::take(&mut state.asks), resume)
        };
        if wake {
            self.slot.wake_fillers();
        }
        self.place_waiting();
        if asks.is_empty() {
            return Ok(());
        }
        // Only an Avro source's fills ask.
        let Some(avro) = self.avro.as_mut() else {
            return Ok(());
        };
        for (i, &id) in asks.iter().enumerate() {
            if let Err(e) = avro.ask(id) {
                // Asked again on the next turn: the registry may answer then.
                self.slot.lock().asks.extend_from_slice(&asks[i..]);
                return Err(e);
            }
        }
        self.slot.wake_fillers();
        Ok(())
    }

    /// Reads on from what it committed, in place: closing it would take its topics out of the group.
    fn read_again(&mut self, _given_up: &[(BatchId, u64)]) -> Result<super::GivenBack, IoError> {
        self.slot.read_again(&self.consumer())?;
        Ok(super::GivenBack::Lost(0))
    }

    /// Pauses every partition this source owns, and each one the group assigns while blocked. The client keeps
    /// polling, so a block is not an eviction and a rebalance.
    fn block(&mut self) -> Result<(), IoError> {
        self.client.routes.set_aside(&self.slot);
        let mut state = self.slot.lock();
        state.blocked = true;
        self.slot.sync(&self.consumer(), &state)
    }

    fn held(&mut self, max_rows: usize) -> Vec<SourceRecord> {
        self.slot.held(max_rows)
    }

    /// Whether fills copy each record's headers from now on.
    fn keep_headers(&mut self, keep: bool) {
        self.slot.lock().keep_headers = keep;
    }

    fn release(&mut self) -> Result<(), IoError> {
        {
            let mut state = self.slot.lock();
            state.blocked = false;
            self.slot.sync(&self.consumer(), &state)?;
        }
        // What the fill queues held while it was blocked woke nobody.
        self.slot.wake_fillers();
        Ok(())
    }

    /// Pauses every partition this source owns until it is next served. The client thread serves the group's
    /// rebalances and the poll interval, so there is nothing more to serve here. What arrives anyway waits in its
    /// fill queues.
    fn keep_membership(&mut self, timeout: Duration) -> Result<(), IoError> {
        self.settle_if_due()?;
        self.touch();
        self.client.routes.set_aside(&self.slot);
        {
            let mut state = self.slot.lock();
            if !state.keeping {
                state.keeping = true;
                self.slot.sync(&self.consumer(), &state)?;
            }
        }
        if !timeout.is_zero() {
            std::thread::sleep(timeout);
        }
        Ok(())
    }

    /// What the client's sampler measured of this source since the last call. Never a broker round trip on this
    /// thread.
    fn lag(&mut self) -> Vec<PartitionLag> {
        std::mem::take(&mut self.slot.lock().lag)
    }

    /// Hands the commit to the client and returns at once. The broker's answer arrives through the client thread's
    /// `poll`, and a later call reads it: a refusal reaches the caller late, on the call that reads it whatever else
    /// that call reads, and stays the answer until a commit lands. Several commits may be in flight, and across a
    /// coordinator change an older one may land after a newer one, so the committed offset can step back until the
    /// next lands. A commit unanswered when the client closes is read by nobody: closing waits for it to land, and one
    /// that does not is a dropped commit like any other, its records redelivered from the commit before it.
    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        let answers = std::mem::take(&mut self.slot.lock().commit_results);
        // A refusal among this call's answers is this call's even when a later answer landed, so every refused
        // commit is reported once; the verdict keeps the latest word for the calls after.
        let mut refused = None;
        for answer in answers {
            if let Some(e) = self.settle_commit(answer) {
                refused = Some(e);
            }
        }
        let through = self.slot.offsets.lock().done(done);
        let mut tpl = TopicPartitionList::new();
        {
            let state = self.slot.lock();
            for (tp, offset) in &through {
                // The rest are their new owner's to commit.
                if let Some(client::Partition::Placed { tag, .. }) =
                    state.owned.get(&(tp.topic.to_string(), tp.partition))
                {
                    // Kafka commits the next offset to read; `through` holds the last processed one.
                    tpl.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(offset + 1))?;
                    // The tag travels with every commit: the next owner reads from it which `start` the offset descends
                    // from, and under which deployed commit.
                    if let Some(mut e) = tpl.find_partition(&tp.topic, tp.partition) {
                        e.set_metadata(tag.clone());
                    }
                }
            }
        }
        // Nothing to commit sends nothing: an empty list is an error to the client.
        if tpl.count() > 0 {
            // `Ok` here means handed to the client, not committed; only the callback's answer counts as committed.
            // The client's close waits for a commit in flight, so a resize may follow this one.
            if let Err(e) = self.commit_async(&tpl)
                && let Some(e) = self.settle_commit(Err(e))
            {
                refused = Some(e);
            }
        }
        self.settle_if_due()?;
        match refused {
            Some(e) => Err(e.into()),
            None => self.commit_verdict.clone().map_err(IoError::from),
        }
    }

    /// Why this source reads nothing, if another source reads one of its topics in its group; otherwise the client's
    /// most recent connectivity error (E4), `None` once a fetch or an assignment has proven it reachable since.
    fn connection_error(&self) -> Option<String> {
        self.slot
            .lock()
            .refused
            .clone()
            .or_else(|| self.client.routes.last_error())
    }
}

/// Per-batch delivery accounting for the producer. `ProducerContext`'s default `delivery` callback is a no-op, and the
/// runtime commits only once a batch is acknowledged (design doc, Runtime stages), so each record's answer is recorded
/// here.
#[derive(Default)]
struct Completion {
    /// Unreported records per send-sequence. Keyed by sequence rather than batch id: records are counted before they
    /// are queued, and the hand-over is sealed under its batch after.
    outstanding: HashMap<Seq, u64>,
    /// Sealed sequences and their batch ids. A sequence not here is still accumulating and must not be reported
    /// complete.
    sealed: HashMap<Seq, BatchId>,
    /// What each sequence's records that did not land said.
    failed: HashMap<Seq, Failed>,
    /// Sequences a hand-over that failed part way left records queued under. Its batch goes again whole, under a
    /// sequence of its own, so what is reported for these answers for nothing.
    abandoned: HashSet<Seq>,
    /// Sealed and wholly reported, waiting to be returned.
    done: Vec<BatchCompletion>,
}

/// What a sequence's records that did not land said.
#[derive(Default)]
struct Failed {
    /// The rows that may land if sent again, under the first such failure.
    undelivered: Option<Undelivered>,
    /// The records the broker refuses however often they are sent, for the destination's answer to `Refused`.
    refused: Vec<Rejection>,
}

/// Why a record did not land.
enum Failure {
    /// It may land if sent again.
    Undelivered(String),
    /// It never will, as sent (`is_rejection`).
    Refused(String),
}

impl Completion {
    /// Row `row` of sequence `seq` was not delivered, for `failure`. It counts as reported once `reported` takes it.
    fn failed(&mut self, seq: Seq, row: usize, failure: Failure) {
        if !self.abandoned.contains(&seq) {
            let failed = self.failed.entry(seq).or_default();
            match failure {
                Failure::Undelivered(why) => failed
                    .undelivered
                    .get_or_insert_with(|| Undelivered {
                        error: IoError::transient(format!("a produced message failed to deliver: {why}")),
                        rows: Vec::new(),
                    })
                    .rows
                    .push(row),
                Failure::Refused(reason) => failed.refused.push(Rejection::of(&[], row, reason)),
            }
        }
    }

    /// `records` of sequence `seq` were reported, delivered or `failed`.
    fn reported(&mut self, seq: Seq, records: u64) {
        if let Some(n) = self.outstanding.get_mut(&seq) {
            *n = n.saturating_sub(records);
        }
        self.settle(seq);
    }

    /// A sequence completes once it is sealed and has nothing outstanding; either can happen last. One abandoned is
    /// forgotten once nothing of it is outstanding.
    fn settle(&mut self, seq: Seq) {
        if self.outstanding.get(&seq).is_some_and(|n| *n > 0) {
            return;
        }
        if self.abandoned.remove(&seq) {
            self.outstanding.remove(&seq);
            return;
        }
        if let Some(batch) = self.sealed.remove(&seq) {
            self.outstanding.remove(&seq);
            let failed = self.failed.remove(&seq).unwrap_or_default();
            self.done.push(BatchCompletion {
                batch,
                rejections: failed.refused,
                throttled: false,
                undelivered: failed.undelivered,
            });
        }
    }

    /// The hand-over under `seq` failed part way, and its batch goes again whole.
    fn abandon(&mut self, seq: Seq) {
        self.failed.remove(&seq);
        self.abandoned.insert(seq);
        self.settle(seq);
    }
}

/// How often librdkafka reports its own statistics.
///
/// A window is reset every time it is reported (`rd_avg_rollover`), so the interval costs no throttle time -- a longer
/// one reports the same total in fewer, larger pieces. What it does decide is how sharply the queue gauge tracks a
/// destination filling up, which is why this is close to the heartbeat rather than far above it.
const STATS_INTERVAL: Duration = Duration::from_secs(2);

/// Publish what librdkafka reports about this producer.
///
/// Summed across brokers and partitions rather than labeled by either. A `broker` label would multiply every series
/// by the size of the cluster, which is not this topology's to bound, and the question an operator asks is whether
/// this destination is being held back -- not by which node.
fn publish_stats(stats: &Statistics, destination: &str, metrics: &MetricsHandle) {
    // Broker-enforced quota throttling (KIP-13): the time brokers delayed handling this producer's requests. It is
    // Kafka's whole backpressure signal, and it reaches a client as latency rather than as a refusal.
    //
    // A window covers the interval since it was last reported, so its `sum` is a delta and accumulates. It is in
    // milliseconds.
    let throttled: i64 = stats
        .brokers
        .values()
        .filter_map(|b| b.throttle.as_ref())
        .map(|w| w.sum)
        .sum();
    metrics.incr_seconds(
        "smeltr_destination_throttled_seconds_total",
        &[("destination", destination)],
        throttled.max(0) as f64 / 1e3,
    );

    // What the queue budget bounds, as librdkafka currently holds it: waiting for a partition, and ready to transmit.
    // Partition -1 is the internal unassigned queue, which a message leaves for a real partition, so nothing is
    // counted twice.
    let buffered: u64 = stats
        .topics
        .values()
        .flat_map(|t| t.partitions.values())
        .map(|p| p.msgq_bytes + p.xmit_msgq_bytes)
        .sum();
    metrics.gauge(
        "smeltr_destination_buffered_bytes",
        &[("destination", destination)],
        buffered as f64,
    );

    // The link as the producer sees it: the mean round trip over the brokers that answered a request this interval.
    // The queue budget divided by this round trip is the most the producer can deliver each second, so the leader draws
    // the round trip beside the queue.
    let answered: Vec<i64> = stats
        .brokers
        .values()
        .filter_map(|b| b.rtt.as_ref())
        .filter(|w| w.cnt > 0)
        .map(|w| w.avg)
        .collect();
    if !answered.is_empty() {
        let micros = answered.iter().sum::<i64>() as f64 / answered.len() as f64;
        metrics.gauge(
            "smeltr_destination_rtt_seconds",
            &[("destination", destination)],
            micros / 1e6,
        );
    }
}

/// A `DeliveryTracker`'s own id, never reused, so a tally a thread kept for one producer is never applied to another.
#[derive(Clone, Copy, PartialEq, Eq)]
struct TrackerId(u64);

impl TrackerId {
    fn next() -> TrackerId {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        TrackerId(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

thread_local! {
    /// The records this thread's poll reported, by producer and sequence, until the poll applies them to the
    /// producer's `Completion` under one lock: librdkafka reports each record on its own, and a lock for each would
    /// have every thread that polls wait on the others.
    static REPORTED: std::cell::RefCell<Vec<(TrackerId, Seq, u64)>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[derive(Clone)]
struct DeliveryTracker {
    /// Which producer's reports a thread's tally holds ([`REPORTED`]).
    id: TrackerId,
    state: Arc<Mutex<Completion>>,
    metrics: MetricsHandle,
    /// This destination's own label, as every `smeltr_destination_*` series carries it.
    destination: String,
    reach: Arc<Mutex<Reach>>,
    /// Whether this producer sends gzip to Event Hubs, whose Basic and Standard tiers refuse it.
    gzip_to_event_hubs: bool,
    /// The destination's topics, whose partition counts each statistics report sets. Weak, so the destination alone
    /// owns its topic handles and destroys them before the producer.
    topics: std::sync::Weak<Mutex<Topics>>,
    /// The span the destination was built in, which names it: librdkafka calls back on its own threads, outside it.
    about: tracing::Span,
}

/// Whether the producer reaches a broker, as its callbacks tell it.
///
/// A connection error alone does not make a destination unreachable: one broker of several can be down while the rest
/// take every record. So an error counts only while the latest statistics show no broker up, and the next statistics
/// that show one clear it. Statistics come every `STATS_INTERVAL`, sent or not, so an idle destination recovers too.
#[derive(Default)]
struct Reach {
    /// The latest connection error since a broker was last seen up.
    error: Option<String>,
    /// Whether the latest statistics showed a broker up. `false` until the first arrive.
    up: bool,
}

impl Reach {
    /// What `KafkaDestination::connection_error` reads.
    fn unreachable(&self) -> Option<String> {
        if self.up { None } else { self.error.clone() }
    }
}

/// The global errors that say the producer could not reach a broker. Every other global error is about something
/// once connected, and reaches egress through a delivery report.
fn is_connection_error(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::SSL
                | RDKafkaErrorCode::Authentication
        )
    )
}

/// Whether a snapshot shows a broker this producer is connected to. The client's own internal and logical brokers
/// are left out: they report a state without ever touching the network.
fn any_broker_up(stats: &Statistics) -> bool {
    stats
        .brokers
        .values()
        .any(|b| matches!(b.source.as_str(), "configured" | "learned") && b.state == "UP")
}

/// A line librdkafka said, from its facility `fac`. It is said inside the span of the client it is about; the span
/// gives the line its class and names its source or destination.
pub(super) fn librdkafka_said(level: rdkafka::config::RDKafkaLogLevel, fac: &str, message: &str) {
    use rdkafka::config::RDKafkaLogLevel as Said;
    match level {
        Said::Emerg | Said::Alert | Said::Critical | Said::Error => {
            tracing::error!(target: "librdkafka", facility = fac, "{message}")
        }
        Said::Warning => tracing::warn!(target: "librdkafka", facility = fac, "{message}"),
        Said::Notice | Said::Info => tracing::info!(target: "librdkafka", facility = fac, "{message}"),
        Said::Debug => tracing::debug!(target: "librdkafka", facility = fac, "{message}"),
    }
}

impl ClientContext for DeliveryTracker {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: rdkafka::config::RDKafkaLogLevel, fac: &str, message: &str) {
        self.about.in_scope(|| librdkafka_said(level, fac, message));
    }

    fn generate_oauth_token(&self, config: Option<&str>) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        entra::token(config)
    }

    /// Runs on librdkafka's own thread, not egress's. `MetricsHandle` is two `Arc`s over a locked registry, so both
    /// may write.
    fn stats(&self, stats: Statistics) {
        publish_stats(&stats, &self.destination, &self.metrics);
        if let Some(topics) = self.topics.upgrade() {
            topics.lock().count_partitions(&stats);
        }
        let mut reach = self.reach.lock();
        reach.up = any_broker_up(&stats);
        if reach.up {
            reach.error = None;
        }
    }

    /// Seen within seconds, where a record sent to an unreachable broker fails only once `message.timeout.ms` runs
    /// out. The most recent error wins, as on a Kafka source's client (`client::Routes`).
    fn error(&self, error: KafkaError, reason: &str) {
        if is_connection_error(&error) {
            self.reach.lock().error = Some(format!("{error}: {reason}"));
        }
    }
}

impl ProducerContext for DeliveryTracker {
    type DeliveryOpaque = usize;

    fn delivery(&self, result: &DeliveryResult<'_>, sent: Self::DeliveryOpaque) {
        let (seq, row) = unpack(sent);
        let failure = result.as_ref().err().map(|(e, _)| {
            let why = match e {
                KafkaError::MessageProduction(RDKafkaErrorCode::UnsupportedForMessageFormat)
                    if self.gzip_to_event_hubs =>
                {
                    format!("{e}. The namespace does not take gzip; set compression to none")
                }
                _ => e.to_string(),
            };
            if is_rejection(e) {
                Failure::Refused(why)
            } else {
                Failure::Undelivered(why)
            }
        });
        if let Some(failure) = failure {
            self.state.lock().failed(seq, row, failure);
        }
        REPORTED.with_borrow_mut(|tally| match tally.last_mut() {
            Some((id, at, n)) if *id == self.id && *at == seq => *n += 1,
            _ => tally.push((self.id, seq, 1)),
        });
    }
}

/// A Kafka producer, which any thread may hand records to: librdkafka takes records from many threads at once.
///
/// `BaseProducer`, not `ThreadedProducer`: the threaded one's background poll races `poll_completions` for the same
/// delivery events. Nothing polls this producer except `send` and `poll_completions`.
pub struct KafkaDestination {
    /// The topics it sends to. Before `producer`, so its handles are destroyed before the producer they belong to.
    topics: Arc<Mutex<Topics>>,
    /// Whether it spreads the records without a key itself, one partition for each hand-over ([`spreads`]).
    spread: bool,
    producer: BaseProducer<DeliveryTracker>,
    default_topic: Arc<str>,
    /// The next hand-over's send-sequence. Each hand-over takes its own, so every record of one batch shares one tag.
    seq: AtomicU32,
    /// How its rows are written, if they are written as Avro. One hand-over at a time encodes: the writer keeps the
    /// schemas it registered.
    avro: Option<Mutex<crate::io::avro::AvroWriter>>,
    /// What librdkafka holds of each record: what its egress queue takes with the row ([`Destination::sending_cost`]).
    cost: RecordCost,
    /// The Kerberos ticket the producer signs in with, renewed while this lives. Last, so it outlives the producer.
    _ticket: Option<kerberos::Held>,
}

/// Whether a Kafka destination under `partitioner` spreads the records without a key itself, one partition for each
/// hand-over. librdkafka's random partitioners send every record without a key to one partition at a time, under one
/// lock that every thread handing over waits on; spreading by hand-over spreads them as evenly.
fn spreads(partitioner: Option<&str>) -> bool {
    partitioner.is_none_or(|p| p.ends_with("random"))
}

/// The topics a Kafka destination sends to: a librdkafka handle for each, and each topic's partition count. The count
/// comes from librdkafka's statistics, so a hand-over never waits on the network for it.
#[derive(Default)]
struct Topics {
    by_name: HashMap<Arc<str>, Topic>,
}

impl Topics {
    /// Takes each topic's partition count from `stats`, where it has one.
    fn count_partitions(&mut self, stats: &Statistics) {
        for (name, topic) in &mut self.by_name {
            if let Some(n) = partition_count(stats, name) {
                topic.partitions = Some(n);
            }
        }
    }
}

/// How many partitions `stats` says `topic` has, not counting the unassigned one, -1. `None` until librdkafka has the
/// topic's metadata: until then its statistics list only -1.
fn partition_count(stats: &Statistics, topic: &str) -> Option<u32> {
    let partitions = stats.topics.get(topic)?.partitions.keys().filter(|&&p| p >= 0).count();
    u32::try_from(partitions).ok().filter(|&n| n > 0)
}

struct Topic {
    handle: TopicHandle,
    partitions: Option<u32>,
}

/// A librdkafka topic handle. A record produced with it names its topic without librdkafka looking the name up under
/// the client's write lock, which every thread handing over would wait on.
struct TopicHandle(std::ptr::NonNull<bindings::rd_kafka_topic_t>);

// SAFETY: librdkafka's topic handles are reference counted and may be used from any thread.
unsafe impl Send for TopicHandle {}
// SAFETY: as for `Send`: librdkafka locks what a handle shares.
unsafe impl Sync for TopicHandle {}

impl Drop for TopicHandle {
    fn drop(&mut self) {
        // SAFETY: the handle came from `rd_kafka_topic_new` and is destroyed once, here.
        unsafe { bindings::rd_kafka_topic_destroy(self.0.as_ptr()) }
    }
}

/// librdkafka's `RD_KAFKA_PARTITION_UA`, a macro the bindings leave out: passed as the partition, it has the partitioner
/// place the record.
const PARTITION_UNASSIGNED: i32 = -1;

/// Where a record goes: its topic's handle and its partition, which is [`PARTITION_UNASSIGNED`] when the partitioner
/// chooses.
#[derive(Clone, Copy)]
struct Placement {
    /// Valid while the destination lives: its topics are never removed.
    topic: std::ptr::NonNull<bindings::rd_kafka_topic_t>,
    partition: i32,
}

/// A hand-over's records bound for one topic and partition, in the order they were handed over. librdkafka takes them
/// in one call ([`KafkaDestination::produce`]). Their librdkafka messages point into the rows the group was built from,
/// for `'a`.
struct Group<'a> {
    at: Placement,
    messages: Vec<bindings::rd_kafka_message_t>,
    rows_live: std::marker::PhantomData<&'a [u8]>,
}

impl<'a> Group<'a> {
    fn new(at: Placement) -> Self {
        Group {
            at,
            messages: Vec::new(),
            rows_live: std::marker::PhantomData,
        }
    }

    /// Adds `out`, row `row` of hand-over `seq`. `record.doc_id` is ignored. `key` is the partition key, and routing a
    /// document id into it would change partitioning and ordering on every Kafka destination in a deployment that
    /// only meant to turn on Elasticsearch dedupe.
    fn push(&mut self, seq: Seq, row: usize, out: OutgoingRecord<'a>) {
        let (key, key_len) = out
            .key
            .map_or((std::ptr::null_mut(), 0), |k| (k.as_ptr().cast_mut().cast(), k.len()));
        self.messages.push(bindings::rd_kafka_message_t {
            err: bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR,
            rkt: std::ptr::null_mut(),
            partition: 0,
            payload: out.value.as_ptr().cast_mut().cast(),
            len: out.value.len(),
            key,
            key_len,
            offset: 0,
            _private: rdkafka::util::IntoOpaque::into_ptr(sent(seq, row)),
        });
    }

    /// How many of the group's records are not queued, when librdkafka was offered the first `tried` of them.
    fn unqueued(&self, tried: usize) -> usize {
        let refused = self.messages[..tried]
            .iter()
            .filter(|m| m.err != bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR);
        refused.count() + self.messages.len() - tried
    }
}

/// What a Kafka source's client is first sized to hold for each byte a fetch brings over the wire, once the fetch
/// arrives, until it measures what its own records take (`client::Routes::stats`): the decompressed records,
/// librdkafka's own record for each (`FETCHED_RECORD_BYTES`), and the slack of the buffers it decompresses into, which
/// grow by three quarters at a time. A fetch's size counts wire bytes, so compression is what multiplies it. lz4
/// records of about 270 bytes measured 8.7 times the bytes fetched for them.
const FETCH_EXPANSION: usize = 12;

/// What librdkafka allocates for each record it fetches: its op, header and fetch member, 304 bytes in 2.16, in
/// jemalloc's 320-byte size class.
const FETCHED_RECORD_BYTES: usize = 320;

/// The least a fetch request may carry: librdkafka refuses one below `message.max.bytes`, which is 1,000,000 unless
/// the operator's `props` set it.
fn least_fetch_request_bytes(props: &KafkaProps) -> usize {
    props
        .literal
        .iter()
        .find(|(key, _)| key == "message.max.bytes")
        .and_then(|(_, bytes)| bytes.parse().ok())
        .unwrap_or(DEFAULT_BATCH_BYTES)
}

/// How many brokers a client's bootstrap list names, at least one.
fn named_brokers(brokers: &str) -> usize {
    brokers.split(',').filter(|b| !b.trim().is_empty()).count().max(1)
}

/// The bytes a decompressed buffer can hold for each four bytes of records in it: librdkafka grows it by three quarters
/// of its size at a time, so it can hold three quarters more than its records, seven quarters in all.
const DECOMPRESS_SLACK_QUARTERS: usize = 7;

/// How a Kafka source's client is sized from its `fetch_bytes`: the request it asks of each broker, its queue's bounds,
/// and the most it holds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ClientSizing {
    fetch_bytes: usize,
    /// How many brokers the bootstrap list names. A cluster with more brokers than the list names fetches from each of
    /// them, and can hold more than [`ClientSizing::ceiling`].
    brokers: usize,
    /// The least a fetch request may carry ([`least_fetch_request_bytes`]).
    least: usize,
    /// What the client holds for each byte a fetch brings over the wire, once it arrives: [`FETCH_EXPANSION`], or
    /// more once the client measured more.
    expansion: usize,
    /// The fill queues each source's queue is split over (`client::FillQueue`), at least one.
    fill_queues: usize,
}

/// The sizing of a client that names no brokers and has no `fetch_bytes`, as a client's routes are before it is built.
impl Default for ClientSizing {
    fn default() -> Self {
        Self {
            fetch_bytes: 0,
            brokers: 1,
            least: DEFAULT_BATCH_BYTES,
            expansion: FETCH_EXPANSION,
            fill_queues: 1,
        }
    }
}

impl ClientSizing {
    pub(crate) fn of(config: &KafkaSourceConfig) -> Self {
        Self {
            fetch_bytes: config.fetch_bytes,
            brokers: named_brokers(&config.brokers),
            least: least_fetch_request_bytes(&config.props),
            expansion: FETCH_EXPANSION,
            fill_queues: 1,
        }
    }

    /// This sizing, for sources whose queue is split over `fill queues`.
    pub(crate) fn split_over(self, fill_queues: usize) -> Self {
        Self {
            fill_queues: fill_queues.max(1),
            ..self
        }
    }

    /// This sizing, for records that take `expansion` times the bytes fetched for them.
    fn expanding(self, expansion: usize) -> Self {
        Self { expansion, ..self }
    }

    /// Bytes one fetch request to one broker may carry. Half of the client's ceiling is for the fetches in flight, one
    /// per broker, each taking `expansion` times the bytes it carried over the wire once it arrives.
    fn request(self) -> usize {
        (self.fetch_bytes / 2 / (self.brokers * self.expansion)).max(self.least)
    }

    /// The decompressed payload the librdkafka queue behind one fill queue may hold before librdkafka stops fetching for
    /// it. The fill queues together hold a quarter of `fetch_bytes` once their buffers' slack is counted, and each gets
    /// its share of that. librdkafka's own record for each message takes the other quarter
    /// ([`ClientSizing::queue_records`], at [`FETCHED_RECORD_BYTES`] each), and both bounds can be full at once.
    fn queue_payload_bytes(self) -> usize {
        self.fetch_bytes / DECOMPRESS_SLACK_QUARTERS / self.fill_queues
    }

    /// The records the librdkafka queue behind one fill queue may hold before librdkafka stops fetching for it: its share of as many as a
    /// quarter of `fetch_bytes` holds at [`FETCHED_RECORD_BYTES`] each, within librdkafka's range for
    /// `queued.min.messages`.
    fn queue_records(self) -> usize {
        (self.fetch_bytes / 4 / FETCHED_RECORD_BYTES / self.fill_queues).clamp(1, 10_000_000)
    }

    /// The most the client holds for one of its sources: that source's fill queues, together at half of `fetch_bytes`
    /// with the records and buffers behind them. Only the queues' bounds stop a fetch, so every queue and the fetches
    /// in flight can be full at once.
    pub(crate) fn queue(self) -> usize {
        self.fetch_bytes / 2
    }

    /// The most the client holds in fetches, whatever its sources: the fetch in flight to each broker, at `expansion`
    /// times the fetch's wire bytes.
    pub(crate) fn in_flight(self) -> usize {
        self.brokers * self.request() * self.expansion
    }

    /// The most [`ClientSizing::ceiling`] can exceed `fetch_bytes` by, whatever `fetch_bytes` is: the least request in
    /// flight to each broker, at `expansion` times the request's wire bytes.
    pub(crate) fn floor(self) -> usize {
        self.brokers * self.least * self.expansion
    }
}

/// The Kafka message ceiling: the topic's effective `max.message.bytes`, asked before the producer is built, with
/// where it came from. What the topic set, else what the broker gives every topic: one DescribeConfigs on the topic
/// answers both, since the broker fills in its default where the topic set nothing, and says which it was. `None`
/// when it is not readable: an ACL that refuses Describe, a broker too old for the call, or no answer in time.
fn message_ceiling(base: &ClientConfig, topic: &str) -> Option<(usize, &'static str)> {
    let admin: AdminClient<DefaultClientContext> = base.create().ok()?;
    entra::sign_in_unpolled(admin.inner(), base.get("sasl.oauthbearer.config"));
    let wanted = [ResourceSpecifier::Topic(topic)];
    let options = AdminOptions::new().request_timeout(Some(MESSAGE_CEILING_TIMEOUT));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    let answers = runtime.block_on(admin.describe_configs(wanted.iter(), &options)).ok()?;
    answers.into_iter().flatten().find_map(|resource| {
        resource.entries.iter().find_map(|entry| {
            if entry.name != "max.message.bytes" {
                return None;
            }
            let value = entry.value.as_deref()?.parse::<usize>().ok()?;
            let from = match entry.source {
                rdkafka::admin::ConfigSource::DynamicTopic => "topic",
                _ => "broker",
            };
            Some((value, from))
        })
    })
}

/// The `message.max.bytes` and `batch.size` for a broker that takes requests up to `ceiling`: a record as large as it
/// takes, and a batch no larger than librdkafka's own. Both are brought inside the range librdkafka accepts, since a
/// producer outside it never builds.
fn request_sizes(ceiling: usize) -> (usize, usize) {
    let message = ceiling.clamp(MIN_MESSAGE_BYTES, MAX_MESSAGE_BYTES);
    (message, message.min(DEFAULT_BATCH_BYTES))
}

impl KafkaDestination {
    /// Destination `d`, its producer's queue bounded at `queue_most`, counting into `metrics` as `d`. Panics when `d`
    /// is not a Kafka destination.
    pub fn new(
        d: &DestinationConfig,
        queue_most: usize,
        metrics: MetricsHandle,
        secrets: &HeldSecrets,
        records: Option<&crate::io::settings::Records>,
    ) -> Result<KafkaDestination, IoError> {
        let DestinationKind::Kafka(config) = &d.kind else {
            panic!("destination {} is not a Kafka destination", d.id)
        };
        let id = d.id;
        let mut producer_config = ClientConfig::new();
        producer_config
            .set("bootstrap.servers", &config.brokers)
            // Idempotent only when asked: an idempotent producer keeps at most five requests in flight and, at
            // librdkafka 2.12 to 2.16, sends about one batch a round trip while its broker thread spins a core, so a
            // link 200ms away carries a fifth of what it can. Without it a retried produce may duplicate a record, as
            // a batch smeltr sends again already may (at-least-once), or reorder it against its neighbors.
            .set(
                "enable.idempotence",
                (config.delivery == KafkaDelivery::Idempotent).to_string(),
            )
            .set("acks", config.delivery.acks().as_property())
            // The egress queue in front of this one takes what librdkafka holds of each record with its row
            // (`sending_cost`), so it keeps this queue within `queue_most`, the most the egress queue may hold.
            // `queue.buffering.max.kbytes` only keeps librdkafka's own 1 GB
            // default from being the bound if egress's charge ever falls short; a full producer queue fails the
            // hand-over (`produce`).
            .set("queue.buffering.max.kbytes", (queue_most / 1024).to_string())
            // The egress queue bounds the records by their bytes, so librdkafka's limit on their count, 100,000 by
            // default, is never what stops a link with a long round trip from having as many records in flight as the
            // buffer has room for.
            .set("queue.buffering.max.messages", i32::MAX.to_string())
            .set("client.id", CLIENT_ID);
        // From the destination's own field; the passthrough reserves `compression.type`.
        producer_config.set("compression.type", config.compression.as_property());
        if let Some(level) = config.compression.level() {
            producer_config.set("compression.level", level.to_string());
        }
        // Broker-enforced throttling and the producer queue's depth are reported nowhere else; see `publish_stats`.
        producer_config.set("statistics.interval.ms", STATS_INTERVAL.as_millis().to_string());
        apply_client_config(&mut producer_config, &config.props, d.tls.as_ref(), secrets)?;
        // Before `message_ceiling`, whose client signs in too.
        let ticket = kerberos::hold(&producer_config)?;
        // `batch.size`, `linger.ms` and `max.in.flight.requests.per.connection` stay at librdkafka's own unless the
        // operator sets them. Pacing bounds what is in flight through `produce`, and measures its round trip from
        // handover to delivery report, so a longer linger would wait inside the round trip it measures. A record may
        // be as large as the broker takes, and a broker that takes less than librdkafka's batch lowers it, since it
        // refuses a request over its ceiling. An operator's own `batch.size` or `message.max.bytes` stands. Asked
        // before the producer exists, because librdkafka fixes its sizes when a client is built, and under the
        // producer's own configuration, so a secured broker answers.
        let (ceiling, ceiling_from) =
            message_ceiling(&producer_config, &config.default_topic).unwrap_or((DEFAULT_BATCH_BYTES, "default"));
        let (message_bytes, batch_bytes) = request_sizes(ceiling);
        for (key, bytes) in [("message.max.bytes", message_bytes), ("batch.size", batch_bytes)] {
            if producer_config.get(key).is_none() {
                producer_config.set(key, bytes.to_string());
            }
        }
        let avro = (config.avro.as_ref())
            .map(|r| crate::io::avro::AvroWriter::new(r, d.tls.as_ref(), secrets, records))
            .transpose()?;
        let cost = RecordCost::of(&producer_config, config.compression);
        let topics = Arc::default();
        let tracker = DeliveryTracker {
            id: TrackerId::next(),
            state: Arc::new(Mutex::new(Completion::default())),
            metrics,
            destination: id.to_string(),
            reach: Arc::default(),
            gzip_to_event_hubs: config.service == crate::io::settings::KafkaService::EventHubs
                && matches!(config.compression, crate::io::settings::Compression::Gzip(_)),
            topics: Arc::downgrade(&topics),
            about: tracing::Span::current(),
        };
        let spread = spreads(producer_config.get("partitioner"));
        let producer: BaseProducer<DeliveryTracker> = producer_config.create_with_context(tracker)?;
        tracing::info!(
            name: "message_ceiling", target: "destinations",
            topic = %config.default_topic,
            ceiling_bytes = ceiling,
            ceiling_from,
            message_bytes,
            batch_bytes,
            "sized the producer's requests for its broker"
        );
        // The first token now, so the first delivery does not wait on a sign-in. Later ones come through its polls.
        entra::sign_in_unpolled(producer.client(), producer_config.get("sasl.oauthbearer.config"));
        Ok(KafkaDestination {
            producer,
            default_topic: Arc::from(config.default_topic.as_str()),
            seq: AtomicU32::new(0),
            avro: avro.map(Mutex::new),
            cost,
            topics,
            spread,
            _ticket: ticket,
        })
    }
}

impl KafkaDestination {
    /// Give up on the batch handed over under `seq`, with `unsent` of its records not queued: it goes again whole, so
    /// what is already queued of it answers for nothing. Returns `e`.
    fn abandon(&self, seq: Seq, unsent: u64, e: IoError) -> IoError {
        self.uncount(seq, unsent);
        self.producer.context().state.lock().abandon(seq);
        e
    }

    /// Takes `records` of `seq` that will never be reported off the count `send` makes up front.
    fn uncount(&self, seq: Seq, records: u64) {
        let mut state = self.producer.context().state.lock();
        if let Some(n) = state.outstanding.get_mut(&seq) {
            *n = n.saturating_sub(records);
        }
        state.settle(seq);
    }

    /// Queues `group` with librdkafka in one call. Returns the records refused before queuing, by row, each with why.
    /// An error stops the hand-over and says how many of the group's records it left unqueued.
    fn produce(&self, group: &mut Group) -> Result<Vec<(usize, IoError)>, (usize, IoError)> {
        let mut refused = Vec::new();
        let mut from = 0;
        while from < group.messages.len() {
            let pending = &mut group.messages[from..];
            let count = std::ffi::c_int::try_from(pending.len()).unwrap_or(std::ffi::c_int::MAX);
            // SAFETY: `group.at.topic` is a handle of `self.topics`, which outlive every hand-over; `count` messages
            // from `pending`'s start are initialized; librdkafka copies each value and key (`RD_KAFKA_MSG_F_COPY`)
            // before it returns, while the rows they point into are borrowed; the opaque is a number, which librdkafka
            // hands back without reading.
            unsafe {
                bindings::rd_kafka_produce_batch(
                    group.at.topic.as_ptr(),
                    group.at.partition,
                    bindings::RD_KAFKA_MSG_F_COPY,
                    pending.as_mut_ptr(),
                    count,
                )
            };
            // `count` came from `c_int::try_from(len)`, so it is not negative, and a non-negative `c_int` fits a usize.
            let tried = from + count as usize;
            for message in &group.messages[from..tried] {
                match RDKafkaErrorCode::from(message.err) {
                    RDKafkaErrorCode::NoError => {}
                    // Egress's memory account charges what librdkafka holds (`sending_cost`) and keeps it within the
                    // bound of librdkafka's queue, so a full queue means the charge fell short. A hand-over never
                    // waits on the network: this one fails, and egress hands it over again.
                    RDKafkaErrorCode::QueueFull => {
                        self.producer.context().metrics.incr(
                            "smeltr_destination_client_full_total",
                            &[("destination", &self.producer.context().destination)],
                            1,
                        );
                        return Err((group.unqueued(tried), self.client_full()));
                    }
                    // Refused synchronously, before queuing: a rejection of this record (`is_rejection`), distinct
                    // from a delivery failure reported through `DeliveryTracker`. No callback will come for it.
                    code => {
                        let e: IoError = KafkaError::MessageProduction(code).into();
                        if !e.is_rejection() {
                            return Err((group.unqueued(tried), e));
                        }
                        // librdkafka hands the opaque back unchanged and it was made from `sent(seq, row)`, so casting it back gives
                        // that value.
                        refused.push((unpack(message._private as usize).1, e));
                    }
                }
            }
            from = tried;
        }
        Ok(refused)
    }

    /// Runs delivery reports for up to `timeout`. librdkafka reports the records it sent together in one event, and
    /// `BaseProducer::poll` runs at most one event once `timeout` is spent, so this polls again without waiting, for as
    /// long as a poll runs a report.
    fn poll(&self, timeout: Duration) {
        self.poll_once(timeout);
        for _ in 0..REPORT_EVENTS_A_POLL {
            if self.poll_once(Duration::ZERO) == 0 {
                return;
            }
        }
    }

    /// Polls for up to `timeout`, runs at most one report event, and applies what it reported under one lock. Returns
    /// how many records it reported.
    fn poll_once(&self, timeout: Duration) -> u64 {
        self.producer.poll(timeout);
        let id = self.producer.context().id;
        // Another producer's reports are ones its drop ran, after its last poll: nothing will apply them.
        let mine: Vec<(Seq, u64)> = REPORTED.with_borrow_mut(|tally| {
            tally
                .drain(..)
                .filter(|(of, ..)| *of == id)
                .map(|(_, seq, n)| (seq, n))
                .collect()
        });
        if mine.is_empty() {
            return 0;
        }
        let mut state = self.producer.context().state.lock();
        mine.iter()
            .map(|&(seq, n)| {
                state.reported(seq, n);
                n
            })
            .sum()
    }

    /// Where hand-over `seq` sends its records for `topic`: the topic's handle, made on its first record, and the
    /// partition for the records without a key: one for the whole hand-over, chosen by a hash of its number, or
    /// [`PARTITION_UNASSIGNED`], which leaves them to librdkafka's partitioner because the operator chose one or the
    /// topic's partitions are not known yet (librdkafka's statistics report them: [`Topics::count_partitions`]).
    fn placement(&self, seq: Seq, topic: &str) -> Result<Placement, IoError> {
        let mut topics = self.topics.lock();
        let found = match topics.by_name.get(topic) {
            Some(found) => found,
            None => {
                let name = std::ffi::CString::new(topic).map_err(KafkaError::from)?;
                // SAFETY: the producer's handle is live, and `name` outlives the call, which copies it.
                let made = unsafe {
                    bindings::rd_kafka_topic_new(
                        self.producer.client().native_ptr(),
                        name.as_ptr(),
                        std::ptr::null_mut(),
                    )
                };
                let Some(made) = std::ptr::NonNull::new(made) else {
                    // SAFETY: reads this thread's last librdkafka error, which `rd_kafka_topic_new` set.
                    let code = unsafe { bindings::rd_kafka_last_error() };
                    return Err(KafkaError::MessageProduction(code.into()).into());
                };
                let entry = Topic {
                    handle: TopicHandle(made),
                    partitions: None,
                };
                topics.by_name.entry(Arc::from(topic)).or_insert(entry)
            }
        };
        let (handle, partitions) = (found.handle.0, found.partitions);
        let partition = match partitions {
            // The partition follows a hash of the hand-over's number, so a topic that gets every other hand-over still
            // reaches all its partitions. The high 32 bits of the hash's u64 fit a u32.
            Some(n) if self.spread => {
                i32::try_from((u64::from(seq).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as u32 % n)
                    .unwrap_or(PARTITION_UNASSIGNED)
            }
            _ => PARTITION_UNASSIGNED,
        };
        Ok(Placement {
            topic: handle,
            partition,
        })
    }

    /// Why a hand-over fails when the Kafka client's queue cannot take its records.
    fn client_full(&self) -> IoError {
        IoError::transient(format!(
            "destination {}: the Kafka client's queue is full",
            self.default_topic
        ))
    }
}

/// One row in Avro's binary encoding with its schema's place, or why it is refused.
type AvroEncoded<'r> = Result<(usize, Cow<'r, [u8]>), String>;

/// Each of `rows`, the Avro transform wrote, encoded.
fn avro_encoded<'r>(avro: &mut crate::io::avro::AvroWriter, rows: &'r [OwnedRecord]) -> Vec<AvroEncoded<'r>> {
    (rows.iter())
        .map(|row| match &row.unfit {
            Some(why) => Err(why.clone()),
            None => avro.encoded(row.record_of, &row.value),
        })
        .collect()
}

/// The topic `row` goes to.
fn topic_of<'a>(row: &'a OwnedRecord, default_topic: &'a str) -> &'a str {
    row.placement.as_deref().unwrap_or(default_topic)
}

/// Each of `rows`, the Avro transform wrote, framed with its schema's id, or why it is refused. `Waits` if a schema is
/// not yet registered for its topic: registering waits on the registry ([`register`]).
fn avro_values(
    avro: &mut crate::io::avro::AvroWriter,
    default_topic: &str,
    rows: &[OwnedRecord],
) -> Result<Vec<Result<Vec<u8>, String>>, Unsent> {
    let encoded = avro_encoded(avro, rows);
    let registered = (rows.iter().zip(&encoded)).all(|(row, e)| {
        e.as_ref().is_err()
            || e.as_ref()
                .is_ok_and(|(at, _)| avro.registered(topic_of(row, default_topic), *at))
    });
    if !registered {
        return Err(Unsent::Waits);
    }
    Ok((rows.iter().zip(encoded))
        .map(|(row, encoded)| encoded.and_then(|(at, value)| avro.framed(topic_of(row, default_topic), at, &value)))
        .collect())
}

/// Registers the schema of each of `rows`, the Avro transform wrote, for its topic. An error means the registry may
/// answer later.
fn register(avro: &mut crate::io::avro::AvroWriter, default_topic: &str, rows: &[OwnedRecord]) -> Result<(), IoError> {
    for (row, encoded) in rows.iter().zip(avro_encoded(avro, rows)) {
        if let Ok((at, _)) = encoded {
            avro.register(topic_of(row, default_topic), at)?;
        }
    }
    Ok(())
}

impl Destination for KafkaDestination {
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent> {
        let mut rejections = Vec::new();
        let encoded = match &self.avro {
            Some(avro) => Some(avro_values(&mut avro.lock(), &self.default_topic, rows)?),
            None => None,
        };
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        // Counted up front, once: a delivery report can fire under a queue-full poll in `produce`, and decrementing a
        // record not yet counted would complete the batch early.
        let sendable = |i: &usize| rows[*i].unfit.is_none() && encoded.as_ref().is_none_or(|e| e[*i].is_ok());
        let to_send = (0..rows.len()).filter(sendable).count() as u64;
        if to_send > 0 {
            self.producer.context().state.lock().outstanding.insert(seq, to_send);
        }
        // Counted up front and neither queued nor taken off the count yet.
        let mut unsent = to_send;
        let mut groups: Vec<Group> = Vec::new();
        let mut placed: Option<(&str, Placement)> = None;
        for (i, row) in rows.iter().enumerate() {
            if let Some(why) = &row.unfit {
                rejections.push(Rejection::of(rows, i, why.clone()));
                continue;
            }
            let mut out = row.as_outgoing();
            if let Some(encoded) = &encoded {
                match &encoded[i] {
                    Ok(value) => out.value = value,
                    Err(why) => {
                        rejections.push(Rejection::of(rows, i, why.clone()));
                        continue;
                    }
                }
            }
            let topic = out.placement.unwrap_or(&self.default_topic);
            // Looked up once per topic a hand-over sends to: a lock per record is the contention this avoids.
            let place = match placed {
                Some((at, place)) if at == topic => Ok(place),
                _ => self
                    .placement(seq, topic)
                    .inspect(|&place| placed = Some((topic, place))),
            };
            let place = match place {
                Ok(place) => place,
                // Refused before queuing: this record is refused, and the batch goes on without it.
                Err(e) if e.is_rejection() => {
                    self.uncount(seq, 1);
                    unsent -= 1;
                    rejections.push(Rejection::of(rows, i, e.message));
                    continue;
                }
                // Nothing of the batch is queued yet.
                Err(e) => return Err(Unsent::Failed(self.abandon(seq, unsent, e))),
            };
            // Records with a key go where the partitioner puts their key.
            let at = Placement {
                partition: if out.key.is_some() {
                    PARTITION_UNASSIGNED
                } else {
                    place.partition
                },
                ..place
            };
            // A record joins only its topic's latest group: records with and without a key can share a partition,
            // and groups are queued one after another, so joining an earlier group would put the record ahead of
            // records handed over before it.
            let latest = groups.iter_mut().rev().find(|g| g.at.topic == at.topic);
            match latest.filter(|g| g.at.partition == at.partition) {
                Some(group) => group.push(seq, i, out),
                None => {
                    let mut group = Group::new(at);
                    group.push(seq, i, out);
                    groups.push(group);
                }
            }
        }
        for mut group in groups {
            unsent -= group.messages.len() as u64;
            match self.produce(&mut group) {
                Ok(refused) => {
                    if !refused.is_empty() {
                        self.uncount(seq, refused.len() as u64);
                    }
                    for (i, e) in refused {
                        rejections.push(Rejection::of(rows, i, e.message));
                    }
                }
                // The batch goes again whole, so what is already queued of it answers for nothing.
                Err((unqueued, e)) => return Err(Unsent::Failed(self.abandon(seq, unsent + unqueued as u64, e))),
            }
        }
        {
            let mut state = self.producer.context().state.lock();
            state.sealed.insert(seq, batch);
            // A batch acknowledged before it was sealed, or one that sent nothing, is already done.
            state.settle(seq);
        }
        self.poll(Duration::ZERO);
        Ok(rejections)
    }

    /// Registers each new Avro schema `rows` are written with, for its topic.
    fn prepare(&self, rows: &[OwnedRecord]) -> Result<(), IoError> {
        match &self.avro {
            Some(avro) => register(&mut avro.lock(), &self.default_topic, rows),
            None => Ok(()),
        }
    }

    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        self.poll(Duration::ZERO);
        Ok(std::mem::take(&mut self.producer.context().state.lock().done))
    }

    /// Set by the producer's own error callback, which `poll_completions` runs.
    fn connection_error(&self) -> Option<String> {
        self.producer.context().reach.lock().unreachable()
    }

    /// What librdkafka holds of each record, queued and in its request, until it is delivered.
    fn sending_cost(&self) -> Option<crate::io::SendingCost> {
        let cost = self.cost;
        Some(Arc::new(move |rows: &[OwnedRecord]| {
            (rows.iter().map(OwnedRecord::as_outgoing))
                .map(|out| cost.held(out.value.len(), out.key.map_or(0, <[u8]>::len)))
                .sum()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id::DestId;
    use crate::io::settings::{Acks, KafkaDestinationConfig, StartPosition};
    use rdkafka::consumer::ConsumerContext;
    use rdkafka::producer::BaseRecord;

    /// The egress queue budget these tests build a destination with.
    const TEST_QUEUE_BYTES: usize = 64 * 1024 * 1024;

    /// `config` as destination 7, with no TLS and a 30-second stall.
    fn destination(config: KafkaDestinationConfig) -> DestinationConfig {
        DestinationConfig {
            refused: Default::default(),
            id: DestId::new(7),
            name: "d".into(),
            kind: DestinationKind::Kafka(config),
            on_reject: crate::plan::config::Answer::Block,
            tls: None,
            stall_after: Duration::from_secs(30),
        }
    }

    fn at(topic: &Arc<str>, partition: i32, offset: i64) -> SourceRecord {
        SourceRecord::of_topic(b"x", &Arc::clone(topic), partition, offset)
    }

    /// A partition commits through an offset once every batch holding its records up to it is done, whatever the
    /// other partitions' batches do.
    #[test]
    fn a_partition_commits_through_every_done_batch_before_its_first_outstanding_one() {
        let topic: Arc<str> = Arc::from("t");
        let mut offsets = Offsets::default();
        offsets.read(1, &[at(&topic, 0, 10), at(&topic, 1, 5)]);
        offsets.read(2, &[at(&topic, 0, 11), at(&topic, 1, 6)]);
        offsets.read(3, &[at(&topic, 1, 7)]);
        let tp = |partition| TopicPartition::new(Arc::clone(&topic), partition);

        assert_eq!(
            offsets.done(&[2, 3]),
            CommitMap::new(),
            "batch 1 holds both partitions back"
        );
        assert_eq!(
            offsets.waiting(),
            2,
            "batches 2 and 3 wait on batch 1, batch 2 once for both its partitions"
        );
        assert_eq!(offsets.done(&[1]), CommitMap::from([(tp(0), 11), (tp(1), 7)]));
        assert!(offsets.is_empty());
        assert_eq!(offsets.waiting(), 0);
        offsets.read(4, &[at(&topic, 0, 12)]);
        offsets.read(5, &[at(&topic, 1, 8)]);
        assert_eq!(
            offsets.done(&[5]),
            CommitMap::from([(tp(1), 8)]),
            "partition 1 waits on nothing of partition 0"
        );
    }

    /// A partition the group moves away commits nothing read under the assignment it had, done or not.
    #[test]
    fn a_lost_partition_commits_nothing_read_before_it_moved() {
        let topic: Arc<str> = Arc::from("t");
        let tp = |partition| TopicPartition::new(Arc::clone(&topic), partition);
        let mut offsets = Offsets::default();
        offsets.read(1, &[at(&topic, 0, 10), at(&topic, 1, 5)]);
        offsets.read(2, &[at(&topic, 0, 11)]);
        offsets.lose(&tp(0));
        assert_eq!(offsets.done(&[1, 2]), CommitMap::from([(tp(1), 5)]));
        assert!(offsets.is_empty(), "nothing waits on the lost partition");
    }

    /// A record may be as large as the broker takes, and a batch is librdkafka's own unless the broker takes less. A
    /// ceiling outside what librdkafka accepts at all is brought inside it.
    #[test]
    fn a_record_is_as_large_as_the_broker_takes_and_a_batch_no_larger_than_librdkafkas() {
        assert_eq!(request_sizes(8 << 20), (8 << 20, DEFAULT_BATCH_BYTES));
        assert_eq!(
            request_sizes(DEFAULT_BATCH_BYTES),
            (DEFAULT_BATCH_BYTES, DEFAULT_BATCH_BYTES)
        );
        assert_eq!(request_sizes(500_000), (500_000, 500_000));
        assert_eq!(request_sizes(0), (MIN_MESSAGE_BYTES, MIN_MESSAGE_BYTES));
        assert_eq!(request_sizes(usize::MAX), (MAX_MESSAGE_BYTES, DEFAULT_BATCH_BYTES));
    }

    /// This process's resident memory, read from `/proc/self/status`.
    #[cfg(target_os = "linux")]
    fn resident() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
        line.split_whitespace().nth(1).unwrap().parse::<usize>().unwrap() * 1024
    }

    /// What a queued record costs is no more than `RecordCost::queued` counts it at: librdkafka's own share of a
    /// record, and its delivery tag, measured as the resident memory a queue of one-byte records takes. Queued for a
    /// broker that is never reached, so every record stays queued. A librdkafka that holds more per record fails it.
    /// Linux only, and read from `/proc/self/status`, which is this test's alone because nextest runs each test in a
    /// process of its own, as `tests/adversarial-memory-tests.rs` does.
    #[cfg(target_os = "linux")]
    #[test]
    fn per_message_overhead() {
        const RECORDS: usize = 500_000;
        let tracker = DeliveryTracker {
            id: TrackerId::next(),
            state: Arc::default(),
            metrics: MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test"),
            destination: "test".into(),
            reach: Arc::default(),
            gzip_to_event_hubs: false,
            topics: std::sync::Weak::new(),
            about: tracing::Span::none(),
        };
        let producer: BaseProducer<DeliveryTracker> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("queue.buffering.max.messages", i32::MAX.to_string())
            .set("queue.buffering.max.kbytes", i32::MAX.to_string())
            .set("message.timeout.ms", "600000")
            .create_with_context(tracker)
            .unwrap();
        let before = resident();
        for seq in 0..RECORDS {
            let record = BaseRecord::<(), [u8], _>::with_opaque_to("t", sent(seq as Seq, 0)).payload(b"x");
            producer.send(record).map_err(|(e, _)| e).unwrap();
        }
        let per_record = (resident() - before) / RECORDS;
        assert!(
            per_record <= RecordCost::queued(1, 0),
            "a queued one-byte record holds {per_record} bytes, where it is counted at {}",
            RecordCost::queued(1, 0)
        );
        eprintln!("a queued one-byte record holds {per_record} bytes");
    }

    /// The cost of a record to a producer that does not compress, at librdkafka's default request sizes.
    fn uncompressed() -> RecordCost {
        RecordCost::of(&ClientConfig::new(), crate::io::settings::Compression::None)
    }

    /// At librdkafka's defaults a request allocates 1,000,000 bytes and room for 5,010 pieces, rounded up by a
    /// quarter: 1,700,900 bytes. A record pays its queued copy, rounded up by a quarter, and its share of that request:
    /// its fraction of a 1,000,000-byte batch, or of 10,000 records where that is larger.
    #[test]
    fn a_record_costs_its_queued_copy_and_its_share_of_its_request() {
        let cost = uncompressed();
        assert_eq!(cost.request_bytes, 1_700_900);
        assert_eq!(
            RecordCost::queued(1000, 10),
            1543,
            "1,235 bytes rounded up by a quarter"
        );
        assert_eq!(
            cost.in_request(1000, 10),
            1780,
            "1,046 of every 1,000,000 bytes of a batch"
        );
        assert_eq!(cost.held(1000, 10), 1543 + 1780);
        assert_eq!(
            cost.in_request(1, 0),
            171,
            "a small record pays one 10,000th of the request"
        );
        assert_eq!(
            cost.in_request(70_000, 0),
            119_125,
            "a record too large to copy still pays its share of the buffer"
        );
        assert_eq!(
            cost.in_request(4_000_000, 0),
            cost.request_bytes,
            "a record larger than a batch pays for its one request"
        );
        let compressed = RecordCost {
            compressed: true,
            ..cost
        };
        assert_eq!(
            compressed.in_request(1000, 10),
            1780 + 1307,
            "a compressed request holds the compressed batch beside it"
        );
    }

    /// The cost follows the producer's own configuration: its request sizes, whether it copies payloads, and its
    /// codec.
    #[test]
    fn a_record_cost_follows_the_producer_configuration() {
        use crate::io::settings::Compression;
        let cost = |props: &[(&str, &str)], compression| {
            let mut config = ClientConfig::new();
            for (key, value) in props {
                config.set(*key, *value);
            }
            RecordCost::of(&config, compression)
        };
        let larger = cost(&[("message.max.bytes", "10000000")], Compression::None);
        assert_eq!(
            larger.request_bytes,
            allocated(REQUEST_BATCHES * 1_000_000 + 5010 * REQUEST_PIECE_BYTES),
            "a larger limit than the batch holds `REQUEST_BATCHES` batches of buffer"
        );
        assert_eq!(
            larger.batch_bytes, DEFAULT_BATCH_BYTES,
            "the batch stays at `batch.size`"
        );
        let smaller = cost(&[("message.max.bytes", "100000")], Compression::None);
        assert_eq!(
            smaller.batch_bytes, 100_000,
            "a batch is no larger than a message may be"
        );
        let uncopied = cost(&[("message.copy.max.bytes", "0")], Compression::None);
        assert_eq!(
            uncopied.request_bytes,
            allocated(REQUEST_RECORD_BYTES * 10_000 + 5010 * REQUEST_PIECE_BYTES),
            "a request that copies nothing has room for each record's fields alone"
        );
        let fewer = cost(&[("batch.num.messages", "100")], Compression::None);
        assert_eq!(fewer.batch_records, 100);
        assert_eq!(fewer.in_request(1, 0), fewer.request_bytes.div_ceil(100));
        for codec in Compression::ALL {
            assert_eq!(cost(&[], codec).compressed, codec != Compression::None, "{codec:?}");
        }
    }

    /// The resident-memory measurements, which read `/proc/self/status`.
    #[cfg(target_os = "linux")]
    mod in_flight {
        use super::*;

        /// The environment variables that make a second run of `requests_in_flight_hold_what_records_are_counted_at`
        /// measure one record size, codec and `message.max.bytes`, and a third run host the broker the second produces to.
        const MEASURE_IN_FLIGHT: &str = "SMELTR_TEST_MEASURE_IN_FLIGHT";
        const HOST_SLOW_BROKER: &str = "SMELTR_TEST_HOST_SLOW_BROKER";

        /// The test whose further runs measure and host.
        const IN_FLIGHT_TEST: &str = "io::kafka::tests::in_flight::requests_in_flight_hold_what_records_are_counted_at";

        /// The round trip the hosted broker takes once slowed: longer than any test waits, so every request stays in
        /// flight.
        const SLOW_ROUND_TRIP: Duration = Duration::from_secs(300);

        /// How long a measurement waits for its requests to be in flight.
        const IN_FLIGHT_DEADLINE: Duration = Duration::from_secs(60);

        /// The run of the test that hosts the broker: a mock broker that prints its address, then answers slowly once
        /// told to on stdin, until stdin closes. A process of its own, so what it holds of the requests it reads is not
        /// the producer's.
        fn host_slow_broker() {
            use std::io::{BufRead, Write};
            let mock = mock_cluster_with_topic("slow");
            println!("bootstrap={}", mock.bootstrap_servers());
            std::io::stdout().flush().unwrap();
            let mut lines = std::io::stdin().lock().lines();
            let _ = lines.next();
            mock.broker_round_trip_time(1, SLOW_ROUND_TRIP).unwrap();
            println!("slowed");
            std::io::stdout().flush().unwrap();
            for _ in lines {}
        }

        /// What a producer reports: the records its delivery reports have delivered, and the records in requests
        /// awaiting an answer, as its last statistics said.
        #[derive(Clone, Default)]
        struct InFlight {
            delivered: Arc<std::sync::atomic::AtomicUsize>,
            waiting: Arc<std::sync::atomic::AtomicI64>,
        }

        impl ClientContext for InFlight {
            fn stats(&self, stats: Statistics) {
                let waiting = stats.brokers.values().map(|b| b.waitresp_msg_cnt).sum();
                self.waiting.store(waiting, std::sync::atomic::Ordering::Relaxed);
            }
        }

        impl ProducerContext for InFlight {
            type DeliveryOpaque = ();

            fn delivery(&self, _: &DeliveryResult<'_>, _: ()) {
                self.delivered.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        /// Starts this test again in a process of its own, with `env` set to `value` and its stdout piped.
        fn run_again(env: &str, value: &str, stdin: std::process::Stdio) -> std::process::Child {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", IN_FLIGHT_TEST, "--nocapture"])
                .env(env, value)
                .stdin(stdin)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        }

        /// The run of the test that measures: prints the resident memory each record of `value_bytes` takes once 64 MiB
        /// of them, produced with `codec`, are all in requests a broker has not answered, and what `RecordCost` counts.
        fn measure_in_flight(value_bytes: usize, codec: &str, message_bytes: usize) {
            use std::io::{BufRead, Write};
            use std::sync::atomic::Ordering::Relaxed;
            let records = (64 << 20) / value_bytes;
            let value = vec![b'x'; value_bytes];
            let mut broker = run_again(HOST_SLOW_BROKER, "1", std::process::Stdio::piped());
            let mut said = std::io::BufReader::new(broker.stdout.take().unwrap()).lines();
            let mut next_said = |prefix: &str| {
                said.by_ref()
                    .map(Result::unwrap)
                    .find_map(|l| l.strip_prefix(prefix).map(str::to_string))
                    .unwrap_or_else(|| panic!("the broker never said {prefix:?}"))
            };
            let bootstrap = next_said("bootstrap=");
            let context = InFlight::default();
            let mut config = ClientConfig::new();
            config
                .set("bootstrap.servers", &bootstrap)
                .set("compression.type", codec)
                .set("queue.buffering.max.messages", i32::MAX.to_string())
                .set("queue.buffering.max.kbytes", i32::MAX.to_string())
                .set("message.timeout.ms", "900000")
                .set("request.timeout.ms", "900000")
                .set("statistics.interval.ms", "50")
                .set("message.max.bytes", message_bytes.to_string());
            let compression = crate::io::settings::Compression::ALL
                .into_iter()
                .find(|c| c.as_property() == codec)
                .unwrap();
            let cost = RecordCost::of(&config, compression);
            let producer: BaseProducer<InFlight> = config.create_with_context(context.clone()).unwrap();
            let send = |producer: &BaseProducer<InFlight>| {
                producer
                    .send(BaseRecord::<(), [u8], ()>::to("slow").payload(&value[..]))
                    .map_err(|(e, _)| e)
                    .unwrap()
            };
            // One record delivered first, so the producer has the broker's metadata before its answers slow.
            send(&producer);
            let deadline = Instant::now() + IN_FLIGHT_DEADLINE;
            while context.delivered.load(Relaxed) == 0 {
                assert!(Instant::now() < deadline, "the first record was never delivered");
                producer.poll(Duration::from_millis(10));
            }
            let mut stdin = broker.stdin.take().unwrap();
            writeln!(stdin, "slow").unwrap();
            next_said("slowed");
            let before = resident();
            for _ in 0..records {
                send(&producer);
            }
            let records_waiting = i64::try_from(records).unwrap();
            while context.waiting.load(Relaxed) < records_waiting {
                assert!(
                    Instant::now() < deadline,
                    "only {} of {records} records reached a request",
                    context.waiting.load(Relaxed)
                );
                producer.poll(Duration::from_millis(10));
            }
            let held = (resident() - before) / records;
            drop(stdin);
            broker.kill().unwrap();
            broker.wait().unwrap();
            println!("measured={held} counted={}", cost.held(value_bytes, 0));
        }

        /// A record whose request the broker has not answered holds no more than `RecordCost` counts it at, which is no
        /// more than twice what it holds, for records small and large, copied into their request or not, compressed or not.
        /// Each is measured as resident memory, as `per_message_overhead` is, in a run of this test of its own, with the
        /// broker in another. A librdkafka that holds more per record fails it.
        #[test]
        fn requests_in_flight_hold_what_records_are_counted_at() {
            use std::io::Read;
            if std::env::var_os(HOST_SLOW_BROKER).is_some() {
                return host_slow_broker();
            }
            if let Ok(case) = std::env::var(MEASURE_IN_FLIGHT) {
                let [bytes, codec, message_bytes] = case.split(' ').collect::<Vec<_>>()[..] else {
                    panic!("{case}");
                };
                return measure_in_flight(bytes.parse().unwrap(), codec, message_bytes.parse().unwrap());
            }
            const MB: usize = 1_000_000;
            for (bytes, codec, message_bytes) in [
                (100, "none", MB),
                (1000, "none", MB),
                (20_000, "none", MB),
                (70_000, "none", MB),
                (1000, "lz4", MB),
                (20_000, "lz4", MB),
                (1000, "zstd", MB),
                (1000, "none", 8 * MB),
                (70_000, "none", 8 * MB),
                (1000, "lz4", 8 * MB),
            ] {
                let case = format!("{bytes} {codec} {message_bytes}");
                let mut run = run_again(MEASURE_IN_FLIGHT, &case, std::process::Stdio::null());
                let mut said = String::new();
                run.stdout.take().unwrap().read_to_string(&mut said).unwrap();
                assert!(run.wait().unwrap().success(), "measuring {case} failed: {said}");
                let line = said.lines().find_map(|l| l.strip_prefix("measured=")).unwrap();
                let (measured, counted) = line.split_once(" counted=").unwrap();
                let (measured, counted): (usize, usize) = (measured.parse().unwrap(), counted.parse().unwrap());
                eprintln!(
                    "a {bytes}-byte record, {codec}, {message_bytes}-byte limit, in flight holds {measured} bytes, counted at {counted}"
                );
                assert!(
                    measured <= counted,
                    "a {bytes}-byte record, {codec}, {message_bytes}-byte limit, in flight holds {measured} bytes, where it is counted at {counted}"
                );
                assert!(
                    counted <= 2 * measured,
                    "a {bytes}-byte record, {codec}, {message_bytes}-byte limit, is counted at {counted} bytes, more than twice the {measured} it holds"
                );
            }
        }
    }

    #[test]
    fn a_consumer_holds_fetch_bytes_split_between_its_queue_and_each_brokers_fetch() {
        let fetch = 240 << 20;
        let sized = |fetch_bytes, brokers| ClientSizing {
            fetch_bytes,
            brokers,
            least: DEFAULT_BATCH_BYTES,
            expansion: FETCH_EXPANSION,
            fill_queues: 1,
        };
        // What a client with one source holds: `fetch_bytes`, unless the least request is more than each broker's share.
        let ceiling = |s: ClientSizing| s.queue() + s.in_flight();
        assert_eq!(sized(fetch, 1).request(), 10 << 20);
        assert_eq!(sized(fetch, 5).request(), 2 << 20);
        assert_eq!(ceiling(sized(fetch, 1)), fetch);
        assert_eq!(ceiling(sized(fetch, 5)), fetch);
        assert_eq!(
            sized(fetch, 100).request(),
            DEFAULT_BATCH_BYTES,
            "librdkafka takes no request below a message"
        );
        assert_eq!(ceiling(sized(fetch, 100)), fetch / 2 + sized(fetch, 100).floor());
        assert!(ceiling(sized(4 << 20, 1)) <= (4 << 20) + sized(4 << 20, 1).floor());
        let queue = sized(fetch, 1).queue_payload_bytes() * DECOMPRESS_SLACK_QUARTERS / 4
            + sized(fetch, 1).queue_records() * FETCHED_RECORD_BYTES;
        assert!(
            queue <= fetch / 2,
            "the queue's two bounds, both full, hold half of `fetch_bytes`"
        );
        assert_eq!(named_brokers("b1:9092,b2:9092, b3:9092"), 3);
        assert_eq!(named_brokers(""), 1, "it reaches one broker at least");
    }

    /// The smallest and largest fetch sizes a worker gives a Kafka source build a consumer, with librdkafka's own
    /// `message.max.bytes` or an operator's larger one: librdkafka accepts the request and queue bounds they set.
    #[test]
    fn every_fetch_buffer_a_worker_gives_builds_a_consumer() {
        let operators = KafkaProps {
            literal: vec![("message.max.bytes".into(), "10000000".into())],
            credentials: Vec::new(),
        };
        for props in [KafkaProps::default(), operators] {
            for fetch in [
                crate::io::settings::LEAST_FETCH_BYTES,
                crate::io::settings::MOST_FETCH_BYTES,
            ] {
                for brokers in [1, 100] {
                    let least = least_fetch_request_bytes(&props);
                    let sizing = ClientSizing {
                        fetch_bytes: fetch,
                        brokers,
                        least,
                        expansion: FETCH_EXPANSION,
                        fill_queues: 1,
                    };
                    let mut config = ClientConfig::new();
                    config
                        .set("bootstrap.servers", "127.0.0.1:1")
                        .set("group.id", "g")
                        .set("message.max.bytes", least.to_string());
                    client::set_sizing(&mut config, sizing);
                    config.create_native_config().expect("librdkafka accepts the bounds");
                }
            }
        }
    }

    /// A topic's partition count is the number of its partitions in librdkafka's statistics, not counting the unassigned
    /// one. It has none until librdkafka has the topic's metadata.
    #[test]
    fn a_topics_partitions_are_counted_from_statistics() {
        let topic = |ids: &[i32]| rdkafka::statistics::Topic {
            partitions: ids.iter().map(|&id| (id, Default::default())).collect(),
            ..Default::default()
        };
        let stats = Statistics {
            topics: [("known", topic(&[-1, 0, 1, 2])), ("unknown", topic(&[-1]))]
                .into_iter()
                .map(|(name, t)| (name.to_string(), t))
                .collect(),
            ..Default::default()
        };
        assert_eq!(partition_count(&stats, "known"), Some(3));
        assert_eq!(partition_count(&stats, "unknown"), None);
        assert_eq!(partition_count(&stats, "absent"), None);
    }

    /// The arithmetic, against a payload rather than a broker: a real quota throttle needs a cluster enforcing one,
    /// and what can go wrong here is the summing.
    #[test]
    fn stats_are_summed_across_brokers_and_partitions() {
        use crate::metrics::{MetricValue, Metrics};

        let broker = |throttle_sum: i64| rdkafka::statistics::Broker {
            throttle: Some(rdkafka::statistics::Window {
                sum: throttle_sum,
                ..Default::default()
            }),
            // Microseconds, averaged over the requests this interval; `cnt` says whether any went.
            rtt: Some(rdkafka::statistics::Window {
                avg: if throttle_sum == 30 { 120_000 } else { 80_000 },
                cnt: if throttle_sum == 30 { 4 } else { 0 },
                ..Default::default()
            }),
            ..Default::default()
        };
        let partition = |msgq: u64, xmit: u64| rdkafka::statistics::Partition {
            msgq_bytes: msgq,
            xmit_msgq_bytes: xmit,
            ..Default::default()
        };
        let topic = |partitions: Vec<(i32, rdkafka::statistics::Partition)>| rdkafka::statistics::Topic {
            partitions: partitions.into_iter().collect(),
            ..Default::default()
        };

        let stats = Statistics {
            brokers: [("b1".to_string(), broker(30)), ("b2".to_string(), broker(12))]
                .into_iter()
                .collect(),
            topics: [
                (
                    "t".to_string(),
                    topic(vec![(0, partition(100, 5)), (1, partition(20, 0))]),
                ),
                // The internal unassigned queue, which a message leaves for a real partition.
                ("u".to_string(), topic(vec![(-1, partition(7, 0))])),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };

        let registry = Arc::new(Metrics::new());
        let metrics = MetricsHandle::new(registry.clone(), "egress-3");
        publish_stats(&stats, "3", &metrics);

        let find = |name: &str| {
            registry
                .snapshot()
                .into_iter()
                .find(|s| s.key.name == name)
                .map(|s| s.value)
        };
        assert!(
            matches!(find("smeltr_destination_throttled_seconds_total"), Some(MetricValue::FloatCounter(v)) if v == 0.042),
            "every broker's throttle time counts: {:?}",
            find("smeltr_destination_throttled_seconds_total")
        );
        assert!(
            matches!(find("smeltr_destination_buffered_bytes"), Some(MetricValue::Gauge(v)) if v == 132.0),
            "queued plus ready to transmit, every partition: {:?}",
            find("smeltr_destination_buffered_bytes")
        );

        assert!(
            matches!(find("smeltr_destination_rtt_seconds"), Some(MetricValue::Gauge(v)) if v == 0.12),
            "the mean over the brokers that answered a request, in seconds; b2 sent none: {:?}",
            find("smeltr_destination_rtt_seconds")
        );

        // A second report accumulates the counter and replaces the gauge.
        publish_stats(&stats, "3", &metrics);
        assert!(
            matches!(find("smeltr_destination_throttled_seconds_total"), Some(MetricValue::FloatCounter(v)) if v == 0.084),
            "a window is a delta, so throttle time accumulates"
        );
        assert!(
            matches!(find("smeltr_destination_buffered_bytes"), Some(MetricValue::Gauge(v)) if v == 132.0),
            "the queue is a level, not a total"
        );
    }

    /// A single-broker mock cluster (`rdkafka::mocking`, no Docker needed) with `topic` already created, so a
    /// source that subscribes to it can rebalance and be assigned the moment the broker is reachable.
    pub(super) fn mock_cluster_with_topic(
        topic: &str,
    ) -> rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext> {
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 1, 1).unwrap();
        mock
    }

    /// Polls `source` until `connection_error()` matches `want_present`, or `budget` runs out -- whichever it
    /// settles at is the return value, so a timeout reads as a clear assertion failure rather than a hang.
    fn poll_until_connection_error(source: &mut KafkaSource, want_present: bool, budget: Duration) -> Option<String> {
        let deadline = Instant::now() + budget;
        loop {
            let _ = crate::fake::poll(source, 10, 1_000_000, Duration::from_millis(300));
            let current = source.connection_error();
            if current.is_some() == want_present || Instant::now() >= deadline {
                return current;
            }
        }
    }

    /// The recovery half of E4, end to end through the real `poll_batch`/`post_rebalance` path rather than the
    /// tracker in isolation (`only_a_completed_assignment_clears_the_recorded_error` already covers that unit):
    /// a mock broker taken down is captured as a connectivity error, and brought back up is what must clear it --
    /// the requirement most likely to be got wrong, so it gets the most faithful test available
    /// without a live fleet.
    #[test]
    fn connection_error_clears_once_the_broker_comes_back() {
        let mock = mock_cluster_with_topic("recovery-topic");
        mock.broker_down(1).unwrap();

        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec!["recovery-topic".to_string()],
            group_id: "recovery-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();

        let reason = poll_until_connection_error(&mut source, true, Duration::from_secs(10));
        assert!(
            reason.is_some(),
            "expected a connectivity error while the mock broker is down"
        );

        mock.broker_up(1).unwrap();
        let after = poll_until_connection_error(&mut source, false, Duration::from_secs(20));
        assert_eq!(after, None, "the error must clear once the broker is reachable again");
    }

    /// A source with a start and a stop starts with its broker down, says why it reads nothing, and once the broker
    /// is back reads its range to the stop.
    #[test]
    fn a_range_starts_without_its_broker_and_reads_once_it_is_back() {
        let topic = "range-down-topic";
        let mock = mock_cluster_with_topic(topic);
        mock.broker_down(1).unwrap();

        let mut source = KafkaSource::new(
            &range_config(&mock, &[topic], "range-down-group"),
            None,
            &Default::default(),
        )
        .unwrap();
        poll_until_connection_error(&mut source, true, Duration::from_secs(10))
            .expect("a source whose broker is down must say so");
        assert!(!source.is_exhausted(), "a range not yet read is not finished");

        mock.broker_up(1).unwrap();
        produce_range(&mock, topic, 0);
        let mut read = Vec::new();
        drain_until_exhausted(&mut [&mut source], &mut read);
        assert_eq!(
            offsets_of(&read, topic, 0),
            vec![0, 1, 2, 3],
            "the range up to its stop"
        );
        assert_eq!(source.connection_error(), None);
    }

    /// A range over two topics reads each topic's range, and ends once both reach their stop.
    #[test]
    fn a_range_reads_every_topic_it_names() {
        let mock = mock_cluster_with_topic("range-a");
        mock.create_topic("range-b", 1, 1).unwrap();
        produce_range(&mock, "range-a", 0);
        produce_range(&mock, "range-b", 0);

        let mut source = KafkaSource::new(
            &range_config(&mock, &["range-a", "range-b"], "range-two-topics"),
            None,
            &Default::default(),
        )
        .unwrap();
        let mut read = Vec::new();
        drain_until_exhausted(&mut [&mut source], &mut read);
        assert_eq!(offsets_of(&read, "range-a", 0), vec![0, 1, 2, 3]);
        assert_eq!(offsets_of(&read, "range-b", 0), vec![0, 1, 2, 3]);
    }

    /// Two members of one group share a range's partitions: each partition's range is read once, by one of them.
    #[test]
    fn two_members_of_one_group_share_a_range_without_duplicates() {
        let topic = "range-shared";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 2, 1).unwrap();
        produce_range(&mock, topic, 0);
        produce_range(&mock, topic, 1);

        let config = range_config(&mock, &[topic], "range-shared-group");
        let mut first = KafkaSource::new(&config, None, &Default::default()).unwrap();
        let mut second = KafkaSource::new(&config, None, &Default::default()).unwrap();
        // Held until each owns a partition, so neither reads what the group is about to hand the other.
        first.block().unwrap();
        second.block().unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while first.assigned_partitions().len() != 1 || second.assigned_partitions().len() != 1 {
            assert!(Instant::now() < deadline, "the group never shared its two partitions");
            assert!(
                crate::fake::poll(&mut first, 10, 1 << 20, Duration::from_millis(100))
                    .unwrap()
                    .is_empty()
            );
            assert!(
                crate::fake::poll(&mut second, 10, 1 << 20, Duration::from_millis(100))
                    .unwrap()
                    .is_empty()
            );
        }
        first.release().unwrap();
        second.release().unwrap();

        let mut read = Vec::new();
        drain_until_exhausted(&mut [&mut first, &mut second], &mut read);
        assert_eq!(offsets_of(&read, topic, 0), vec![0, 1, 2, 3]);
        assert_eq!(offsets_of(&read, topic, 1), vec![0, 1, 2, 3]);
    }

    /// A partition whose start the broker refuses to say, however often, is not read until the broker says it, and is
    /// then read from what its group committed, or from `start` where it committed nothing. It is logged meanwhile.
    #[test]
    fn a_partition_whose_start_is_refused_is_read_from_it_once_found() {
        let topic = "refused-start";
        let mock = mock_cluster_with_topic(topic);
        produce_range(&mock, topic, 0);
        let committer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .set("group.id", "committed")
            .create()
            .unwrap();
        let mut committed = TopicPartitionList::new();
        committed.add_partition_offset(topic, 0, Offset::Offset(2)).unwrap();
        committer
            .commit(&committed, rdkafka::consumer::CommitMode::Sync)
            .unwrap();

        for (group, expected) in [("fresh", vec![0, 1, 2, 3]), ("committed", vec![2, 3])] {
            mock.request_errors(
                rdkafka::types::RDKafkaApiKey::OffsetFetch,
                &[rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED; 3],
            );
            let mut source =
                KafkaSource::new(&range_config(&mock, &[topic], group), None, &Default::default()).unwrap();
            let mut read = Vec::new();
            let logged = crate::logs::tried(|| {
                let deadline = Instant::now() + Duration::from_secs(30);
                while !source.is_exhausted() {
                    assert!(Instant::now() < deadline, "{group}: the partition was never read");
                    // Asked again at once, rather than after `PLACE_RETRY_EVERY`.
                    source.place_retry_at = Instant::now();
                    read.extend(crate::fake::poll(&mut source, 10, 1 << 20, Duration::from_millis(100)).unwrap());
                }
            });
            assert_eq!(offsets_of(&read, topic, 0), expected, "{group}");
            assert_eq!(logged, [("placement_failed".to_string(), Some(1))], "{group}");
        }
    }

    /// A partition with no leader holds up no other partition of its source, commits nothing while it waits, and is read
    /// once it has one.
    #[test]
    fn a_partition_without_a_leader_holds_up_no_other_partition_of_its_source() {
        let topic = "one-leaderless";
        for start in [StartPosition::Earliest, StartPosition::Timestamp(RANGE_STOP - 4_000)] {
            let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
            mock.create_topic(topic, 2, 1).unwrap();
            produce_range(&mock, topic, 0);
            produce_range(&mock, topic, 1);
            mock.partition_leader(topic, 1, None).unwrap();
            let config = KafkaSourceConfig {
                start,
                ..range_config(&mock, &[topic], "one-leaderless")
            };
            let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();
            let mut read = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(20);
            while source.consumer().assignment().unwrap().count() < 1 {
                assert!(
                    Instant::now() < deadline,
                    "the partition with a leader was never placed"
                );
                read.extend(crate::fake::poll(&mut source, 10, 1 << 20, Duration::from_millis(100)).unwrap());
            }
            let committed = committed_of(&mock, "one-leaderless", topic, 2);
            assert!(matches!(committed[0].0, Offset::Offset(_)), "{committed:?}");
            assert_eq!(committed[1].0, Offset::Invalid);

            mock.partition_leader(topic, 1, Some(1)).unwrap();
            let restored = Instant::now();
            while source.consumer().assignment().unwrap().count() < 2 {
                assert!(
                    restored.elapsed() < Duration::from_secs(60),
                    "the other was never placed"
                );
                read.extend(crate::fake::poll(&mut source, 10, 1 << 20, Duration::from_millis(100)).unwrap());
            }
            // The mock answers a lookup by time with the partition's end, whatever the time.
            if start == StartPosition::Earliest {
                drain_until_exhausted(&mut [&mut source], &mut read);
                assert_eq!(offsets_of(&read, topic, 0), vec![0, 1, 2, 3]);
                assert_eq!(offsets_of(&read, topic, 1), vec![0, 1, 2, 3]);
            }
        }
    }

    /// A source whose only partition has no leader reads it once it has one.
    #[test]
    fn a_source_whose_only_partition_has_no_leader_reads_it_once_it_has_one() {
        let topic = "only-leaderless";
        let mock = mock_cluster_with_topic(topic);
        produce_range(&mock, topic, 0);
        mock.partition_leader(topic, 0, None).unwrap();
        let mut source = KafkaSource::new(&range_config(&mock, &[topic], topic), None, &Default::default()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while source.place_failing.why().is_none() {
            assert!(Instant::now() < deadline, "the lookup never failed");
            source.serve().unwrap();
        }
        mock.partition_leader(topic, 0, Some(1)).unwrap();
        let mut read = Vec::new();
        drain_until_exhausted(&mut [&mut source], &mut read);
        assert_eq!(offsets_of(&read, topic, 0), vec![0, 1, 2, 3]);
    }

    /// A source whose partition's start cannot be found holds up no other source on its client.
    #[test]
    fn a_partition_that_cannot_be_placed_holds_up_no_other_source() {
        let mock = mock_cluster_with_topic("healthy");
        mock.create_topic("leaderless", 1, 1).unwrap();
        mock.partition_leader("leaderless", 0, None).unwrap();
        produce_range(&mock, "healthy", 0);
        let clients = Arc::new(Clients::default());
        let open = |topic: &str| {
            KafkaSource::open(
                &range_config(&mock, &[topic], "beside-group"),
                None,
                &Default::default(),
                &clients,
            )
            .unwrap()
        };
        let (mut healthy, mut leaderless) = (open("healthy"), open("leaderless"));
        let mut read = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while !healthy.is_exhausted() {
            assert!(Instant::now() < deadline, "the healthy source never read its topic");
            for source in [&mut leaderless, &mut healthy] {
                read.extend(crate::fake::poll(source, 10, 1 << 20, Duration::from_millis(100)).unwrap());
            }
        }
        assert_eq!(offsets_of(&read, "healthy", 0), vec![0, 1, 2, 3]);
        assert_eq!(leaderless.assigned_partitions(), [("leaderless".to_string(), 0)]);
    }

    /// What `group` has committed for each of `topic`'s first `partitions`: the offset and its metadata.
    fn committed_of(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        group: &str,
        topic: &str,
        partitions: i32,
    ) -> Vec<(Offset, String)> {
        let asker: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .set("group.id", group)
            .create()
            .unwrap();
        let mut query = TopicPartitionList::new();
        for p in 0..partitions {
            query.add_partition(topic, p);
        }
        let committed = asker.committed_offsets(query, Duration::from_secs(10)).unwrap();
        committed
            .elements()
            .iter()
            .map(|e| (e.offset(), e.metadata().to_string()))
            .collect()
    }

    /// Reads from `source` until it has `n` records, committing each batch, and answers them.
    fn read_and_commit(source: &mut KafkaSource, topic: &str, n: usize) -> Vec<SourceRecord> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut read = Vec::new();
        while read.len() < n {
            assert!(Instant::now() < deadline, "read {} of {n}", read.len());
            let id = crate::io::next_batch_id();
            let batch = source.poll_batch(id, 100, 1 << 20, Duration::from_millis(100)).unwrap();
            assert!(
                batch
                    .iter()
                    .all(|r| r.text("__source.topic").unwrap().as_ref() == topic)
            );
            if !batch.is_empty() {
                source.commit(&[id]).unwrap();
            }
            read.extend(batch);
        }
        read
    }

    /// Polls `source` for a while and answers what it read, which a test expects to be nothing new.
    fn read_for(source: &mut KafkaSource, how_long: Duration) -> Vec<SourceRecord> {
        let deadline = Instant::now() + how_long;
        let mut read = Vec::new();
        while Instant::now() < deadline {
            read.extend(crate::fake::poll(source, 100, 1 << 20, Duration::from_millis(100)).unwrap());
        }
        read
    }

    /// A commit from a build without tags is read on from. A `start` changed in a newer deployed commit moves every
    /// partition there once, committed at once under the new tag; a worker still on an older commit reads on from what
    /// is committed and keeps the tag, and a newer commit with the same `start` reads on under its own.
    #[test]
    fn a_changed_start_moves_every_partition_once_and_an_older_commit_never_moves_it_back() {
        let topic = "start-topic";
        let group = "start-group";
        let mock = mock_cluster_with_topic("start-unused");
        mock.create_topic(topic, 2, 1).unwrap();
        produce_to(&mock, topic, 0, 5);
        produce_to(&mock, topic, 1, 5);
        let committer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .set("group.id", group)
            .create()
            .unwrap();
        let mut read_before = TopicPartitionList::new();
        read_before.add_partition_offset(topic, 0, Offset::Offset(5)).unwrap();
        read_before.add_partition_offset(topic, 1, Offset::Offset(5)).unwrap();
        committer
            .commit(&read_before, rdkafka::consumer::CommitMode::Sync)
            .unwrap();
        drop(committer);

        // Each source here joins as the last one leaves, and the mock broker holds the rejoin open until the session
        // of the member that left times out. Shortened, each hand-over ends within the deadline.
        let mut props = KafkaProps::default();
        props
            .literal
            .push(("session.timeout.ms".to_string(), "6000".to_string()));
        let config = |start: StartPosition, deployed_at: i64| KafkaSourceConfig {
            start,
            stop: None,
            deployed_at,
            member: None,
            rack: None,
            props: props.clone(),
            ..range_config(&mock, &[topic], group)
        };
        let both = |tag: &str, at: [i64; 2]| at.map(|v| (Offset::Offset(v), tag.to_string())).to_vec();

        // Untagged: read on, and tagged from now on.
        produce_to(&mock, topic, 0, 1);
        let mut source = KafkaSource::new(&config(StartPosition::Latest, 100), None, &Default::default()).unwrap();
        let read = read_and_commit(&mut source, topic, 1);
        assert_eq!(offsets_of(&read, topic, 0), [5], "an untagged commit is read on from");
        drop(source);
        assert_eq!(
            committed_of(&mock, group, topic, 2)[0],
            (Offset::Offset(6), "smeltr-start=latest;at=100".to_string())
        );

        // A newer commit with another start: both partitions move there once.
        let moved = "smeltr-start=earliest;at=200";
        let mut source = KafkaSource::new(&config(StartPosition::Earliest, 200), None, &Default::default()).unwrap();
        let read = read_and_commit(&mut source, topic, 11);
        assert_eq!(offsets_of(&read, topic, 0), [0, 1, 2, 3, 4, 5]);
        assert_eq!(offsets_of(&read, topic, 1), [0, 1, 2, 3, 4]);
        drop(source);
        assert_eq!(committed_of(&mock, group, topic, 2), both(moved, [6, 5]));

        // An older commit, and a newer one with the same start: each reads on, the newer under its own tag.
        for (n, (start, at, tag)) in [
            (StartPosition::Latest, 150, moved),
            (StartPosition::Earliest, 300, "smeltr-start=earliest;at=300"),
        ]
        .into_iter()
        .enumerate()
        {
            produce_to(&mock, topic, 0, 1);
            let mut source = KafkaSource::new(&config(start, at), None, &Default::default()).unwrap();
            let read = read_and_commit(&mut source, topic, 1);
            assert_eq!(
                offsets_of(&read, topic, 0),
                [6 + n as i64],
                "{start:?} at {at} reads on"
            );
            assert!(
                read_for(&mut source, Duration::from_millis(500)).is_empty(),
                "{start:?} at {at} read again"
            );
            drop(source);
            assert_eq!(committed_of(&mock, group, topic, 2), both(tag, [7 + n as i64, 5]));
        }

        // A newer commit, to the end: committed there at once, before any record is read.
        let mut source = KafkaSource::new(&config(StartPosition::Latest, 400), None, &Default::default()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let latest = "smeltr-start=latest;at=400";
        while committed_of(&mock, group, topic, 2) != both(latest, [8, 5]) {
            assert!(Instant::now() < deadline, "{:?}", committed_of(&mock, group, topic, 2));
            let _ = crate::fake::poll(&mut source, 100, 1 << 20, Duration::from_millis(100)).unwrap();
        }
        produce_to(&mock, topic, 1, 1);
        let read = read_and_commit(&mut source, topic, 1);
        assert_eq!(offsets_of(&read, topic, 1), [5], "only what came after the move");
    }

    #[test]
    fn a_tag_is_read_only_from_metadata_smeltr_wrote() {
        for start in [
            StartPosition::Earliest,
            StartPosition::Latest,
            StartPosition::Timestamp(1_791_763_200_000),
        ] {
            let tag = client::Tag::new(start, 1_791_849_600);
            assert_eq!(client::Tag::parse(&tag.metadata()), Some(tag), "{start:?}");
        }
        for other in [
            "",
            "earliest",
            "smeltr-start=",
            "smeltr-start=earliest",
            "smeltr-start=earliest;at=x",
            "smeltr-reset=1791849600000",
            "someone else's",
        ] {
            assert_eq!(client::Tag::parse(other), None, "{other:?}");
        }
    }

    /// Two sources on one shared client each read their own topic, and a block holds only its own source: the other
    /// keeps reading while the first's records wait for its release.
    #[test]
    fn sources_sharing_a_client_read_their_own_topics_and_block_alone() {
        let mock = mock_cluster_with_topic("shared-a");
        mock.create_topic("shared-b", 1, 1).unwrap();
        let clients = Arc::new(Clients::default());
        let config = |topic: &str| KafkaSourceConfig {
            topics: vec![topic.to_string()],
            start: StartPosition::Earliest,
            stop: None,
            ..range_config(&mock, &[topic], "shared-group")
        };
        let mut a = KafkaSource::open(&config("shared-a"), None, &Default::default(), &clients).unwrap();
        let mut b = KafkaSource::open(&config("shared-b"), None, &Default::default(), &clients).unwrap();
        assert!(Arc::ptr_eq(&a.client, &b.client), "one configuration, one client");

        a.block().unwrap();
        produce_to(&mock, "shared-a", 0, 3);
        produce_to(&mock, "shared-b", 0, 3);
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut read_b = Vec::new();
        while read_b.len() < 3 {
            assert!(Instant::now() < deadline, "b never read its topic");
            assert!(
                crate::fake::poll(&mut a, 10, 1 << 20, Duration::from_millis(50))
                    .unwrap()
                    .is_empty(),
                "a blocked source reads nothing"
            );
            read_b.extend(crate::fake::poll(&mut b, 10, 1 << 20, Duration::from_millis(100)).unwrap());
        }
        assert!(
            read_b
                .iter()
                .all(|r| r.text("__source.topic").unwrap().as_ref() == "shared-b")
        );

        a.release().unwrap();
        let mut read_a = Vec::new();
        while read_a.len() < 3 {
            assert!(Instant::now() < deadline, "a never read its topic once released");
            read_a.extend(crate::fake::poll(&mut a, 10, 1 << 20, Duration::from_millis(100)).unwrap());
        }
        assert_eq!(offsets_of(&read_a, "shared-a", 0), vec![0, 1, 2]);
    }

    /// Offsets 0 to 3 of every partition of `topics` that `produce_range` filled: the fifth record is at the stop.
    fn range_config(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topics: &[&str],
        group: &str,
    ) -> KafkaSourceConfig {
        KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            group_id: group.to_string(),
            start: StartPosition::Earliest,
            stop: Some(StopPosition::Timestamp(RANGE_STOP)),
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        }
    }

    /// Polls every source in turn until each is exhausted, adding what they read to `read`.
    fn drain_until_exhausted(sources: &mut [&mut KafkaSource], read: &mut Vec<SourceRecord>) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !sources.iter().all(|s| s.is_exhausted()) {
            assert!(Instant::now() < deadline, "the range never ended");
            for source in sources.iter_mut() {
                read.extend(crate::fake::poll(*source, 10, 1 << 20, Duration::from_millis(100)).unwrap());
            }
        }
    }

    /// The offsets read from one partition, in the order they were read.
    fn offsets_of(read: &[SourceRecord], topic: &str, partition: i32) -> Vec<i64> {
        read.iter()
            .filter(|r| {
                r.text("__source.topic").unwrap().as_ref() == topic
                    && r.int("__source.partition") == Some(i64::from(partition))
            })
            .map(|r| r.int("__source.offset").unwrap())
            .collect()
    }

    /// Where `range_config` stops, in milliseconds since the Unix epoch.
    const RANGE_STOP: i64 = 1_700_000_004_000;

    /// Produces five records to one partition of `topic` on `mock`, a second apart: four before `RANGE_STOP`, and
    /// the fifth at it.
    fn produce_range(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        partition: i32,
    ) {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for n in 0..5 {
            producer
                .send(
                    BaseRecord::<(), [u8]>::to(topic)
                        .partition(partition)
                        .payload(b"x")
                        .timestamp(RANGE_STOP - 4_000 + n * 1_000),
                )
                .unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
    }

    /// Produces `n` one-byte records to one partition of `topic` on `mock` and waits for every delivery.
    pub(super) fn produce_to(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        partition: i32,
        n: usize,
    ) {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for _ in 0..n {
            producer
                .send(BaseRecord::<(), [u8]>::to(topic).partition(partition).payload(b"x"))
                .unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
    }

    /// How long a source is watched to see that it takes nothing more.
    const QUIET: Duration = Duration::from_millis(500);

    /// The size of each record `unfilled` produces.
    const FILL_RECORD_BYTES: usize = 10_000;

    /// Produces `n` records to each of `partitions` partitions of `topic`, then starts a source on them that nothing
    /// fills, and waits until librdkafka has fetched some for it. Returns the mock cluster and the source.
    fn unfilled(
        topic: &str,
        partitions: i32,
        n: usize,
    ) -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        KafkaSource,
    ) {
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, partitions, 1).unwrap();
        let value = vec![b'x'; FILL_RECORD_BYTES];
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for _ in 0..n {
            for p in 0..partitions {
                producer
                    .send(BaseRecord::<(), [u8]>::to(topic).partition(p).payload(&value))
                    .unwrap();
            }
        }
        producer.flush(Duration::from_secs(10)).unwrap();

        let mut config = range_config(&mock, &[topic], topic);
        config.stop = None;
        config.fetch_bytes = 2 * 1024 * 1024;
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while source.consumer().assignment().unwrap().count() < partitions as usize {
            assert!(Instant::now() < deadline, "the group never assigned the partitions");
            source.serve().unwrap();
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(QUIET);
        (mock, source)
    }

    /// Reads everything `unfilled` produced, and checks that the reader read every record of every partition once,
    /// in its partition's order.
    fn read_each_record_once(source: &mut KafkaSource, topic: &str, partitions: i32, n: usize) {
        let total = n * partitions as usize;
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut read = Vec::new();
        while read.len() < total {
            assert!(Instant::now() < deadline, "read {} of {total}", read.len());
            read.extend(crate::fake::poll(source, 100, 1 << 20, Duration::from_millis(100)).unwrap());
        }
        read.extend(crate::fake::poll(source, 100, 1 << 20, QUIET).unwrap());
        let want: Vec<i64> = (0..n as i64).collect();
        for p in 0..partitions {
            assert_eq!(
                offsets_of(&read, topic, p),
                want,
                "partition {p}: every record once, in order"
            );
        }
    }

    /// A source nobody fills keeps what librdkafka fetched, its partition's lag counts from the last record a fill
    /// took, and every record is read once.
    #[test]
    fn an_unfilled_source_is_measured_and_read_once() {
        let topic = "unfilled";
        // 4 MB, under the 5 MB of a partition's newest records that the mock broker keeps.
        let n = 400;
        let (_mock, mut source) = unfilled(topic, 1, n);

        let took = source.client.routes.fill(&source.slot, 1, 10, usize::MAX).records;
        assert_eq!(took.len(), 10);
        let deadline = Instant::now() + 2 * LAG_SAMPLE_INTERVAL + Duration::from_secs(5);
        let lag = loop {
            assert!(Instant::now() < deadline, "the partition's lag was never measured");
            if let Some(l) = source.lag().into_iter().find(|l| l.partition.partition == 0) {
                break l.lag;
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        assert_eq!(lag, n as i64 - 10, "lag from the record after the last a fill took");

        let mut rest = took;
        let total = n;
        let deadline = Instant::now() + Duration::from_secs(30);
        while rest.len() < total {
            assert!(Instant::now() < deadline, "read {} of {total}", rest.len());
            rest.extend(crate::fake::poll(&mut source, 100, 1 << 20, Duration::from_millis(100)).unwrap());
        }
        assert_eq!(
            offsets_of(&rest, topic, 0),
            (0..n as i64).collect::<Vec<_>>(),
            "every record once, in order"
        );
    }

    /// Across partitions, a source nobody filled reads every record of each partition once, in order.
    #[test]
    fn an_unfilled_source_across_partitions_reads_each_record_once() {
        let topic = "unfilled-partitions";
        // 1.3 MB a partition, under the 5 MB of a partition's newest records that the mock broker keeps.
        let n = 130;
        let (_mock, mut source) = unfilled(topic, 3, n);
        read_each_record_once(&mut source, topic, 3, n);
    }

    /// Each idempotence rule refuses exactly what librdkafka refuses: a value it allows builds a producer, and one it
    /// breaks does not, under both of a property's names. Every rule is tried.
    #[test]
    fn the_idempotence_rules_refuse_what_librdkafka_refuses() {
        // (property, a value the rule allows, one it refuses, whether the producer is idempotent)
        const CASES: &[(&str, &str, &str, bool)] = &[
            ("max.in.flight.requests.per.connection", "5", "6", true),
            ("max.in.flight", "1", "1000000", true),
            ("message.send.max.retries", "3", "0", true),
            ("retries", "1", "0", true),
            ("queue.buffering.backpressure.threshold", "1", "2", true),
            ("queuing.strategy", "fifo", "lifo", true),
            ("enable.gapless.guarantee", "false", "true", false),
        ];
        for rule in IDEMPOTENCE_RULES {
            for name in rule.names {
                assert!(CASES.iter().any(|(key, ..)| key == name), "{name} is never tried");
            }
        }
        for &(key, allowed, refused, idempotent) in CASES {
            for (value, ok) in [(allowed, true), (refused, false)] {
                let props = KafkaProps {
                    literal: vec![(key.into(), value.into())],
                    credentials: Vec::new(),
                };
                let refusals = idempotence_refusals(&props, idempotent, "destination \"d\"");
                let built = ClientConfig::new()
                    .set("bootstrap.servers", "localhost:9")
                    .set("enable.idempotence", idempotent.to_string())
                    .set("acks", "all")
                    .set(key, value)
                    .create::<BaseProducer>();
                assert_eq!(
                    built.is_ok(),
                    ok,
                    "librdkafka on {key}={value}, idempotent {idempotent}"
                );
                assert_eq!(
                    refusals.is_empty(),
                    ok,
                    "{key}={value}, idempotent {idempotent}: {refusals:?}"
                );
                if !ok {
                    assert!(refusals[0].contains(&format!("{key:?}")), "{refusals:?}");
                }
            }
        }
        // librdkafka's gap-less delivery needs an idempotent producer, and takes one.
        let gapless = KafkaProps {
            literal: vec![("enable.gapless.guarantee".into(), "true".into())],
            credentials: Vec::new(),
        };
        assert!(idempotence_refusals(&gapless, true, "d").is_empty());
    }

    /// An idempotent destination's producer is idempotent: librdkafka refuses six requests in flight for it, though it
    /// builds a producer that is not idempotent with them.
    #[test]
    fn an_idempotent_destination_builds_an_idempotent_producer() {
        let mock = mock_cluster_with_topic("idempotent-topic");
        let build = |delivery| {
            KafkaDestination::new(
                &destination(KafkaDestinationConfig {
                    payload: crate::plan::config::Payload::Record,
                    compression: crate::io::settings::Compression::None,
                    delivery,
                    brokers: mock.bootstrap_servers(),
                    default_topic: "idempotent-topic".to_string(),
                    service: crate::io::settings::KafkaService::Kafka,
                    props: KafkaProps {
                        literal: vec![("max.in.flight".into(), "6".into())],
                        credentials: Vec::new(),
                    },
                    avro: None,
                }),
                TEST_QUEUE_BYTES,
                MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
                &Default::default(),
                None,
            )
        };
        let Err(refused) = build(KafkaDelivery::Idempotent) else {
            panic!("an idempotent producer took six requests in flight")
        };
        assert!(refused.message.contains("enable.idempotence"), "{refused:?}");
        build(KafkaDelivery::Acks(Acks::All)).expect("a producer that is not idempotent takes six in flight");
    }

    /// A hand-over that needs a new Avro schema registered does not wait for the registry: it hands over nothing and
    /// returns `Waits`. `prepare` asks the registry.
    #[test]
    fn a_hand_over_waits_for_no_avro_schema_and_prepare_registers_it() {
        let mock = mock_cluster_with_topic("avro-topic");
        let avro = crate::io::settings::AvroWrite {
            registry: crate::io::settings::SchemaRegistry {
                url: "http://127.0.0.1:9".to_string(),
                basic: None,
            },
            other_keys: Default::default(),
        };
        let records = HashMap::from([(
            crate::io::RecordOf::Route(0),
            crate::core::column::DataType::Struct(vec![("id".into(), crate::core::column::DataType::I64)], false)
                .into(),
        )]);
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: KafkaDelivery::Acks(Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: "avro-topic".to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: Some(avro),
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            Some(&records),
        )
        .unwrap();
        let mut row = OwnedRecord::from(&OutgoingRecord::new(b"\x02"));
        row.record_of = Some(crate::io::RecordOf::Route(0));
        let rows = vec![row];

        assert!(matches!(dest.send(0, &rows), Err(Unsent::Waits)));
        assert!(
            dest.producer.context().state.lock().outstanding.is_empty(),
            "nothing was handed over"
        );
        let asked = dest.prepare(&rows).unwrap_err();
        assert!(
            !asked.is_rejection(),
            "the registry was asked, and did not answer: {asked:?}"
        );
    }

    /// The producer's half: a destination whose only broker goes down says so within seconds, not once a record's
    /// `message.timeout.ms` runs out, and says it is reachable again once the broker is back. Nothing is sent, so
    /// the recovery is the statistics callback's, the only one an idle destination has.
    #[test]
    fn a_destination_reports_its_broker_down_and_back_without_sending() {
        let mock = mock_cluster_with_topic("down-topic");
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: crate::io::settings::KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: "down-topic".to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();
        let poll_until = |want_present: bool| {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let _ = dest.poll_completions();
                let current = dest.connection_error();
                if current.is_some() == want_present || Instant::now() >= deadline {
                    return current;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        assert_eq!(poll_until(false), None, "a reachable broker is not an error");

        mock.broker_down(1).unwrap();
        let reason = poll_until(true).expect("the broker went down and the destination never said so");
        assert!(reason.starts_with("Global error: "), "{reason}");

        mock.broker_up(1).unwrap();
        assert_eq!(
            poll_until(false),
            None,
            "the error must clear once the broker is reachable again"
        );
    }

    /// A sequence completes once, after its last record is reported, naming the rows that may land if sent again and
    /// refusing the ones that never will; one a failed hand-over abandoned answers for nothing.
    #[test]
    fn a_completion_names_the_rows_that_did_not_land() {
        let mut state = Completion::default();
        state.outstanding.insert(0, 3);
        state.reported(0, 1);
        state.failed(0, 1, Failure::Undelivered("timed out".into()));
        state.reported(0, 1);
        state.failed(0, 2, Failure::Refused("too large".into()));
        state.reported(0, 1);
        assert!(state.done.is_empty(), "not before it is sealed");
        state.sealed.insert(0, 7);
        state.settle(0);
        let done = std::mem::take(&mut state.done);
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].batch, 7);
        assert_eq!(done[0].rejections.iter().map(|r| r.doc).collect::<Vec<_>>(), vec![2]);
        let undelivered = done[0].undelivered.as_ref().expect("a row did not land");
        assert_eq!(undelivered.rows, vec![1]);
        assert!(undelivered.error.message.contains("timed out"), "{}", undelivered.error);

        state.outstanding.insert(1, 2);
        state.failed(1, 0, Failure::Undelivered("timed out".into()));
        state.reported(1, 1);
        state.abandon(1);
        state.reported(1, 1);
        state.outstanding.insert(2, 1);
        state.sealed.insert(2, 8);
        state.reported(2, 1);
        let done = std::mem::take(&mut state.done);
        assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![8]);
        assert!(
            done[0].undelivered.is_none(),
            "the abandoned sequence's failure is not the next one's"
        );
        assert!(state.outstanding.is_empty() && state.abandoned.is_empty() && state.failed.is_empty());
    }

    /// A record the broker failed is that batch's alone: a failure that may pass names its rows to send again, one
    /// that never will refuses them, and a batch beside it lands.
    #[test]
    fn a_failed_record_comes_back_with_its_own_batch() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let mock = mock_cluster_with_topic("failing-topic");
        let dest = KafkaDestination::new(
            &DestinationConfig {
                stall_after: Duration::from_secs(10),
                ..destination(KafkaDestinationConfig {
                    payload: crate::plan::config::Payload::Record,
                    compression: crate::io::settings::Compression::None,
                    delivery: crate::io::settings::KafkaDelivery::Acks(crate::io::settings::Acks::All),
                    brokers: mock.bootstrap_servers(),
                    default_topic: "failing-topic".to_string(),
                    service: crate::io::settings::KafkaService::Kafka,
                    // The two records of a batch go in one request, which the injected error answers, however late the
                    // second is queued: the linger sends them together.
                    props: crate::io::settings::KafkaProps {
                        literal: vec![("linger.ms".to_string(), "1000".to_string())],
                        ..Default::default()
                    },
                    avro: None,
                })
            },
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();
        let rows =
            |n: usize| -> Vec<OwnedRecord> { (0..n).map(|_| OwnedRecord::from(&OutgoingRecord::new(b"x"))).collect() };
        let answer = |batch: BatchId, error: Option<RDKafkaRespErr>| {
            if let Some(error) = error {
                mock.request_errors(RDKafkaApiKey::Produce, &[error]);
            }
            dest.send(batch, &rows(2)).unwrap();
            let done = crate::fake::answered(&dest, 1).expect("a failed record fails no poll");
            assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![batch]);
            let c = &done[0];
            (
                c.undelivered.as_ref().map(|u| u.rows.clone()),
                c.rejections.iter().map(|r| r.doc).collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            answer(1, Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_POLICY_VIOLATION)),
            (Some(vec![0, 1]), vec![]),
            "a failure that may pass names the rows to send again"
        );
        assert_eq!(
            answer(2, Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE)),
            (None, vec![0, 1]),
            "one that never will refuses them"
        );
        assert_eq!(answer(3, None), (None, vec![]), "and the next batch lands");
    }

    /// A poll applies only its own producer's reports: what another producer left in this thread's tally is not
    /// applied here, and is discarded after the poll.
    #[test]
    fn a_poll_applies_only_its_own_producers_reports() {
        let mock = mock_cluster_with_topic("tally-topic");
        let dest = spreading_destination(&mock, "tally-topic", &[]);
        mock.broker_down(1).unwrap();
        let rows = vec![OwnedRecord::from(&OutgoingRecord::new(b"x"))];
        assert!(dest.send(1, &rows).unwrap().is_empty());
        let seq = dest.seq.load(Ordering::Relaxed) - 1;
        REPORTED.with_borrow_mut(|tally| tally.push((TrackerId::next(), seq, 1)));

        assert!(
            dest.poll_completions().unwrap().is_empty(),
            "another producer's report completed a batch"
        );
        assert!(REPORTED.with_borrow(Vec::is_empty));
        mock.broker_up(1).unwrap();
        assert_eq!(crate::fake::answered(&dest, 1).unwrap()[0].batch, 1);
    }

    use crate::metrics::{MetricValue, Metrics};

    /// A Kafka destination of `topic` on `mock`, its queue bounded at `queue_most`, its metrics in `registry`.
    fn full_queue_destination(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        queue_most: usize,
        registry: &Arc<Metrics>,
    ) -> KafkaDestination {
        KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: crate::io::settings::KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: topic.to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }),
            queue_most,
            MetricsHandle::new(registry.clone(), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap()
    }

    /// How many hand-overs found the Kafka client's queue full.
    fn client_full(registry: &Metrics) -> u64 {
        (registry.snapshot().into_iter())
            .find(|s| s.key.name == "smeltr_destination_client_full_total")
            .map_or(0, |s| match s.value {
                MetricValue::Counter(n) => n,
                v => panic!("{v:?}"),
            })
    }

    /// A producer whose broker is gone queues records only while librdkafka's queue, bounded by `buffer_bytes`, has
    /// room. Once it is full, the next hand-over fails at once and is counted.
    #[test]
    fn a_hand_over_the_full_queue_cannot_take_fails_at_once_and_is_counted() {
        let mock = mock_cluster_with_topic("full-topic");
        let value = [b'x'; 1000];
        let registry = Arc::new(Metrics::new());
        let dest = full_queue_destination(
            &mock,
            "full-topic",
            2 * 100 * uncompressed().held(value.len(), 0),
            &registry,
        );
        mock.broker_down(1).unwrap();
        let place = dest.placement(0, "full-topic").unwrap();
        let produce = || {
            let mut group = Group::new(place);
            group.push(0, 0, OutgoingRecord::new(&value));
            dest.produce(&mut group)
        };
        let queued = (0..10_000).take_while(|_| produce().is_ok()).count();
        assert!((50..10_000).contains(&queued), "{queued}");
        assert_eq!(client_full(&registry), 1);
        let (unqueued, refused) = produce().unwrap_err();
        assert_eq!(unqueued, 1);
        assert!(refused.message.contains("queue is full"), "{}", refused.message);
        assert_eq!(client_full(&registry), 2);
    }

    /// Egress's budget of `buffer_bytes`, charged with what librdkafka holds of each record, stops hand-overs
    /// before the Kafka client's queue, bounded by the same `buffer_bytes`, is full.
    #[test]
    fn the_egress_budget_keeps_the_clients_queue_from_filling() {
        let topic = "budget-topic";
        let mock = mock_cluster_with_topic(topic);
        let value = [b'x'; 1000];
        let buffer_bytes = 100 * uncompressed().held(value.len(), 0);
        let registry = Arc::new(Metrics::new());
        let dest = full_queue_destination(&mock, topic, buffer_bytes, &registry);
        let stage = crate::runtime::egress::Egress::start(
            DestId::new(7),
            "d",
            Box::new(dest),
            Duration::from_secs(30),
            buffer_bytes,
            crate::memory_bank::MemoryBank::new(buffer_bytes).open(buffer_bytes),
            MetricsHandle::new(registry.clone(), "egress-7"),
        );
        let mut egress = stage.handle();
        let (to, _acks) = crate::runtime::handoff::reports(
            crate::core::id::SourceId::new(0),
            Arc::new(crate::runtime::handoff::Ready::new()).lane(),
        );
        let row = vec![OwnedRecord::from(&OutgoingRecord::new(&value))];
        mock.broker_down(1).unwrap();
        let mut handed = 0;
        while let Some(room) = egress.try_take(&row).unwrap() {
            egress.send(handed, row.clone(), room, &to).unwrap();
            handed += 1;
            assert!(handed < 10_000, "the egress queue never filled");
        }
        assert!(handed >= 50, "{handed}");
        assert_eq!(
            client_full(&registry),
            0,
            "the client's queue had room for every hand-over"
        );
    }

    /// Every record on `topic`, from its start, as (partition, key, value), each partition's in order. Waits until there
    /// are `n`.
    fn read_all(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        partitions: i32,
        n: usize,
    ) -> Vec<(i32, Option<Vec<u8>>, Vec<u8>)> {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .set("group.id", "read-all")
            .create()
            .unwrap();
        let mut from = TopicPartitionList::new();
        for p in 0..partitions {
            from.add_partition_offset(topic, p, Offset::Beginning).unwrap();
        }
        reader.assign(&from).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut read = Vec::new();
        while read.len() < n {
            assert!(Instant::now() < deadline, "read {} of {n} records", read.len());
            if let Some(m) = reader.poll(Duration::from_millis(100)) {
                let m = m.unwrap();
                read.push((
                    m.partition(),
                    m.key().map(<[u8]>::to_vec),
                    m.payload().unwrap_or_default().to_vec(),
                ));
            }
        }
        read.sort_by_key(|(p, _, _)| *p);
        read
    }

    /// A hand-over the queue has no room for is refused whole, and once the queue drains it arrives whole and in
    /// order; the queue's count reads empty once everything is delivered.
    #[test]
    fn a_hand_over_the_queue_cannot_take_is_refused_whole() {
        let topic = "whole-topic";
        let mock = mock_cluster_with_topic(topic);
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: crate::io::settings::KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: topic.to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: crate::io::settings::KafkaProps {
                    literal: vec![("queue.buffering.max.messages".to_string(), "10".to_string())],
                    ..Default::default()
                },
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();
        let rows = |first: u8| -> Vec<OwnedRecord> {
            (first..first + 6)
                .map(|b| OwnedRecord::from(&OutgoingRecord::new(&[b])))
                .collect()
        };
        mock.broker_down(1).unwrap();
        assert!(dest.send(1, &rows(b'a')).unwrap().is_empty());
        let Err(Unsent::Failed(refused)) = dest.send(2, &rows(b'A')) else {
            panic!("6 records more than the 10 the queue holds were taken");
        };
        assert!(refused.message.contains("queue is full"), "{}", refused.message);
        // While the broker is down, librdkafka keeps queueing error events, and its count includes them until they are
        // polled. So poll before each read of the count.
        let queued_is = |records| {
            crate::wait::wait_until(
                &format!("a queue of {records} records"),
                Duration::from_secs(30),
                || {
                    dest.poll(Duration::ZERO);
                    dest.producer.in_flight_count() == records
                },
            );
        };
        queued_is(6);

        mock.broker_up(1).unwrap();
        assert_eq!(crate::fake::answered(&dest, 1).unwrap()[0].batch, 1);
        assert!(dest.send(3, &rows(b'A')).unwrap().is_empty());
        assert_eq!(crate::fake::answered(&dest, 1).unwrap()[0].batch, 3);
        queued_is(0);
        let values: Vec<u8> = read_all(&mock, topic, 1, 12)
            .into_iter()
            .map(|(_, _, v)| v[0])
            .collect();
        assert_eq!(values, b"abcdefABCDEF");
    }

    /// One hand-over's records without a key go to the hand-over's one partition, and its records with a key to the
    /// partition of their key, each in the order handed over.
    #[test]
    fn records_with_and_without_a_key_in_one_hand_over_each_go_where_they_belong() {
        let topic = "mixed-topic";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 4, 1).unwrap();
        let dest = spreading_destination(&mock, topic, &[]);
        hand_over_all(&dest, 0..1, 1, None);
        learn_partitions_of(&dest, topic);

        let rows: Vec<OwnedRecord> = (0..10u8)
            .map(|i| OwnedRecord::from(&OutgoingRecord::new(&[i]).with_key((i % 2 == 1).then_some(b"k".as_slice()))))
            .collect();
        assert!(dest.send(1, &rows).unwrap().is_empty());
        assert_eq!(crate::fake::answered(&dest, 1).unwrap().len(), 1);
        let read = read_all(&mock, topic, 4, 11);
        let placed = |keyed: bool| -> (HashSet<i32>, Vec<u8>) {
            let records = read.iter().filter(|(_, k, v)| k.is_some() == keyed && v != b"x");
            (
                records.clone().map(|r| r.0).collect(),
                records.map(|r| r.2[0]).collect(),
            )
        };
        assert_eq!(placed(false), (placed(false).0, vec![0, 2, 4, 6, 8]));
        assert_eq!(placed(false).0.len(), 1);
        assert_eq!(placed(true), (placed(true).0, vec![1, 3, 5, 7, 9]));
        assert_eq!(placed(true).0.len(), 1);
    }

    /// On a topic of one partition, records with and without a key in one hand-over arrive in the order handed over.
    #[test]
    fn records_with_and_without_a_key_on_one_partition_keep_their_order() {
        let topic = "one-partition-topic";
        let mock = mock_cluster_with_topic(topic);
        let dest = spreading_destination(&mock, topic, &[]);
        hand_over_all(&dest, 0..1, 1, None);
        learn_partitions_of(&dest, topic);

        let rows: Vec<OwnedRecord> = (0..6u8)
            .map(|i| OwnedRecord::from(&OutgoingRecord::new(&[i]).with_key((i % 2 == 1).then_some(b"k".as_slice()))))
            .collect();
        assert!(dest.send(1, &rows).unwrap().is_empty());
        assert_eq!(crate::fake::answered(&dest, 1).unwrap().len(), 1);
        let values: Vec<u8> = (read_all(&mock, topic, 1, 7).into_iter())
            .map(|(_, _, v)| v[0])
            .filter(|&v| v != b'x')
            .collect();
        assert_eq!(values, vec![0, 1, 2, 3, 4, 5]);
    }

    /// A record larger than the producer takes is refused, and the rest of its hand-over is delivered.
    #[test]
    fn a_record_too_large_is_refused_and_the_rest_of_its_hand_over_delivered() {
        let topic = "large-topic";
        let mock = mock_cluster_with_topic(topic);
        let dest = spreading_destination(&mock, topic, &[("message.max.bytes", "1000")]);
        let large = [b'L'; 2000];
        let rows: Vec<OwnedRecord> = [&b"a"[..], &large, b"b"]
            .iter()
            .map(|v| OwnedRecord::from(&OutgoingRecord::new(v)))
            .collect();
        let refused = dest.send(1, &rows).unwrap();
        assert_eq!(refused.iter().map(|r| r.doc).collect::<Vec<_>>(), vec![1]);
        let done = crate::fake::answered(&dest, 1).unwrap();
        assert!(done[0].undelivered.is_none() && done[0].rejections.is_empty());
        let values: Vec<Vec<u8>> = read_all(&mock, topic, 1, 2).into_iter().map(|(_, _, v)| v).collect();
        assert_eq!(values, vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(dest.producer.in_flight_count(), 0);
    }

    /// Batches handed over from many threads at once each complete under their own id, once: each hand-over takes a
    /// send-sequence of its own.
    #[test]
    fn batches_sent_from_many_threads_each_complete_once() {
        const THREADS: u64 = 4;
        const BATCHES: u64 = 25;
        let mock = mock_cluster_with_topic("shared-topic");
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: "shared-topic".to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();
        std::thread::scope(|scope| {
            for t in 0..THREADS {
                let dest = &dest;
                scope.spawn(move || {
                    for b in 0..BATCHES {
                        let rows: Vec<OwnedRecord> =
                            (0..5).map(|_| OwnedRecord::from(&OutgoingRecord::new(b"x"))).collect();
                        dest.send(t * BATCHES + b, &rows).unwrap();
                    }
                });
            }
        });
        let mut done: Vec<BatchId> = crate::fake::answered(&dest, (THREADS * BATCHES) as usize)
            .unwrap()
            .iter()
            .map(|c| c.batch)
            .collect();
        done.sort_unstable();
        assert_eq!(done, (0..THREADS * BATCHES).collect::<Vec<_>>());
        assert!(dest.poll_completions().unwrap().is_empty(), "each completes once");
    }

    /// One `poll_completions` collects the reports of every batch that is ready, though librdkafka reports each
    /// partition's records in an event of its own. Purging the queue reports every queued record at once, one event
    /// for each partition of each topic, without a broker answering, so every batch's reports are ready before the
    /// one poll.
    #[test]
    fn one_poll_collects_every_batch_whose_reports_are_ready() {
        const BATCHES: u64 = 20;
        let topics: Vec<String> = (0..BATCHES).map(|n| format!("ready-topic-{n}")).collect();
        let mock = mock_cluster_with_topic(&topics[0]);
        for topic in &topics[1..] {
            mock.create_topic(topic, 1, 1).unwrap();
        }
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: topics[0].clone(),
                service: crate::io::settings::KafkaService::Kafka,
                // Long enough that no records are sent before the purge reports them.
                props: crate::io::settings::KafkaProps {
                    literal: vec![("linger.ms".to_string(), "60000".to_string())],
                    ..Default::default()
                },
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();
        for (batch, topic) in (1..=BATCHES).zip(&topics) {
            let rows = (0..3)
                .map(|_| OwnedRecord::from(&OutgoingRecord::new(b"x").with_placement(Some(topic))))
                .collect::<Vec<_>>();
            dest.send(batch, &rows).unwrap();
        }

        dest.producer.purge(rdkafka::producer::PurgeConfig::default().queue());
        let mut collected: Vec<BatchId> = dest.poll_completions().unwrap().iter().map(|c| c.batch).collect();
        collected.sort_unstable();
        assert_eq!(collected, (1..=BATCHES).collect::<Vec<_>>());
    }

    /// A Kafka destination on `mock` that sends to `topic`, with `props`.
    fn spreading_destination(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        props: &[(&str, &str)],
    ) -> KafkaDestination {
        KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: topic.to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: crate::io::settings::KafkaProps {
                    literal: props.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                    ..Default::default()
                },
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap()
    }

    /// How many records each of `topic`'s first `partitions` holds on `mock`.
    fn partition_sizes(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        partitions: i32,
    ) -> Vec<i64> {
        let asker: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        (0..partitions)
            .map(|p| asker.fetch_watermarks(topic, p, Duration::from_secs(10)).unwrap().1)
            .collect()
    }

    /// Hands `delivery_units` over to `dest` one after another, each `rows` records with `key`, and waits for every
    /// answer.
    fn hand_over_all(
        dest: &KafkaDestination,
        delivery_units: std::ops::Range<BatchId>,
        rows: usize,
        key: Option<&[u8]>,
    ) {
        let n = delivery_units.clone().count();
        for delivery_unit in delivery_units {
            let rows: Vec<OwnedRecord> = (0..rows)
                .map(|_| OwnedRecord::from(&OutgoingRecord::new(b"x").with_key(key)))
                .collect();
            assert!(dest.send(delivery_unit, &rows).unwrap().is_empty());
        }
        assert_eq!(crate::fake::answered(dest, n).unwrap().len(), n);
    }

    /// Waits until `dest` has learned how many partitions `topic` has, which librdkafka's statistics report as the
    /// destination polls.
    fn learn_partitions_of(dest: &KafkaDestination, topic: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !(dest.topics.lock().by_name.get(topic)).is_some_and(|t| t.partitions.is_some()) {
            assert!(
                Instant::now() < deadline,
                "the partitions of {topic} were never learned"
            );
            dest.poll_completions().unwrap();
        }
    }

    /// Once a topic's partitions are known, the records without a key of one hand-over all go to one partition, and
    /// the hand-overs reach every partition.
    #[test]
    fn records_without_a_key_go_to_one_partition_for_each_hand_over() {
        let topic = "spread-topic";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 4, 1).unwrap();
        let dest = spreading_destination(&mock, topic, &[]);
        hand_over_all(&dest, 0..1, 5, None);
        learn_partitions_of(&dest, topic);

        let before = partition_sizes(&mock, topic, 4);
        hand_over_all(&dest, 1..41, 5, None);
        let added: Vec<i64> = (partition_sizes(&mock, topic, 4).iter().zip(&before))
            .map(|(a, b)| a - b)
            .collect();
        assert!(
            added.iter().all(|&n| n > 0 && n % 5 == 0),
            "each hand-over whole on one partition: {added:?}"
        );
    }

    /// A topic that gets every other hand-over still reaches every one of its partitions.
    #[test]
    fn topics_taking_turns_each_reach_all_their_partitions() {
        let topics = ["turn-a", "turn-b"];
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        for topic in topics {
            mock.create_topic(topic, 2, 1).unwrap();
        }
        let dest = spreading_destination(&mock, topics[0], &[]);
        let hand_over = |delivery_unit: BatchId, topic: &str| {
            let rows = vec![OwnedRecord::from(
                &OutgoingRecord::new(b"x").with_placement(Some(topic)),
            )];
            assert!(dest.send(delivery_unit, &rows).unwrap().is_empty());
        };
        for (delivery_unit, topic) in topics.iter().enumerate() {
            hand_over(delivery_unit as BatchId, topic);
        }
        crate::fake::answered(&dest, 2).unwrap();
        for topic in topics {
            learn_partitions_of(&dest, topic);
        }

        let before: Vec<Vec<i64>> = topics.iter().map(|t| partition_sizes(&mock, t, 2)).collect();
        for delivery_unit in 2..42 {
            hand_over(delivery_unit, topics[delivery_unit as usize % 2]);
        }
        crate::fake::answered(&dest, 40).unwrap();
        for (topic, before) in topics.iter().zip(&before) {
            let after = partition_sizes(&mock, topic, 2);
            assert!(
                after.iter().zip(before).all(|(a, b)| a > b),
                "{topic}: {before:?} -> {after:?}"
            );
        }
    }

    /// Records of one hand-over placed on different topics each arrive on their own topic.
    #[test]
    fn records_placed_on_topics_arrive_on_each() {
        let topics = ["placed-a", "placed-b"];
        let mock = mock_cluster_with_topic(topics[0]);
        mock.create_topic(topics[1], 1, 1).unwrap();
        let dest = spreading_destination(&mock, topics[0], &[]);
        let rows: Vec<OwnedRecord> = (0..10)
            .map(|i| OwnedRecord::from(&OutgoingRecord::new(b"x").with_placement(Some(topics[i % 2]))))
            .collect();
        assert!(dest.send(0, &rows).unwrap().is_empty());
        crate::fake::answered(&dest, 1).unwrap();
        for topic in topics {
            assert_eq!(partition_sizes(&mock, topic, 1), vec![5], "{topic}");
        }
    }

    /// A destination dropped with records still queued for a broker that is down frees its topics and its producer.
    #[test]
    fn a_destination_dropped_with_records_queued_shuts_down() {
        let mock = mock_cluster_with_topic("dropped-topic");
        let dest = spreading_destination(&mock, "dropped-topic", &[]);
        mock.broker_down(1).unwrap();
        let rows: Vec<OwnedRecord> = (0..10).map(|_| OwnedRecord::from(&OutgoingRecord::new(b"x"))).collect();
        assert!(dest.send(0, &rows).unwrap().is_empty());
        let (dropped, done) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(dest);
            dropped.send(()).unwrap();
        });
        done.recv_timeout(Duration::from_secs(60))
            .expect("the destination's drop returns");
    }

    /// Records with a key stay where librdkafka's partitioner puts them: one key, one partition.
    #[test]
    fn records_with_a_key_keep_the_partition_of_their_key() {
        let topic = "keyed-topic";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 4, 1).unwrap();
        let dest = spreading_destination(&mock, topic, &[]);
        hand_over_all(&dest, 0..1, 1, None);
        learn_partitions_of(&dest, topic);

        let before = partition_sizes(&mock, topic, 4);
        hand_over_all(&dest, 1..5, 5, Some(b"one-key"));
        let added: Vec<i64> = (partition_sizes(&mock, topic, 4).iter().zip(&before))
            .map(|(a, b)| a - b)
            .collect();
        assert_eq!(added.iter().filter(|&&n| n > 0).count(), 1, "{added:?}");
        assert_eq!(added.iter().sum::<i64>(), 20);
    }

    /// The records without a key are spread by hand-over under librdkafka's default partitioner and the random ones it
    /// offers, and placed by any other partitioner the operator sets.
    #[test]
    fn a_partitioner_the_operator_sets_places_records_without_a_key() {
        for (partitioner, spread) in [
            (None, true),
            (Some("random"), true),
            (Some("consistent_random"), true),
            (Some("murmur2_random"), true),
            (Some("fnv1a_random"), true),
            (Some("consistent"), false),
            (Some("murmur2"), false),
            (Some("fnv1a"), false),
        ] {
            assert_eq!(spreads(partitioner), spread, "{partitioner:?}");
        }
        let mock = mock_cluster_with_topic("partitioner-topic");
        let dest = spreading_destination(&mock, "partitioner-topic", &[("partitioner", "murmur2")]);
        assert!(!dest.spread, "the operator's partitioner reaches the destination");
    }

    /// Produces `n` one-byte records to `topic` on `mock` and waits for every delivery.
    fn produce_n(
        mock: &rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        topic: &str,
        n: usize,
    ) {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for _ in 0..n {
            producer.send(BaseRecord::<(), [u8]>::to(topic).payload(b"x")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
    }

    /// Lag keeps updating while the source is blocked (E6). The reader stops consuming on a block, and its partitions
    /// are paused, so librdkafka fetches nothing and its own statistics would freeze the high watermark. The
    /// sampler's own broker queries do not. This runs across one full `LAG_SAMPLE_INTERVAL`, since the first
    /// sample lands before anything is committed.
    #[test]
    fn a_held_source_still_reports_fresh_lag() {
        let topic = "lag-topic";
        let mock = mock_cluster_with_topic(topic);
        produce_n(&mock, topic, 3);

        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec![topic.to_string()],
            group_id: "lag-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();

        // Read the first three, commit only the first, then block: everything produced from here on is unread, and the
        // two read but not committed are not lag.
        let deadline = Instant::now() + Duration::from_secs(20);
        let (first, mut got) = (crate::io::next_batch_id(), 0);
        while got < 1 && Instant::now() < deadline {
            got += source
                .poll_batch(first, 1, 1_000_000, Duration::from_millis(300))
                .unwrap()
                .len();
        }
        while got < 3 && Instant::now() < deadline {
            got += crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(300))
                .unwrap()
                .len();
        }
        assert_eq!(got, 3, "the three produced records never arrived");
        source.commit(&[first]).unwrap();
        source.block().unwrap();
        produce_n(&mock, topic, 5);

        // High watermark 8, read 3: lag 5, and it must arrive while blocked, with `poll_batch` returning nothing.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut seen = Vec::new();
        while Instant::now() < deadline {
            let batch = crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(200)).unwrap();
            assert!(batch.is_empty(), "a blocked source must not consume");
            seen.extend(source.lag());
            if seen.iter().any(|l| l.lag == 5) {
                break;
            }
        }
        let sample = seen
            .iter()
            .find(|l| l.lag == 5)
            .unwrap_or_else(|| panic!("no sample with lag 5 while blocked; saw {seen:?}"));
        assert_eq!(sample.partition.topic.as_ref(), topic);
        assert_eq!(sample.partition.partition, 0);
    }

    /// A blocked source shows copies of the records it had fetched, and hands over each once and in order after its
    /// release.
    #[test]
    fn a_blocked_source_shows_what_it_fetched_and_keeps_it() {
        let topic = "held-topic";
        let mock = mock_cluster_with_topic(topic);
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for _ in 0..5 {
            let headers = rdkafka::message::OwnedHeaders::new().insert(rdkafka::message::Header {
                key: "trace",
                value: Some("abc"),
            });
            producer
                .send(BaseRecord::<(), [u8]>::to(topic).payload(b"x").headers(headers))
                .unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec![topic.to_string()],
            group_id: "held-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();
        let offsets = |records: &[SourceRecord]| -> Vec<i64> {
            records.iter().map(|r| r.int("__source.offset").unwrap()).collect()
        };
        let poll = |source: &mut KafkaSource, rows: usize| {
            offsets(
                &crate::fake::poll(source, rows, 1_000_000, Duration::from_millis(300))
                    .unwrap()
                    .records,
            )
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        while poll(&mut source, 1).is_empty() {
            assert!(Instant::now() < deadline, "no record came");
        }
        source.block().unwrap();
        let mut held = Vec::new();
        while held.len() < 4 {
            assert!(Instant::now() < deadline, "it showed {held:?}");
            assert!(poll(&mut source, 10).is_empty(), "a blocked source hands over nothing");
            held = offsets(&source.held(10));
        }
        assert_eq!(held, [1, 2, 3, 4]);
        let two = source.held(2);
        assert_eq!(offsets(&two), [1, 2]);
        assert!(two[0].variant("__source.headers").is_some(), "with their headers");
        source.release().unwrap();
        let mut read = Vec::new();
        while read.len() < 4 {
            assert!(Instant::now() < deadline, "it handed over {read:?}");
            read.extend(poll(&mut source, 10));
        }
        assert_eq!(read, [1, 2, 3, 4]);
    }

    /// Dropping a source joins its sampler, so the consumer leaves the group when the source goes and the thread
    /// does not outlive it. Against a reachable broker the queries are quick, so the join is too.
    #[test]
    fn dropping_a_source_joins_its_lag_sampler() {
        let mock = mock_cluster_with_topic("drop-topic");
        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec!["drop-topic".to_string()],
            group_id: "drop-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();
        let _ = crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(300));
        let consumer = Arc::downgrade(&source.client.consumer());

        let started = Instant::now();
        drop(source);
        assert!(
            started.elapsed() < LAG_SAMPLE_INTERVAL,
            "drop waited out the sampler's interval instead of waking it"
        );
        assert!(
            consumer.upgrade().is_none(),
            "the sampler thread still holds the consumer"
        );
    }

    /// The idle half of E4: a source whose broker was reachable the whole time, subscribed to a topic that never
    /// received a record, must never report a connectivity error -- the false positive this mechanism must not
    /// introduce. `poll_batch` returning nothing here is the same "nothing to read" every source sees between
    /// records; only a genuine `error()` callback may set the fact, and none fires.
    #[test]
    fn an_idle_but_reachable_source_reports_no_connection_error() {
        let mock = mock_cluster_with_topic("idle-topic");

        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec!["idle-topic".to_string()],
            group_id: "idle-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();

        for _ in 0..10 {
            let batch = crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(300)).unwrap();
            assert!(batch.is_empty(), "nothing was ever produced to this topic");
            assert_eq!(
                source.connection_error(),
                None,
                "an idle topic on a reachable broker must never read as a connectivity failure"
            );
        }
    }

    /// End to end against a mock cluster: librdkafka emits statistics on its own thread, and they reach the registry
    /// the destination was built with. The arithmetic is `stats_are_summed_across_brokers_and_partitions`; this is
    /// about the callback being wired at all.
    #[test]
    fn a_producer_reports_its_statistics_to_the_registry() {
        use crate::metrics::Metrics;

        let mock = mock_cluster_with_topic("stats-topic");
        let registry = Arc::new(Metrics::new());
        let dest = KafkaDestination::new(
            &destination(KafkaDestinationConfig {
                payload: crate::plan::config::Payload::Record,
                compression: crate::io::settings::Compression::None,
                delivery: crate::io::settings::KafkaDelivery::Acks(crate::io::settings::Acks::All),
                brokers: mock.bootstrap_servers(),
                default_topic: "stats-topic".to_string(),
                service: crate::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }),
            TEST_QUEUE_BYTES,
            MetricsHandle::new(registry.clone(), "egress-7"),
            &Default::default(),
            None,
        )
        .unwrap();

        let row = OwnedRecord::from(&OutgoingRecord::new(b"row"));
        dest.send(0, &[row]).unwrap();

        // Statistics arrive through `poll`, which this producer only does when asked.
        let deadline = Instant::now() + STATS_INTERVAL * 4;
        let published = loop {
            let found = registry
                .snapshot()
                .into_iter()
                .any(|s| s.key.name == "smeltr_destination_buffered_bytes");
            if found || Instant::now() >= deadline {
                break found;
            }
            let _ = dest.poll_completions();
            std::thread::sleep(Duration::from_millis(50));
        };
        assert!(published, "librdkafka's statistics never reached the registry");

        let labeled = registry.snapshot().into_iter().any(|s| {
            s.key.name == "smeltr_destination_buffered_bytes"
                && s.key.labels.iter().any(|(k, v)| *k == "destination" && v == "7")
        });
        assert!(labeled, "and they carry this destination's own label");
    }

    /// A commit's answer that names no partition, so it is every source's on the client.
    fn empty_tpl() -> TopicPartitionList {
        TopicPartitionList::new()
    }

    /// A commit is answered from `poll`, and the answer is read by the next `commit`: a landed one is what the broker
    /// then reports as committed; a stale one is dropped and goes to the stale-commit log; a refusal reaches the caller
    /// one call late. The stale and refused answers are pushed by hand, since a mock broker rebalances nobody and
    /// refuses nothing.
    #[test]
    fn a_commit_is_answered_from_poll_and_read_by_the_next_commit() {
        let mock = mock_cluster_with_topic("commit-topic");
        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: mock.bootstrap_servers(),
            topics: vec!["commit-topic".to_string()],
            group_id: "commit-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();

        // Joining the group is what makes the partition this consumer's to commit, and what it read is what it commits.
        produce_n(&mock, "commit-topic", 5);
        let deadline = Instant::now() + Duration::from_secs(20);
        let (mut batches, mut read) = (Vec::new(), 0);
        while read < 5 {
            assert!(Instant::now() < deadline, "never read");
            let batch = crate::io::next_batch_id();
            read += source
                .poll_batch(batch, 10, 1_000_000, Duration::from_millis(200))
                .unwrap()
                .len();
            batches.push(batch);
        }
        source.commit(&batches).expect("handed to the client");

        // The answer is an event the client handles inside `poll`, and it must not end the poll early.
        let polled = Instant::now();
        let _ = crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(300));
        assert!(
            polled.elapsed() >= Duration::from_millis(290),
            "a commit's answer cut the poll short: {:?}",
            polled.elapsed()
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        while source.slot.lock().commit_results.is_empty() {
            assert!(Instant::now() < deadline, "the broker never answered");
            let _ = crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(200));
        }
        assert_eq!(source.slot.lock().commit_results, vec![Ok(())]);
        let consumer = source.client.consumer();
        let committed = consumer
            .committed_offsets(consumer.assignment().unwrap(), Duration::from_secs(10))
            .unwrap();
        assert_eq!(
            committed.elements()[0].offset(),
            Offset::Offset(5),
            "the next offset to read, one past the last processed"
        );

        source.client.routes.commit_callback(
            Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::RebalanceInProgress)),
            &empty_tpl(),
        );
        // An empty map sends nothing, so no real answer can land between the injected ones.
        source.commit(&[]).expect("a stale commit is dropped, not failed");
        assert!(source.stale_commits.why().is_some());

        source.client.routes.commit_callback(
            Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed)),
            &empty_tpl(),
        );
        let err = source
            .commit(&[])
            .expect_err("the refusal before this call is this call's answer");
        assert!(err.to_string().contains("authorization"), "{err}");
        source.commit(&[]).expect_err("no answer since, so the refusal stands");

        source.client.routes.commit_callback(Ok(()), &empty_tpl());
        source
            .commit(&[])
            .expect("nothing to commit, and the last answer landed");
        assert!(
            source.stale_commits.why().is_none(),
            "a landed commit ends the stale burst"
        );

        // Two answers in one window. A refusal is this call's whichever side of a landing it came, and the
        // landing is the word for the calls after.
        let refusal = || Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed));
        source.client.routes.commit_callback(refusal(), &empty_tpl());
        source.client.routes.commit_callback(Ok(()), &empty_tpl());
        source
            .commit(&[])
            .expect_err("a refusal read beside a landing is still reported");
        source.commit(&[]).expect("and the landing is the word after it");
        source.client.routes.commit_callback(Ok(()), &empty_tpl());
        source.client.routes.commit_callback(refusal(), &empty_tpl());
        source.commit(&[]).expect_err("a refusal after a landing is the answer");
        source.commit(&[]).expect_err("and stands until a commit lands");
    }

    /// The defect this whole mechanism exists to fix (E4), reproduced without a live broker: `kafka-nowhere.invalid` is
    /// guaranteed by RFC 2606 never to resolve. Without the client's context (`client::Routes`) this reads as an idle
    /// topic, since `Source::connection_error`'s default answers `None` either way; the client thread swallows the same
    /// consumption error this test's sibling (`poll_batch_against_an_unreachable_broker_times_out_empty_not_hung` in
    /// `kafka-tests.rs`) polls past, so only the context -- fed from `poll`'s separate `RD_KAFKA_EVENT_ERROR` channel
    /// -- can tell the two apart.
    #[test]
    fn poll_batch_against_a_broker_that_does_not_resolve_reports_the_reason() {
        let config = KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: "kafka-nowhere.invalid:9092".to_string(),
            topics: vec!["a-topic".to_string()],
            group_id: "a-group".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        };
        let mut source = KafkaSource::new(&config, None, &Default::default()).unwrap();
        // A resolver may take seconds to give up on the name: 11s on Windows behind a VPN.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut reason = None;
        while reason.is_none() && Instant::now() < deadline {
            crate::fake::poll(&mut source, 10, 1_000_000, Duration::from_millis(500)).unwrap();
            reason = source.connection_error();
        }
        let reason = reason.expect("polling an unresolvable broker for 30s never reported a connection error");
        // That it came through the global-error channel is the property, not which global error won the race.
        // librdkafka emits several as a broker goes unreachable and `error()` keeps the most recent, so the first
        // one a 500ms poll sees is a matter of timing: Linux reports `Global error: Resolve (Local: Host resolution
        // failure): ... Failed to resolve ...`, Windows the rollup `Global error: AllBrokersDown (Local: All broker
        // connections are down): 1/1 brokers are down`. Both say the broker cannot be reached, which is what E4
        // asks for; pinning either one pins a platform.
        assert!(
            reason.starts_with("Global error: "),
            "the reason should be librdkafka's own global error, as `ClientContext::error` formats it: {reason}"
        );
    }

    #[test]
    fn a_rebalance_makes_a_commit_stale_rather_than_failed() {
        for code in [
            RDKafkaErrorCode::IllegalGeneration,
            RDKafkaErrorCode::UnknownMemberId,
            RDKafkaErrorCode::RebalanceInProgress,
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ] {
            assert!(
                is_stale_commit(&KafkaError::ConsumerCommit(code)),
                "{code:?} is a group or a topic that moved on, not a commit that failed"
            );
        }
    }

    #[test]
    fn a_commit_that_genuinely_failed_is_not_treated_as_stale() {
        for e in [
            KafkaError::ConsumerCommit(RDKafkaErrorCode::BrokerTransportFailure),
            KafkaError::ConsumerCommit(RDKafkaErrorCode::RequestTimedOut),
            KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed),
            // Not a commit error at all.
            KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge),
        ] {
            assert!(!is_stale_commit(&e), "{e} should stay an error");
        }
    }

    /// A producer the broker does not let write to the topic stays refused until someone changes its ACLs, so the
    /// record is refused; a broker it cannot reach, or that is busy, is waited for.
    #[test]
    fn a_record_the_broker_does_not_authorize_is_refused() {
        for (code, refused) in [
            (RDKafkaErrorCode::TopicAuthorizationFailed, true),
            (RDKafkaErrorCode::ClusterAuthorizationFailed, true),
            (RDKafkaErrorCode::MessageTimedOut, false),
            (RDKafkaErrorCode::NotEnoughReplicas, false),
        ] {
            assert_eq!(is_rejection(&KafkaError::MessageProduction(code)), refused, "{code:?}");
        }
    }

    /// Kerberos is offered on both platforms smeltr ships: Linux links Cyrus through `gssapi-vendored`, Windows selects
    /// SSPI on `_WIN32`. One assertion covers the probe and its wiring: a Linux build that lost Cyrus fails it, and so
    /// does a target that accepted the config without a provider.
    #[test]
    fn selecting_gssapi_is_accepted_exactly_where_the_build_carries_it() {
        let props = KafkaProps {
            literal: vec![("sasl.mechanism".into(), "GSSAPI".into())],
            credentials: Vec::new(),
        };
        let mut errors = Vec::new();
        validate_literal_props(&props, "test", &mut errors);
        assert_eq!(
            errors.is_empty(),
            cfg!(any(target_os = "linux", windows)),
            "this build disagrees with the platforms Cargo.toml claims: {errors:?}"
        );
    }

    /// What a form is offered and what a save accepts are the same answer, asked once. A build that carries no
    /// Kerberos provider offers four mechanisms; one that does offers five.
    #[test]
    fn the_mechanisms_offered_are_the_ones_a_save_accepts() {
        let offered = available_sasl_mechanisms();
        for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"] {
            assert!(offered.contains(&mechanism), "{mechanism} is in every librdkafka build");
        }
        for mechanism in &offered {
            let props = KafkaProps {
                literal: vec![("sasl.mechanism".into(), (*mechanism).to_string())],
                credentials: Vec::new(),
            };
            let mut errors = Vec::new();
            validate_literal_props(&props, "test", &mut errors);
            assert!(errors.is_empty(), "offered {mechanism} and refused it: {errors:?}");
        }
        assert_eq!(
            offered.contains(&"GSSAPI"),
            cfg!(any(target_os = "linux", windows)),
            "this build disagrees with the platforms Cargo.toml claims"
        );
    }

    fn literal(pairs: &[(&str, &str)]) -> KafkaProps {
        KafkaProps {
            literal: pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            credentials: Vec::new(),
        }
    }

    /// A host naming its user-assigned identity names it in the managed identity's token request; anything else is
    /// left as the properties say.
    #[test]
    fn a_managed_identity_signs_in_as_the_identity_its_host_names() {
        let imds = [
            ("sasl.oauthbearer.metadata.authentication.type", "azure_imds"),
            (
                "sasl.oauthbearer.config",
                "query=api-version=2018-02-01&resource=https://acme",
            ),
        ];
        assert_eq!(
            managed_identity_query(&literal(&imds), Some("c-1")).as_deref(),
            Some("query=api-version=2018-02-01&resource=https://acme&client_id=c-1")
        );
        assert_eq!(managed_identity_query(&literal(&imds), None), None, "system-assigned");
        assert_eq!(
            managed_identity_query(&literal(&imds), Some(" ")),
            None,
            "system-assigned"
        );
        let named = [
            imds[0],
            ("sasl.oauthbearer.config", "query=api-version=2018-02-01&client_id=c-2"),
        ];
        assert_eq!(
            managed_identity_query(&literal(&named), Some("c-1")),
            None,
            "the properties' own"
        );
        assert_eq!(
            managed_identity_query(&literal(&imds[1..]), Some("c-1")),
            None,
            "no managed identity"
        );
    }

    /// librdkafka takes the properties an Event Hubs sign-in loads as, with what the worker adds to them: each
    /// builds a client.
    #[test]
    fn an_entra_sign_in_builds_a_client() {
        let principal = literal(&[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "OAUTHBEARER"),
            ("sasl.oauthbearer.method", "oidc"),
            ("sasl.oauthbearer.client.id", "c-1"),
            ("sasl.oauthbearer.client.secret", "s-1"),
            (
                "sasl.oauthbearer.token.endpoint.url",
                "https://127.0.0.1:1/t-1/oauth2/v2.0/token",
            ),
            ("sasl.oauthbearer.scope", "https://acme.servicebus.windows.net/.default"),
        ]);
        // The metadata service's own address, moved to this host so the test asks nothing of the network.
        let managed = literal(&[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "OAUTHBEARER"),
            ("sasl.oauthbearer.method", "oidc"),
            ("sasl.oauthbearer.metadata.authentication.type", "azure_imds"),
            (
                "sasl.oauthbearer.token.endpoint.url",
                "http://127.0.0.1:1/metadata/identity/oauth2/token",
            ),
            (
                "sasl.oauthbearer.config",
                "query=api-version=2018-02-01&resource=https://acme",
            ),
        ]);
        for props in [principal, managed] {
            let mut config = ClientConfig::new();
            config.set("bootstrap.servers", "127.0.0.1:1");
            apply_client_config(&mut config, &props, None, &HeldSecrets::default()).expect("applies");
            assert!(
                config.get("https.ca.pem").is_some(),
                "the token endpoint is trusted as a broker is"
            );
            let built: Result<BaseProducer, _> = config.create();
            assert!(built.is_ok(), "{:?}: {:?}", props.literal, built.err());
        }
    }

    /// The ClientHello a librdkafka client set up with `props` sends its broker.
    fn client_hello(props: &[(&str, &str)]) -> rustls::server::Accepted {
        let broker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", broker.local_addr().unwrap().to_string());
        apply_client_config(&mut config, &literal(props), None, &HeldSecrets::default()).expect("applies");
        // librdkafka connects from threads of its own while the producer lives.
        let _producer: BaseProducer = config.create().expect("builds");
        broker.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match broker.accept() {
                Ok((stream, _)) => break stream,
                Err(e) => assert!(Instant::now() < deadline, "no client connected: {e}"),
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut hello = rustls::server::Acceptor::default();
        loop {
            assert_ne!(
                hello.read_tls(&mut stream).expect("a ClientHello in time"),
                0,
                "the client hung up"
            );
            if let Some(accepted) = hello.accept().map_err(|(e, _)| e).expect("a ClientHello") {
                return accepted;
            }
        }
    }

    /// `offered`, in an order two lists can be compared in.
    fn sorted<T: std::fmt::Debug>(offered: impl IntoIterator<Item = T>) -> Vec<String> {
        let mut names: Vec<String> = offered.into_iter().map(|o| format!("{o:?}")).collect();
        names.sort();
        names
    }

    /// Read from the ClientHello, because librdkafka accepts a list it does not apply to every TLS version.
    #[test]
    fn a_broker_is_offered_what_the_rest_of_smeltrs_tls_offers() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let accepted = client_hello(&[("security.protocol", "SSL")]);
        let hello = accepted.client_hello();
        assert_eq!(
            sorted(hello.cipher_suites()),
            sorted(provider.cipher_suites.iter().map(|s| s.suite()))
        );
        assert_eq!(
            sorted(hello.named_groups().expect("groups")),
            sorted(provider.kx_groups.iter().map(|g| g.name()))
        );
        // AWS-LC's OpenSSL API has no name for ML-DSA.
        assert_eq!(
            sorted(hello.signature_schemes()),
            sorted(provider.signature_verification_algorithms.supported_schemes())
                .into_iter()
                .filter(|scheme| !scheme.starts_with("ML_DSA"))
                .collect::<Vec<_>>()
        );
    }

    /// A broker that takes none of the lists stays reachable: its connector names what it does take.
    #[test]
    fn a_connectors_own_properties_replace_the_tls_lists() {
        let accepted = client_hello(&[
            ("security.protocol", "SSL"),
            ("ssl.cipher.suites", "ECDHE-RSA-AES128-SHA"),
            ("ssl.curves.list", "X25519"),
            ("ssl.sigalgs.list", "rsa_pkcs1_sha1"),
        ]);
        let hello = accepted.client_hello();
        assert!(
            hello
                .cipher_suites()
                .contains(&rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA)
        );
        assert_eq!(hello.named_groups(), Some(&[rustls::NamedGroup::X25519][..]));
        assert_eq!(hello.signature_schemes(), [rustls::SignatureScheme::RSA_PKCS1_SHA1]);
    }

    /// AWS-LC keeps TLS 1.2 and TLS 1.3 suites in two lists. It accepts a value that names suites for only one of them.
    #[test]
    fn a_connector_may_name_only_tls_1_3_suites() {
        let accepted = client_hello(&[
            ("security.protocol", "SSL"),
            ("ssl.cipher.suites", "TLS_AES_256_GCM_SHA384"),
        ]);
        assert_eq!(
            accepted.client_hello().cipher_suites(),
            [rustls::CipherSuite::TLS13_AES_256_GCM_SHA384]
        );
    }

    /// Counts what librdkafka asks it for a token with.
    #[derive(Default)]
    struct Asked(Mutex<Vec<Option<String>>>);

    impl ClientContext for Asked {
        const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

        fn generate_oauth_token(&self, config: Option<&str>) -> Result<OAuthToken, Box<dyn std::error::Error>> {
            self.0.lock().push(config.map(str::to_string));
            Err("asked".into())
        }
    }

    impl rdkafka::consumer::ConsumerContext for Asked {}

    #[test]
    fn a_pod_with_a_workload_identity_asks_the_clients_context_for_its_token() {
        let managed = literal(&[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "OAUTHBEARER"),
            ("sasl.oauthbearer.method", "oidc"),
            ("sasl.oauthbearer.metadata.authentication.type", "azure_imds"),
            (
                "sasl.oauthbearer.config",
                "query=api-version=2018-02-01&resource=https://acme.servicebus.windows.net",
            ),
        ]);
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", "127.0.0.1:1").set("group.id", "g");
        apply_client_config_on(&mut config, &managed, None, &HeldSecrets::default(), true).expect("applies");
        assert_eq!(config.get("sasl.oauthbearer.method"), None);
        assert_eq!(config.get("sasl.oauthbearer.metadata.authentication.type"), None);
        assert_eq!(config.get("https.ca.pem"), None, "librdkafka asks no token endpoint");
        let consumer: BaseConsumer<Asked> = config.create_with_context(Asked::default()).expect("builds");
        let deadline = Instant::now() + Duration::from_secs(5);
        while consumer.context().0.lock().is_empty() && Instant::now() < deadline {
            consumer.poll(Duration::from_millis(50));
        }
        assert_eq!(
            consumer.context().0.lock().first(),
            Some(&Some(
                "smeltr.workload.scope=https://acme.servicebus.windows.net/.default".to_string()
            ))
        );
    }
}
