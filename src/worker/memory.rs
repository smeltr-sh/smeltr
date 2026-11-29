//! Whether what a deployment may hold in memory fits what its worker may use.
//!
//! Each part of a deployment has a ceiling of its own: a source's fetch queue, a destination's buffer, the columnar
//! budget the transform threads share. A deployment whose ceilings add up to more than the worker's memory limit can
//! be killed for memory under load. It is warned of, never refused: the ceilings are worst cases that rarely all fill
//! at once. The warning is logged at deploy time and again every [`crate::logs::RELOG_EVERY`] while it holds,
//! because the leader's warning for the site fades a while after the last log; a deploy that fits logs nothing, and
//! its warning fades.
//!
//! A worker that knows its memory sizes each deployment to it ([`fit`]): what the bundle fixes is set aside, and the
//! columnar budget, the fetch queues the bundle leaves out, and what the destination queues and the sources borrow
//! share the rest.

use std::cell::Cell;
use std::time::Instant;

use crate::config_file::{BufferBytes, FetchBytes};
use crate::core::id::{DestId, SourceId};
use crate::io::settings::{
    DestinationConfig, DestinationKind, KafkaSourceConfig, LogAnalyticsDestinationConfig, OtlpDestinationConfig,
    SourceConfig, SourceKind, StartPosition, max_in_flight,
};
use crate::topology::TopologyConfig;

/// One thing a deployment holds memory for, and the most it may hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Part {
    /// What the warning calls it, naming its owner.
    name: String,
    /// What it is, the same for every owner: the `part` label of `smeltr_memory_part_bytes`.
    pub(crate) part: &'static str,
    pub(crate) owner: Owner,
    pub(crate) bytes: u64,
}

/// Whose a part is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Owner {
    /// The worker's, shared by everything it runs.
    Worker,
    Source(SourceId),
    Destination(DestId),
}

impl Part {
    /// A part the worker holds whatever its sources and destinations, called `name` in the warning.
    pub(super) fn worker(name: impl Into<String>, part: &'static str, bytes: usize) -> Part {
        Part {
            name: name.into(),
            part,
            owner: Owner::Worker,
            bytes: bytes as u64,
        }
    }

    pub(super) fn source(source: &SourceConfig, part: &'static str, bytes: usize) -> Part {
        Part {
            name: format!("source {:?} {part}", source.name),
            part,
            owner: Owner::Source(source.id),
            bytes: bytes as u64,
        }
    }

    pub(super) fn destination(destination: &DestinationConfig, part: &'static str, bytes: usize) -> Part {
        Part {
            name: format!("destination {:?} {part}", destination.name),
            part,
            owner: Owner::Destination(destination.id),
            bytes: bytes as u64,
        }
    }
}

/// What `sources` hold beyond their lanes, at most: each source's own part, and each Kafka client once, however many
/// of the sources share it (`io::kafka::Clients`).
pub(super) fn source_parts<'a>(sources: impl IntoIterator<Item = &'a SourceConfig>) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut clients: Vec<&SourceConfig> = Vec::new();
    for source in sources {
        parts.extend(source_part(source));
        if let SourceKind::Kafka(k) = &source.kind
            && !clients.iter().any(|c| one_client(c, source))
        {
            clients.push(source);
            parts.push(Part::source(
                source,
                "kafka client",
                crate::io::kafka::ClientSizing::of(k).ceiling(),
            ));
        }
    }
    parts
}

/// Whether two Kafka sources read through one client: the same brokers, group, TLS, properties, `fetchBytes`
/// and fallback for a partition with no committed offset (`io::kafka::Clients`).
fn one_client(a: &SourceConfig, b: &SourceConfig) -> bool {
    let (SourceKind::Kafka(ka), SourceKind::Kafka(kb)) = (&a.kind, &b.kind) else {
        return false;
    };
    let latest = |k: &KafkaSourceConfig| matches!(k.start, StartPosition::Latest);
    ka.brokers == kb.brokers
        && ka.group_id == kb.group_id
        && a.tls == b.tls
        && ka.props == kb.props
        && ka.fetch_bytes == kb.fetch_bytes
        && latest(ka) == latest(kb)
}

/// What `source` holds beyond its lane, at most, and beyond any client it shares. `None` for a kind that sets no bound
/// of its own: what it reads goes straight to its lane.
fn source_part(source: &SourceConfig) -> Option<Part> {
    match &source.kind {
        // Its inbox, which pauses its partitions once it passes half a fetch, so the record that crosses it, as large
        // as half a fetch, can take it to a whole one.
        SourceKind::Kafka(k) => Some(Part::source(source, "inbox", k.fetch_bytes)),
        // The objects fetched ahead of the one being read, in a bank of their own.
        SourceKind::Objects(_) => Some(Part::source(source, "fetches", crate::io::object_source::ROOM as usize)),
        // What the rest hold is their memory account: its reserve here, and what it borrows of the sources' bank.
        SourceKind::Receiver(_) | SourceKind::Api(_) | SourceKind::Sql(_) => None,
        SourceKind::Metrics(_) | SourceKind::Logs(_) => None,
    }
}

/// The reserve of `kind`'s memory account in the sources' bank: what it can always hold, whatever the other sources
/// hold. `None` for a kind that holds no account.
pub(super) fn source_reserve(kind: &SourceKind) -> Option<usize> {
    match kind {
        SourceKind::Receiver(r) => Some(crate::io::receiver::reserve(r)),
        // A reserve fits in `usize` wherever a record of it could be held.
        SourceKind::Objects(_) => usize::try_from(crate::io::object_source::reading(crate::io::PAYLOAD_RESERVE)).ok(),
        // The whole answer is held while it is framed into records, and a record as large as the answer is copied once
        // more as it is handed over to the reader.
        SourceKind::Api(_) => usize::try_from(crate::io::api::RESERVE).ok(),
        SourceKind::Sql(_) => usize::try_from(crate::io::PAYLOAD_RESERVE).ok(),
        SourceKind::Kafka(_) | SourceKind::Metrics(_) | SourceKind::Logs(_) => None,
    }
}

/// What one sender of an HTTP-like destination holds whatever it sends: its thread, its connection, and what the
/// allocator keeps of it. Measured at about 4 MiB, and 4.5 MiB gzipping; counted at 6 MiB for what the allocator keeps
/// besides.
pub const SENDER_BYTES: usize = 6 * 1024 * 1024;

/// What one sender of `destination` holds with its request in flight: [`SENDER_BYTES`], and its request's copies,
/// each up to the destination's request size. 0 for a destination with no senders. `tests/sender-memory-tests.rs`
/// measures it.
pub fn sender_bytes(destination: &DestinationConfig) -> usize {
    senders(destination).map_or(0, |s| s.each)
}

/// What the senders of a destination hold: one per request it may have outstanding. 0 for a destination with none.
pub(super) fn senders_bytes(destination: &DestinationConfig) -> usize {
    senders(destination).map_or(0, |s| s.most * s.each)
}

/// What the senders a destination starts with hold. A destination sized to the worker's memory holds these whatever
/// the traffic; each it spawns past them takes its own from its queue's account (`runtime::egress::Egress::charging_senders`).
pub(super) fn starting_senders_bytes(destination: &DestinationConfig) -> usize {
    senders(destination).map_or(0, |s| s.start * s.each)
}

/// The senders of a destination that sends requests: the most it may have outstanding, the count it starts with, and
/// what each holds. `None` for a destination with none.
struct Senders {
    most: usize,
    start: usize,
    each: usize,
}

fn senders(destination: &DestinationConfig) -> Option<Senders> {
    // A request's copies while it is in flight: the items it carries, which a retry is built from, the body made of
    // them, and what the body becomes on the way: compressed, or for OTLP and Prometheus, framed from the payloads transform
    // encoded, grouped by what they came under.
    let (request_bytes, start, copies) = match &destination.kind {
        DestinationKind::Elasticsearch(e) => (e.max_bulk_bytes, e.in_flight, 4),
        DestinationKind::SplunkHec(s) => (s.max_request_bytes, s.in_flight, 3),
        DestinationKind::Http(h) => (h.max_request_bytes, h.in_flight, 3),
        DestinationKind::LogAnalytics(LogAnalyticsDestinationConfig { http, .. }) => {
            (http.max_request_bytes, http.in_flight, 3)
        }
        DestinationKind::Prometheus(p) => (p.max_request_bytes, p.in_flight, 4),
        DestinationKind::Otlp(OtlpDestinationConfig { http, .. }) => (http.max_request_bytes, http.in_flight, 4),
        DestinationKind::Kafka(_)
        | DestinationKind::Objects(_)
        | DestinationKind::Iceberg(_)
        | DestinationKind::Delta(_) => return None,
    };
    let most = max_in_flight(destination.buffer_bytes, request_bytes);
    Some(Senders {
        most,
        start: start.clamp(1, most),
        each: SENDER_BYTES + copies * request_bytes,
    })
}

/// What `destination` holds, at most: its buffer, its senders, and for a file destination (objects, a table) the
/// files it has open.
pub(super) fn destination_parts(destination: &DestinationConfig) -> Vec<Part> {
    let buffer = destination.buffer_bytes;
    let mut parts = vec![Part::destination(destination, "buffer", buffer)];
    let senders = senders_bytes(destination);
    if senders > 0 {
        parts.push(Part::destination(destination, "senders", senders));
    }
    let in_flight = match &destination.kind {
        DestinationKind::Objects(c) => Some(c.in_flight),
        DestinationKind::Iceberg(c) => Some(c.in_flight),
        DestinationKind::Delta(c) => Some(c.in_flight),
        _ => None,
    };
    if let Some(in_flight) = in_flight {
        // An open file's take, codec and upload are held within the destination's buffer (`io::files::CodecBytes::fit`).
        parts.push(Part::destination(
            destination,
            "open files",
            (crate::io::files::MAX_OPEN_FILES * crate::io::files::open_file_bytes(in_flight)).min(buffer),
        ));
    }
    parts
}

/// What a worker process holds whatever it runs: its code, its allocator's slack and its threads' stacks.
pub const BASELINE_BYTES: usize = 150 * 1024 * 1024;

/// The least columnar budget a worker sized to its memory gives its transform threads, however little is left.
pub const LEAST_COLUMNAR_BYTES: usize = 64 * 1024 * 1024;

/// The most columnar budget a worker sized to its memory gives each transform thread. Past it a thread's batches no
/// longer wait on the budget, so more memory serves the queues.
pub const COLUMNAR_BYTES_PER_THREAD: usize = 128 * 1024 * 1024;

/// What [`fit`] gives a deployment to run under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fit {
    /// The columnar budget.
    pub(crate) columnar: usize,
    /// What the egress bank lends above the destinations' reserves, together. 0 when no destination is delivered to.
    pub(crate) egress: usize,
    /// The most raw bytes one batch holds. A lane holds its batches, and a destination queue left unset reserves one.
    pub(crate) batch_bytes: usize,
    /// What the sources' memory bank lends above their reserves, together. 0 when no source holds an account.
    pub(crate) sources: usize,
}

/// The least a batch may be cut to when memory is short: below it the work per batch outweighs the batch.
pub const LEAST_BATCH_BYTES: usize = 512 * 1024;

/// Sizes `topology` to `memory`, the bytes its worker may use, and gives what to run it under.
///
/// The parts held whatever the traffic are set aside first:
/// - the worker's two processes, and the lanes (`lane_batches` batches);
/// - the fetch queue of every source that states one;
/// - each destination's reserves ([`reserves`]): the `bufferBytes` it states, or one batch for each destination that
///   states none (`TopologyConfig::fitted`); and the senders each starts with;
/// - the reserve of each source's memory account (`source_reserve`), which holds the largest payload every worker
///   takes ([`crate::io::PAYLOAD_RESERVE`]).
///
/// Those grow with the count of sources and destinations, so the batch is cut when memory is short: 4 MiB, cut down
/// to 512 KiB when the lanes and reserves would otherwise take more than half the memory.
///
/// The rest is shared: the columnar budget, the fetch queues the bundle leaves out, the egress bank every destination
/// borrows from above its reserves, and the sources' memory bank, which their accounts borrow from above theirs. The columnar budget takes
/// half, unless `stated_columnar` fixes it, and below 128 MiB for each of its `threads` transform threads. A queue's
/// share follows its default, so an object store's buffer, which sets how large its files grow, weighs four times
/// another's; a source's account weighs as one default queue. A claim held at a bound gives the rest what its share would have
/// exceeded.
///
/// A destination's queue holds what raises its throughput (`runtime::egress::pacing`), borrowing from the
/// egress bank as far as its share of it, so a busy one takes what idle ones leave and a slow one holds little. A source's
/// account grows as far as its share of the sources' bank. Only `delivered` destinations are sized: the rest are never built.
///
/// Lookup tables are left out: they are mapped files, whose pages the kernel drops under pressure.
pub(super) fn fit(
    topology: &mut TopologyConfig,
    delivered: &[DestId],
    lane_batches: usize,
    memory: usize,
    threads: usize,
    stated_columnar: Option<usize>,
) -> Fit {
    let sources: Vec<usize> = (0..topology.sources.len())
        .filter(|&i| topology.fitted.sources.contains(&topology.sources[i].id))
        .collect();
    let destinations: Vec<usize> = (0..topology.destinations.len())
        .filter(|&i| {
            let d = &topology.destinations[i];
            delivered.contains(&d.id) && topology.fitted.destinations.contains(&d.id)
        })
        .collect();
    let fitted_destinations = || destinations.iter().map(|&i| &topology.destinations[i]);
    let delivered_destinations = || (topology.destinations.iter()).filter(|d| delivered.contains(&d.id));
    let batches = lane_batches + fitted_destinations().map(|d| reserve_batches(&d.kind)).sum::<usize>();
    let batch_bytes = (memory.saturating_sub(2 * BASELINE_BYTES) / 2 / batches.max(1))
        .clamp(LEAST_BATCH_BYTES, crate::worker::deploy::TICK_MAX_BYTES)
        / LEAST_BATCH_BYTES
        * LEAST_BATCH_BYTES;
    let reserves: Vec<usize> = topology
        .sources
        .iter()
        .filter_map(|s| source_reserve(&s.kind))
        .collect();
    // A worker is two processes, its supervisor and the runtime running the deployment.
    let fixed = 2 * BASELINE_BYTES as u64
        + source_parts(
            topology
                .sources
                .iter()
                .filter(|s| !topology.fitted.sources.contains(&s.id)),
        )
        .iter()
        .map(|p| p.bytes)
        .sum::<u64>()
        + reserves.iter().sum::<usize>() as u64
        + (lane_batches * batch_bytes) as u64
        + delivered_destinations()
            .flat_map(|d| reserve_parts(d, topology.fitted.destinations.contains(&d.id), batch_bytes))
            .map(|p| p.bytes)
            .sum::<u64>();
    let FetchClaims { mut claims, floor } = fetch_claims(sources.iter().map(|&i| &topology.sources[i]));
    let left = (memory as u64).saturating_sub(fixed + floor) as usize;

    // The egress bank weighs what its queues would together: each its weight, as often as its buffer is held. Nothing
    // bounds it above: a queue grows as far as its throughput asks and its share allows.
    let buffers: u64 = delivered_destinations()
        .map(|d| buffer_weight(&d.kind) * buffer_halves(&d.kind))
        .sum();
    if buffers > 0 {
        claims.push(Claim {
            weight: buffers / 2,
            halves: 2,
            least: 0,
            most: usize::MAX,
        });
    }
    // The sources with memory accounts weigh as many default queues: each holds about as much as one. Nothing bounds
    // them above: a source holds what it is sent or reads into the memory the worker has, as a destination's queue
    // does.
    if !reserves.is_empty() {
        claims.push(Claim {
            weight: 2 * reserves.len() as u64,
            halves: 2,
            least: 0,
            most: usize::MAX,
        });
    }
    let left = match stated_columnar {
        Some(stated) => left.saturating_sub(stated),
        None => {
            // The columnar budget weighs as much as the queues together, as often as they are held: half of what is
            // left between them, or all of it when there are none.
            let queues: u64 = claims.iter().map(|c| c.weight * c.halves).sum();
            claims.push(Claim {
                weight: (queues / 2).max(1),
                halves: 2,
                least: LEAST_COLUMNAR_BYTES,
                most: (threads * COLUMNAR_BYTES_PER_THREAD).max(LEAST_COLUMNAR_BYTES),
            });
            left
        }
    };
    let mut sizes = share(&claims, left).into_iter();
    for &i in &sources {
        topology.sources[i]
            .kind
            .set_fetch_bytes(sizes.next().expect("one size per claim"));
    }
    let egress = if buffers > 0 {
        sizes.next().expect("the egress bank's size")
    } else {
        0
    };
    let sources = if reserves.is_empty() {
        0
    } else {
        sizes.next().expect("the sources' bank's size")
    };
    Fit {
        columnar: stated_columnar.unwrap_or_else(|| sizes.next().expect("the columnar budget's size")),
        egress,
        batch_bytes,
        sources,
    }
}

/// The bytes of memory each byte in a destination's egress queue stands for: twice for an object store or table,
/// whose open files encode what its buffer holds. A Kafka destination's producer borrows for what it holds itself
/// (`io::kafka::RecordCost`).
pub(super) fn queue_charge(kind: &DestinationKind) -> usize {
    if kind.writes_files() { 2 } else { 1 }
}

/// The batches a destination sized to the worker's memory keeps for itself: its queue's reserve, one batch at its
/// charge, and for a Kafka destination one batch more for what its producer holds of a batch (`io::kafka::RecordCost`),
/// so one batch always goes whatever its queue holds.
pub(super) fn reserve_batches(kind: &DestinationKind) -> usize {
    queue_charge(kind) + producer_batches(kind)
}

/// The batches a destination's producer holds a reserve of its own for, beside its queue's: a Kafka destination's.
pub(super) fn producer_batches(kind: &DestinationKind) -> usize {
    usize::from(matches!(kind, DestinationKind::Kafka(_)))
}

/// What a destination keeps of the egress bank for itself, never lent to another: its queue's reserve and its
/// producer's. Above them both borrow from the bank.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Reserves {
    /// What its queue can always hold, at its charge ([`queue_charge`]).
    pub(super) queue: usize,
    /// What its producer can always hold to send what the queue holds. Kept apart from the queue's, so the delivery
    /// units the queue holds never take the room their sending needs.
    pub(super) producer: usize,
}

/// `destination`'s reserves on the egress bank. One that states `bufferBytes` keeps it, and a Kafka destination
/// splits it between its queue and its producer (`DestinationConfig::queue_bytes`). One that states none, which the
/// worker sizes to its memory (`fitted`), keeps [`reserve_batches`] of `batch_bytes`.
pub(super) fn reserves(destination: &DestinationConfig, fitted: bool, batch_bytes: usize) -> Reserves {
    let kind = &destination.kind;
    let (rows, producer) = match fitted {
        true => (batch_bytes, batch_bytes * producer_batches(kind)),
        false => (destination.queue_bytes(), destination.producer_bytes()),
    };
    Reserves {
        queue: rows * queue_charge(kind),
        producer,
    }
}

/// What `destination` keeps for itself when it borrows from the egress bank: its [`reserves`], and the senders it
/// starts with.
pub(super) fn reserve_parts(destination: &DestinationConfig, fitted: bool, batch_bytes: usize) -> Vec<Part> {
    let Reserves { queue, producer } = reserves(destination, fitted, batch_bytes);
    let mut parts = vec![Part::destination(destination, "reserve", queue + producer)];
    let senders = starting_senders_bytes(destination);
    if senders > 0 {
        parts.push(Part::destination(destination, "senders", senders));
    }
    parts
}

/// What the Kafka sources being fitted hold of their `fetchBytes`, and what their clients hold whatever `fetchBytes` is.
struct FetchClaims {
    /// Each source's claim, in the order given.
    claims: Vec<Claim>,
    /// What each client to many brokers can hold beyond its `fetchBytes` (`io::kafka::ClientSizing::floor`), summed:
    /// set aside before any claim is sized.
    floor: u64,
}

/// Each Kafka source's claim on its `fetchBytes`. A source holds all of it in its inbox; the first source of each
/// client holds that client too: its `fetchBytes` once more, beyond the client's floor. Equal weights get equal sizes,
/// so the sources of one client are sized alike and still share it.
fn fetch_claims<'a>(sources: impl IntoIterator<Item = &'a SourceConfig>) -> FetchClaims {
    let mut clients: Vec<&SourceConfig> = Vec::new();
    let mut floor = 0;
    let claims = sources
        .into_iter()
        .map(|source| {
            let client: u64 = match &source.kind {
                SourceKind::Kafka(k) if !clients.iter().any(|c| one_client(c, source)) => {
                    clients.push(source);
                    floor += crate::io::kafka::ClientSizing::of(k).floor() as u64;
                    2
                }
                _ => 0,
            };
            Claim {
                weight: 2,
                halves: 2 + client,
                least: FetchBytes::MIN,
                most: FetchBytes::MAX,
            }
        })
        .collect();
    FetchClaims { claims, floor }
}

/// How many halves of its `bufferBytes` a destination holds: an object store or table holds it twice, once more for
/// the open files encoding it.
fn buffer_halves(kind: &DestinationKind) -> u64 {
    if kind.writes_files() { 4 } else { 2 }
}

/// A destination's weight in sharing memory: its default, against a default buffer's 2.
fn buffer_weight(kind: &DestinationKind) -> u64 {
    if kind.writes_files() {
        2 * (BufferBytes::OBJECT_DEFAULT / BufferBytes::DEFAULT) as u64
    } else {
        2
    }
}

/// One part's claim on what the fixed parts leave: its share, how many halves of its size it holds, and the least and
/// most it may be. A queue at its default weighs 2, so the columnar budget can weigh half of all the queues exactly.
struct Claim {
    weight: u64,
    halves: u64,
    least: usize,
    most: usize,
}

/// Each claim's size, in proportion to its weight within its bounds, the whole held within `bytes` wherever every
/// least fits. A claim held at a bound gives what its share would have exceeded back to the rest.
fn share(claims: &[Claim], bytes: usize) -> Vec<usize> {
    let mut sizes: Vec<Option<usize>> = vec![None; claims.len()];
    loop {
        let settled: u64 = claims
            .iter()
            .zip(&sizes)
            .filter_map(|(c, s)| s.map(|s| c.halves * s as u64 / 2))
            .sum();
        let unsettled = (bytes as u64).saturating_sub(settled);
        let shares: u64 = claims
            .iter()
            .zip(&sizes)
            .filter(|(_, s)| s.is_none())
            .map(|(c, _)| c.weight * c.halves)
            .sum();
        let size = |c: &Claim| (unsettled.saturating_mul(2 * c.weight) / shares.max(1)).min(usize::MAX as u64) as usize;
        // A claim below its least is settled first: raising it takes from the others. One above its most is settled
        // once none is below, as lowering it gives to them.
        let below: Vec<usize> = (0..claims.len())
            .filter(|&i| sizes[i].is_none() && size(&claims[i]) < claims[i].least)
            .collect();
        let bound: Vec<usize> = if below.is_empty() {
            (0..claims.len())
                .filter(|&i| sizes[i].is_none() && size(&claims[i]) > claims[i].most)
                .collect()
        } else {
            below
        };
        if bound.is_empty() {
            return claims
                .iter()
                .zip(sizes)
                .map(|(c, s)| s.unwrap_or_else(|| size(c)))
                .collect();
        }
        for i in bound {
            sizes[i] = Some(size(&claims[i]).clamp(claims[i].least, claims[i].most));
        }
    }
}

/// The parts' sum, when it is more than `limit`.
pub(super) fn overcommitted(parts: &[Part], limit: u64) -> Option<u64> {
    let sum = parts.iter().map(|p| p.bytes).sum::<u64>();
    (sum > limit).then_some(sum)
}

/// Each part and its share, largest first, for the log.
fn describe(parts: &[Part]) -> String {
    let mut sorted: Vec<&Part> = parts.iter().collect();
    sorted.sort_by_key(|p| std::cmp::Reverse(p.bytes));
    sorted
        .iter()
        .map(|p| format!("{} {}", p.name, mib(p.bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn mib(bytes: u64) -> String {
    format!("{:.0} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// Logs the warning when `parts` add up to more than `limit`. Whether it did.
fn warn_if_overcommitted(parts: &[Part], limit: Option<u64>) -> bool {
    // A limit that cannot be read says nothing about fitting.
    let Some(limit) = limit else {
        return false;
    };
    let Some(sum) = overcommitted(parts, limit) else {
        return false;
    };
    let described = describe(parts);
    tracing::warn!(
        name: "memory_overcommitted", target: "processes",
        parts = %described,
        sum_bytes = sum,
        limit_bytes = limit,
        "what this deployment may hold in memory adds up to {} against a limit of {}: {}",
        mib(sum),
        mib(limit),
        described,
    );
    true
}

/// A deployment whose parts do not fit, and when that was last logged.
pub(super) struct Overcommit {
    parts: Vec<Part>,
    logged: Cell<Instant>,
}

/// Logs the warning now when `parts` do not fit `limit`, and gives what to log it again from. `None` when they fit:
/// a deployment's parts do not grow, so one that fits at deploy time is not checked again.
pub(super) fn check(parts: Vec<Part>, limit: Option<u64>) -> Option<Overcommit> {
    warn_if_overcommitted(&parts, limit).then(|| Overcommit {
        parts,
        logged: Cell::new(Instant::now()),
    })
}

impl Overcommit {
    /// Logs the warning again once its last log is [`crate::logs::RELOG_EVERY`] old, while `limit` still says the
    /// parts do not fit. `limit` is read each time, so a limit raised under a running deployment ends the warning.
    pub(super) fn relog_if_due(&self, limit: impl FnOnce() -> Option<u64>) {
        if self.logged.get().elapsed() >= crate::logs::RELOG_EVERY {
            warn_if_overcommitted(&self.parts, limit());
            self.logged.set(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1024 * 1024;

    /// One Kafka source on one broker that states its 64 MiB `fetchBytes`; an Elasticsearch and an S3 destination that
    /// leave `bufferBytes` out, and a Kafka one that states 8 MiB.
    fn bundle() -> TopologyConfig {
        crate::config_file::load_str(
            r#"{
              "version": 1,
              "sources": [
                { "id": "in", "type": "kafka", "brokers": "b1:9092", "topics": ["in"], "groupId": "g", "fetchBytes": 67108864 }
              ],
              "destinations": [
                { "id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" },
                { "id": "lake", "type": "s3", "bucket": "logs", "format": "parquet" },
                { "id": "out", "type": "kafka", "brokers": "b1:9092", "defaultTopic": "t", "bufferBytes": 8388608 }
              ]
            }"#,
        )
        .expect("the bundle loads")
        .topology
    }

    fn buffer(topology: &TopologyConfig, name: &str) -> usize {
        let d = topology.destinations.iter().find(|d| d.name == name).expect("named");
        d.buffer_bytes
    }

    fn every(topology: &TopologyConfig) -> Vec<DestId> {
        topology.destinations.iter().map(|d| d.id).collect()
    }

    /// What the bundle fixes: the process, the source's client and inbox, and the stated buffer.
    fn fixed() -> usize {
        let SourceKind::Kafka(k) = &bundle().sources[0].kind else {
            panic!("a Kafka source")
        };
        2 * BASELINE_BYTES + 64 * MIB + crate::io::kafka::ClientSizing::of(k).ceiling() + 8 * MIB
    }

    #[test]
    fn open_files_hold_their_takes_and_uploads_up_to_their_buffer() {
        let open_files = |extra: &str| {
            let topology = crate::config_file::load_str(&format!(
                r#"{{ "version": 1, "destinations": [
                     {{ "id": "lake", "type": "s3", "bucket": "logs", "format": "parquet"{extra} }} ] }}"#
            ))
            .expect("the bundle loads")
            .topology;
            let parts = destination_parts(&topology.destinations[0]);
            parts.iter().find(|p| p.part == "open files").expect("open files").bytes
        };
        assert_eq!(open_files(""), BufferBytes::OBJECT_DEFAULT as u64);
        // Each of 64 files: a 32 MiB take, the part its upload fills and the 2 on their way.
        let large = r#", "bufferBytes": 8589934592, "inFlight": 2"#;
        assert_eq!(open_files(large), 64 * (32 + 3 * 8) * MIB as u64);
    }

    #[test]
    fn a_prometheus_destination_holds_its_senders() {
        let topology = crate::config_file::load_str(
            r#"{ "version": 1, "destinations": [
                 { "id": "prom", "type": "prometheus", "url": "http://prom:9090/api/v1/write" } ] }"#,
        )
        .expect("the bundle loads")
        .topology;
        let d = &topology.destinations[0];
        let DestinationKind::Prometheus(p) = &d.kind else {
            panic!("a Prometheus destination");
        };
        let parts = destination_parts(d);
        let senders = parts.iter().find(|p| p.part == "senders").expect("senders").bytes;
        assert_eq!(
            senders,
            (max_in_flight(d.buffer_bytes, p.max_request_bytes) * (SENDER_BYTES + 4 * p.max_request_bytes)) as u64
        );
    }

    #[test]
    fn only_the_buffers_a_bundle_leaves_out_are_fitted() {
        let topology = bundle();
        let fitted: Vec<&str> = topology
            .destinations
            .iter()
            .filter(|d| topology.fitted.destinations.contains(&d.id))
            .map(|d| d.name.as_str())
            .collect();
        assert_eq!(fitted, ["es", "lake"]);
    }

    /// The reserves of the buffers the bundle leaves out: Elasticsearch's 4 MiB, and the object store's held twice.
    const RESERVES: usize = 4 * MIB + 2 * 4 * MIB + SENDERS;

    /// Elasticsearch's senders: the four it starts with, each with four copies of its 5 MiB bulk request. Those it
    /// spawns past them borrow from the egress bank.
    const SENDERS: usize = 4 * (SENDER_BYTES + 4 * 5 * MIB);

    #[test]
    fn the_columnar_budget_and_the_egress_bank_share_what_the_bundle_leaves_half_each() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let left = 4096 * MIB - fixed() - RESERVES;
        let fitted = fit(&mut topology, &delivered, 0, 4096 * MIB, 32, None);
        assert_eq!(fitted.columnar, left / 2);
        assert_eq!(fitted.egress, left / 2);
        assert_eq!(
            buffer(&topology, "es"),
            BufferBytes::DEFAULT,
            "a buffer left out keeps its default, and so its senders"
        );
        assert_eq!(buffer(&topology, "out"), 8 * MIB, "a stated buffer is kept");
    }

    #[test]
    fn the_columnar_budget_stops_at_128_mib_a_thread_and_the_egress_bank_takes_the_rest() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let left = 4096 * MIB - fixed() - RESERVES;
        let fitted = fit(&mut topology, &delivered, 0, 4096 * MIB, 2, None);
        assert_eq!(fitted.columnar, 256 * MIB);
        assert_eq!(
            fitted.egress,
            left - 256 * MIB,
            "a queue grows as far as its throughput asks"
        );
    }

    #[test]
    fn a_stated_columnar_budget_leaves_the_rest_to_the_egress_bank() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let fitted = fit(&mut topology, &delivered, 0, 1024 * MIB, 8, Some(256 * MIB));
        assert_eq!(fitted.columnar, 256 * MIB);
        assert_eq!(fitted.egress, 1024 * MIB - fixed() - RESERVES - 256 * MIB);
    }

    #[test]
    fn an_unset_fetch_queue_takes_a_share_held_in_its_inbox_and_its_client() {
        let mut topology = crate::config_file::load_str(
            r#"{
              "version": 1,
              "sources": [
                { "id": "in", "type": "kafka", "brokers": "b1:9092,b2:9092", "topics": ["in"], "groupId": "g" }
              ],
              "destinations": [
                { "id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" }
              ]
            }"#,
        )
        .expect("the bundle loads")
        .topology;
        let delivered = every(&topology);
        let SourceKind::Kafka(k) = &topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        let left = 1024 * MIB - 2 * BASELINE_BYTES - 4 * MIB - SENDERS - crate::io::kafka::ClientSizing::of(k).floor();
        let fitted = fit(&mut topology, &delivered, 0, 1024 * MIB, 8, None);
        let SourceKind::Kafka(k) = &topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        // `fetchBytes` is held twice: once in the source's inbox and once in its client, beyond the least request the
        // client asks of each broker; the egress bank once; the columnar budget as much as both together.
        assert_eq!(fitted.columnar, left / 2);
        assert_eq!(k.fetch_bytes, left / 6);
        assert_eq!(fitted.egress, left / 6);
    }

    /// Kafka sources that share a client hold it once, each with an inbox of its own; one in another group holds a
    /// client of its own. Sized to memory, the sources of one client are sized alike, so they still share it.
    #[test]
    fn sources_sharing_a_kafka_client_hold_it_once() {
        let mut topology = crate::config_file::load_str(
            r#"{
              "version": 1,
              "sources": [
                { "id": "a", "type": "kafka", "brokers": "b1:9092", "topics": ["a"], "groupId": "g" },
                { "id": "b", "type": "kafka", "brokers": "b1:9092", "topics": ["b"], "groupId": "g" },
                { "id": "c", "type": "kafka", "brokers": "b1:9092", "topics": ["c"], "groupId": "h" }
              ],
              "destinations": [
                { "id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" }
              ]
            }"#,
        )
        .expect("the bundle loads")
        .topology;
        let names: Vec<String> = source_parts(&topology.sources).into_iter().map(|p| p.name).collect();
        assert_eq!(
            names,
            [
                "source \"a\" inbox",
                "source \"a\" kafka client",
                "source \"b\" inbox",
                "source \"c\" inbox",
                "source \"c\" kafka client",
            ]
        );

        let delivered = every(&topology);
        fit(&mut topology, &delivered, 0, 1024 * MIB, 8, None);
        let fetch: Vec<usize> = topology
            .sources
            .iter()
            .map(|s| match &s.kind {
                SourceKind::Kafka(k) => k.fetch_bytes,
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(fetch[0], fetch[1], "one client, one size");
        assert_eq!(fetch[0], fetch[2]);
    }

    #[test]
    fn the_lanes_are_set_aside() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let fitted = fit(&mut topology, &delivered, 16, 4096 * MIB, 32, None);
        assert_eq!(fitted.columnar, (4096 * MIB - fixed() - RESERVES - 64 * MIB) / 2);
    }

    /// A destination that states its buffer keeps it as its reserves and borrows above them, as one that states none
    /// does.
    #[test]
    fn a_stated_buffer_is_its_reserve_and_borrows_from_the_egress_bank() {
        let mut topology = bundle();
        let delivered: Vec<DestId> = topology
            .destinations
            .iter()
            .filter(|d| d.name == "out")
            .map(|d| d.id)
            .collect();
        let fitted = fit(&mut topology, &delivered, 0, 4096 * MIB, 8, None);
        assert_eq!(fitted.columnar, 8 * COLUMNAR_BYTES_PER_THREAD);
        assert_eq!(
            fitted.egress,
            4096 * MIB - fixed() - fitted.columnar,
            "the stated buffer is set aside as its reserves, and the bank lends the rest"
        );
        assert_eq!(
            buffer(&topology, "es"),
            BufferBytes::DEFAULT,
            "an undelivered destination is not sized"
        );
    }

    /// A stated buffer is a destination's reserves: a Kafka destination's split between its queue and its producer,
    /// a file destination's held twice. One that states none keeps a batch at its charge, and a Kafka destination a
    /// batch more for its producer.
    #[test]
    fn a_destination_reserves_its_stated_buffer_or_one_batch() {
        let topology = bundle();
        let named = |name: &str| topology.destinations.iter().find(|d| d.name == name).expect("named");
        let reserve = |name: &str, fitted: bool| reserves(named(name), fitted, 4 * MIB);
        assert_eq!(
            reserve("out", false),
            Reserves {
                queue: 4 * MIB,
                producer: 4 * MIB
            }
        );
        assert_eq!(
            reserve("out", true),
            Reserves {
                queue: 4 * MIB,
                producer: 4 * MIB
            }
        );
        assert_eq!(
            reserve("es", true),
            Reserves {
                queue: 4 * MIB,
                producer: 0
            }
        );
        assert_eq!(
            reserve("lake", true),
            Reserves {
                queue: 8 * MIB,
                producer: 0
            }
        );
        let lake = DestinationConfig {
            buffer_bytes: 16 * MIB,
            ..named("lake").clone()
        };
        assert_eq!(
            reserves(&lake, false, 4 * MIB),
            Reserves {
                queue: 32 * MIB,
                producer: 0
            }
        );
    }

    #[test]
    fn too_little_memory_leaves_the_columnar_budget_at_its_least_and_nothing_to_lend() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let fitted = fit(&mut topology, &delivered, 0, 256 * MIB, 8, None);
        assert_eq!(fitted.columnar, LEAST_COLUMNAR_BYTES);
        assert_eq!(fitted.egress, 0, "each queue still holds its reserve");
    }

    fn part(name: &str, bytes: u64) -> Part {
        Part {
            name: name.to_string(),
            part: "lanes",
            owner: Owner::Worker,
            bytes,
        }
    }

    #[test]
    fn parts_over_the_limit_are_overcommitted_by_their_sum() {
        let parts = [part("a", 600), part("b", 500)];
        assert_eq!(overcommitted(&parts, 1000), Some(1100));
    }

    #[test]
    fn parts_at_the_limit_fit() {
        let parts = [part("a", 600), part("b", 400)];
        assert_eq!(overcommitted(&parts, 1000), None);
    }

    #[test]
    fn an_unread_limit_warns_of_nothing() {
        assert!(!warn_if_overcommitted(&[part("a", u64::MAX)], None));
    }

    #[test]
    fn the_description_names_every_part_largest_first() {
        let parts = [
            part("lanes", 8 * 1024 * 1024),
            part("columnar budget", 1024 * 1024 * 1024),
        ];
        assert_eq!(describe(&parts), "columnar budget 1024 MiB, lanes 8 MiB");
    }

    #[test]
    fn a_deployment_that_fits_is_not_checked_again() {
        assert!(check(vec![part("a", 10)], Some(100)).is_none());
    }

    #[test]
    fn the_warning_is_logged_again_only_once_its_last_log_is_old() {
        let over = check(vec![part("a", 200)], Some(100)).expect("it does not fit");
        let reads = Cell::new(0);
        let limit = || {
            reads.set(reads.get() + 1);
            Some(100)
        };
        over.relog_if_due(limit);
        assert_eq!(reads.get(), 0, "just logged, so not again");

        over.logged.set(
            Instant::now()
                .checked_sub(crate::logs::RELOG_EVERY)
                .expect("the clock reaches back"),
        );
        over.relog_if_due(limit);
        assert_eq!(reads.get(), 1, "due, so the limit is read again");
        over.relog_if_due(limit);
        assert_eq!(reads.get(), 1, "and not due again until another relog has passed");
    }

    /// A bundle of `sources` sources, Kafka on three brokers each or else HTTP receivers, and `destinations`
    /// destinations taking turns Elasticsearch, S3 and Kafka, none stating `bufferBytes`.
    fn mix(sources: usize, destinations: usize, receiving: bool) -> TopologyConfig {
        let sources: Vec<String> = (0..sources)
            .map(|i| match receiving {
                false => format!(
                    r#"{{ "id": "in{i}", "type": "kafka", "brokers": "b1:9092,b2:9092,b3:9092", "topics": ["t{i}"], "groupId": "g" }}"#
                ),
                true => format!(r#"{{ "id": "in{i}", "type": "httpReceiver", "port": {}, "framing": "lines", "tokens": {{ "t": "T" }} }}"#, 20000 + i),
            })
            .collect();
        let destinations: Vec<String> = (0..destinations)
            .map(|i| match i % 3 {
                0 => format!(
                    r#"{{ "id": "es{i}", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" }}"#
                ),
                1 => format!(r#"{{ "id": "lake{i}", "type": "s3", "bucket": "logs", "format": "parquet" }}"#),
                _ => format!(r#"{{ "id": "out{i}", "type": "kafka", "brokers": "b1:9092", "defaultTopic": "t" }}"#),
            })
            .collect();
        crate::config_file::load_str(&format!(
            r#"{{ "version": 1, "sources": [{}], "destinations": [{}] }}"#,
            sources.join(","),
            destinations.join(",")
        ))
        .expect("the bundle loads")
        .topology
    }

    /// Every part a deployment of `topology`, all of whose destinations the worker fitted, holds at most: the fixed
    /// parts, each queue's reserve, the egress bank and the columnar budget.
    fn held(topology: &TopologyConfig, lane_batches: usize, fitted: Fit) -> u64 {
        2 * BASELINE_BYTES as u64
            + topology
                .sources
                .iter()
                .filter_map(|s| source_reserve(&s.kind))
                .sum::<usize>() as u64
            + source_parts(
                topology
                    .sources
                    .iter()
                    .filter(|s| !topology.fitted.sources.contains(&s.id)),
            )
            .iter()
            .map(|p| p.bytes)
            .sum::<u64>()
            + fitted.sources as u64
            + (lane_batches * fitted.batch_bytes) as u64
            + topology
                .destinations
                .iter()
                .map(|d| (fitted.batch_bytes * reserve_batches(&d.kind) + starting_senders_bytes(d)) as u64)
                .sum::<u64>()
            + fitted.egress as u64
            + fitted.columnar as u64
    }

    /// Sizes mixes of up to 100 sources and 20 destinations, and of 1000 sources and destinations together, to 2 to
    /// 32 GiB on 2 to 32 threads, the sources Kafka or receivers. Wherever the fixed parts and every part's least leave room, what the deployment
    /// holds stays within its memory. Run with `--nocapture` for the table.
    #[test]
    fn every_likely_mix_fits_its_memory() {
        println!("sources dests threads memory | batch KiB fixed reserves columnar fetch egress sources | held fits");
        let mixes = [1, 10, 100]
            .into_iter()
            .flat_map(|s| [1, 3, 20].map(|d| (s, d)))
            .chain([(800, 200), (500, 500), (200, 800)]);
        let mixes = mixes.flat_map(|(s, d)| [(s, d, false), (s, d, true)]);
        for (sources, destinations, receiving) in mixes {
            for threads in [2, 8, 32] {
                for gib in [2, 4, 8, 16, 32] {
                    let memory = gib * 1024 * MIB;
                    let mut topology = mix(sources, destinations, receiving);
                    let delivered = every(&topology);
                    let lane_batches = sources * super::super::deploy::lane_depth(threads, sources);
                    let fitted = fit(&mut topology, &delivered, lane_batches, memory, threads, None);
                    let fixed = 2 * BASELINE_BYTES as u64 + (lane_batches * fitted.batch_bytes) as u64;
                    let reserves: u64 = topology
                        .destinations
                        .iter()
                        .map(|d| (fitted.batch_bytes * reserve_batches(&d.kind) + starting_senders_bytes(d)) as u64)
                        .sum::<u64>()
                        + topology
                            .sources
                            .iter()
                            .filter_map(|s| source_reserve(&s.kind))
                            .sum::<usize>() as u64;
                    let total = held(&topology, lane_batches, fitted);
                    let fetch = fetch_claims(
                        topology
                            .sources
                            .iter()
                            .filter(|s| topology.fitted.sources.contains(&s.id)),
                    );
                    let least = fixed
                        + reserves
                        + LEAST_COLUMNAR_BYTES as u64
                        + fetch.floor
                        + fetch.claims.iter().map(|c| c.halves * c.least as u64 / 2).sum::<u64>();
                    println!(
                        "{sources:>6}{} {destinations:>5} {threads:>7} {gib:>4}GiB | {:>9} {:>5} {:>8} {:>8} {:>5} {:>5} {:>9} | {:>5} {}",
                        if receiving { "r" } else { "k" },
                        fitted.batch_bytes / 1024,
                        fixed / MIB as u64,
                        reserves / MIB as u64,
                        fitted.columnar / MIB,
                        match &topology.sources[0].kind {
                            SourceKind::Kafka(k) => k.fetch_bytes / MIB,
                            _ => 0,
                        },
                        fitted.egress / MIB,
                        fitted.sources / MIB,
                        total / MIB as u64,
                        total <= memory as u64,
                    );
                    if least <= memory as u64 {
                        assert!(
                            total <= memory as u64,
                            "{sources} sources, {destinations} destinations, {threads} threads in {gib} GiB hold {} MiB",
                            total / MIB as u64
                        );
                    }
                }
            }
        }
    }
}
