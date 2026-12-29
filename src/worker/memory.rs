//! Whether what a deployment may hold in memory fits what its worker may use.
//!
//! Each part of a deployment has a ceiling of its own: a source's fetch queue, a destination's queue, the columnar
//! budget the transform threads share. A deployment whose ceilings add up to more than the worker's memory limit can
//! be killed for memory under load. It is warned of, never refused: the ceilings are worst cases that rarely all fill
//! at once. The warning is logged at deploy time and again every [`crate::logs::RELOG_EVERY`] while it holds,
//! because the leader's warning for the site fades a while after the last log; a deploy that fits logs nothing, and
//! its warning fades.
//!
//! A worker sizes each deployment to its memory ([`fit`]): its processes, lanes and reserves are set aside, and the
//! columnar budget, the fetches, and what the destination queues and the sources borrow share the rest.

use std::cell::Cell;
use std::sync::Arc;
use std::time::Instant;

use crate::core::id::{DestId, SourceId};
use crate::io::settings::{
    DestinationConfig, DestinationKind, KafkaSourceConfig, LogAnalyticsDestinationConfig, OtlpDestinationConfig,
    SourceConfig, SourceKind, StartPosition,
};
use crate::io::settings::{LEAST_FETCH_BYTES, MOST_FETCH_BYTES};
use crate::lookup::{RegexTable, most_cache_bytes};
use crate::memory_bank::{MemoryAccount, MemoryBank};
use crate::topology::TopologyConfig;
use crate::worker::deploy::lane_depth;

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

/// What `sources` hold beyond their lanes, at most: each source's own part, each Kafka source's queue in its client,
/// and each Kafka client's fetches in flight once, however many sources share that client (`io::kafka::Clients`).
pub(super) fn source_parts<'a>(sources: impl IntoIterator<Item = &'a SourceConfig>) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut clients: Vec<&SourceConfig> = Vec::new();
    for source in sources {
        parts.extend(source_part(source));
        if let SourceKind::Kafka(k) = &source.kind {
            let sizing = crate::io::kafka::ClientSizing::of(k);
            parts.push(Part::source(source, "kafka queue", sizing.queue()));
            if !clients.iter().any(|c| one_client(c, source)) {
                clients.push(source);
                parts.push(Part::source(source, "kafka client", sizing.in_flight()));
            }
        }
    }
    parts
}

/// Whether two Kafka sources read through one client: the same brokers, group, TLS, properties and fallback for a
/// partition with no committed offset (`io::kafka::Clients`).
fn one_client(a: &SourceConfig, b: &SourceConfig) -> bool {
    let (SourceKind::Kafka(ka), SourceKind::Kafka(kb)) = (&a.kind, &b.kind) else {
        return false;
    };
    let latest = |k: &KafkaSourceConfig| matches!(k.start, StartPosition::Latest);
    ka.brokers == kb.brokers
        && ka.group_id == kb.group_id
        && a.tls == b.tls
        && ka.props == kb.props
        && latest(ka) == latest(kb)
}

/// What `source` holds beyond its lane, at most, and beyond any client it shares. `None` for a kind that sets no bound
/// of its own: what it reads goes straight to its lane.
fn source_part(source: &SourceConfig) -> Option<Part> {
    match &source.kind {
        // The objects fetched ahead of the one being read, in a bank of their own.
        SourceKind::Objects(_) | SourceKind::Delta(_) | SourceKind::Iceberg(_) => {
            Some(Part::source(source, "fetches", crate::io::object_source::ROOM as usize))
        }
        // What the rest hold is their memory account: its reserve here, and what it borrows of the sources' bank.
        SourceKind::Receiver(_) | SourceKind::Api(_) | SourceKind::Sql(_) | SourceKind::Refused => None,
        // What a Kafka source holds is its queue in its client (`source_parts`).
        SourceKind::Kafka(_) | SourceKind::Metrics(_) | SourceKind::Logs(_) => None,
    }
}

/// The reserves of `kind`'s memory accounts in the sources' bank: what it can always hold, whatever the other sources
/// hold. A source that remembers what it read has a second account, its ledger's. `None` for a kind that holds no
/// account.
pub(super) fn source_reserve(kind: &SourceKind) -> Option<usize> {
    let ledger = if keeps_ledger(kind) {
        crate::io::ledger::RESERVE
    } else {
        0
    };
    let reserve = match kind {
        SourceKind::Receiver(r) => Some(crate::io::receiver::reserve(r)),
        // A reserve fits in `usize` wherever a record of it could be held.
        SourceKind::Objects(_) => usize::try_from(crate::io::object_source::reading(crate::io::PAYLOAD_RESERVE)).ok(),
        // What reads a file, and what reads the table's log.
        SourceKind::Delta(_) | SourceKind::Iceberg(_) => {
            usize::try_from(crate::io::object_source::reading(crate::io::PAYLOAD_RESERVE))
                .ok()
                .map(|reading| reading + crate::io::table_source::RESERVE)
        }
        // The whole answer is held while it is framed into records, and a record as large as the answer is copied once
        // more as it is handed over to the reader.
        SourceKind::Api(_) => usize::try_from(crate::io::api::RESERVE).ok(),
        SourceKind::Sql(_) => usize::try_from(crate::io::PAYLOAD_RESERVE).ok(),
        SourceKind::Kafka(_) | SourceKind::Metrics(_) | SourceKind::Logs(_) | SourceKind::Refused => None,
    };
    reserve.map(|reserve| reserve.saturating_add(ledger))
}

/// Whether a source of `kind` keeps a ledger: a listing that keeps what it read, or a query comparing values.
fn keeps_ledger(kind: &SourceKind) -> bool {
    match kind {
        SourceKind::Objects(o) => matches!(
            &o.queue,
            crate::io::settings::ObjectQueue::List { after_commit, .. } if after_commit.keeps_ledger()
        ),
        SourceKind::Sql(s) => s.source.mode.keeps_ledger(),
        SourceKind::Delta(_) | SourceKind::Iceberg(_) => true,
        _ => false,
    }
}

/// What one sender of an HTTP-like or PostgreSQL table destination holds whatever it sends: its thread, its connection,
/// and what the allocator keeps of it. Counted at 6 MiB, which leaves room for what the allocator keeps besides. An
/// HTTP-like sender was measured at about 4 MiB, and 4.5 MiB gzipping. A PostgreSQL sender was measured at 4.9 to
/// 5.2 MiB writing a transaction (`a_table_destination_s_senders_hold_no_more_than_they_are_counted_at`).
pub const SENDER_BYTES: usize = 6 * 1024 * 1024;

/// What the senders a destination starts with hold, whatever the traffic. Each it spawns past them takes its own memory
/// from the account of the extra senders (`io::http::HttpDestinationBuilder::with_senders_from`).
pub(super) fn starting_senders_bytes(destination: &DestinationConfig) -> usize {
    starting_senders(&destination.kind).map_or(0, |start| start * SENDER_BYTES)
}

/// The senders a destination of `kind` starts with. `None` for a destination that sends no requests.
fn starting_senders(kind: &DestinationKind) -> Option<usize> {
    Some(match kind {
        DestinationKind::Elasticsearch(e) => e.in_flight,
        DestinationKind::SplunkHec(s) => s.in_flight,
        DestinationKind::Http(h) => h.in_flight,
        DestinationKind::LogAnalytics(LogAnalyticsDestinationConfig { http, .. }) => http.in_flight,
        DestinationKind::Prometheus(p) => p.in_flight,
        DestinationKind::Otlp(OtlpDestinationConfig { http, .. }) => http.in_flight,
        DestinationKind::Postgres(p) => p.in_flight,
        DestinationKind::Kafka(_)
        | DestinationKind::Objects(_)
        | DestinationKind::Iceberg(_)
        | DestinationKind::Delta(_)
        | DestinationKind::Refused => return None,
    })
}

/// What a worker process holds whatever it runs: its code, its allocator's slack and its threads' stacks.
pub const BASELINE_BYTES: usize = 150 * 1024 * 1024;

/// What the captures a runtime serves hold before they borrow from the sources' memory bank: one capture of the most
/// a leader asks of a worker. The reserve of their account, so a capture's rows never wait on a source's payload.
pub const CAPTURE_RESERVE: usize = crate::leader::capture::MAX_BYTES_CEILING;

/// The least columnar budget a worker sized to its memory gives its transform threads, however little is left.
pub const LEAST_COLUMNAR_BYTES: usize = 64 * 1024 * 1024;

/// The most columnar budget a worker sized to its memory gives each transform thread. Past it a thread's batches no
/// longer wait on the budget, so more memory serves the queues.
pub const COLUMNAR_BYTES_PER_THREAD: usize = 128 * 1024 * 1024;

/// The most fetch memory a worker sized to its memory gives a Kafka source for each transform thread: a source's
/// client splits it over one fill queue per thread, and past this a fill queue reads further ahead without reading
/// faster.
pub const FETCH_BYTES_PER_THREAD: usize = 16 * 1024 * 1024;

/// A part's weight when [`fit`] shares out memory: 0.01 to 100, in hundredths. Zero would leave the part nothing to
/// borrow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Weight(u64);

impl std::str::FromStr for Weight {
    type Err = ();

    fn from_str(written: &str) -> Result<Weight, ()> {
        let weight: f64 = written.parse().map_err(drop)?;
        if !(0.01..=100.0).contains(&weight) {
            return Err(());
        }
        // At most 10,000, and never negative.
        Ok(Weight((weight * 100.0).round() as u64))
    }
}

/// How the parts that share a worker's memory weigh against each other. A part the worker does not run takes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryWeights {
    /// The sources' memory bank and the Kafka sources' fetches, together.
    pub sources: Weight,
    /// The egress bank.
    pub destinations: Weight,
    /// The bank table maintenance runs in.
    pub maintenance: Weight,
}

impl Default for MemoryWeights {
    /// A source gives its memory back once its reader takes the bytes, while a queue holds its own until its
    /// destination acknowledges them, and a destination that writes files writes larger ones the more it holds. So the
    /// sources weigh least. Table maintenance weighs most, because the more it holds, the more sorted files one rewrite
    /// merges.
    fn default() -> MemoryWeights {
        MemoryWeights {
            sources: Weight(100),
            destinations: Weight(200),
            maintenance: Weight(300),
        }
    }
}

/// What [`fit`] gives a deployment to run under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fit {
    /// The columnar budget.
    pub(crate) columnar: usize,
    /// What the destinations may borrow above their reserves, together. 0 when no destination is delivered to.
    pub(crate) egress: usize,
    /// What table maintenance may borrow above its reserve, from a bank of its own. 0 when no destination delivered to
    /// maintains its table.
    pub(crate) maintenance: usize,
    /// Table maintenance's reserve: [`CHECKPOINT_RESERVE`] when a Delta destination is delivered to, otherwise 0.
    pub(crate) maintenance_reserve: usize,
    /// The most raw bytes one batch holds. A lane holds its batches, and each destination's queue reserves one.
    pub(crate) batch_bytes: usize,
    /// What the sources may borrow from their bank above their reserves, together. 0 when no source holds an account.
    pub(crate) sources: usize,
    /// What the regexes' caches may borrow from their bank above their reserves, together.
    pub(crate) regexes: usize,
}

/// What table maintenance keeps to write a Delta table's checkpoint, whatever the destinations hold. It maintains one
/// table at a time, so one reserve serves every table. The checkpoint of a table of 100,000 files and 32 columns fits
/// in it, and a larger one borrows the rest.
pub const CHECKPOINT_RESERVE: usize = 160 * 1024 * 1024;

/// The least a batch may be cut to when memory is short: below it the work per batch outweighs the batch.
pub const LEAST_BATCH_BYTES: usize = 512 * 1024;

/// The most of its bank a regex table's account reserves for each transform thread, unless a thread's cache uses more
/// after its first key. A small table's caches fit in it, so only a large one borrows.
const REGEX_RESERVE_PER_THREAD: usize = 4 * 1024 * 1024;

/// What regexes may borrow weighs as much as the sources do by default. More room than the caches use gains
/// nothing, so no admin sets this weight.
const REGEX_WEIGHT: Weight = Weight(100);

/// The account of the other regexes' caches reserves, for each transform thread, one part in this many of what the
/// deployment uses compiled. Regexes that need 1 MB or more compiled were measured to use 0.2 to 0.55 of that size.
const COMPILED_PER_CACHE: usize = 2;

/// The least the account of the other regexes' caches reserves for each transform thread. A small regex's cache can be
/// many times its compiled size: the most measured is 5 MB.
pub const LEAST_OTHER_CACHES_PER_THREAD: usize = 4 * 1024 * 1024;

/// What a deployment's regexes need of its worker's memory, on all its transform threads together.
pub(super) struct RegexNeeds {
    /// The compiled deployment.
    compiled: usize,
    /// The reserve of each regex table's account, in the order given.
    table_reserves: Vec<usize>,
    /// The reserve of the account for every other regex's caches.
    others_reserve: usize,
    /// The most the caches are expected to use above their accounts' reserves, together.
    most_borrowed: usize,
}

impl RegexNeeds {
    /// The needs of `tables` and all other regexes on `threads` transform threads. The compiled deployment uses
    /// `compiled` bytes, the tables included.
    pub(super) fn of(tables: &[&RegexTable], compiled: usize, threads: usize) -> RegexNeeds {
        let others_compiled = compiled.saturating_sub(tables.iter().map(|t| t.compiled).sum());
        let others_reserve = (others_compiled / COMPILED_PER_CACHE).max(LEAST_OTHER_CACHES_PER_THREAD);
        let mut most_borrowed = most_cache_bytes(others_compiled).saturating_sub(others_reserve);
        let mut table_reserves = Vec::with_capacity(tables.len());
        for table in tables {
            let most = most_cache_bytes(table.compiled);
            let reserve = most.min(REGEX_RESERVE_PER_THREAD).max(table.cache_least());
            table_reserves.push(reserve * threads);
            most_borrowed += most.saturating_sub(reserve);
        }
        RegexNeeds {
            compiled,
            table_reserves,
            others_reserve: others_reserve * threads,
            most_borrowed: most_borrowed * threads,
        }
    }

    fn reserves(&self) -> usize {
        self.table_reserves.iter().sum::<usize>() + self.others_reserve
    }
}

/// What a deployment's regexes use, in lookup tables and in the rest of its pipelines and routes.
pub(crate) struct RegexMemory {
    /// The compiled deployment.
    compiled: usize,
    /// The capacity of the bank the caches are charged to.
    bank: usize,
    /// Each regex table's account on that bank.
    tables: Vec<Arc<MemoryAccount>>,
    /// The account the transform threads charge the caches of every other regex to.
    pub(super) others: Arc<MemoryAccount>,
}

impl RegexMemory {
    /// Opens a bank with the reserves of `needs` and `borrowable` bytes more, and charges the caches of each of
    /// `tables` to an account on it. `needs` are those of the same tables.
    pub(super) fn open(tables: &[&RegexTable], needs: &RegexNeeds, borrowable: usize) -> RegexMemory {
        let capacity = needs.reserves() + borrowable;
        let bank = MemoryBank::new(capacity);
        let accounts = (tables.iter().zip(&needs.table_reserves))
            .map(|(table, &reserve)| {
                let account = bank.open(reserve);
                table.charge_to(&account);
                account
            })
            .collect();
        RegexMemory {
            compiled: needs.compiled,
            bank: capacity,
            tables: accounts,
            others: bank.open(needs.others_reserve),
        }
    }

    /// The most the regexes may use: compiled, and in their caches.
    pub(super) fn most(&self) -> usize {
        self.compiled + self.bank
    }

    /// What the regexes use now: compiled, and in the caches the transform threads have filled.
    pub(super) fn held(&self) -> usize {
        let tables: usize = self.tables.iter().map(|account| account.held()).sum();
        self.compiled + tables + self.others.held()
    }
}

/// Sizes `topology` to `memory`, the bytes its worker may use, and gives what to run it under.
///
/// The parts held whatever the traffic are set aside first:
/// - the compiled regexes, and the reserves of their caches' memory accounts (`regexes`);
/// - the worker's two processes, the reserve of the captures it serves, and the lanes;
/// - each destination's reserve, one batch, and the senders each starts with;
/// - the reserve of each source's memory account (`source_reserve`), which holds the largest payload every worker
///   takes ([`crate::io::PAYLOAD_RESERVE`]);
/// - table maintenance's reserve, when a Delta destination is delivered to ([`CHECKPOINT_RESERVE`]).
///
/// Those grow with the count of sources and destinations, so the batch is cut when memory is short: 4 MiB, cut down
/// to 512 KiB when the lanes and reserves would otherwise take more than half the memory.
///
/// The rest is shared: the columnar budget, the fetches, the egress bank every destination
/// borrows from above its reserve, and the sources' memory bank, which their accounts borrow from above theirs. The columnar budget takes
/// half, unless `stated_columnar` fixes it, and at most 128 MiB for each of its `threads` transform threads. `weights`
/// divides the other half between the sources, the egress bank and table maintenance, however many sources and
/// destinations there are. The regex bank takes part with [`REGEX_WEIGHT`], up to the most its caches may borrow
/// (`regexes`): when its weight would give it more, the others divide what is left by their own weights.
///
/// The Kafka sources' fetches and the sources' memory bank share the sources' part: what the fetches leave at their
/// limit goes to the bank, and when memory is short, the fetches together and the bank each take half.
///
/// A destination's queue holds what raises its throughput (`runtime::egress::pacing`), borrowing from the
/// egress bank as far as its share of it, so a busy one takes what idle ones leave and a slow one holds little. A source's
/// account grows as far as its share of the sources' bank. Only `delivered` destinations are sized: the rest are never built.
///
/// Table maintenance has a bank of its own when a delivered destination maintains its table. So neither the egress
/// queues nor table maintenance waits on memory the other holds. Otherwise its reserve is on the egress bank, and a
/// checkpoint that needs more borrows there.
///
/// Lookup tables are left out: they are mapped files, whose pages the kernel drops under pressure.
pub(super) fn fit(
    topology: &mut TopologyConfig,
    delivered: &[DestId],
    regexes: &RegexNeeds,
    memory: usize,
    threads: usize,
    stated_columnar: Option<usize>,
    weights: MemoryWeights,
) -> Fit {
    let memory = memory.saturating_sub(regexes.compiled + regexes.reserves());
    let lanes = topology.sources.len();
    let lane_batches = lanes * lane_depth(threads, lanes);
    let delivered_destinations = || (topology.destinations.iter()).filter(|d| delivered.contains(&d.id));
    let batches = lane_batches + delivered_destinations().count();
    let batch_bytes = (memory.saturating_sub(2 * BASELINE_BYTES) / 2 / batches.max(1))
        .clamp(LEAST_BATCH_BYTES, crate::worker::deploy::TICK_MAX_BYTES)
        / LEAST_BATCH_BYTES
        * LEAST_BATCH_BYTES;
    let reserves: Vec<usize> = topology
        .sources
        .iter()
        .filter_map(|s| source_reserve(&s.kind))
        .collect();
    let checkpoints = delivered_destinations().any(|d| matches!(d.kind, DestinationKind::Delta(_)));
    let maintenance_reserve = if checkpoints { CHECKPOINT_RESERVE } else { 0 };
    // A worker is two processes, its supervisor and the runtime running the deployment, which serves captures.
    let fixed = (2 * BASELINE_BYTES + CAPTURE_RESERVE + maintenance_reserve) as u64
        + source_parts(topology.sources.iter().filter(|s| !is_kafka(s)))
            .iter()
            .map(|p| p.bytes)
            .sum::<u64>()
        + reserves.iter().sum::<usize>() as u64
        + (lane_batches * batch_bytes) as u64
        + delivered_destinations()
            .flat_map(|d| reserve_parts(d, batch_bytes))
            .map(|p| p.bytes)
            .sum::<u64>();
    let FetchClaims { mut claims, floor } = fetch_claims(topology.sources.iter().filter(|s| is_kafka(s)), threads);
    let left = (memory as u64).saturating_sub(fixed + floor) as usize;

    // Half of what is left, unless the fetches' leasts need more than the other half.
    let held = |c: &Claim, size: usize| size.saturating_mul(c.halves as usize) / 2;
    let least: usize = claims.iter().map(|c| held(c, c.least)).sum();
    let half = (left / 2).min(left.saturating_sub(least));
    let most = (threads * COLUMNAR_BYTES_PER_THREAD).max(LEAST_COLUMNAR_BYTES);
    let columnar = stated_columnar.unwrap_or(half.clamp(LEAST_COLUMNAR_BYTES, most));

    let delivers = delivered_destinations().next().is_some();
    let maintained = delivered_destinations().any(|d| d.kind.maintains_table());
    // The fetches have a most and a bank has none. So the sources' part has a most only when no source borrows from the
    // sources' bank, and what the fetches leave then goes to the other parts.
    let banked = !reserves.is_empty();
    let sources = Claim {
        least,
        most: if banked {
            usize::MAX
        } else {
            claims.iter().map(|c| held(c, c.most)).sum()
        },
        ..Claim::unbounded(weights.sources.0)
    };
    let part = |run: bool, weight: Weight| Claim {
        most: if run { usize::MAX } else { 0 },
        ..Claim::unbounded(weight.0)
    };
    let parts = [
        sources,
        part(delivers, weights.destinations),
        part(maintained, weights.maintenance),
        Claim {
            most: regexes.most_borrowed,
            ..Claim::unbounded(REGEX_WEIGHT.0)
        },
    ];
    let parts = share(&parts, left.saturating_sub(columnar));
    // The fetches together weigh as much as the sources' bank, so when memory is short, more Kafka sources take no more
    // from it. What the fetches leave goes to the bank.
    let fetches = claims.iter().map(|c| c.halves).sum::<u64>().max(1);
    if banked {
        claims.push(Claim::unbounded(fetches));
    }
    let mut sizes = share(&claims, parts[0]).into_iter();
    for source in topology.sources.iter_mut().filter(|s| is_kafka(s)) {
        source.kind.set_fetch_bytes(sizes.next().expect("one size per claim"));
    }
    Fit {
        columnar,
        egress: parts[1],
        maintenance: parts[2],
        maintenance_reserve,
        batch_bytes,
        sources: sizes.next().unwrap_or(0),
        regexes: parts[3],
    }
}

fn is_kafka(source: &SourceConfig) -> bool {
    matches!(source.kind, SourceKind::Kafka(_))
}

/// What `destination` keeps for itself when it borrows from the egress bank: its reserve of one batch of
/// `batch_bytes`, never borrowed by another, and the senders it starts with.
pub(super) fn reserve_parts(destination: &DestinationConfig, batch_bytes: usize) -> Vec<Part> {
    let mut parts = vec![Part::destination(destination, "reserve", batch_bytes)];
    let senders = starting_senders_bytes(destination);
    if senders > 0 {
        parts.push(Part::destination(destination, "senders", senders));
    }
    parts
}

/// What the Kafka sources hold of their fetches, and what their clients hold however large their fetches are.
struct FetchClaims {
    /// Each source's claim, in the order given.
    claims: Vec<Claim>,
    /// What each client to many brokers can hold beyond its `fetch_bytes` (`io::kafka::ClientSizing::floor`), summed:
    /// set aside before any claim is sized.
    floor: u64,
}

/// Each Kafka source's claim on its `fetch_bytes`. A source holds half of it in its queue; the first source of each
/// client holds that client's fetches in flight too: half of its `fetch_bytes` more, beyond the client's floor. Equal
/// weights get equal sizes, so the sources of one client are sized alike and still share it. No claim is sized above
/// [`FETCH_BYTES_PER_THREAD`] for each of the `threads` transform threads, nor above [`MOST_FETCH_BYTES`].
fn fetch_claims<'a>(sources: impl IntoIterator<Item = &'a SourceConfig>, threads: usize) -> FetchClaims {
    let mut clients: Vec<&SourceConfig> = Vec::new();
    let mut floor = 0;
    let claims = sources
        .into_iter()
        .map(|source| {
            let client: u64 = match &source.kind {
                SourceKind::Kafka(k) if !clients.iter().any(|c| one_client(c, source)) => {
                    clients.push(source);
                    floor += crate::io::kafka::ClientSizing::of(k).floor() as u64;
                    1
                }
                _ => 0,
            };
            Claim {
                weight: 2,
                halves: 1 + client,
                least: LEAST_FETCH_BYTES,
                most: (threads * FETCH_BYTES_PER_THREAD).clamp(LEAST_FETCH_BYTES, MOST_FETCH_BYTES),
            }
        })
        .collect();
    FetchClaims { claims, floor }
}

/// One part's claim on what the fixed parts leave: its share, how many halves of its size it holds, and the least and
/// most it may be.
struct Claim {
    weight: u64,
    halves: u64,
    least: usize,
    most: usize,
}

impl Claim {
    /// A bank's claim: held once, with no least and no most.
    fn unbounded(weight: u64) -> Claim {
        Claim {
            weight,
            halves: 2,
            least: 0,
            most: usize::MAX,
        }
    }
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
        // In 128 bits, since memory times a large weight can overflow 64 bits. A share is at most twice `unsettled`.
        let size = |c: &Claim| (u128::from(unsettled) * u128::from(2 * c.weight) / u128::from(shares.max(1))) as usize;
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

pub(crate) fn mib(bytes: u64) -> String {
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

    /// An Elasticsearch, an S3 and a Kafka destination.
    fn bundle() -> TopologyConfig {
        crate::config_file::load_str(
            r#"{
              "version": 5,
              "destinations": [
                { "id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" },
                { "id": "lake", "type": "s3", "bucket": "logs", "format": "parquet" },
                { "id": "out", "type": "kafka", "brokers": "b1:9092", "defaultTopic": "t" }
              ]
            }"#,
        )
        .expect("the bundle loads")
        .topology
    }

    fn every(topology: &TopologyConfig) -> Vec<DestId> {
        topology.destinations.iter().map(|d| d.id).collect()
    }

    /// The needs of a deployment without a regex, whose caches have no reserve here so that the tests count only the rest.
    fn no_regexes() -> RegexNeeds {
        RegexNeeds::of(&[], 0, 0)
    }

    /// The worker's two processes, and the reserve of the captures it serves.
    const FIXED: usize = 2 * BASELINE_BYTES + CAPTURE_RESERVE;

    #[test]
    fn regex_tables_have_a_bank_scaled_to_them() {
        const THREADS: usize = 8;
        // What the other regexes have, however small they are.
        const OTHERS: usize = THREADS * LEAST_OTHER_CACHES_PER_THREAD;
        // Opens tables that use `compiled` bytes each, in a deployment that uses `all` compiled, with all they may
        // borrow.
        let open = |compiled: &[usize], all: usize| {
            let tables: Vec<RegexTable> = compiled
                .iter()
                .map(|&bytes| RegexTable::new(regex::RegexSet::empty(), bytes))
                .collect();
            let tables: Vec<&RegexTable> = tables.iter().collect();
            let needs = RegexNeeds::of(&tables, all, THREADS);
            RegexMemory::open(&tables, &needs, needs.most_borrowed)
        };
        let none = open(&[], 0);
        assert_eq!(
            none.others.reserve(),
            OTHERS,
            "a capture's filter can have a regex where nothing else has one"
        );
        assert_eq!(none.bank, OTHERS, "small regexes borrow nothing");

        // A deployment that uses 10 MiB compiled, of which a regex table's patterns are 2 MiB.
        let regex = open(&[2 * MIB], 10 * MIB);
        assert_eq!(
            regex.others.reserve(),
            THREADS * 4 * MIB,
            "half of what is not the table's"
        );
        assert_eq!(
            regex.bank,
            THREADS * (16 * MIB + 32 * MIB),
            "8 times the table's size, and the most for the others"
        );
        assert_eq!(regex.most(), 10 * MIB + regex.bank);
        assert_eq!(regex.held(), 10 * MIB, "no thread has matched yet");

        let small = open(&[MIB / 8], MIB / 8);
        assert_eq!(small.most(), MIB / 8 + THREADS * MIB + OTHERS);
        assert_eq!(
            small.tables[0].reserve(),
            THREADS * MIB,
            "a small table borrows nothing"
        );

        // A small table stays in its reserve, so the large one may borrow all the rest.
        let both = open(&[MIB / 8, 2 * MIB], MIB / 8 + 2 * MIB);
        assert_eq!(both.bank, THREADS * (MIB + 16 * MIB) + OTHERS);
        let _small = both.tables[0].try_take(THREADS * MIB).unwrap().expect("its reserve");
        assert_eq!(both.tables[1].most(), THREADS * 16 * MIB);

        let largest = open(&[100 * MIB], 100 * MIB);
        assert_eq!(largest.bank, THREADS * 32 * MIB + OTHERS, "at most 32 MiB a thread");

        // The other regexes may use up to 32 MiB a thread, their reserve included, and borrow nothing once they reserve
        // more.
        assert_eq!(open(&[], MIB).others.most(), THREADS * 8 * MIB);
        assert_eq!(open(&[], 20 * MIB).others.most(), THREADS * 32 * MIB);
        assert_eq!(open(&[], 100 * MIB).others.most(), THREADS * 50 * MIB);

        let patterns = (0..200).map(|i| format!(r"\w+ user{i} \S+ .*from"));
        let patterns = regex::RegexSetBuilder::new(patterns)
            .size_limit(100 * MIB)
            .dfa_size_limit(100 * MIB)
            .build();
        let table = RegexTable::new(patterns.unwrap(), 100 * MIB);
        let first_key = table.cache_least();
        assert!(first_key > REGEX_RESERVE_PER_THREAD, "{first_key} bytes");
        let regex = RegexMemory::open(&[&table], &RegexNeeds::of(&[&table], 100 * MIB, THREADS), 0);
        assert_eq!(
            regex.tables[0].reserve(),
            THREADS * first_key,
            "every thread has room for its first key"
        );
    }

    /// The regex bank takes what its caches need first. The other parts divide the rest by their own weights, as if
    /// regexes had no weight. Only when memory is short do the regexes take less, by their weight.
    #[test]
    fn regexes_take_no_more_than_their_caches_use() {
        const THREADS: usize = 16;
        let shared = |table: usize, memory: usize| {
            let mut topology = receiver_into_maintained_table();
            let delivered = every(&topology);
            let table = RegexTable::new(regex::RegexSet::empty(), table);
            let needs = RegexNeeds::of(&[&table], table.compiled, THREADS);
            let weights = MemoryWeights::default();
            let fitted = fit(&mut topology, &delivered, &needs, memory, THREADS, None, weights);
            (fitted, needs)
        };

        let (roomy, needs) = shared(4 * MIB, 16 * 1024 * MIB);
        assert_eq!(roomy.regexes, needs.most_borrowed);
        assert_eq!(roomy.regexes, THREADS * (32 - 4) * MIB);
        assert!(roomy.egress.abs_diff(2 * roomy.sources) <= 2, "{roomy:?}");
        assert!(roomy.maintenance.abs_diff(3 * roomy.sources) <= 3, "{roomy:?}");
        let (small, _) = shared(MIB / 8, 16 * 1024 * MIB);
        assert_eq!(small.regexes, 0, "a small table borrows nothing");

        let (short, needs) = shared(4 * MIB, 3 * 1024 * MIB);
        assert!(short.regexes < needs.most_borrowed, "{short:?}");
        assert_eq!(short.regexes, short.sources, "both weigh 1");
    }

    #[test]
    fn a_prometheus_destination_holds_the_senders_it_starts_with() {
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
        let parts = reserve_parts(d, 4 * MIB);
        let senders = parts.iter().find(|p| p.part == "senders").expect("senders").bytes;
        assert_eq!(
            senders,
            (p.in_flight * SENDER_BYTES) as u64,
            "the senders it starts with"
        );
    }

    /// The destinations' reserves: one 4 MiB batch each, and Elasticsearch's senders.
    const RESERVES: usize = 3 * 4 * MIB + SENDERS;

    /// Elasticsearch's senders: the four it starts with. Those it spawns past them borrow from the egress bank, and
    /// its requests' copies are counted with their rows.
    const SENDERS: usize = 4 * SENDER_BYTES;

    #[test]
    fn the_columnar_budget_and_the_egress_bank_share_what_the_bundle_leaves_half_each() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let left = 4096 * MIB - FIXED - RESERVES;
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            4096 * MIB,
            32,
            None,
            MemoryWeights::default(),
        );
        assert_eq!(fitted.columnar, left / 2);
        assert_eq!(fitted.egress, left / 2);
    }

    #[test]
    fn the_columnar_budget_stops_at_128_mib_a_thread_and_the_egress_bank_takes_the_rest() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let left = 4096 * MIB - FIXED - RESERVES;
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            4096 * MIB,
            2,
            None,
            MemoryWeights::default(),
        );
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
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            1024 * MIB,
            8,
            Some(256 * MIB),
            MemoryWeights::default(),
        );
        assert_eq!(fitted.columnar, 256 * MIB);
        assert_eq!(fitted.egress, 1024 * MIB - FIXED - RESERVES - 256 * MIB);
    }

    #[test]
    fn a_fetch_queue_takes_a_share_held_in_its_client() {
        const THREADS: usize = 64;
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
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            1024 * MIB,
            THREADS,
            None,
            MemoryWeights::default(),
        );
        let SourceKind::Kafka(k) = &topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        // The destination reserves a batch, and the source's lane holds one for each thread and one more.
        let batches = (2 + THREADS) * fitted.batch_bytes;
        let floor = crate::io::kafka::ClientSizing::of(k).floor();
        let left = 1024 * MIB - FIXED - SENDERS - batches - floor;
        // `fetch_bytes` is held once, in its client's queue and fetches in flight, beyond the least request the client
        // asks of each broker; the egress bank once; the columnar budget as much as both together.
        assert_eq!(fitted.columnar, left / 2);
        assert_eq!(k.fetch_bytes, left / 6);
        assert_eq!(fitted.egress, left / 3);
    }

    /// A Kafka source sized to its memory takes no more fetch memory than its transform threads' share: what it leaves
    /// goes to the egress bank.
    #[test]
    fn a_fitted_fetch_queue_holds_at_most_its_threads_share() {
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
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            32 * 1024 * MIB,
            32,
            None,
            MemoryWeights::default(),
        );
        let SourceKind::Kafka(k) = &topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        assert_eq!(k.fetch_bytes, 32 * FETCH_BYTES_PER_THREAD);
        assert!(
            fitted.egress > 8 * k.fetch_bytes,
            "the egress bank takes what the source leaves"
        );
    }

    /// Kafka sources that share a client hold its fetches in flight once, each with a queue of its own; one
    /// in another group holds a client of its own. Sized to memory, the sources of one client are sized alike, so they
    /// still share it.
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
                "source \"a\" kafka queue",
                "source \"a\" kafka client",
                "source \"b\" kafka queue",
                "source \"c\" kafka queue",
                "source \"c\" kafka client",
            ]
        );

        let delivered = every(&topology);
        fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            1024 * MIB,
            8,
            None,
            MemoryWeights::default(),
        );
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
        let columnar = |threads| {
            let mut topology = receiver_into_maintained_table();
            let delivered = every(&topology);
            let weights = MemoryWeights::default();
            fit(
                &mut topology,
                &delivered,
                &no_regexes(),
                4096 * MIB,
                threads,
                None,
                weights,
            )
            .columnar
        };
        // Each thread more is one more batch of 4 MiB in the source's lane.
        assert_eq!(columnar(16) - columnar(32), 16 * 4 * MIB / 2);
    }

    /// Only a delivered destination reserves its batch and shares the egress bank.
    #[test]
    fn an_undelivered_destination_is_not_sized() {
        let mut topology = bundle();
        let delivered: Vec<DestId> = topology
            .destinations
            .iter()
            .filter(|d| d.name == "out")
            .map(|d| d.id)
            .collect();
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            4096 * MIB,
            8,
            None,
            MemoryWeights::default(),
        );
        assert_eq!(fitted.columnar, 8 * COLUMNAR_BYTES_PER_THREAD);
        assert_eq!(
            fitted.egress,
            4096 * MIB - FIXED - 4 * MIB - fitted.columnar,
            "the delivered destination's batch is set aside as its reserve, and the rest may be borrowed"
        );
    }

    /// One HTTP receiver into one maintained table.
    fn receiver_into_maintained_table() -> TopologyConfig {
        crate::config_file::load_str(
            r#"{ "version": 1,
                 "sources": [{ "id": "in", "type": "httpReceiver", "port": 8080, "tokens": { "t": "T" } }],
                 "destinations": [{ "id": "t", "type": "delta", "location": "s3://lake/t" }] }"#,
        )
        .expect("the bundle loads")
        .topology
    }

    /// What sources, the egress queues and table maintenance may borrow on a worker of 16 GiB and 16 threads running
    /// one HTTP receiver into one maintained table, with no large regex. Its columnar budget is at its most, so weights
    /// move memory between these three alone.
    fn receiver_and_table(weights: MemoryWeights) -> [usize; 3] {
        let mut topology = receiver_into_maintained_table();
        let delivered = every(&topology);
        let needs = RegexNeeds::of(&[], 0, 16);
        let fitted = fit(&mut topology, &delivered, &needs, 16 * 1024 * MIB, 16, None, weights);
        assert_eq!(fitted.columnar, 16 * COLUMNAR_BYTES_PER_THREAD);
        [fitted.sources, fitted.egress, fitted.maintenance]
    }

    /// Every Delta table a worker writes to is checkpointed, whether or not its destination maintains it, so the
    /// reserve follows the kind alone. It is set aside once, before the rest is shared.
    #[test]
    fn a_worker_that_delivers_to_delta_sets_the_checkpoint_reserve_aside_once() {
        let fitted = |destinations: &str| {
            let file = format!(r#"{{ "version": 1, "destinations": [{destinations}] }}"#);
            let mut topology = crate::config_file::load_str(&file).expect("the bundle loads").topology;
            let delivered = every(&topology);
            let weights = MemoryWeights::default();
            fit(&mut topology, &delivered, &no_regexes(), 4096 * MIB, 1, None, weights)
        };
        let delta = |id: &str| {
            format!(r#"{{ "id": "{id}", "type": "delta", "location": "s3://lake/{id}", "maintainTable": false }}"#)
        };
        let object = |id: &str| format!(r#"{{ "id": "{id}", "type": "s3", "bucket": "logs-{id}" }}"#);
        let two = |a: String, b: String| fitted(&format!("{a}, {b}"));

        let without = two(object("a"), object("b"));
        assert_eq!(without.maintenance_reserve, 0);
        for with in [two(delta("a"), object("b")), two(delta("a"), delta("b"))] {
            assert_eq!(with.maintenance_reserve, CHECKPOINT_RESERVE);
            assert_eq!(with.maintenance, 0, "no destination maintains its table");
            assert_eq!(without.egress - with.egress, CHECKPOINT_RESERVE);
        }
    }

    #[test]
    fn a_weight_moves_memory_between_the_banks() {
        let sized = receiver_and_table;
        let near = |a: usize, b: usize| assert!(a.abs_diff(b) <= 16, "{a} and {b}");
        let weight = |written: &str| written.parse::<Weight>().unwrap();
        let default = sized(MemoryWeights::default());
        let whole: usize = default.iter().sum();
        near(default[0] * 2, default[1]);
        near(default[0] * 3, default[2]);

        let [sources, egress, maintenance] = sized(MemoryWeights {
            sources: weight("2"),
            ..Default::default()
        });
        near(sources, egress);
        near(sources * 3, maintenance * 2);
        near(sources + egress + maintenance, whole);

        let [sources, egress, maintenance] = sized(MemoryWeights {
            maintenance: weight("1"),
            ..Default::default()
        });
        near(sources * 2, egress);
        near(sources, maintenance);
        near(sources + egress + maintenance, whole);

        let [sources, egress, maintenance] = sized(MemoryWeights {
            destinations: weight("6"),
            ..Default::default()
        });
        near(egress, 2 * maintenance);
        near(sources * 3, maintenance);
    }

    /// The example the sizing guide shows: 16 GiB, 16 threads, one HTTP receiver and one Delta destination.
    #[test]
    fn the_sizing_guide_shows_what_weights_do() {
        let guide = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/website/src/lib/worker-weights.json"
        ))
        .unwrap();
        let guide: serde_json::Value = serde_json::from_str(&guide).unwrap();
        let weight = |written: &str| written.parse::<Weight>().unwrap();
        let halved = MemoryWeights {
            maintenance: weight("1"),
            ..Default::default()
        };
        let raised = MemoryWeights {
            sources: weight("2"),
            ..Default::default()
        };
        let weighed = [
            ("default", MemoryWeights::default()),
            ("`maintenance_weight` 1", halved),
            ("`sources_weight` 2", raised),
        ];
        let sized = weighed.map(|(weights, w)| {
            let [sources, destinations, maintenance] =
                receiver_and_table(w).map(|bytes| format!("{:.1} GiB", bytes as f64 / (1024 * MIB) as f64));
            serde_json::json!({
                "weights": weights, "sources": sources, "destinations": destinations, "maintenance": maintenance
            })
        });
        assert_eq!(guide, serde_json::json!(sized));
    }

    /// Where the sizing guide states two least sizes for a source, each is what the worker sets aside for one, rounded
    /// up to a whole MiB.
    #[test]
    fn the_sizing_guide_states_what_a_source_is_set_aside() {
        let set_aside = |source: serde_json::Value| {
            let file = serde_json::json!({ "version": 1, "sources": [source] }).to_string();
            let source = &crate::config_file::load_str(&file).unwrap().topology.sources[0];
            let fetches = source_part(source).map_or(0, |part| part.bytes);
            (source_reserve(&source.kind).unwrap() as u64 + fetches).div_ceil(MIB as u64)
        };
        let list = |after: &str| {
            set_aside(serde_json::json!({ "id": "in", "type": "s3List", "bucket": "logs", "afterCommit": after }))
        };
        let table = set_aside(serde_json::json!({
            "id": "in", "type": "delta", "location": "s3://lake/t", "fields": [{ "name": "id", "type": "i64" }]
        }));
        let query = |mode: serde_json::Value| {
            set_aside(serde_json::json!({
                "id": "in", "type": "postgres", "host": "db.internal", "database": "auth", "user": "reader",
                "password": { "secret": "pg", "version": 1 }, "query": "SELECT id FROM events", "mode": mode,
                "fields": [{ "name": "id", "type": "i64" }]
            }))
        };
        let polling = query(serde_json::json!({ "type": "everyPoll" }));
        let comparing = query(serde_json::json!({ "type": "comparing", "key": ["id"] }));
        let (deleting, keeping) = (list("delete"), list("keep"));

        let guide: serde_json::Value =
            serde_json::from_str(include_str!("../../website/src/lib/worker-sizing.json")).unwrap();
        let states = |id: &str, least: String, more: String| {
            let mut parts = guide["parts"].as_array().unwrap().iter();
            let row = parts.find(|part| part["id"] == id).unwrap();
            assert_eq!(row["least"], least);
            assert!(row["what"].as_str().unwrap().contains(&more), "{row}");
        };
        states(
            "objectRecord",
            format!("{deleting} MiB, or {table} MiB for Delta and Iceberg"),
            format!("add {} MiB", keeping - deleting),
        );
        states(
            "sqlResult",
            format!("{polling} MiB, or {comparing} MiB with mode “By comparing values”"),
            format!("{} MiB more is reserved", comparing - polling),
        );
    }

    /// The weights are the whole split, however many sources and destinations a worker runs and whatever their kinds.
    #[test]
    fn the_split_does_not_follow_the_number_of_sources_or_destinations() {
        for (sources, destinations) in [(1, 1), (10, 1), (1, 3), (10, 20)] {
            let mut topology = mix(sources, destinations, true);
            let delivered = every(&topology);
            let memory = 16 * 1024 * MIB;
            let fitted = fit(
                &mut topology,
                &delivered,
                &no_regexes(),
                memory,
                8,
                None,
                MemoryWeights::default(),
            );
            let apart = (fitted.sources * 2).abs_diff(fitted.egress);
            assert!(
                apart <= 16,
                "{sources} sources, {destinations} destinations: {fitted:?}"
            );
        }
    }

    /// What a Kafka source at its most leaves of the sources' part goes to the bank the other sources share.
    #[test]
    fn the_sources_bank_takes_what_kafka_fetches_leave() {
        let sized = |kafka: usize| {
            let mut topology = mix(1, 1, true);
            topology.sources.extend(mix(kafka, 1, false).sources);
            let delivered = every(&topology);
            let weights = MemoryWeights::default();
            let fitted = fit(
                &mut topology,
                &delivered,
                &no_regexes(),
                16 * 1024 * MIB,
                8,
                None,
                weights,
            );
            let fetches: u64 = (source_parts(&topology.sources).iter()).map(|p| p.bytes).sum();
            (fitted, fetches)
        };
        let (alone, _) = sized(0);
        let (beside, fetches) = sized(3);
        let sources = beside.sources + fetches as usize;
        assert!(
            sources.abs_diff(alone.sources) < 64 * MIB,
            "{alone:?}, then {beside:?} and {fetches}"
        );
        assert!(beside.sources > alone.sources * 4 / 5, "{alone:?}, then {beside:?}");
    }

    /// More Kafka sources do not shrink the bank that the other sources share.
    #[test]
    fn more_kafka_sources_leave_the_sources_bank_its_size() {
        let bank = |kafka: usize| {
            let mut topology = mix(kafka, 1, false);
            topology.sources.extend(mix(1, 1, true).sources);
            let delivered = every(&topology);
            let weights = MemoryWeights::default();
            fit(&mut topology, &delivered, &no_regexes(), 2048 * MIB, 64, None, weights).sources
        };
        let (one, ten) = (bank(1), bank(10));
        assert!(ten > one * 9 / 10, "{one} beside one, {ten} beside ten");
    }

    /// What a Kafka source leaves at its limit goes to the other banks, and the columnar budget still takes half.
    #[test]
    fn the_columnar_budget_takes_half_whatever_a_kafka_source_leaves() {
        for sources in ["1", "100"] {
            let mut topology = mix(1, 1, false);
            let delivered = every(&topology);
            let weights = MemoryWeights {
                sources: sources.parse().unwrap(),
                ..Default::default()
            };
            let fitted = fit(&mut topology, &delivered, &no_regexes(), 3584 * MIB, 32, None, weights);
            let SourceKind::Kafka(k) = &topology.sources[0].kind else {
                panic!("a Kafka source")
            };
            if sources == "100" {
                assert_eq!(k.fetch_bytes, 32 * FETCH_BYTES_PER_THREAD);
            }
            let others = k.fetch_bytes + fitted.egress;
            assert!(
                fitted.columnar.abs_diff(others) <= 2,
                "weight {sources}: {} and {others}",
                fitted.columnar
            );
        }
    }

    /// Kafka sources and the sources with memory accounts split the sources' weight, so together they take no more
    /// than either would alone.
    #[test]
    fn kafka_fetches_and_the_sources_bank_split_one_weight() {
        let mut topology = mix(1, 1, false);
        topology.sources.extend(mix(1, 1, true).sources);
        let delivered = every(&topology);
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            1024 * MIB,
            64,
            None,
            MemoryWeights::default(),
        );
        let SourceKind::Kafka(k) = &topology.sources[0].kind else {
            panic!("a Kafka source")
        };
        assert!(k.fetch_bytes.abs_diff(fitted.sources) <= 1, "{fitted:?}");
        let apart = ((k.fetch_bytes + fitted.sources) * 2).abs_diff(fitted.egress);
        assert!(apart <= 16, "{} fetched and {fitted:?}", k.fetch_bytes);
    }

    /// The sources' weight covers a Kafka source's fetches, and leaves the columnar budget as it was.
    #[test]
    fn the_sources_weight_covers_kafka_fetches() {
        let sized = |sources: &str| {
            let mut topology = mix(1, 1, false);
            let delivered = every(&topology);
            let weights = MemoryWeights {
                sources: sources.parse().unwrap(),
                ..Default::default()
            };
            let fitted = fit(&mut topology, &delivered, &no_regexes(), 1024 * MIB, 64, None, weights);
            match &topology.sources[0].kind {
                SourceKind::Kafka(k) => (k.fetch_bytes, fitted.columnar),
                _ => panic!("a Kafka source"),
            }
        };
        let (fetch, columnar) = sized("1");
        let (raised, given) = sized("2");
        assert!(raised > fetch && raised < 2 * fetch, "{fetch} then {raised}");
        assert_eq!(given, columnar);
    }

    #[test]
    fn a_weight_is_a_number_from_a_hundredth_to_a_hundred() {
        for (written, hundredths) in [("0.01", 1), ("0.5", 50), ("1", 100), ("1.0", 100), ("100", 10_000)] {
            assert_eq!(written.parse(), Ok(Weight(hundredths)), "{written}");
        }
        for refused in ["0", "0.009", "-1", "100.01", "inf", "NaN", "half", ""] {
            assert_eq!(refused.parse::<Weight>(), Err(()), "{refused}");
        }
    }

    /// Table maintenance takes its weight once, however many destinations maintain a table. When no delivered destination
    /// maintains a table, the destinations borrow all of it.
    #[test]
    fn table_maintenance_takes_its_weight_when_a_delivered_destination_maintains_a_table() {
        let split = |changes: [&str; 2], delivered: &[usize]| {
            let mut topology = crate::config_file::load_str(&format!(
                r#"{{ "version": 1, "destinations": [
                     {{ "id": "delta", "type": "delta", "location": "s3://lake/t" {} }},
                     {{ "id": "iceberg", "type": "iceberg", "catalog": "https://catalog.example/api",
                        "namespace": "web", "table": "logs" {} }},
                     {{ "id": "out", "type": "kafka", "brokers": "b1:9092", "defaultTopic": "t" }} ] }}"#,
                changes[0], changes[1]
            ))
            .expect("the bundle loads")
            .topology;
            let delivered: Vec<DestId> = delivered.iter().map(|&at| topology.destinations[at].id).collect();
            let fitted = fit(
                &mut topology,
                &delivered,
                &no_regexes(),
                4096 * MIB,
                8,
                None,
                MemoryWeights::default(),
            );
            (fitted.egress, fitted.maintenance)
        };
        let off = r#", "maintainTable": false"#;
        let all = split([off, off], &[0, 1, 2]);
        assert_eq!(all.1, 0, "no destination maintains its table");
        assert!(all.0 > 1024 * MIB);
        for changes in [["", off], [off, ""], ["", ""]] {
            let (egress, maintenance) = split(changes, &[0, 1, 2]);
            assert!(
                all.0 - (egress + maintenance) <= 1,
                "nothing else is sized differently: {egress} and {maintenance} of {}",
                all.0
            );
            assert!(
                (egress * 3).abs_diff(maintenance * 2) <= 6,
                "{egress} and {maintenance}"
            );
        }
        assert_eq!(split(["", ""], &[2]).1, 0, "neither table is delivered to");
        let signed = |name: &str| format!(r#", "signingName": "{name}", "region": "us-east-1""#);
        assert_eq!(
            split([off, &signed("s3tables")], &[0, 1, 2]),
            all,
            "maintain table is off by default for S3 Tables"
        );
        let glue = signed("glue");
        let glue_s3_tables = format!(r#"{glue}, "warehouse": "123456789012:s3tablescatalog/lake""#);
        assert_eq!(split([off, &glue_s3_tables], &[0, 1, 2]), all);
        let turned_on = format!(r#"{}, "maintainTable": true"#, signed("s3tables"));
        for changes in [glue, turned_on] {
            assert_ne!(split([off, &changes], &[0, 1, 2]), all, "{changes}");
        }
    }

    /// A destination's reserve is one batch, whatever its kind.
    #[test]
    fn a_destination_reserves_one_batch() {
        let topology = bundle();
        for d in &topology.destinations {
            assert_eq!(reserve_parts(d, 4 * MIB)[0].bytes, 4 * MIB as u64, "{}", d.name);
        }
    }

    #[test]
    fn too_little_memory_leaves_the_columnar_budget_at_its_least_and_nothing_to_borrow() {
        let mut topology = bundle();
        let delivered = every(&topology);
        let fitted = fit(
            &mut topology,
            &delivered,
            &no_regexes(),
            256 * MIB,
            8,
            None,
            MemoryWeights::default(),
        );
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
    /// destinations taking turns Elasticsearch, S3, Kafka and Delta.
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
            .map(|i| match i % 4 {
                0 => format!(
                    r#"{{ "id": "es{i}", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i" }}"#
                ),
                1 => format!(r#"{{ "id": "lake{i}", "type": "s3", "bucket": "logs", "format": "parquet" }}"#),
                3 => format!(r#"{{ "id": "table{i}", "type": "delta", "location": "s3://lake/t{i}" }}"#),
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

    /// Every part a deployment of `topology` holds at most: the fixed parts, each source's fetches, each queue's
    /// reserve, the egress bank and the columnar budget.
    fn held(topology: &TopologyConfig, lane_batches: usize, fitted: Fit) -> u64 {
        (2 * BASELINE_BYTES + CAPTURE_RESERVE) as u64
            + topology
                .sources
                .iter()
                .filter_map(|s| source_reserve(&s.kind))
                .sum::<usize>() as u64
            + source_parts(&topology.sources).iter().map(|p| p.bytes).sum::<u64>()
            + fitted.sources as u64
            + (lane_batches * fitted.batch_bytes) as u64
            + topology
                .destinations
                .iter()
                .map(|d| (fitted.batch_bytes + starting_senders_bytes(d)) as u64)
                .sum::<u64>()
            + fitted.egress as u64
            + fitted.maintenance as u64
            + fitted.columnar as u64
    }

    /// Sizes mixes of up to 100 sources and 20 destinations, and of 1000 sources and destinations together, to 2 to
    /// 32 GiB on 2 to 32 threads, the sources Kafka or receivers. Wherever the fixed parts and every part's least leave room, what the deployment
    /// holds stays within its memory, whatever its weights. Run with `--nocapture` for the table.
    #[test]
    fn every_likely_mix_fits_its_memory() {
        println!("sources dests threads memory | batch KiB fixed reserves columnar fetch egress sources | held fits");
        let mixes = [1, 10, 100]
            .into_iter()
            .flat_map(|s| [1, 3, 20].map(|d| (s, d)))
            .chain([(800, 200), (500, 500), (200, 800)]);
        let lopsided = MemoryWeights {
            sources: Weight(1),
            destinations: Weight(100),
            maintenance: Weight(10_000),
        };
        let mixes = mixes.flat_map(|(s, d)| [(s, d, false), (s, d, true)]);
        let mixes = mixes.flat_map(|(s, d, r)| [MemoryWeights::default(), lopsided].map(|w| (s, d, r, w)));
        for (sources, destinations, receiving, weights) in mixes {
            for threads in [2, 8, 32] {
                for gib in [2, 4, 8, 16, 32] {
                    let memory = gib * 1024 * MIB;
                    let mut topology = mix(sources, destinations, receiving);
                    let delivered = every(&topology);
                    let lane_batches = sources * lane_depth(threads, sources);
                    let fitted = fit(&mut topology, &delivered, &no_regexes(), memory, threads, None, weights);
                    let fixed =
                        (2 * BASELINE_BYTES + CAPTURE_RESERVE) as u64 + (lane_batches * fitted.batch_bytes) as u64;
                    let reserves: u64 = topology
                        .destinations
                        .iter()
                        .map(|d| (fitted.batch_bytes + starting_senders_bytes(d)) as u64)
                        .sum::<u64>()
                        + topology
                            .sources
                            .iter()
                            .filter_map(|s| source_reserve(&s.kind))
                            .sum::<usize>() as u64;
                    let total = held(&topology, lane_batches, fitted);
                    let fetch = fetch_claims(topology.sources.iter().filter(|s| is_kafka(s)), threads);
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
