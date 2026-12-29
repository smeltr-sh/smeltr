//! Running the deployed bundle.

use super::{assigned, capture, child, memory};
use crate::config_file::LoadedSystem;
use crate::core::buffer::MemoryBudget;
use crate::core::id::{DestId, SourceId};
use crate::heartbeat::{self, PartitionRef};
use crate::io::settings::SourceKind;
use crate::io::{IoError, Opener};
use crate::leader::git::content_id;
use crate::memory_bank::{MemoryAccount, MemoryBank};
use crate::metrics::{Metrics, MetricsHandle};
use crate::runtime::egress::{Egress, EgressHandle};
use crate::runtime::handoff::{Acks, BlockCause, Ready};
use crate::runtime::{Depth, DestinationTarget, Lane, Reader, Transform};
use crate::sync::Mutex;
use std::path::Path;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::report::{record_memory_parts, registry_gauge};

/// How long one poll blocks before the thread checks `stop`.
const TICK_TIMEOUT: Duration = Duration::from_millis(500);
/// Rows in one batch, whichever of this and [`TICK_MAX_BYTES`] is reached first. A source hands over what is ready
/// rather than wait to fill a batch (one whose records wait in memory waits a moment for
/// [`LEAST_BATCH_BYTES`](super::memory::LEAST_BATCH_BYTES)), so this binds only under load.
pub(crate) const TICK_MAX_ROWS: usize = 4000;

/// Raw bytes in one batch, whatever the row size.
pub const TICK_MAX_BYTES: usize = 4 * 1024 * 1024;

/// The ceiling on columnar memory every reader in this process shares, unless `SMELTR_MEMORY_BUDGET_BYTES` says
/// otherwise. It bounds a batch's own processing, which no queue cap sees (design doc, Runtime stages); exceeding it
/// splits the work, so too low costs wasted attempts, never records. `smeltr_memory_peak_bytes`
/// says how much was needed.
pub(crate) const MEMORY_BUDGET_BYTES: usize = 1024 * 1024 * 1024; //1 GB = 1024^3

/// The one ceiling every reader in this process shares. What is protected is the container's memory, so a per-thread
/// budget would be a number multiplied by a thread count `deploy` chooses.
pub fn process_memory_budget() -> MemoryBudget {
    static BUDGET: std::sync::OnceLock<MemoryBudget> = std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| MemoryBudget::new(crate::startup_config::memory_budget_bytes()))
        .clone()
}

/// The share of its container's limit, or of the host's memory, a worker sizes to when nothing states its memory. The
/// rest is the host's own, and what a sum of parts cannot count.
const MACHINE_SHARE: f64 = 0.9;

/// The memory left to a leader in the same process: the figure on the website's "Size a leader" page.
const LEADER_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// What a leader in the same process gets of `limit` bytes: [`LEADER_BYTES`], or less where that would leave the worker
/// under half of `limit`. Zero where no leader runs.
fn left_to_leader(limit: u64, runs_leader: bool) -> usize {
    let most = (limit as f64 * (MACHINE_SHARE - 0.5)) as usize;
    if runs_leader { LEADER_BYTES.min(most) } else { 0 }
}

/// The worker's part of `limit` bytes: [`MACHINE_SHARE`] of them, minus what [`left_to_leader`] returns.
fn left_to_worker(limit: u64, runs_leader: bool) -> usize {
    (limit as f64 * MACHINE_SHARE) as usize - left_to_leader(limit, runs_leader)
}

/// The bytes a worker sizes its deployments to: `worker.runtime.memory` when set. Else [`left_to_worker`] of its
/// container's memory limit, or of the host's memory where the container has no limit. `None` only where neither could
/// be read.
pub fn memory_to_fit() -> Option<usize> {
    let runs_leader = crate::startup_config::leader_enabled();
    crate::startup_config::worker_memory_bytes()
        .or_else(|| crate::resources::memory_limit_bytes().map(|limit| left_to_worker(limit, runs_leader)))
}

/// One source's reader thread.
pub(crate) struct ReaderHandle {
    /// Updated by the reader thread, which owns the source; read by the heartbeat. Only the reader can say which
    /// partitions it holds, why its source is blocked, and its source's latest connectivity error (E4).
    pub(crate) report: Arc<Mutex<child::ReaderReport>>,
    stop: Arc<Stop>,
    thread: JoinHandle<()>,
    /// True for a reader that reports on the others, such as a metrics source: it stops after them, so its last poll
    /// carries what they counted to the end.
    stops_last: bool,
}

/// One thread of the transform pool. It holds no source, so it owns no partitions.
struct PoolHandle {
    thread_id: String,
    stop: Arc<Stop>,
    thread: JoinHandle<()>,
}

/// A deployment thread's stop request, carrying the instant a reader's drain must end by.
#[derive(Default)]
struct Stop(Mutex<Option<Instant>>, crate::sync::Condvar);

impl Stop {
    fn raise(&self, drain_by: Instant) {
        self.0.lock().get_or_insert(drain_by);
        self.1.notify_all();
    }

    /// `None` until raised.
    fn drain_by(&self) -> Option<Instant> {
        *self.0.lock()
    }

    /// Waits until `within` has passed or the stop is raised.
    fn wait(&self, within: Duration) {
        let _ = (self.1).wait_timeout_while(self.0.lock(), within, |raised| raised.is_none());
    }
}

pub(crate) struct Deployment {
    /// One per source.
    pub(crate) readers: Vec<ReaderHandle>,
    /// `thread_limit` threads over every reader's lane.
    pool: Vec<PoolHandle>,
    /// One per destination, shared by every transform thread. Dropped last, so nothing is dispatching when a client is
    /// closed.
    egress: Vec<Egress>,
    /// The most recent refusals per destination, shared by every thread that dispatches. What the heartbeat reports
    /// so the leader can name how a destination worded its refusal.
    refusals: Arc<crate::runtime::refusals::RefusalRing>,
    /// The author's own names for what this deployment numbers by position. What tells a capture it can be served
    /// by tapping what is already flowing rather than opening a second consumer, and what a heartbeat's and a
    /// metrics source's subject labels resolve against. Every destination the bundle declares, not only the ones
    /// this deployment delivers to: a label naming an unreached one still resolves.
    subjects: Arc<crate::metrics::Subjects>,
    /// What the transform threads see of this deployment's streams (design doc, Observability), drained into each
    /// report.
    streams: Arc<crate::runtime::streams::Streams>,
    /// That this deployment's memory ceilings add up to more than the worker's limit, logged again while it runs
    /// ([`Deployment::relog_memory_warning`]). `None` when they fit.
    memory_warning: Option<memory::Overcommit>,
    /// The banks sized to the worker's memory, the destination queues' and the sources', and where what their accounts
    /// have borrowed is reported ([`Deployment::note_banks`]).
    banks: (Arc<MemoryBank>, Arc<MemoryBank>),
    /// Table maintenance's account: on a bank of its own when a destination maintains its table, otherwise on the
    /// destinations'.
    pub(crate) maintenance: Arc<MemoryAccount>,
    /// What the regexes use.
    regex: memory::RegexMemory,
    registry: Arc<Metrics>,
}

/// What the heartbeat reports about a running deployment, shared with it rather than borrowed from it.
///
/// The deployment belongs to the thread that starts and stops it, and stopping joins threads that may never
/// return. A heartbeat holding a reference to it would be waiting on that join, which is the one thing this
/// separation exists to prevent. Every live fact here is behind the lock its own writer already published
/// through, so this view stays current without the heartbeat reaching the deployment at all.
pub(crate) struct DeployedFacts {
    /// Each reader's report, behind the lock the reader thread publishes through.
    pub(crate) readers: Vec<Arc<Mutex<child::ReaderReport>>>,
    pub(crate) pool_thread_ids: Vec<String>,
    pub(crate) egress_ids: Vec<crate::core::id::DestId>,
    pub(crate) refusals: Arc<crate::runtime::refusals::RefusalRing>,
    pub(crate) subjects: Arc<crate::metrics::Subjects>,
    /// What the transform threads see of the deployment's streams, drained into each report.
    pub(crate) streams: Arc<crate::runtime::streams::Streams>,
}

impl Deployment {
    /// Logs the memory warning again when it is due, for the runtime's report loop to call each pass.
    pub(crate) fn relog_memory_warning(&self) {
        if let Some(over) = &self.memory_warning {
            over.relog_if_due(crate::resources::memory_limit_bytes);
        }
    }

    /// Reports what each bank's accounts borrowed and the process's allocations, for the runtime's report loop to call
    /// each pass. A bank whose accounts have borrowed all of it limits the pace, not a destination or a sender.
    pub(crate) fn note_banks(&self) {
        let ((destinations, sources), registry) = (&self.banks, &self.registry);
        registry_gauge(
            registry,
            "smeltr_destination_shared_memory_bytes",
            destinations.borrowed() as f64,
        );
        registry_gauge(registry, "smeltr_source_shared_memory_bytes", sources.borrowed() as f64);
        registry_gauge(
            registry,
            "smeltr_table_maintenance_memory_bytes",
            self.maintenance.held() as f64,
        );
        registry_gauge(registry, "smeltr_regex_memory_bytes", self.regex.held() as f64);
        let allocated = crate::core::buffer::allocated_bytes();
        registry_gauge(registry, "smeltr_memory_allocated_bytes", allocated as f64);
    }

    /// Published once, when the deployment starts. Nothing here is copied per heartbeat.
    pub(crate) fn facts(&self) -> Arc<DeployedFacts> {
        Arc::new(DeployedFacts {
            readers: self.readers.iter().map(|r| r.report.clone()).collect(),
            pool_thread_ids: self.pool.iter().map(|t| t.thread_id.clone()).collect(),
            egress_ids: self.egress.iter().map(|e| e.id()).collect(),
            refusals: self.refusals.clone(),
            subjects: self.subjects.clone(),
            streams: self.streams.clone(),
        })
    }
}

/// Signals stop, waits for the buffers to drain, commit to the source, and the threads to shut down.
pub(crate) fn stop_deployment(mut deployment: Deployment) {
    let drain_by = Instant::now() + DRAIN_TIMEOUT;
    // Before the readers wait on their commits: a destination that finishes on an interval would not commit inside
    // the drain otherwise.
    for e in &deployment.egress {
        e.finish();
    }
    // Ingest first: it stops polling and stays alive to commit what the pool still lands. A reader that stops last
    // begins stopping once the rest have ended, so what they counted to the end is there to read.
    let (last, first): (Vec<_>, Vec<_>) = std::mem::take(&mut deployment.readers)
        .into_iter()
        .partition(|r| r.stops_last);
    for readers in [first, last] {
        for r in &readers {
            r.stop.raise(drain_by);
        }
        for r in readers {
            let _ = r.thread.join();
        }
    }
    for t in &deployment.pool {
        t.stop.raise(drain_by);
    }
    for t in std::mem::take(&mut deployment.pool) {
        let _ = t.thread.join();
    }
    // An egress thread that stopped first would fail the dispatches of a thread still winding down.
    deployment.egress.clear();
}

/// How long shutdown gives the readers to commit what they already handed over. What is not committed inside it is
/// redelivered. Long enough for a file destination told to finish to put and commit its open files.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Backoff bounds between retries of a failing turn, so an outage settles into a slow retry rather than a spin.
const TICK_RETRY_MIN: Duration = Duration::from_millis(250);
const TICK_RETRY_MAX: Duration = Duration::from_secs(15);

/// Ingest: poll the source, hand batches over, commit what came back. Owns the source, so it is the only thing that
/// commits, holds, or reports which partitions this thread has.
fn run_reader_loop(
    mut reader: Reader,
    lane: Arc<Lane>,
    acks: Acks,
    stop: Arc<Stop>,
    report: Arc<Mutex<child::ReaderReport>>,
    batch_bytes: usize,
) {
    let mut backoff = TICK_RETRY_MIN;
    // Whether this idle stretch has handed back the reader's free pages: what it polled is freed by other threads into
    // pages only its own collect hands back.
    let mut released = false;
    while stop.drain_by().is_none() {
        // `Polled::Full` has already waited its timeout on the queue or the acknowledgments, so it needs no sleep
        // here.
        match reader.step(&lane.batches, &acks, TICK_MAX_ROWS, batch_bytes, TICK_TIMEOUT) {
            Ok(crate::runtime::Polled::Idle) => {
                backoff = TICK_RETRY_MIN;
                if !released {
                    released = crate::core::buffer::release_if_due();
                }
            }
            Ok(_) => {
                backoff = TICK_RETRY_MIN;
                released = false;
            }
            Err(_) => {
                stop.wait(backoff.min(TICK_RETRY_MAX));
                backoff = (backoff * 2).min(TICK_RETRY_MAX);
            }
        }
        let current = reader
            .source
            .assigned_partitions()
            .into_iter()
            .map(|(topic, partition)| PartitionRef { topic, partition })
            .collect();
        let (held, connection_error) = (reader.blocked_fact(), reader.connection_error_fact());
        let mut published = report.lock();
        published.partitions = current;
        published.held = held;
        published.connection_error = connection_error;
    }

    // Batches already handed over are still being delivered, and their offsets are this thread's to commit. What the
    // source took and has not handed over goes too, while there is time.
    let deadline = stop.drain_by().unwrap_or_else(Instant::now);
    let mut handing = true;
    while Instant::now() < deadline {
        handing = handing && reader.stop_taking();
        let step = handing.then(|| reader.step(&lane.batches, &acks, TICK_MAX_ROWS, batch_bytes, TICK_TIMEOUT));
        reader.apply(acks.drain());
        if reader.retire_and_commit().is_err() {
            break;
        }
        if !handing && reader.drained() {
            break;
        }
        // A source blocked by a route or a refusal commits nothing more until a new config or the destination takes the
        // rows, so waiting out the drain would only delay the deployment. What is left is read again, or saved.
        if matches!(reader.block_cause, Some(BlockCause::Held | BlockCause::Refused)) {
            break;
        }
        if !matches!(step, Some(Ok(crate::runtime::Polled::Handed))) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    if !reader.drained() {
        tracing::info!(name: "drain_incomplete", target: "pipelines", "a source stopped with some in-flight batches uncommitted, so they are read again by the next deployment");
    }
    reader.report_in_flight();
}

/// One thread of the transform pool: take batches from any lane, run the pipelines, hand the rows to egress, and
/// report what the destinations said to the lane the batch came from.
///
/// Stops at once, with no drain of its own: a deployment stops its readers first, so whatever this thread would
/// land after that is committed by nobody and is redelivered as a duplicate.
fn run_transform_loop(mut transform: Transform, stop: Arc<Stop>) {
    let mut backoff = TICK_RETRY_MIN;
    while stop.drain_by().is_none() {
        match transform.step(TICK_TIMEOUT) {
            Ok(_) => backoff = TICK_RETRY_MIN,
            Err(_) => {
                stop.wait(backoff.min(TICK_RETRY_MAX));
                backoff = (backoff * 2).min(TICK_RETRY_MAX);
            }
        }
    }
}

/// How many batches one lane holds, and so how far ahead its reader may run: one for every transform thread that could
/// be working on this lane at once, plus one of slack so the reader can poll while they do.
///
/// A pool of `threads` behind a queue holding one batch leaves `threads - 1` of them idle whenever there are fewer
/// sources than threads -- which is the common deployment, not the corner. With at least as many sources as threads it
/// comes back to one batch of slack per lane, which is what a single reader and a single transform thread needed.
pub(crate) fn lane_depth(threads: usize, lanes: usize) -> usize {
    1 + threads / lanes.max(1)
}

/// Bytes a reader may have outstanding for the acknowledgment round trip: the most one egress queue may hold, so every
/// queue binds before the reader does. The queues are the designed backpressure, each on its own. A destination that
/// acknowledges only when it has buffered enough, or its interval ends, needs its whole queue outstanding to fill it.
/// Bytes, not batches: a source's batches are as small as what arrives within one poll, and such a destination holds
/// many of them.
///
/// A source whose routes deliver nowhere has no flow to size for: its depth is 0, and the reader's batch floor
/// (`runtime::MAX_IN_FLIGHT`) alone binds.
pub(crate) fn reader_depth(topology: &crate::topology::CompiledTopology, source: SourceId, queue_most: usize) -> usize {
    match topology.delivery_destinations_from(source).is_empty() {
        true => 0,
        false => queue_most,
    }
}

/// What every thread of one deployment shares: where metrics land, the gate the pool waits on, the refusals a
/// destination's most recent wording is kept in, and the captures taking its records.
struct Shared {
    registry: Arc<Metrics>,
    ready: Arc<Ready>,
    refusals: Arc<crate::runtime::refusals::RefusalRing>,
    captures: Arc<capture::session::Captures>,
    subjects: Arc<crate::metrics::Subjects>,
    assigned: Arc<assigned::Assigned>,
    /// What the deployment's sources borrow from above their reserves (`memory::fit`).
    sources: Arc<MemoryBank>,
    /// The worker's state folder, which the deployment's sources keep files under.
    state: std::path::PathBuf,
    /// Every destination's egress queue.
    queues: Vec<(DestId, EgressHandle)>,
    /// The Kafka clients the deployment's Kafka sources share: one for each client configuration.
    kafka: Arc<crate::io::kafka::Clients>,
}

/// A reader thread for `config`, and the lane the pool takes its batches from. The source is read through a
/// [`assigned::DeployedSource`]: one that cannot be opened is tried again, and a single-worker source is open only
/// while the leader assigns it here.
fn spawn_reader(
    topology: &crate::topology::CompiledTopology,
    config: &crate::io::settings::SourceConfig,
    shared: &Arc<Shared>,
    depth: Depth,
    secrets: &crate::io::secrets::HeldSecrets,
) -> Result<(ReaderHandle, Arc<Lane>), String> {
    let (source_id, source_name, kind) = (config.id, config.name.as_str(), &config.kind);
    // Every thread the source and its reader start runs inside this, so each line they log names the source.
    let _about = tracing::trace_span!(target: "sources", "a source", source = source_name).entered();
    let open: Opener<dyn crate::io::Source> = {
        let (config, shared, secrets) = (config.clone(), shared.clone(), secrets.clone());
        let open = move || {
            crate::io::check_refused(&config.refused)?;
            let mut source: Box<dyn crate::io::Source> = match &config.kind {
                SourceKind::Kafka(kafka) => {
                    let tls = config.tls.as_ref();
                    Box::new(crate::io::kafka::KafkaSource::open(
                        kafka,
                        tls,
                        &secrets,
                        &shared.kafka,
                    )?)
                }
                _ => crate::io::build_source(
                    &config,
                    &shared.registry,
                    &shared.subjects,
                    &secrets,
                    &shared.sources,
                    &shared.state,
                )?,
            };
            source.tap_raw(shared.captures.raw_tap(&config.name));
            Ok(source)
        };
        let receiver = match kind {
            SourceKind::Receiver(receiver) => Some(receiver.clone()),
            _ => None,
        };
        Box::new(move || {
            open().inspect_err(|_: &IoError| receiver.iter().for_each(crate::io::receiver::refuse_senders))
        })
    };
    let source = match kind.single_worker() {
        Some(place) => shared.assigned.source(
            heartbeat::SourceKey {
                source: source_name.to_string(),
                place,
            },
            open,
        ),
        None => assigned::DeployedSource::unassigned(open),
    };
    let stops_last = matches!(kind, SourceKind::Metrics(_));
    let stop = Arc::new(Stop::default());
    let thread_id = format!("reader-{source_id}");
    let report = Arc::new(Mutex::new(child::ReaderReport {
        thread_id: thread_id.clone(),
        ..Default::default()
    }));

    let batch_bytes = depth.batch_bytes;
    let of = crate::runtime::LaneSource {
        id: source_id,
        name: Some(source_name),
        source: Box::new(source),
        captures: Some(&shared.captures),
        writers: kind.avro_writers(),
    };
    let metrics = MetricsHandle::new(shared.registry.clone(), &thread_id);
    let (reader, lane, acks) = crate::runtime::lane(topology, of, shared.ready.clone(), depth, metrics);
    let reader = reader.with_refusals(shared.refusals.clone()).with_down({
        let (shared, lane) = (shared.clone(), lane.clone());
        move || (shared.queues.iter()).any(|(id, queue)| lane.waits_on(*id) && queue.is_down())
    });
    let handle = crate::sync::spawn(format!("smeltr-{thread_id}"), {
        let (lane, stop, report) = (lane.clone(), stop.clone(), report.clone());
        move || run_reader_loop(reader, lane, acks, stop, report, batch_bytes)
    })
    .map_err(|e| e.to_string())?;

    Ok((
        ReaderHandle {
            report,
            stop,
            thread: handle,
            stops_last,
        },
        lane,
    ))
}

/// Returns the descriptions of the secrets destination `d` names, joined with " and ", or an empty string when it
/// names none.
fn signs_in(system: &LoadedSystem, d: &crate::io::settings::DestinationConfig) -> String {
    let owner = crate::io::secrets::Owner::Destination(d.name.clone());
    let named = system.topology.named_secrets.iter().filter(|s| s.owner == owner);
    named.map(|s| s.reference.describe()).collect::<Vec<_>>().join(" and ")
}

/// Start every destination, then one reader per source, then the transform pool: `thread_limit` threads draining
/// every reader's lane.
///
/// A source or a destination that cannot be opened does not stop the others: its reader or its egress thread reports
/// why and tries again. Rows routed to a destination that has not opened wait, so the sources they came
/// from stop reading.
fn deploy(
    system: &LoadedSystem,
    topology: Arc<crate::topology::CompiledTopology>,
    thread_limit: usize,
    heartbeat_interval: Duration,
    fit: memory::Fit,
    regex: memory::RegexMemory,
    runtime: &child::Runtime,
) -> Result<Deployment, String> {
    let child::Runtime {
        captures,
        secrets,
        registry,
        assigned,
        sender_fields,
        state,
    } = runtime;
    let registry = registry.clone();
    let refusals = Arc::new(crate::runtime::refusals::RefusalRing::default());
    // One tallied batch per route per heartbeat: what the leader sees of a stream arrives at the pace it hears
    // everything else.
    let streams = Arc::new(crate::runtime::streams::Streams::new(
        topology.routes.len(),
        system.pipeline_ids.clone(),
        heartbeat_interval,
        sender_fields.clone(),
    ));
    let memory = process_memory_budget();
    // A memory refusal is an unwind by design; the default hook would print a panic dump for each one.
    crate::core::buffer::quiet_refusals();

    // One signal across every lane, so a transform thread waits once rather than polling each queue. The egress
    // queues signal it too, when they free room.
    let ready = Arc::new(Ready::new());
    // Egress first, so every transform thread gets a handle onto the same thread. A destination no route delivers to
    // is never connected.
    let mut egress = Vec::new();
    let wanted = delivered(system, &topology);
    let destinations: Vec<_> = (system.topology.destinations.iter())
        .filter(|d| wanted.contains(&d.id))
        .collect();
    // The destinations share a bank, which holds their reserves and lets them borrow the rest (`memory::fit`).
    // Each delivered destination reserves one batch. Table maintenance shares it when no destination maintains its
    // table.
    let egress_bytes = (destinations.len() * fit.batch_bytes).saturating_add(fit.egress);
    let maintenance_bytes = fit.maintenance.saturating_add(fit.maintenance_reserve);
    let (egress_bank, maintenance_bank) = if fit.maintenance > 0 {
        (MemoryBank::new(egress_bytes), MemoryBank::new(maintenance_bytes))
    } else {
        let shared = MemoryBank::new(egress_bytes.saturating_add(maintenance_bytes));
        (shared.clone(), shared)
    };
    // The sources share a bank of their own, which holds their reserves and lets them borrow the rest.
    let reserves: usize = system
        .topology
        .sources
        .iter()
        .filter_map(|s| memory::source_reserve(&s.kind))
        .sum();
    // The captures' reserve is part of the sources' bank: what a capture holds is records read, as a source's payloads
    // are.
    let source_bank = MemoryBank::new(
        reserves
            .saturating_add(memory::CAPTURE_RESERVE)
            .saturating_add(fit.sources),
    );
    captures.charge_to(&source_bank, memory::CAPTURE_RESERVE);
    let batch_bytes = fit.batch_bytes;
    // Every account is open before any is asked the most it may hold, since each reserve is taken out of what the
    // others may borrow.
    let maintenance = maintenance_bank.open(fit.maintenance_reserve);
    let accounts: Vec<_> = (destinations.iter())
        .map(|d| (*d, egress_bank.open(fit.batch_bytes)))
        .collect();
    // A queue may borrow the whole bank above its reserve, so that is what a reader may have outstanding toward it;
    // its pacing holds it to what its throughput asks.
    let queue_most = accounts.first().map_or(0, |(_, account)| account.largest());
    for (d, account) in accounts {
        // Every thread the destination and its egress start runs inside this, so each line they log names it.
        let _about = tracing::trace_span!(target: "destinations", "a destination", destination = %d.name).entered();
        let handle = MetricsHandle::new(registry.clone(), format!("egress-{}", d.id));
        // A paced Kafka producer is sized at build for the most its queue may hold, since librdkafka fixes its
        // queue's bound then; the egress queue holds it to the target from the first send.
        let open: Opener<dyn crate::io::Destination> = {
            let (mut d, account, handle) = (d.clone(), account.clone(), handle.clone());
            let (secrets, topology) = (secrets.clone(), topology.clone());
            d.kind.take_mappings(topology.mappings.get(&d.id));
            Box::new(move || {
                crate::io::build_destination(&d, &account, handle.clone(), &secrets, topology.records.get(&d.id))
            })
        };
        let stage = Egress::start_or_open(d.id, &d.name, Err(open), d.stall_after, queue_most, account, handle)
            .with_pool(ready.clone())
            .with_captures(captures.clone())
            .with_refusals(refusals.clone())
            .signing_in_with(signs_in(system, d));
        // Every destination but one that writes files is paced, up to its share of the egress bank. A file destination
        // acknowledges a batch only once its file commits, so what it holds is the file it is building, not what is on
        // the wire.
        let stage = if d.kind.writes_files() {
            stage
        } else {
            stage.paced(batch_bytes)
        };
        // A destination set to block keeps what it refuses and sends it again, since the fix is usually its own.
        egress.push(if d.on_reject == crate::plan::config::Answer::Block {
            stage.holding_refusals()
        } else {
            stage
        });
    }

    registry_gauge(&registry, "smeltr_worker_threads_budget", thread_limit as f64);
    registry_gauge(
        &registry,
        "smeltr_worker_slice_bytes",
        crate::startup_config::slice_bytes() as f64,
    );
    registry_gauge(
        &registry,
        "smeltr_memory_budget_bytes",
        memory.limit().unwrap_or(0) as f64,
    );

    // Steps by `PipelineConfig::id`, not by position in the Vec: `LoadedSystem::step_id_for` and `leader::stats` both
    // look this up by id rather than assume the two agree, and resolving a label through the wrong pipeline's steps
    // would mislabel history with nothing to show for it.
    let subjects = Arc::new(crate::metrics::Subjects {
        sources: system.topology.sources.iter().map(|s| s.name.clone()).collect(),
        destinations: system.topology.destinations.iter().map(|d| d.name.clone()).collect(),
        pipelines: system.pipeline_ids.clone(),
        steps: (0..system.pipeline_ids.len())
            .map(|i| {
                system
                    .pipelines
                    .iter()
                    .find(|p| p.id == i)
                    .map(|p| p.step_ids.to_vec())
                    .unwrap_or_default()
            })
            .collect(),
        routes: (system.topology.routes.iter())
            .map(|r| (r.id.clone(), r.name.clone()))
            .collect(),
    });
    let shared = Arc::new(Shared {
        ready: ready.clone(),
        registry: registry.clone(),
        refusals: refusals.clone(),
        captures: captures.clone(),
        subjects: subjects.clone(),
        assigned: assigned.clone(),
        sources: source_bank.clone(),
        state: state.clone(),
        queues: egress.iter().map(|e| (e.id(), e.handle())).collect(),
        // Each Kafka source has a fill queue for each transform thread that fills its batches.
        kafka: Arc::new(crate::io::kafka::Clients::with_fill_queues(thread_limit)),
    });
    let depth = lane_depth(thread_limit, system.topology.sources.len());
    // The deployment fills as its threads start, so a thread that fails to start stops every thread started before it.
    let mut deployment = Deployment {
        readers: Vec::new(),
        pool: Vec::new(),
        egress,
        refusals,
        subjects,
        streams,
        memory_warning: None,
        banks: (egress_bank, source_bank),
        maintenance,
        regex,
        registry,
    };
    let mut lanes = Vec::new();
    for source_cfg in &system.topology.sources {
        match spawn_reader(
            &topology,
            source_cfg,
            &shared,
            Depth {
                lane: depth,
                batch_bytes,
                ack: reader_depth(&topology, source_cfg.id, queue_most),
            },
            secrets,
        ) {
            Ok((handle, lane)) => {
                deployment.readers.push(handle);
                lanes.push(lane);
            }
            Err(e) => {
                stop_deployment(deployment);
                return Err(format!(
                    "the reader for source {:?} did not start: {e}",
                    source_cfg.name
                ));
            }
        }
    }

    // No lanes means nothing authored: a pool over no lanes would spin.
    if !lanes.is_empty() {
        for i in 0..thread_limit {
            let thread_id = format!("transform-{i}");
            let transform = Transform::new(
                lanes.clone(),
                ready.clone(),
                topology.clone(),
                pool_targets(system, &deployment.egress),
                memory.clone(),
                MetricsHandle::new(deployment.registry.clone(), &thread_id),
            )
            .with_captures(captures.clone())
            .with_refusals(deployment.refusals.clone())
            .with_streams(deployment.streams.clone())
            .with_threads(thread_limit);
            let stop = Arc::new(Stop::default());
            let handle = crate::sync::spawn(format!("smeltr-{thread_id}"), {
                let (stop, regex_caches) = (stop.clone(), deployment.regex.others.clone());
                move || {
                    crate::regex_cache::charge_this_thread_to(&regex_caches);
                    run_transform_loop(transform, stop)
                }
            });
            match handle {
                Ok(h) => deployment.pool.push(PoolHandle {
                    thread_id,
                    stop,
                    thread: h,
                }),
                Err(e) => {
                    stop_deployment(deployment);
                    return Err(format!("transform thread {i} did not start: {e}"));
                }
            }
        }
    }

    let Deployment {
        readers,
        pool,
        egress,
        registry,
        ..
    } = &deployment;
    tracing::info!(name: "deployed", target: "deploy", readers = readers.len(), transform_threads = pool.len(), egress = egress.len(), "the deployment's threads started");
    registry_gauge(registry, "smeltr_worker_readers", readers.len() as f64);
    registry_gauge(registry, "smeltr_worker_transform_threads", pool.len() as f64);
    registry_gauge(registry, "smeltr_worker_egress_threads", egress.len() as f64);

    // A worker is two processes: its supervisor, and the runtime that runs the deployment. `fit` counts both. A leader
    // runs in the supervisor's process. This code runs in the runtime, which has the supervisor's environment.
    let limit = crate::resources::memory_limit_bytes();
    let leader = limit.map_or(0, |limit| {
        left_to_leader(limit, crate::startup_config::leader_enabled())
    });
    let mut ceilings = vec![
        memory::Part::worker("supervisor process", "supervisor", memory::BASELINE_BYTES + leader),
        memory::Part::worker("runtime process", "runtime", memory::BASELINE_BYTES),
    ];
    ceilings.push(memory::Part::worker("captures", "captures", memory::CAPTURE_RESERVE));
    for s in &system.topology.sources {
        if let Some(reserve) = memory::source_reserve(&s.kind) {
            ceilings.push(memory::Part::source(s, "reserve", reserve));
        }
    }
    ceilings.extend(memory::source_parts(&system.topology.sources));
    ceilings.push(memory::Part::worker(
        "lanes",
        "lanes",
        lanes.len() * depth * batch_bytes,
    ));
    for d in &destinations {
        ceilings.extend(memory::reserve_parts(d, fit.batch_bytes));
    }
    // What sources and destinations share is counted without their reserves, which are counted above. The regexes'
    // reserves are counted here.
    for (part, bytes) in [
        ("destination shared memory", fit.egress),
        ("table maintenance", maintenance_bytes),
        ("source shared memory", fit.sources),
        ("regexes", deployment.regex.most()),
    ] {
        if bytes > 0 {
            ceilings.push(memory::Part::worker(part, part, bytes));
        }
    }
    registry_gauge(
        registry,
        "smeltr_destination_shared_memory_budget_bytes",
        fit.egress as f64,
    );
    registry_gauge(registry, "smeltr_source_shared_memory_budget_bytes", fit.sources as f64);
    // Only the transform threads spend the columnar budget, and a deployment with no source starts none.
    if let Some(limit) = memory.limit().filter(|_| !pool.is_empty()) {
        ceilings.push(memory::Part::worker("columnar budget", "columnar", limit));
    }
    record_memory_parts(registry, &ceilings);
    // Runs once nothing can refuse the deployment. Until then, the deployment before it may start again and need these
    // files. A source whose settings a check refused may be a receiver, and takes its records back once the settings
    // are fixed.
    let receivers: Vec<&str> = (system.topology.sources.iter())
        .filter(|s| matches!(s.kind, SourceKind::Receiver(_) | SourceKind::Refused))
        .map(|s| s.name.as_str())
        .collect();
    if let Err(e) = crate::io::receiver::delete_others(state, &receivers, registry) {
        tracing::warn!(name: "undelivered_not_deleted", target: "sources", error = %e, "the undelivered records of removed receivers could not be deleted, so they stay on the disk");
    }
    deployment.memory_warning = memory::check(ceilings, limit);
    Ok(deployment)
}

/// Every destination a source of `system` reaches. One no route delivers to is never connected.
fn delivered(system: &LoadedSystem, topology: &crate::topology::CompiledTopology) -> Vec<crate::core::id::DestId> {
    let mut reached: Vec<crate::core::id::DestId> = system
        .topology
        .sources
        .iter()
        .flat_map(|s| topology.destinations_reachable_from(s.id))
        .collect();
    reached.sort_unstable();
    reached.dedup();
    reached
}

/// Every destination this worker delivers to, as handles onto the shared egress threads. One transform thread gets one
/// set: what a delivery unit comes to goes to its lane, whichever thread handed it over.
fn pool_targets(system: &LoadedSystem, egress: &[Egress]) -> Vec<DestinationTarget> {
    (system.topology.destinations.iter())
        .filter_map(|d| Some((d, egress.iter().find(|e| e.id() == d.id)?)))
        .map(|(d, e)| DestinationTarget {
            id: d.id,
            name: d.name.clone(),
            destination: e.handle(),
            on_reject: d.on_reject.clone(),
            placement: d.kind.placement(),
        })
        .collect()
}

/// Load what `group_id` runs at `commit`, not yet compiled. A refusal costs nothing that was running.
pub(super) fn load_target(repo_dir: &Path, commit: &str, group_id: &str) -> Result<LoadedSystem, String> {
    // Whether the commit holds this group at all, which is what tells an unauthored group from an unreadable one.
    let content = content_id(repo_dir, commit, group_id)?;
    let mut system = match crate::leader::tree::resolve_group_at(repo_dir, commit, group_id) {
        Ok(s) => s,
        // A commit carries every group, so it holds this one before anybody authors it and after somebody deletes
        // it. Nothing to run is a state, not a failure.
        Err(_) if content.group.is_none() => {
            // Debug: the supervisor validates the commit and the runtime loads it, so an info line would be two.
            tracing::debug!(name: "group_not_authored", target: "deploy", %group_id, subject = %commit, "the commit has nothing for this worker's group, so it runs nothing");
            LoadedSystem::default()
        }
        Err(e) => return Err(format!("a commit was fetched but does not load: {e}")),
    };
    // What orders this commit's Kafka `start`s after those of the commits before it.
    let deployed_at = committer_time(repo_dir, commit)?;
    // Here rather than with the zone in `start_deployment`, so the supervisor holds the address the runtime binds.
    let listen_address = crate::startup_config::worker_listen_address();
    for source in &mut system.topology.sources {
        match &mut source.kind {
            crate::io::settings::SourceKind::Kafka(kafka) => kafka.deployed_at = deployed_at,
            crate::io::settings::SourceKind::Receiver(receiver) => receiver.listen.set_ip(listen_address),
            _ => {}
        }
    }
    Ok(system)
}

/// `commit`'s committer time, in unix seconds.
fn committer_time(repo_dir: &Path, commit: &str) -> Result<i64, String> {
    let repo = gix::open(repo_dir).map_err(|e| format!("opening {}: {e}", repo_dir.display()))?;
    let unreadable = |e: &dyn std::fmt::Display| format!("reading {commit}: {e}");
    let id = repo.rev_parse_single(commit).map_err(|e| unreadable(&e))?;
    let commit = id
        .object()
        .map_err(|e| unreadable(&e))?
        .try_into_commit()
        .map_err(|e| unreadable(&e))?;
    let time = commit
        .committer()
        .map_err(|e| unreadable(&e))?
        .time()
        .map_err(|e| unreadable(&e))?;
    Ok(time.seconds)
}

/// Load a commit and start running it, in the process that will run it. Every refusal here happens before
/// anything is consumed, and the supervisor tries the latest target again.
pub(crate) fn start_deployment(spec: &child::StartSpec, runtime: &child::Runtime) -> Result<Deployment, String> {
    let mut system = load_target(&spec.repo_dir, &spec.commit, &spec.group_id)?;
    // After the load: the configuration it reads can have large tables, and its only compiled regexes are the sources'
    // line breakers.
    let before = crate::core::buffer::thread_allocated_bytes();
    let topology = system.compile_runnable();
    let compiled = usize::try_from(crate::core::buffer::thread_allocated_bytes() - before).unwrap_or(0);
    // What differs between the workers of a group, which the bundle they all run cannot say.
    let zone = crate::startup_config::worker_zone();
    for source in &mut system.topology.sources {
        if let crate::io::settings::SourceKind::Kafka(kafka) = &mut source.kind
            && kafka.service == crate::io::settings::KafkaService::Kafka
        {
            kafka.member = Some(spec.worker_id.clone());
            kafka.rack = zone.clone();
        }
    }
    for destination in &mut system.topology.destinations {
        destination.kind.take_zone(zone.as_deref());
    }
    let delivered = delivered(&system, &topology);
    let regex_tables = topology.regex_tables();
    let regex_needs = memory::RegexNeeds::of(&regex_tables, compiled, spec.thread_limit);
    let fitted = memory::fit(
        &mut system.topology,
        &delivered,
        &regex_needs,
        spec.memory,
        spec.thread_limit,
        crate::startup_config::stated_memory_budget_bytes(),
        spec.memory_weights,
    );
    let regex = memory::RegexMemory::open(&regex_tables, &regex_needs, fitted.regexes);
    tracing::debug!(name: "memory_fitted", target: "processes", columnar_bytes = fitted.columnar, "the deployment was sized to this worker's memory");
    process_memory_budget().set_limit(fitted.columnar);
    deploy(
        &system,
        Arc::new(topology),
        spec.thread_limit,
        spec.heartbeat_interval,
        fitted,
        regex,
        runtime,
    )
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use crate::port::free_loopback;
    use crate::worker::report::DEPLOY_LABEL;
    use crate::worker::report::Reporting;
    use crate::worker::report::thread_reports;
    use crate::worker::tests::beat_from;
    use crate::worker::tests::commit;
    use crate::worker::tests::head_of;
    use crate::worker::tests::install_crypto_provider;
    use crate::worker::tests::receiver_into_elasticsearch;
    use crate::worker::tests::repo;
    use crate::worker::tests::sample;
    use crate::worker::tests::started_unanswered;
    use crate::worker::tests::unanswered;
    use crate::worker::tests::write;

    use std::sync::Arc;

    use std::time::{Duration, Instant};

    use crate::heartbeat::{PartitionRef, ThreadKind};

    use crate::metrics::{Metrics, MetricsHandle};

    use super::*;

    /// A leader in the same process gets 2 GiB, but the worker keeps at least half of the limit. A worker without a
    /// leader keeps 90%.
    #[test]
    fn a_worker_leaves_memory_to_a_leader_in_its_process() {
        const GIB: u64 = 1024 * 1024 * 1024;
        for (limit, alone, beside_leader) in [
            (2, 1.8, 1.0),
            (4, 3.6, 2.0),
            (5, 4.5, 2.5),
            (8, 7.2, 5.2),
            (16, 14.4, 12.4),
        ] {
            for (runs_leader, expected) in [(false, alone), (true, beside_leader)] {
                let gib = left_to_worker(limit * GIB, runs_leader) as f64 / GIB as f64;
                assert!(
                    (gib - expected).abs() < 0.001,
                    "{limit} GiB, leader {runs_leader}: {gib}"
                );
            }
        }
    }

    #[test]
    fn a_sample_no_running_thread_claims_still_travels() {
        let by_thread = std::collections::HashMap::from([
            ("0-0".to_string(), vec![sample("smeltr_rows_polled_total")]),
            ("egress-3".to_string(), vec![sample("smeltr_destination_healthy")]),
            ("deploy".to_string(), vec![sample("smeltr_worker_transform_threads")]),
        ]);
        let running = vec![
            (
                "0-0".to_string(),
                ThreadKind::Reader,
                vec![PartitionRef {
                    topic: "t".to_string(),
                    partition: 0,
                }],
            ),
            // Running, but recorded nothing this window.
            ("1-0".to_string(), ThreadKind::Transform, vec![]),
        ];

        let out = thread_reports("g", &running, by_thread);

        assert_eq!(
            out.iter().map(|t| t.thread_id.as_str()).collect::<Vec<_>>(),
            ["0-0", "1-0", "deploy", "egress-3"]
        );
        assert_eq!(out[0].partitions_owned.len(), 1);
        assert_eq!(out[0].kind, Some(ThreadKind::Reader));
        assert!(out[1].metrics.is_empty());
        // The deploy gauges are the worker's own; a bucket nothing knows carries no kind. Neither is a thread.
        assert_eq!(out[2].kind, Some(ThreadKind::Worker));
        assert_eq!(out[3].kind, None);
        assert!(out[3].partitions_owned.is_empty());
        // The cursor is committed past every peeked sample, so every bucket has to be on the request.
        assert_eq!(out.iter().map(|t| t.metrics.len()).sum::<usize>(), 3);
        assert!(out.iter().all(|t| t.group_id == "g"));
    }

    /// GOAL ONE: a heartbeat's `source`/`destination` labels carry the author's own name, not the position
    /// `sources.json`/`destinations.json` happened to assign -- the id that shifts when an unrelated entry is
    /// deleted (`config_file::load::index_by_id`). Resolution runs once over the whole assembled report, so this
    /// covers a registry sample without needing a second test for an owned fact -- both pass through the one loop
    /// in `build_heartbeat_request`.
    #[test]
    fn a_heartbeats_subject_labels_carry_author_names_not_positional_ids() {
        let registry = Arc::new(Metrics::new());
        MetricsHandle::new(registry.clone(), "reader-0").incr("smeltr_rows_polled_total", &[("source", "0")], 5);
        // Past this deployment's one destination: nothing to resolve it to, so it has to survive rather than vanish.
        MetricsHandle::new(registry.clone(), "reader-0").incr("smeltr_batches_dlq_total", &[("destination", "9")], 1);
        MetricsHandle::new(registry.clone(), "transform-0").incr(
            "smeltr_function_calls_total",
            &[("pipeline", "0"), ("function", "2")],
            3,
        );

        let deployment = Some(Deployment {
            readers: Vec::new(),
            pool: Vec::new(),
            egress: Vec::new(),
            refusals: Arc::new(crate::runtime::refusals::RefusalRing::default()),
            streams: Arc::new(crate::runtime::streams::Streams::new(
                0,
                Vec::new(),
                std::time::Duration::from_secs(1),
                Default::default(),
            )),
            subjects: Arc::new(crate::metrics::Subjects {
                sources: vec!["orders-west".to_string()],
                destinations: Vec::new(),
                pipelines: vec!["orders-normalize".to_string()],
                routes: Default::default(),
                steps: vec![vec![
                    "parse".to_string(),
                    "enrich".to_string(),
                    "drop-noise".to_string(),
                ]],
            }),
            memory_warning: None,
            banks: (MemoryBank::new(0), MemoryBank::new(0)),
            maintenance: MemoryBank::new(0).open(0),
            regex: memory::RegexMemory::open(&[], &memory::RegexNeeds::of(&[], 0, 0), 0),
            registry: registry.clone(),
        });

        let (req, _) = beat_from(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: Some("c0ffee"),
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            deployment.as_ref().map(report_of).as_ref(),
            &registry,
        );
        let metrics: Vec<_> = req.threads.into_iter().flat_map(|t| t.metrics).collect();

        let rows_polled = metrics.iter().find(|m| m.metric == "smeltr_rows_polled_total").unwrap();
        assert!(
            rows_polled
                .labels
                .contains(&("source".to_string(), "orders-west".to_string())),
            "{:?}",
            rows_polled.labels
        );

        let calls = metrics
            .iter()
            .find(|m| m.metric == "smeltr_function_calls_total")
            .unwrap();
        assert!(
            calls
                .labels
                .contains(&("pipeline".to_string(), "orders-normalize".to_string())),
            "a pipeline resolves the same way: {:?}",
            calls.labels
        );
        assert!(
            calls
                .labels
                .contains(&("function".to_string(), "drop-noise".to_string())),
            "and a step resolves through the pipeline it belongs to: {:?}",
            calls.labels
        );

        let dlq = metrics.iter().find(|m| m.metric == "smeltr_batches_dlq_total").unwrap();
        assert!(
            dlq.labels.contains(&("destination".to_string(), "9".to_string())),
            "an id past this deployment's own destinations keeps its numeric value: {:?}",
            dlq.labels
        );
    }

    /// What a runtime would have sent about this deployment, so a heartbeat test reads the same shape the wire
    /// carries rather than the locks the deployment keeps.
    fn report_of(d: &Deployment) -> child::RuntimeReport {
        let facts = d.facts();
        child::RuntimeReport {
            state: child::RuntimeState {
                readers: facts.readers.iter().map(|r| r.lock().clone()).collect(),
                pool_thread_ids: facts.pool_thread_ids.clone(),
                egress_ids: facts.egress_ids.clone(),
                egress_refusals: facts
                    .egress_ids
                    .iter()
                    .map(|id| (*id, facts.refusals.heartbeat_facts(*id)))
                    .collect(),
                subjects: (*facts.subjects).clone(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// A port no receiver can listen on while the socket is held.
    fn taken_port() -> (socket2::Socket, u16) {
        // Held where the receiver listens: Windows binds an address beside a socket that holds its port on 0.0.0.0.
        let address = (crate::startup_config::worker_listen_address(), 0).into();
        let taken = crate::io::receiver::bind(crate::io::settings::Listen {
            transport: crate::io::settings::Transport::Tcp,
            address,
        })
        .unwrap();
        let port = taken.local_addr().unwrap().as_socket().unwrap().port();
        (taken, port)
    }

    /// Waits until `holds`, and panics with `failed` once a minute has passed.
    fn eventually(failed: &str, holds: &dyn Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !holds() {
            assert!(Instant::now() < deadline, "{failed}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A source that cannot open leaves the rest of its deployment running and says why, and is read once it can open.
    #[test]
    fn a_source_that_cannot_open_is_retried_while_the_others_run() {
        install_crypto_provider();
        let (taken, taken_port) = taken_port();
        let port = free_loopback().port();
        let (es, delivered) = elasticsearch();
        let receiver = |id: &str, port: u16| {
            format!(
                r#"{{"id":"{id}","type":"httpReceiver","port":{port},"tokens":{{"t":{{"secret":"t","version":1}}}}}}"#
            )
        };
        let mut spec = unanswered(
            "source-cannot-open",
            &format!("[{},{}]", receiver("shut", taken_port), receiver("open", port)),
            r#"[{"id":"r","source":"shut","pipeline":"p","deliver":[{"to":["d"]}]},
                {"id":"r2","source":"open","pipeline":"p","deliver":[{"to":["d"]}]}]"#,
        );
        write(
            &spec.repo_dir,
            "groups/west/destinations.json",
            &format!(r#"[{{"id":"d","type":"elasticsearch","url":"{es}","defaultIndex":"i","compression":"none"}}]"#),
        );
        spec.commit = commit(&spec.repo_dir, "a destination that answers");
        let mut runtime = child::Runtime::default();
        runtime.secrets.set_stored([("t".to_string(), 1, "T".to_string())]);

        let deployment = start_deployment(&spec, &runtime)
            .unwrap_or_else(|e| panic!("a source that cannot open refused the deployment: {e}"));

        let sent = |port: u16, body: &str| {
            ureq::post(format!("http://127.0.0.1:{port}/"))
                .header("Authorization", "Bearer T")
                .send(body)
                .is_ok()
        };
        let arrived = |record: &str| delivered.lock().iter().any(|body| body.contains(record));
        let errors = || -> Vec<Option<String>> {
            let reports = deployment
                .readers
                .iter()
                .map(|r| r.report.lock().connection_error.clone());
            reports.map(|e| e.map(|fact| format!("{:?}", fact.value))).collect()
        };
        eventually("the source that opened took no request", &|| sent(port, "beside"));
        eventually("the record of the source that opened was not delivered", &|| {
            arrived("beside")
        });
        eventually("the source that cannot open did not say why", &|| {
            errors()[0]
                .as_ref()
                .is_some_and(|e| e.contains(&taken_port.to_string()))
        });
        assert_eq!(errors()[1], None);

        drop(taken);
        eventually("the source was not opened once its port was free", &|| {
            sent(taken_port, "after")
        });
        eventually("the record of the source opened late was not delivered", &|| {
            arrived("after")
        });
        eventually("the source that opened still says it cannot", &|| errors()[0].is_none());
        stop_deployment(deployment);
    }

    /// A source that nothing sends to, so that stopping the deployment does not wait for a delivery.
    fn idle_source() -> String {
        format!(
            r#"{{"id":"m","type":"socketReceiver","framing":"syslog","port":{},"allowFrom":["127.0.0.1"]}}"#,
            free_loopback().port()
        )
    }

    /// A destination that cannot be built leaves the rest of its deployment running, and is reported down with nothing
    /// sent to it.
    #[test]
    fn a_destination_that_cannot_be_built_is_reported_while_the_others_run() {
        install_crypto_provider();
        let port = free_loopback().port();
        let (es, delivered) = elasticsearch();
        let mut spec = unanswered(
            "destination-cannot-be-built",
            &format!(
                r#"[{{"id":"in","type":"httpReceiver","port":{port},"tokens":{{"t":{{"secret":"t","version":1}}}}}},
                    {}]"#,
                idle_source()
            ),
            r#"[{"id":"r","source":"in","pipeline":"p","deliver":[{"to":["d"]}]},
                {"id":"r2","source":"m","pipeline":"p","deliver":[{"to":["broken"]}]}]"#,
        );
        write(
            &spec.repo_dir,
            "groups/west/destinations.json",
            &format!(
                r#"[{{"id":"d","type":"elasticsearch","url":"{es}","defaultIndex":"i","compression":"none"}},
                    {{"id":"broken","type":"http","url":"{es}","credentials":{{"X-Key":{{"secret":"split","version":1}}}}}}]"#
            ),
        );
        spec.commit = commit(&spec.repo_dir, "a destination whose credential holds a line break");
        let mut runtime = child::Runtime::default();
        runtime.secrets.set_stored([
            ("t".to_string(), 1, "T".to_string()),
            ("split".to_string(), 1, "a\nb".to_string()),
        ]);

        let deployment = start_deployment(&spec, &runtime)
            .unwrap_or_else(|e| panic!("a destination that cannot be built refused the deployment: {e}"));

        eventually("the source did not open", &|| {
            ureq::post(format!("http://127.0.0.1:{port}/"))
                .header("Authorization", "Bearer T")
                .send("beside")
                .is_ok()
        });
        eventually(
            "the record for the destination that was built was not delivered",
            &|| delivered.lock().iter().any(|body| body.contains("beside")),
        );
        eventually("the destination that cannot be built was not reported down", &|| {
            (deployment.registry.snapshot().iter()).any(|s| {
                s.key.name == "smeltr_destination_healthy"
                    && matches!(s.value, crate::metrics::MetricValue::Gauge(v) if v == 0.0)
            })
        });
        stop_deployment(deployment);
    }

    /// A destination that is slow to open does not hold up the start: a Kafka destination waits five seconds for a broker
    /// that does not answer.
    #[test]
    fn a_destination_slow_to_open_does_not_hold_up_the_start() {
        let spec = unanswered(
            "destination-slow-to-open",
            &format!("[{}]", idle_source()),
            r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#,
        );
        let began = Instant::now();
        let deployment = start_deployment(&spec, &child::Runtime::default()).unwrap();
        let took = began.elapsed();
        stop_deployment(deployment);
        assert!(took < Duration::from_secs(4), "the start took {took:?}");
    }

    /// Table maintenance has its reserve whatever the destinations hold, and a bank of its own when a destination
    /// maintains its table. Its memory part is what is set aside for it, and what a run holds is reported.
    #[test]
    fn a_deployment_that_writes_a_delta_table_reports_the_memory_maintenance_has_and_holds() {
        for maintained in [true, false] {
            let mut spec = unanswered(
                &format!("maintenance-memory-{maintained}"),
                &format!("[{}]", idle_source()),
                r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#,
            );
            write(
                &spec.repo_dir,
                "groups/west/destinations.json",
                &format!(r#"[{{"id":"d","type":"delta","location":"s3://lake/t","maintainTable":{maintained}}}]"#),
            );
            spec.commit = commit(&spec.repo_dir, "a table to checkpoint");
            let deployment = start_deployment(&spec, &child::Runtime::default()).unwrap();
            let gauge = |name: &str, part: Option<&str>| {
                (deployment.registry.snapshot().iter())
                    .find(|s| {
                        s.key.name == name
                            && part.is_none_or(|part| s.key.labels.iter().any(|(k, v)| *k == "part" && v == part))
                    })
                    .map(|s| match s.value {
                        crate::metrics::MetricValue::Gauge(v) => v,
                        ref other => panic!("{name} is {other:?}"),
                    })
            };

            let maintenance = &deployment.maintenance;
            assert_eq!(maintenance.reserve(), memory::CHECKPOINT_RESERVE);
            let reserve = memory::CHECKPOINT_RESERVE as f64;
            let part = |part| gauge("smeltr_memory_part_bytes", Some(part)).unwrap();
            let shared = part("table maintenance") - reserve;
            let destinations = part("destination shared memory");
            if maintained {
                assert_eq!(maintenance.largest() as f64, reserve + shared);
                assert!(
                    (destinations * 3.0 - shared * 2.0).abs() <= 6.0,
                    "2 to 3 by default, not {destinations} and {shared}"
                );
            } else {
                assert_eq!(shared, 0.0);
                assert_eq!(maintenance.largest() as f64, reserve + destinations);
            }

            let queue = deployment.banks.0.open(0);
            let _queued = queue.try_take(destinations as usize).unwrap().expect("room to borrow");
            let _held = maintenance.try_take(memory::CHECKPOINT_RESERVE).unwrap().unwrap();
            deployment.note_banks();
            assert_eq!(gauge("smeltr_table_maintenance_memory_bytes", None), Some(reserve));
            stop_deployment(deployment);
        }
    }

    /// Deploys `spec` and stops it. Returns its gauges, each by its name and its memory part.
    fn deployed_gauges(spec: &child::StartSpec) -> impl Fn(&str, Option<&str>) -> Option<f64> {
        let deployment = start_deployment(spec, &child::Runtime::default()).unwrap();
        deployment.note_banks();
        let samples = deployment.registry.snapshot();
        stop_deployment(deployment);
        move |name, part| {
            (samples.iter())
                .find(|s| {
                    s.key.name == name
                        && part.is_none_or(|part| s.key.labels.iter().any(|(k, v)| *k == "part" && v == part))
                })
                .map(|s| match s.value {
                    crate::metrics::MetricValue::Gauge(v) => v,
                    ref other => panic!("{name} is {other:?}"),
                })
        }
    }

    /// What a deployment's regex tables may use, and what they use now, are counted with its other regexes.
    #[test]
    fn a_deployment_reports_the_memory_its_regex_tables_have_and_hold() {
        let route = r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#;
        let mut spec = unanswered("regex-memory", &format!("[{}]", idle_source()), route);
        let deploy = |spec: &child::StartSpec| {
            let gauge = deployed_gauges(spec);
            (
                gauge("smeltr_memory_part_bytes", Some("regexes")).unwrap(),
                gauge("smeltr_regex_memory_bytes", None).unwrap(),
            )
        };

        write(
            &spec.repo_dir,
            "groups/west/lookup-tables.json",
            r#"[{"id":"owners","type":"inline","headers":["pattern","owner"],"fields":[{"name":"owner","type":"str"}],"rows":[["^\\w+ web",  "a"],["^\\w+ db","b"]]}]"#,
        );
        let mut look_up = |kind: &str| {
            let step = serde_json::json!({"id": "l", "type": "lookup", "input": "_raw", "table": "owners",
                "keyColumn": "pattern", "matchKind": kind, "outputs": ["owner"]});
            let pipeline = serde_json::json!({"id": "p", "name": "p", "steps": [step]});
            write(&spec.repo_dir, "groups/west/pipelines/p.json", &pipeline.to_string());
            spec.commit = commit(&spec.repo_dir, kind);
            deploy(&spec)
        };
        let (_, none) = look_up("exact");
        let (most, compiled) = look_up("regex");
        assert!(
            compiled > none,
            "the compiled patterns are held before anything is matched"
        );
        assert!(most > compiled, "{most} leaves its caches room");

        write(
            &spec.repo_dir,
            "groups/west/pipelines/p.json",
            r#"{"id":"p","name":"p","steps":[{"id":"c","type":"code","body":"Object.assign($, json(_raw)) names: array<str> = $.names; t: str = \"\"; for (let n of names) { let r = {}; Object.assign(r, lookup(\"owners\", n, {match: \"regex\", column: \"pattern\", fields: {owner: \"owner\"}})); t = t + (r.owner ?? \"-\"); }"}]}"#,
        );
        spec.commit = commit(&spec.repo_dir, "a regex table looked up in a loop");
        let (most, compiled) = deploy(&spec);
        assert!(most > compiled, "a lookup in a loop has a table too");
    }

    /// What the transform threads' caches use counts in the memory the regexes use now, whatever step filled them.
    #[test]
    fn a_deployment_reports_the_caches_its_transform_threads_fill() {
        let port = free_loopback().port();
        let source = format!(
            r#"{{"id":"m","type":"socketReceiver","framing":"syslog","transport":"udp","port":{port},"allowFrom":["127.0.0.1"]}}"#
        );
        let route = r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#;
        let mut spec = unanswered("regex-caches", &format!("[{source}]"), route);
        let step = serde_json::json!({"id": "c", "type": "code", "body": r"x = test(_raw, /\w+ user\d+ .*from/);"});
        let pipeline = serde_json::json!({"id": "p", "name": "p", "steps": [step]});
        write(&spec.repo_dir, "groups/west/pipelines/p.json", &pipeline.to_string());
        spec.commit = commit(&spec.repo_dir, "a regex");

        let deployment = start_deployment(&spec, &child::Runtime::default()).unwrap();
        let compiled = deployment.regex.held();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        eventually("no cache was counted", &|| {
            // A datagram sent before the source is open is lost.
            let _ = sender.send_to(
                b"<34>Oct 11 22:14:15 web login of user7 from 10.0.0.1",
                ("127.0.0.1", port),
            );
            deployment.regex.held() > compiled
        });
        stop_deployment(deployment);
    }

    /// Memory is set aside for every regex a pipeline runs, whatever runs it, and for each thread's caches.
    #[test]
    fn a_deployment_sets_aside_memory_for_its_regexes() {
        let route = r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#;
        let mut spec = unanswered("regex-pipelines", &format!("[{}]", idle_source()), route);
        let rows: Vec<_> = (0..20_000)
            .map(|i| [format!("host-{i}"), format!("owner {i}")])
            .collect();
        let table = serde_json::json!([{"id": "owners", "type": "inline", "headers": ["host", "owner"],
            "fields": [{"name": "owner", "type": "str"}], "rows": rows}]);
        write(&spec.repo_dir, "groups/west/lookup-tables.json", &table.to_string());
        let mut deploy = |body: &str| {
            let step = serde_json::json!({"id": "c", "type": "code", "body": body});
            let pipeline = serde_json::json!({"id": "p", "name": "p", "steps": [step]});
            write(&spec.repo_dir, "groups/west/pipelines/p.json", &pipeline.to_string());
            spec.commit = commit(&spec.repo_dir, body);
            deployed_gauges(&spec)("smeltr_memory_part_bytes", Some("regexes")).unwrap()
        };
        const MIB: f64 = 1024.0 * 1024.0;
        let none = deploy(r#"Object.assign($, lookup("owners", _raw, {column: "host", fields: {owner: "owner"}}));"#);
        assert!(
            none < 5.0 * MIB,
            "a pipeline with a large table and no regex uses {none} bytes"
        );
        for (body, least) in [
            (r#"x = replaceAll(_raw, /[\w-]{1,100}@[\w.]{1,100}/, "x");"#, 10.0 * MIB),
            (r#"x = grok(_raw, ["%{COMBINEDAPACHELOG}"]);"#, none + MIB / 8.0),
            ("x = parseUserAgent(_raw).name;", 90.0 * MIB),
        ] {
            let bytes = deploy(body);
            assert!(bytes > least, "{body} sets aside {bytes} bytes");
            // The Size a worker page says that `parseUserAgent` needs 64 MiB, plus 32 MiB per transform thread.
            assert!(bytes < 100.0 * MIB, "{body} sets aside {bytes} bytes");
        }
    }

    /// A source that still has records to hand over, one to a batch.
    struct Holding(usize);

    impl crate::io::Source for Holding {
        fn poll_batch(
            &mut self,
            _: crate::io::BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<crate::io::SourceRecord>, crate::io::IoError> {
            let holds = self.stop_taking();
            self.0 = self.0.saturating_sub(1);
            Ok(Vec::from_iter(
                holds.then(|| crate::io::SourceRecord::of_topic(b"held", "held", 0, 0)),
            ))
        }

        fn commit(&mut self, _: &[crate::io::BatchId]) -> Result<(), crate::io::IoError> {
            Ok(())
        }

        fn stop_taking(&mut self) -> bool {
            self.0 > 0
        }
    }

    /// Stops a reader whose source has `held` records, and starts taking its batches `after` the stop, from a queue with
    /// room for `room` batches. Returns how many batches arrived and how long the stop took.
    fn stopped(held: usize, room: usize, after: Duration) -> (usize, Duration) {
        use crate::runtime::handoff::{Report, Taken, reports};
        let Ok(topology) = crate::topology::compile_topology(&[], &[]) else {
            panic!("an empty topology compiles");
        };
        let ready = Arc::new(crate::runtime::handoff::Ready::new());
        let id = crate::core::id::SourceId::new(0);
        let of = crate::runtime::LaneSource {
            id,
            name: None,
            source: Box::new(Holding(held)),
            captures: None,
            writers: None,
        };
        let batch_bytes = crate::io::SourceRecord::of_topic(b"held", "held", 0, 0).size();
        let depth = crate::runtime::Depth {
            lane: room,
            batch_bytes,
            ack: 1 << 20,
        };
        let metrics = MetricsHandle::new(Arc::new(Metrics::new()), "reader-0");
        let (reader, lane, _) = crate::runtime::lane(&topology, of, ready.clone(), depth, metrics);
        // Stands in for the transform pool: it reports each batch finished as it takes it.
        let (finished, acks) = reports(id, ready.lane());
        let stop = Arc::new(Stop::default());
        let began = Instant::now();
        stop.raise(began + DRAIN_TIMEOUT);
        let reading = std::thread::spawn({
            let lane = lane.clone();
            move || run_reader_loop(reader, lane, acks, stop, Arc::default(), batch_bytes)
        });
        std::thread::sleep(after);
        let mut arrived = 0;
        while !reading.is_finished() {
            if let Taken::Batch(taken) = lane.batches.pop(Duration::from_millis(1)) {
                arrived += 1;
                finished.send(Report::Finished { batch: taken.batch });
            }
        }
        reading.join().unwrap();
        (arrived, began.elapsed())
    }

    /// A stop hands over what a source has as fast as transform takes it.
    #[test]
    fn a_stop_does_not_rest_between_the_batches_a_source_still_holds() {
        const BATCHES: usize = 2_000;
        let (arrived, took) = stopped(BATCHES, 100, Duration::ZERO);
        assert_eq!(arrived, BATCHES);
        assert!(took < Duration::from_secs(10), "the stop took {took:?}");
    }

    /// The last batch a source hands over reaches transform even if the queue was full at the poll that returned it.
    #[test]
    fn a_stop_hands_over_a_last_batch_the_queue_refused() {
        let (arrived, took) = stopped(2, 1, TICK_TIMEOUT * 2);
        assert_eq!(arrived, 2);
        assert!(took < DRAIN_TIMEOUT / 2, "the stop took {took:?}");
    }

    /// A thread waiting to try again stops at once, so a source that cannot open does not hold up the next deployment.
    #[test]
    fn a_stop_ends_the_wait_before_a_retry() {
        let stop = Arc::new(Stop::default());
        let waiting = std::thread::spawn({
            let stop = stop.clone();
            move || {
                let began = Instant::now();
                stop.wait(Duration::from_secs(60));
                began.elapsed()
            }
        });
        stop.raise(Instant::now());
        assert!(waiting.join().unwrap() < Duration::from_secs(30));
    }

    /// An Elasticsearch that takes every document, at the URL returned, and the bodies of the requests it was sent.
    fn elasticsearch() -> (String, Arc<Mutex<Vec<String>>>) {
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let taken = bodies.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let router = axum::Router::new().fallback(move |body: String| async move {
                let items = vec![serde_json::json!({"create": {"status": 201}}); body.lines().count() / 2];
                taken.lock().push(body);
                axum::Json(serde_json::json!({"errors": false, "items": items}))
            });
            (tokio::runtime::Runtime::new().unwrap()).block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, router).await.unwrap();
            });
        });
        (url, bodies)
    }

    /// A destination that never answers holds the stop for the readers' drain and no longer: the pool behind them
    /// has nothing left to wait for, since what lands after the readers have gone is committed by nobody.
    #[test]
    fn a_destination_that_never_answers_holds_the_stop_for_one_drain() {
        let deployment = started_unanswered(
            "unreachable-destination",
            r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"to":["d"]}]}]"#,
        );

        let stopping = Instant::now();
        stop_deployment(deployment);
        let took = stopping.elapsed();
        assert!(
            took < DRAIN_TIMEOUT + Duration::from_secs(5),
            "the stop took {took:?}, more than one drain"
        );
    }

    /// A refusal of a destination's credentials names those of that destination alone, and a destination that names
    /// none gets an empty string.
    #[test]
    fn a_destination_signs_in_with_the_secrets_it_names() {
        let json = crate::config_file::test_fixtures::example_json().replacen(
            r#""defaultTopic": "logs-out""#,
            r#""defaultTopic": "logs-out", "credentials": {"sasl.password": {"secret": "kafka-pw", "version": 2}}"#,
            1,
        );
        let system = crate::config_file::load_str(&json).unwrap();
        let named = |name: &str| {
            let d = (system.topology.destinations.iter()).find(|d| d.name == name).unwrap();
            signs_in(&system, d)
        };
        assert_eq!(named("kafka-out"), r#"the stored secret "kafka-pw" at version 2"#);
        assert_eq!(named("kafka-dlq"), "");
    }

    /// Each part of a deployment sized to the worker's memory reports the most it may hold, named for what it is and,
    /// when it is one source's or destination's, for whose.
    #[test]
    fn a_fitted_deployment_reports_each_memory_part_by_what_it_is_and_whose() {
        let dir = repo("memory-parts");
        let port = free_loopback().port();
        let head = receiver_into_elasticsearch(&dir, port);
        let spec = child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: head,
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 1024 * 1024 * 1024,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
        };
        let mut runtime = child::Runtime::default();
        runtime.secrets.set_stored([("t".to_string(), 1, "T".to_string())]);
        let registry = runtime.registry.clone();
        let deployment = start_deployment(&spec, &runtime).unwrap();

        let parts = |samples: Vec<crate::metrics::MetricSample>| {
            let mut parts: Vec<Vec<(&'static str, String)>> = samples
                .into_iter()
                .filter(|s| s.key.name == "smeltr_memory_part_bytes")
                .map(|s| {
                    assert!(
                        matches!(s.value, crate::metrics::MetricValue::Gauge(g) if g > 0.0),
                        "{s:?}"
                    );
                    let mut labels = s.key.labels;
                    labels.sort();
                    labels
                })
                .collect();
            parts.sort();
            parts
        };
        let label = |pairs: &[(&'static str, &str)]| {
            let mut labels: Vec<(&'static str, String)> = pairs.iter().map(|(k, v)| (*k, v.to_string())).collect();
            labels.push(("thread", DEPLOY_LABEL.to_string()));
            labels.sort();
            labels
        };
        // By position, as every sample labels its subject until the heartbeat resolves it to the author's name.
        let (source, destination) = ("0", "0");
        let mut expected = vec![
            label(&[("part", "supervisor")]),
            label(&[("part", "runtime")]),
            label(&[("part", "captures")]),
            label(&[("part", "reserve"), ("source", source)]),
            label(&[("part", "lanes")]),
            label(&[("part", "reserve"), ("destination", destination)]),
            label(&[("part", "senders"), ("destination", destination)]),
            label(&[("part", "destination shared memory")]),
            label(&[("part", "source shared memory")]),
            label(&[("part", "regexes")]),
            label(&[("part", "columnar")]),
        ];
        expected.sort();
        assert_eq!(parts(registry.snapshot()), expected);

        // Recorded once, at deploy, and still on the heartbeat's read after the last one was sent.
        let sent = registry.peek_delta(crate::metrics::SUBSCRIBER_HEARTBEAT);
        registry.commit_delta(crate::metrics::SUBSCRIBER_HEARTBEAT, &sent);
        assert_eq!(
            parts(registry.peek_delta(crate::metrics::SUBSCRIBER_HEARTBEAT)),
            expected
        );
        stop_deployment(deployment);
    }

    /// A runtime handed a commit that does not load starts nothing and says why.
    #[test]
    fn a_commit_that_does_not_load_is_refused_rather_than_started() {
        let dir = repo("no-compile");
        let runtime = child::Runtime::default();

        // An empty bundle deploys: no sources, no destinations, and so no threads.
        let good = head_of(&dir);
        let spec = |commit: &str| child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: commit.to_string(),
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 4 << 30,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
        };
        let Ok(deployment) = start_deployment(&spec(&good), &runtime) else {
            panic!("an empty bundle runs")
        };
        stop_deployment(deployment);

        write(
            &dir,
            "groups/west/pipelines/p.json",
            r#"{"id":"p","steps":[{"type":"nonsense"}]}"#,
        );
        let bad = commit(&dir, "a pipeline that does not load");
        let Err(refused) = start_deployment(&spec(&bad), &runtime) else {
            panic!("a commit that does not load cannot start")
        };
        assert!(refused.contains("does not load"), "unexpected refusal: {refused}");
    }

    /// Anything wrong with one source or destination keeps only it from opening, and the deployment still starts: a
    /// setting a save would refuse, a pipeline's error for the source feeding it, a certificate this worker lacks for
    /// the source serving it, and a credential it lacks for the destination signing in with it.
    #[test]
    fn what_is_wrong_with_a_source_or_a_destination_keeps_only_it_from_opening() {
        let dir = repo("one-part-broken");
        write(
            &dir,
            "groups/west/sources.json",
            r#"[{"id":"unset","type":"kafka","brokers":"","topics":["t"],"groupId":"g"},
                {"id":"broken","type":"metrics","bucketSeconds":1},
                {"id":"receiver","type":"socketReceiver","framing":"syslog","port":1514,"allowFrom":["10.0.0.0/8"],"certificate":"rx"},
                {"id":"works","type":"metrics","bucketSeconds":1}]"#,
        );
        write(
            &dir,
            "groups/west/destinations.json",
            r#"[{"id":"d","type":"http","url":"http://127.0.0.1:9",
                 "credentials":{"X-Key":{"secret":"pw","version":3}}}]"#,
        );
        write(
            &dir,
            "groups/west/pipelines/bad.json",
            r#"{"id":"bad","name":"Bad","steps":[{"id":"s","type":"code","body":"x = nope;"}]}"#,
        );
        write(
            &dir,
            "groups/west/pipelines/good.json",
            r#"{"id":"good","name":"Good","steps":[]}"#,
        );
        write(
            &dir,
            "groups/west/routes.json",
            r#"[{"id":"r1","source":"broken","pipeline":"bad","deliver":[{"to":["d"]}]},
                {"id":"r2","source":"works","pipeline":"good"},
                {"id":"r3","source":"receiver","pipeline":"good","deliver":[{"to":["d"]}]}]"#,
        );
        let head = commit(&dir, "a source, a pipeline and a destination that cannot run");
        let spec = child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: head,
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 4 << 30,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
        };
        let runtime = child::Runtime::default();
        let deployment = start_deployment(&spec, &runtime).unwrap_or_else(|e| panic!("{e}"));

        let errors = || -> Vec<Option<String>> {
            (deployment.readers.iter())
                .map(|r| {
                    let error = r.report.lock().connection_error.clone()?;
                    match error.value {
                        heartbeat::MetricValueDto::Text(why) => Some(why.to_string()),
                        _ => None,
                    }
                })
                .collect()
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        // No record reaches the destination, so only its opening can mark it down.
        let destination_down = || {
            (runtime.registry.snapshot().iter()).any(|s| {
                s.key.name == "smeltr_destination_healthy"
                    && matches!(s.value, crate::metrics::MetricValue::Gauge(v) if v == 0.0)
            })
        };
        while (errors().iter().flatten().count() < 3 || !destination_down()) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let (errors, destination_down) = (errors(), destination_down());
        stop_deployment(deployment);
        assert!(destination_down, "the destination lacks its credential");
        let [Some(unset), Some(broken), Some(receiver), None] = &errors[..] else {
            panic!("only the three that cannot open report an error: {errors:?}")
        };
        assert!(
            unset.contains("source \"unset\"") && unset.contains("brokers"),
            "{unset}"
        );
        assert!(
            broken.contains("pipeline Bad, step s") && broken.contains("nope"),
            "{broken}"
        );
        assert!(receiver.contains("certificate \"rx\""), "{receiver}");
    }
}
