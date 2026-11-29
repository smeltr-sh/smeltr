//! Running the deployed bundle.

use super::{capture, child, held, memory};
use crate::config_file::LoadedSystem;
use crate::core::buffer::MemoryBudget;
use crate::core::id::SourceId;
use crate::heartbeat::{self, PartitionRef};
use crate::memory_bank::MemoryBank;
use crate::metrics::{Metrics, MetricsHandle};
use crate::runtime::egress::Egress;
use crate::runtime::handoff::{Acks, BlockCause, Ready};
use crate::runtime::{DestinationTarget, Lane, Reader, Transform};
use crate::sync::Mutex;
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
/// rest is left to what runs beside it: a leader in the same process, or the host's own.
const MACHINE_SHARE: f64 = 0.9;

/// The bytes a worker sizes its deployments to: `worker.runtime.memory` when set, else [`MACHINE_SHARE`] of its
/// container's memory limit or, with none, of the host's memory. `None` only where neither could be read.
pub fn memory_to_fit() -> Option<usize> {
    crate::startup_config::worker_memory_bytes()
        .or_else(|| crate::resources::memory_limit_bytes().map(|limit| (limit as f64 * MACHINE_SHARE) as usize))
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
struct Stop(std::sync::OnceLock<Instant>);

impl Stop {
    fn raise(&self, drain_by: Instant) {
        let _ = self.0.set(drain_by);
    }

    /// `None` until raised.
    fn drain_by(&self) -> Option<Instant> {
        self.0.get().copied()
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
    /// The banks sized to the worker's memory, the destination queues' and the sources', and where what they have
    /// lent is reported ([`Deployment::note_banks`]).
    banks: (Option<Arc<MemoryBank>>, Option<Arc<MemoryBank>>),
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

    /// Reports what each bank has lent and what the process's allocations hold, for the runtime's report loop to call
    /// each pass. A bank lent to its capacity is what limits the pace, not a destination or a sender.
    pub(crate) fn note_banks(&self) {
        let ((destinations, sources), registry) = (&self.banks, &self.registry);
        if let Some(bank) = destinations {
            registry_gauge(registry, "smeltr_destination_shared_memory_bytes", bank.lent() as f64);
        }
        if let Some(bank) = sources {
            registry_gauge(registry, "smeltr_source_shared_memory_bytes", bank.lent() as f64);
        }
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
                std::thread::sleep(backoff.min(TICK_RETRY_MAX));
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
        handing = handing && reader.source.stop_taking();
        if handing {
            let _ = reader.step(&lane.batches, &acks, TICK_MAX_ROWS, batch_bytes, TICK_TIMEOUT);
        }
        reader.apply(acks.drain());
        if reader.retire_and_commit().is_err() {
            break;
        }
        if !handing && reader.commits.is_empty() {
            break;
        }
        // A source blocked by a route or a refusal commits nothing more until a new config or the destination takes the
        // rows, so waiting out the drain would only delay the deployment. What is left is read again.
        if matches!(reader.block_cause, Some(BlockCause::Held | BlockCause::Refused)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if !reader.commits.is_empty() {
        tracing::info!(name: "drain_incomplete", target: "pipelines", subject = %reader.source_id, "a source stopped with some in-flight batches uncommitted, so they are read again by the next deployment");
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
                std::thread::sleep(backoff.min(TICK_RETRY_MAX));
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

/// How far ahead of the pool one reader may run: `lane` batches of at most `batch_bytes` each for the transform
/// threads that could be working on it, and `ack` bytes more for the acknowledgment round trip.
struct Depth {
    lane: usize,
    batch_bytes: usize,
    ack: usize,
}

/// Bytes a reader may have outstanding for the acknowledgment round trip: the largest queue among its destinations,
/// as `queue_budget` gives it, so every queue binds before the reader does. The queues are the designed backpressure,
/// each on its own. A destination that acknowledges only when its buffer fills or its interval ends needs its whole
/// queue outstanding to fill it. Bytes, not batches: a source's batches are as small as what arrives within one poll, and such a
/// destination holds many of them.
///
/// Only the destinations the routes deliver to count. The reader also waits on the DLQs, but they carry what the flow
/// refuses, a trickle, so their queues are never the ones that bind, and a DLQ sized small for that trickle would
/// hold every reader to its size. A destination that is both a delivery target and a DLQ counts. No destination is
/// 0, and the reader's batch floor (`runtime::MAX_IN_FLIGHT`) alone binds.
pub(crate) fn reader_depth(
    topology: &crate::topology::CompiledTopology,
    destinations: &[crate::io::settings::DestinationConfig],
    source: SourceId,
    queue_budget: impl Fn(&crate::io::settings::DestinationConfig) -> usize,
) -> usize {
    let delivered_to = topology.delivery_destinations_from(source);
    destinations
        .iter()
        .filter(|d| delivered_to.contains(&d.id))
        .map(queue_budget)
        .max()
        .unwrap_or(0)
}

/// What every thread of one deployment shares: where metrics land, the gate the pool waits on, the refusals a
/// destination's most recent wording is kept in, and the captures taking its records.
struct Shared {
    registry: Arc<Metrics>,
    ready: Arc<Ready>,
    refusals: Arc<crate::runtime::refusals::RefusalRing>,
    captures: Arc<capture::session::Captures>,
    subjects: Arc<crate::metrics::Subjects>,
    held: Arc<held::Held>,
    /// What the deployment's sources borrow from above their reserves (`memory::fit`).
    sources: Arc<MemoryBank>,
    /// The Kafka clients the deployment's Kafka sources share: one for each client configuration.
    kafka: Arc<crate::io::kafka::Clients>,
}

/// A reader thread for `config`, and the lane the pool takes its batches from. A single-worker source is read
/// through a [`held::HeldSource`] on the same thread and lane, so it is opened only while the leader holds it here.
fn spawn_reader(
    topology: &crate::topology::CompiledTopology,
    config: &crate::io::settings::SourceConfig,
    shared: &Shared,
    depth: Depth,
    secrets: &crate::io::secrets::HeldSecrets,
) -> Result<(ReaderHandle, Arc<Lane>), String> {
    let (source_id, source_name, kind) = (config.id, config.name.as_str(), &config.kind);
    let mut source: Box<dyn crate::io::Source> = match kind.single_worker() {
        Some(place) => {
            let key = heartbeat::SourceKey {
                source: source_name.to_string(),
                place,
            };
            let (config, registry, subjects, secrets, sources) = (
                config.clone(),
                shared.registry.clone(),
                shared.subjects.clone(),
                secrets.clone(),
                shared.sources.clone(),
            );
            Box::new(shared.held.source(
                key,
                Box::new(move || crate::io::build_source(&config, &registry, &subjects, &secrets, &sources)),
            ))
        }
        None => match kind {
            crate::io::settings::SourceKind::Kafka(kafka) => Box::new(
                crate::io::kafka::KafkaSource::open(kafka, config.tls.as_ref(), secrets, &shared.kafka)
                    .map_err(|e| e.to_string())?,
            ),
            _ => crate::io::build_source(config, &shared.registry, &shared.subjects, secrets, &shared.sources)
                .map_err(|e| e.to_string())?,
        },
    };
    source.tap_raw(shared.captures.raw_tap(source_name));
    let destinations: Vec<crate::core::id::DestId> =
        topology.destinations_reachable_from(source_id).into_iter().collect();

    let stops_last = matches!(kind, crate::io::settings::SourceKind::Metrics(_));
    let stop = Arc::new(Stop::default());
    let thread_id = format!("reader-{source_id}");
    let report = Arc::new(Mutex::new(child::ReaderReport {
        thread_id: thread_id.clone(),
        ..Default::default()
    }));

    let (reports, acks) = crate::runtime::handoff::reports();
    let lane = Arc::new(Lane::new(
        source_id,
        Some(source_name.to_string()),
        topology.meta_for(source_id),
        crate::runtime::handoff::Handoff::watched(shared.ready.clone(), depth.lane * depth.batch_bytes),
        destinations.clone(),
        reports,
    ));
    let reader = Reader::new(
        source_id,
        source,
        destinations,
        depth.lane + crate::runtime::MAX_IN_FLIGHT,
        MetricsHandle::new(shared.registry.clone(), &thread_id),
    )
    .named(source_name)
    .with_byte_budget(depth.lane * depth.batch_bytes + depth.ack)
    .with_refusals(shared.refusals.clone())
    .with_headers({
        let read = topology.reads(source_id, "__source.headers");
        let (captures, name) = (shared.captures.clone(), source_name.to_string());
        move || read || captures.watching(&name)
    });
    let handle = crate::sync::spawn(format!("smeltr-{thread_id}"), {
        let (lane, stop, report) = (lane.clone(), stop.clone(), report.clone());
        let batch_bytes = depth.batch_bytes;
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

/// Start every destination, then one reader per source, then the transform pool: `thread_limit` threads draining
/// every reader's lane.
///
/// A deployment starts whole or not at all. A missing destination would have its rows masked off and committed past
/// uncounted; a source whose reader failed to open would be silently unread.
///
/// `topology` arrives compiled because compiling is the one failure the caller must find before it tears the running
/// deployment down -- see [`redeploy`]. It is read-only afterward, and every thread in the pool runs the same plans.
pub(crate) fn deploy(
    system: &LoadedSystem,
    topology: Arc<crate::topology::CompiledTopology>,
    thread_limit: usize,
    heartbeat_interval: Duration,
    fitted: Option<memory::Fit>,
    runtime: &child::Runtime,
) -> Result<Deployment, String> {
    let child::Runtime {
        captures,
        secrets,
        registry,
        held,
        sender_fields,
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
    // The destinations sized to the worker's memory share a bank, which holds their reserves, one batch each, and lends
    // the rest (`memory::fit`).
    let fitted_ids = &system.topology.fitted.destinations;
    let egress_reserves: usize = fitted.map_or(0, |f| {
        system
            .topology
            .destinations
            .iter()
            .filter(|d| wanted.contains(&d.id) && fitted_ids.contains(&d.id))
            .map(|d| f.batch_bytes * memory::reserve_batches(&d.kind))
            .sum()
    });
    let egress_bank = fitted.map(|f| MemoryBank::new(egress_reserves.saturating_add(f.egress)));
    // The sources share a bank of their own, which holds their reserves and lends the rest.
    let reserves: usize = system
        .topology
        .sources
        .iter()
        .filter_map(|s| memory::source_reserve(&s.kind))
        .sum();
    let source_bank = fitted.map(|f| MemoryBank::new(reserves.saturating_add(f.sources)));
    // A destination sized to the worker's memory may borrow up to the whole egress bank, so the bank is the most it may hold
    // and what a reader may have outstanding toward it; its pacing holds it to what its throughput asks.
    let fitted_destinations = fitted.map(|_| &system.topology.fitted.destinations);
    let queue_budget = |d: &crate::io::settings::DestinationConfig| match (fitted, fitted_destinations) {
        (Some(f), Some(fitted)) if fitted.contains(&d.id) => f.egress.max(f.batch_bytes),
        _ => d.queue_bytes(),
    };
    let batch_bytes = fitted.map_or(TICK_MAX_BYTES, |f| f.batch_bytes);
    let borrows = |d: &crate::io::settings::DestinationConfig| {
        egress_bank
            .as_ref()
            .filter(|_| system.topology.fitted.destinations.contains(&d.id))
    };
    for d in system.topology.destinations.iter().filter(|d| wanted.contains(&d.id)) {
        let handle = MetricsHandle::new(registry.clone(), format!("egress-{}", d.id));
        // A paced Kafka producer is sized at build for the most its queue may hold, since librdkafka fixes its
        // queue's bound then; the egress queue holds it to the target from the first send.
        //
        // A paced HTTP destination is built with as many senders as its target could use, each spawned when every
        // one it has is busy and taken from its queue's account.
        let built = match &d.kind {
            crate::io::settings::DestinationKind::Kafka(_) if borrows(d).is_some() => {
                std::borrow::Cow::Owned(crate::io::settings::DestinationConfig {
                    buffer_bytes: queue_budget(d).saturating_mul(2),
                    ..d.clone()
                })
            }
            _ if borrows(d).is_some() && memory::senders_bytes(d) > 0 => {
                std::borrow::Cow::Owned(crate::io::settings::DestinationConfig {
                    buffer_bytes: queue_budget(d).max(d.buffer_bytes),
                    ..d.clone()
                })
            }
            _ => std::borrow::Cow::Borrowed(d),
        };
        let client = crate::io::build_destination(&built, handle.clone(), secrets, topology.records.get(&d.id))
            .map_err(|e| format!("destination {:?} could not be built: {e}", d.name))?;
        let stage = Egress::start(d.id, &d.name, client, d.stall_after, queue_budget(d), handle)
            .with_pool(ready.clone())
            .with_captures(captures.clone());
        let stage = match borrows(d) {
            Some(bank) => {
                let charge = memory::queue_charge(&d.kind);
                let stage = stage
                    .borrowing(bank.open(batch_bytes * charge), charge)
                    .charging_senders(memory::SENDER_BYTES);
                match memory::producer_batches(&d.kind) {
                    0 => stage,
                    batches => stage.lending(bank.open(batch_bytes * batches)),
                }
            }
            None => stage,
        };
        // Every destination but one that writes files is paced: up to its share of the egress bank when sized to the
        // worker's memory, else up to the buffer it states or its kind's default. A file destination acknowledges a
        // batch only once its file commits, at most of its buffer, so what it holds is the file it is building, not
        // what is on the wire.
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
    let shared = Shared {
        ready: ready.clone(),
        registry: registry.clone(),
        refusals: refusals.clone(),
        captures: captures.clone(),
        subjects: subjects.clone(),
        held: held.clone(),
        // Unfitted, the sources share one inbox above their reserves: a stream receiver's connection holds more than
        // its reserve while it frames.
        sources: source_bank
            .clone()
            .unwrap_or_else(|| MemoryBank::new(reserves + crate::io::receiver::INBOX_BYTES)),
        kafka: Arc::default(),
    };
    let depth = lane_depth(thread_limit, system.topology.sources.len());
    let mut readers = Vec::new();
    let mut lanes = Vec::new();
    for source_cfg in &system.topology.sources {
        match spawn_reader(
            &topology,
            source_cfg,
            &shared,
            Depth {
                lane: depth,
                batch_bytes,
                ack: reader_depth(&topology, &system.topology.destinations, source_cfg.id, queue_budget),
            },
            secrets,
        ) {
            Ok((handle, lane)) => {
                readers.push(handle);
                lanes.push(lane);
            }
            Err(e) => {
                stop_deployment(Deployment {
                    readers,
                    pool: Vec::new(),
                    egress,
                    refusals,
                    subjects,
                    streams: streams.clone(),
                    memory_warning: None,
                    banks: (None, None),
                    registry: registry.clone(),
                });
                return Err(format!(
                    "the reader for source {:?} did not start: {e}",
                    source_cfg.name
                ));
            }
        }
    }

    let mut pool = Vec::new();
    // No lanes means nothing authored: a pool over no lanes would spin.
    if !lanes.is_empty() {
        for i in 0..thread_limit {
            let thread_id = format!("transform-{i}");
            let destinations = match pool_targets(system, &wanted, &mut egress) {
                Ok(t) => t,
                Err(e) => {
                    stop_deployment(Deployment {
                        readers,
                        pool,
                        egress,
                        refusals,
                        subjects,
                        streams: streams.clone(),
                        memory_warning: None,
                        banks: (None, None),
                        registry: registry.clone(),
                    });
                    return Err(e);
                }
            };
            let transform = Transform::new(
                lanes.clone(),
                ready.clone(),
                i,
                topology.clone(),
                destinations,
                memory.clone(),
                MetricsHandle::new(registry.clone(), &thread_id),
            )
            .with_captures(captures.clone())
            .with_refusals(refusals.clone())
            .with_streams(streams.clone())
            .with_threads(thread_limit);
            let stop = Arc::new(Stop::default());
            let handle = crate::sync::spawn(format!("smeltr-{thread_id}"), {
                let stop = stop.clone();
                move || run_transform_loop(transform, stop)
            });
            match handle {
                Ok(h) => pool.push(PoolHandle {
                    thread_id,
                    stop,
                    thread: h,
                }),
                Err(e) => {
                    stop_deployment(Deployment {
                        readers,
                        pool,
                        egress,
                        refusals,
                        subjects,
                        streams: streams.clone(),
                        memory_warning: None,
                        banks: (None, None),
                        registry: registry.clone(),
                    });
                    return Err(format!("transform thread {i} did not start: {e}"));
                }
            }
        }
    }

    tracing::info!(name: "deployed", target: "deploy", readers = readers.len(), transform_threads = pool.len(), egress = egress.len(), "the deployment's threads started");
    registry_gauge(&registry, "smeltr_worker_readers", readers.len() as f64);
    registry_gauge(&registry, "smeltr_worker_transform_threads", pool.len() as f64);
    registry_gauge(&registry, "smeltr_worker_egress_threads", egress.len() as f64);

    // A worker is two processes, its supervisor and the runtime running the deployment, as `fit` counts it.
    let mut ceilings: Vec<memory::Part> = ["supervisor", "runtime"]
        .map(|process| memory::Part::worker(format!("{process} process"), process, memory::BASELINE_BYTES))
        .into();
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
    for d in system.topology.destinations.iter().filter(|d| wanted.contains(&d.id)) {
        match borrows(d) {
            Some(_) => {
                ceilings.push(memory::Part::destination(
                    d,
                    "reserve",
                    batch_bytes * memory::reserve_batches(&d.kind),
                ));
                let senders = memory::starting_senders_bytes(d);
                if senders > 0 {
                    ceilings.push(memory::Part::destination(d, "senders", senders));
                }
            }
            None => ceilings.extend(memory::destination_parts(d)),
        }
    }
    // The reserves are counted above, each its destination's.
    if let Some(lends) = fitted.map(|f| f.egress).filter(|&lends| lends > 0) {
        ceilings.push(memory::Part::worker(
            "destination shared memory",
            "destination shared memory",
            lends,
        ));
    }
    // The reserves are counted above, each its source's.
    if let Some(lends) = fitted.map(|f| f.sources).filter(|&lends| lends > 0) {
        ceilings.push(memory::Part::worker(
            "source shared memory",
            "source shared memory",
            lends,
        ));
    }
    if let Some(f) = fitted {
        registry_gauge(
            &registry,
            "smeltr_destination_shared_memory_budget_bytes",
            f.egress as f64,
        );
        registry_gauge(&registry, "smeltr_source_shared_memory_budget_bytes", f.sources as f64);
    }
    // Only the transform threads spend the columnar budget, and a deployment with no source starts none.
    if let Some(limit) = memory.limit().filter(|_| !pool.is_empty()) {
        ceilings.push(memory::Part::worker("columnar budget", "columnar", limit));
    }
    record_memory_parts(&registry, &ceilings);
    let memory_warning = memory::check(ceilings, crate::resources::memory_limit_bytes());

    Ok(Deployment {
        readers,
        pool,
        egress,
        refusals,
        subjects,
        streams,
        memory_warning,
        banks: (egress_bank, source_bank),
        registry,
    })
}

/// Every destination a source of `system` reaches. One no route delivers to is never connected.
pub(crate) fn delivered(
    system: &LoadedSystem,
    topology: &crate::topology::CompiledTopology,
) -> Vec<crate::core::id::DestId> {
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
/// set: a handle's completions come back to it, and only the thread that handed a batch over knows what it owes.
fn pool_targets(
    system: &LoadedSystem,
    wanted: &[crate::core::id::DestId],
    egress: &mut [Egress],
) -> Result<Vec<DestinationTarget>, String> {
    let mut targets = Vec::new();
    for d in system.topology.destinations.iter().filter(|d| wanted.contains(&d.id)) {
        let Some(e) = egress.iter_mut().find(|e| e.id() == d.id) else {
            return Err(format!("destination {:?} has no egress thread", d.name));
        };
        targets.push(DestinationTarget {
            id: d.id,
            name: d.name.clone(),
            destination: Box::new(e.handle()),
            on_reject: d.on_reject.clone(),
            placement: d.kind.placement(),
        });
    }
    Ok(targets)
}

#[cfg(test)]
mod tests {
    use crate::worker::report::Reporting;
    use crate::worker::report::thread_reports;
    use crate::worker::supervisor::arrived_unchecked;
    use crate::worker::tests::beat_from;
    use crate::worker::tests::sample;
    use crate::worker::tests::started_unanswered;

    use std::sync::Arc;

    use std::time::{Duration, Instant};

    use crate::heartbeat::{self, PartitionRef, ThreadKind};

    use crate::metrics::{Metrics, MetricsHandle};

    use super::*;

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
            banks: (None, None),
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

    /// A certificate version that reached the worker after the check and before the runtime was handed it is one
    /// nothing checked, so starting with it asks for the restart that checks it.
    #[test]
    fn a_certificate_version_newer_than_the_one_checked_arrived_unchecked() {
        let delivered = |version| heartbeat::SecretDelivery {
            name: "tls".to_string(),
            version,
            value: "key".to_string(),
            chain: Some("chain".to_string()),
        };
        let checked = std::collections::HashMap::from([("tls".to_string(), 1)]);
        assert!(!arrived_unchecked(&checked, &[delivered(1)]));
        assert!(arrived_unchecked(&checked, &[delivered(2)]));
        assert!(
            arrived_unchecked(&std::collections::HashMap::new(), &[delivered(1)]),
            "none was held when checked"
        );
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
}
