//! One source's reader and one transform thread, built as a deployment builds them, and driven a turn at a time on
//! the test's own thread.

use std::sync::Arc;
use std::time::Duration;

use smeltr::core::buffer::MemoryBudget;
use smeltr::core::id::{DestId, SourceId};
use smeltr::io::{Destination, IoError, Source};
use smeltr::metrics::MetricsHandle;
use smeltr::plan::config::Answer;
use smeltr::plan::fields::Placement;
use smeltr::runtime::egress::Egress;
use smeltr::runtime::handoff::{Acks, Ready};
use smeltr::runtime::{Depth, DestinationTarget, Lane, LaneSource, Polled, Reader, Transform};
use smeltr::topology::CompiledTopology;

/// How long [`TickDriver::settle`] waits for egress to acknowledge.
const SETTLE_WITHIN: Duration = Duration::from_secs(10);

/// A destination behind an egress thread of its own, as a deployment starts it, and what transform needs to know of
/// it.
pub struct Target {
    pub id: DestId,
    pub name: String,
    /// Its egress thread, from the first handle on, when the test did not start one itself.
    egress: Option<Egress>,
    /// The destination, until the first handle starts its egress thread.
    destination: Option<Box<dyn Destination>>,
    pub on_reject: Answer,
    pub placement: Option<Placement>,
}

impl Target {
    /// `destination` as destination `id`, named `dest-{id}`, behind an egress thread with a 5-second stall and a 64 MiB
    /// queue. Refusals are answered by blocking, and rows are placed by topic.
    pub fn new(id: DestId, destination: impl Destination + 'static) -> Target {
        Target::named(id, &format!("dest-{id}"), destination)
    }

    /// As [`Target::new`], named `name`.
    pub fn named(id: DestId, name: &str, destination: impl Destination + 'static) -> Target {
        Target {
            id,
            name: name.to_string(),
            egress: None,
            destination: Some(Box::new(destination)),
            on_reject: Answer::Block,
            placement: Some(Placement::Topic),
        }
    }

    /// `egress`, started by the test, as destination `id`.
    pub fn of(id: DestId, egress: Egress) -> Target {
        Target {
            id,
            name: format!("dest-{id}"),
            egress: Some(egress),
            destination: None,
            on_reject: Answer::Block,
            placement: Some(Placement::Topic),
        }
    }

    /// Answer refusals with `answer`.
    pub fn answering(mut self, answer: Answer) -> Target {
        self.on_reject = answer;
        self
    }

    /// Place rows by `placement`.
    pub fn placing(mut self, placement: Placement) -> Target {
        self.placement = Some(placement);
        self
    }

    /// A handle onto the egress thread for one transform thread. The first handle starts the thread, reporting into a
    /// registry of its own.
    pub fn handle(&mut self) -> DestinationTarget {
        self.handle_reporting(&Arc::new(smeltr::metrics::Metrics::new()))
    }

    /// As [`Target::handle`], with a thread it starts reporting into `registry`.
    fn handle_reporting(&mut self, registry: &Arc<smeltr::metrics::Metrics>) -> DestinationTarget {
        if let Some(destination) = self.destination.take() {
            let metrics = MetricsHandle::new(registry.clone(), format!("egress-{}", self.id));
            self.egress = Some(Egress::start(
                self.id,
                &self.name,
                destination,
                STALL_AFTER,
                QUEUE_BYTES,
                crate::harness::account(QUEUE_BYTES),
                metrics,
            ));
        }
        let egress = self
            .egress
            .as_mut()
            .expect("a target holds its destination until its thread starts");
        DestinationTarget {
            id: self.id,
            name: self.name.clone(),
            destination: egress.handle(),
            on_reject: self.on_reject.clone(),
            placement: self.placement,
        }
    }
}

/// What the egress queue reporting into `registry` holds, once it holds something. Waits up to [`SETTLE_WITHIN`].
pub fn queue_bytes(registry: &smeltr::metrics::Metrics) -> usize {
    let held = crate::harness::wait_for("the queue to report what it holds", SETTLE_WITHIN, || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_queue_bytes" && v > 0.0 => {
                Some(v)
            }
            _ => None,
        })
    })
    .unwrap_or_else(|late| panic!("{late}"));
    // A byte count as a gauge, exact well past any test's queue.
    held as usize
}

/// The stall a [`Target::new`] egress thread reports after.
pub const STALL_AFTER: Duration = Duration::from_secs(5);
/// The queue a [`Target::new`] egress thread holds: a destination's egress queue budget.
pub const QUEUE_BYTES: usize = 64 * 1024 * 1024;

/// Everything a deployment knows before it starts a source: the topology and the destinations it delivers to. Kept
/// until the first turn, so a test can finish setting them up first, and then built once, as `deploy` builds them.
struct Plan {
    source_id: SourceId,
    source: Box<dyn Source>,
    topology: CompiledTopology,
    destinations: Vec<DestinationTarget>,
    egress: Vec<Egress>,
    memory: MemoryBudget,
    /// The most bytes a filled batch takes past its first record.
    fill_bytes: usize,
}

/// The reader and the transform thread over its one lane.
pub struct Built {
    pub reader: Reader,
    pub transform: Transform,
    pub acks: Acks,
    /// The destinations' egress threads, kept for as long as the transform hands them rows: dropping one stops it.
    pub egress: Vec<Egress>,
}

impl Built {
    /// The one lane both halves share.
    pub fn lane(&self) -> &Arc<Lane> {
        &self.transform.lanes[0]
    }
}

pub struct TickDriver {
    plan: Option<Plan>,
    built: Option<Built>,
    metrics: MetricsHandle,
    slice_bytes: Option<usize>,
    fault: Option<fn()>,
}

impl TickDriver {
    /// A driver over `source`, delivering to `destinations`. Both halves report into `metrics`.
    pub fn new(
        source_id: SourceId,
        source: Box<dyn Source>,
        topology: CompiledTopology,
        destinations: Vec<Target>,
        memory: MemoryBudget,
        metrics: MetricsHandle,
    ) -> TickDriver {
        let mut driver = TickDriver {
            plan: Some(Plan {
                source_id,
                source,
                topology,
                destinations: Vec::new(),
                egress: Vec::new(),
                memory,
                fill_bytes: 0,
            }),
            built: None,
            metrics,
            slice_bytes: None,
            fault: None,
        };
        for d in destinations {
            driver.add_destination(d);
        }
        driver
    }

    fn plan(&mut self) -> &mut Plan {
        self.plan.as_mut().expect("a driver is set up before its first turn")
    }

    /// Deliver to `target` too. Only before the first turn: a deployment knows its destinations when it starts.
    pub fn add_destination(&mut self, mut target: Target) {
        let handle = target.handle_reporting(self.metrics.registry());
        let plan = self.plan();
        plan.destinations.push(handle);
        plan.egress.extend(target.egress);
    }

    /// The topology, to change before the first turn.
    pub fn topology(&mut self) -> &mut CompiledTopology {
        &mut self.plan().topology
    }

    /// Fill batches of up to `bytes` past their first record, in place of one record each. Only before the first turn.
    pub fn set_fill_bytes(&mut self, bytes: usize) {
        self.plan().fill_bytes = bytes;
    }

    /// Run batches through the pipelines `bytes` at a time.
    pub fn set_slice_bytes(&mut self, bytes: usize) {
        match &mut self.built {
            Some(b) => b.transform.slice_bytes = bytes,
            None => self.slice_bytes = Some(bytes),
        }
    }

    /// Run `fault` at the end of every attempt, as `Transform::fault` does.
    pub fn set_fault(&mut self, fault: fn()) {
        match &mut self.built {
            Some(b) => b.transform.fault = Some(fault),
            None => self.fault = Some(fault),
        }
    }

    pub fn metrics(&self) -> &MetricsHandle {
        &self.metrics
    }

    /// The reader and the transform, built on first use.
    pub fn built(&mut self) -> &mut Built {
        if self.built.is_none() {
            let plan = self.plan.take().expect("a driver is built once");
            let ready = Arc::new(Ready::new());
            // One turn of each half in turn, so no transform thread works on the lane while the reader polls.
            let depth = Depth {
                lane: 0,
                batch_bytes: plan.fill_bytes,
                ack: 0,
            };
            let of = LaneSource {
                id: plan.source_id,
                name: None,
                source: plan.source,
                captures: None,
                writers: None,
            };
            let (reader, lane, acks) =
                smeltr::runtime::lane(&plan.topology, of, ready.clone(), depth, self.metrics.clone());
            let mut transform = Transform::new(
                vec![lane],
                ready,
                Arc::new(plan.topology),
                plan.destinations,
                plan.memory,
                self.metrics.clone(),
            );
            if let Some(bytes) = self.slice_bytes {
                transform.slice_bytes = bytes;
            }
            transform.fault = self.fault;
            self.built = Some(Built {
                reader,
                transform,
                acks,
                egress: plan.egress,
            });
        }
        self.built.as_mut().expect("just built")
    }

    pub fn reader(&mut self) -> &mut Reader {
        &mut self.built().reader
    }

    pub fn transform(&mut self) -> &mut Transform {
        &mut self.built().transform
    }

    /// One turn of the reader alone.
    pub fn poll(&mut self, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<Polled, IoError> {
        let b = self.built();
        b.reader
            .step(&b.transform.lanes[0].batches, &b.acks, max_rows, max_bytes, timeout)
    }

    /// Hand the reader what transform has reported.
    pub fn apply_reports(&mut self) {
        let b = self.built();
        b.reader.apply(b.acks.drain());
    }

    /// The reader and the transform, to run on threads of their own.
    pub fn into_built(mut self) -> Built {
        self.built();
        self.built.expect("just built")
    }

    /// One turn of each half on this thread. Returns the number of records transform ran; `0` is an idle turn or a
    /// poison retry.
    pub fn tick(&mut self, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<usize, IoError> {
        self.turn(max_rows, max_bytes, timeout).map(|(_, rows)| rows)
    }

    /// One turn of each half on this thread: what the reader's poll came to, and the number of records transform ran.
    fn turn(&mut self, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<(Polled, usize), IoError> {
        let Built {
            reader,
            transform,
            acks,
            ..
        } = self.built();
        let polled = reader.step(&transform.lanes[0].batches, acks, max_rows, max_bytes, timeout)?;
        let stepped = transform.step(Duration::ZERO);
        // Even on failure: a block transform reported on its way out is the reason the source must stop.
        reader.apply(acks.drain());
        let rows = stepped?;
        reader.retire_and_commit()?;
        Ok((polled, rows))
    }

    /// Turns until a turn's poll reads nothing and no batch is outstanding: the source is drained and everything it read
    /// is committed. A turn that runs no record proves nothing, since one that only waits on acknowledgments runs none. Errs once [`SETTLE_WITHIN`] passes with no turn running a record. Returns the records transform ran.
    pub fn drain(&mut self, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<usize, IoError> {
        let mut rows = 0;
        let mut failed = None;
        loop {
            // Waiting by turning, not by collecting alone: a batch parked for room goes out only on a turn.
            let ran =
                crate::harness::wait_for(
                    "a record to run or every batch to be committed",
                    SETTLE_WITHIN,
                    || match self.turn(max_rows, max_bytes, timeout) {
                        Ok((Polled::Idle, 0)) if self.reader().commits.is_empty() => Some(0),
                        Ok((_, 0)) => None,
                        Ok((_, ran)) => Some(ran),
                        Err(e) => {
                            failed = Some(e);
                            Some(0)
                        }
                    },
                )
                .map_err(IoError::transient)?;
            if let Some(e) = failed {
                return Err(e);
            }
            if ran == 0 {
                return Ok(rows);
            }
            rows += ran;
        }
    }

    /// Answer what egress gave back, and commit what it acknowledged, until the reader has no batch outstanding or is
    /// blocked.
    pub fn settle(&mut self) -> Result<(), IoError> {
        self.settle_until("every batch to be committed or the reader blocked", |r| {
            r.commits.is_empty() || r.block_reason.is_some()
        })
    }

    /// Answer what egress gave back, and commit what it acknowledged, until `done` holds of the reader. Errs, naming `what`,
    /// once [`SETTLE_WITHIN`] has passed.
    pub fn settle_until(&mut self, what: &str, mut done: impl FnMut(&Reader) -> bool) -> Result<(), IoError> {
        let Built {
            reader,
            transform,
            acks,
            ..
        } = self.built();
        let mut failed = None;
        let waited = crate::harness::wait_for(what, SETTLE_WITHIN, || {
            if done(reader) {
                return Some(());
            }
            if let Err(e) = transform.step(Duration::ZERO) {
                failed = Some(e);
                return Some(());
            }
            reader.apply(acks.drain());
            match reader.retire_and_commit() {
                Ok(()) => done(reader).then_some(()),
                Err(e) => {
                    failed = Some(e);
                    Some(())
                }
            }
        });
        if let Some(e) = failed {
            return Err(e);
        }
        waited.map_err(IoError::transient)
    }
}

/// A lane for source `id`, built as a deployment builds it, for a test that hands it batches itself: the reader is
/// dropped.
pub fn lane(topology: &CompiledTopology, id: SourceId, name: Option<&str>, ready: Arc<Ready>) -> (Arc<Lane>, Acks) {
    let of = LaneSource {
        id,
        name,
        source: Box::new(crate::harness::fake::FakeSource::default()),
        captures: None,
        writers: None,
    };
    let depth = Depth {
        lane: 1,
        batch_bytes: 8_000_000,
        ack: 0,
    };
    let metrics = MetricsHandle::new(Arc::new(smeltr::metrics::Metrics::new()), "reader");
    let (_reader, lane, acks) = smeltr::runtime::lane(topology, of, ready, depth, metrics);
    (lane, acks)
}
