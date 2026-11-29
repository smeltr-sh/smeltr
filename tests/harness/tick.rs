//! One source's reader and one transform thread, built as a deployment builds them, and driven a turn at a time on
//! the test's own thread.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use smeltr::core::buffer::MemoryBudget;
use smeltr::core::id::SourceId;
use smeltr::io::{
    BatchCompletion, BatchId, Destination, Dispatched, HeldRefusal, IoError, Lender, OwnedRecord, Rejection, Source,
};
use smeltr::metrics::MetricsHandle;
use smeltr::runtime::handoff::{Acks, Ready};
use smeltr::runtime::{Depth, DestinationTarget, Lane, LaneSource, Polled, Reader, Transform};
use smeltr::sync::Mutex;
use smeltr::topology::CompiledTopology;

/// A destination the driver can still flush once the transform owns it. Forwards every call, so the transform sees
/// the destination it was given.
struct Shared(Arc<Mutex<Box<dyn Destination>>>);

impl Destination for Shared {
    fn send(&mut self, batch: BatchId, rows: Cow<'_, [OwnedRecord]>) -> Result<(Dispatched, Vec<Rejection>), IoError> {
        self.0.lock().send(batch, rows)
    }
    fn flush(&mut self) -> Result<(), IoError> {
        self.0.lock().flush()
    }
    fn poll_completions(&mut self) -> Result<Vec<BatchCompletion>, IoError> {
        self.0.lock().poll_completions()
    }
    fn take_held(&mut self) -> Vec<HeldRefusal> {
        self.0.lock().take_held()
    }
    fn lend(&mut self, lender: Arc<dyn Lender>) {
        self.0.lock().lend(lender)
    }
    fn finish(&mut self) {
        self.0.lock().finish()
    }
    fn concurrency(&mut self) -> Option<usize> {
        self.0.lock().concurrency()
    }
    fn open_bytes(&self) -> Option<usize> {
        self.0.lock().open_bytes()
    }
    fn connection_error(&self) -> Option<String> {
        self.0.lock().connection_error()
    }
    fn has_room(&self, bytes: usize) -> bool {
        self.0.lock().has_room(bytes)
    }
    fn stall_after(&self) -> Duration {
        self.0.lock().stall_after()
    }
}

/// Every destination a driver delivers to, still in its hands once the transform owns them.
#[derive(Clone, Default)]
pub struct Flushed(Vec<Arc<Mutex<Box<dyn Destination>>>>);

impl Flushed {
    /// Flush every destination, as egress does on its own thread.
    pub fn flush(&self) -> Result<(), IoError> {
        self.0.iter().try_for_each(|d| d.lock().flush())
    }
}

/// Everything a deployment knows before it starts a source: the topology and the destinations it delivers to. Kept
/// until the first turn, so a test can finish setting them up first, and then built once, as `deploy` builds them.
struct Plan {
    source_id: SourceId,
    source: Box<dyn Source>,
    topology: CompiledTopology,
    destinations: Vec<DestinationTarget>,
    memory: MemoryBudget,
}

/// The reader and the transform thread over its one lane.
pub struct Built {
    pub reader: Reader,
    pub transform: Transform,
    pub acks: Acks,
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
    flushed: Flushed,
}

impl TickDriver {
    /// A driver over `source`, delivering to `destinations`. Both halves report into `metrics`.
    pub fn new(
        source_id: SourceId,
        source: Box<dyn Source>,
        topology: CompiledTopology,
        destinations: Vec<DestinationTarget>,
        memory: MemoryBudget,
        metrics: MetricsHandle,
    ) -> TickDriver {
        let mut driver = TickDriver {
            plan: Some(Plan {
                source_id,
                source,
                topology,
                destinations: Vec::new(),
                memory,
            }),
            built: None,
            metrics,
            slice_bytes: None,
            fault: None,
            flushed: Flushed::default(),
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
    pub fn add_destination(&mut self, target: DestinationTarget) {
        let shared = Arc::new(Mutex::new(target.destination));
        self.flushed.0.push(shared.clone());
        self.plan().destinations.push(DestinationTarget {
            destination: Box::new(Shared(shared)),
            ..target
        });
    }

    /// The topology, to change before the first turn.
    pub fn topology(&mut self) -> &mut CompiledTopology {
        &mut self.plan().topology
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
                batch_bytes: 0,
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
                0,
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

    /// Its destinations, to flush.
    pub fn flushed(&self) -> Flushed {
        self.flushed.clone()
    }

    /// One turn of each half on this thread. Returns the number of records transform ran; `0` is an idle turn or a
    /// poison retry.
    ///
    /// Nothing else runs to acknowledge batches, so this flushes the destinations whenever the reader is over its
    /// depth.
    pub fn tick(&mut self, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<usize, IoError> {
        self.built();
        let flushed = &self.flushed;
        let Built {
            reader,
            transform,
            acks,
        } = self.built.as_mut().expect("just built");
        reader.step(&transform.lanes[0].batches, acks, max_rows, max_bytes, timeout)?;
        let stepped = transform.step(Duration::ZERO);
        // Even on failure: a block transform reported on its way out is the reason the source must stop.
        reader.apply(acks.drain());
        let rows = stepped?;
        reader.retire_and_commit()?;

        while reader.over_depth() {
            flushed.flush()?;
            transform.collect()?;
            reader.apply(acks.drain());
            reader.retire_and_commit()?;
            if reader.over_depth() {
                return Err(IoError::transient(
                    "destinations acknowledged a flush without completing their batches",
                ));
            }
        }
        Ok(rows)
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
