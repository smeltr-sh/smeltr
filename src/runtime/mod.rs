//! One source's runtime: ingest (`Reader`) and transform (`Transform`), meeting at a shared `Lane` -- the source's
//! queue, its report channel and its parked batches. Egress lives in `egress`; commit is `commit::CommitTracker`,
//! driven by the reader.
//!
//! `worker::deploy::deploy` runs each reader and each thread of a transform pool in a loop of its own. A test runs the
//! same `step`s in turn on one thread, over a lane [`lane`] builds as it builds a deployment's, so it runs the code a
//! deployment runs.

use crate::sync::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use crate::core::buffer::{self, BufferPool, MemoryBudget};
use crate::core::id::{DestId, SourceId};
use crate::core::time::DateTime;
use crate::io::{
    BatchCompletion, BatchId, Destination, Dispatched, HeldRefusal, IoError, OwnedRecord, Rejection, Source,
    SourceRecord,
};
use crate::memory_bank::{MemoryGrant, TooLarge};
use crate::metrics::MetricsHandle;
use crate::plan::config::Answer;
use crate::plan::fields::{Placement, SourceMeta};
use crate::runtime::commit::CommitTracker;
use crate::runtime::handoff::{Acks, BlockCause, Handed, Handoff, Ready, Reports};
use crate::topology::CompiledTopology;

mod capture_copy;
mod commit;
pub mod egress;
pub(crate) mod encode;
pub mod handoff;
pub mod preview;
mod reader;
pub(crate) mod refusals;
pub mod streams;
mod transform;

use encode::{Blocked, Cause, Columnar, RouteFilter};
use refusals::RefusalRing;

/// The block reason for a destination that stopped taking records. The cause is quoted: a missing topic, an unreachable
/// broker and a full queue are three different fixes.
fn undeliverable(cause: &dyn std::fmt::Display) -> String {
    format!(
        "a destination is not accepting records ({cause}); the batch in hand is kept \
         and retried, and the source resumes once delivery succeeds"
    )
}

/// The block reason for a destination that examined a record and refused it, answering `Refused` with block. Names
/// `dest` and quotes `reason` as the destination worded it, rather than a line true of any destination: an operator
/// reading only this string can tell which destination and what it said. The fix comes before the destination's words,
/// since a reason is cut to `MAX_TEXT_LEN` on its way to the heartbeat and a destination's own wording can be long.
fn block_reason(dest: &str, reason: &str) -> String {
    format!(
        "destination {dest} refused a record and is set to block: fix the destination's schema or the \
         pipeline that shapes the record, and this source resumes on its own. Nothing is committed until \
         then. It said: {reason}"
    )
}

/// `dest`'s name among `targets`, or its id when this thread holds no target for it.
fn dest_name(targets: &[DestinationTarget], dest: DestId) -> String {
    targets
        .iter()
        .find(|t| t.id == dest)
        .map_or_else(|| dest.to_string(), |t| t.name.clone())
}

/// The block reason for rows whose exceptions a route answered with block. Retrying cannot clear it: the same rows
/// fail the same way until the pipeline or the answer changes. The fix comes before the detail, since a reason is cut
/// to `MAX_TEXT_LEN` on its way to the heartbeat and the first failure's text can be long.
fn failed_block_reason(blocked: &Blocked) -> String {
    match &blocked.cause {
        Cause::Marked { pipeline, first } => format!(
            "pipeline {pipeline} marked {} record(s) with a kind its route's exceptions block: fix it, or answer \
             that kind another way. The first {first}",
            blocked.rows
        ),
        Cause::Declined { route } => format!(
            "No condition of route {route} took {} record(s), and Unmatched is answered with block. Nothing is \
             committed and this source is blocked until the config changes -- add a condition that takes them, drop \
             them in the pipeline, or answer Unmatched with drop or deliver",
            blocked.rows
        ),
    }
}

/// Why a batch no pipeline could process is held, when a pipeline panicked on it.
const PANICKED: &str = "its pipelines panicked";

/// What a capture says of a record that blocked its source because no route took it and `Unmatched` is answered with
/// block.
const UNMATCHED_MESSAGE: &str = "matched no route";

/// What a capture says of a record that blocked its source because no condition of its route took it and
/// `Unmatched` is answered with block.
const DECLINED_MESSAGE: &str = "no condition took it";

/// The block reason for rows no route matched, `Unmatched` answered with block. Retrying cannot clear it, so it names
/// the only two fixes.
fn unmatched_block_reason(rows: usize) -> String {
    format!(
        "{rows} record(s) matched no route and Unmatched is answered with block. Nothing is committed \
         and this source is blocked until the config changes -- add a route that takes them, or answer \
         Unmatched with drop or deliver"
    )
}

/// The block reason for records no pipeline could process, `Unprocessable` answered with block. Retrying cannot
/// clear it: the same records panic the same pipelines, or ask the same memory budget for too much. The fix comes
/// before the cause, which can be long, for the same reason as [`block_reason`].
fn unprocessable_block_reason(rows: usize, why: &str) -> String {
    format!(
        "{rows} record(s) could not be processed and Unprocessable is answered with block: fix the pipeline, or \
         answer Unprocessable with drop or deliver. Nothing is committed and this source is blocked until the \
         config changes. The cause: {why}"
    )
}

/// The fewest batches a reader may have outstanding for the acknowledgment round trip, on top of what the transform
/// pool could be working on for it (`Reader::max_in_flight`). A deployed reader takes more when its destinations'
/// queues hold more (`worker::deploy::reader_depth`).
///
/// A pipelining depth, not a memory bound: an outstanding batch costs the reader its offsets and nothing more, and the
/// rows are bounded by the destination's egress queue.
pub const MAX_IN_FLIGHT: usize = 4;

/// What one outstanding batch costs the commit tracker, at most: its entry, its offsets and the destinations it waits
/// on. Each outstanding batch is charged this much against the reader's byte budget, so batches that read nothing stop
/// it too. The charge is kept apart from what the batches read: a destination that finishes a file when its buffer
/// fills must see the reader reach that much.
pub const TRACKED_BYTES: usize = 1024;

/// Where transform hands one destination a batch's delivery unit: room for it is taken first, and the delivery unit
/// goes with it. In a worker, the destination's egress queue ([`egress::EgressHandle`]); any [`Destination`] is one
/// too, sent to directly and holding nothing.
pub trait DeliveryQueue: Send {
    /// Room for a delivery unit of `rows`, taken now, or `None` while there is none: the rows wait for room and are
    /// asked for again once room is given back. `TooLarge` is a delivery unit that could never fit: the caller hands
    /// it over in parts that do.
    fn try_take(&self, rows: &[OwnedRecord]) -> Result<Option<MemoryGrant>, TooLarge>;

    /// Hand over `batch`'s rows with the room taken for them. As [`Destination::send`].
    fn send(
        &mut self,
        batch: BatchId,
        rows: Vec<OwnedRecord>,
        room: MemoryGrant,
    ) -> Result<(Dispatched, Vec<Rejection>), IoError>;

    /// As [`Destination::poll_completions`].
    fn poll_completions(&mut self) -> Result<Vec<BatchCompletion>, IoError>;

    /// As [`Destination::take_held`].
    fn take_held(&mut self) -> Vec<HeldRefusal>;

    /// As [`Destination::flush`].
    fn flush(&mut self) -> Result<(), IoError>;

    /// How long a batch may wait for room before the wait is a stall, reported as a block. Asked only of a delivery
    /// queue that had no room.
    fn stall_after(&self) -> std::time::Duration;
}

impl<D: Destination> DeliveryQueue for D {
    fn try_take(&self, _rows: &[OwnedRecord]) -> Result<Option<MemoryGrant>, TooLarge> {
        Ok(Some(MemoryGrant::nothing()))
    }

    fn send(
        &mut self,
        batch: BatchId,
        rows: Vec<OwnedRecord>,
        _room: MemoryGrant,
    ) -> Result<(Dispatched, Vec<Rejection>), IoError> {
        Destination::send(self, batch, std::borrow::Cow::Owned(rows))
    }

    fn poll_completions(&mut self) -> Result<Vec<BatchCompletion>, IoError> {
        Destination::poll_completions(self)
    }

    fn take_held(&mut self) -> Vec<HeldRefusal> {
        Destination::take_held(self)
    }

    fn flush(&mut self) -> Result<(), IoError> {
        Destination::flush(self)
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::MAX
    }
}

/// A destination a route's `deliver` rules (bit `id` of a row's mask) can send rows to. Carries the per-destination
/// config `place_rows` needs, because it has the target in hand and not the topology.
pub struct DestinationTarget {
    pub id: DestId,
    /// The author's name for it. Free text such as a block reason is never resolved to names on its way to the
    /// leader, so this is what the runtime writes there.
    pub name: String,
    pub destination: Box<dyn DeliveryQueue>,
    /// `DestinationConfig::on_reject`.
    pub on_reject: Answer,
    /// The `__destination` field that places a row in it, if it reads one.
    pub placement: Option<Placement>,
}

/// The `reason` label on `smeltr_rows_dropped_total`: no route matched the row, or no condition of its route took it,
/// and `Unmatched` is answered with drop (design doc, Exception taxonomy). A source loses rows three ways and only this
/// label tells them apart.
const DROPPED_UNMATCHED: &str = "unmatched";
/// A destination refused the row for good, and its answer to `Refused` is drop. One a refused row was delivered to
/// counts here too, and the row it drops is counted lost as well.
pub const DROPPED_REJECTED: &str = "rejected";
/// The pipeline marked the row, and its route answered with drop.
const DROPPED_EXCEPTION: &str = "exception";
/// No pipeline could process the row -- a pipeline panicked on its batch, or the memory budget will not fit it
/// alone -- and `Unprocessable` is answered with drop.
pub const DROPPED_UNPROCESSABLE: &str = "unprocessable";

/// How long a reader goes without taking work before it keeps its source's membership in place of waiting (design doc,
/// Runtime stages: a reader keeps whatever membership the source's protocol requires). Short spells of backpressure are
/// ordinary, and pausing throws away what the client has prefetched; ten seconds is well inside Kafka's poll interval,
/// and a group's rebalance takes seconds anyway.
const MEMBERSHIP_AFTER: Duration = Duration::from_secs(10);

/// Ingest and commit: polls the source, tracks each batch at poll time, hands it to transform, and commits what comes
/// back acknowledged. One per source, and the only thing that touches it -- a Kafka consumer refuses a commit from
/// anyone who does not hold the partition.
pub struct Reader {
    pub(crate) source_id: SourceId,
    /// Batches this reader may have outstanding before it stops polling, unless [`Reader::with_byte_budget`] lets it
    /// read on: every transform thread that could be working on this lane has one, and [`MAX_IN_FLIGHT`] more for the
    /// acknowledgment round trip.
    max_in_flight: usize,
    /// Bytes past which a reader at `max_in_flight` stops polling: its destinations' largest queue, so every queue
    /// binds first however small its batches are. 0 is none: the batch count alone binds.
    pub byte_budget: usize,
    /// Every destination reachable from this source: what a batch waits on from the moment it is polled. The same
    /// list as its lane's, since [`lane`] gives both.
    destinations: Vec<DestId>,
    metrics: MetricsHandle,
    pub source: Box<dyn Source>,
    /// At-least-once bookkeeping. Carries offsets, never rows: egress keeps whatever may have to be re-sent.
    pub commits: CommitTracker,
    /// Whether the source is blocked. The transition is what gets logged.
    blocked: bool,
    /// The last outstanding count written to `smeltr_source_in_flight`. Written on change only, so an idle reader
    /// writes nothing and the series is absent until the reader first has a batch out.
    reported_in_flight: usize,
    /// Why, while `blocked`: the leader cannot see a block at all without this (design doc, Control plane). `None`
    /// exactly when `blocked` is false.
    pub block_reason: Option<String>,
    /// What it is blocked on, while `blocked`, which tells the leader what clears it. `None` exactly when
    /// `block_reason` is.
    pub block_cause: Option<BlockCause>,
    /// Whether the last offset commit was refused, so the log fires on the transition rather than every turn.
    commit_failing: bool,
    /// When the failing source was last logged, while its polls fail. `None` once a poll succeeds.
    poll_failing: Option<std::time::Instant>,
    /// A tracked batch the handoff would not take. Offered again before the next poll: it is already the oldest thing
    /// the watermark waits on, so dropping it would block every commit behind it.
    pending: Option<Handed>,
    /// How long the reader goes without taking work before it keeps its source's membership: [`MEMBERSHIP_AFTER`].
    pub membership_after: Duration,
    /// Since when the reader has been unable to take work. `None` while it is taking it.
    full_since: Option<std::time::Instant>,
    /// The source letting senders go, said once per change and on the interval with what it dropped meanwhile.
    losing: crate::logs::Relog,
    dropped_unsaid: u64,
    /// The source's system unreachable, said once per change and on the interval, with the recovery.
    unreachable: crate::logs::Relog,
    /// What this reader's lines call the source: the id its author gave it, or its number until [`Reader::named`].
    subject: String,
    /// Recent refusals every destination this reader hears from gave, for the heartbeat. Shared with the transform
    /// threads serving the same destinations; a fresh, private ring until [`Reader::with_refusals`] injects a
    /// deployment-wide one.
    refusals: Arc<RefusalRing>,
    /// Asked before each poll: whether the source should copy its records' headers. Never, until
    /// [`Reader::with_headers`] says otherwise.
    wants_headers: Box<dyn Fn() -> bool + Send>,
}

/// Batches parked for a re-run, ahead of anything the handoff holds: their offsets are older than anything queued.
#[derive(Default)]
struct Parked {
    /// Batches a destination would not take, oldest first. Each keeps the id it was tracked under.
    retry: VecDeque<Undelivered>,
}

/// A batch a destination would not take, kept for a re-run.
struct Undelivered {
    batch: BatchId,
    records: Vec<SourceRecord>,
    /// The full queue this batch waits on, or `None` for a delivery failure, which is re-run at once: the hold for
    /// that has already been reported, and egress owns the retry of what it accepted.
    waiting: Option<Waiting>,
    /// Kept until the config changes, and never re-run: the same rows meet the same routes and fail the same way, so a
    /// re-run is work thrown away. The lane is passed over while it holds one; a new config replaces the runtime.
    held: bool,
    /// Already the answer to `Unprocessable`'s: a pipeline panicked on it. Its re-run sends it there again without
    /// running a pipeline.
    unprocessable: bool,
    /// While `held`: the records that blocked, by index into `records`, and why. Empty otherwise.
    blocking: Vec<(usize, String)>,
    /// The capture admissions already shown `blocking`. Each is shown it once.
    shown: HashSet<u64>,
    /// What its pipelines already made, while it waits only for room: handed over again without running them.
    processed: Option<Processed>,
    /// While `held`: that this worker holds records for a capture of the source, until the batch is gone. Kept for its
    /// drop.
    _hold: Option<crate::worker::capture::session::Holding>,
}

/// What one run of a batch's pipelines made and has not handed over yet.
impl Undelivered {
    /// The rows of the part that waits on `w`'s destination.
    fn waiting_rows(&self, w: &Waiting) -> &[OwnedRecord] {
        let rows = (self.processed.as_ref()).and_then(|p| p.rows.get(&w.dest));
        rows.map_or(&[], |rows| &rows[..w.rows.min(rows.len())])
    }
}

struct Processed {
    /// The destinations still to be handed their rows, in hand-off order.
    dests: Vec<DestId>,
    rows: HashMap<DestId, Vec<OwnedRecord>>,
    outcomes: Outcomes,
}

/// A batch waiting for room on one destination's queue. The lane is skipped by the pool until the queue has room for
/// `bytes`, so no thread runs a pipeline whose rows have nowhere to go.
#[derive(Clone, Copy)]
struct Waiting {
    dest: DestId,
    bytes: usize,
    /// How many of its rows for `dest` are the part that waits: the first.
    rows: usize,
    /// Since the first refusal: a re-run that is refused again keeps waiting from then, so a queue that is nearly
    /// full cannot keep a batch from ever counting as stalled.
    since: std::time::Instant,
    /// How long a wait is a stall, as the destination states it.
    stall_after: Duration,
    /// Whether the reader has been told. Once: `enter_block` is idempotent, and the release is the batch going through.
    hold_reported: bool,
}

/// What a lane had for the pool.
enum ParkedTake {
    /// A batch to run, or to hand over again, with the room taken for the rows it waited on. Boxed: it carries its
    /// rows, and the other answers are small.
    Batch(Box<Undelivered>, Option<Room>),
    /// The oldest parked batch waits on a queue with no room, so nothing on this lane may run: it is older than
    /// everything behind it, and a batch behind it would meet the same queue.
    Waiting(Waiting),
    /// The oldest parked batch is held until the config changes, so nothing on this lane may run.
    Held,
    Nothing,
}

/// How a batch left `hand_off`.
enum HandOff {
    /// Every destination took its rows; the acknowledgments are owed. What the run did is the caller's to count.
    Delivered(Outcomes),
    /// A destination's queue had no room. The batch is parked on its lane and nothing was reported: a wait is not a
    /// hold until it has lasted.
    Parked,
}

/// Rows a destination refused, on their way to its DLQs.
struct Salvage {
    lane: usize,
    batch: BatchId,
    /// The destination that refused them. Its acknowledgment of `batch` is sent once every DLQ has them.
    dest: DestId,
    rows: Vec<OwnedRecord>,
    /// The DLQs that have not taken them yet.
    left: Vec<DestId>,
}

/// One source's side of transform: the facts every batch of its records is run against, and what is parked waiting to
/// be re-run. Shared, so more than one transform thread can serve the same source; the exclusive half -- the egress
/// handles a batch's rows are handed to -- stays on [`Transform`].
pub struct Lane {
    source_id: SourceId,
    /// The id the author gave this source, which is what a capture names. `None` outside a deployment, and a capture
    /// only ever reaches a deployment's sources.
    source_name: Option<String>,
    /// What this source's records carry, and how their payloads are decoded.
    meta: SourceMeta,
    /// The writers' schemas an Avro source's payloads name, which its batches are decoded with.
    writers: Option<Arc<crate::io::avro::Writers>>,
    /// Batches this source's reader has polled and no transform thread has taken.
    pub batches: Handoff,
    /// Every destination reachable from this source: what its batches are dispatched to, and what its reader waits on.
    destinations: Vec<DestId>,
    /// Where a batch's outcome goes: this source's reader, and no other.
    reports: Reports,
    parked: Mutex<Parked>,
    /// What each destination still owes of each batch handed to it. It is kept on the lane because any thread that
    /// serves the lane may hand over a batch's rows, and any may hear them acknowledged.
    owed: Owing,
}

/// What each destination owes of each batch handed to it. The rules:
///
/// 1. A destination owes an answer for each delivery unit of the batch that it took and has not answered for. It can
///    owe more than one: its rows in parts, and rows another destination refused and salvaged to it.
/// 2. While its rows of the batch go in parts, it also owes an answer for the rows not handed over yet.
/// 3. It is done with the batch once it owes nothing, and is reported done once.
#[derive(Default)]
struct Owing(Mutex<HashMap<(BatchId, DestId), Owed>>);

/// What one destination owes of one batch.
#[derive(Default)]
struct Owed {
    units: usize,
    /// Whether its rows go in parts and some are not handed over yet.
    rest: bool,
}

impl Owing {
    /// `dest` took one more delivery unit of `batch`. Recorded before that unit can be answered for.
    fn owe(&self, batch: BatchId, dest: DestId) {
        self.0.lock().entry((batch, dest)).or_default().units += 1;
    }

    /// `dest`'s rows of `batch` go in parts from here, so it owes the rows not handed over yet.
    fn in_parts(&self, batch: BatchId, dest: DestId) {
        self.0.lock().entry((batch, dest)).or_default().rest = true;
    }

    /// Whether `dest` owes anything of `batch`.
    fn owes(&self, batch: BatchId, dest: DestId) -> bool {
        self.0.lock().contains_key(&(batch, dest))
    }

    /// Records that one of `dest`'s delivery units of `batch` is answered for, and returns whether that makes `dest`
    /// done with the batch.
    fn settle(&self, batch: BatchId, dest: DestId) -> bool {
        self.paid(batch, dest, |o| o.units = o.units.saturating_sub(1))
    }

    /// Records that every part of `dest`'s rows of `batch` has been handed over, and returns whether that makes
    /// `dest` done with the batch.
    fn handed_parts(&self, batch: BatchId, dest: DestId) -> bool {
        self.paid(batch, dest, |o| o.rest = false)
    }

    /// Applies `pay` to what `dest` owes of `batch`, and returns whether it owes nothing now.
    fn paid(&self, batch: BatchId, dest: DestId, pay: impl FnOnce(&mut Owed)) -> bool {
        let mut owed = self.0.lock();
        let Some(o) = owed.get_mut(&(batch, dest)) else {
            return false;
        };
        pay(o);
        if o.units > 0 || o.rest {
            return false;
        }
        owed.remove(&(batch, dest));
        true
    }
}

impl Lane {
    /// A lane fed through `batches`. Its parked batches are announced on the same `Ready` as its arrivals, which every
    /// lane one transform thread drains shares.
    fn new(
        source_id: SourceId,
        source_name: Option<String>,
        meta: SourceMeta,
        writers: Option<Arc<crate::io::avro::Writers>>,
        batches: Handoff,
        destinations: Vec<DestId>,
        reports: Reports,
    ) -> Lane {
        Lane {
            source_id,
            source_name,
            meta,
            writers,
            batches,
            destinations,
            reports,
            parked: Mutex::new(Parked::default()),
            owed: Owing::default(),
        }
    }

    /// The next parked batch. Taken under the lock, so two threads serving this source cannot run the same batch
    /// twice. `take_room` takes room on the destination an undelivered batch waits on; a batch it has none for stays,
    /// and so does everything behind it. A batch too large for it is taken, to be handed over in parts.
    fn take_parked(
        &self,
        take_room: impl Fn(DestId, &[OwnedRecord]) -> Result<Option<MemoryGrant>, TooLarge>,
    ) -> ParkedTake {
        let mut parked = self.parked.lock();
        let Some(front) = parked.retry.front() else {
            return ParkedTake::Nothing;
        };
        if front.held {
            return ParkedTake::Held;
        }
        let room = match front.waiting {
            Some(w) => match take_room(w.dest, front.waiting_rows(&w)) {
                Ok(None) => return ParkedTake::Waiting(w),
                Ok(Some(grant)) => Some(Room { bytes: w.bytes, grant }),
                Err(TooLarge { .. }) => None,
            },
            None => None,
        };
        ParkedTake::Batch(Box::new(parked.retry.pop_front().expect("front was just seen")), room)
    }

    /// Record that the reader has been told, if the oldest parked batch is still the one waiting on `dest` since
    /// `since`. A batch that went through and was parked again is a new wait, told anew.
    fn note_hold_reported(&self, dest: DestId, since: std::time::Instant) {
        let mut parked = self.parked.lock();
        if let Some(w) = parked.retry.front_mut().and_then(|u| u.waiting.as_mut())
            && w.dest == dest
            && w.since == since
        {
            w.hold_reported = true;
        }
    }

    /// Kept and re-run, never dropped: the offsets are uncommitted, and a running worker must not move past data it
    /// has not delivered.
    fn park_retry(&self, batch: BatchId, mut records: Vec<SourceRecord>, unprocessable: bool) {
        crate::io::own_rows(&mut records);
        self.parked.lock().retry.push_front(Undelivered {
            batch,
            records,
            waiting: None,
            held: false,
            unprocessable,
            blocking: Vec::new(),
            shown: HashSet::new(),
            processed: None,
            _hold: None,
        });
        self.batches.ready().signal();
    }

    /// Show the records the held batch blocked on to each capture of `name` that has not been shown them. Under the
    /// lock, so two threads serving this source cannot show a capture the same records twice.
    fn show_held(&self, captures: &crate::worker::capture::session::Captures, name: &str) {
        let mut parked = self.parked.lock();
        let Some(held) = parked.retry.front_mut().filter(|u| u.held) else {
            return;
        };
        // Every turn while a capture is open: the copy and decode below only for a capture still owed them.
        if !captures.owed_held(name, &held.shown) {
            return;
        }
        let records: Vec<SourceRecord> = held.blocking.iter().map(|(i, _)| held.records[*i].clone()).collect();
        let why: Vec<String> = held.blocking.iter().map(|(_, why)| why.clone()).collect();
        let mut pool = BufferPool::new();
        let decoded = self
            .meta
            .decode(&records, None::<&[&str]>, self.writers.as_ref(), Some(name), &mut pool);
        captures.tap_held(name, &mut held.shown, &records, &self.meta, &decoded, &why);
        decoded.batch.reclaim(&mut pool);
    }

    /// Kept until the config changes, with `blocking`, the records that blocked and why, for a capture of the source
    /// to be shown. No signal: nothing on this lane may run again under this config.
    fn park_held(
        &self,
        batch: BatchId,
        mut records: Vec<SourceRecord>,
        blocking: Vec<(usize, String)>,
        captures: Option<&Arc<crate::worker::capture::session::Captures>>,
    ) {
        crate::io::own_rows(&mut records);
        let hold = captures
            .zip(self.source_name.as_ref())
            .map(|(c, name)| c.holding(crate::worker::capture::session::HeldAt::Source(name.clone())));
        self.parked.lock().retry.push_front(Undelivered {
            batch,
            records,
            waiting: None,
            held: true,
            unprocessable: false,
            blocking,
            shown: HashSet::new(),
            processed: None,
            _hold: hold,
        });
    }

    /// Kept until `waiting.dest` has room, with what its pipelines made if they ran clean. No signal: the queue wakes
    /// the pool when it frees room, and waking it now would only have it find the same full queue.
    fn park_waiting(
        &self,
        batch: BatchId,
        mut records: Vec<SourceRecord>,
        waiting: Waiting,
        unprocessable: bool,
        processed: Option<Processed>,
    ) {
        crate::io::own_rows(&mut records);
        self.parked.lock().retry.push_front(Undelivered {
            batch,
            records,
            waiting: Some(waiting),
            held: false,
            unprocessable,
            blocking: Vec::new(),
            shown: HashSet::new(),
            processed,
            _hold: None,
        });
    }
}

/// How far ahead of the transform pool one reader may run: `lane` batches of at most `batch_bytes` each for the
/// transform threads that could be working on it, and `ack` bytes more for the acknowledgment round trip.
pub struct Depth {
    pub lane: usize,
    pub batch_bytes: usize,
    pub ack: usize,
}

/// The source a lane is built for.
pub struct LaneSource<'a> {
    pub id: SourceId,
    /// The id the author gave it, which is what a capture names and its records carry. `None` outside a deployment.
    pub name: Option<&'a str>,
    pub source: Box<dyn Source>,
    /// The captures that may ask for it; its reader keeps its headers while one watches.
    pub captures: Option<&'a Arc<crate::worker::capture::session::Captures>>,
    /// The writers' schemas its payloads name, for an Avro source.
    pub writers: Option<Arc<crate::io::avro::Writers>>,
}

/// A reader for `of` and the lane it hands batches to, whose arrivals are announced on `ready`. What the lane carries,
/// the destinations both wait on, and whether the reader keeps headers all come from `topology`.
pub fn lane(
    topology: &CompiledTopology,
    of: LaneSource,
    ready: Arc<Ready>,
    depth: Depth,
    metrics: MetricsHandle,
) -> (Reader, Arc<Lane>, Acks) {
    let LaneSource {
        id,
        name,
        source,
        captures,
        writers,
    } = of;
    let destinations = topology.destinations_reachable_from(id);
    let (reports, acks) = crate::runtime::handoff::reports();
    let lane = Arc::new(Lane::new(
        id,
        name.map(str::to_string),
        topology.meta_for(id),
        writers,
        Handoff::watched(ready, depth.lane * depth.batch_bytes),
        destinations.clone(),
        reports,
    ));
    let mut reader = Reader::new(id, source, destinations, depth.lane + MAX_IN_FLIGHT, metrics)
        .with_byte_budget(depth.lane * depth.batch_bytes + depth.ack);
    if let Some(name) = name {
        reader = reader.named(name);
    }
    let read = topology.reads(id, "__source.headers");
    let watching = captures.cloned().zip(name.map(str::to_string));
    let reader = reader.with_headers(move || read || watching.as_ref().is_some_and(|(c, name)| c.watching(name)));
    (reader, lane, acks)
}

/// A pool for one of `threads` threads sharing `memory`. Idle buffers stay charged where a refused thread cannot free
/// them, so together the threads' pools keep at most half the budget idle.
fn idle_capped_pool(memory: &MemoryBudget, threads: usize) -> BufferPool {
    let cap = memory.limit().map_or(usize::MAX, |limit| limit / (2 * threads.max(1)));
    BufferPool::with_budget(memory.clone()).with_idle_cap(cap)
}

/// Transform: routes a batch, runs its pipelines, encodes, and hands rows to destinations. Holds no source and no
/// offsets, which is what lets it run on a thread that never touches a consumer.
pub struct Transform {
    /// Every source this thread serves. A batch is taken from whichever has one; the pool is these threads over these
    /// lanes.
    pub lanes: Vec<Arc<Lane>>,
    /// Where the next scan starts, so one busy lane does not always win.
    next_lane: usize,
    /// Signaled by every lane above. What this thread waits on when none of them had work.
    ready: Arc<Ready>,
    /// Refused rows a DLQ's queue had no room for yet. The refusing destination's acknowledgment waits with them.
    salvage: Vec<Salvage>,
    pub metrics: MetricsHandle,
    pub topology: Arc<CompiledTopology>,
    /// `topology`'s records as Parquet columns.
    columnar: Columnar,
    destinations: Vec<DestinationTarget>,
    /// The process-wide ceiling on columnar memory. A refusal splits the range that asked for too much -- see
    /// `process_batch`.
    memory: MemoryBudget,
    /// Kept across attempts, so a batch reuses the buffers the last one gave back.
    pool: BufferPool,
    /// Capture sessions this worker is running, if any. `None` outside a deployment.
    captures: Option<Arc<crate::worker::capture::session::Captures>>,
    /// Each capture at a destination's filter, compiled against each route feeding it, by session, admission and route
    /// index. Compiled once per session rather than per batch: a parser has no place on the hot path.
    capture_filters: HashMap<(String, u64, usize), RouteFilter>,
    /// Recent refusals every destination this thread hands batches to gave, for the heartbeat. Shared with the reader
    /// threads of the same lanes; a fresh, private ring until [`Transform::with_refusals`] injects a deployment-wide
    /// one.
    refusals: Arc<RefusalRing>,
    /// What this deployment sees of its streams (design doc, Observability), shared by every thread of it. `None`
    /// outside a deployment: nothing else reports to a leader.
    streams: Option<Arc<crate::runtime::streams::Streams>>,
    /// Raw bytes of a batch run through the pipelines at once (`startup_config::slice_bytes`), so what a step writes is
    /// still in cache when the next reads it.
    pub slice_bytes: usize,
    /// Run at the end of every attempt, under the pipelines' panic guard, with the turn's rows in hand. A pipeline
    /// never panics by design, so a test reaches the unprocessable path through this. `None` in a deployment.
    pub fault: Option<fn()>,
}

/// What the pool took for one turn.
struct Turn {
    lane: usize,
    batch: BatchId,
    records: Vec<SourceRecord>,
    /// Already the answer to `Unprocessable`'s, back for room or after a failed dispatch.
    unprocessable: bool,
    /// When the batch first found a queue full, if it has been waiting for room.
    waiting_since: Option<std::time::Instant>,
    /// What its pipelines made, when they already ran and the rows waited only for room.
    processed: Option<Processed>,
    /// The room taken for the rows it waited on, for its first destination.
    room: Option<Room>,
}

/// Room taken on a destination for a delivery unit of `bytes`.
struct Room {
    bytes: usize,
    grant: MemoryGrant,
}

/// One range of a batch's records and the route it resumes at. Routes before `resume_from` have their rows in the
/// turn's `Output` for the whole range already.
struct Attempt {
    start: usize,
    end: usize,
    resume_from: usize,
    /// What `now()` reads, once the range has first run: a split keeps it, so every route a record takes agrees.
    now: Option<DateTime>,
}

/// `records` cut into ranges in order, each closed by the record that takes it to `bytes`, so none is empty and a
/// record larger than `bytes` runs alone.
fn slices(records: &[SourceRecord], bytes: usize) -> Vec<(usize, usize)> {
    let mut ends = Vec::new();
    let mut held = 0usize;
    for (i, record) in records.iter().enumerate() {
        held += record.size();
        if held >= bytes {
            ends.push(i + 1);
            held = 0;
        }
    }
    if ends.last() != Some(&records.len()) {
        ends.push(records.len());
    }
    let starts = std::iter::once(0).chain(ends.iter().copied());
    starts.zip(ends.iter().copied()).collect()
}

/// What one turn of ingest did.
pub enum Polled {
    /// A batch was polled and handed to transform.
    Handed,
    /// The source had nothing ready, or is blocked.
    Idle,
    /// Too many batches are outstanding, or transform has not taken the last one. The step has already waited its
    /// timeout.
    Full,
}

/// What one turn produced, held until the batch is handed off: each destination's rows, and where the rest went. A turn
/// that ends any other way drops it and runs its batch again or holds it, so nothing in it has left or been counted.
#[derive(Default)]
struct Output {
    /// Each destination's rows, in the order the routes produced them.
    rows: HashMap<DestId, Vec<OwnedRecord>>,
    outcomes: Outcomes,
    /// For a turn that ends in a block: each record of the batch that blocked, by its index, and why. What a capture
    /// of the blocked source is shown (`Lane::park_held`).
    blocking: Vec<(usize, String)>,
}

impl Output {
    fn push(&mut self, dest: DestId, row: OwnedRecord) {
        let sent = self.outcomes.sent.entry((dest, row.route)).or_default();
        sent.rows += 1;
        sent.bytes += row.sent_bytes() as u64;
        self.rows.entry(dest).or_default().push(row);
    }
}

/// Where one turn's rows went, counted once the batch is handed off. What a destination did -- a hand-over that
/// failed, a row it refused -- happened, and is counted when it happens.
#[derive(Default)]
struct Outcomes {
    /// By route, the rows its condition took, their bytes as read, and the rows its pipeline passed on.
    routes: HashMap<usize, RouteRows>,
    /// By destination and the route that sent them; no route for a row no pipeline ran on.
    sent: HashMap<(DestId, Option<u32>), Sent>,
    no_rule: u64,
    unmatched: u64,
    /// The records this batch's payloads decoded into beyond one each. The reader counts one record polled for each
    /// payload, as only transform knows how many records a payload holds.
    decoded_beyond: u64,
    over_budget: u64,
    /// By reason.
    dropped: HashMap<&'static str, u64>,
    senders: crate::runtime::streams::SenderTally,
}

#[derive(Default)]
struct RouteRows {
    matched: u64,
    matched_bytes: u64,
    out: u64,
}

#[derive(Default)]
struct Sent {
    rows: u64,
    bytes: u64,
}

impl Outcomes {
    fn drop_rows(&mut self, reason: &'static str, rows: u64) {
        *self.dropped.entry(reason).or_insert(0) += rows;
    }
}

/// An attempt the memory budget stopped, and where a retry picks up.
struct Refused {
    resume_from: usize,
    over: buffer::OverBudget,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::core::column::DataType;
    use crate::core::error::Exception;
    use crate::core::error::ExceptionKind;
    use crate::core::id::FunctionId;
    use crate::core::id::SlotId;

    use crate::heartbeat::MAX_TEXT_LEN;
    use crate::plan::output::{RowException, row_exceptions};
    use crate::runtime::refusals::truncate;

    const B: BatchId = 7;
    const D: DestId = DestId::new(0);

    /// Rule 1: a destination owes an answer for each delivery unit of the batch that it took and has not answered for.
    #[test]
    fn a_destination_owes_an_answer_for_each_delivery_unit_it_took() {
        let owing = Owing::default();
        owing.owe(B, D);
        owing.owe(B, D);
        assert!(!owing.settle(B, D), "one is still out");
        assert!(owing.owes(B, D));
        assert!(owing.settle(B, D), "the last");
        assert!(!owing.owes(B, DestId::new(1)), "another destination owes nothing of it");
    }

    /// Rule 2: while its rows go in parts, a destination also owes an answer for the rows not handed over yet.
    #[test]
    fn while_its_rows_go_in_parts_a_destination_owes_an_answer_for_the_rest() {
        let owing = Owing::default();
        owing.in_parts(B, D);
        owing.owe(B, D);
        assert!(
            !owing.settle(B, D),
            "every part handed over is acknowledged, but rows are left"
        );
        owing.in_parts(B, D);
        owing.owe(B, D);
        assert!(!owing.handed_parts(B, D), "every part is handed over, one still out");
        assert!(owing.settle(B, D));
    }

    /// Rule 3: a destination is done with the batch once it owes nothing, and is reported done once.
    #[test]
    fn a_destination_is_done_once_it_owes_nothing_and_reported_done_once() {
        let owing = Owing::default();
        owing.in_parts(B, D);
        owing.owe(B, D);
        assert!(!owing.settle(B, D));
        assert!(owing.handed_parts(B, D), "nothing owed now");
        assert!(!owing.owes(B, D));
        assert!(!owing.settle(B, D), "told once");
        assert!(!owing.handed_parts(B, D), "told once");
    }

    #[test]
    fn a_batch_is_sliced_in_order_and_an_oversized_record_runs_alone() {
        let mut chunk = crate::io::RecordChunkBuilder::new();
        for (i, raw) in ["0123456789", "0123456789", "0123456789", "0123456789", "0123456789"]
            .iter()
            .enumerate()
        {
            chunk.push(raw.as_bytes(), i as i64, 0, Arc::from("t"), None);
        }
        let records = chunk.finish();
        assert_eq!(slices(&records, 25), [(0, 3), (3, 5)]);
        assert_eq!(slices(&records, 50), [(0, 5)]);
        assert_eq!(slices(&records, 5), [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)]);
        assert_eq!(slices(&[], 5), [(0, 0)]);

        let mut chunk = crate::io::RecordChunkBuilder::new();
        for (i, raw) in ["0123456789", ""].iter().enumerate() {
            chunk.push(raw.as_bytes(), i as i64, 0, Arc::from("t"), None);
        }
        assert_eq!(
            slices(&chunk.finish(), 5),
            [(0, 1), (1, 2)],
            "an empty record after the last cut still runs"
        );
    }

    fn ann(row: u32, field: Option<SlotId>, kind: ExceptionKind) -> Exception {
        Exception {
            row,
            function: Some(FunctionId::new(0)),
            field,
            kind,
            read: Vec::new(),
            call: "",
        }
    }

    fn names() -> HashMap<SlotId, String> {
        HashMap::from([(SlotId::new(0), "status".to_string())])
    }

    fn raised(entries: &[Exception]) -> HashMap<u32, Vec<RowException>> {
        row_exceptions(entries, &names(), &vec!["parse".to_string()].into())
    }

    fn exception(kind: &'static str, message: &str) -> RowException {
        RowException {
            step: Some("parse".to_string()),
            kind,
            message: message.to_string(),
        }
    }

    #[test]
    fn a_failure_is_listed_for_a_failure_and_a_note_alike() {
        let entries = vec![
            ann(
                0,
                Some(SlotId::new(0)),
                ExceptionKind::UnparsableField { to: DataType::I64 },
            ),
            ann(1, None, ExceptionKind::GuessedEncoding { encoding: "utf-8" }),
        ];
        let raised = raised(&entries);
        assert!(raised.contains_key(&0));
        assert!(raised.contains_key(&1));
    }

    #[test]
    fn a_failure_names_its_step_and_its_field() {
        let entries = vec![ann(
            0,
            Some(SlotId::new(0)),
            ExceptionKind::UnparsableField { to: DataType::I64 },
        )];
        assert_eq!(
            raised(&entries)[&0],
            vec![exception(
                "UnparsableField",
                "a value, which could not parse as i64 in status"
            )]
        );
    }

    #[test]
    fn a_failure_read_before_any_step_names_none() {
        let mut read = ann(0, Some(SlotId::new(0)), ExceptionKind::InvalidUtf8);
        read.function = None;
        assert_eq!(raised(&[read])[&0][0].step, None);
    }

    #[test]
    fn row_failures_dedupes_and_keeps_distinct_failures() {
        let entries = vec![
            ann(0, None, ExceptionKind::DivideByZero),
            ann(0, None, ExceptionKind::DivideByZero),
            ann(0, Some(SlotId::new(0)), ExceptionKind::Unparsable),
        ];
        assert_eq!(
            raised(&entries)[&0],
            vec![
                exception("DivideByZero", "a value, which () divided by"),
                exception("Unparsable", "a value, which  could not parse in status"),
            ]
        );
    }

    #[test]
    fn the_block_reason_names_the_destination_and_quotes_the_cluster() {
        let msg = block_reason("es-prod", "mapper_parsing_exception: failed to parse field [x]");
        assert!(msg.contains("destination es-prod"), "{msg}");
        assert!(msg.contains("mapper_parsing_exception"), "{msg}");
    }

    /// Cut to what a heartbeat carries, a block reason keeps both its fix and the whole of a long destination error,
    /// and still names its fix however long the cause it quotes.
    #[test]
    fn a_block_reason_keeps_its_fix_and_cause_when_cut_to_a_heartbeat_fact() {
        let mapping = format!(
            "mapper_parsing_exception: failed to parse field [event.payload.attributes.duration] of type [long] in \
             document with id 'Xk2-9a'. Preview of field's value: '{}'; caused by: illegal_argument_exception: For \
             input string",
            "1".repeat(150)
        );
        let refused = truncate(&block_reason("es-prod-cluster-west", &mapping), MAX_TEXT_LEN);
        assert!(refused.ends_with("input string"), "{refused}");
        let long = "x".repeat(MAX_TEXT_LEN * 2);
        let refused = truncate(&block_reason("es-prod-cluster-west", &long), MAX_TEXT_LEN);
        assert!(
            refused.contains("fix the destination's schema or the pipeline"),
            "{refused}"
        );
        let unprocessable = truncate(&unprocessable_block_reason(100_000, &long), MAX_TEXT_LEN);
        assert!(
            unprocessable.contains("answer Unprocessable with drop or deliver"),
            "{unprocessable}"
        );
    }
}
