//! The egress stage: one destination's client, handed each delivery unit by the transform thread that made it through
//! an [`EgressHandle`], and one egress thread that answers for them.
//!
//! ```mermaid
//! flowchart LR
//!     T[transform thread] -- takes room --> B[budget]
//!     T -- hands over --> D[destination]
//!     D -- would wait --> E[egress thread]
//!     E -- prepares, hands over --> D
//!     D -- completions --> E
//!     E -- acknowledged, refused --> R[reader]
//!     E -- not delivered --> D
//! ```
//!
//! 1. The thread that made a delivery unit hands it over once its room is taken. The budget, which is the pacing
//!    model's window, is the only gate.
//! 2. A hand-over never waits on the network. One that would is handed back, and the egress thread prepares it
//!    ([`Destination::prepare`]) and hands it over.
//! 3. The egress thread answers: it polls the destination, tells the pacing model each round trip, gives back memory,
//!    reports to the reader, and hands over again what was not delivered.
//!
//! Retry belongs here. A delivery unit is kept until its batch is acknowledged, or given up for the memory it holds
//! ([`give_up_borrowed`]), and handed over again from here on a delivery failure; a reader carries offsets and
//! nothing else, and feels an outage only through the budget filling.
//!
//! A full budget never holds the thread asking it for room. It is refused at once, the batch stays parked on its lane,
//! and the transform pool goes on serving every other lane; the queue wakes the lanes waiting for room when room
//! returns. A destination that stops answering therefore stops the sources feeding it and nothing else.
//!
//! The ledger keeps its own id space for the client and maps each completion back to the delivery unit it came from.
//! Each delivery unit carries its lane's return address: a delivery unit the destination takes whole is reported
//! acknowledged straight to its reader, and one with rows refused goes back to transform to answer for.
//!
//! A destination set to block keeps what it refuses here too, and sends it again on a clock of its own: the fix for a
//! refusal is usually on the destination's side, which tells nobody when it is done. Each refusal goes back with its
//! record, so a reader whose destination sends refusals to a DLQ has what to send.
//!
//! Every hand-over enters the [`Ledger`] before it starts, so its round trip starts with it, whichever thread runs it.

mod pacing;

use crate::sync::{Condvar, Mutex};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::core::id::DestId;
use crate::io::{BatchCompletion, BatchId, Destination, IoError, Opener, OwnedRecord, Rejection, SourceRecord, Unsent};
use crate::memory_bank::{Claim, MemoryAccount, MemoryGrant, TooLarge};
use crate::metrics::MetricsHandle;
use crate::runtime::handoff::{BlockCause, Ready, Report, Reports, Returned};
use crate::runtime::refusals::{RefusalRing, report_rejections};
use crate::worker::capture::session::{Captures, HeldAt, Holding};
use pacing::{Completion, Pacer};

/// A batch sent and not yet acknowledged: refusals seen so far, and the rows, kept for a re-send.
struct Owed {
    rejections: Vec<Rejection>,
    delivery_unit: DeliveryUnit,
    /// What the pacing model is told when it is acknowledged, once the queue is paced.
    paced: Option<Completion>,
}

/// One reader's batch, as far as one destination is concerned. Owned rows: they cross a thread boundary.
struct DeliveryUnit {
    /// Where it is answered for: its lane's reader, and the transform threads serving that lane.
    to: Reports,
    batch: BatchId,
    rows: Vec<OwnedRecord>,
    /// The memory its rows hold until the destination acknowledges them.
    grant: MemoryGrant,
    /// Set on the rows of a batch this destination refused and keeps, being sent again. Boxed: a delivery unit is
    /// handed over by value, and most delivery units are never held.
    held: Option<Box<Held>>,
    /// Refusals of the batch's other rows, answered once these rows are: the ones a held delivery unit's transport kept
    /// no record for, and the ones answered before part of the batch failed.
    carried: Vec<Rejection>,
    /// Set once the delivery unit was not delivered: the wait before this attempt, doubling up to [`RETRY_MAX`]. The
    /// destination is not recovered while any delivery unit has one.
    retry: Option<Duration>,
}

/// What is known of a batch whose refusals are being sent again.
struct Held {
    /// When the destination first refused them.
    since: Instant,
    /// The wait before this attempt; the next one waits twice as long, up to `HELD_RETRY_MAX`.
    backoff: Duration,
    /// Why the destination refused each of the delivery unit's rows, in row order.
    why: Vec<String>,
    /// The capture admissions the rows have been shown to: a capture at this destination, or of their source, sees them
    /// once.
    shown: HashSet<u64>,
    /// Tells the captures that rows of their source are kept here, so a capture of it waits for them.
    hold: Option<Holding>,
}

/// The first wait before refused rows are sent again, and the longest. A refusal is fixed by a person, so this is paced
/// for one: a minute between attempts once it has been refused a while.
const HELD_RETRY_MIN: Duration = Duration::from_secs(1);
const HELD_RETRY_MAX: Duration = Duration::from_secs(60);

/// What a destination has sent and has not had answered, and the pacing model those answers drive. Behind one lock, so
/// a transform thread that sends and the egress thread that polls each see what the other did.
#[derive(Default)]
struct Ledger {
    /// Sent and not yet answered, by the destination's own batch id.
    owed: HashMap<BatchId, Owed>,
    /// Delivery units whose hand-over has not returned: what the pacing model is told of each when it is answered, and
    /// the answer if it came first.
    sending: HashMap<BatchId, (Option<Completion>, Option<BatchCompletion>)>,
    /// The destination's next batch id.
    next: BatchId,
    /// The pacing model, once the queue is paced: BBR, whose window is the queue's budget, and so what is in flight.
    pacer: Option<Pacer>,
    /// Answers that came before their send returned, for the egress thread to take on its next pass.
    early: Vec<BatchCompletion>,
    /// Delivery units whose hand-over failed, with why, for the egress thread to hand over again.
    failed: Vec<(DeliveryUnit, IoError)>,
    /// Delivery units whose hand-over would have waited on the network, for the egress thread to prepare.
    waits: Vec<DeliveryUnit>,
    /// The egress thread has stopped: a hand-over that returns now has nobody to answer for it.
    stopped: bool,
}

impl Ledger {
    /// A new batch id for a delivery unit of `bytes` about to be handed over, told to the pacing model now: its round
    /// trip starts with its hand-over, on whichever thread runs it.
    fn begin(&mut self, bytes: usize) -> BatchId {
        let local = self.next;
        self.next += 1;
        let paced = self.pacer.as_mut().map(|p| p.dispatched(bytes));
        self.sending.insert(local, (paced, None));
        local
    }

    /// The hand-over of `local` returned with `rejections`: its delivery unit is now owed an answer, which may
    /// already be here.
    fn sent(&mut self, local: BatchId, delivery_unit: DeliveryUnit, rejections: Vec<Rejection>) {
        let (paced, answer) = self.sending.remove(&local).unwrap_or_default();
        self.owed.insert(
            local,
            Owed {
                rejections,
                delivery_unit,
                paced,
            },
        );
        self.early.extend(answer);
    }

    /// The hand-over of `local` did not send it: nothing of it is in flight.
    fn unsent(&mut self, queue: &Queue, local: BatchId) {
        if let (Some((Some(paced), _)), Some(p)) = (self.sending.remove(&local), self.pacer.as_mut()) {
            p.abandoned(queue, paced, 0, false);
        }
    }
}

/// A destination that takes delivery units.
struct Opened {
    /// Handed each delivery unit by the thread that made it; polled by the egress thread.
    destination: Box<dyn Destination>,
    /// What sending each row holds beside it ([`Destination::sending_cost`]), taken with the row.
    sending: Option<crate::io::SendingCost>,
}

/// How far a queue is into its deployment's stop.
#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Running,
    /// The destination finishes what it has as soon as it can. See [`Egress::finish`].
    Finishing,
    Closed,
}

struct Queue {
    /// How long a batch may wait for room, or the destination may fail, before it is a stall.
    stall_after: Duration,
    /// The stall the destination is in, `None` while it takes records.
    stall: Mutex<Option<Stall>>,
    /// `work` waits under this lock.
    phase: Mutex<Phase>,
    /// Locked before `phase` wherever both are held.
    ledger: Mutex<Ledger>,
    /// Empty until the destination opens. Until then there is no room, so no delivery unit is handed over.
    opened: OnceLock<Opened>,
    /// Room was refused since the egress thread last looked: a source had something to send.
    denied: AtomicBool,
    /// Bytes this destination may hold (queued, and sent but unacknowledged) before room for more is refused.
    /// Shared across readers. The pacing model's window once the queue is paced ([`Egress::paced`]). The memory
    /// itself is its account's to give.
    budget: AtomicUsize,
    /// The least a paced queue's budget is, one batch, once the queue is paced.
    paced: OnceLock<usize>,
    /// Signaled when a hand-over leaves work for the egress thread, or the phase changes.
    work: Condvar,
    /// The transform pool's lanes, told when bytes are freed: a lane waiting for room on this queue is the pool's to
    /// run again, and nothing else tells it room came back.
    pool: Mutex<Option<Arc<Ready>>>,
    /// The destination is set to block: it keeps what it refuses. See [`Egress::holding_refusals`].
    holds_refusals: AtomicBool,
    /// Where its bytes are held: its account on the egress bank.
    account: Arc<MemoryAccount>,
    /// The captures told this destination is sent to here. See [`Egress::with_captures`].
    captures: OnceLock<Arc<crate::worker::capture::session::Captures>>,
    /// Where the rows it refuses and keeps are counted. See [`Egress::with_refusals`].
    refusals: OnceLock<Arc<RefusalRing>>,
    /// The credentials the destination signs in with. Empty when the destination names none. See
    /// [`Egress::signing_in_with`].
    signs_in: OnceLock<String>,
}

impl Queue {
    /// Returns `why`, followed by the credentials the destination signed in with when `sign_in_refused` and it names
    /// any.
    fn told(&self, why: &str, sign_in_refused: bool) -> String {
        match self.signs_in.get().filter(|c| sign_in_refused && !c.is_empty()) {
            Some(credentials) => format!(
                "{}. The destination signed in with {credentials}",
                why.trim_end_matches('.')
            ),
            None => why.to_string(),
        }
    }

    /// Gives the rejection `r` its record from `rows` when the destination returned none, and appends the credentials
    /// the destination signed in with to the reason when the service refused the sign-in.
    fn answered(&self, rows: &mut [OwnedRecord], r: &mut Rejection) {
        if r.record.is_none() {
            r.record = rows.get_mut(r.doc).map(std::mem::take);
        }
        r.reason = self.told(&r.reason, r.kind == crate::io::RejectionKind::SignInRefused);
    }

    fn new(budget: usize, stall_after: Duration, account: Arc<MemoryAccount>) -> Self {
        Queue {
            stall_after,
            stall: Mutex::new(None),
            phase: Mutex::new(Phase::Running),
            ledger: Mutex::new(Ledger::default()),
            opened: OnceLock::new(),
            denied: AtomicBool::new(false),
            budget: AtomicUsize::new(budget),
            paced: OnceLock::new(),
            work: Condvar::new(),
            pool: Mutex::new(None),
            holds_refusals: AtomicBool::new(false),
            account,
            captures: OnceLock::new(),
            refusals: OnceLock::new(),
            signs_in: OnceLock::new(),
        }
    }

    /// Gives the queue its destination, and wakes every lane waiting for room.
    fn open(&self, destination: Box<dyn Destination>) {
        let sending = destination.sending_cost();
        let _ = self.opened.set(Opened { destination, sending });
        self.wake_for_room();
    }

    fn wake_for_room(&self) {
        if let Some(pool) = self.pool.lock().as_ref() {
            pool.room();
        }
    }

    /// The part of the queue's account that the destination's senders use.
    fn senders_held(&self) -> usize {
        self.opened.get().map_or(0, |o| o.destination.senders_held())
    }

    /// What `rows` hold of the queue's account: their bytes, and what sending them holds beside them.
    fn charged(&self, rows: &[OwnedRecord]) -> usize {
        crate::io::held_bytes(rows) + (self.opened.get().and_then(|o| o.sending.as_ref())).map_or(0, |cost| cost(rows))
    }

    /// Whether the destination has failed or throttled, and taken no records, for its stall threshold.
    fn is_down(&self) -> bool {
        (self.stall.lock().as_ref()).is_some_and(|stall| stall.since.elapsed() >= self.stall_after)
    }

    /// Room for a delivery unit of `rows`, taken now in one grant with what sending them holds, or `None` while there
    /// is none: the destination has not opened, the pacing budget is full, or the account has no room. An empty queue
    /// passes the budget: a delivery unit larger than it goes in alone, and the budget stops a second joining it. A
    /// closed queue needs no room: it gives an empty grant, so the hand-over reaches the refusal that says so.
    /// `TooLarge` means the delivery unit can never fit in its account, or that it has several rows and does not fit
    /// beside the extra senders.
    ///
    /// One row that does not fit beside the extra senders waits with a `claim`, which the caller keeps for as long as
    /// the row asks for room. No other queue on the bank borrows until the claim is served or dropped.
    ///
    /// While the destination is down, the queue's reserve is its budget.
    fn try_take(&self, rows: &[OwnedRecord], claim: &mut Option<Claim>) -> Result<Option<MemoryGrant>, TooLarge> {
        let account = &self.account;
        // Dropped unless the row still waits.
        let waiting = claim.take();
        if self.opened.get().is_none() {
            return Ok((self.phase() == Phase::Closed).then(|| account.grant()));
        }
        let charged = self.charged(rows);
        // Several rows are split to fit beside the senders. One row cannot be split, so it claims its room, and the
        // extra senders end for it.
        let largest = account.largest();
        let beside = self.share();
        let most = if rows.len() > 1 { beside } else { largest };
        if charged > most {
            return Err(TooLarge { bytes: charged, most });
        }
        // The lock is held while it looks and takes, so threads taking at once each see what the others took. What the
        // delivery units hold is measured off the account: room taken and not yet queued counts, and gives itself back
        // when dropped.
        let phase = self.phase.lock();
        if *phase == Phase::Closed {
            return Ok(Some(account.grant()));
        }
        let held = self.units_held();
        let budget = match self.is_down() {
            true => self.budget().min(account.reserve()),
            false => self.budget(),
        };
        let over = held > 0 && held + charged > budget;
        let taken = match over {
            true => Ok(None),
            false => account.try_take(charged),
        };
        if !matches!(taken, Ok(None)) {
            return taken;
        }
        self.denied.store(true, Ordering::Relaxed);
        // While the destination is down, no sender ends soon, and a claim would only keep others from borrowing. A
        // claim for a row that needs the reserve too would do the same: the queue's other rows keep using the reserve,
        // so the claim may never be served.
        let borrowable = largest - account.reserve();
        if self.is_down() || charged > borrowable || (waiting.is_none() && charged <= beside) {
            return Ok(None);
        }
        let mut waiting = waiting.unwrap_or_else(|| account.claim());
        if waiting.try_fill(charged)? {
            return Ok(Some(waiting.into_room()));
        }
        *claim = Some(waiting);
        Ok(None)
    }

    /// What the delivery units hold of the queue's account: all its grants hold, less what the senders hold of it.
    fn units_held(&self) -> usize {
        self.account.held().saturating_sub(self.senders_held())
    }

    /// The most a paced budget may be: what its account may hold now, less what its senders hold. A hint: only a take
    /// decides.
    fn share(&self) -> usize {
        self.account.most().saturating_sub(self.senders_held())
    }

    /// Bytes this queue may hold now.
    fn budget(&self) -> usize {
        self.budget.load(Ordering::Relaxed)
    }

    /// The pacing model moved: the queue holds no more than `bytes` from here, draining to it if above.
    fn set_budget(&self, bytes: usize) {
        self.budget.store(bytes, Ordering::Relaxed);
    }

    /// Waits for `d`, for work a hand-over leaves, or for a phase other than `seen`: a change made since the caller
    /// read `seen` ends the wait at once.
    fn sleep(&self, seen: Phase, d: Duration) {
        let phase = self.phase.lock();
        if *phase == seen {
            let _ = self.work.wait_timeout(phase, d);
        }
    }

    /// Give back what `delivery_unit` takes beyond what its `keep` rows and its carried refusals need: on
    /// acknowledgment, never merely on send. Every lane waiting for room is woken, since a lane parked on another queue
    /// of the same bank may be waiting on these bytes too.
    fn release(&self, delivery_unit: &mut DeliveryUnit, keep: &[OwnedRecord]) {
        let mut kept = self.charged(keep);
        for refusal in &delivery_unit.carried {
            kept += self.charged(refusal.record.as_slice());
        }
        // The kept bytes take the reserve first, so rows kept for a long time borrow no more than they must.
        delivery_unit.grant = delivery_unit.grant.split(kept.min(delivery_unit.grant.bytes()));
        self.wake_for_room();
    }

    fn phase(&self) -> Phase {
        *self.phase.lock()
    }

    /// Moves to `phase` and wakes the egress thread and every lane, so each sees it.
    fn enter(&self, phase: Phase) {
        *self.phase.lock() = phase;
        self.work.notify_all();
        if let Some(pool) = self.pool.lock().as_ref() {
            pool.wake_all();
        }
    }
}

/// The longest the egress thread waits between polls. `poll_completions` is what drives an out-of-band acknowledgment
/// (librdkafka's delivery callbacks fire from `producer.poll()`), so an idle destination still has to be polled or its
/// last batches never commit.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// A destination that is not taking records.
struct Stall {
    /// Since it last took any, or since its first failure or throttle.
    since: Instant,
    /// Why it fails. Nothing while it has only throttled what it was sent.
    failing: crate::logs::Relog,
}

impl Stall {
    fn begin() -> Stall {
        Stall {
            since: Instant::now(),
            failing: crate::logs::Relog::new(),
        }
    }
}

/// One destination's egress thread and the queue feeding it.
pub struct Egress {
    id: DestId,
    queue: Arc<Queue>,
    /// The author's name for the destination.
    name: String,
    thread: Option<JoinHandle<()>>,
}

impl Egress {
    /// Starts the thread that owns `destination`, its queue's bytes held on `account`. Every queue whose account is on
    /// one bank must wake the same transform pool ([`Egress::with_pool`]): room one gives back may be what another's
    /// lane waits on.
    /// `name` is the author's name for it, which its logs carry: `id` is an index no reader of a log knows.
    pub fn start(
        id: DestId,
        name: &str,
        destination: Box<dyn Destination>,
        stall_after: Duration,
        queue_bytes: usize,
        account: Arc<MemoryAccount>,
        metrics: MetricsHandle,
    ) -> Egress {
        Egress::start_or_open(id, name, Ok(destination), stall_after, queue_bytes, account, metrics)
    }

    /// As [`Egress::start`], for a destination that may not have opened: given its [`Opener`] instead, the egress
    /// thread tries it until it opens. Until then the queue has no room.
    pub fn start_or_open(
        id: DestId,
        name: &str,
        destination: Result<Box<dyn Destination>, Opener<dyn Destination>>,
        stall_after: Duration,
        queue_bytes: usize,
        account: Arc<MemoryAccount>,
        metrics: MetricsHandle,
    ) -> Egress {
        let queue = Arc::new(Queue::new(queue_bytes, stall_after, account));
        let unopened = destination.map(|d| queue.open(d)).err();
        // Here rather than on the thread: the bound is known before anything is spawned, so a destination whose
        // thread has not been scheduled yet still states what it may hold.
        note_queue_budget(&metrics, id, &queue);
        // Started at 0, so a destination that has delivered nothing yet reads idle rather than unreported.
        let label = id.to_string();
        metrics.start("smeltr_rows_delivered_total", &[("destination", label.as_str())]);
        metrics.start("smeltr_bytes_delivered_total", &[("destination", label.as_str())]);
        let thread = {
            let queue = queue.clone();
            let name = name.to_string();
            crate::sync::spawn(format!("egress-{id}"), move || {
                run(&queue, unopened, &metrics, id, &name)
            })
            .expect("spawning an egress thread")
        };
        Egress {
            id,
            queue,
            name: name.to_string(),
            thread: Some(thread),
        }
    }

    /// Tell `captures` this destination is sent to here, until this is dropped: the transform threads copy what
    /// they finish for it into any capture opened there, and the egress thread the rows it refused and keeps.
    pub fn with_captures(self, captures: Arc<crate::worker::capture::session::Captures>) -> Egress {
        captures.send_to(&self.name);
        let _ = self.queue.captures.set(captures);
        self
    }

    /// Count the rows it refuses and keeps in `refusals`, shared with the rest of this deployment, in place of a ring
    /// of its own -- see [`super::reader::Reader::with_refusals`].
    pub(crate) fn with_refusals(self, refusals: Arc<RefusalRing>) -> Egress {
        let _ = self.queue.refusals.set(refusals);
        self
    }

    /// Sets the credentials named in the stall log line and in the reason of a record refused when the service refuses
    /// the sign-in: the secrets and versions the destination signed in with, which the service's answer cannot say. A
    /// second call changes nothing.
    pub(crate) fn signing_in_with(self, credentials: String) -> Egress {
        let _ = self.queue.signs_in.set(credentials);
        self
    }

    /// Tell `pool` whenever this queue frees room, so a lane waiting for room on this queue is run again without
    /// polling.
    pub fn with_pool(self, pool: Arc<Ready>) -> Egress {
        *self.queue.pool.lock() = Some(pool);
        self
    }

    /// Lets the pacing model ([`pacing`]) set this queue's budget, from `floor` bytes (one batch) up to what its
    /// account may hold, its share of its bank. The budget is released only as batches are acknowledged, so it bounds
    /// what the destination has in flight too.
    pub fn paced(self, floor: usize) -> Egress {
        self.queue.set_budget(floor.max(1));
        let _ = self.queue.paced.set(floor.max(1));
        self
    }

    /// Keep what the destination refuses and send it again, completing a batch only once it is delivered: the
    /// destination is set to block. Otherwise a refusal goes back with the batch's completion, for the reader's side to
    /// answer.
    pub fn holding_refusals(self) -> Egress {
        self.queue.holds_refusals.store(true, Ordering::Relaxed);
        self
    }

    /// A handle for one transform thread.
    pub fn handle(&self) -> EgressHandle {
        EgressHandle {
            queue: self.queue.clone(),
        }
    }

    /// From now on, the destination finishes what it holds as soon as it can, rather than at its own interval: a
    /// stopping deployment commits what it can before it ends. Returns at once.
    pub fn finish(&self) {
        self.queue.enter(Phase::Finishing);
    }

    pub(crate) fn id(&self) -> DestId {
        self.id
    }
}

impl Drop for Egress {
    fn drop(&mut self) {
        if let Some(captures) = self.queue.captures.get() {
            captures.stop_sending_to(&self.name);
        }
        self.queue.enter(Phase::Closed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Backoff bounds between re-sends of a delivery unit the destination would not take: short enough to clear a blip,
/// capped so an outage settles into a slow retry.
const RETRY_MIN: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(5);

/// Tries `opener` until the destination opens or the deployment stops, reporting each failure as a stall.
fn open(queue: &Queue, mut opener: Opener<dyn Destination>, metrics: &MetricsHandle, id: DestId, name: &str) {
    let mut backoff = RETRY_MIN;
    while queue.phase() == Phase::Running {
        match opener() {
            Ok(destination) => {
                clear_stall(queue, metrics, id, name, &mut backoff);
                return queue.open(destination);
            }
            Err(e) => {
                let why = queue.told(&e.message, e.sign_in_refused());
                note_stall(queue, metrics, id, name, why);
                queue.sleep(Phase::Running, backoff);
                backoff = (backoff * 2).min(RETRY_MAX);
            }
        }
    }
}

/// The egress thread: opens the destination if it has not opened, then answers for every delivery unit handed over, and
/// hands over again what was not delivered.
fn run(queue: &Arc<Queue>, unopened: Option<Opener<dyn Destination>>, metrics: &MetricsHandle, id: DestId, name: &str) {
    if let Some(opener) = unopened {
        open(queue, opener, metrics, id, name);
    }
    // The deployment stopped first.
    let Some(Opened { destination, .. }) = queue.opened.get() else {
        return;
    };
    // Delivery units to hand over again, each with when: ones that were not delivered, and refused rows kept.
    let mut again: Vec<(Instant, DeliveryUnit)> = Vec::new();
    let mut backoff = RETRY_MIN;
    // Whether the client's own report of no reachable broker is what last marked this destination down. A failed send
    // takes the stall over, so only a send that succeeded clears it, not a broker coming back.
    let mut cut_off = false;
    // Written on change, not every pass: the loop turns on POLL_INTERVAL whether or not anything moved.
    let mut reported: Option<usize> = None;
    // The same discipline for the queue's fill, which moves far more often than anything reads it.
    let mut held_reported: Option<usize> = None;
    let mut held_reported_at = Instant::now();
    // The rows refused and kept, written on change.
    let mut kept_reported: Option<u64> = None;
    let mut open_reported: Option<usize> = None;
    let mut senders_held = 0;
    // Held while any are kept, so a capture at this destination waits to be shown them.
    let mut holding: Option<crate::worker::capture::session::Holding> = None;
    let mut phase = Phase::Running;

    loop {
        let before = std::mem::replace(&mut phase, queue.phase());
        // Here, not only where the destination is polled: a delivery unit that keeps failing is handed over again
        // forever without the loop reaching its poll.
        if phase == Phase::Closed {
            break;
        }
        if phase != before {
            destination.finish();
        }
        give_up_borrowed(queue, name, &mut again);
        let (mut failed_sends, waits) = {
            let mut ledger = queue.ledger.lock();
            if ledger.pacer.is_none()
                && let Some(&floor) = queue.paced.get()
            {
                ledger.pacer = Some(Pacer::new(floor, queue, metrics, id));
            }
            (std::mem::take(&mut ledger.failed), std::mem::take(&mut ledger.waits))
        };
        for delivery_unit in waits {
            match destination.prepare(&delivery_unit.rows) {
                Ok(()) => hand_over(queue, &**destination, delivery_unit),
                Err(e) => failed_sends.push((delivery_unit, e)),
            }
        }
        // A hand-over that failed is this thread's to answer for.
        if !failed_sends.is_empty() {
            for (delivery_unit, e) in failed_sends {
                let why = queue.told(&e.message, e.sign_in_refused());
                note_stall(queue, metrics, id, name, why);
                again.push(failed(delivery_unit));
            }
            cut_off = false;
            queue.sleep(phase, backoff);
            backoff = (backoff * 2).min(RETRY_MAX);
            continue;
        }

        // At the top, so the passes that `continue` on a delivery failure report it too. Those are the passes a full
        // queue is most worth seeing.
        note_queue(metrics, id, queue, &mut held_reported, &mut held_reported_at);
        let now = Instant::now();
        for (_, delivery_unit) in again.extract_if(.., |(at, _)| *at <= now) {
            hand_over(queue, &**destination, delivery_unit);
        }

        match destination.poll_completions() {
            Ok(mut done) => {
                // A batch that was delivered beside one that failed does not clear the stall, nor does it wait on the
                // failed one: that waits its own `retry`. The destination recovers once every delivery unit that failed
                // is delivered.
                let (mut failures, mut any_delivered) = (false, false);
                let mut ledger = queue.ledger.lock();
                done.append(&mut ledger.early);
                // Nothing waits to go again and no source was refused room since the last look.
                let nothing_to_send = again.is_empty() && !queue.denied.swap(false, Ordering::Relaxed);
                if let Some(p) = ledger.pacer.as_mut() {
                    p.check_app_limited(nothing_to_send);
                }
                for c in done {
                    let Some(mut owed) = ledger.owed.remove(&c.batch) else {
                        // Its hand-over has not returned: the answer waits for it.
                        if let Some((_, answer)) = ledger.sending.get_mut(&c.batch) {
                            *answer = Some(c);
                        }
                        continue;
                    };
                    tracing::trace!(
                        name: "completed", target: "destinations",
                        destination = name,
                        batch = owed.delivery_unit.batch,
                        sent_as = c.batch,
                        refused = c.rejections.len(),
                        undelivered = c.undelivered.as_ref().map_or(0, |u| u.rows.len()),
                        "a destination reported back on a batch in flight"
                    );
                    owed.rejections.extend(c.rejections);
                    if let Some(undelivered) = c.undelivered.filter(|u| !u.rows.is_empty()) {
                        // A throttle is an answer: the service is up and asked for less, which the pacing model
                        // answers by counting the rows lost.
                        let throttled = undelivered.error.throttled_wait();
                        if throttled.is_none() {
                            let error = &undelivered.error;
                            let why = queue.told(&error.message, error.sign_in_refused());
                            note_stall(queue, metrics, id, name, why);
                            failures = true;
                        } else {
                            // Not a failure to report, but nothing is delivered until it ends.
                            queue.stall.lock().get_or_insert_with(Stall::begin);
                        }
                        // The destination took the other rows, so it is up. A refused row may never have reached it.
                        any_delivered |= undelivered.rows.len() + owed.rejections.len() < owed.delivery_unit.rows.len();
                        let rest = remainder(
                            queue,
                            metrics,
                            id,
                            owed.delivery_unit,
                            owed.rejections,
                            &undelivered.rows,
                        );
                        if let (Some(p), Some(paced)) = (&mut ledger.pacer, owed.paced) {
                            // A batch whose rows went in several requests may have a throttle among them under
                            // another failure: the batch was throttled all the same.
                            let throttled = throttled.is_some() || c.throttled;
                            p.abandoned(queue, paced, paced.bytes.saturating_sub(rest.grant.bytes()), throttled);
                        }
                        // The pacing model answers a throttle, so it takes no backoff of its own: the rows go again
                        // once the wait the service asked for is over.
                        again.push(match throttled {
                            Some(wait) => (Instant::now() + wait, rest),
                            None => failed(rest),
                        });
                        continue;
                    }
                    any_delivered = true;
                    metrics.incr("smeltr_flushes_total", &[("destination", id.to_string().as_str())], 1);
                    if let (Some(p), Some(paced)) = (&mut ledger.pacer, owed.paced) {
                        p.completed(queue, paced, c.throttled);
                    }
                    finish(
                        queue,
                        metrics,
                        (id, name),
                        owed.delivery_unit,
                        owed.rejections,
                        &mut again,
                    );
                }
                if failures {
                    cut_off = false;
                }
                let failing = failing(&ledger.owed, &again);
                drop(ledger);
                if any_delivered {
                    // The destination is up, if not yet for every delivery unit.
                    if failures || failing {
                        backoff = RETRY_MIN;
                        if let Some(stall) = queue.stall.lock().as_mut() {
                            stall.since = Instant::now();
                        }
                    } else {
                        clear_stall(queue, metrics, id, name, &mut backoff);
                    }
                } else if failures {
                    // Nothing was delivered: the destination is down as a whole, so it backs off as a whole.
                    queue.sleep(phase, backoff);
                    backoff = (backoff * 2).min(RETRY_MAX);
                }
            }
            Err(e) => {
                let why = queue.told(&e.message, e.sign_in_refused());
                note_stall(queue, metrics, id, name, why);
                cut_off = false;
                take_back_all(queue, &mut queue.ledger.lock(), &mut again);
                queue.sleep(phase, backoff);
                backoff = (backoff * 2).min(RETRY_MAX);
            }
        }

        note_cut_off(
            queue,
            metrics,
            id,
            name,
            destination.connection_error(),
            &mut cut_off,
            &mut backoff,
        );
        // A sender that ended gave back its memory. This wakes a lane waiting for that memory at once, without it waiting
        // for the next regular look at every lane.
        let senders_held_before = std::mem::replace(&mut senders_held, queue.senders_held());
        if senders_held < senders_held_before {
            queue.wake_for_room();
        }
        note_concurrency(metrics, id, destination.concurrency(), &mut reported);
        note_open(metrics, id, destination.open_bytes(), &mut open_reported);
        let mut ledger = queue.ledger.lock();
        if queue.holds_refusals.load(Ordering::Relaxed) {
            note_kept(metrics, id, &ledger, &again, &mut kept_reported);
        }
        if let Some(captures) = queue.captures.get() {
            let keeps = kept_reported.is_some_and(|kept| kept > 0);
            // Taken before the rows are shown, so a capture admitted meanwhile waits for them rather than reporting.
            if keeps && holding.is_none() {
                holding = Some(captures.holding(HeldAt::Destination(name.to_string())));
            }
            if keeps {
                let delivery_units = again
                    .iter_mut()
                    .map(|(_, u)| u)
                    .chain(ledger.owed.values_mut().map(|o| &mut o.delivery_unit));
                show_held(captures, name, delivery_units);
            } else {
                holding = None;
            }
        }
        drop(ledger);
        // Until a delivery unit is next due to be handed over again, or a hand-over leaves work here.
        let due = again
            .iter()
            .map(|(at, _)| at.saturating_duration_since(Instant::now()))
            .min();
        queue.sleep(phase, due.map_or(POLL_INTERVAL, |due| due.min(POLL_INTERVAL)));
    }

    // Rows nobody will deliver. None of it was committed, so it is redelivered when the deployment comes back.
    let mut ledger = queue.ledger.lock();
    ledger.stopped = true;
    let Ledger {
        failed, waits, owed, ..
    } = &mut *ledger;
    let left = failed.drain(..).map(|(u, _)| u).chain(waits.drain(..));
    again.extend(left.map(|delivery_unit| (Instant::now(), delivery_unit)));
    abandon(
        owed.values()
            .map(|o| &o.delivery_unit)
            .chain(again.iter().map(|(_, u)| u)),
    );
}

/// Hand `delivery_unit` to the destination on the calling thread, without waiting on the network: a hand-over that
/// would wait is left for the egress thread to prepare, and one that failed for it to hand over again.
fn hand_over(queue: &Queue, destination: &dyn Destination, mut delivery_unit: DeliveryUnit) {
    let local = queue.ledger.lock().begin(delivery_unit.grant.bytes());
    let mut sent = destination.send(local, &delivery_unit.rows);
    // A destination that writes files refuses a row only in `send`, and keeps the rows until it commits their files. Only
    // the rows it refused still need their source records.
    if let Ok(rejections) = &mut sent
        && destination.open_bytes().is_some()
        && crate::io::drop_sources(&mut delivery_unit.rows)
    {
        let mut rows = std::mem::take(&mut delivery_unit.rows);
        // Each refused row goes back whole, so that the grant counts it.
        for rejection in rejections {
            if let Some(row) = rejection.record.take() {
                rows[rejection.doc] = row;
            }
        }
        queue.release(&mut delivery_unit, &rows);
        delivery_unit.rows = rows;
    }
    let mut ledger = queue.ledger.lock();
    if ledger.stopped {
        ledger.unsent(queue, local);
        drop(ledger);
        abandon(std::iter::once(&delivery_unit));
        return;
    }
    match sent {
        Ok(rejections) => return ledger.sent(local, delivery_unit, rejections),
        Err(unsent) => {
            ledger.unsent(queue, local);
            match unsent {
                Unsent::Waits => ledger.waits.push(delivery_unit),
                Unsent::Failed(e) => ledger.failed.push((delivery_unit, e)),
            }
        }
    }
    drop(ledger);
    queue.work.notify_one();
}

/// A delivery unit the destination has answered for. Taken whole, it is reported acknowledged to its reader. Each
/// refusal gets its record back. A destination set to block keeps the rows it refused and sends them again after a
/// wait: it blocks their source, and reports the delivery unit only once they are acknowledged. Any other refusal goes
/// back to transform with the delivery unit, for transform to answer.
fn finish(
    queue: &Queue,
    metrics: &MetricsHandle,
    (id, name): (DestId, &str),
    mut delivery_unit: DeliveryUnit,
    mut rejections: Vec<Rejection>,
    again: &mut Vec<(Instant, DeliveryUnit)>,
) {
    // Refused, not delivered: a rejection is the destination answering, not the row arriving.
    let mut delivered = vec![true; delivery_unit.rows.len()];
    for r in &rejections {
        if let Some(at) = delivered.get_mut(r.doc) {
            *at = false;
        }
    }
    note_delivered(metrics, id, &delivery_unit.rows, &delivered);
    for r in &mut rejections {
        queue.answered(&mut delivery_unit.rows, r);
    }
    // Refused by an earlier send of the batch, beside rows that did not land.
    rejections.append(&mut delivery_unit.carried);
    let (since, backoff, shown, hold) = match delivery_unit.held.take() {
        Some(h) => (h.since, (h.backoff * 2).min(HELD_RETRY_MAX), h.shown, h.hold),
        None => (Instant::now(), HELD_RETRY_MIN, HashSet::new(), None),
    };
    let holds = queue.holds_refusals.load(Ordering::Relaxed);
    tracing::trace!(
        name: "finished", target: "destinations",
        destination = name,
        batch = delivery_unit.batch,
        rows = delivery_unit.rows.len(),
        refused = rejections.len(),
        "a destination is done with a batch"
    );
    // A row too large for the destination would be refused every time it is sent again: its answer is `Unprocessable`.
    let (kept, passed): (Vec<Rejection>, Vec<Rejection>) = (rejections.into_iter())
        .partition(|r| holds && r.kind != crate::io::RejectionKind::TooLarge && r.record.is_some());
    if kept.is_empty() {
        // Released first: the reader may commit on the acknowledgment, and what it held is free by then.
        queue.release(&mut delivery_unit, &[]);
        if passed.is_empty() {
            delivery_unit.to.send(Report::Acked {
                batch: delivery_unit.batch,
            });
        } else {
            delivery_unit.to.give_back(Returned {
                batch: delivery_unit.batch,
                dest: id,
                rejections: passed,
            });
        }
        return;
    }
    let mut rows = Vec::with_capacity(kept.len());
    let mut refused = Vec::with_capacity(kept.len());
    for mut r in kept {
        rows.extend(r.record.take());
        refused.push((r.doc, r.reason));
    }
    crate::io::own_sources(&mut rows);
    let hold = hold.or_else(|| delivery_unit.to.facts.as_ref()?.holding(queue.captures.get()?));
    // The rest of the batch was delivered; what is kept still counts against the queue until it does too.
    queue.release(&mut delivery_unit, &rows);
    // Counted each time, as each is a refusal.
    let ring = queue.refusals.get_or_init(Default::default);
    report_rejections(metrics, ring, delivery_unit.to.source(), id, name, &refused);
    // On the reader's own channel, so it arrives before the acknowledgment the retry may send.
    let block = super::block_reason(name, &refused[0].1);
    delivery_unit.to.send(Report::Block(BlockCause::Refused, block));
    let why = refused.into_iter().map(|(_, reason)| reason).collect();
    again.push((
        Instant::now() + backoff,
        DeliveryUnit {
            rows,
            held: Some(Box::new(Held {
                since,
                backoff,
                why,
                shown,
                hold,
            })),
            carried: passed,
            retry: None,
            ..delivery_unit
        },
    ));
}

/// Show each capture at this destination the rows it refused and keeps, and each capture of their source the source
/// records they were made from. Each capture sees them once, whether they are waiting to be sent again or were sent.
fn show_held<'a>(captures: &Captures, name: &str, delivery_units: impl Iterator<Item = &'a mut DeliveryUnit>) {
    for delivery_unit in delivery_units {
        if let Some(held) = &mut delivery_unit.held {
            captures.offer_held_at(name, &mut held.shown, &delivery_unit.rows, &held.why);
            if let Some(facts) = &delivery_unit.to.facts {
                facts.show_held(captures, &mut held.shown, || {
                    let (records, refused) = refused_sources(&delivery_unit.rows, &held.why);
                    (records, move |payload, nth| refused.get(&(payload, nth)).cloned())
                });
            }
        }
    }
}

/// The source records `rows` were made from, each once, and why each record of their payloads was refused, by
/// [`DecodedBatch::place`](crate::io::DecodedBatch::place): the `why` of the first of `rows` made from it.
fn refused_sources(rows: &[OwnedRecord], why: &[String]) -> (Vec<SourceRecord>, HashMap<(usize, usize), String>) {
    let (mut records, mut refused, mut seen) = (Vec::new(), HashMap::new(), HashMap::new());
    for (row, why) in rows.iter().zip(why) {
        for source in std::iter::once(row)
            .chain(&row.riders)
            .filter_map(|r| r.source.as_ref())
        {
            let at = (Arc::as_ptr(&source.record.chunk), source.record.row);
            let payload = *seen.entry(at).or_insert_with(|| {
                records.push(source.record.clone());
                records.len() - 1
            });
            refused.entry((payload, source.nth)).or_insert_with(|| why.clone());
        }
    }
    (records, refused)
}

/// What of `delivery_unit` was not delivered, as a delivery unit of its own to send again: the rows `undelivered`
/// names, in the batch's order. The rows that were delivered are counted and their bytes go back to the queue; the
/// refusals answered so far are carried, with their records, to the batch's completion.
fn remainder(
    queue: &Queue,
    metrics: &MetricsHandle,
    id: DestId,
    mut delivery_unit: DeliveryUnit,
    rejections: Vec<Rejection>,
    undelivered: &[usize],
) -> DeliveryUnit {
    // In the batch's order: each of its requests named its own.
    let mut kept: Vec<usize> = undelivered.to_vec();
    kept.sort_unstable();
    let mut delivered = vec![true; delivery_unit.rows.len()];
    for &i in kept.iter().chain(rejections.iter().map(|r| &r.doc)) {
        if let Some(at) = delivered.get_mut(i) {
            *at = false;
        }
    }
    note_delivered(metrics, id, &delivery_unit.rows, &delivered);
    for mut r in rejections {
        queue.answered(&mut delivery_unit.rows, &mut r);
        delivery_unit.carried.push(r);
    }
    let mut rows: Vec<OwnedRecord> = kept
        .iter()
        .filter_map(|&i| delivery_unit.rows.get_mut(i).map(std::mem::take))
        .collect();
    rows.shrink_to_fit();
    // In one call, so that the records of a batch stay in one chunk.
    let carried = delivery_unit.carried.iter_mut().flat_map(|r| &mut r.record);
    crate::io::own_sources(rows.iter_mut().chain(carried));
    if let Some(held) = &mut delivery_unit.held {
        held.why = kept.iter().filter_map(|&i| held.why.get(i).cloned()).collect();
    }
    queue.release(&mut delivery_unit, &rows);
    DeliveryUnit { rows, ..delivery_unit }
}

/// `delivery_unit`, which was not delivered, to be sent again once its own wait is over. Each failure doubles the wait.
fn failed(mut delivery_unit: DeliveryUnit) -> (Instant, DeliveryUnit) {
    let retry = delivery_unit.retry.map_or(RETRY_MIN, |r| (r * 2).min(RETRY_MAX));
    delivery_unit.retry = Some(retry);
    (Instant::now() + retry, delivery_unit)
}

/// Whether a delivery unit that was not delivered is still out or waiting to be sent again.
fn failing(owner: &HashMap<BatchId, Owed>, again: &[(Instant, DeliveryUnit)]) -> bool {
    owner.values().any(|o| o.delivery_unit.retry.is_some()) || again.iter().any(|(_, u)| u.retry.is_some())
}

/// Take every sent-but-unacknowledged batch back to be sent again. The pacing model is told of each, so it no longer
/// counts it in flight; a destination that failed whole says nothing of the path, so none is lost.
fn take_back_all(queue: &Queue, ledger: &mut Ledger, again: &mut Vec<(Instant, DeliveryUnit)>) {
    let Ledger { owed, pacer, .. } = ledger;
    for (_, o) in owed.drain() {
        if let (Some(p), Some(paced)) = (pacer.as_mut(), o.paced) {
            p.abandoned(queue, paced, 0, false);
        }
        again.push(failed(o.delivery_unit));
    }
}

/// Gives up the delivery units of `again` that hold borrowed memory, once another queue wants it: every one while the
/// destination is down, and otherwise those that the destination has refused for its stall threshold. Each one's reader
/// has its source read it again. A stopping queue gives back what it holds when it stops.
fn give_up_borrowed(queue: &Queue, name: &str, again: &mut Vec<(Instant, DeliveryUnit)>) {
    let down = queue.is_down();
    if !queue.account.wanted(down) || queue.phase() != Phase::Running {
        return;
    }
    let refused = |u: &DeliveryUnit| u.held.as_ref().is_some_and(|h| h.since.elapsed() >= queue.stall_after);
    let mut given_up = 0;
    for (_, unit) in again.extract_if(.., |(_, u)| u.grant.borrows() && (down || refused(u))) {
        let rows = unit.rows.iter().map(OwnedRecord::rows).sum::<u64>() + unit.carried.len() as u64;
        // Before the report: its source may read again on it.
        drop(unit.grant);
        unit.to.send(Report::GivenUp {
            batch: unit.batch,
            rows,
        });
        given_up += rows;
    }
    if given_up > 0 {
        queue.wake_for_room();
        tracing::info!(
            name: "gave_up_records", target: "destinations",
            destination = name,
            rows = given_up,
            "a destination that is not taking records gave back the memory of its waiting records, which another destination needs"
        );
    }
}

/// Block the source of each delivery unit still outstanding: none of them will be acknowledged. Told once per delivery
/// unit; a reader blocked already stays blocked.
fn abandon<'a>(units: impl Iterator<Item = &'a DeliveryUnit>) {
    for unit in units {
        unit.to.send(Report::Block(
            BlockCause::Waiting,
            super::undeliverable(&"destination stopped with this batch undelivered"),
        ));
    }
}

/// Count a failure, mark the destination unhealthy, and log the stall when it is due. This thread owns the client, so
/// it is the only writer of `smeltr_destination_healthy` and `smeltr_destination_stalls_total`.
fn note_stall(queue: &Queue, metrics: &MetricsHandle, id: DestId, name: &str, why: String) {
    let label = id.to_string();
    metrics.incr("smeltr_destination_stalls_total", &[("destination", label.as_str())], 1);
    metrics.gauge("smeltr_destination_healthy", &[("destination", label.as_str())], 0.0);
    let mut stall = queue.stall.lock();
    let stall = stall.get_or_insert_with(Stall::begin);
    stall.failing.fail(why);
    log_stall(stall, name);
}

/// Log why the destination `name` is stalled, when that is due.
fn log_stall(stall: &mut Stall, name: &str) {
    crate::retry_failed!(
        stall.failing.due(),
        name: "stalled", target: "destinations",
        "a destination is not taking records: the worker keeps trying until it does. Nothing is committed past the \
         records waiting for it, and each source that sends to it stops reading once its queue is full.",
        destination = name
    );
}

/// Mark the destination down as soon as its client says it reaches nothing, without waiting for a send to fail, and
/// up again once the client says it reaches a broker, unless a failed send has marked it down since. Batches in flight
/// stay with the client: it is still sending them, and only a failed send takes them back.
fn note_cut_off(
    queue: &Queue,
    metrics: &MetricsHandle,
    id: DestId,
    name: &str,
    error: Option<String>,
    cut_off: &mut bool,
    backoff: &mut Duration,
) {
    let mut stalled = queue.stall.lock();
    let failing = stalled.as_mut().filter(|s| s.failing.why().is_some());
    match (error, failing) {
        // On the stall, not `cut_off`: a send that succeeded clears the stall while the client may still say it reaches
        // nothing.
        (Some(e), None) => {
            drop(stalled);
            *cut_off = true;
            note_stall(queue, metrics, id, name, e);
        }
        // The client tries by itself, so nothing here counts its tries. A failed send's stall is told by its retries.
        (Some(e), Some(stall)) if *cut_off => {
            stall.failing.hold(e);
            log_stall(stall, name);
        }
        (None, _) if *cut_off => {
            *cut_off = false;
            drop(stalled);
            clear_stall(queue, metrics, id, name, backoff);
        }
        _ => {}
    }
}

/// Report the requests the destination has open. This thread owns the client, so it is the only
/// writer of `smeltr_destination_in_flight`. A destination that reports no figure leaves the series absent rather than
/// publishing a zero, which would read as a stalled destination.
fn note_concurrency(metrics: &MetricsHandle, id: DestId, now: Option<usize>, reported: &mut Option<usize>) {
    let Some(level) = now else { return };
    if *reported == Some(level) {
        return;
    }
    *reported = Some(level);
    let label = id.to_string();
    metrics.gauge(
        "smeltr_destination_in_flight",
        &[("destination", label.as_str())],
        level as f64,
    );
}

/// Report the memory the destination's open files hold, written on change.
fn note_open(metrics: &MetricsHandle, id: DestId, now: Option<usize>, reported: &mut Option<usize>) {
    let Some(bytes) = now else { return };
    if *reported == Some(bytes) {
        return;
    }
    *reported = Some(bytes);
    let label = id.to_string();
    metrics.gauge(
        "smeltr_destination_open_bytes",
        &[("destination", label.as_str())],
        bytes as f64,
    );
}

/// Publish how many rows the destination refused and keeps, wherever each is: waiting to be handed over again, or
/// handed over. The leader reads it to know which workers a capture at this destination has held rows
/// to wait for.
fn note_kept(
    metrics: &MetricsHandle,
    id: DestId,
    ledger: &Ledger,
    again: &[(Instant, DeliveryUnit)],
    reported: &mut Option<u64>,
) {
    // A DLQ's carrier stands for its riders too: each is a row of its own.
    let held = |u: &DeliveryUnit| match u.held {
        Some(_) => u.rows.iter().map(OwnedRecord::rows).sum(),
        None => 0,
    };
    let kept = again
        .iter()
        .map(|(_, u)| u)
        .chain(ledger.owed.values().map(|o| &o.delivery_unit))
        .map(held)
        .sum::<u64>();
    if *reported == Some(kept) {
        return;
    }
    *reported = Some(kept);
    let label = id.to_string();
    metrics.gauge(
        "smeltr_destination_held_rows",
        &[("destination", label.as_str())],
        kept as f64,
    );
}

/// The shortest gap between two writes of the queue's fill. The loop turns every [`POLL_INTERVAL`], far oftener than
/// any heartbeat reads: without a floor a busy destination would take the registry's lock two hundred times a second
/// to publish a number nobody has asked for yet. Well under the heartbeat interval, so what a beat reads is current.
const QUEUE_SAMPLE_FLOOR: Duration = Duration::from_millis(25);

/// Publish what the queue holds. A level, not a count: the leader reads it off the freshest heartbeat, because a level
/// summed over a window is not a number anything means.
///
/// Read at most once per [`QUEUE_SAMPLE_FLOOR`], and written only where it moved since the last write -- so an idle
/// destination costs one lock every floor and no write at all. `last` is what went out, so the floor delays a
/// change by at most its own length and never drops one.
fn note_queue(metrics: &MetricsHandle, id: DestId, queue: &Queue, last: &mut Option<usize>, at: &mut Instant) {
    if at.elapsed() < QUEUE_SAMPLE_FLOOR {
        return;
    }
    *at = Instant::now();
    let held = queue.units_held();
    if *last == Some(held) {
        return;
    }
    *last = Some(held);
    let label = id.to_string();
    metrics.gauge(
        "smeltr_destination_queue_bytes",
        &[("destination", label.as_str())],
        held as f64,
    );
}

/// State what this queue may hold. Reported beside the fill because a fill alone says nothing: 6 MB is most of a
/// Kafka queue and a rounding error against a destination that states a larger one.
///
/// Written at [`Egress::start`], and again each time the pacing model moves a paced queue's budget. Every beat
/// carries it on between: a gauge reports its current value whether or not it was written since
/// (`Metrics::peek_delta`).
fn note_queue_budget(metrics: &MetricsHandle, id: DestId, queue: &Queue) {
    let label = id.to_string();
    metrics.gauge(
        "smeltr_destination_queue_budget_bytes",
        &[("destination", label.as_str())],
        queue.budget() as f64,
    );
}

/// Counts the rows `delivered` marks, and their bytes, as delivered: the destination acknowledged them. A row it
/// refused or has not yet acknowledged is not counted. A row salvaged to the DLQ is counted salvaged here, once the DLQ
/// takes it.
fn note_delivered(metrics: &MetricsHandle, id: DestId, rows: &[OwnedRecord], delivered: &[bool]) {
    let label = id.to_string();
    let (mut count, mut bytes, mut salvaged) = (0u64, 0u64, 0u64);
    for row in rows.iter().zip(delivered).filter(|(_, d)| **d).map(|(row, _)| row) {
        count += 1;
        bytes += row.sent_bytes() as u64;
        if row.salvaged {
            salvaged += row.rows();
        }
    }
    let labels = [("destination", label.as_str())];
    if count > 0 {
        metrics.incr("smeltr_rows_delivered_total", &labels, count);
    }
    if bytes > 0 {
        metrics.incr("smeltr_bytes_delivered_total", &labels, bytes);
    }
    if salvaged > 0 {
        metrics.incr("smeltr_rows_salvaged_total", &labels, salvaged);
    }
}

/// Mark the destination healthy again. Called before the batch is reported: a reader released by that report may read
/// the gauge, and it must not see the stalled value of a send that has already succeeded.
fn clear_stall(queue: &Queue, metrics: &MetricsHandle, id: DestId, name: &str, backoff: &mut Duration) {
    *backoff = RETRY_MIN;
    let label = id.to_string();
    metrics.gauge("smeltr_destination_healthy", &[("destination", label.as_str())], 1.0);
    crate::recovered!(
        queue.stall.lock().take().and_then(|mut stall| stall.failing.clear()),
        name: "recovered", target: "destinations",
        "a destination recovered",
        destination = name
    );
}

/// One transform thread's view of one destination: `send` hands rows to the destination as one delivery unit. It
/// holds no rows between calls, and hears nothing back: what becomes of a delivery unit goes to its lane.
pub struct EgressHandle {
    queue: Arc<Queue>,
}

impl EgressHandle {
    /// Room for a delivery unit of `rows`, with what sending them holds, taken now, or `None` while there is none: the
    /// rows wait for room, which is asked for again once it is given back. `TooLarge` is a delivery unit that could
    /// never fit: the caller hands it over in parts that do. `claim` is as in [`Queue::try_take`].
    pub fn try_take(&self, rows: &[OwnedRecord], claim: &mut Option<Claim>) -> Result<Option<MemoryGrant>, TooLarge> {
        self.queue.try_take(rows, claim)
    }

    /// Hand `batch`'s rows, with the room taken for them, to the destination as one delivery unit whose answer goes to
    /// `to`. Never waits on the network. The caller has reported the delivery unit to `to`'s reader first.
    pub fn send(
        &mut self,
        batch: BatchId,
        mut rows: Vec<OwnedRecord>,
        room: MemoryGrant,
        to: &Reports,
    ) -> Result<(), IoError> {
        // A list that grew one row at a time has spare room for up to as many rows again.
        rows.shrink_to_fit();
        let Some(opened) = self.queue.opened.get().filter(|_| self.queue.phase() != Phase::Closed) else {
            return Err(IoError::transient("destination is shutting down"));
        };
        let delivery_unit = DeliveryUnit {
            to: to.clone(),
            batch,
            grant: room,
            rows,
            held: None,
            carried: Vec::new(),
            retry: None,
        };
        hand_over(&self.queue, &*opened.destination, delivery_unit);
        Ok(())
    }

    /// How long a batch may wait for room before the wait is a stall, reported as a block.
    pub fn stall_after(&self) -> Duration {
        self.queue.stall_after
    }

    /// Whether the destination has failed or throttled, and taken no records, for its stall threshold.
    pub(crate) fn is_down(&self) -> bool {
        self.queue.is_down()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id::SourceId;
    use crate::logs::tried;
    use crate::memory_bank::MemoryBank;
    use crate::plan::fields::SourceMeta;
    use crate::runtime::handoff::Handoff;
    use crate::runtime::{Lane, Outcomes, ParkedTake, Processed, SourceFacts, Waiting};

    const STALL_AFTER: Duration = Duration::from_secs(30);

    /// Long enough for the egress thread to have looked at its destination several times.
    const SETTLED: Duration = Duration::from_millis(50);

    /// What one of `rows` holds.
    const ROW: usize = std::mem::size_of::<OwnedRecord>();

    fn rows(count: usize) -> Vec<OwnedRecord> {
        vec![OwnedRecord::default(); count]
    }

    /// One row with at least as many bytes as `count` of `rows`, and at most a quarter more.
    fn large_row(count: usize) -> [OwnedRecord; 1] {
        [OwnedRecord {
            value: vec![0; (count - 1) * ROW],
            ..OwnedRecord::default()
        }]
    }

    /// A bank with room for `count` of `rows`.
    fn bank(count: usize) -> Arc<MemoryBank> {
        MemoryBank::new(count * ROW)
    }

    /// A delivery unit of `count` rows on `queue`, with the room taken for it.
    fn delivery_unit(queue: &Queue, count: usize) -> DeliveryUnit {
        let rows = rows(count);
        let grant = queue
            .try_take(&rows, &mut None)
            .expect("it fits the account")
            .expect("there is room");
        DeliveryUnit {
            to: crate::runtime::handoff::reports(crate::core::id::SourceId::new(0), Arc::new(Ready::new()).lane()).0,
            batch: 0,
            rows,
            grant,
            held: None,
            carried: Vec::new(),
            retry: None,
        }
    }

    /// An answer that comes while its send has not returned waits for the send, and is taken once the send records
    /// its delivery unit as owed.
    #[test]
    fn an_answer_before_its_send_returns_waits_for_the_send() {
        let queue = queue(100, &bank(100), 100);
        let mut ledger = Ledger::default();
        let local = ledger.begin(10);
        let answer = BatchCompletion::answered(local, Vec::new());
        ledger.sending.get_mut(&local).expect("its send has begun").1 = Some(answer);
        assert!(ledger.early.is_empty());
        ledger.sent(local, delivery_unit(&queue, 10), Vec::new());
        assert!(ledger.owed.contains_key(&local));
        assert_eq!(ledger.early.iter().map(|c| c.batch).collect::<Vec<_>>(), [local]);
    }

    /// A hand-over that failed leaves nothing of it owed or in flight.
    #[test]
    fn a_failed_hand_over_leaves_nothing_owed() {
        let queue = queue(100, &bank(100), 100);
        let mut ledger = Ledger::default();
        let local = ledger.begin(10);
        ledger.unsent(&queue, local);
        assert!(ledger.sending.is_empty() && ledger.owed.is_empty());
        assert_ne!(ledger.begin(10), local, "each send has an id of its own");
    }

    /// A destination that takes everything.
    fn fake() -> Box<dyn Destination> {
        Box::new(crate::fake::FakeDestination::new())
    }

    /// A lane that found no room at a destination that had not opened is run again once it opens.
    #[test]
    fn opening_wakes_a_lane_waiting_for_room() {
        let ready = Arc::new(Ready::new());
        let waiting = ready.lane();
        while ready.next(Duration::ZERO).is_some() {}
        let queue = Queue::new(100 * ROW, STALL_AFTER, bank(100).open(100 * ROW));
        *queue.pool.lock() = Some(ready.clone());
        assert!(
            matches!(queue.try_take(&rows(1), &mut None), Ok(None)),
            "it has not opened"
        );
        waiting.wait_for_room();

        queue.open(fake());
        assert_eq!(ready.next(Duration::ZERO), Some(waiting.lane()));
        assert!(matches!(queue.try_take(&rows(1), &mut None), Ok(Some(_))));
    }

    /// Take room for a delivery unit of `count` rows and keep it, as one handed over and not yet answered.
    fn queued(queue: &Queue, count: usize) {
        let unit = delivery_unit(queue, count);
        queue.ledger.lock().waits.push(unit);
    }

    /// The oldest delivery unit kept is acknowledged: what it holds goes back.
    fn acknowledge(queue: &Queue) {
        let mut unit = queue.ledger.lock().waits.remove(0);
        queue.release(&mut unit, &[]);
    }

    /// A queue with a budget and a reserve for so many of `rows`.
    fn queue(budget: usize, bank: &Arc<MemoryBank>, reserve: usize) -> Queue {
        opened(budget, bank.open(reserve * ROW), fake())
    }

    /// A queue whose destination has opened.
    fn opened(budget: usize, account: Arc<MemoryAccount>, destination: Box<dyn Destination>) -> Queue {
        let queue = Queue::new(budget * ROW, STALL_AFTER, account);
        queue.open(destination);
        queue
    }

    fn room(queue: &Queue, count: usize) -> bool {
        matches!(queue.try_take(&rows(count), &mut None), Ok(Some(_)))
    }

    #[test]
    fn a_queue_takes_room_from_its_reserve_then_its_bank_and_gives_it_back_on_acknowledgment() {
        let bank = bank(4 + 10);
        let queue = queue(100, &bank, 4);
        queued(&queue, 6);
        assert_eq!(bank.borrowed(), 2 * ROW, "the reserve first, then the bank");
        queued(&queue, 8);
        assert_eq!(bank.borrowed(), 10 * ROW);
        assert!(!room(&queue, 1), "the account holds all it may");
        acknowledge(&queue);
        assert_eq!(
            bank.borrowed(),
            8 * ROW,
            "the first unit's reserve and 2 borrowed went back"
        );
        assert!(room(&queue, 6));
    }

    #[test]
    fn a_stalled_queue_holds_no_more_than_its_budget_and_leaves_the_rest_to_others() {
        let bank = bank(2 + 2 + 20);
        let stalled = queue(12, &bank, 2);
        let other = queue(100, &bank, 2);
        queued(&stalled, 6);
        queued(&stalled, 6);
        assert!(!room(&stalled, 1), "at its budget");
        assert_eq!(bank.borrowed(), 10 * ROW);
        queued(&other, 2 + 10);
        assert_eq!(bank.borrowed(), 20 * ROW, "the rest of the bank is the other's");
    }

    /// A queue's share is its reserve and an equal part of what may be borrowed among the queues that borrow. It bounds
    /// what the queue holds, and no take goes past it.
    #[test]
    fn a_queues_share_is_an_equal_part_of_what_may_be_borrowed_and_bounds_its_takes() {
        let bank = bank(20);
        let greedy = queue(100, &bank, 0);
        let other = queue(100, &bank, 0);
        queued(&greedy, 16);
        assert_eq!(greedy.share(), 20 * ROW, "the only one borrowing");
        assert_eq!(other.share(), 10 * ROW);
        queued(&other, 1);
        assert_eq!(greedy.share(), 10 * ROW);
        assert!(!room(&other, 6), "the bank has 3 left");
        assert!(!room(&greedy, 1), "above its share, it takes nothing");
        acknowledge(&greedy);
        assert!(room(&other, 6), "the other takes what was given back");
    }

    #[test]
    fn a_paced_queue_holds_what_its_budget_says_and_moves_with_it() {
        let queue = queue(100, &bank(100), 100);
        let _ = queue.paced.set(4 * ROW);
        queue.set_budget(4 * ROW);
        queued(&queue, 4);
        assert!(!room(&queue, 1), "one batch is the budget");
        queue.set_budget(12 * ROW);
        queued(&queue, 8);
        queue.set_budget(4 * ROW);
        assert!(!room(&queue, 1), "above the budget: it drains to it");
        acknowledge(&queue);
        assert!(!room(&queue, 1), "8 held is still above it");
        acknowledge(&queue);
        assert!(room(&queue, 4));
    }

    /// A queued delivery unit's list holds no more than its rows, which is all its room was taken for.
    #[test]
    fn a_queued_delivery_unit_has_no_spare_room_in_its_list() {
        let queue = Arc::new(queue(100, &bank(100), 100));
        let mut grown = Vec::with_capacity(8);
        grown.extend(rows(5));
        let room = queue
            .try_take(&grown, &mut None)
            .unwrap()
            .expect("an empty queue has room");
        let to = crate::runtime::handoff::reports(crate::core::id::SourceId::new(0), Arc::new(Ready::new()).lane()).0;
        EgressHandle { queue: queue.clone() }.send(0, grown, room, &to).unwrap();
        let ledger = queue.ledger.lock();
        let owed = ledger.owed.values().next().expect("the destination owes an answer");
        let list = &owed.delivery_unit.rows;
        assert_eq!((list.len(), list.capacity()), (5, 5));
    }

    /// Room taken counts against the budget before it is queued, so threads taking at once cannot each pass it; room
    /// dropped unqueued gives itself back.
    #[test]
    fn room_taken_and_not_yet_queued_counts_against_the_budget() {
        let queue = queue(100, &bank(100), 100);
        let _ = queue.paced.set(4 * ROW);
        queue.set_budget(4 * ROW);
        let first = queue
            .try_take(&rows(4), &mut None)
            .unwrap()
            .expect("an empty queue has room");
        assert!(
            queue.try_take(&rows(4), &mut None).unwrap().is_none(),
            "the first is not queued yet, but holds the budget"
        );
        drop(first);
        assert!(
            queue.try_take(&rows(4), &mut None).unwrap().is_some(),
            "dropped, it gave the budget back"
        );
    }

    /// A destination whose senders hold the given bytes of its queue's account.
    struct Senders(Arc<AtomicUsize>);

    impl Senders {
        fn holding(bytes: usize) -> Senders {
            Senders(Arc::new(AtomicUsize::new(bytes)))
        }
    }

    impl Destination for Senders {
        fn send(&self, _: BatchId, _: &[OwnedRecord]) -> Result<Vec<crate::io::Rejection>, crate::io::Unsent> {
            Ok(Vec::new())
        }

        fn poll_completions(&self) -> Result<Vec<crate::io::BatchCompletion>, crate::io::IoError> {
            Ok(Vec::new())
        }

        fn senders_held(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    /// A destination that writes files, which refuses a row only as it is handed over.
    struct Files;

    impl Destination for Files {
        fn send(&self, _: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent> {
            let mut refused = Rejection::of(rows, 0, "no such column");
            crate::io::own_sources(&mut refused.record);
            Ok(vec![refused])
        }

        fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
            Ok(Vec::new())
        }

        fn open_bytes(&self) -> Option<usize> {
            Some(0)
        }
    }

    /// `count` rows made from `count` source records of 4 KiB each, and the poll those records share.
    fn polled(count: usize) -> (Vec<OwnedRecord>, std::sync::Weak<crate::io::RecordChunk>) {
        let mut made = rows(count);
        let mut poll = crate::io::RecordChunkBuilder::new(&[], count * 4096);
        for _ in 0..count {
            poll.push(&[&[b'x'; 4096]], &[]);
        }
        let chunk = Arc::new(poll.into_chunk());
        for (at, row) in (0..).zip(made.iter_mut()) {
            let record = SourceRecord {
                chunk: chunk.clone(),
                row: at,
            };
            row.source = Some(crate::io::SourceRow { record, nth: 0 });
        }
        (made, Arc::downgrade(&chunk))
    }

    /// Rows that did not land are sent again with their own source records and not their whole poll, so the rest of
    /// the batch counts as delivered. A refusal carried with them keeps its own too, in the same chunk.
    #[test]
    fn rows_sent_again_keep_only_their_own_source_records() {
        let (made, poll) = polled(100);
        let queue = queue(1_000_000, &MemoryBank::new(1_000_000), 0);
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test");
        let mut unit = delivery_unit(&queue, 0);
        unit.grant = queue.try_take(&made, &mut None).unwrap().expect("there is room");
        unit.rows = made;
        let refused = Rejection {
            record: None,
            ..Rejection::of(&[], 7, "no such column")
        };
        let rest = remainder(&queue, &metrics, DestId::new(0), unit, vec![refused], &[40]);
        assert!(poll.upgrade().is_none(), "one row keeps the whole poll");
        let held = rest.grant.bytes();
        assert!((2 * 4096..6 * 4096).contains(&held), "{held} counted");
        let chunk = |row: &OwnedRecord| row.source.as_ref().unwrap().record.chunk.clone();
        let carried = rest.carried[0].record.as_ref().unwrap();
        assert!(Arc::ptr_eq(&chunk(&rest.rows[0]), &chunk(carried)));
    }

    /// Rows wait for their file to be committed without the source records they were made from. The row refused as they
    /// were handed over keeps its own, copied out of its poll and counted.
    #[test]
    fn rows_waiting_for_a_file_keep_only_refused_source_records() {
        let (made, poll) = polled(100);
        let queue = opened(1_000_000, MemoryBank::new(1_000_000).open(0), Box::new(Files));
        let mut unit = delivery_unit(&queue, 0);
        unit.grant = queue.try_take(&made, &mut None).unwrap().expect("there is room");
        assert!(unit.grant.bytes() > 100 * 4096);
        unit.rows = made;
        hand_over(&queue, &Files, unit);

        let ledger = queue.ledger.lock();
        let owed = ledger.owed.values().next().expect("the destination owes an answer");
        let unit = &owed.delivery_unit;
        let keeps: Vec<bool> = unit.rows.iter().map(|row| row.source.is_some()).collect();
        assert_eq!(keeps, (0..100).map(|i| i == 0).collect::<Vec<_>>());
        let held = unit.grant.bytes();
        assert!(
            (100 * ROW + 4096..100 * ROW + 3 * 4096).contains(&held),
            "{held} counted"
        );
        assert!(poll.upgrade().is_none(), "the refusal keeps the whole poll");
    }

    #[test]
    fn a_phase_that_came_since_it_was_read_ends_a_sleep_at_once() {
        const SLEEP: Duration = Duration::from_secs(10);
        let queue = queue(100, &bank(100), 100);
        let seen = queue.phase();
        for phase in [Phase::Finishing, Phase::Closed] {
            queue.enter(phase);
            let began = Instant::now();
            queue.sleep(seen, SLEEP);
            assert!(began.elapsed() < SLEEP);
        }
    }

    #[test]
    fn what_the_senders_hold_narrows_the_share() {
        let bank = bank(4 + 16);
        let account = bank.open(4 * ROW);
        let senders = account.try_take(12 * ROW).unwrap().expect("room for two senders");
        assert_eq!(bank.borrowed(), (12 - 4) * ROW, "the reserve first");
        let queue = opened(100, account, Box::new(Senders::holding(12 * ROW)));
        assert_eq!(
            queue.share(),
            (20 - 12) * ROW,
            "what the senders hold is not the queue's to hold"
        );
        queued(&queue, 8);
        drop(senders);
        assert_eq!(
            bank.borrowed(),
            8 * ROW,
            "the senders end with the destination; the unit still borrows its 8"
        );
    }

    /// What sending a delivery unit holds is taken with its rows, in its one grant: so a delivery unit is queued only
    /// with room for its own sending, and one whose rows and sending its account could never hold together is too
    /// large.
    #[test]
    fn a_delivery_unit_takes_what_its_sending_holds_with_its_rows() {
        let bank = bank(4 + 1);
        let mut queue = queue(100, &bank, 4);
        queue.opened.get_mut().expect("it opened").sending = Some(Arc::new(crate::io::held_bytes));
        assert_eq!(
            queue.try_take(&rows(3), &mut None).map(|g| g.is_some()),
            Err(TooLarge {
                bytes: 6 * ROW,
                most: 5 * ROW
            }),
            "its 3 rows and the 3 that sending them holds are more than the account's 5"
        );
        queued(&queue, 2);
        assert_eq!(bank.borrowed(), 0, "its 2 and their sending's 2, of the reserve");
        assert!(!room(&queue, 1), "a second needs 2, and 1 is left");
        acknowledge(&queue);
        assert!(
            room(&queue, 2),
            "acknowledged, its sending's room came back with its rows'"
        );
    }

    /// The budget is counted in what the delivery units hold of the account, as the pacing model is told: their rows
    /// and their sending. What the queue reports holding is that same count.
    #[test]
    fn a_paced_budget_counts_what_the_delivery_units_hold_with_their_sending() {
        let mut queue = queue(100, &bank(100), 100);
        queue.opened.get_mut().expect("it opened").sending =
            Some(Arc::new(|rows: &[OwnedRecord]| 3 * crate::io::held_bytes(rows)));
        let _ = queue.paced.set(8 * ROW);
        queue.set_budget(8 * ROW);
        queued(&queue, 2);
        assert_eq!(
            queue.units_held(),
            8 * ROW,
            "the budget counts its 2 rows and the 6 their sending holds"
        );
        assert!(!room(&queue, 1), "2 rows and their sending fill the budget of 8");
        acknowledge(&queue);
        assert_eq!(queue.units_held(), 0);
    }

    #[test]
    fn a_unit_larger_than_its_account_could_ever_hold_is_too_large() {
        let bank = bank(4 + 6);
        let queue = queue(100, &bank, 4);
        assert_eq!(
            queue.try_take(&rows(11), &mut None).map(|g| g.is_some()),
            Err(TooLarge {
                bytes: 11 * ROW,
                most: 10 * ROW
            }),
            "more than its reserve and all it may borrow"
        );
        queued(&queue, 5);
        assert_eq!(
            queue.try_take(&rows(11), &mut None).map(|g| g.is_some()),
            Err(TooLarge {
                bytes: 11 * ROW,
                most: 10 * ROW
            }),
            "too large whatever is held"
        );
    }

    /// Traffic can keep the extra senders busy, so several rows that do not fit beside them count as too large, and go
    /// in parts. A single row cannot be split, so it waits until the extra senders end.
    #[test]
    fn only_a_single_row_waits_for_the_senders_to_end() {
        let bank = bank(4 + 16);
        let account = bank.open(4 * ROW);
        let sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let held = Arc::new(AtomicUsize::new(6 * ROW));
        let queue = opened(100, account, Box::new(Senders(held.clone())));
        assert_eq!(
            queue.try_take(&rows(15), &mut None).map(|g| g.is_some()),
            Err(TooLarge {
                bytes: 15 * ROW,
                most: 14 * ROW
            }),
            "the sender has 6 of the 20"
        );
        assert!(room(&queue, 14), "what fits beside the sender goes at once");
        let more = queue
            .account
            .try_take(14 * ROW)
            .unwrap()
            .expect("room for more senders");
        held.store(20 * ROW, Ordering::Relaxed);
        assert!(
            queue.try_take(&rows(2), &mut None).is_err(),
            "two rows can go one at a time"
        );
        assert!(matches!(queue.try_take(&rows(1), &mut None), Ok(None)), "one row waits");
        drop((sender, more));
        held.store(0, Ordering::Relaxed);
        assert!(room(&queue, 1), "the senders ended");
        assert!(room(&queue, 15), "and left all their room");
    }

    /// While a row's claim waits, no other queue borrows. The claim ends once the row has its room.
    #[test]
    fn a_row_that_does_not_fit_beside_the_senders_claims_its_room() {
        let mut claim = None;
        let bank = bank(20);
        let (account, neighbor) = (bank.open(0), queue(100, &bank, 0));
        let sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let held = Arc::new(AtomicUsize::new(6 * ROW));
        let queue = opened(100, account, Box::new(Senders(held.clone())));
        assert!(
            matches!(queue.try_take(&large_row(15), &mut claim), Ok(None)),
            "14 are free"
        );
        assert!(sender.claimed(), "so the sender ends");
        assert!(!room(&neighbor, 1), "nobody else borrows");
        assert!(!room(&queue, 1), "nor does the queue's other traffic");
        assert!(
            matches!(queue.try_take(&large_row(15), &mut claim), Ok(None)),
            "it waits on"
        );
        drop(sender);
        held.store(0, Ordering::Relaxed);
        assert!(
            matches!(queue.try_take(&large_row(15), &mut claim), Ok(Some(_))),
            "the sender ended"
        );
        assert!(room(&neighbor, 1), "the claim ended");
    }

    /// A lane on which nothing is parked.
    fn lane() -> Lane {
        let ready = Arc::new(Ready::new());
        Lane::new(
            SourceId::new(0),
            Arc::new(SourceFacts {
                name: None,
                meta: SourceMeta::KAFKA,
                writers: None,
            }),
            Handoff::watched(ready.lane(), 1),
            Vec::new(),
            crate::runtime::handoff::reports(SourceId::new(0), ready.lane()).0,
        )
    }

    /// Asks `queue`, which has no room for `rows`, and parks them on `lane`.
    fn park(lane: &Lane, queue: &Queue, batch: BatchId, rows: Vec<OwnedRecord>) {
        let mut claim = None;
        assert!(matches!(queue.try_take(&rows, &mut claim), Ok(None)), "no room");
        let waiting = Waiting {
            dest: DestId::new(0),
            rows: rows.len(),
            since: Instant::now(),
            stall_after: STALL_AFTER,
            hold_reported: false,
        };
        let processed = Processed {
            dests: vec![DestId::new(0)],
            rows: [(DestId::new(0), rows)].into_iter().collect(),
            outcomes: Outcomes::default(),
        };
        lane.park_waiting(batch, Vec::new(), waiting, false, Some(processed), claim);
    }

    /// The parked batch `lane` hands over now, if `queue` has room for it.
    fn handed_over(lane: &Lane, queue: &Queue) -> Option<BatchId> {
        match lane.take_parked(|_, rows, claim| queue.try_take(rows, claim)) {
            ParkedTake::Batch(batch, _) => Some(batch.batch),
            _ => None,
        }
    }

    /// Another transform thread parks a batch in front of one with a claim. Only the first batch asks for room, so the
    /// claim ends, and the row behind asks for its room again after it.
    #[test]
    fn a_batch_parked_in_front_of_a_large_row_goes_first_and_the_row_after_it() {
        let bank = bank(20);
        let (account, neighbor) = (bank.open(0), queue(100, &bank, 0));
        let sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let held = Arc::new(AtomicUsize::new(6 * ROW));
        let queue = opened(100, account, Box::new(Senders(held.clone())));
        let lane = lane();
        park(&lane, &queue, 1, large_row(15).to_vec());
        assert!(!room(&neighbor, 1), "its claim waits");
        park(&lane, &queue, 2, rows(2));
        assert!(room(&neighbor, 1), "its claim ended");
        drop(sender);
        held.store(0, Ordering::Relaxed);
        assert_eq!(handed_over(&lane, &queue), Some(2));
        assert_eq!(handed_over(&lane, &queue), Some(1));
        assert_eq!(handed_over(&lane, &queue), None, "both are handed over");
    }

    /// Other queues that borrow leave this one its share, so its rows must fit in what the extra senders leave of that.
    #[test]
    fn rows_that_do_not_fit_beside_the_senders_in_the_queues_share_are_split_or_claim_their_room() {
        let mut claim = None;
        let bank = bank(20);
        let (account, neighbor) = (bank.open(0), queue(100, &bank, 0));
        let _sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let queue = opened(100, account, Box::new(Senders(Arc::new(AtomicUsize::new(6 * ROW)))));
        let _borrowed = neighbor.try_take(&rows(1), &mut None).unwrap().expect("there is room");
        assert!(queue.try_take(&rows(5), &mut None).is_err(), "4 of its 10 are left");
        assert!(
            matches!(queue.try_take(&large_row(5), &mut claim), Ok(Some(_))),
            "its claim takes it past the share"
        );
    }

    /// A row that needs its queue's reserve as well as all that may be borrowed makes no claim: the queue's other rows
    /// go on through the reserve, so the claim could keep every other queue from borrowing for good.
    #[test]
    fn a_row_that_needs_the_reserve_has_no_claim() {
        let mut claim = None;
        let bank = bank(4 + 16);
        let (account, neighbor) = (bank.open(4 * ROW), queue(100, &bank, 0));
        let _sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let queue = opened(100, account, Box::new(Senders(Arc::new(AtomicUsize::new(6 * ROW)))));
        assert!(matches!(queue.try_take(&large_row(14), &mut claim), Ok(None)));
        assert!(claim.is_none() && room(&neighbor, 1));
    }

    #[test]
    fn a_row_waiting_on_a_destination_that_is_down_has_no_claim() {
        let mut claim = None;
        let bank = bank(20);
        let (account, neighbor) = (bank.open(0), queue(100, &bank, 0));
        let _sender = account.try_take(6 * ROW).unwrap().expect("room for a sender");
        let queue = opened(100, account, Box::new(Senders(Arc::new(AtomicUsize::new(6 * ROW)))));
        assert!(matches!(queue.try_take(&large_row(15), &mut claim), Ok(None)));
        assert!(!room(&neighbor, 1), "its claim waits");
        take_down(&queue);
        assert!(
            matches!(queue.try_take(&large_row(15), &mut claim), Ok(None)),
            "the row still waits"
        );
        assert!(room(&neighbor, 1), "its claim does not");
    }

    /// Nothing is acknowledged as a sender ends, so its queue wakes the lanes that wait for the memory it gave back.
    #[test]
    fn a_sender_that_ends_wakes_a_lane_waiting_for_room() {
        const WITHIN: Duration = Duration::from_secs(5);
        let ready = Arc::new(Ready::new());
        let held = Arc::new(AtomicUsize::new(ROW));
        let _egress = Egress::start(
            DestId::new(0),
            "d",
            Box::new(Senders(held.clone())),
            STALL_AFTER,
            ROW,
            bank(1).open(0),
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test"),
        )
        .with_pool(ready.clone());
        let waiting = ready.lane();
        while ready.next(SETTLED).is_some() {}
        waiting.wait_for_room();
        assert_eq!(ready.next(SETTLED), None, "the sender still holds its memory");
        held.store(0, Ordering::Relaxed);
        assert_eq!(ready.next(WITHIN), Some(waiting.lane()));
    }

    /// Only a refusal of the credentials names them, and only when the destination signs in with any.
    #[test]
    fn a_refused_sign_in_names_the_secrets_it_was_sent() {
        let bank = bank(100);
        let q = queue(100, &bank, 0);
        assert_eq!(q.told("HTTP 401", true), "HTTP 401", "nothing to name yet");
        q.signs_in
            .set("the stored secret \"es-auth\" at version 3".to_string())
            .unwrap();
        assert_eq!(
            q.told("HTTP 401", true),
            "HTTP 401. The destination signed in with the stored secret \"es-auth\" at version 3"
        );
        assert_eq!(
            q.told("denied.", true),
            "denied. The destination signed in with the stored secret \"es-auth\" at version 3",
            "one period between them"
        );
        assert_eq!(q.told("HTTP 400", false), "HTTP 400");
        let unsigned = queue(100, &bank, 0);
        unsigned.signs_in.set(String::new()).unwrap();
        assert_eq!(unsigned.told("HTTP 401", true), "HTTP 401");
    }

    /// A refused sign-in carried past a partial retry names the credentials too, as one in the final answer does.
    #[test]
    fn a_refused_sign_in_carried_to_a_retry_names_the_secrets() {
        let bank = bank(100);
        let q = queue(100, &bank, 100);
        q.signs_in.set("the environment variable ES_AUTH".to_string()).unwrap();
        let unit = delivery_unit(&q, 10);
        let refused = crate::io::Rejection {
            kind: crate::io::RejectionKind::SignInRefused,
            ..crate::io::Rejection::of(&[], 0, "HTTP 401")
        };
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test");
        let rest = remainder(&q, &metrics, DestId::new(0), unit, vec![refused], &[]);
        assert_eq!(
            rest.carried[0].reason,
            "HTTP 401. The destination signed in with the environment variable ES_AUTH"
        );
    }

    /// A refusal answered beside rows that did not land keeps its bytes counted while they are sent again, and while it
    /// is then held.
    #[test]
    fn a_refusal_answered_beside_a_failure_stays_counted() {
        const LARGE: usize = 1 << 16;
        let q = queue(1000, &bank(1000), 1000);
        q.holds_refusals.store(true, Ordering::Relaxed);
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test");
        let mut unit = delivery_unit(&q, 0);
        unit.rows = rows(2);
        unit.rows[0].value = vec![b'x'; LARGE];
        unit.grant = q.try_take(&unit.rows, &mut None).unwrap().expect("there is room");
        let both = unit.grant.bytes();
        let refused = Rejection {
            record: None,
            ..Rejection::of(&[], 0, "no such column")
        };

        let rest = remainder(&q, &metrics, DestId::new(0), unit, vec![refused], &[1]);
        assert_eq!(rest.rows.len(), 1);
        assert_eq!(rest.grant.bytes(), both);

        let mut again = Vec::new();
        finish(&q, &metrics, (DestId::new(0), "d"), rest, Vec::new(), &mut again);
        let (_, held) = &again[0];
        assert_eq!(held.rows[0].value.len(), LARGE);
        assert_eq!(held.grant.bytes(), both - ROW);
    }

    /// `queue`'s destination first failed its stall threshold ago.
    fn take_down(queue: &Queue) {
        let since = Instant::now().checked_sub(STALL_AFTER).expect("the clock reaches back");
        *queue.stall.lock() = Some(Stall {
            since,
            ..Stall::begin()
        });
    }

    /// A stall is logged again while it lasts, with the sends that failed since the last line. One the client itself
    /// reports adds no try.
    #[test]
    fn a_stall_is_logged_again_with_the_sends_that_failed() {
        let bank = bank(20);
        let queue = queue(100, &bank, 0);
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "test");
        let failed = |sends| {
            tried(|| (0..sends).for_each(|_| note_stall(&queue, &metrics, DestId::new(0), "d", "reset".to_string())))
        };
        let age = || queue.stall.lock().as_mut().expect("a stall").failing.age();
        let stalled = |tries| [("stalled".to_string(), Some(tries))];
        assert_eq!(failed(1), stalled(1));
        assert_eq!(failed(32), [], "logged already");
        age();
        assert_eq!(failed(1), stalled(33));
        let mut backoff = RETRY_MIN;
        let recovered = [("recovered".to_string(), None)];
        assert_eq!(
            tried(|| clear_stall(&queue, &metrics, DestId::new(0), "d", &mut backoff)),
            recovered
        );

        let mut cut_off = false;
        let mut look = |error: Option<&str>| {
            let error = error.map(str::to_string);
            tried(|| note_cut_off(&queue, &metrics, DestId::new(0), "d", error, &mut cut_off, &mut backoff))
        };
        assert_eq!(look(Some("no broker")), stalled(1));
        assert_eq!(look(Some("no broker")), []);
        age();
        assert_eq!(look(Some("no broker")), stalled(0), "still down, and nothing sent");
        assert_eq!(look(None), recovered);
    }

    /// A queue that is down borrows nothing past its reserve.
    #[test]
    fn a_down_queue_keeps_to_its_reserve() {
        let bank = bank(4 + 20);
        let queue = queue(100, &bank, 4);
        assert!(!queue.is_down());
        take_down(&queue);
        assert!(queue.is_down());
        queued(&queue, 8);
        assert!(!room(&queue, 1), "past its reserve");
        *queue.stall.lock() = None;
        assert!(room(&queue, 1), "it borrows again once the destination is up");
    }

    /// What a destination refused and keeps is given up for another queue once it has been refused for the stall threshold,
    /// though the destination is up. What only failed to send stays.
    #[test]
    fn refused_rows_are_given_up_once_refused_for_the_stall_threshold() {
        let bank = bank(20);
        let (refusing, waiting) = (queue(100, &bank, 0), queue(100, &bank, 0));
        let refused = |since| {
            let mut unit = delivery_unit(&refusing, 5);
            unit.held = Some(Box::new(Held {
                since,
                backoff: HELD_RETRY_MIN,
                why: Vec::new(),
                shown: HashSet::new(),
                hold: None,
            }));
            (Instant::now(), unit)
        };
        let long_ago = Instant::now().checked_sub(STALL_AFTER).expect("the clock reaches back");
        let mut again = vec![
            refused(long_ago),
            refused(Instant::now()),
            (Instant::now(), delivery_unit(&refusing, 5)),
        ];
        give_up_borrowed(&refusing, "d", &mut again);
        assert_eq!(again.len(), 3, "nobody was refused");
        assert!(waiting.try_take(&rows(10), &mut None).unwrap().is_none());
        give_up_borrowed(&refusing, "d", &mut again);
        assert_eq!(again.len(), 2);
        assert_eq!(refusing.account.held(), 10 * ROW);
        assert!(waiting.try_take(&rows(10), &mut None).unwrap().is_some());
    }

    /// Rows kept of a delivery unit that borrowed keep its part of the reserve, so no other queue wants them.
    #[test]
    fn rows_kept_of_a_delivery_unit_keep_its_reserve() {
        let bank = bank(4 + 20);
        let (keeping, waiting) = (queue(100, &bank, 4), queue(100, &bank, 0));
        let mut unit = delivery_unit(&keeping, 24);
        assert!(waiting.try_take(&rows(4), &mut None).unwrap().is_none());
        keeping.account.went_down_long_ago();
        assert!(keeping.account.wanted(true));
        keeping.release(&mut unit, &rows(4));
        assert_eq!(unit.grant.bytes(), 4 * ROW);
        assert!(!unit.grant.borrows());
        assert!(!keeping.account.wanted(true));
    }
}
