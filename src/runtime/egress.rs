//! The egress stage: one thread per destination, owning that destination's client and draining a bounded queue every
//! transform thread pushes to through an [`EgressHandle`].
//!
//! Retry belongs here. A delivery unit is kept until its batch is acknowledged and re-sent from here on a delivery
//! failure; a reader carries offsets and nothing else, and feels an outage only through the queue filling.
//!
//! A full queue never holds the thread offering to it. The offer is refused at once, the batch stays parked on its
//! lane, and the transform pool goes on serving every other lane; the queue wakes the pool when room returns. A
//! destination that stops draining therefore stops the sources feeding it and nothing else.
//!
//! This thread keeps its own id space for the client it owns and maps each completion back to the delivery unit it
//! came from. Each delivery unit carries its lane's return address: a delivery unit the destination takes whole is
//! reported acknowledged straight to its reader, and one with rows refused goes back to transform to answer for.
//!
//! A destination set to block keeps what it refuses here too, and sends it again on a clock of its own: the fix for a
//! refusal is usually on the destination's side, which tells nobody when it is done. Each refusal goes back with its
//! record, so a reader whose destination sends refusals to a DLQ has what to send.

mod pacing;

use crate::sync::{Condvar, Mutex};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::core::id::DestId;
use crate::io::{BatchCompletion, BatchId, Destination, Dispatched, IoError, OwnedRecord, Rejection, SharedSend};
use crate::memory_bank::{MemoryAccount, MemoryBank, MemoryGrant, TooLarge};
use crate::metrics::MetricsHandle;
use crate::runtime::handoff::{BlockCause, Ready, Report, Reports, Returned};
use crate::runtime::refusals::{RefusalRing, report_rejections};
use crate::worker::capture::session::{Captures, HeldAt};
use pacing::{Completion, Gate, Pacer};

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
    /// offered by value, and most delivery units are never held.
    held: Option<Box<Held>>,
    /// Refusals of the batch's other rows, which are not sent again, reported with the batch once it completes: the
    /// ones a held delivery unit's transport kept no record for, and the ones answered before part of the batch failed.
    carried: Vec<Rejection>,
    /// Set once the delivery unit was not delivered: the wait before this attempt, doubling up to [`RETRY_MAX`]. The
    /// destination is not recovered while any delivery unit has one.
    retry: Option<Duration>,
}

/// What is known of a batch whose refusals are being sent again.
struct Held {
    /// The wait before this attempt; the next one waits twice as long, up to `HELD_RETRY_MAX`.
    backoff: Duration,
    /// Why the destination refused each of the delivery unit's rows, in row order.
    why: Vec<String>,
    /// The capture admissions the rows have been shown to: a capture at this destination sees them once.
    shown: HashSet<u64>,
}

/// The first wait before refused rows are sent again, and the longest. A refusal is fixed by a person, so this is paced
/// for one: a minute between attempts once it has been refused a while.
const HELD_RETRY_MIN: Duration = Duration::from_secs(1);
const HELD_RETRY_MAX: Duration = Duration::from_secs(60);

/// What a destination has sent and has not had answered, and the pacing model that decides what is sent next. Behind
/// one lock, so a transform thread that sends and the egress thread that polls each see what the other did.
#[derive(Default)]
struct Ledger {
    /// Sent and not yet answered, by the destination's own batch id.
    owed: HashMap<BatchId, Owed>,
    /// Sent through [`Destination::shared_send`] by a thread whose send has not returned: what the pacing model is told
    /// of each when it is answered, and its answer when that came first.
    sending: HashMap<BatchId, (Option<Completion>, Option<BatchCompletion>)>,
    /// The destination's next batch id.
    next: BatchId,
    /// The pacing model, once the queue is paced: BBR, whose window is the queue's budget, and so what is in flight.
    pacer: Option<Pacer>,
    /// Answers that came while their send had not returned, for the egress thread to take on its next pass.
    early: Vec<BatchCompletion>,
    /// Delivery units a transform thread's send failed, with why, for the egress thread to send again.
    failed: Vec<(DeliveryUnit, IoError)>,
}

impl Ledger {
    /// A new batch id for a delivery unit of `bytes` about to go through the shared send, told to the pacing model now:
    /// it is in flight from the start of its hand-over, so a thread asking the gate meanwhile counts it.
    fn begin(&mut self, bytes: usize) -> BatchId {
        let local = self.next;
        self.next += 1;
        let paced = self.pacer.as_mut().map(|p| p.dispatched(bytes, Instant::now()));
        self.sending.insert(local, (paced, None));
        local
    }

    /// The shared send of `local` returned with `rejections`: it is owed an answer, which may be here already.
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

    /// The shared send of `local` failed: nothing of it is in flight.
    fn unsent(&mut self, queue: &Queue, local: BatchId) {
        if let (Some((Some(paced), _)), Some(p)) = (self.sending.remove(&local), self.pacer.as_mut()) {
            p.abandoned(queue, paced, 0, false);
        }
    }
}

#[derive(Default)]
struct QueueState {
    delivery_units: VecDeque<DeliveryUnit>,
    closed: bool,
}

struct Queue {
    state: Mutex<QueueState>,
    /// Taken before `state` wherever both are held.
    ledger: Mutex<Ledger>,
    /// The destination's send that transform threads run, when it has one ([`Destination::shared_send`]).
    shared: Option<Arc<dyn SharedSend>>,
    /// Bytes this destination may hold (queued, and sent but unacknowledged) before room for more is refused.
    /// Shared across readers. The pacing model's target and one batch ready behind it once the queue is paced
    /// ([`Egress::paced`], `Pacing::queue_bytes`). The memory itself is its account's to give.
    budget: AtomicUsize,
    /// The least a paced queue's budget is, one batch, once the queue is paced.
    paced: OnceLock<usize>,
    /// Signaled when a delivery unit arrives, or on close.
    work: Condvar,
    /// The transform pool's wake-up, signaled when bytes are freed: a lane parked on this queue is the pool's to run
    /// again, and nothing else tells it room came back.
    pool: Mutex<Option<Arc<Ready>>>,
    /// The destination is set to block: it keeps what it refuses. See [`Egress::holding_refusals`].
    holds_refusals: AtomicBool,
    /// Where its bytes are held: an account of its own the size of the budget it was started with, unless it
    /// borrows ([`Egress::borrowing`]).
    own: Arc<MemoryAccount>,
    borrowed: OnceLock<Arc<MemoryAccount>>,
    /// What one sender the destination spawns holds, when its account pays for them. See
    /// [`Egress::charging_senders`].
    sender_bytes: OnceLock<usize>,
    /// What the senders that the destination spawned beyond those it started with hold of the queue's account. Each
    /// holds its part for as long as it lives.
    senders: Mutex<Option<MemoryGrant>>,
    /// What sending each row holds beside it ([`crate::io::Destination::sending_cost`]), taken with the row.
    sending: Option<crate::io::SendingCost>,
    /// The captures told this destination is sent to here. See [`Egress::with_captures`].
    captures: OnceLock<Arc<crate::worker::capture::session::Captures>>,
    /// Where the rows it refuses and keeps are counted. See [`Egress::with_refusals`].
    refusals: OnceLock<Arc<RefusalRing>>,
    /// The deployment is stopping. See [`Egress::finish`].
    finishing: AtomicBool,
}

/// Why an offer was not taken.
enum Refused {
    Closed,
}

impl Queue {
    fn new(budget: usize, sending: Option<crate::io::SendingCost>, shared: Option<Arc<dyn SharedSend>>) -> Self {
        Queue {
            state: Mutex::new(QueueState::default()),
            ledger: Mutex::new(Ledger::default()),
            shared,
            budget: AtomicUsize::new(budget),
            paced: OnceLock::new(),
            work: Condvar::new(),
            pool: Mutex::new(None),
            holds_refusals: AtomicBool::new(false),
            own: MemoryBank::new(budget).open(budget),
            borrowed: OnceLock::new(),
            sender_bytes: OnceLock::new(),
            senders: Mutex::new(None),
            sending,
            finishing: AtomicBool::new(false),
            captures: OnceLock::new(),
            refusals: OnceLock::new(),
        }
    }

    fn account(&self) -> &Arc<MemoryAccount> {
        self.borrowed.get().unwrap_or(&self.own)
    }

    /// What `rows` hold of the queue's account: their bytes, and what sending them holds beside them.
    fn charged(&self, rows: &[OwnedRecord], bytes: usize) -> usize {
        bytes + self.sending.as_ref().map_or(0, |cost| cost(rows))
    }

    /// Room for a delivery unit of `rows`, taken now in one grant with what sending them holds, or `None` while there
    /// is none: the pacing budget is full, or the account has no room. An empty queue passes the budget: a delivery
    /// unit larger than it goes in alone, and the budget stops a second joining it. A closed queue needs no room: it
    /// gives an empty grant, so the offer reaches the refusal that says so. `TooLarge` is a delivery unit its account
    /// could never hold, in the bytes of its rows.
    fn try_take(&self, rows: &[OwnedRecord]) -> Result<Option<MemoryGrant>, TooLarge> {
        let account = self.account();
        let bytes = crate::io::held_bytes(rows);
        let charged = self.charged(rows, bytes);
        // The most bytes of rows like these that `of` bytes of the account can hold: no more than `of`, since rows
        // charge at least their bytes.
        let in_rows = |of: usize| (of as u128 * bytes as u128 / charged.max(1) as u128) as usize;
        // The senders hold theirs for as long as the queue runs, so that room is never there for a delivery unit.
        let largest = account.largest().saturating_sub(held(&self.senders));
        if charged > largest {
            return Err(TooLarge {
                bytes,
                most: in_rows(largest),
            });
        }
        // The lock is held while it looks and takes, so threads taking at once each see what the others took. What the
        // delivery units hold is measured off the account: room taken and not yet queued counts, and gives itself back
        // when dropped.
        let st = self.state.lock();
        if st.closed {
            return Ok(Some(account.grant()));
        }
        let held = self.units_held();
        if held > 0 && held + charged > self.budget() {
            return Ok(None);
        }
        account.try_take(charged).map_err(|e| TooLarge {
            bytes,
            most: in_rows(e.most),
        })
    }

    /// What the delivery units hold of the queue's account: all its grants hold, less what the senders hold of it.
    fn units_held(&self) -> usize {
        self.account().held().saturating_sub(held(&self.senders))
    }

    /// The most a paced budget may be: what its account may hold now, less what its senders hold. A hint: only a take
    /// decides.
    fn share(&self) -> usize {
        self.account().most().saturating_sub(held(&self.senders))
    }

    /// Bytes this queue may hold now.
    fn budget(&self) -> usize {
        self.budget.load(Ordering::Relaxed)
    }

    /// The pacing model moved: the queue holds no more than `bytes` from here, draining to it if above.
    fn set_budget(&self, bytes: usize) {
        self.budget.store(bytes, Ordering::Relaxed);
    }

    /// What this destination is holding against [`Queue::budget`]: queued, plus sent and not yet acknowledged. The
    /// number room is decided against, which is what makes it the one worth reporting.
    fn held(&self) -> usize {
        self.units_held()
    }

    /// Queue `delivery_unit`, whose room was taken. Never waits: the caller holds a transform thread.
    fn offer(&self, delivery_unit: DeliveryUnit) -> Result<(), Refused> {
        let mut st = self.state.lock();
        if st.closed {
            return Err(Refused::Closed);
        }
        st.delivery_units.push_back(delivery_unit);
        drop(st);
        self.work.notify_one();
        Ok(())
    }

    /// Next delivery unit, waiting at most `timeout` for one.
    fn pop(&self, timeout: Duration) -> Popped {
        let mut st = self.state.lock();
        if let Some(u) = st.delivery_units.pop_front() {
            return Popped::Work(u);
        }
        if st.closed {
            return Popped::Closed;
        }
        let (mut st, _) = self.work.wait_timeout(st, timeout);
        if let Some(u) = st.delivery_units.pop_front() {
            return Popped::Work(u);
        }
        if st.closed {
            return Popped::Closed;
        }
        Popped::Idle
    }

    /// A retry backoff, cut short by shutdown.
    fn sleep_unless_closed(&self, d: Duration) {
        let st = self.state.lock();
        if st.closed {
            return;
        }
        let _ = self.work.wait_timeout(st, d);
    }

    /// Whether no delivery unit waits to be popped.
    fn is_empty(&self) -> bool {
        self.state.lock().delivery_units.is_empty()
    }

    /// Give back what `delivery_unit` holds past what its rows `keep` hold: on acknowledgment, never merely on send.
    /// Every waiting pool thread is woken, since more than one lane may be parked on this queue and each has to look
    /// for itself, and a lane parked on another queue of the same bank may be waiting on these bytes too.
    fn release(&self, delivery_unit: &mut DeliveryUnit, keep: &[OwnedRecord]) {
        let kept = self
            .charged(keep, crate::io::held_bytes(keep))
            .min(delivery_unit.grant.bytes());
        drop(delivery_unit.grant.split(delivery_unit.grant.bytes() - kept));
        if let Some(pool) = self.pool.lock().as_ref() {
            pool.signal_all();
        }
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    fn close(&self) {
        let mut st = self.state.lock();
        st.closed = true;
        drop(st);
        // The senders end with the queue.
        drop(self.senders.lock().take());
        self.work.notify_all();
        if let Some(pool) = self.pool.lock().as_ref() {
            pool.signal_all();
        }
    }
}

/// The senders a destination spawns past those it started with take their room of this queue's account, beside the
/// rows. One that finds no room is not spawned.
impl crate::io::Lender for Queue {
    /// Take what one more sender holds: the destination asks before it spawns one past those it started with.
    fn take_sender(&self) -> bool {
        let Some(&bytes) = self.sender_bytes.get() else {
            return true;
        };
        let Ok(Some(grant)) = self.account().try_take(bytes) else {
            return false;
        };
        join(&self.senders, grant);
        true
    }
}

/// What `grant` holds, if anything.
fn held(grant: &Mutex<Option<MemoryGrant>>) -> usize {
    grant.lock().as_ref().map_or(0, MemoryGrant::bytes)
}

/// Adds `grant` to what `into` holds.
fn join(into: &Mutex<Option<MemoryGrant>>, grant: MemoryGrant) {
    let mut into = into.lock();
    match into.as_mut() {
        Some(held) => held.join(grant),
        None => *into = Some(grant),
    }
}

enum Popped {
    Work(DeliveryUnit),
    Idle,
    Closed,
}

/// How long the thread waits for work before polling the destination anyway. `poll_completions` is what drives an
/// out-of-band acknowledgment (librdkafka's delivery callbacks fire from `producer.poll()`), so an idle destination
/// still has to be polled or its last batches never commit.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// One destination's egress thread and the queue feeding it.
pub struct Egress {
    id: DestId,
    queue: Arc<Queue>,
    stall_after: Duration,
    /// The author's name for the destination.
    name: String,
    thread: Option<JoinHandle<()>>,
}

impl Egress {
    /// Start the thread that owns `destination`.
    /// `name` is the author's name for it, which its logs carry: `id` is an index no reader of a log knows.
    pub fn start(
        id: DestId,
        name: &str,
        destination: Box<dyn Destination>,
        stall_after: Duration,
        queue_bytes: usize,
        metrics: MetricsHandle,
    ) -> Egress {
        let queue = Arc::new(Queue::new(
            queue_bytes,
            destination.sending_cost(),
            destination.shared_send(),
        ));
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
                run(destination, &queue, &metrics, id, &name)
            })
            .expect("spawning an egress thread")
        };
        Egress {
            id,
            queue,
            stall_after,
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

    /// Wake `pool` whenever this queue frees room, so a lane parked on it is run again without polling.
    pub fn with_pool(self, pool: Arc<Ready>) -> Egress {
        *self.queue.pool.lock() = Some(pool);
        self
    }

    /// Hold this queue's bytes on `account` rather than an account of its own. Every queue whose account is on one
    /// bank must wake the same transform pool ([`Egress::with_pool`]): room one gives back may be what another's lane
    /// waits on.
    pub fn borrowing(self, account: Arc<MemoryAccount>) -> Egress {
        let _ = self.queue.borrowed.set(account);
        self
    }

    /// Let the pacing model ([`pacing`]) set this queue's budget, from `floor` bytes, one batch, up to what its account
    /// may hold: its share of the bank it borrows from, or the budget it was started with. The budget is
    /// released only as batches are acknowledged, so it bounds what the destination has in flight too.
    pub fn paced(self, floor: usize) -> Egress {
        self.queue.set_budget(floor.max(1));
        let _ = self.queue.paced.set(floor.max(1));
        self
    }

    /// Have each sender the destination spawns past those it started with take `bytes` from this queue's account,
    /// held for as long as the destination lives. The pacing window is then held to what the account may hold
    /// besides, so the senders and the rows they carry together stay within the account's share.
    pub(crate) fn charging_senders(self, bytes: usize) -> Egress {
        let _ = self.queue.sender_bytes.set(bytes);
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
            stall_after: self.stall_after,
        }
    }

    /// From now on, the destination finishes what it holds as soon as it can, rather than at its own interval: a
    /// stopping deployment commits what it can before it ends. Returns at once.
    pub fn finish(&self) {
        self.queue.finishing.store(true, Ordering::Relaxed);
        self.queue.work.notify_all();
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
        self.queue.close();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Backoff bounds between re-sends of a delivery unit the destination would not take: short enough to clear a blip,
/// capped so an outage settles into a slow retry.
const RETRY_MIN: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(5);

/// Whether a stall is due its log: it has none yet, or its last is [`crate::logs::RELOG_EVERY`] old, so the error
/// the leader tells on Destination unreachable stands for the whole outage.
fn stall_log_due(stalled: Option<Instant>) -> bool {
    stalled.is_none_or(|at| at.elapsed() >= crate::logs::RELOG_EVERY)
}

/// The egress thread. Owns the client for its whole life.
fn run(mut destination: Box<dyn Destination>, queue: &Arc<Queue>, metrics: &MetricsHandle, id: DestId, name: &str) {
    // Lends the destination to every line this thread says while it is kept at trace. It opens once, so a line at
    // trace names its destination itself too, for when trace is turned on after the thread started.
    let _span = tracing::trace_span!(target: "destinations", "an egress thread", subject = name).entered();
    // Delivery units to send again, each with when: ones that were not delivered, and refused rows kept.
    let mut again: Vec<(Instant, DeliveryUnit)> = Vec::new();
    let mut backoff = RETRY_MIN;
    // When the stall was last logged; `None` while the destination is healthy.
    let mut stalled: Option<Instant> = None;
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
    // Held while any are kept, so a capture at this destination waits to be shown them.
    let mut holding: Option<crate::worker::capture::session::Holding> = None;
    // A delivery unit the pacing model held back: it goes before anything else once the model lets it.
    let mut gated: Option<DeliveryUnit> = None;
    let mut finishing = false;

    loop {
        if !finishing && queue.finishing.load(Ordering::Relaxed) {
            finishing = true;
            destination.finish();
        }
        let failed_sends = {
            let mut ledger = queue.ledger.lock();
            if ledger.pacer.is_none()
                && let Some(&floor) = queue.paced.get()
            {
                if queue.borrowed.get().is_some() {
                    destination.lend(queue.clone());
                }
                ledger.pacer = Some(Pacer::new(floor, queue, metrics, id));
            }
            std::mem::take(&mut ledger.failed)
        };
        // Here, not only where the queue is polled: a delivery unit that keeps failing is re-sent forever without
        // asking for new work.
        if queue.is_closed() {
            again.extend(failed_sends.into_iter().map(|(u, _)| (Instant::now(), u)));
            break;
        }
        // A transform thread's send that failed is this thread's to answer for, as one of its own would be.
        if !failed_sends.is_empty() {
            for (delivery_unit, e) in failed_sends {
                note_stall(metrics, id, name, &e, &mut stalled);
                again.push(failed(delivery_unit));
            }
            cut_off = false;
            queue.sleep_unless_closed(backoff);
            backoff = (backoff * 2).min(RETRY_MAX);
            continue;
        }

        // At the top, so the passes that `continue` on a delivery failure report it too. Those are the passes a full
        // queue is most worth seeing.
        note_queue(metrics, id, queue, &mut held_reported, &mut held_reported_at);
        // A re-send that is due before anything new: it is older.
        let now = Instant::now();
        let next = match gated.take() {
            Some(delivery_unit) => Some(delivery_unit),
            None => match again.iter().position(|(at, _)| *at <= now) {
                Some(i) => Some(again.swap_remove(i).1),
                None => match queue.pop(POLL_INTERVAL) {
                    Popped::Closed => break,
                    Popped::Idle => {
                        if let Some(p) = queue.ledger.lock().pacer.as_mut().filter(|_| again.is_empty()) {
                            p.check_app_limited(true);
                        }
                        None
                    }
                    Popped::Work(u) => Some(u),
                },
            },
        };
        // A batch goes only while the window has room for it and the pacing rate has it due.
        let next = next.and_then(|delivery_unit| {
            let gate = (queue.ledger.lock().pacer.as_mut()).map(|p| p.gate(delivery_unit.grant.bytes()));
            let wait = match gate {
                None | Some(Gate::Send) => return Some(delivery_unit),
                Some(Gate::Wait(due)) => due.min(POLL_INTERVAL),
                Some(Gate::Full) => POLL_INTERVAL,
            };
            gated = Some(delivery_unit);
            queue.sleep_unless_closed(wait);
            None
        });

        if let Some(delivery_unit) = next {
            // Borrowed: the delivery unit is kept until acknowledged, to send again or to hand a refused row back.
            let began = Instant::now();
            let (local, delivered) = match &queue.shared {
                Some(shared) => {
                    let local = queue.ledger.lock().begin(delivery_unit.grant.bytes());
                    let delivered = shared.send(local, &delivery_unit.rows);
                    (local, delivered.map(|rejections| (Dispatched::InFlight, rejections)))
                }
                None => {
                    let local = {
                        let mut ledger = queue.ledger.lock();
                        ledger.next += 1;
                        ledger.next - 1
                    };
                    (local, destination.send(local, Cow::Borrowed(&delivery_unit.rows)))
                }
            };
            tracing::trace!(
                name: "delivered", target: "destinations",
                subject = name,
                batch = delivery_unit.batch,
                sent_as = local,
                rows = delivery_unit.rows.len(),
                bytes = delivery_unit.grant.bytes(),
                outcome = match &delivered {
                    Err(_) => "failed",
                    Ok((Dispatched::Complete, _)) => "complete",
                    Ok((Dispatched::InFlight, _)) => "in flight",
                },
                "a destination was handed a batch"
            );
            // Once the destination has taken it: a Kafka producer at its bound holds `send` until it has room,
            // and that wait is this side's, not the link's round trip. A batch it did not take was never in flight. A
            // batch answered inside `send` was sent and answered within the call, so egress sees no round trip of
            // it; its destination holds one batch at a time, under BBR's least window, and waits out its own
            // throttles, so the model is not told of it.
            match delivered {
                Err(e) => {
                    if queue.shared.is_some() {
                        queue.ledger.lock().unsent(queue, local);
                    }
                    note_stall(metrics, id, name, &e, &mut stalled);
                    cut_off = false;
                    // This delivery unit alone: the ones in flight are answered for by `poll_completions`.
                    again.push(failed(delivery_unit));
                    queue.sleep_unless_closed(backoff);
                    backoff = (backoff * 2).min(RETRY_MAX);
                    continue;
                }
                // Nothing will report it later, so report it now.
                Ok((Dispatched::Complete, rejections)) => {
                    metrics.incr("smeltr_flushes_total", &[("destination", id.to_string().as_str())], 1);
                    // The destination is up, if not yet for every delivery unit.
                    if failing(&queue.ledger.lock().owed, &again) {
                        backoff = RETRY_MIN;
                    } else {
                        clear_stall(metrics, id, name, &mut stalled, &mut backoff);
                    }
                    finish(queue, metrics, (id, name), delivery_unit, rejections, &mut again);
                }
                // Refusals seen at hand-over wait for the acknowledgment, so one completion carries every refusal
                // against a batch. Handed to the transport is not delivered: `Dispatched::InFlight` means only that, so
                // healthy is not reported here. A transport that will not talk to its destination at all still hands
                // every batch off this way -- `poll_completions` is what tells the two apart, once the batch either
                // is delivered or times out.
                //
                // Through the shared send, the pacing model counted it from the start of its hand-over. Through the
                // destination's own, from when the destination took it: a Kafka producer at its bound holds `send`
                // until it has room, and that wait is this side's, not the link's round trip. A batch it did not take
                // was never in flight. A batch answered inside `send` was sent and answered within the call, so
                // egress sees no round trip of it; its destination holds one batch at a time, under BBR's least
                // window, and waits out its own throttles, so the model is not told of it.
                Ok((Dispatched::InFlight, rejections)) => {
                    let mut ledger = queue.ledger.lock();
                    if queue.shared.is_some() {
                        ledger.sent(local, delivery_unit, rejections);
                    } else {
                        let paced = (ledger.pacer.as_mut()).map(|p| p.dispatched(delivery_unit.grant.bytes(), began));
                        ledger.owed.insert(
                            local,
                            Owed {
                                rejections,
                                delivery_unit,
                                paced,
                            },
                        );
                    }
                }
            }
        }

        // Every pass, idle or not -- see `POLL_INTERVAL`.
        match destination.poll_completions() {
            Ok(mut done) => {
                // A batch that was delivered beside one that failed does not clear the stall, nor does it wait on the
                // failed one: that waits its own `retry`. The destination recovers once every delivery unit that failed
                // is delivered.
                let (mut failures, mut any_delivered) = (false, false);
                let mut ledger = queue.ledger.lock();
                done.append(&mut ledger.early);
                let nothing_to_send = gated.is_none() && again.is_empty() && queue.is_empty();
                if let Some(p) = ledger.pacer.as_mut().filter(|_| !done.is_empty()) {
                    p.check_app_limited(nothing_to_send);
                }
                for c in done {
                    let Some(mut owed) = ledger.owed.remove(&c.batch) else {
                        // Its send has not returned: the answer waits for it.
                        if let Some((_, answer)) = ledger.sending.get_mut(&c.batch) {
                            *answer = Some(c);
                        }
                        continue;
                    };
                    tracing::trace!(
                        name: "completed", target: "destinations",
                        subject = name,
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
                            note_stall(metrics, id, name, &undelivered.error, &mut stalled);
                            failures = true;
                        }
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
                    } else {
                        clear_stall(metrics, id, name, &mut stalled, &mut backoff);
                    }
                } else if failures {
                    // Nothing was delivered: the destination is down as a whole, so it backs off as a whole.
                    queue.sleep_unless_closed(backoff);
                    backoff = (backoff * 2).min(RETRY_MAX);
                }
            }
            Err(e) => {
                note_stall(metrics, id, name, &e, &mut stalled);
                cut_off = false;
                take_back_all(queue, &mut queue.ledger.lock(), &mut again);
                queue.sleep_unless_closed(backoff);
                backoff = (backoff * 2).min(RETRY_MAX);
            }
        }

        note_cut_off(
            metrics,
            id,
            name,
            destination.connection_error(),
            &mut cut_off,
            &mut stalled,
            &mut backoff,
        );
        note_concurrency(metrics, id, destination.concurrency(), &mut reported);
        note_open(metrics, id, destination.open_bytes(), &mut open_reported);
        let mut ledger = queue.ledger.lock();
        if queue.holds_refusals.load(Ordering::Relaxed) {
            note_kept(metrics, id, &ledger, &again, gated.as_ref(), &mut kept_reported);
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
                    .chain(ledger.owed.values_mut().map(|o| &mut o.delivery_unit))
                    .chain(gated.as_mut());
                show_held(captures, name, delivery_units);
            } else {
                holding = None;
            }
        }
    }

    // Rows nobody will deliver. None of it was committed, so it is redelivered when the deployment comes back.
    let mut ledger = queue.ledger.lock();
    let left = (gated.into_iter()).chain(ledger.failed.drain(..).map(|(u, _)| u));
    again.extend(left.map(|delivery_unit| (Instant::now(), delivery_unit)));
    abandon(&ledger.owed, &again);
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
        if r.record.is_none() {
            r.record = delivery_unit.rows.get_mut(r.doc).map(std::mem::take);
        }
    }
    let mut carried = std::mem::take(&mut delivery_unit.carried);
    let (backoff, shown) = match delivery_unit.held.take() {
        Some(h) => ((h.backoff * 2).min(HELD_RETRY_MAX), h.shown),
        None => (HELD_RETRY_MIN, HashSet::new()),
    };
    let holds = queue.holds_refusals.load(Ordering::Relaxed);
    tracing::trace!(
        name: "finished", target: "destinations",
        subject = name,
        batch = delivery_unit.batch,
        rows = delivery_unit.rows.len(),
        refused = rejections.len(),
        "a destination is done with a batch"
    );
    // A row too large for the destination would be refused every time it is sent again: its answer is `Unprocessable`.
    let (kept, passed): (Vec<Rejection>, Vec<Rejection>) = (rejections.into_iter())
        .partition(|r| holds && r.kind == crate::io::RejectionKind::Refused && r.record.is_some());
    carried.extend(passed);
    if kept.is_empty() {
        // Released first: the reader may commit on the acknowledgment, and what it held is free by then.
        queue.release(&mut delivery_unit, &[]);
        if carried.is_empty() {
            delivery_unit.to.send(Report::Acked {
                batch: delivery_unit.batch,
            });
        } else {
            delivery_unit.to.give_back(Returned {
                batch: delivery_unit.batch,
                dest: id,
                rejections: carried,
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
            to: delivery_unit.to,
            batch: delivery_unit.batch,
            rows,
            grant: delivery_unit.grant,
            held: Some(Box::new(Held { backoff, why, shown })),
            carried,
            retry: None,
        },
    ));
}

/// Show each capture at this destination the rows it refused and keeps, once per capture: waiting to be sent again, or
/// sent.
fn show_held<'a>(captures: &Captures, name: &str, delivery_units: impl Iterator<Item = &'a mut DeliveryUnit>) {
    for delivery_unit in delivery_units {
        if let Some(held) = &mut delivery_unit.held {
            captures.offer_held_at(name, &mut held.shown, &delivery_unit.rows, &held.why);
        }
    }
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
        if r.record.is_none() {
            r.record = delivery_unit.rows.get_mut(r.doc).map(std::mem::take);
        }
        delivery_unit.carried.push(r);
    }
    let rows: Vec<OwnedRecord> = kept
        .iter()
        .filter_map(|&i| delivery_unit.rows.get_mut(i).map(std::mem::take))
        .collect();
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

/// Block the source of each delivery unit still outstanding: none of them will be acknowledged. Told once per delivery
/// unit; a reader blocked already stays blocked.
fn abandon(owner: &HashMap<BatchId, Owed>, again: &[(Instant, DeliveryUnit)]) {
    let units = owner
        .values()
        .map(|o| &o.delivery_unit)
        .chain(again.iter().map(|(_, u)| u));
    for unit in units {
        unit.to.send(Report::Block(
            BlockCause::Waiting,
            super::undeliverable(&"destination stopped with this batch undelivered"),
        ));
    }
}

/// Count a failure, mark the destination unhealthy, and log the stall, again every [`crate::logs::RELOG_EVERY`]
/// while it lasts. This thread owns the client, so it is the only writer of `smeltr_destination_healthy` and
/// `smeltr_destination_stalls_total`.
fn note_stall(metrics: &MetricsHandle, id: DestId, name: &str, e: &IoError, stalled: &mut Option<Instant>) {
    let label = id.to_string();
    metrics.incr("smeltr_destination_stalls_total", &[("destination", label.as_str())], 1);
    metrics.gauge("smeltr_destination_healthy", &[("destination", label.as_str())], 0.0);
    if stall_log_due(*stalled) {
        *stalled = Some(Instant::now());
        tracing::warn!(
            name: "stalled", target: "destinations",
            subject = name,
            error = %e,
            "a destination is stalled: its rows are held here and re-sent until it recovers. Nothing is committed \
             past them, and the sources feeding it stop once this destination's buffer is full."
        );
    }
}

/// Mark the destination down as soon as its client says it reaches nothing, without waiting for a send to fail, and
/// up again once the client says it reaches a broker, unless a failed send has marked it down since. Batches in flight
/// stay with the client: it is still sending them, and only a failed send takes them back.
fn note_cut_off(
    metrics: &MetricsHandle,
    id: DestId,
    name: &str,
    error: Option<String>,
    cut_off: &mut bool,
    stalled: &mut Option<Instant>,
    backoff: &mut Duration,
) {
    match error {
        // On `stalled`, not `cut_off`: a send that succeeded clears the stall while the client may still say it reaches
        // nothing. A cut-off stall is told again once its log is due; a failed send's is told by its retries.
        Some(e) if stalled.is_none() || (*cut_off && stall_log_due(*stalled)) => {
            *cut_off = true;
            note_stall(metrics, id, name, &IoError::transient(e), stalled);
        }
        None if *cut_off => {
            *cut_off = false;
            clear_stall(metrics, id, name, stalled, backoff);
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

/// Report what the destination's open files buffer, written on change.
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

/// Publish how many rows the destination refused and keeps, wherever each is: waiting to be sent again, held back by
/// the pacing model, or sent. The leader reads it to know which workers a capture at this destination has held rows
/// to wait for.
fn note_kept(
    metrics: &MetricsHandle,
    id: DestId,
    ledger: &Ledger,
    again: &[(Instant, DeliveryUnit)],
    gated: Option<&DeliveryUnit>,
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
        .chain(gated)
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
    let held = queue.held();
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
fn clear_stall(metrics: &MetricsHandle, id: DestId, name: &str, stalled: &mut Option<Instant>, backoff: &mut Duration) {
    *backoff = RETRY_MIN;
    let label = id.to_string();
    metrics.gauge("smeltr_destination_healthy", &[("destination", label.as_str())], 1.0);
    if stalled.take().is_some() {
        tracing::info!(
            name: "recovered", target: "destinations",
            subject = name,
            "a destination recovered"
        );
    }
}

/// One transform thread's view of one destination: `send` hands rows to the egress thread as one delivery unit. It
/// holds no rows between calls, and hears nothing back: what becomes of a delivery unit goes to its lane.
pub struct EgressHandle {
    queue: Arc<Queue>,
    stall_after: Duration,
}

impl EgressHandle {
    /// Room for a delivery unit of `rows`, with what sending them holds, taken now, or `None` while there is none: the
    /// rows wait for room, which is asked for again once it is given back. `TooLarge` is a delivery unit that could
    /// never fit: the caller hands it over in parts that do.
    pub fn try_take(&self, rows: &[OwnedRecord]) -> Result<Option<MemoryGrant>, TooLarge> {
        self.queue.try_take(rows)
    }

    /// Queue `batch`'s rows, with the room taken for them, as one delivery unit whose answer goes to `to`. The
    /// caller has reported the delivery unit to `to`'s reader first.
    pub fn send(
        &mut self,
        batch: BatchId,
        rows: Vec<OwnedRecord>,
        room: MemoryGrant,
        to: &Reports,
    ) -> Result<(), IoError> {
        let delivery_unit = DeliveryUnit {
            to: to.clone(),
            batch,
            grant: room,
            rows,
            held: None,
            carried: Vec::new(),
            retry: None,
        };
        let Some(shared) = self.queue.shared.as_ref() else {
            return (self.queue.offer(delivery_unit))
                .map_err(|Refused::Closed| IoError::transient("destination is shutting down"));
        };
        // The grant is the only gate: the budget is what the pacing model lets this destination have in flight.
        if self.queue.is_closed() {
            return Err(IoError::transient("destination is shutting down"));
        }
        let local = self.queue.ledger.lock().begin(delivery_unit.grant.bytes());
        let sent = shared.send(local, &delivery_unit.rows);
        let mut ledger = self.queue.ledger.lock();
        match sent {
            Ok(rejections) => ledger.sent(local, delivery_unit, rejections),
            Err(e) => {
                ledger.unsent(&self.queue, local);
                ledger.failed.push((delivery_unit, e));
                drop(ledger);
                self.queue.work.notify_one();
            }
        }
        Ok(())
    }

    /// How long a batch may wait for room before the wait is a stall, reported as a block.
    pub fn stall_after(&self) -> Duration {
        self.stall_after
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::Lender;

    /// One row holding `bytes`.
    fn rows(bytes: usize) -> Vec<OwnedRecord> {
        vec![OwnedRecord {
            value: vec![0; bytes],
            ..OwnedRecord::default()
        }]
    }

    /// A stall is logged when it begins and again once its last log is [`crate::logs::RELOG_EVERY`] old, so the
    /// leader's warning for it never fades while it lasts.
    #[test]
    fn a_stall_is_logged_again_once_its_last_log_is_old() {
        assert!(stall_log_due(None), "a new stall is logged");
        assert!(!stall_log_due(Some(Instant::now())), "one just logged is not");
        let old = Instant::now()
            .checked_sub(crate::logs::RELOG_EVERY)
            .expect("the clock reaches back that far");
        assert!(stall_log_due(Some(old)), "one logged a relog ago is again");
    }

    /// A delivery unit of `bytes` on `queue`, with the room taken for it.
    fn delivery_unit(queue: &Queue, bytes: usize) -> DeliveryUnit {
        let rows = rows(bytes);
        let grant = queue
            .try_take(&rows)
            .expect("it fits the account")
            .expect("there is room");
        DeliveryUnit {
            to: crate::runtime::handoff::reports(crate::core::id::SourceId::new(0), Arc::new(Ready::new())).0,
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
        let queue = Queue::new(100, None, None);
        let mut ledger = Ledger::default();
        let local = ledger.begin(10);
        let answer = BatchCompletion {
            batch: local,
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        };
        ledger.sending.get_mut(&local).expect("its send has begun").1 = Some(answer);
        assert!(ledger.early.is_empty());
        ledger.sent(local, delivery_unit(&queue, 10), Vec::new());
        assert!(ledger.owed.contains_key(&local));
        assert_eq!(ledger.early.iter().map(|c| c.batch).collect::<Vec<_>>(), [local]);
    }

    /// A shared send that failed leaves nothing of it owed or in flight.
    #[test]
    fn a_failed_shared_send_leaves_nothing_owed() {
        let queue = Queue::new(100, None, None);
        let mut ledger = Ledger::default();
        let local = ledger.begin(10);
        ledger.unsent(&queue, local);
        assert!(ledger.sending.is_empty() && ledger.owed.is_empty());
        assert_ne!(ledger.begin(10), local, "each send has an id of its own");
    }

    /// Takes room for a delivery unit of `bytes` and queues it.
    fn queued(queue: &Queue, bytes: usize) {
        assert!(queue.offer(delivery_unit(queue, bytes)).is_ok());
    }

    /// The oldest delivery unit queued is acknowledged: what it holds goes back.
    fn acknowledge(queue: &Queue) {
        let Popped::Work(mut unit) = queue.pop(Duration::ZERO) else {
            panic!("a delivery unit is queued");
        };
        queue.release(&mut unit, &[]);
    }

    fn borrowing(budget: usize, bank: &Arc<MemoryBank>, reserve: usize) -> Queue {
        let queue = Queue::new(budget, None, None);
        let _ = queue.borrowed.set(bank.open(reserve));
        queue
    }

    fn room(queue: &Queue, bytes: usize) -> bool {
        matches!(queue.try_take(&rows(bytes)), Ok(Some(_)))
    }

    #[test]
    fn a_queue_takes_room_from_its_reserve_then_its_bank_and_gives_it_back_on_acknowledgment() {
        let bank = MemoryBank::new(4 + 10);
        let queue = borrowing(100, &bank, 4);
        queued(&queue, 6);
        assert_eq!(bank.lent(), 2, "the reserve first, then the bank");
        queued(&queue, 8);
        assert_eq!(bank.lent(), 10);
        assert!(!room(&queue, 1), "the account holds all it may");
        acknowledge(&queue);
        assert_eq!(bank.lent(), 8, "the first unit's reserve and 2 borrowed went back");
        assert!(room(&queue, 6));
    }

    #[test]
    fn a_stalled_queue_holds_no_more_than_its_budget_and_leaves_the_rest_to_others() {
        let bank = MemoryBank::new(2 + 2 + 20);
        let stalled = borrowing(12, &bank, 2);
        let other = borrowing(100, &bank, 2);
        queued(&stalled, 6);
        queued(&stalled, 6);
        assert!(!room(&stalled, 1), "at its budget");
        assert_eq!(bank.lent(), 10);
        queued(&other, 2 + 10);
        assert_eq!(bank.lent(), 20, "the rest of the bank is the other's");
    }

    /// A queue's share is its reserve and an equal part of what the bank lends among the queues that borrow. It paces
    /// the budget; a take is decided by room alone.
    #[test]
    fn a_queues_share_is_an_equal_part_of_what_the_bank_lends_among_those_that_borrow() {
        let bank = MemoryBank::new(20);
        let greedy = borrowing(100, &bank, 0);
        let other = borrowing(100, &bank, 0);
        queued(&greedy, 16);
        assert_eq!(greedy.share(), 20, "the only one borrowing");
        assert_eq!(other.share(), 10);
        queued(&other, 1);
        assert_eq!(greedy.share(), 10);
        assert!(!room(&other, 6), "the bank has 3 left");
        assert!(
            room(&greedy, 1),
            "above its share, it still takes what there is room for"
        );
        acknowledge(&greedy);
        assert!(room(&other, 6), "the other takes what was given back");
    }

    #[test]
    fn a_paced_queue_holds_what_its_budget_says_and_moves_with_it() {
        let queue = Queue::new(100, None, None);
        let _ = queue.paced.set(4);
        queue.set_budget(4);
        queued(&queue, 4);
        assert!(!room(&queue, 1), "one batch is the budget");
        queue.set_budget(12);
        queued(&queue, 8);
        queue.set_budget(4);
        assert!(!room(&queue, 1), "above the budget: it drains to it");
        acknowledge(&queue);
        assert!(!room(&queue, 1), "8 held is still above it");
        acknowledge(&queue);
        assert!(room(&queue, 4));
    }

    /// Room taken counts against the budget before it is queued, so threads taking at once cannot each pass it; room
    /// dropped unqueued gives itself back.
    #[test]
    fn room_taken_and_not_yet_queued_counts_against_the_budget() {
        let queue = Queue::new(100, None, None);
        let _ = queue.paced.set(4);
        queue.set_budget(4);
        let first = queue.try_take(&rows(4)).unwrap().expect("an empty queue has room");
        assert!(
            queue.try_take(&rows(4)).unwrap().is_none(),
            "the first is not queued yet, but holds the budget"
        );
        drop(first);
        assert!(
            queue.try_take(&rows(4)).unwrap().is_some(),
            "dropped, it gave the budget back"
        );
    }

    #[test]
    fn a_queue_on_an_account_of_its_own_grows_up_to_the_budget_it_started_with() {
        let queue = Queue::new(100, None, None);
        let _ = queue.paced.set(4);
        queue.set_budget(4);
        assert_eq!(queue.share(), 100, "its stated buffer, or its kind's default");
    }

    /// A worker that does not know its memory gives each queue an account of its own, and the senders pay from it too.
    #[test]
    fn a_spawned_sender_takes_from_a_queues_own_account() {
        let queue = Queue::new(20, None, None);
        let _ = queue.sender_bytes.set(6);
        assert!(queue.take_sender());
        assert!(queue.take_sender());
        queued(&queue, 8);
        assert!(!queue.take_sender(), "the account has no room for a third");
    }

    #[test]
    fn a_spawned_sender_takes_from_the_account_and_narrows_the_share() {
        let bank = MemoryBank::new(4 + 16);
        let queue = borrowing(100, &bank, 4);
        let _ = queue.sender_bytes.set(6);
        assert_eq!(queue.share(), 20);
        assert!(queue.take_sender());
        assert!(queue.take_sender());
        assert_eq!(bank.lent(), 12 - 4, "the reserve first");
        assert_eq!(
            queue.share(),
            20 - 12,
            "what the senders hold is not the queue's to hold"
        );
        queued(&queue, 8);
        assert!(!queue.take_sender(), "the account has no room for a third");
        queue.close();
        assert_eq!(
            bank.lent(),
            8,
            "the senders end with the queue; the unit still borrows its 8"
        );
    }

    /// What sending a delivery unit holds is taken with its rows, in its one grant: so a delivery unit is queued only
    /// with room for its own sending, and one whose rows and sending its account could never hold together is too
    /// large, in the bytes of its rows.
    #[test]
    fn a_delivery_unit_takes_what_its_sending_holds_with_its_rows() {
        let bank = MemoryBank::new(4 + 1);
        let mut queue = borrowing(100, &bank, 4);
        queue.sending = Some(Arc::new(crate::io::held_bytes));
        assert_eq!(
            queue.try_take(&rows(3)).map(|g| g.is_some()),
            Err(TooLarge { bytes: 3, most: 2 }),
            "its 3 bytes and the 3 that sending them holds are more than the account's 5"
        );
        queued(&queue, 2);
        assert_eq!(bank.lent(), 0, "its 2 and their sending's 2, of the reserve");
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
        let mut queue = Queue::new(100, None, None);
        queue.sending = Some(Arc::new(|rows: &[OwnedRecord]| 3 * crate::io::held_bytes(rows)));
        let _ = queue.paced.set(8);
        queue.set_budget(8);
        queued(&queue, 2);
        assert_eq!(
            queue.held(),
            8,
            "the budget counts its 2 bytes of rows and the 6 their sending holds"
        );
        assert!(
            !room(&queue, 1),
            "2 bytes of rows and their sending fill the budget of 8"
        );
        acknowledge(&queue);
        assert_eq!(queue.held(), 0);
    }

    #[test]
    fn a_unit_larger_than_its_account_could_ever_hold_is_too_large() {
        let bank = MemoryBank::new(4 + 6);
        let queue = borrowing(100, &bank, 4);
        assert_eq!(
            queue.try_take(&rows(11)).map(|g| g.is_some()),
            Err(TooLarge { bytes: 11, most: 10 }),
            "more than its reserve and all the bank lends"
        );
        queued(&queue, 5);
        assert_eq!(
            queue.try_take(&rows(11)).map(|g| g.is_some()),
            Err(TooLarge { bytes: 11, most: 10 }),
            "too large whatever is held"
        );
    }

    /// The senders hold theirs for as long as the queue runs, so a delivery unit too large beside them is too large
    /// for good, and one that fits beside them still fits.
    #[test]
    fn a_unit_larger_than_its_account_holds_beside_its_senders_is_too_large() {
        let bank = MemoryBank::new(4 + 16);
        let queue = borrowing(100, &bank, 4);
        let _ = queue.sender_bytes.set(6);
        assert!(queue.take_sender());
        assert_eq!(
            queue.try_take(&rows(15)).map(|g| g.is_some()),
            Err(TooLarge { bytes: 15, most: 14 }),
            "the sender's 6 is never there for a unit"
        );
        queued(&queue, 14);
        assert_eq!(bank.lent(), 16, "the unit took what the sender left");
    }
}
