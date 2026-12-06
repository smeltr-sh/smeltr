//! Turning a blocking one-shot delivery into a pipelined one: a destination implements one blocking
//! [`Sender::send_one`] and [`Pool`] supplies `submit`/`poll` around it. Any thread may submit, and a submit never
//! waits.
//!
//! A pool, not one background thread: a single thread makes the call non-blocking but still serializes the round trips,
//! so throughput stays at `1/round-trip`. Overlapping round trips is what moves it.
//!
//! The pool sets no limit of its own. What is in flight is bounded by its destination's budget, the pacing window
//! (`runtime::egress::pacing`), which holds each batch until it is acknowledged; the pool sends every request it is
//! handed, a batch's side by side, and reports the batch once its last request is answered. It spawns a sender when
//! every one it has is busy, up to the sender count; the configured figure is how many it starts with. A request the
//! destination asks to be sent less (429) is answered at once with its rows undelivered and the wait the destination
//! asked for, so egress sends them again after it and the model counts them lost within the round trip that drew it.
//! Not for Kafka: librdkafka pipelines on its own threads.

use crate::memory_bank::{MemoryAccount, MemoryGrant};
use crate::sync::{Condvar, Mutex};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, sync_channel};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::io::{BatchCompletion, BatchId, IoError, Rejection, Undelivered};

/// What one delivery attempt produced.
pub struct Delivered {
    /// Records the destination examined and refused. Not an error: see `Destination::send`.
    pub rejections: Vec<Rejection>,
    /// The destination asked to be sent less (429, 503, a per-item `es_rejected_execution_exception`). Reported rather
    /// than inferred from timing: a slow cluster and a throttled one call for opposite responses.
    pub throttled: bool,
    /// The batch's rows the job did not land, so only they are sent again. The refusals seen before the failure are in
    /// `rejections`, so none is lost.
    pub undelivered: Option<Undelivered>,
}

/// One blocking delivery. Implementors do a single round trip and say what the destination refused; retrying a
/// *transient* failure inside this call is the implementor's business, since only it knows what is safe to repeat.
pub trait Sender: Send + 'static {
    /// Everything one batch needs to be delivered, owned -- it crosses a thread boundary.
    type Job: Send + 'static;

    fn send_one(&mut self, job: Self::Job) -> Delivered;
}

/// How long a sender waits for a job before handing its free pages back, so what the last request freed has had its
/// chance to be reused.
const IDLE: Duration = Duration::from_millis(100);

/// Jobs waiting for a sender. A queue under a condvar rather than a channel, so every idle sender waits at once and
/// each notices on its own that it has gone idle; a shared channel receiver lets one sender wait while the rest queue
/// on its lock.
struct Jobs<J> {
    waiting: Mutex<(VecDeque<(BatchId, J)>, bool)>,
    arrived: Condvar,
}

impl<J> Jobs<J> {
    fn push(&self, job: (BatchId, J)) {
        self.waiting.lock().0.push_back(job);
        self.arrived.notify_one();
    }

    fn close(&self) {
        self.waiting.lock().1 = true;
        self.arrived.notify_all();
    }

    /// The next job, or `None` once closed. Hands this thread's free pages back once per idle stretch.
    fn take(&self) -> Option<(BatchId, J)> {
        let mut waiting = self.waiting.lock();
        let mut released = false;
        loop {
            if let Some(job) = waiting.0.pop_front() {
                return Some(job);
            }
            if waiting.1 {
                return None;
            }
            if released {
                waiting = self.arrived.wait(waiting);
                continue;
            }
            let (held, timeout) = self.arrived.wait_timeout(waiting, IDLE);
            waiting = held;
            if timeout.timed_out() && waiting.0.is_empty() {
                drop(waiting);
                crate::core::buffer::release_idle();
                released = true;
                waiting = self.waiting.lock();
            }
        }
    }
}

/// Runs several [`Sender`]s concurrently, keyed by batch. Any thread may submit to it.
pub struct Pool<S: Sender> {
    jobs: Arc<Jobs<S::Job>>,
    state: Mutex<PoolState<S>>,
    /// What the senders spawned past those spawned at the start hold of the account they are charged to.
    senders_held: Arc<AtomicUsize>,
}

/// Where a sender spawned past those spawned at the start takes its memory: `bytes` of `account`, held for as long as
/// the pool lives.
struct Charge {
    account: Arc<MemoryAccount>,
    bytes: usize,
    held: MemoryGrant,
    senders_held: Arc<AtomicUsize>,
}

impl Charge {
    /// Takes what one more sender holds, if the account has room for it now.
    fn take(&mut self) -> bool {
        let Ok(Some(grant)) = self.account.try_take(self.bytes) else {
            return false;
        };
        self.held.join(grant);
        self.senders_held.store(self.held.bytes(), Ordering::Relaxed);
        true
    }
}

/// What submitting and polling change.
struct PoolState<S: Sender> {
    done: Receiver<(BatchId, Delivered)>,
    /// What a sender spawned later reports on. Dropped once every sender is spawned, so the channel closes when they
    /// have all stopped.
    done_tx: Option<SyncSender<(BatchId, Delivered)>>,
    handles: Vec<JoinHandle<()>>,
    /// Makes each sender as it is spawned, so one never spawned holds nothing.
    make: Box<dyn FnMut() -> S + Send>,
    /// Senders not yet made: the senders spawned have not all been busy at once.
    unspawned: usize,
    /// What a sender past those spawned at the start takes before it is made. A refusal leaves that sender unspawned,
    /// and a batch waits for a spawned sender to come free. `None` spawns freely.
    charge: Option<Charge>,
    /// Senders spawned at the start, which nothing is asked for.
    started: usize,
    /// Requests submitted and not yet answered, waiting for a sender or with one.
    outstanding: usize,
    /// Each batch with a request not yet answered: what its answered requests said so far.
    batches: HashMap<BatchId, Answers>,
    /// Batches answered, held for the next `poll`.
    answered: Vec<BatchCompletion>,
}

impl<S: Sender> Pool<S> {
    /// One thread per sender, each owning its own connection, spawned when every spawned one is busy and kept from
    /// then on. A sender idle for longer than `IDLE` hands back the pages its last request freed.
    ///
    /// `start` senders are spawned now, clamped into the pool.
    pub fn new(senders: Vec<S>, start: usize) -> Pool<S>
    where
        S: 'static,
    {
        let most = senders.len();
        let mut senders = senders.into_iter();
        Pool::made(
            most,
            move || senders.next().expect("no more are made than there are senders"),
            start,
        )
    }

    /// A pool of up to `most` senders, at least one, each made by `make` when it is first spawned. `start` senders are
    /// spawned now, clamped into the pool.
    pub fn made(most: usize, make: impl FnMut() -> S + Send + 'static, start: usize) -> Pool<S> {
        assert!(most > 0, "a pool needs at least one sender");
        let jobs = Arc::new(Jobs {
            waiting: Mutex::new((VecDeque::new(), false)),
            arrived: Condvar::new(),
        });
        let (done_tx, done_rx) = sync_channel(most * 4);
        let mut pool = PoolState {
            done: done_rx,
            done_tx: Some(done_tx),
            handles: Vec::new(),
            make: Box::new(make),
            unspawned: most,
            charge: None,
            started: 0,
            outstanding: 0,
            batches: HashMap::new(),
            answered: Vec::new(),
        };
        for _ in 0..start.max(1) {
            pool.spawn_one(&jobs);
        }
        pool.started = pool.handles.len();
        Pool {
            jobs,
            state: Mutex::new(pool),
            senders_held: Arc::default(),
        }
    }

    /// The pool, each sender it spawns past those spawned at the start taking `bytes` of `account` first.
    pub fn charging(self, account: Arc<MemoryAccount>, bytes: usize) -> Pool<S> {
        let senders_held = self.senders_held.clone();
        let held = account.grant();
        self.state.lock().charge = Some(Charge {
            account,
            bytes,
            held,
            senders_held,
        });
        self
    }

    /// What the senders spawned past those spawned at the start hold of the account they are charged to.
    pub fn senders_held(&self) -> usize {
        self.senders_held.load(Ordering::Relaxed)
    }

    /// Senders given a thread so far.
    pub fn spawned(&self) -> usize {
        self.state.lock().handles.len()
    }

    /// Hand `jobs` over as `batch`, each to a sender of its own, without waiting: a sender is spawned for each request
    /// beyond those the spawned senders have, while the pool may spawn one, and the rest wait for a sender to come free.
    /// The batch completes once, when the last of them is answered: with every refusal they report, and the rows of
    /// any that failed as undelivered. `jobs` is never empty: no answer would complete a batch of none.
    pub fn submit(&self, batch: BatchId, jobs: Vec<S::Job>) {
        debug_assert!(!jobs.is_empty(), "a batch of no requests is never answered");
        let mut pool = self.state.lock();
        // Counted before any is sent: an answer that comes while a later one is pushed must not complete it.
        pool.batches.entry(batch).or_default().open += jobs.len();
        for job in jobs {
            if pool.outstanding >= pool.handles.len() {
                // A sender whose answer has arrived is free: spawn only when none is.
                pool.take_arrived();
            }
            if pool.outstanding >= pool.handles.len() {
                pool.spawn_one(&self.jobs);
            }
            // Senders that have all stopped are found out when their completions channel closes.
            self.jobs.push((batch, job));
            pool.outstanding += 1;
        }
    }

    /// Completions that have arrived, without waiting. `Err` only once every sender has stopped: a failed request is
    /// its batch's completion, naming what did not land.
    pub fn poll(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut pool = self.state.lock();
        if !pool.take_arrived() {
            return Err(IoError::transient("every destination sender thread has stopped"));
        }
        Ok(std::mem::take(&mut pool.answered))
    }

    /// Requests submitted and not yet answered.
    pub fn outstanding(&self) -> usize {
        self.state.lock().outstanding
    }
}

impl<S: Sender> PoolState<S> {
    /// Makes one more sender and gives it its thread, taking from `jobs`, if the pool has room for one and, past those
    /// spawned at the start, its charge is taken.
    fn spawn_one(&mut self, jobs: &Arc<Jobs<S::Job>>) {
        if self.unspawned == 0
            || (self.handles.len() >= self.started && self.charge.as_mut().is_some_and(|c| !c.take()))
        {
            return;
        }
        if let Some(done_tx) = self.done_tx.clone() {
            self.unspawned -= 1;
            let mut s = (self.make)();
            let jobs = jobs.clone();
            self.handles.push(
                crate::sync::spawn("smeltr-destination-sender", move || {
                    while let Some((batch, job)) = jobs.take() {
                        let outcome = s.send_one(job);
                        if done_tx.send((batch, outcome)).is_err() {
                            break;
                        }
                    }
                })
                .expect("spawn destination sender"),
            );
        }
        if self.unspawned == 0 {
            self.done_tx = None;
        }
    }

    /// One request of `batch` answered. Its batch completes into `answered` once none is left open.
    fn answered(&mut self, batch: BatchId, outcome: Delivered) {
        self.outstanding -= 1;
        let answers = self.batches.entry(batch).or_default();
        answers.open = answers.open.saturating_sub(1);
        answers.rejections.extend(outcome.rejections);
        answers.throttled |= outcome.throttled;
        if let Some(more) = outcome.undelivered {
            match &mut answers.undelivered {
                Some(u) => {
                    u.rows.extend(more.rows);
                    // A failure outranks a throttle: the batch's rows wait out a stall, not a service that answered.
                    if u.error.throttled_wait().is_some() && more.error.throttled_wait().is_none() {
                        u.error = more.error;
                    }
                }
                None => answers.undelivered = Some(more),
            }
        }
        if answers.open > 0 {
            return;
        }
        let answers = self.batches.remove(&batch).unwrap_or_default();
        self.answered.push(BatchCompletion {
            batch,
            rejections: answers.rejections,
            throttled: answers.throttled,
            undelivered: answers.undelivered,
        });
    }

    /// Take every answer that has arrived, without waiting, into `answered`. False once every sender has stopped.
    fn take_arrived(&mut self) -> bool {
        loop {
            match self.done.try_recv() {
                Ok((batch, outcome)) => self.answered(batch, outcome),
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Disconnected) => return false,
            }
        }
    }
}

/// What the answered requests of one batch said, while any of its requests is open.
#[derive(Default)]
struct Answers {
    open: usize,
    rejections: Vec<Rejection>,
    throttled: bool,
    /// Every failed request's rows, under the first one's error.
    undelivered: Option<Undelivered>,
}

impl<S: Sender> Drop for Pool<S> {
    fn drop(&mut self) {
        // Closing the job queue ends the sender loops.
        self.jobs.close();
        for h in self.state.lock().handles.drain(..) {
            let _ = h.join();
        }
    }
}
