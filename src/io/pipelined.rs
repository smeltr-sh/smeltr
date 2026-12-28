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
use crate::sync::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::{JoinHandle, Thread};
use std::time::{Duration, Instant};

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

/// How long a sender waits for a job before it hands its free pages back. The wait gives what the last request freed a
/// chance to be reused.
const IDLE: Duration = Duration::from_millis(100);

/// How long an extra sender waits for a job before it ends. About every 10 seconds, pacing halves what a destination is
/// sent, for at least 200 ms and at least one round trip. The wait is longer than that unless round trips are slow, so a
/// sender seldom ends then only to connect again.
const EXTRA_IDLE: Duration = Duration::from_secs(1);

/// Jobs waiting for a sender.
struct Jobs<J>(Mutex<JobsState<J>>);

struct JobsState<J> {
    waiting: VecDeque<(BatchId, J)>,
    /// Senders waiting for a job and whether each is an extra one: the extra ones first, each kind in the order they
    /// began to wait. The last one takes the next job, so extra senders that the traffic does not need stay idle.
    idle: Vec<(Thread, bool)>,
    /// Senders spawned that have not ended.
    senders: usize,
    closed: bool,
}

impl<J> Jobs<J> {
    /// Queues `job`, and returns how many senders there are to take it. The extra ones may end first, and
    /// leave the job to the others.
    fn push(&self, job: (BatchId, J)) -> usize {
        let mut state = self.0.lock();
        state.waiting.push_back(job);
        if let Some((sender, _)) = state.idle.pop() {
            sender.unpark();
        }
        state.senders
    }

    fn close(&self) {
        let mut state = self.0.lock();
        state.closed = true;
        state.idle.drain(..).for_each(|(sender, _)| sender.unpark());
    }

    /// The next job, or `None` when the sender is to end: once closed, or, for an extra sender, once it has been idle
    /// for `EXTRA_IDLE` or a claim waits in its memory bank. `charge` is an extra sender's memory. A sender hands its
    /// thread's free pages back once per idle stretch.
    fn take(&self, charge: Option<&Charge>) -> Option<(BatchId, J)> {
        let (me, since) = (std::thread::current(), Instant::now());
        let extra = charge.is_some();
        let mut released = false;
        loop {
            let idle = since.elapsed();
            let claimed = charge.is_some_and(|c| c.held.lock().claimed());
            let mut state = self.0.lock();
            if !state.waiting.is_empty() || state.closed || claimed || (extra && idle >= EXTRA_IDLE) {
                state.idle.retain(|(sender, _)| sender.id() != me.id());
                let job = if claimed { None } else { state.waiting.pop_front() };
                state.senders -= usize::from(job.is_none());
                return job;
            }
            // A sender that wakes without a job keeps its place.
            if !state.idle.iter().any(|(sender, _)| sender.id() == me.id()) {
                state.idle.push((me.clone(), extra));
                state.idle.sort_by_key(|&(_, extra)| !extra);
            }
            drop(state);
            if idle >= IDLE && !released {
                crate::core::buffer::release_idle();
                released = true;
            }
            std::thread::park_timeout(if released { EXTRA_IDLE } else { IDLE });
        }
    }
}

/// Runs several [`Sender`]s concurrently, keyed by batch. Any thread may submit to it.
pub struct Pool<S: Sender> {
    jobs: Arc<Jobs<S::Job>>,
    state: Mutex<PoolState<S>>,
    /// What a sender past those spawned at the start takes before it is made. A refusal leaves that sender unspawned,
    /// and a batch waits for a spawned sender to come free. `None` spawns freely.
    charge: Option<Charge>,
}

/// Where a sender spawned past those spawned at the start takes its memory: `bytes` of an account, kept until the
/// sender ends.
#[derive(Clone)]
struct Charge {
    bytes: usize,
    /// The memory all of them use.
    held: Arc<Mutex<MemoryGrant>>,
}

impl Charge {
    /// Takes what one more sender holds, if the account has room for it now.
    fn take(&self) -> bool {
        matches!(self.held.lock().try_take_more(self.bytes), Ok(true))
    }
}

/// What submitting and polling change.
struct PoolState<S: Sender> {
    done: Receiver<(BatchId, Delivered)>,
    /// What a sender spawned later reports on.
    done_tx: SyncSender<(BatchId, Delivered)>,
    handles: Vec<JoinHandle<()>>,
    /// Makes each sender as it is spawned, so one never spawned holds nothing.
    make: Box<dyn FnMut() -> S + Send>,
    /// The most senders at once.
    most: usize,
    /// Requests submitted and not yet answered, waiting for a sender or with one.
    outstanding: usize,
    /// Each batch with a request not yet answered: what its answered requests said so far.
    batches: HashMap<BatchId, Answers>,
    /// Batches answered, held for the next `poll`.
    answered: Vec<BatchCompletion>,
}

impl<S: Sender> Pool<S> {
    /// One thread per sender, each owning its own connection, spawned when every spawned one is busy. A sender idle for
    /// longer than `IDLE` hands back the pages its last request freed.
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
        let jobs = Arc::new(Jobs(Mutex::new(JobsState {
            waiting: VecDeque::new(),
            idle: Vec::new(),
            senders: 0,
            closed: false,
        })));
        let (done_tx, done_rx) = sync_channel(most * 4);
        let mut pool = PoolState {
            done: done_rx,
            done_tx,
            handles: Vec::new(),
            make: Box::new(make),
            most,
            outstanding: 0,
            batches: HashMap::new(),
            answered: Vec::new(),
        };
        for _ in 0..start.max(1) {
            pool.spawn_one(&jobs, None);
        }
        Pool {
            jobs,
            state: Mutex::new(pool),
            charge: None,
        }
    }

    /// The pool, each sender it spawns past those spawned at the start taking `bytes` of `account` first. Such a sender
    /// ends once it is idle for `EXTRA_IDLE` or a claim waits in the account's bank, and gives them back.
    pub fn charging(mut self, account: Arc<MemoryAccount>, bytes: usize) -> Pool<S> {
        self.charge = Some(Charge {
            bytes,
            held: Arc::new(Mutex::new(account.grant())),
        });
        self
    }

    /// What the senders spawned past those spawned at the start hold of the account they are charged to.
    pub fn senders_held(&self) -> usize {
        self.charge.as_ref().map_or(0, |c| c.held.lock().bytes())
    }

    /// Senders with a thread now.
    pub fn spawned(&self) -> usize {
        self.jobs.0.lock().senders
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
            pool.outstanding += 1;
            let senders = self.jobs.push((batch, job));
            if pool.outstanding > senders {
                // A sender whose answer has arrived is free: spawn only when none is.
                pool.take_arrived();
            }
            if pool.outstanding > senders {
                pool.spawn_one(&self.jobs, self.charge.as_ref());
            }
        }
    }

    /// Completions that have arrived, without waiting. `Err` only once every sender has stopped: a failed request is
    /// its batch's completion, naming what did not land.
    pub fn poll(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut pool = self.state.lock();
        let stopped = pool.handles.iter().all(JoinHandle::is_finished);
        pool.take_arrived();
        if stopped {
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
    /// Makes one more sender and gives it its thread, taking from `jobs`, if the pool may have one more and `charge`,
    /// if there is one, is taken.
    fn spawn_one(&mut self, jobs: &Arc<Jobs<S::Job>>, charge: Option<&Charge>) {
        if jobs.0.lock().senders >= self.most || charge.is_some_and(|c| !c.take()) {
            return;
        }
        jobs.0.lock().senders += 1;
        self.handles.retain(|h| !h.is_finished());
        let mut s = (self.make)();
        let (jobs, done_tx, charge) = (jobs.clone(), self.done_tx.clone(), charge.cloned());
        self.handles.push(
            crate::sync::spawn("smeltr-destination-sender", move || {
                while let Some((batch, job)) = jobs.take(charge.as_ref()) {
                    let outcome = s.send_one(job);
                    if done_tx.send((batch, outcome)).is_err() {
                        break;
                    }
                }
                drop(s);
                if let Some(charge) = charge {
                    drop(charge.held.lock().split(charge.bytes));
                }
            })
            .expect("spawn destination sender"),
        );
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

    /// Take every answer that has arrived, without waiting, into `answered`.
    fn take_arrived(&mut self) {
        while let Ok((batch, outcome)) = self.done.try_recv() {
            self.answered(batch, outcome);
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
