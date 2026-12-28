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
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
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

/// How long a sender waits for a job before it hands its free pages back or, if it is an extra one, ends. The wait gives
/// what the last request freed, and the connection, a chance to be reused.
const IDLE: Duration = Duration::from_millis(100);

/// Jobs waiting for a sender. A queue under a condvar rather than a channel, so every idle sender waits at once and
/// each notices on its own that it has gone idle; a shared channel receiver lets one sender wait while the rest queue
/// on its lock.
struct Jobs<J> {
    state: Mutex<JobsState<J>>,
    arrived: Condvar,
}

struct JobsState<J> {
    waiting: VecDeque<(BatchId, J)>,
    /// Senders spawned that have not ended.
    senders: usize,
    closed: bool,
}

impl<J> Jobs<J> {
    /// Queues `job`, and returns how many senders there are to take it. None of them ends before the job is taken.
    fn push(&self, job: (BatchId, J)) -> usize {
        let mut state = self.state.lock();
        state.waiting.push_back(job);
        self.arrived.notify_one();
        state.senders
    }

    fn close(&self) {
        self.state.lock().closed = true;
        self.arrived.notify_all();
    }

    /// The next job, or `None` when the sender is to end: once closed, or once a `spare` sender is idle. Any other
    /// sender hands its thread's free pages back once per idle stretch.
    fn take(&self, spare: bool) -> Option<(BatchId, J)> {
        let mut state = self.state.lock();
        let mut released = false;
        loop {
            if let Some(job) = state.waiting.pop_front() {
                return Some(job);
            }
            if state.closed {
                return None;
            }
            if released {
                state = self.arrived.wait(state);
                continue;
            }
            let (held, timeout) = self.arrived.wait_timeout(state, IDLE);
            state = held;
            if timeout.timed_out() && state.waiting.is_empty() {
                if spare {
                    state.senders -= 1;
                    return None;
                }
                drop(state);
                crate::core::buffer::release_idle();
                released = true;
                state = self.state.lock();
            }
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
        let jobs = Arc::new(Jobs {
            state: Mutex::new(JobsState {
                waiting: VecDeque::new(),
                senders: 0,
                closed: false,
            }),
            arrived: Condvar::new(),
        });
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
    /// ends once it is idle for `IDLE`, and gives them back.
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
        self.jobs.state.lock().senders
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
        // Read before the answers are taken, so none a sender gave before it stopped is missed.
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
        if jobs.state.lock().senders >= self.most || charge.is_some_and(|c| !c.take()) {
            return;
        }
        jobs.state.lock().senders += 1;
        self.handles.retain(|h| !h.is_finished());
        let mut s = (self.make)();
        let (jobs, done_tx, charge) = (jobs.clone(), self.done_tx.clone(), charge.cloned());
        self.handles.push(
            crate::sync::spawn("smeltr-destination-sender", move || {
                while let Some((batch, job)) = jobs.take(charge.is_some()) {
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
