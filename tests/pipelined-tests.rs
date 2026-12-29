//! `io::pipelined::Pool` — the shared machinery a blocking destination
//! gets `dispatch`/`poll_completions` from.

use crate::harness::{wait_for, wait_until};
use smeltr::io::pipelined::{Delivered, Pool, Sender};
use smeltr::io::{BatchCompletion, IoError, Rejection, Undelivered};
use smeltr::memory_bank::MemoryBank;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// How long a test waits for what it expects.
const WITHIN: Duration = Duration::from_secs(5);

/// What `pool` reports once `n` batches are answered, or the first failure it reports.
fn answered<S: Sender>(pool: &Pool<S>, n: usize) -> Result<Vec<BatchCompletion>, IoError> {
    let mut done = Vec::new();
    let mut failed = None;
    wait_for(&format!("{n} batches to be answered"), WITHIN, || match pool.poll() {
        Ok(more) => {
            done.extend(more);
            (done.len() >= n).then_some(())
        }
        Err(e) => {
            failed = Some(e);
            Some(())
        }
    })
    .map_err(IoError::transient)?;
    match failed {
        Some(e) => Err(e),
        None => Ok(done),
    }
}

/// Long enough for a submit that is not blocked to have returned.
const SUBMIT_RETURNS: Duration = Duration::from_millis(150);

/// Long enough for a sender that has returned to have handed its answer over.
const ANSWER_HANDED_OVER: Duration = Duration::from_millis(20);

/// A request that failed, its batch's rows 3 and 4 undelivered.
fn failed() -> Delivered {
    Delivered {
        rejections: Vec::new(),
        throttled: false,
        undelivered: Some(Undelivered {
            error: smeltr::io::IoError::transient("cluster said no"),
            rows: vec![3, 4],
        }),
    }
}

/// A sender that sleeps, so overlap is observable as wall time.
struct Slow {
    delay: Duration,
    concurrent: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl Sender for Slow {
    type Job = u32;
    fn send_one(&mut self, _job: u32) -> Delivered {
        let now = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(self.delay);
        self.concurrent.fetch_sub(1, Ordering::SeqCst);
        Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        }
    }
}

fn slow_pool(n: usize, delay: Duration) -> (Pool<Slow>, Arc<AtomicUsize>) {
    let concurrent = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let senders = (0..n)
        .map(|_| Slow {
            delay,
            concurrent: concurrent.clone(),
            peak: peak.clone(),
        })
        .collect();
    (Pool::new(senders, n), peak)
}

/// A sender that holds each delivery until `n` are in flight at once, or
/// until a deadline, so overlap is observed directly rather than as wall time.
struct Meeting {
    n: usize,
    concurrent: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl Sender for Meeting {
    type Job = u32;
    fn send_one(&mut self, _job: u32) -> Delivered {
        let now = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        // Generous, so a loaded machine's late thread still arrives; a pool
        // that serializes waits it out once per delivery and fails below.
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.peak.load(Ordering::SeqCst) < self.n && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.concurrent.fetch_sub(1, Ordering::SeqCst);
        Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        }
    }
}

#[test]
fn round_trips_actually_overlap() {
    // The property the whole module exists for. Four deliveries through four
    // senders must be in flight at once: if they are not, the pool is a
    // single background thread with extra steps, which buys nothing against
    // a destination whose cost is one round trip.
    let concurrent = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let senders = (0..4)
        .map(|_| Meeting {
            n: 4,
            concurrent: concurrent.clone(),
            peak: peak.clone(),
        })
        .collect();
    let pool = Pool::new(senders, 4);
    for b in 0..4u64 {
        pool.submit(b, vec![b as u32]);
    }
    let done = answered(&pool, 4).unwrap();

    assert_eq!(done.len(), 4);
    assert_eq!(peak.load(Ordering::SeqCst), 4, "all four ran at once");
}

#[test]
fn one_sender_serializes() {
    // The contrast, so the test above is measuring the pool and not the
    // machine being fast.
    let (pool, peak) = slow_pool(1, Duration::from_millis(60));
    let t = Instant::now();
    for b in 0..3u64 {
        pool.submit(b, vec![b as u32]);
    }
    answered(&pool, 3).unwrap();
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    assert!(t.elapsed() >= Duration::from_millis(150), "one sender cannot overlap");
}

/// Held until `release` is set. Deliberately not a `Barrier`: a barrier
/// is re-armed after it trips, so a sender that took a second job would
/// block on it again with nobody left to release it -- which deadlocked
/// this test the first time.
struct Blocked(Arc<AtomicBool>);
impl Sender for Blocked {
    type Job = ();
    fn send_one(&mut self, _job: ()) -> Delivered {
        while !self.0.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(2));
        }
        Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        }
    }
}

/// A submit never waits: what is in flight is bounded by the destination's budget, not by the pool. With every sender
/// busy the request waits for one to come free.
#[test]
fn a_submit_with_every_sender_busy_returns_and_waits_for_one() {
    let gate = Arc::new(AtomicBool::new(false));
    let pool = Pool::new(vec![Blocked(gate.clone()), Blocked(gate.clone())], 2);
    for b in 0..3u64 {
        pool.submit(b, vec![()]);
    }
    assert_eq!(
        pool.outstanding(),
        3,
        "the third was taken while both senders were busy"
    );
    std::thread::sleep(SUBMIT_RETURNS);
    assert!(
        pool.poll().unwrap().is_empty(),
        "nothing answered while every sender is held"
    );
    gate.store(true, Ordering::SeqCst);
    answered(&pool, 3).unwrap();
}

struct Failing(bool);
impl Sender for Failing {
    type Job = ();
    fn send_one(&mut self, _job: ()) -> Delivered {
        if self.0 {
            failed()
        } else {
            Delivered {
                rejections: vec![Rejection::of(&[], 2, "mapping conflict")],
                throttled: false,
                undelivered: None,
            }
        }
    }
}

#[test]
fn a_failure_and_rejections_come_back_with_their_batch() {
    let pool = Pool::new(vec![Failing(true)], 1);
    pool.submit(7, vec![()]);
    let done = answered(&pool, 1).expect("a failed request is its batch's answer");
    assert_eq!(done.len(), 1);
    let undelivered = done[0].undelivered.as_ref().expect("the failure must surface");
    assert!(undelivered.error.to_string().contains("cluster said no"));
    assert_eq!(undelivered.rows, vec![3, 4], "naming the rows it did not land");

    let pool = Pool::new(vec![Failing(false)], 1);
    pool.submit(9, vec![()]);
    let done = answered(&pool, 1).unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].batch, 9, "attributed to the batch that produced it");
    assert_eq!(done[0].rejections.len(), 1);
    assert_eq!(done[0].rejections[0].doc, 2);
}

#[test]
fn dropping_the_pool_does_not_hang() {
    // The sender loops end when the job channel closes; without that the
    // join in `Drop` waits on a `recv` that never returns.
    let (pool, _) = slow_pool(2, Duration::from_millis(1));
    drop(pool);
}

/// Lands at once.
struct Instant0;
impl Sender for Instant0 {
    type Job = ();
    fn send_one(&mut self, _job: ()) -> Delivered {
        Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        }
    }
}

/// A sender gets its thread when every one spawned is busy, and keeps it once they are idle again.
#[test]
fn a_sender_is_spawned_when_every_one_is_busy_and_kept() {
    let gate = Arc::new(AtomicBool::new(false));
    let pool = Pool::new((0..8).map(|_| Blocked(gate.clone())).collect(), 2);
    assert_eq!(pool.spawned(), 2, "only the senders it starts with");
    for b in 0..5u64 {
        pool.submit(b, vec![()]);
    }
    assert_eq!(pool.spawned(), 5, "one more each time every sender was busy");
    gate.store(true, Ordering::SeqCst);
    answered(&pool, 5).unwrap();
    pool.submit(5, vec![()]);
    assert_eq!(pool.spawned(), 5, "an idle sender takes the next batch");
}

/// A sender that answers at once and counts what it has sent.
struct Counted(Arc<AtomicUsize>);
impl Sender for Counted {
    type Job = ();
    fn send_one(&mut self, job: ()) -> Delivered {
        let answer = Instant0.send_one(job);
        self.0.fetch_add(1, Ordering::SeqCst);
        answer
    }
}

/// A sender whose answer has arrived is free, collected or not: no sender is spawned past it.
#[test]
fn a_sender_that_has_answered_is_not_counted_busy() {
    let sent = Arc::new(AtomicUsize::new(0));
    let pool = Pool::new((0..8).map(|_| Counted(sent.clone())).collect(), 1);
    for b in 0..4u64 {
        pool.submit(b, vec![()]);
        // Counted as the sender returns: the pause covers only its handing the answer over, not its being scheduled.
        wait_until("the sender to return", WITHIN, || {
            sent.load(Ordering::SeqCst) > b as usize
        });
        std::thread::sleep(ANSWER_HANDED_OVER);
    }
    assert_eq!(pool.spawned(), 1);
    assert_eq!(pool.poll().unwrap().len(), 4, "every answer is still reported");
}

/// A sender past the start is spawned only when the queue's account has room for it. If the account refuses, a batch
/// waits until a sender already spawned is free.
#[test]
fn a_sender_past_the_start_waits_for_room_in_the_queues_account() {
    let gate = Arc::new(AtomicBool::new(false));
    // Room in the account for one sender of 6 bytes.
    let bank = MemoryBank::new(6);
    let pool = Pool::new((0..8).map(|_| Blocked(gate.clone())).collect(), 2).charging(bank.open(0), 6);
    for b in 0..3u64 {
        pool.submit(b, vec![()]);
    }
    assert_eq!(pool.spawned(), 3, "the two it started with, and the one given");
    assert_eq!(pool.senders_held(), 6, "the one given holds its 6");
    pool.submit(3, vec![()]);
    assert_eq!(
        pool.spawned(),
        3,
        "no sender was given, so the fourth waits for one to come free"
    );
    std::thread::sleep(SUBMIT_RETURNS);
    assert!(
        pool.poll().unwrap().is_empty(),
        "nothing answered while every sender is held"
    );
    gate.store(true, Ordering::SeqCst);
    answered(&pool, 4).unwrap();
    drop(pool);
    assert!(
        bank.open(0).try_take(6).unwrap().is_some(),
        "the pool gave back the 6 bytes its sender held"
    );
}

/// A sender past the start ends once it is idle and gives its memory back. Those it started with stay, and the next
/// burst spawns another.
#[test]
fn an_idle_sender_past_the_start_ends_and_gives_its_memory_back() {
    let gate = Arc::new(AtomicBool::new(false));
    let bank = MemoryBank::new(6);
    let blocked = gate.clone();
    let pool = Pool::made(8, move || Blocked(blocked.clone()), 2).charging(bank.open(0), 6);
    let other = bank.open(0);
    for burst in 0..2 {
        gate.store(false, Ordering::SeqCst);
        for b in 0..3u64 {
            pool.submit(3 * burst + b, vec![()]);
        }
        assert_eq!(
            (pool.spawned(), pool.senders_held()),
            (3, 6),
            "one more than it started with"
        );
        assert!(other.try_take(6).unwrap().is_none(), "its memory is not free");
        gate.store(true, Ordering::SeqCst);
        answered(&pool, 3).unwrap();
        wait_until("the idle sender to end", WITHIN, || pool.senders_held() == 0);
        assert_eq!(pool.spawned(), 2, "the two it started with");
        assert!(other.try_take(6).unwrap().is_some(), "its memory is free");
    }
}

/// Light, steady traffic goes to the sender the pool started with, so every extra sender of a burst ends, even while
/// requests keep coming.
#[test]
fn steady_traffic_keeps_no_sender_it_does_not_need() {
    const BETWEEN: Duration = Duration::from_millis(50);
    let gate = Arc::new(AtomicBool::new(false));
    let blocked = gate.clone();
    let bank = MemoryBank::new(3);
    let pool = Pool::made(8, move || Blocked(blocked.clone()), 1).charging(bank.open(0), 1);
    for b in 0..4u64 {
        pool.submit(b, vec![()]);
    }
    assert_eq!(pool.senders_held(), 3, "three more than it started with");
    gate.store(true, Ordering::SeqCst);
    answered(&pool, 4).unwrap();
    let mut b = 4;
    wait_until("the senders not needed to end", WITHIN, || {
        pool.submit(b, vec![()]);
        b += 1;
        std::thread::sleep(BETWEEN);
        pool.poll().unwrap();
        pool.senders_held() == 0
    });
}

#[test]
fn a_start_above_the_sender_count_is_clamped_to_it() {
    let pool = Pool::new((0..2).map(|_| Instant0).collect(), 99);
    assert_eq!(pool.spawned(), 2);
}

/// Answers after the job's wait in milliseconds, failing an odd one.
struct FailsLate;
impl Sender for FailsLate {
    type Job = u64;
    fn send_one(&mut self, wait: u64) -> Delivered {
        std::thread::sleep(Duration::from_millis(wait));
        if wait % 2 == 1 {
            return failed();
        }
        Delivered {
            rejections: Vec::new(),
            throttled: false,
            undelivered: None,
        }
    }
}

#[test]
fn a_failed_batch_is_reported_beside_the_batches_that_landed() {
    // Landed, failed, landed, in that order on the channel.
    let pool = Pool::new(vec![FailsLate, FailsLate, FailsLate], 3);
    pool.submit(1, vec![0]);
    pool.submit(2, vec![51]);
    pool.submit(3, vec![100]);
    let mut done = Vec::new();
    wait_until("the three batches to be answered", WITHIN, || {
        done.extend(pool.poll().expect("a failure fails no poll"));
        done.len() == 3
    });
    let failed: Vec<(u64, bool)> = done.iter().map(|c| (c.batch, c.undelivered.is_some())).collect();
    assert_eq!(failed, vec![(1, false), (2, true), (3, false)]);

    let pool = Pool::new(vec![FailsLate, FailsLate], 2);
    pool.submit(1, vec![0]);
    pool.submit(2, vec![51]);
    let mut done = answered(&pool, 2).expect("nor the poll");
    done.sort_by_key(|c| c.batch);
    let failed: Vec<(u64, bool)> = done.iter().map(|c| (c.batch, c.undelivered.is_some())).collect();
    assert_eq!(failed, vec![(1, false), (2, true)]);
}

/// Refuses the document its job names after waiting its milliseconds, or fails where it names none.
struct Part;
impl Sender for Part {
    type Job = (u64, Option<usize>);
    fn send_one(&mut self, (wait, doc): (u64, Option<usize>)) -> Delivered {
        std::thread::sleep(Duration::from_millis(wait));
        let Some(doc) = doc else {
            return failed();
        };
        Delivered {
            rejections: vec![Rejection::of(&[], doc, "mapping conflict")],
            throttled: doc == 1,
            undelivered: None,
        }
    }
}

/// A batch handed over as several requests is sent side by side and completes once, after its last request, with
/// what every request refused.
#[test]
fn a_batch_of_several_requests_completes_once_with_all_their_refusals() {
    /// A pause, counted from the submit, that ends after the second request's answer (100 ms) and before the third's
    /// (150 ms).
    const BEFORE_THE_LAST_ANSWER: Duration = Duration::from_millis(120);
    let pool = Pool::new((0..3).map(|_| Part).collect(), 3);
    pool.submit(7, vec![(50, Some(0)), (100, Some(1)), (150, Some(2))]);
    std::thread::sleep(BEFORE_THE_LAST_ANSWER);
    assert!(
        pool.poll().unwrap().is_empty(),
        "not before its last request is answered"
    );
    let done = answered(&pool, 1).unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].batch, 7);
    let mut docs: Vec<usize> = done[0].rejections.iter().map(|r| r.doc).collect();
    docs.sort();
    assert_eq!(docs, vec![0, 1, 2]);
    assert!(done[0].throttled, "throttled when any of its requests was");
}

/// A failure in any request of a batch completes the batch as failed, once every request of it is answered, with what
/// the others refused, and a batch beside it still lands.
#[test]
fn a_failed_request_fails_its_batch_and_no_other() {
    let pool = Pool::new((0..3).map(|_| Part).collect(), 3);
    pool.submit(1, vec![(0, None), (1000, Some(0))]);
    pool.submit(2, vec![(0, Some(5))]);
    let done = wait_for("the batch beside the failed one to land", WITHIN, || {
        Some(pool.poll().expect("the batch beside it lands")).filter(|done| !done.is_empty())
    })
    .unwrap_or_default();
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![2]);
    assert!(pool.poll().unwrap().is_empty(), "not while a request of it is open");
    let done = answered(&pool, 1).unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].batch, 1);
    assert!(done[0].undelivered.is_some(), "then the failure");
    assert_eq!(done[0].rejections.iter().map(|r| r.doc).collect::<Vec<_>>(), vec![0]);
    assert_eq!(pool.outstanding(), 0);
}

/// A batch whose requests wait for the one sender completes once, after the last: an answer that comes while a later
/// request waits does not complete it.
#[test]
fn a_batch_waiting_on_one_sender_completes_once_after_its_last_request() {
    let pool = Pool::new(vec![Part], 1);
    pool.submit(7, vec![(10, Some(0)), (10, None), (10, Some(2))]);
    let done = answered(&pool, 1).unwrap();
    assert_eq!(done.len(), 1, "once");
    assert!(done[0].undelivered.is_some(), "its second request failed");
    assert_eq!(done[0].rejections.iter().map(|r| r.doc).collect::<Vec<_>>(), vec![0, 2]);
    assert!(pool.poll().unwrap().is_empty());
}

/// A sender is made when it is first spawned, so a pool that never needs more than it starts with makes no more.
#[test]
fn a_sender_is_made_only_when_it_is_spawned() {
    let made = Arc::new(AtomicUsize::new(0));
    let counted = made.clone();
    let pool = Pool::made(
        64,
        move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Failing(false)
        },
        2,
    );
    assert_eq!(made.load(Ordering::SeqCst), 2, "the two it starts with");
    assert_eq!(pool.spawned(), 2);
}

/// Dropping a pool with more answers waiting than its channel holds ends its senders.
#[test]
fn dropping_a_pool_with_many_unread_answers_does_not_hang() {
    let (pool, _) = slow_pool(2, Duration::ZERO);
    for batch in 0..50 {
        pool.submit(batch, vec![0]);
    }
    let dropped = std::thread::spawn(move || drop(pool));
    wait_until("the pool to be dropped", WITHIN, || dropped.is_finished());
}
