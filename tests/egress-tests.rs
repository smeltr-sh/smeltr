//! The egress stage: one thread per destination, shared by every reader.

use crate::harness::{wait_for, wait_until};
use smeltr::core::id::DestId;
use std::time::Duration;

use crate::harness::fake::{AsyncDestination, FakeDestination};
use smeltr::io::{BatchCompletion, BatchId, Destination, IoError, Opener, OutgoingRecord, OwnedRecord, SalvageTarget};
use smeltr::memory_bank::{MemoryAccount, MemoryBank};
use smeltr::metrics::{MetricValue, Metrics, MetricsHandle};
use smeltr::runtime::egress::{Egress, EgressHandle};
use smeltr::runtime::handoff::{Acks, BlockCause, Ready, Report, Reports, Returned};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// The queue budget these tests run under: a destination's egress queue budget.
const BUDGET: usize = 16_000_000;

fn metrics() -> MetricsHandle {
    MetricsHandle::new(Arc::new(Metrics::new()), "test")
}

fn timeout() -> Duration {
    Duration::from_secs(5)
}

/// Long enough for the egress thread to have acted on what it was handed.
const SETTLED: Duration = Duration::from_millis(50);

const MIB: usize = 1024 * 1024;

/// One lane's handle onto an egress thread: what a transform thread hands it, and what comes back to the lane, as
/// completions and blocks for held refusals.
struct Handle {
    egress: EgressHandle,
    /// The claim of the row that last found no room.
    claim: std::cell::RefCell<Option<smeltr::memory_bank::Claim>>,
    reports: Reports,
    acks: Acks,
    /// Why egress blocked the source for rows it refused and keeps, taken off the lane while looking for completions,
    /// for `take_held`.
    held: Vec<String>,
    /// Completions taken off the lane while looking for held refusals, for `poll_completions`.
    done: Vec<BatchCompletion>,
}

impl Handle {
    fn of(egress: &Egress) -> Handle {
        let (reports, acks) =
            smeltr::runtime::handoff::reports(smeltr::core::id::SourceId::new(0), Arc::new(Ready::new()).lane());
        Handle {
            egress: egress.handle(),
            claim: Default::default(),
            reports,
            acks,
            held: Vec::new(),
            done: Vec::new(),
        }
    }

    fn try_take(
        &self,
        rows: &[OwnedRecord],
    ) -> Result<Option<smeltr::memory_bank::MemoryGrant>, smeltr::memory_bank::TooLarge> {
        self.egress.try_take(rows, &mut self.claim.borrow_mut())
    }

    /// Everything that came back since the last look, sorted into completions and blocks for held refusals.
    fn gather(&mut self) -> Result<(), IoError> {
        while let Some(Returned { batch, rejections, .. }) = self.reports.take_returned() {
            self.done.push(completion(batch, rejections));
        }
        for r in self.acks.drain() {
            match r {
                Report::Acked { batch } => self.done.push(completion(batch, Vec::new())),
                Report::Block(BlockCause::Refused, why) => self.held.push(why),
                Report::Block(_, why) => return Err(IoError::transient(why)),
                _ => {}
            }
        }
        Ok(())
    }

    /// The delivery units acknowledged since the last call, with what was refused of each.
    fn poll_completions(&mut self) -> Result<Vec<BatchCompletion>, IoError> {
        self.gather()?;
        Ok(std::mem::take(&mut self.done))
    }

    /// Why the source was blocked for refusals the egress thread holds and sends again, since the last call.
    fn take_held(&mut self) -> Vec<String> {
        let _ = self.gather();
        std::mem::take(&mut self.held)
    }
}

fn completion(batch: BatchId, rejections: Vec<smeltr::io::Rejection>) -> BatchCompletion {
    BatchCompletion::answered(batch, rejections)
}

/// Hand `rows` to `h` as `batch` if it has room for them now, taking the room first as a transform thread does.
/// Returns false while it has none.
fn offer(h: &mut Handle, batch: u64, rows: &[OutgoingRecord<'_>]) -> bool {
    let rows: Vec<OwnedRecord> = rows.iter().map(OwnedRecord::from).collect();
    let Some(room) = h.try_take(&rows).expect("the destination could hold the rows") else {
        return false;
    };
    h.egress.send(batch, rows, room, &h.reports).unwrap();
    true
}

/// Hand `rows` to `h` as `batch`, which has room for them.
fn hand(h: &mut Handle, batch: u64, rows: &[OutgoingRecord<'_>]) {
    assert!(offer(h, batch, rows), "the destination has room");
}

/// Whether `h` has room for a delivery unit of one row of `bytes` now. The room is given back at once.
fn has_room(h: &Handle, bytes: usize) -> bool {
    let row = OwnedRecord {
        value: vec![0; bytes],
        ..OwnedRecord::default()
    };
    matches!(h.try_take(std::slice::from_ref(&row)), Ok(Some(_)))
}

/// What `h` reports once `n` batches have completed on it, or the first failure it reports. Waits up to
/// `timeout()`.
fn completions(h: &mut Handle, n: usize) -> Result<Vec<BatchCompletion>, IoError> {
    let mut done = Vec::new();
    let mut failed = None;
    wait_until(&format!("{n} batches to complete"), timeout(), || {
        match h.poll_completions() {
            Ok(got) => done.extend(got),
            Err(e) => failed = Some(e),
        }
        failed.is_some() || done.len() >= n
    });
    failed.map_or(Ok(done), Err)
}

/// One client, however many readers.
#[test]
fn every_reader_shares_one_destination_client() {
    let dest = FakeDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );

    let mut readers: Vec<_> = (0..3).map(|_| Handle::of(&egress)).collect();
    for (i, h) in readers.iter_mut().enumerate() {
        hand(h, i as u64, &[OutgoingRecord::new(format!("row-{i}").as_bytes())]);
        completions(h, 1).unwrap();
    }

    let mut sent: Vec<String> = dest
        .sent()
        .iter()
        .map(|r| String::from_utf8(r.value.clone()).unwrap())
        .collect();
    sent.sort();
    assert_eq!(sent, vec!["row-0", "row-1", "row-2"]);
}

/// Batch ids are per reader and collide; a completion reaches the reader
/// that dispatched it.
#[test]
fn completions_go_back_to_the_reader_that_dispatched_them() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );

    let mut first = Handle::of(&egress);
    let mut second = Handle::of(&egress);

    // Both readers call their batch 7.
    hand(&mut first, 7, &[OutgoingRecord::new(b"from-first")]);
    hand(&mut second, 7, &[OutgoingRecord::new(b"from-second")]);

    // Wait for both to reach the destination, then acknowledge them.
    let outstanding = wait_for("both batches to reach the destination", timeout(), || {
        Some(dest.outstanding()).filter(|sent| sent.len() == 2)
    })
    .unwrap_or_else(|late| panic!("{late}"));
    for b in outstanding {
        dest.complete(b);
    }

    // Each reader is told about its own batch 7, exactly once.
    for (label, h) in [("first", &mut first), ("second", &mut second)] {
        let done = completions(h, 1).unwrap();
        assert!(
            done.iter().all(|c| c.batch == 7),
            "{label} got a completion for someone else's batch: {:?}",
            done.iter().map(|c| c.batch).collect::<Vec<_>>()
        );
    }
}

/// A stopping deployment finishes what a destination holds rather than waiting for the destination's own moment: one
/// that acknowledges only when flushed, as a file destination does at its interval, acknowledges once finishing.
#[test]
fn a_finishing_destination_acknowledges_what_it_holds_without_waiting() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut reader = Handle::of(&egress);
    hand(&mut reader, 1, &[OutgoingRecord::new(b"held")]);
    wait_until("the batch to reach the destination", timeout(), || {
        dest.outstanding().len() == 1
    });
    assert_eq!(dest.outstanding().len(), 1, "the batch reached the destination");
    std::thread::sleep(SETTLED);
    assert!(
        reader.poll_completions().unwrap().is_empty(),
        "nothing is acknowledged before finishing"
    );

    egress.finish();
    let done = completions(&mut reader, 1).unwrap();
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![1]);
}

/// A destination that will not take records is reported stalled, and its batch stays unacknowledged.
#[test]
fn a_destination_that_never_drains_is_stalled_and_acknowledges_nothing() {
    let registry = Arc::new(Metrics::new());
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(FakeDestination::always_failing()),
        Duration::from_millis(200),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);

    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);

    wait_until("the destination to be reported stalled", timeout(), || {
        registry.snapshot().into_iter().any(|s| {
            s.key.name == "smeltr_destination_stalls_total" && matches!(s.value, MetricValue::Counter(n) if n > 0)
        })
    });
    assert!(h.poll_completions().unwrap().is_empty(), "nothing was delivered");
}

/// What opens `dest` once `ready` is set, and fails until then.
fn opens_once(ready: &Arc<AtomicBool>, dest: &AsyncDestination) -> Opener<dyn Destination> {
    let (ready, dest) = (ready.clone(), dest.clone());
    Box::new(move || match ready.load(Ordering::Relaxed) {
        true => Ok(Box::new(dest.clone())),
        false => Err(IoError::transient("no ticket")),
    })
}

/// A destination that cannot open is reported down before anything is sent to it, and has no room, however large the
/// delivery unit. Once it opens it is reported up, and takes what waited.
#[test]
fn a_destination_is_tried_until_it_opens_and_then_takes_what_waited() {
    let (registry, ready) = (Arc::new(Metrics::new()), Arc::new(AtomicBool::new(false)));
    let dest = AsyncDestination::new();
    dest.complete_on_send();
    let egress = Egress::start_or_open(
        DestId::new(0),
        "d",
        Err(opens_once(&ready, &dest)),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    let healthy = |want: f64| {
        (registry.snapshot().into_iter()).any(|s| {
            s.key.name == "smeltr_destination_healthy" && matches!(s.value, MetricValue::Gauge(v) if v == want)
        })
    };

    wait_until("the destination to be reported down", timeout(), || healthy(0.0));
    assert!(!offer(&mut h, 1, &[OutgoingRecord::new(b"row")]), "it has no room");
    assert!(!has_room(&h, BUDGET * 2), "how much fits is known once it opens");

    ready.store(true, Ordering::Relaxed);
    wait_until("the destination to take what waited", timeout(), || {
        offer(&mut h, 1, &[OutgoingRecord::new(b"row")])
    });
    assert!(healthy(1.0), "it is reported up");
    assert_eq!(completions(&mut h, 1).unwrap()[0].batch, 1);
    assert_eq!(dest.sent(), 1);
}

/// A destination that never opens does not hold up a stop, and what is handed over after it is refused.
#[test]
fn a_stop_ends_the_wait_for_a_destination_that_cannot_open() {
    let tries = Arc::new(AtomicUsize::new(0));
    let egress = Egress::start_or_open(
        DestId::new(0),
        "d",
        Err(Box::new({
            let tries = tries.clone();
            move || {
                tries.fetch_add(1, Ordering::Relaxed);
                Err(IoError::transient("no ticket"))
            }
        })),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    // The wait before the sixth try is over a second.
    wait_until("five tries", timeout(), || tries.load(Ordering::Relaxed) >= 5);

    let began = std::time::Instant::now();
    drop(egress);
    assert!(began.elapsed() < Duration::from_millis(500), "it stopped at once");

    let rows = [OwnedRecord::from(&OutgoingRecord::new(b"row"))];
    let room = h.try_take(&rows).unwrap().expect("a closed queue needs no room");
    assert!(h.egress.send(1, rows.to_vec(), room, &h.reports).is_err());
}

/// A stopping deployment does not try again to open a destination, so a try that takes long delays the stop once.
#[test]
fn a_finishing_destination_that_has_not_opened_is_not_tried_again() {
    let tries = Arc::new(AtomicUsize::new(0));
    let egress = Egress::start_or_open(
        DestId::new(0),
        "d",
        Err(Box::new({
            let tries = tries.clone();
            move || {
                tries.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(SETTLED);
                Err(IoError::transient("no ticket"))
            }
        })),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    wait_until("the first try", timeout(), || tries.load(Ordering::Relaxed) >= 1);
    egress.finish();
    // Without the stop, the waits before the next three tries are under half a second.
    std::thread::sleep(SETTLED * 10);
    assert_eq!(tries.load(Ordering::Relaxed), 1);
}

/// A delivery failure is re-sent from here, not re-run upstream.
#[test]
fn a_transient_failure_is_re_sent_from_here_not_re_run_upstream() {
    let dest = FakeDestination::new();
    // The first two attempts at this row fail; the third works.
    dest.fail_next_sends(2);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        Duration::from_secs(5),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);

    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);

    let done = completions(&mut h, 1)
        .expect("egress re-sends until the destination takes it, without telling the reader to re-run");
    assert_eq!(
        dest.sent().len(),
        1,
        "delivered exactly once, from the rows egress kept"
    );
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![1]);
}

/// The budget is the destination's own figure, not one constant for every destination: a destination configured
/// smaller refuses its readers sooner, on the same rows.
#[test]
fn each_destination_holds_its_own_budget() {
    let big = vec![b'x'; 500_000];
    let budget = 2 * smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&big))]);
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        Duration::from_millis(300),
        budget,
        crate::harness::account(budget),
        metrics(),
    );
    let mut h = Handle::of(&egress);

    for batch in 0..2 {
        hand(&mut h, batch, &[OutgoingRecord::new(&big)]);
    }
    wait_until("both batches to reach the destination", timeout(), || {
        dest.outstanding().len() == 2
    });
    assert_eq!(dest.outstanding().len(), 2, "both were sent");

    let started = std::time::Instant::now();
    assert!(
        !offer(&mut h, 2, &[OutgoingRecord::new(&big)]),
        "this destination's own budget is full"
    );
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "a full queue answers at once; it does not hold the thread"
    );
    assert!(!has_room(&h, big.len()), "still full: nothing was acknowledged");
}

/// A queue that frees room wakes the transform pool, so a lane parked on it is run again without polling.
#[test]
fn freed_room_wakes_the_pool() {
    let dest = AsyncDestination::new();
    let pool = Arc::new(Ready::new());
    let fills = [OutgoingRecord::new(b"fills the budget alone")];
    let budget = smeltr::io::held_bytes(&fills.iter().map(OwnedRecord::from).collect::<Vec<_>>());
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        budget,
        crate::harness::account(budget),
        metrics(),
    )
    .with_pool(pool.clone());
    let mut h = Handle::of(&egress);

    hand(&mut h, 1, &fills);
    wait_until("the batch to reach the destination", timeout(), || {
        dest.outstanding().len() == 1
    });
    assert!(
        !offer(&mut h, 2, &[OutgoingRecord::new(b"row")]),
        "the one unit fills the budget"
    );
    let bytes = 1;
    assert!(!has_room(&h, bytes));

    let parked = pool.lane();
    assert_eq!(
        pool.next(Duration::ZERO),
        Some(parked.lane()),
        "a new lane starts in the queue"
    );
    parked.wait_for_room();
    for b in dest.outstanding() {
        dest.complete(b);
    }
    let started = std::time::Instant::now();
    assert_eq!(
        pool.next(Duration::from_secs(5)),
        Some(parked.lane()),
        "the lane waiting for room is woken"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "woken by the release, not the timeout"
    );
    assert!(has_room(&h, bytes), "room again once the rows are acknowledged");
}

/// Sent-but-unacknowledged rows stay charged against the budget.
#[test]
fn rows_sent_but_not_acknowledged_still_count_against_the_budget() {
    let big = vec![b'x'; 500_000];
    let budget = 2 * smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&big))]);
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        Duration::from_millis(300),
        budget,
        crate::harness::account(budget),
        metrics(),
    );
    let mut h = Handle::of(&egress);

    // Two units fill the budget. Neither is ever acknowledged.
    for batch in 0..2 {
        hand(&mut h, batch, &[OutgoingRecord::new(&big)]);
    }
    wait_until("both batches to reach the destination", timeout(), || {
        dest.outstanding().len() == 2
    });
    assert_eq!(dest.outstanding().len(), 2, "both were sent");

    assert!(
        !offer(&mut h, 2, &[OutgoingRecord::new(&big)]),
        "the budget is full of unacknowledged rows"
    );
    assert!(!has_room(&h, big.len()));

    for b in dest.outstanding() {
        dest.complete(b);
    }
    wait_until("the rows to be acknowledged", timeout(), || {
        h.poll_completions().map(|c| !c.is_empty()).unwrap_or(false)
    });
    assert!(has_room(&h, big.len()), "room again once the rows are acknowledged");
    hand(&mut h, 3, &[OutgoingRecord::new(&big)]);
}

/// An idle destination still gets polled for completions.
#[test]
fn a_batch_acknowledged_while_the_queue_is_idle_still_comes_back() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);

    hand(&mut h, 3, &[OutgoingRecord::new(b"row")]);

    wait_until("the batch to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });

    for b in dest.outstanding() {
        dest.complete(b);
    }

    let done = completions(&mut h, 1).expect("the acknowledgment has to arrive with no further traffic");
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![3]);
}

/// A refused record is a rejection against its row, not a failed batch.
#[test]
fn a_refused_record_comes_back_as_a_rejection_not_a_failed_batch() {
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        Duration::from_millis(500),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);

    hand(
        &mut h,
        1,
        &[OutgoingRecord::new(b"refused"), OutgoingRecord::new(b"fine")],
    );

    let done = completions(&mut h, 1).expect("a refused record must not fail the whole batch");
    let all: Vec<_> = done.into_iter().flat_map(|c| c.rejections).collect();
    assert_eq!(all.len(), 1, "the refusal is reported, once");
    assert_eq!(all[0].doc, 0, "against the row it refused");

    assert_eq!(dest.sent().len(), 1, "the rest of the batch still went out");
}

/// The requests a destination has open are visible, and a destination that opens none of its own publishes no
/// series: a zero there would read as a stalled destination rather than an absent question.
#[test]
fn the_requests_a_destination_has_open_are_reported_and_only_when_it_opens_its_own() {
    /// Reports whatever it is told to, so this test is about egress reading the figure, not about what sets it.
    #[derive(Clone)]
    struct Reporting(
        Arc<smeltr::sync::Mutex<Option<usize>>>,
        Arc<smeltr::sync::Mutex<Vec<u64>>>,
    );

    impl Destination for Reporting {
        fn send(&self, b: u64, _rows: &[OwnedRecord]) -> Result<Vec<smeltr::io::Rejection>, smeltr::io::Unsent> {
            self.1.lock().push(b);
            Ok(Vec::new())
        }
        fn poll_completions(&self) -> Result<Vec<smeltr::io::BatchCompletion>, smeltr::io::IoError> {
            let sent = std::mem::take(&mut *self.1.lock());
            Ok(sent
                .into_iter()
                .map(|b| BatchCompletion::answered(b, Vec::new()))
                .collect())
        }
        fn concurrency(&self) -> Option<usize> {
            *self.0.lock()
        }
    }

    let gauge = |registry: &Arc<Metrics>| {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_in_flight" => Some(v),
            _ => None,
        })
    };

    let level = Arc::new(smeltr::sync::Mutex::new(Some(7)));
    let registry = Arc::new(Metrics::new());
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(Reporting(level.clone(), Default::default())),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    completions(&mut h, 1).unwrap();
    wait_until("the destination to report the level it allows", timeout(), || {
        gauge(&registry).is_some()
    });
    assert_eq!(gauge(&registry), Some(7.0), "the level it allows");

    // A destination with no loop of its own leaves the series absent.
    let quiet = Arc::new(Metrics::new());
    let egress = Egress::start(
        DestId::new(1),
        "d",
        Box::new(Reporting(Arc::new(smeltr::sync::Mutex::new(None)), Default::default())),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(quiet.clone(), "egress-1"),
    );
    let mut h = Handle::of(&egress);
    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    completions(&mut h, 1).unwrap();
    std::thread::sleep(SETTLED);
    assert_eq!(gauge(&quiet), None, "no loop, no series");
}

/// While an outage makes each `prepare` wait and fail, the destination is still polled before the next one.
#[test]
fn a_destination_is_polled_between_the_batches_it_cannot_prepare() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Call {
        Prepare,
        Poll,
    }

    struct Down {
        calls: Arc<smeltr::sync::Mutex<Vec<Call>>>,
        /// The first `prepare` waits for it, so the other batches wait behind it.
        go: smeltr::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Destination for Down {
        fn send(&self, _: u64, _: &[OwnedRecord]) -> Result<Vec<smeltr::io::Rejection>, smeltr::io::Unsent> {
            Err(smeltr::io::Unsent::Waits)
        }
        fn prepare(&self, _: &[OwnedRecord]) -> Result<(), IoError> {
            let first = !self.calls.lock().contains(&Call::Prepare);
            self.calls.lock().push(Call::Prepare);
            if first {
                self.go.lock().recv_timeout(timeout()).unwrap();
            }
            Err(IoError::transient("the catalog is away"))
        }
        fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
            self.calls.lock().push(Call::Poll);
            Ok(Vec::new())
        }
    }

    const BATCHES: usize = 4;
    let calls = Arc::new(smeltr::sync::Mutex::new(Vec::new()));
    let (go, wait) = std::sync::mpsc::channel();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(Down {
            calls: calls.clone(),
            go: smeltr::sync::Mutex::new(wait),
        }),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    for batch in 0..BATCHES {
        hand(&mut h, batch as u64, &[OutgoingRecord::new(b"row")]);
    }
    go.send(()).unwrap();
    wait_until("each batch to be prepared", timeout(), || {
        calls.lock().iter().filter(|c| **c == Call::Prepare).count() >= BATCHES
    });
    let calls = calls.lock().clone();
    assert!(
        !calls.windows(2).any(|pair| pair == [Call::Prepare, Call::Prepare]),
        "{calls:?}"
    );
}

/// The egress thread owns the client, so it is the one writer of the
/// destination's health gauge: unhealthy while it will not take rows,
/// healthy again once a send lands.
#[test]
fn a_stall_and_its_recovery_are_reported_on_the_destination_gauge() {
    let registry = Arc::new(Metrics::new());
    let dest = FakeDestination::new();
    dest.fail_next_sends(2);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        Duration::from_secs(5),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);

    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    completions(&mut h, 1).unwrap();

    let gauge = |name: &str| {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == name => Some(v),
            _ => None,
        })
    };
    let counter = |name: &str| {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Counter(v) if s.key.name == name => Some(v),
            _ => None,
        })
    };
    assert_eq!(counter("smeltr_destination_stalls_total"), Some(2));
    assert_eq!(
        gauge("smeltr_destination_healthy"),
        Some(1.0),
        "healthy again once the re-send landed"
    );
}

/// A client that says it reaches no broker marks its destination down at once, without waiting for an in-flight batch
/// to time out, and up again once it reaches one. The batch stays with the client throughout: it is still sending it.
#[test]
fn a_client_that_reaches_no_broker_marks_its_destination_down_until_it_does() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    let gauge = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_healthy" => Some(v),
            _ => None,
        })
    };
    let wait_for = |want: Option<f64>| {
        wait_until(&format!("the destination's health to read {want:?}"), timeout(), || {
            gauge() == want
        });
    };

    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    dest.set_connection_error(Some("1/1 brokers are down"));
    wait_for(Some(0.0));
    assert_eq!(dest.units().len(), 1, "nothing was taken back to send again");

    dest.set_connection_error(None);
    wait_for(Some(1.0));
}

/// The client's report and a failed send each keep the destination down on their own: a landed send does not mark it up
/// while the client still reaches nothing, and the client reaching a broker again does not mark it up while a failed
/// send's re-send has not landed.
#[test]
fn neither_a_landed_send_nor_a_broker_coming_back_clears_the_other_cause() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    let gauge = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_healthy" => Some(v),
            _ => None,
        })
    };
    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    wait_until("the batch to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });
    dest.set_connection_error(Some("1/1 brokers are down"));
    wait_until("the destination to be marked down", timeout(), || gauge() == Some(0.0));

    // A batch lands while the client still reaches nothing: down again by the next pass.
    let batch = dest.outstanding()[0];
    dest.complete(batch);
    std::thread::sleep(SETTLED);
    assert_eq!(gauge(), Some(0.0), "the client still reaches no broker");

    // A send fails, then the broker comes back: still down until the re-send lands.
    hand(&mut h, 2, &[OutgoingRecord::new(b"row")]);
    wait_until("the batch to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });
    dest.fail_next_poll("timed out");
    wait_until("the failed batch to be sent again", timeout(), || {
        dest.outstanding().len() == 1 && dest.units().len() == 3
    });
    dest.set_connection_error(None);
    std::thread::sleep(SETTLED);
    assert_eq!(gauge(), Some(0.0), "the failed send has not been re-sent and landed");

    let batch = dest.outstanding()[0];
    dest.complete(batch);
    wait_until("the destination to be marked up", timeout(), || gauge() == Some(1.0));
}

/// A hand-over means only that a batch was handed to the transport, not that the destination has acknowledged it:
/// `AsyncDestination` never completes on its own, so a destination this test never told to fail is still not
/// healthy on that alone: reporting so would call an outage recovered on nothing more than a retry attempt.
#[test]
fn an_in_flight_dispatch_alone_never_reports_recovered() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);

    let gauge = |name: &str| {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == name => Some(v),
            _ => None,
        })
    };

    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    wait_until("the batch to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });
    assert!(!dest.outstanding().is_empty(), "the batch reached the destination");
    assert_eq!(
        gauge("smeltr_destination_healthy"),
        None,
        "handed to the transport is not delivered; nothing has confirmed it either way yet"
    );

    // The delivery report never comes -- a real timeout, or here, the test saying so directly.
    dest.fail_next_poll("boom");
    wait_until("the destination to be marked down", timeout(), || {
        gauge("smeltr_destination_healthy") == Some(0.0)
    });
    assert_eq!(gauge("smeltr_destination_healthy"), Some(0.0));

    // The retry reaches the transport again -- still not itself a delivery.
    wait_until("the retry to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });
    assert_eq!(
        gauge("smeltr_destination_healthy"),
        Some(0.0),
        "the retry landing on the transport is not the retry landing on the broker"
    );

    // Only a real completion clears it.
    for b in dest.outstanding() {
        dest.complete(b);
    }
    wait_until("the destination to be marked up", timeout(), || {
        gauge("smeltr_destination_healthy") == Some(1.0)
    });
    assert_eq!(gauge("smeltr_destination_healthy"), Some(1.0));
}

/// A completion the egress thread sent before it stopped still reaches the caller: the batch is off egress's books
/// and would never commit otherwise.
#[test]
fn a_completion_that_arrived_before_the_stage_stopped_is_not_lost() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);

    hand(&mut h, 4, &[OutgoingRecord::new(b"row")]);
    wait_until("the batch to reach the destination", timeout(), || {
        !dest.outstanding().is_empty()
    });
    for b in dest.outstanding() {
        dest.complete(b);
    }
    wait_until("the batch to be delivered", timeout(), || {
        registry
            .snapshot()
            .into_iter()
            .any(|s| s.key.name == "smeltr_rows_delivered_total" && matches!(s.value, MetricValue::Counter(n) if n > 0))
    });
    // Joins the egress thread, so the completion it sent is on the channel before the thread is gone.
    drop(egress);

    let mut seen = Vec::new();
    for _ in 0..3 {
        if let Ok(done) = h.poll_completions() {
            seen.extend(done.into_iter().map(|c| c.batch));
        }
    }
    assert_eq!(seen, vec![4], "the completion survived the shutdown report");
}

/// The queue's fill is a level, and the budget beside it is what makes the level mean something: 6 MB is most of a
/// Kafka queue and nothing against a destination that states a larger one. Both are stated whether or not anything
/// has been sent, so a destination sitting idle is reported as empty rather than as absent.
#[test]
fn a_destination_reports_what_its_queue_holds_and_what_it_may_hold() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let _egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let gauge = |name: &str| {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == name => Some(v),
            _ => None,
        })
    };

    assert_eq!(
        gauge("smeltr_destination_queue_budget_bytes"),
        Some(BUDGET as f64),
        "the bound is stated up front, before anything is offered"
    );

    wait_until("the destination to report what its queue holds", timeout(), || {
        gauge("smeltr_destination_queue_bytes").is_some()
    });
    assert_eq!(
        gauge("smeltr_destination_queue_bytes"),
        Some(0.0),
        "an idle destination holds nothing, which is a reading rather than an absence"
    );
}

/// What the queue holds is what it has not yet had acknowledged. `AsyncDestination` takes a batch and never
/// completes it, so the bytes stay held: taking a unit off the queue is not what frees it, acknowledgment is.
#[test]
fn a_queue_holding_an_unacknowledged_batch_reports_the_bytes() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let held = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_queue_bytes" => Some(v),
            _ => None,
        })
    };

    let mut h = Handle::of(&egress);
    hand(&mut h, 1, &[OutgoingRecord::new(b"a row worth some bytes")]);

    wait_until("the queue to report the bytes it holds", timeout(), || {
        held().unwrap_or(0.0) > 0.0
    });
    let bytes = held().expect("the queue reports what it holds");
    assert!(bytes > 0.0, "a batch nobody acknowledged is still held: {bytes}");
    assert!(
        bytes <= BUDGET as f64,
        "never past the budget it is measured against: {bytes}"
    );
}

/// A row's salvage plan is held as long as the row is: one identity for every DLQ down the chain. It counts against
/// the budget, or a long chain would hold far more than the budget says.
#[test]
fn a_rows_salvage_plan_counts_against_the_budget() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let held = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_queue_bytes" => Some(v),
            _ => None,
        })
    };
    let plan: Vec<SalvageTarget> = (1..=3u32)
        .map(|dlq| SalvageTarget {
            dlq: DestId::new(dlq),
            doc_id: Some("k".repeat(1000)),
            placement: None,
            reached: false,
        })
        .collect();

    let mut h = Handle::of(&egress);
    hand(&mut h, 1, &[OutgoingRecord::new(b"x").with_salvage_to(Some(&plan))]);

    wait_until("the queue to report the bytes it holds", timeout(), || {
        held().unwrap_or(0.0) > 0.0
    });
    let bytes = held().expect("the queue reports what it holds");
    assert!(bytes >= 3001.0, "the plan's three identities are held: {bytes}");
}

/// Wait for `handle`'s completions, up to `within`, and answer what came back.
fn completions_within(handle: &mut Handle, within: Duration) -> Vec<smeltr::io::BatchCompletion> {
    wait_for("a batch to complete", within, || {
        Some(handle.poll_completions().unwrap()).filter(|got| !got.is_empty())
    })
    .unwrap_or_default()
}

/// A refusal comes back with the document it refused, so a reader whose destination sends refusals to a DLQ has what
/// to send.
#[test]
fn a_refusal_comes_back_with_its_document() {
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        3,
        &[
            OutgoingRecord::new(b"refused").with_doc_id(Some("id-1")),
            OutgoingRecord::new(b"taken"),
        ],
    );

    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1);
    let [r] = &done[0].rejections[..] else {
        panic!("one refusal, got {:?}", done[0].rejections)
    };
    let record = r.record.as_ref().expect("the document comes back");
    assert_eq!(
        (record.value.as_slice(), record.doc_id.as_deref()),
        (&b"refused"[..], Some("id-1"))
    );
    assert!(h.take_held().is_empty(), "not set to block: nothing is held");
}

/// Rule 3 of the commit tracker: a delivery unit the destination takes whole is reported acknowledged straight to its lane's
/// reader, with no transform thread between, and nothing is given back to transform.
#[test]
fn a_unit_taken_whole_is_acknowledged_straight_to_its_reader() {
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(FakeDestination::new()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    hand(&mut h, 5, &[OutgoingRecord::new(b"row")]);
    let got = wait_for("the acknowledgment to reach the reader", timeout(), || {
        Some(h.acks.drain()).filter(|got| !got.is_empty())
    })
    .unwrap_or_else(|late| panic!("{late}"));
    assert!(
        matches!(got[..], [Report::Acked { batch: 5 }]),
        "one acknowledgment of batch 5"
    );
    assert!(h.reports.take_returned().is_none(), "nothing for transform to answer");
}

/// Rule 4 of the commit tracker: a delivery unit with rows refused goes back to transform, and its reader hears
/// nothing of it from egress: transform reports it acknowledged once it has answered for them.
#[test]
fn a_unit_with_rows_refused_goes_back_to_transform_not_to_the_reader() {
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    hand(&mut h, 6, &[OutgoingRecord::new(b"refused")]);
    let returned = wait_for("the unit to come back to transform", timeout(), || {
        h.reports.take_returned()
    })
    .unwrap_or_else(|late| panic!("{late}"));
    assert!(
        matches!(&returned, Returned { batch: 6, dest, rejections } if *dest == DestId::new(0) && rejections.len() == 1),
        "batch 6 comes back from destination 0 with its one refusal"
    );
    std::thread::sleep(SETTLED);
    assert!(h.acks.drain().is_empty(), "egress tells the reader nothing of it");
}

/// A destination set to block keeps the rows it refused and sends them again after a wait. The batch is reported held,
/// not done, and completes only once they land -- with nothing refused, since they were taken in the end.
#[test]
fn a_blocking_destination_holds_its_refusals_and_sends_them_again() {
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    )
    .holding_refusals();
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        3,
        &[OutgoingRecord::new(b"refused"), OutgoingRecord::new(b"taken")],
    );

    let held = wait_for("the refused batch to be held", timeout(), || {
        assert!(h.poll_completions().unwrap().is_empty(), "held, not done");
        Some(h.take_held()).filter(|held| !held.is_empty())
    })
    .unwrap_or_default();
    assert_eq!(held.len(), 1);
    assert!(held[0].contains("destination d refused a record"), "{}", held[0]);

    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1, "done once the refused row landed");
    assert_eq!(done[0].batch, 3);
    assert!(done[0].rejections.is_empty());
    let sent: Vec<Vec<u8>> = dest.sent().into_iter().map(|r| r.value).collect();
    assert_eq!(
        sent,
        vec![b"taken".to_vec(), b"refused".to_vec()],
        "only the refused row went again"
    );
}

/// A row refused in the same answer as rows that did not land is kept and sent again too, once those have landed.
#[test]
fn a_blocking_destination_holds_a_refusal_answered_beside_a_failure() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    )
    .holding_refusals();
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        1,
        &[OutgoingRecord::new(b"refused"), OutgoingRecord::new(b"lost")],
    );
    let unit = |n: usize| {
        let sent = wait_for("the destination to be sent a batch", timeout(), || {
            dest.units().get(n).cloned()
        });
        sent.unwrap_or_else(|late| panic!("{late}"))
    };
    let refused = smeltr::io::Rejection::of(&[], 0, "refused it");
    dest.fail_rows(unit(0).0, vec![1], vec![refused], "the connection was reset");
    assert_eq!(unit(1).1, vec![b"lost".to_vec()]);
    dest.complete(unit(1).0);
    assert_eq!(unit(2).1, vec![b"refused".to_vec()], "the refused row goes again");
    dest.complete(unit(2).0);
    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1, "done once the refused row landed");
    assert!(done[0].rejections.is_empty());
}

/// Egress blocks the source for the rows it holds on the reader's own channel, so the block is always ahead of the
/// acknowledgment that the retry sends: a reader never sees a block for a batch it has already retired. It counts
/// them too, as refusals of that source's rows.
#[test]
fn a_held_refusal_blocks_its_source_before_the_unit_is_acknowledged() {
    let registry = Arc::new(Metrics::new());
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .holding_refusals();
    let mut h = Handle::of(&egress);
    hand(&mut h, 3, &[OutgoingRecord::new(b"refused")]);

    // Nothing reads what goes back to transform, as when transform is busy: the reader's channel alone has the order.
    let mut seen = Vec::new();
    wait_until("the held unit to be acknowledged", timeout(), || {
        seen.extend(h.acks.drain().into_iter().map(|r| match r {
            Report::Block(cause, why) => {
                assert!(why.contains("destination d refused a record"), "{why}");
                format!("block {cause:?}")
            }
            Report::Acked { batch } => format!("acked {batch}"),
            _ => panic!("egress reports only blocks and acknowledgments"),
        }));
        seen.last().is_some_and(|r| r.starts_with("acked"))
    });
    assert_eq!(seen, ["block Refused", "acked 3"]);
    let rejected: Vec<_> = (registry.snapshot().into_iter())
        .filter(|s| s.key.name == "smeltr_rows_rejected_total")
        .map(|s| (s.key.labels, s.value))
        .collect();
    assert_eq!(rejected.len(), 1, "{rejected:?}");
    assert!(matches!(rejected[0].1, MetricValue::Counter(1)), "{rejected:?}");
}

/// A DLQ answers for what it refuses with its own policy, what it was sent in salvage included: set to block, it
/// holds a salvaged row like any other.
#[test]
fn a_blocking_dlq_holds_a_salvaged_row_it_refuses() {
    let dest = FakeDestination::new();
    dest.reject_next_sends(1);
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    )
    .holding_refusals();
    let mut h = Handle::of(&egress);
    hand(&mut h, 4, &[OutgoingRecord::new(b"salvaged").salvaged()]);

    wait_until("the refused batch to be held", timeout(), || {
        !h.take_held().is_empty() || {
            assert!(h.poll_completions().unwrap().is_empty(), "not done");
            false
        }
    });
    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1, "done once it landed");
    assert!(done[0].rejections.is_empty());
}

/// Ending the deployment ends a capture at its destination with what it holds, rather than leaving it to wait out
/// its deadline.
#[test]
fn dropping_an_egress_ends_the_capture_at_its_destination() {
    use smeltr::heartbeat::CaptureInvitation;

    let captures = crate::harness::captures();
    let egress = Egress::start(
        DestId::new(0),
        "es",
        Box::new(FakeDestination::new()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    )
    .with_captures(captures.clone());
    assert!(captures.sends_to("es"));
    captures.admit(&[CaptureInvitation {
        raw: false,
        original: false,
        session: "s1".to_string(),
        group: "g".to_string(),
        source: None,
        destination: Some("es".to_string()),
        filter: None,
        start: None,
        max_matches: 10,
        max_bytes: 1_000_000,
        deadline_secs: 60,
        secrets: Vec::new(),
    }]);

    drop(egress);
    assert!(!captures.sends_to("es"));
    let report = captures.reports("w1").remove(0);
    assert!(
        matches!(report.finished, Some(smeltr::heartbeat::CaptureEnd::Failed(_))),
        "{report:?}"
    );
}

/// A capture at a destination set to block sees the rows it refused and keeps, once each, with why it refused them
/// first. They wait between sends rather than passing through a transform thread, so the egress thread shows them, and
/// says how many it keeps, for the leader to know a capture there has them to wait for.
#[test]
fn a_capture_at_a_blocking_destination_sees_its_held_rows_once() {
    use smeltr::heartbeat::CaptureInvitation;
    use smeltr::worker::capture::rows::EXCEPTION_MESSAGE;

    let dest = FakeDestination::new();
    // Refused twice, so the row waits twice; it is shown on the first wait only.
    dest.reject_next_sends(2);
    let captures = crate::harness::captures();
    let registry = Arc::new(Metrics::new());
    let kept = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_held_rows" => Some(v),
            _ => None,
        })
    };
    let egress = Egress::start(
        DestId::new(0),
        "es",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .holding_refusals()
    .with_captures(captures.clone());
    captures.admit(&[CaptureInvitation {
        raw: false,
        original: false,
        session: "s1".to_string(),
        group: "g".to_string(),
        source: None,
        destination: Some("es".to_string()),
        filter: None,
        start: None,
        max_matches: 10,
        max_bytes: 1_000_000,
        deadline_secs: 60,
        secrets: Vec::new(),
    }]);
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        5,
        &[OutgoingRecord::new(br#"{"a":1}"#).with_doc_id(Some("id-1"))],
    );

    wait_until("the refused row to be held", timeout(), || kept() == Some(1.0));
    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1, "done once the refused row landed");
    // Written later in the pass that reported the batch done.
    wait_until("no row to be held once it landed", timeout(), || kept() == Some(0.0));
    let report = captures.reports("w1").remove(0);
    let [batch] = &report.batches[..] else {
        panic!("one batch, got {:?}", report.batches)
    };
    let columns: Vec<&str> = batch.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        columns,
        [
            EXCEPTION_MESSAGE,
            "a",
            "__destination.placement",
            "__destination.id",
            "__destination.route",
            "__destination.routeName"
        ]
    );
    let [row] = &batch.rows[..] else {
        panic!("shown once, got {:?}", batch.rows)
    };
    assert_eq!(
        row.values,
        [
            serde_json::json!("fake destination: record refused"),
            serde_json::json!(1),
            serde_json::Value::Null,
            serde_json::json!("id-1"),
            serde_json::Value::Null,
            serde_json::Value::Null
        ]
    );
}

/// A capture at a destination sees a refused row that the destination keeps, while the destination cannot take its
/// batch again.
#[test]
fn a_capture_sees_a_kept_row_whose_batch_cannot_be_sent_again() {
    a_capture_sees_a_kept_row(|| smeltr::io::Unsent::Waits);
    a_capture_sees_a_kept_row(|| smeltr::io::Unsent::Failed(IoError::transient("the queue is full")));
}

fn a_capture_sees_a_kept_row(unsent: fn() -> smeltr::io::Unsent) {
    use smeltr::heartbeat::CaptureInvitation;

    /// Refuses the row of the first batch it is sent. It answers later batches with `unsent`, and prepares none.
    struct Away {
        refused: smeltr::sync::Mutex<Option<BatchId>>,
        sent: Arc<AtomicUsize>,
        unsent: fn() -> smeltr::io::Unsent,
    }

    impl Destination for Away {
        fn send(&self, batch: u64, rows: &[OwnedRecord]) -> Result<Vec<smeltr::io::Rejection>, smeltr::io::Unsent> {
            if self.sent.fetch_add(1, Ordering::Relaxed) > 0 {
                return Err((self.unsent)());
            }
            *self.refused.lock() = Some(batch);
            Ok(vec![smeltr::io::Rejection::of(rows, 0, "bad row")])
        }
        fn prepare(&self, _: &[OwnedRecord]) -> Result<(), IoError> {
            Err(IoError::transient("the catalog is away"))
        }
        fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
            let refused = self.refused.lock().take();
            Ok(refused
                .map(|batch| BatchCompletion::answered(batch, Vec::new()))
                .into_iter()
                .collect())
        }
    }

    let captures = crate::harness::captures();
    let registry = Arc::new(Metrics::new());
    let sent = Arc::new(AtomicUsize::new(0));
    let egress = Egress::start(
        DestId::new(0),
        "es",
        Box::new(Away {
            refused: smeltr::sync::Mutex::new(None),
            sent: sent.clone(),
            unsent,
        }),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .holding_refusals()
    .with_captures(captures.clone());
    let mut h = Handle::of(&egress);
    hand(&mut h, 5, &[OutgoingRecord::new(br#"{"a":1}"#)]);
    // By the third call, the pass that made the second call has written the count of kept rows.
    wait_until("the kept row's batch to be sent twice more", timeout(), || {
        sent.load(Ordering::Relaxed) >= 3
    });
    assert!(
        registry
            .snapshot()
            .iter()
            .any(|s| s.key.name == "smeltr_destination_held_rows"
                && matches!(s.value, smeltr::metrics::MetricValue::Gauge(v) if v == 1.0)),
        "the row is counted as kept"
    );

    captures.admit(&[CaptureInvitation {
        raw: false,
        original: false,
        session: "s1".to_string(),
        group: "g".to_string(),
        source: None,
        destination: Some("es".to_string()),
        filter: None,
        start: None,
        max_matches: 10,
        max_bytes: 1_000_000,
        deadline_secs: 60,
        secrets: Vec::new(),
    }]);

    wait_until("the capture to show the row", timeout(), || {
        let reports = captures.reports("w1");
        reports.iter().flat_map(|r| &r.batches).any(|b| b.rows.len() == 1)
    });
}

/// How far away [`Link`] is.
const LINK_RTT: Duration = Duration::from_millis(20);

/// A link [`LINK_RTT`] away, over which a destination answers each batch once it has been open that long. Answering
/// on a tick instead would answer a batch sent just before it at once, and the model's least round trip, which keeps
/// such a reading, would shrink what it holds.
#[derive(Default)]
struct Link(std::collections::HashMap<u64, std::time::Instant>);

impl Link {
    /// Acknowledge what `dest` has held for a round trip; how many batches that was.
    fn answer(&mut self, dest: &AsyncDestination) -> usize {
        // Read after `outstanding`, so a batch is never taken as open before it was.
        let open = dest.outstanding();
        // A busy link always has more on the way. Emptying it at once, as a slow machine's late look would, leaves the
        // queue borrowing nothing for a moment, and another on its pool takes the whole pool as its share.
        let most = open.len().saturating_sub(2).max(1);
        let now = std::time::Instant::now();
        let mut answered = 0;
        for b in open {
            let at = *self.0.entry(b).or_insert(now);
            if answered < most && now.duration_since(at) >= LINK_RTT {
                self.0.remove(&b);
                dest.complete(b);
                answered += 1;
            }
        }
        answered
    }
}

/// What destination `id`'s queue may hold, as its egress stage last reported it.
fn budget(registry: &Metrics, id: u32) -> Option<usize> {
    let label = id.to_string();
    registry.snapshot().into_iter().find_map(|s| match s.value {
        smeltr::metrics::MetricValue::Gauge(v)
            if s.key.name == "smeltr_destination_queue_budget_bytes"
                && s.key.labels.iter().any(|(k, v)| *k == "destination" && *v == label) =>
        {
            Some(v as usize)
        }
        _ => None,
    })
}

/// A paced queue starts at one batch and, while its source presses and the destination keeps up, grows its budget
/// toward its share of the pool; it never passes that share.
#[test]
fn a_paced_queue_grows_from_one_batch_while_its_source_presses() {
    let registry = Arc::new(Metrics::new());
    let row = vec![b'x'; 64 * 1024];
    let borrowable = 64 * 1024 * 1024;
    let bank = MemoryBank::new(row.len() + borrowable);
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        borrowable,
        bank.open(row.len()),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .paced(row.len());
    let mut h = Handle::of(&egress);

    // A source that always has more, over a link a few milliseconds away.
    let mut link = Link::default();
    let started = std::time::Instant::now();
    let mut batch = 0;
    let mut most = 0;
    while started.elapsed() < Duration::from_secs(2) {
        while offer(&mut h, batch, &[OutgoingRecord::new(&row)]) {
            batch += 1;
        }
        std::thread::sleep(Duration::from_millis(1));
        link.answer(&dest);
        most = most.max(budget(&registry, 0).unwrap_or(0));
    }
    assert!(most >= 8 * row.len(), "the budget grew from one batch: {most}");
    assert!(most <= row.len() + borrowable, "never past the share: {most}");
}

/// Two paced queues on one pool smaller than either would hold alone. The first, alone, grows over most of it; once
/// the second presses too, each settles near an equal share. Once the first stalls, holding what it has, the second
/// still moves.
#[test]
fn paced_queues_on_one_pool_settle_near_an_equal_share_and_a_stall_starves_neither() {
    let registry = Arc::new(Metrics::new());
    let row = vec![b'x'; 64 * 1024];
    let borrowable = 8 * 64 * 1024;
    let bank = MemoryBank::new(2 * row.len() + borrowable);
    let batches = borrowable / row.len();
    let dests = [AsyncDestination::new(), AsyncDestination::new()];
    let egresses: Vec<Egress> = dests
        .iter()
        .enumerate()
        .map(|(i, d)| {
            let metrics = MetricsHandle::new(registry.clone(), format!("egress-{i}"));
            Egress::start(
                DestId::try_from(i).unwrap(),
                "d",
                Box::new(d.clone()),
                timeout(),
                borrowable,
                bank.open(row.len()),
                metrics,
            )
            .paced(row.len())
        })
        .collect();
    let mut handles: Vec<_> = egresses.iter().map(Handle::of).collect();
    let mut next = [0u64; 2];
    let mut links: [Link; 2] = Default::default();
    // For `secs`, each of `pressing` sends while it has room and each of `answering` answers over its link.
    // Answers each queue's budget in batches, on average over the last second, and how many batches each delivered in
    // it, once the queues have settled.
    let mut run = |secs: u64, pressing: &[usize], answering: &[usize]| {
        let started = std::time::Instant::now();
        let (mut held, mut samples, mut delivered) = ([0usize; 2], 0, [0usize; 2]);
        while started.elapsed() < Duration::from_secs(secs) {
            // A batch to each in turn, so neither takes first what the other's answers freed.
            let mut pressed = pressing.to_vec();
            while !pressed.is_empty() {
                pressed.retain(|&i| {
                    let took = offer(&mut handles[i], next[i], &[OutgoingRecord::new(&row)]);
                    next[i] += u64::from(took);
                    took
                });
            }
            std::thread::sleep(Duration::from_millis(1));
            let last_second = started.elapsed() + Duration::from_secs(1) >= Duration::from_secs(secs);
            for (i, d) in dests.iter().enumerate() {
                let answered = if answering.contains(&i) { links[i].answer(d) } else { 0 };
                if last_second {
                    delivered[i] += answered;
                    held[i] += budget(&registry, i as u32).unwrap_or(0) / row.len();
                }
            }
            samples += usize::from(last_second);
        }
        (held.map(|h| h / samples.max(1)), delivered)
    };

    let (alone, _) = run(2, &[0], &[0]);
    assert!(
        alone[0] > batches / 2,
        "alone, the first grows over most of the pool: {alone:?} of {batches}"
    );

    let (both, delivered) = run(3, &[0, 1], &[0, 1]);
    assert!(
        both[1] >= batches / 4,
        "the second gets near its share: {both:?} of {batches}"
    );
    assert!(
        both[0] <= 3 * batches / 4,
        "the first gives back toward its share: {both:?} of {batches}"
    );
    assert!(
        2 * delivered[1] >= delivered[0] && 2 * delivered[0] >= delivered[1],
        "each carries about as much: {delivered:?}"
    );

    let (stalled, delivered_stalled) = run(1, &[0, 1], &[1]);
    assert!(
        stalled[1] >= batches / 2,
        "the first stalled, the second keeps its share: {stalled:?} of {batches}"
    );
    // What the stalled one borrowed stays with its rows until they are delivered, so the second may be left only its
    // reserve: it moves on that.
    assert!(delivered_stalled[1] > 0, "and still moves: {delivered_stalled:?}");
}

/// A batch part of which did not land is sent again as only that part, while the batches beside it are not sent
/// again, and its reader hears of it once, when the rest lands, with every refusal.
#[test]
fn only_the_rows_that_did_not_land_are_sent_again() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        1,
        &[
            OutgoingRecord::new(b"refused"),
            OutgoingRecord::new(b"lost"),
            OutgoingRecord::new(b"landed"),
        ],
    );
    hand(&mut h, 2, &[OutgoingRecord::new(b"beside")]);
    let units_within = |n: usize| {
        wait_for(&format!("{n} batches to reach the destination"), timeout(), || {
            Some(dest.units()).filter(|units| units.len() >= n)
        })
        .unwrap_or_else(|_| dest.units())
    };
    let units = units_within(2);
    assert_eq!(units.len(), 2, "both batches reached the destination");
    let (first, beside) = (units[0].0, units[1].0);

    let refused = smeltr::io::Rejection::of(&[], 0, "refused it");
    dest.fail_rows(first, vec![1], vec![refused], "the connection was reset");
    dest.complete(beside);
    let units = units_within(3);
    assert_eq!(units.len(), 3, "the part that did not land went again");
    assert_eq!(units[2].1, vec![b"lost".to_vec()], "and only it");
    let done = completions_within(&mut h, timeout());
    assert_eq!(
        done.iter().map(|c| c.batch).collect::<Vec<_>>(),
        vec![2],
        "the batch beside it is done, and the one with a part outstanding is not"
    );

    dest.complete(units[2].0);
    let done = completions_within(&mut h, timeout());
    assert_eq!(done.len(), 1, "done once the rest landed");
    assert_eq!(done[0].batch, 1);
    assert_eq!(
        done[0].rejections.len(),
        1,
        "with the refusal answered before the failure"
    );
    assert_eq!(
        done[0].rejections[0].record.as_ref().map(|r| r.value.clone()),
        Some(b"refused".to_vec())
    );
    assert_eq!(dest.units().len(), 3, "nothing else was sent again");
}

/// Rows the service asked to be sent less of go again once the wait it asked for is over, and only they. A throttle is
/// an answer, so the destination is not stalled for it.
#[test]
fn throttled_rows_go_again_after_the_wait_without_a_stall() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    hand(
        &mut h,
        1,
        &[OutgoingRecord::new(b"landed"), OutgoingRecord::new(b"busy")],
    );
    let first = wait_for("the batch to reach the destination", timeout(), || {
        dest.units().first().map(|u| u.0)
    })
    .unwrap();
    const WAIT: Duration = Duration::from_millis(300);
    let throttled = std::time::Instant::now();
    dest.throttle_rows(first, vec![1], WAIT);
    let again = wait_for("the busy row to go again", timeout(), || dest.units().get(1).cloned()).unwrap();
    assert!(
        throttled.elapsed() >= WAIT,
        "not before the wait: {:?}",
        throttled.elapsed()
    );
    assert_eq!(again.1, vec![b"busy".to_vec()], "and only it");
    let stalls = registry.snapshot().into_iter().find_map(|s| match s.value {
        smeltr::metrics::MetricValue::Counter(v) if s.key.name == "smeltr_destination_stalls_total" => Some(v),
        _ => None,
    });
    assert_eq!(stalls, None, "a throttle is no stall");
    // Throttled again and again with no wait asked: each goes at once, with no backoff growing behind it.
    let started = std::time::Instant::now();
    let mut last = again;
    for n in 2..7 {
        dest.throttle_rows(last.0, vec![0], Duration::ZERO);
        last = wait_for("the busy row to go again", timeout(), || dest.units().get(n).cloned()).unwrap();
    }
    assert!(
        started.elapsed() < BACKOFF_OF_FIVE_FAILURES,
        "five throttles took {:?}",
        started.elapsed()
    );
    dest.complete(last.0);
    let done = completions_within(&mut h, timeout());
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), vec![1]);
}

/// What five failures in a row wait, doubling from egress's least retry: 50 ms up to 800 ms.
const BACKOFF_OF_FIVE_FAILURES: Duration = Duration::from_millis(1550);

/// A batch the destination would not take is sent again alone: the batch already in flight stays with the destination
/// and is answered for once, not sent again.
#[test]
fn a_batch_the_destination_would_not_take_is_sent_again_alone() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    let units_within = |n: usize| {
        wait_for(&format!("{n} batches to reach the destination"), timeout(), || {
            Some(dest.units()).filter(|units| units.len() >= n)
        })
        .unwrap_or_else(|_| dest.units())
    };
    hand(&mut h, 1, &[OutgoingRecord::new(b"in flight")]);
    assert_eq!(units_within(1).len(), 1);
    dest.fail_next_deliver("the producer's queue stayed full");
    hand(&mut h, 2, &[OutgoingRecord::new(b"refused once")]);
    let units = units_within(2);
    let values: Vec<_> = units.iter().map(|(_, rows)| rows.clone()).collect();
    assert_eq!(
        values,
        vec![vec![b"in flight".to_vec()], vec![b"refused once".to_vec()]]
    );
    for (batch, _) in &units {
        dest.complete(*batch);
    }
    let mut done = Vec::new();
    while done.len() < 2 {
        let more = completions_within(&mut h, timeout());
        assert!(!more.is_empty(), "both batches complete: {done:?}");
        done.extend(more.into_iter().map(|c| c.batch));
    }
    done.sort();
    assert_eq!(done, vec![1, 2]);
    assert_eq!(dest.units().len(), 2, "the one in flight was not sent again");
}

/// Wait for `dest` to have taken `n` batches, and answer when the last arrived.
fn taken_within(dest: &AsyncDestination, n: usize) -> std::time::Instant {
    wait_until(&format!("{n} batches to reach the destination"), timeout(), || {
        dest.units().len() >= n
    });
    std::time::Instant::now()
}

/// The first batch taken after the first `from` whose one row is `row`, and when it was seen.
fn taken_with(dest: &AsyncDestination, from: usize, row: &[u8]) -> (BatchId, std::time::Instant) {
    wait_for(
        &format!("a batch of {row:?} to reach the destination"),
        timeout(),
        || {
            let units = dest.units();
            let (batch, _) = units[from..].iter().find(|(_, rows)| rows[..] == [row.to_vec()])?;
            Some((*batch, std::time::Instant::now()))
        },
    )
    .unwrap_or_else(|late| panic!("{late}"))
}

/// A route that keeps failing beside ones that land: what lands does not clear the stall, and the rows that fail are
/// sent again on their own backoff, which grows, while the batches that land do not wait on them.
#[test]
fn a_route_that_keeps_failing_holds_the_stall_and_backs_off_alone() {
    let registry = Arc::new(Metrics::new());
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    let healthy = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_healthy" => Some(v),
            _ => None,
        })
    };

    hand(&mut h, 1, &[OutgoingRecord::new(b"bad")]);
    taken_within(&dest, 1);
    let mut bad = dest.units()[0].0;
    let mut waits = Vec::new();
    for round in 0..4u64 {
        dest.fail_rows(bad, vec![0], vec![], "that route is down");
        let failed_at = std::time::Instant::now();
        let before = dest.units().len();
        // A batch on a route that works, handed while the bad one waits: it lands without waiting on it.
        hand(&mut h, 10 + round, &[OutgoingRecord::new(b"good")]);
        let (good, _) = taken_with(&dest, before, b"good");
        // The first waits are shorter than a loaded machine takes to hand the good batch on, so only a long one
        // says which went first.
        if round >= 2 {
            assert!(
                dest.units()[before..]
                    .iter()
                    .all(|(_, rows)| rows[..] != [b"bad".to_vec()]),
                "the good batch went before the bad one's wait was over"
            );
        }
        dest.complete(good);
        assert_eq!(completions_within(&mut h, timeout()).len(), 1);
        assert_eq!(
            healthy(),
            Some(0.0),
            "a batch that landed beside the failing route did not clear the stall"
        );
        let (next, again_at) = taken_with(&dest, before, b"bad");
        bad = next;
        waits.push(again_at - failed_at);
    }
    assert!(
        waits[3] >= Duration::from_millis(400),
        "each failure doubles the bad rows' wait: {waits:?}"
    );

    dest.complete(bad);
    assert_eq!(completions_within(&mut h, timeout()).len(), 1);
    assert_eq!(healthy(), Some(1.0), "recovered once the rows that failed landed");
}

/// A batch that is being prepared again has not been delivered, so another batch that lands does not clear the stall.
#[test]
fn a_batch_landing_while_a_failed_one_is_prepared_again_does_not_clear_the_stall() {
    /// Prepares no batch of `BAD`. The batch it takes lands on the pass that hands a `BAD` one over again.
    struct OneDown {
        taken: smeltr::sync::Mutex<Option<BatchId>>,
        handed_again: AtomicBool,
        landed: Arc<AtomicBool>,
        /// Once the other batch has landed, `prepare` of the `BAD` batch does not return until the test ends.
        end: smeltr::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        preparing: Arc<AtomicBool>,
    }
    const BAD: &[u8] = b"bad";

    impl Destination for OneDown {
        fn send(&self, batch: u64, rows: &[OwnedRecord]) -> Result<Vec<smeltr::io::Rejection>, smeltr::io::Unsent> {
            if rows[0].value == BAD {
                self.handed_again.store(true, Ordering::Relaxed);
                return Err(smeltr::io::Unsent::Waits);
            }
            *self.taken.lock() = Some(batch);
            Ok(Vec::new())
        }
        fn prepare(&self, _: &[OwnedRecord]) -> Result<(), IoError> {
            if self.landed.load(Ordering::Relaxed) {
                self.preparing.store(true, Ordering::Relaxed);
                let _ = self.end.lock().recv_timeout(timeout() * 2);
            }
            Err(IoError::transient("the catalog is away"))
        }
        fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
            if !self.handed_again.swap(false, Ordering::Relaxed) {
                return Ok(Vec::new());
            }
            let landed = self.taken.lock().take();
            self.landed.fetch_or(landed.is_some(), Ordering::Relaxed);
            Ok(landed
                .map(|batch| BatchCompletion::answered(batch, Vec::new()))
                .into_iter()
                .collect())
        }
    }

    let registry = Arc::new(Metrics::new());
    let (landed, preparing) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (end, ends) = std::sync::mpsc::channel::<()>();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(OneDown {
            taken: smeltr::sync::Mutex::new(None),
            handed_again: AtomicBool::new(false),
            landed: landed.clone(),
            end: smeltr::sync::Mutex::new(ends),
            preparing: preparing.clone(),
        }),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    );
    let mut h = Handle::of(&egress);
    let healthy = || {
        registry.snapshot().into_iter().find_map(|s| match s.value {
            smeltr::metrics::MetricValue::Gauge(v) if s.key.name == "smeltr_destination_healthy" => Some(v),
            _ => None,
        })
    };
    hand(&mut h, 1, &[OutgoingRecord::new(BAD)]);
    wait_until("the first failure", timeout(), || healthy() == Some(0.0));

    hand(&mut h, 2, &[OutgoingRecord::new(b"good")]);

    wait_until(
        "the failed batch to be prepared after the other landed",
        timeout(),
        || preparing.load(Ordering::Relaxed),
    );
    assert_eq!(healthy(), Some(0.0));
    drop(end);
}

/// A destination where nothing lands backs off as a whole: each failure waits longer before the next attempt.
#[test]
fn a_destination_where_nothing_lands_backs_off_as_a_whole() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    hand(&mut h, 1, &[OutgoingRecord::new(b"row")]);
    taken_within(&dest, 1);
    let mut waits = Vec::new();
    for n in 1..5 {
        dest.fail_rows(dest.units()[n - 1].0, vec![0], vec![], "down");
        let failed_at = std::time::Instant::now();
        waits.push(taken_within(&dest, n + 1) - failed_at);
    }
    assert!(waits[3] >= Duration::from_millis(400), "the waits grow: {waits:?}");
    dest.complete(dest.units()[4].0);
    assert_eq!(completions_within(&mut h, timeout()).len(), 1);
}

/// Hands `n` one-row batches to `h` on a thread named `name`, as a transform thread does, each row its batch's number.
fn hand_on(name: &str, mut h: Handle, n: u64) -> Handle {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            for batch in 0..n {
                hand(&mut h, batch, &[OutgoingRecord::new(batch.to_string().as_bytes())]);
            }
            h
        })
        .unwrap()
        .join()
        .unwrap()
}

/// A destination any thread may send to is sent to on the transform thread that hands it a delivery unit, and the
/// egress thread answers for it.
#[test]
fn a_destination_any_thread_may_send_to_is_sent_on_the_transform_thread() {
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let mut h = hand_on("transform-t", Handle::of(&egress), 1);

    assert_eq!(dest.threads(), [Some("transform-t".to_string())]);
    let outstanding = dest.outstanding();
    assert_eq!(outstanding.len(), 1);
    dest.complete(outstanding[0]);
    let done = completions(&mut h, 1).unwrap();
    assert_eq!(done.iter().map(|c| c.batch).collect::<Vec<_>>(), [0]);
}

/// Through a paced destination any thread may send to, the budget is the only gate: every delivery unit that gets room
/// is sent at once on its transform thread, and one that gets none waits on its lane until an answer frees room.
#[test]
fn a_destination_any_thread_may_send_to_is_held_to_its_budget_alone() {
    let registry = Arc::new(Metrics::new());
    let row = vec![b'x'; 64 * 1024];
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .paced(row.len());
    // Until the pacing model starts, the budget is one batch.
    wait_for("the pacing model to set the budget", timeout(), || {
        budget(&registry, 0).filter(|&b| b < BUDGET)
    })
    .unwrap();
    let h = Handle::of(&egress);
    let (mut h, handed) = std::thread::Builder::new()
        .name("transform-t".into())
        .spawn(move || {
            let mut h = h;
            let mut batch = 0;
            while offer(&mut h, batch, &[OutgoingRecord::new(&row)]) {
                batch += 1;
            }
            (h, batch)
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(handed >= 1);
    assert_eq!(dest.sent() as u64, handed, "every unit that got room was sent at once");
    assert!(dest.threads().iter().all(|t| t.as_deref() == Some("transform-t")));
    assert!(!has_room(&h, 64 * 1024), "the budget is full");

    for batch in dest.outstanding() {
        dest.complete(batch);
    }
    assert_eq!(completions(&mut h, handed as usize).unwrap().len() as u64, handed);
    wait_until("answers to free room", timeout(), || has_room(&h, 64 * 1024));
}

/// A send that fails on a transform thread, or that would wait on the network there, is the egress thread's: the
/// transform thread leaves it without waiting, the egress thread sends it, and its reader hears of it once.
#[test]
fn a_send_a_transform_thread_cannot_finish_is_sent_by_the_egress_thread() {
    let fails: fn(&AsyncDestination) = |dest| dest.fail_next_deliver("the producer's queue is full");
    for (case, first_send) in [("it fails", fails), ("it would wait", AsyncDestination::waits_once)] {
        let dest = AsyncDestination::new();
        first_send(&dest);
        let egress = Egress::start(
            DestId::new(0),
            "d",
            Box::new(dest.clone()),
            timeout(),
            BUDGET,
            crate::harness::account(BUDGET),
            metrics(),
        );
        let mut h = hand_on("transform-t", Handle::of(&egress), 1);

        let outstanding = wait_for("the egress thread to send it", timeout(), || {
            Some(dest.outstanding()).filter(|o| !o.is_empty())
        })
        .unwrap_or_else(|e| panic!("{case}: {e}"));
        let threads = dest.threads();
        assert_eq!(threads.len(), 1, "{case}");
        assert!(
            threads[0].as_deref().is_some_and(|t| t.starts_with("egress")),
            "{case}: {threads:?}"
        );
        dest.complete(outstanding[0]);
        assert_eq!(completions(&mut h, 1).unwrap().len(), 1, "{case}");
        assert!(completions_within(&mut h, SETTLED).is_empty(), "{case}: answered once");
    }
}

/// A delivery unit answered before its send returns is answered once, whichever of the two comes first.
#[test]
fn a_delivery_unit_answered_before_its_send_returns_is_answered_once() {
    let dest = AsyncDestination::new();
    dest.complete_on_send();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        timeout(),
        BUDGET,
        crate::harness::account(BUDGET),
        metrics(),
    );
    let n = 200;
    let mut h = hand_on("transform-t", Handle::of(&egress), n);

    let done = completions(&mut h, n as usize).unwrap();
    let mut batches: Vec<u64> = done.iter().map(|c| c.batch).collect();
    batches.sort_unstable();
    assert_eq!(batches, (0..n).collect::<Vec<_>>());
    assert!(completions_within(&mut h, SETTLED).is_empty(), "each answered once");
}

/// Long enough for a destination that is down to give back what it borrowed: the bank has it wait `WANTED_FOR`
/// first.
const GIVES_BACK: Duration = Duration::from_secs(30);

/// A destination that is down gives back what it borrowed once another destination is refused room, and keeps what its
/// reserve holds. Until then it keeps all of it.
#[test]
fn a_down_destination_gives_back_what_another_waits_for() {
    const STALL_AFTER: Duration = Duration::from_millis(200);
    const ROW: usize = 1000;
    let unit = smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&[0; ROW]))]);
    let bank = MemoryBank::new(unit * 6);
    let start = |id, dest: &FakeDestination| {
        Egress::start(
            DestId::new(id),
            "d",
            Box::new(dest.clone()),
            STALL_AFTER,
            BUDGET,
            bank.open(unit),
            metrics(),
        )
    };
    let (down, up) = (FakeDestination::new(), FakeDestination::new());
    down.fail_next_sends(usize::MAX);
    let (down_stage, up_stage) = (start(0, &down), start(1, &up));
    let mut to_down = Handle::of(&down_stage);
    let to_up = Handle::of(&up_stage);
    for batch in 0..5 {
        hand(&mut to_down, batch, &[OutgoingRecord::new(&[0; ROW])]);
    }
    let wants: Vec<OwnedRecord> = (0..3)
        .map(|_| OwnedRecord::from(&OutgoingRecord::new(&[1; ROW])))
        .collect();
    std::thread::sleep(STALL_AFTER * 2);
    assert!(
        !to_down.acks.drain().iter().any(|r| matches!(r, Report::GivenUp { .. })),
        "nobody was refused room"
    );
    assert!(
        to_up.try_take(&wants).unwrap().is_none(),
        "the down one borrowed the bank"
    );

    let mut given_up = Vec::new();
    wait_until("the healthy destination to have room", GIVES_BACK, || {
        let room = to_up.try_take(&wants).unwrap();
        given_up.extend(to_down.acks.drain().into_iter().filter_map(|r| match r {
            Report::GivenUp { batch, rows } => Some((batch, rows)),
            _ => None,
        }));
        room.is_some()
    });
    given_up.sort_unstable();
    assert_eq!(
        given_up,
        [(1, 1), (2, 1), (3, 1), (4, 1)],
        "all but what its reserve holds"
    );
}

/// A destination that is down gives back the memory of every batch it has not prepared, not only of the one it failed
/// to prepare.
#[test]
fn a_down_destination_gives_back_what_batches_not_prepared_hold() {
    const STALL_AFTER: Duration = Duration::from_millis(200);
    /// Longer than the bank makes a down destination wait before the destination gives back its memory.
    const WANTED: Duration = Duration::from_secs(11);
    const ROW: usize = 1000;

    /// Fails to prepare one batch each time the test says so.
    struct Down {
        begun: Arc<AtomicUsize>,
        fails: smeltr::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Destination for Down {
        fn send(&self, _: u64, _: &[OwnedRecord]) -> Result<Vec<smeltr::io::Rejection>, smeltr::io::Unsent> {
            Err(smeltr::io::Unsent::Waits)
        }
        fn prepare(&self, _: &[OwnedRecord]) -> Result<(), IoError> {
            self.begun.fetch_add(1, Ordering::Relaxed);
            let _ = self.fails.lock().recv_timeout(WANTED + GIVES_BACK * 2);
            Err(IoError::transient("the catalog is away"))
        }
        fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
            Ok(Vec::new())
        }
    }

    let unit = smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&[0; ROW]))]);
    let bank = MemoryBank::new(unit * 6);
    let start = |id, dest: Box<dyn Destination>| {
        Egress::start(
            DestId::new(id),
            "d",
            dest,
            STALL_AFTER,
            BUDGET,
            bank.open(unit),
            metrics(),
        )
    };
    let begun = Arc::new(AtomicUsize::new(0));
    let (fail, fails) = std::sync::mpsc::channel();
    let down = Down {
        begun: begun.clone(),
        fails: smeltr::sync::Mutex::new(fails),
    };
    let (down_stage, up_stage) = (start(0, Box::new(down)), start(1, Box::new(FakeDestination::new())));
    let mut to_down = Handle::of(&down_stage);
    let to_up = Handle::of(&up_stage);
    for batch in 0..5 {
        hand(&mut to_down, batch, &[OutgoingRecord::new(&[0; ROW])]);
    }
    // Together, all that the down destination borrowed.
    let wants = [3, 2].map(|rows| vec![OwnedRecord::from(&OutgoingRecord::new(&[1; ROW])); rows]);
    let preparing = |nth| {
        wait_until("the next batch to be prepared", timeout(), || {
            begun.load(Ordering::Relaxed) >= nth
        });
    };
    preparing(1);
    fail.send(()).unwrap();
    preparing(2);
    std::thread::sleep(STALL_AFTER * 2);
    // The second failure finds the destination down.
    fail.send(()).unwrap();
    preparing(3);
    std::thread::sleep(WANTED);
    assert!(to_up.try_take(&wants[0]).unwrap().is_none(), "the bank is lent");

    fail.send(()).unwrap();

    // Kept, so the second is room of its own.
    let _room = wants.map(|rows| {
        let mut room = None;
        wait_until("the healthy destination to have room", GIVES_BACK, || {
            room = to_up.try_take(&rows).unwrap();
            room.is_some()
        });
        room
    });
    drop(fail);
}

/// A destination that answers everything with a throttle delivers nothing, so it is down after its stall threshold as
/// one that fails is.
#[test]
fn a_destination_that_throttles_everything_gives_back_what_another_waits_for() {
    const STALL_AFTER: Duration = Duration::from_millis(200);
    const ROW: usize = 1000;
    let unit = smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&[0; ROW]))]);
    let bank = MemoryBank::new(unit * 6);
    let throttling = AsyncDestination::new();
    let start = |id, dest: Box<dyn Destination>| {
        Egress::start(
            DestId::new(id),
            "d",
            dest,
            STALL_AFTER,
            BUDGET,
            bank.open(unit),
            metrics(),
        )
    };
    let (throttled_stage, up_stage) = (
        start(0, Box::new(throttling.clone())),
        start(1, Box::new(FakeDestination::new())),
    );
    let mut to_throttled = Handle::of(&throttled_stage);
    let to_up = Handle::of(&up_stage);
    for batch in 0..5 {
        hand(&mut to_throttled, batch, &[OutgoingRecord::new(&[0; ROW])]);
    }
    let wants: Vec<OwnedRecord> = (0..3)
        .map(|_| OwnedRecord::from(&OutgoingRecord::new(&[1; ROW])))
        .collect();
    wait_until("the other destination to have room", GIVES_BACK, || {
        for batch in throttling.outstanding() {
            throttling.throttle_rows(batch, vec![0], timeout());
        }
        to_up.egress.try_take(&wants, &mut None).unwrap().is_some()
    });
    let given_up = to_throttled.acks.drain().into_iter();
    assert!(given_up.filter(|r| matches!(r, Report::GivenUp { .. })).count() > 0);
}

/// Whether a queue still borrows after its destination gave `answer` to every delivery unit for longer than its stall
/// threshold. Each unit handed over has two rows, and `answer` is given how many the unit to answer has.
fn borrows_after(answer: impl Fn(&AsyncDestination, BatchId, usize)) -> bool {
    const STALL_AFTER: Duration = Duration::from_millis(200);
    const ROW: usize = 20_000;
    let unit = smeltr::io::held_bytes(&[OwnedRecord::from(&OutgoingRecord::new(&[0; ROW]))]);
    let bank = MemoryBank::new(unit * 8);
    let dest = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(dest.clone()),
        STALL_AFTER,
        BUDGET,
        bank.open(unit),
        metrics(),
    );
    let mut h = Handle::of(&egress);
    let started = std::time::Instant::now();
    let mut batch = 0;
    while started.elapsed() < STALL_AFTER * 2 {
        hand(
            &mut h,
            batch,
            &[OutgoingRecord::new(b"first"), OutgoingRecord::new(b"kept")],
        );
        wait_until("the unit to reach the destination", timeout(), || {
            !dest.outstanding().is_empty()
        });
        for sent in dest.outstanding() {
            let rows = dest.units().iter().rfind(|u| u.0 == sent).unwrap().1.len();
            answer(&dest, sent, rows);
        }
        std::thread::sleep(STALL_AFTER / 10);
        batch += 1;
    }
    let wants: Vec<OwnedRecord> = (0..2)
        .map(|_| OwnedRecord::from(&OutgoingRecord::new(&[1; ROW])))
        .collect();
    h.try_take(&wants).unwrap().is_some()
}

/// A destination that takes part of every delivery unit is up, however long it keeps the rest back.
#[test]
fn a_destination_that_takes_part_of_each_unit_is_not_down() {
    assert!(borrows_after(|dest, sent, _| dest.throttle_rows(
        sent,
        vec![1],
        timeout()
    )));
}

/// A row refused before it reached the destination is not one it took: a destination that fails the rest is down.
#[test]
fn a_destination_that_takes_none_of_a_unit_with_a_refused_row_is_down() {
    assert!(!borrows_after(|dest, sent, rows| {
        let refused = (0..rows - 1).map(|doc| smeltr::io::Rejection::of(&[], doc, "refused it"));
        dest.fail_rows(sent, vec![rows - 1], refused.collect(), "down");
    }));
}

/// A request that waits for `open`, and is then answered 200.
struct Gated(Arc<AtomicBool>);

impl smeltr::io::http::Transport for Gated {
    fn post(&mut self, _: &str, _: &[u8], _: Duration) -> Result<smeltr::io::http::Response, IoError> {
        wait_until("the service to answer", timeout(), || self.0.load(Ordering::SeqCst));
        Ok(smeltr::io::http::Response {
            status: 200,
            headers: Vec::new(),
            body: Vec::new(),
        })
    }
}

/// An HTTP destination that starts with 4 senders.
fn http_config() -> smeltr::io::settings::HttpDestinationConfig {
    smeltr::io::settings::HttpDestinationConfig {
        address: smeltr::io::settings::Address::new("http://search"),
        body: Default::default(),
        payload: smeltr::plan::config::Payload::Record,
        newlines: Default::default(),
        gzip: None,
        headers: Vec::new(),
        credentials: Vec::new(),
        in_flight: 4,
        max_request_bytes: 1024 * 1024,
    }
}

/// A destination that needed many senders for a moment gets back the memory of its idle ones, so neither it nor
/// another destination on its bank waits for that memory.
#[test]
fn senders_no_longer_needed_leave_their_memory_to_every_queue() {
    const RESERVE: usize = 4 * MIB;
    /// What a worker of 1.5 GiB lets its destinations borrow.
    const SHARED: usize = 101 * MIB;
    let config = http_config();
    let bank = MemoryBank::new(2 * RESERVE + SHARED);
    let accounts = [bank.open(RESERVE), bank.open(RESERVE)];
    let answers = Arc::new(AtomicBool::new(false));
    let search = {
        let answers = answers.clone();
        smeltr::io::http::HttpDestinationBuilder::new(smeltr::io::http_post::Post::new(&config)).with_senders_from(
            move || Gated(answers.clone()),
            config.in_flight,
            &accounts[0],
        )
    };
    let archive = AsyncDestination::new();
    let start = |id, destination, account: &Arc<smeltr::memory_bank::MemoryAccount>| {
        Egress::start(
            DestId::new(id),
            "d",
            destination,
            timeout(),
            SHARED,
            account.clone(),
            metrics(),
        )
    };
    let egresses = [
        start(0, Box::new(search) as Box<dyn Destination>, &accounts[0]),
        start(1, Box::new(archive), &accounts[1]),
    ];
    let [mut search, mut archive] = egresses.each_ref().map(Handle::of);

    // Search catches up: many small delivery units at once, each request with a sender of its own.
    for batch in 0..40 {
        hand(&mut search, batch, &[OutgoingRecord::new(b"one line")]);
    }
    answers.store(true, Ordering::SeqCst);
    assert_eq!(completions(&mut search, 40).unwrap().len(), 40);

    // The archive keeps a batch until its files commit, and borrows for it.
    hand(&mut archive, 0, &[OutgoingRecord::new(&vec![b'x'; RESERVE + MIB])]);
    wait_until("search to have room, with nothing queued", timeout(), || {
        has_room(&search, 1024)
    });
    wait_until("the archive to have room beside it", timeout(), || {
        has_room(&archive, 30 * MIB)
    });
}

/// A service that takes 20 ms to answer.
struct Slowish;

impl smeltr::io::http::Transport for Slowish {
    fn post(&mut self, _: &str, _: &[u8], _: Duration) -> Result<smeltr::io::http::Response, IoError> {
        std::thread::sleep(Duration::from_millis(20));
        Ok(smeltr::io::http::Response {
            status: 200,
            headers: Vec::new(),
            body: Vec::new(),
        })
    }
}

/// Small requests to an HTTP destination, 40 of them open at a time.
struct SteadyTraffic {
    egress: Egress,
    account: Arc<MemoryAccount>,
    handle: Handle,
    batch: u64,
    open: u64,
}

impl SteadyTraffic {
    /// Traffic whose extra senders have taken all the memory `account` lets them have.
    fn start(account: Arc<MemoryAccount>) -> SteadyTraffic {
        let config = http_config();
        let destination = smeltr::io::http::HttpDestinationBuilder::new(smeltr::io::http_post::Post::new(&config))
            .with_senders_from(|| Slowish, config.in_flight, &account);
        let egress = Egress::start(
            DestId::new(0),
            "d",
            Box::new(destination),
            timeout(),
            101 * MIB,
            account.clone(),
            metrics(),
        )
        .paced(4 * MIB);
        let mut traffic = SteadyTraffic {
            handle: Handle::of(&egress),
            egress,
            account,
            batch: 0,
            open: 0,
        };
        wait_until("the extra senders to take the memory", timeout(), || {
            traffic.go_on();
            traffic.account.try_take(6 * MIB).unwrap().is_none()
        });
        traffic
    }

    fn go_on(&mut self) {
        while self.open < 40 && offer(&mut self.handle, self.batch, &[OutgoingRecord::new(b"one line")]) {
            self.batch += 1;
            self.open += 1;
        }
        self.open -= self.handle.poll_completions().unwrap().len() as u64;
    }
}

/// Small requests that keep every extra sender busy do not keep a large row from its room, whether or not another
/// destination borrows.
#[test]
fn a_large_row_gets_its_room_beside_steady_traffic() {
    for neighbor_borrows in [false, true] {
        let bank = MemoryBank::new(109 * MIB);
        let (account, neighbor) = (bank.open(4 * MIB), bank.open(4 * MIB));
        let _borrowed = neighbor_borrows.then(|| neighbor.try_take(5 * MIB).unwrap().expect("there is room"));
        let mut traffic = SteadyTraffic::start(account);
        let large = Handle::of(&traffic.egress);
        wait_until("the large row to have room", timeout(), || {
            traffic.go_on();
            has_room(&large, 10 * MIB)
        });
    }
}

/// Nor do they keep another destination's batches from theirs.
#[test]
fn a_batch_gets_its_room_while_another_destinations_extra_senders_are_busy() {
    let bank = MemoryBank::new(109 * MIB);
    let (account, other) = (bank.open(4 * MIB), bank.open(4 * MIB));
    let mut traffic = SteadyTraffic::start(account);
    let destination = AsyncDestination::new();
    let egress = Egress::start(
        DestId::new(1),
        "other",
        Box::new(destination),
        timeout(),
        101 * MIB,
        other,
        metrics(),
    );
    let batches = Handle::of(&egress);
    wait_until("the batch to have room", timeout(), || {
        traffic.go_on();
        has_room(&batches, 8 * MIB)
    });
}
