//! The reader and transform on their own threads: the halves progress
//! independently, and the handoff and reports carry everything they need.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::harness::fake::{AsyncDestination, FakeDestination, FakeSource};
use crate::harness::tick::{Built, Target, TickDriver};
use smeltr::config_file::KafkaSourceDto;
use smeltr::core::buffer::MemoryBudget;
use smeltr::core::id::{ById, DestId, FunctionId, SourceId};
use smeltr::io::{SourceRecord, TopicPartition};
use smeltr::metrics::{MetricValue, Metrics, MetricsHandle};
use smeltr::plan::config::{Answer, FunctionConfig, FunctionKind, PipelineConfig, Step};
use smeltr::runtime::egress::Egress;
use smeltr::runtime::handoff::{Handed, Ready, Report};
use smeltr::runtime::{Lane, Polled, Transform};
use smeltr::topology::{DeliverRule, RouteConfig, compile_topology};

fn record(offset: i64) -> SourceRecord {
    SourceRecord::of_topic(br#"{"a":1}"#, "t", 0, offset)
}

fn deliver_to(destinations: &[DestId]) -> Vec<DeliverRule> {
    vec![DeliverRule {
        when: None,
        to: destinations.to_vec(),
    }]
}

fn code(id: u32, body: &str) -> Step {
    let id = FunctionId::new(id);
    Step::Function(FunctionConfig::new(id, FunctionKind::Code { body: body.into() }))
}

fn worker(source: &FakeSource, dest: &AsyncDestination) -> TickDriver {
    let routes = vec![RouteConfig {
        id: "r".to_string(),
        name: "r".to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    }];
    let pipelines = vec![PipelineConfig {
        id: 0,
        name: "pipeline-0".into(),
        body: vec![code(0, "Object.assign($, json(_raw));")],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }];
    let topology = compile_topology(&routes, &pipelines).unwrap();
    let mut w = TickDriver::new(
        SourceId::new(0),
        Box::new(source.clone()),
        topology,
        Vec::new(),
        MemoryBudget::unlimited(),
        MetricsHandle::new(Arc::new(Metrics::new()), "t0"),
    );
    w.add_destination(async_target(DestId::new(0), dest));
    w
}

/// Two sources, each delivering to every destination in `dests`, drained by one transform thread. Returns the
/// thread, the lanes, and each lane's reader-side `Acks`.
fn two_lanes(dests: &mut [Target]) -> (Transform, Vec<Arc<Lane>>, Vec<smeltr::runtime::handoff::Acks>) {
    let dest_ids: Vec<DestId> = dests.iter().map(|d| d.id).collect();
    two_lanes_to(dests, [dest_ids.clone(), dest_ids])
}

/// Two sources, source `i` delivering to `to[i]`, drained by one transform thread.
fn two_lanes_to(
    dests: &mut [Target],
    to: [Vec<DestId>; 2],
) -> (Transform, Vec<Arc<Lane>>, Vec<smeltr::runtime::handoff::Acks>) {
    let to: ById<SourceId, Vec<DestId>> = Vec::from(to).into();
    let routes: Vec<RouteConfig> = [SourceId::new(0), SourceId::new(1)]
        .into_iter()
        .map(|source| RouteConfig {
            id: format!("route-{source}"),
            name: format!("route-{source}"),
            source,
            cond: None,
            pipeline: 0,
            deliver: deliver_to(&to[source]),
            on_exception: Default::default(),
        })
        .collect();
    let pipelines = vec![PipelineConfig {
        id: 0,
        name: "pipeline-0".into(),
        body: vec![code(0, "Object.assign($, json(_raw));")],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }];
    let topology = Arc::new(compile_topology(&routes, &pipelines).unwrap());
    let ready = Arc::new(Ready::new());

    let mut lanes = Vec::new();
    let mut acks = Vec::new();
    for source_id in [SourceId::new(0), SourceId::new(1)] {
        let name = format!("source-{source_id}");
        let (lane, rx) = crate::harness::tick::lane(&topology, source_id, Some(&name), ready.clone());
        lanes.push(lane);
        acks.push(rx);
    }
    let transform = Transform::new(
        lanes.clone(),
        ready,
        topology,
        dests.iter_mut().map(Target::handle).collect(),
        MemoryBudget::unlimited(),
        MetricsHandle::new(Arc::new(Metrics::new()), "transform-0"),
    );
    (transform, lanes, acks)
}

fn async_target(id: DestId, dest: &AsyncDestination) -> Target {
    Target::named(id, &id.to_string(), dest.clone()).answering(Answer::Drop)
}

fn push(lane: &Lane, batch: u64, value: &[u8]) {
    lane.batches
        .push(
            Handed {
                batch,
                records: vec![SourceRecord::of_topic(value, "t", 0, 0)],
            },
            Duration::from_secs(1),
        )
        .unwrap();
}

/// Two sources drained by one pool: a batch's outcome goes to the reader
/// that polled it, never to the other. Batch ids are unique across the
/// worker, and that is the only thing a completion carries.
#[test]
fn a_pool_reports_each_lane_s_batch_to_that_lane_s_reader() {
    let dest = AsyncDestination::new();
    let mut dests = [async_target(DestId::new(0), &dest)];
    let (mut transform, lanes, acks) = two_lanes(&mut dests);

    // One batch per lane, with ids that would have collided under the old
    // per-reader numbering.
    push(&lanes[0], 100, br#"{"a":1}"#);
    push(&lanes[1], 200, br#"{"a":1}"#);

    // Run until both batches have been handed to the destination and
    // acknowledged back.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen: Vec<Vec<u64>> = vec![Vec::new(), Vec::new()];
    while Instant::now() < deadline && !(seen[0].contains(&100) && seen[1].contains(&200)) {
        let _ = transform.step(Duration::from_millis(5));
        for batch in dest.outstanding() {
            dest.complete(batch);
        }
        for (i, rx) in acks.iter().enumerate() {
            for r in rx.drain() {
                if let Report::Acked { batch, .. } = r {
                    seen[i].push(batch);
                }
            }
        }
    }

    assert_eq!(seen[0], vec![100], "lane 0's reader heard only its own batch");
    assert_eq!(seen[1], vec![200], "lane 1's reader heard only its own batch");
}

/// A destination whose queue is full stops the lanes feeding it and no other. The pool never waits on the queue: a
/// step over the blocked lane returns at once, the other lane keeps flowing, the reader hears of a block only once the
/// wait has outlasted the destination's stall threshold, and the parked batch goes out once room returns.
#[test]
fn a_lane_waiting_on_a_full_destination_leaves_the_pool_to_the_others() {
    let slow = AsyncDestination::new();
    let fast = AsyncDestination::new();
    let stall_after = Duration::from_millis(200);
    // Room for one of lane 0's delivery units.
    let one_unit = {
        let registry = Arc::new(Metrics::new());
        let probe_dest = AsyncDestination::new();
        let probe_egress = Egress::start(
            DestId::new(0),
            "0",
            Box::new(probe_dest.clone()),
            stall_after,
            16_000_000,
            crate::harness::account(16_000_000),
            MetricsHandle::new(registry.clone(), "egress-0"),
        );
        let mut probe_dests = [
            Target::of(DestId::new(0), probe_egress).answering(Answer::Drop),
            async_target(DestId::new(1), &AsyncDestination::new()),
        ];
        let (mut probe, lanes, _acks) = two_lanes_to(&mut probe_dests, [vec![DestId::new(0)], vec![DestId::new(1)]]);
        push(&lanes[0], 100, br#"{"lane":"A"}"#);
        until("the probe's unit to reach its destination", || {
            let _ = probe.step(Duration::ZERO);
            !probe_dest.units().is_empty()
        });
        crate::harness::tick::queue_bytes(&registry)
    };
    let egress = Egress::start(
        DestId::new(0),
        "d",
        Box::new(slow.clone()),
        stall_after,
        one_unit,
        crate::harness::account(one_unit),
        MetricsHandle::new(Arc::new(Metrics::new()), "egress-0"),
    );
    let mut dests = [
        Target::of(DestId::new(0), egress).answering(Answer::Drop),
        async_target(DestId::new(1), &fast),
    ];
    let (mut transform, lanes, acks) = two_lanes_to(&mut dests, [vec![DestId::new(0)], vec![DestId::new(1)]]);

    // Lane 0's first batch fills the slow destination's whole budget and is never acknowledged; its second finds no
    // room and is parked.
    push(&lanes[0], 100, br#"{"lane":"A"}"#);
    push(&lanes[0], 101, br#"{"lane":"A"}"#);
    let started = Instant::now();
    for _ in 0..4 {
        let _ = transform.step(Duration::ZERO);
    }
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "a full queue is not waited on: {:?}",
        started.elapsed()
    );
    until("the first batch to go out alone", || slow.outstanding().len() == 1);
    assert!(
        !acks[0].drain().iter().any(|r| matches!(r, Report::Block(..))),
        "a wait is not a block until it has lasted"
    );

    // Lane 1 keeps flowing through the same pool.
    push(&lanes[1], 200, br#"{"lane":"B"}"#);
    push(&lanes[1], 201, br#"{"lane":"B"}"#);
    for _ in 0..6 {
        let _ = transform.step(Duration::ZERO);
    }
    until("the other lane to be served while lane 0 waits", || {
        fast.outstanding().len() == 2
    });
    assert_eq!(slow.outstanding().len(), 1, "nothing was re-run against the full queue");

    // Past the threshold, the wait is a stall and the reader is told, once, though the other lane has a batch for
    // every step: a step looks at every lane once its timeout has passed, busy or not.
    std::thread::sleep(stall_after);
    let sweep = stall_after / 4;
    let busy_until = Instant::now() + 3 * sweep;
    let mut batch = 300;
    while Instant::now() < busy_until {
        push(&lanes[1], batch, br#"{"lane":"B"}"#);
        batch += 1;
        assert_eq!(transform.step(sweep).unwrap(), 1, "lane 1 has a batch for every step");
        for b in fast.outstanding() {
            fast.complete(b);
        }
    }
    let blocks = acks[0]
        .drain()
        .iter()
        .filter(|r| matches!(r, Report::Block(..)))
        .count();
    assert_eq!(blocks, 1, "blocked once the wait outlasted the stall threshold");
    assert!(
        !acks[1].drain().iter().any(|r| matches!(r, Report::Block(..))),
        "lane 1 was never blocked"
    );

    // Room returns: the parked batch goes out, and the reader is released.
    for b in slow.outstanding() {
        slow.complete(b);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && slow.outstanding().is_empty() {
        let _ = transform.step(Duration::from_millis(5));
    }
    // Egress numbers batches in its own id space, so count the units and read their rows.
    let units = slow.units();
    assert_eq!(
        units.len(),
        2,
        "the parked batch went out once there was room: {units:?}"
    );
    assert!(
        units
            .iter()
            .all(|(_, rows)| rows.len() == 1 && rows[0].windows(10).any(|w| w == br#""lane":"A""#)),
        "each unit carries lane A's one row: {units:?}"
    );
    assert!(
        acks[0].drain().iter().any(|r| matches!(r, Report::Release)),
        "delivery releases the block"
    );
}

/// Both halves, each on its own thread, stopped by one flag.
struct Running {
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Running {
    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.threads {
            t.join().unwrap();
        }
    }
}

fn spawn(w: TickDriver) -> Running {
    let Built {
        mut reader,
        mut transform,
        acks,
        egress,
    } = w.into_built();
    let lane = transform.lanes[0].clone();
    let stop = Arc::new(AtomicBool::new(false));
    // Set once the reader has committed what it can: until then, the transform thread collects what egress
    // acknowledges.
    let reader_done = Arc::new(AtomicBool::new(false));

    let r = {
        let (lane, stop, reader_done) = (lane.clone(), stop.clone(), reader_done.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = reader.step(&lane.batches, &acks, 100, 1 << 20, Duration::from_millis(5));
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline && !reader.commits.is_empty() {
                reader.apply(acks.drain());
                if reader.retire_and_commit().is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            reader_done.store(true, Ordering::Relaxed);
        })
    };
    let t = {
        let (stop, reader_done) = (stop.clone(), reader_done.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = transform.step(Duration::from_millis(5));
            }
            // As `worker::deploy::run_transform_loop`: finish the queue, then
            // answer what the destinations gave back.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline && !lane.batches.is_empty() {
                if transform.step(Duration::from_millis(5)).is_err() {
                    break;
                }
            }
            while !reader_done.load(Ordering::Relaxed) {
                let _ = transform.step(Duration::ZERO);
                std::thread::sleep(Duration::from_millis(2));
            }
            drop(egress);
        })
    };
    Running {
        stop,
        threads: vec![r, t],
    }
}

/// Long enough for an egress thread to have reported what its destination told it.
const SETTLED: Duration = Duration::from_millis(50);

/// Long enough for the reader, which looks for a stop between polls of 5 ms, to have seen one.
const STOP_SEEN: Duration = Duration::from_millis(50);

fn until(what: &str, done: impl FnMut() -> bool) {
    crate::harness::wait_until(what, Duration::from_secs(5), done);
}

#[test]
fn offsets_commit_only_after_the_destination_acknowledges() {
    let src = FakeSource::new((0..4).map(record));
    let dest = AsyncDestination::new();
    let running = spawn(worker(&src, &dest));

    // Rows are sent before the batch is dispatched, so wait for the
    // batch itself, not the row count.
    until("the batch to reach the destination", || {
        dest.sent() == 4 && !dest.outstanding().is_empty()
    });
    assert!(
        src.committed().is_empty(),
        "nothing may commit while the destination has not answered"
    );

    for batch in dest.outstanding() {
        dest.complete(batch);
    }
    until("the acknowledgment to reach the reader", || !src.committed().is_empty());

    let committed = src.committed();
    let last = committed.last().unwrap();
    assert_eq!(
        last[&TopicPartition::new("t".into(), 0)],
        3,
        "the watermark reaches the newest record of the run"
    );
    running.stop();
}

/// The reader outlives its own polling to commit what transform lands.
#[test]
fn a_batch_in_flight_at_shutdown_is_still_committed() {
    let src = FakeSource::new((0..4).map(record));
    let dest = AsyncDestination::new();
    let running = spawn(worker(&src, &dest));

    until("the batch to reach the destination", || {
        dest.sent() == 4 && !dest.outstanding().is_empty()
    });
    assert!(src.committed().is_empty());

    // Stop while the destination still owes an acknowledgment: the reader waits for it rather than ending.
    running.stop.store(true, Ordering::Relaxed);
    std::thread::sleep(STOP_SEEN);
    assert!(
        !running.threads[0].is_finished(),
        "the reader ended with an acknowledgment owed"
    );
    for b in dest.outstanding() {
        dest.complete(b);
    }
    for t in running.threads {
        t.join().unwrap();
    }

    assert!(
        !src.committed().is_empty(),
        "a batch acknowledged during shutdown still has to be committed"
    );
}

/// A source whose batches transform fills is polled by nobody: its reader serves it, transform fills and runs each
/// batch, and the reader commits it once the destination acknowledges it.
#[test]
fn a_filled_batch_runs_on_transform_and_commits_after_the_destination_acknowledges() {
    let src = FakeSource::filling((0..4).map(record));
    let dest = AsyncDestination::new();
    let mut w = worker(&src, &dest);
    let short = Duration::from_millis(10);

    assert!(
        matches!(w.poll(100, usize::MAX, short).unwrap(), Polled::Idle),
        "the reader polls nothing"
    );
    assert_eq!(src.serves(), 1, "the reader serves the source");
    let mut ran = 0;
    for _ in 0..4 {
        ran += w.transform().step(Duration::ZERO).unwrap();
    }
    assert_eq!(ran, 4, "transform fills every record");
    until("the batches to reach the destination", || {
        dest.sent() == 4 && dest.outstanding().len() == 4
    });
    w.apply_reports();
    assert_eq!(w.reader().commits.depth(), 4, "the reader tracks each filled batch");
    assert!(
        src.committed().is_empty(),
        "nothing commits before the destination answers"
    );

    for batch in dest.outstanding() {
        dest.complete(batch);
    }
    w.settle().unwrap();
    let tp = TopicPartition::new("t".into(), 0);
    assert_eq!(src.committed().last().map(|m| m[&tp]), Some(3));
}

/// Transform fills no more than the reader's depth allows, and each batch the reader retires gives one more fill its
/// room.
#[test]
fn fills_stop_at_the_readers_depth_until_a_batch_retires() {
    let src = FakeSource::filling((0..8).map(record));
    let dest = AsyncDestination::new();
    let mut w = worker(&src, &dest);

    // The reader's first turn hands transform the source's filler.
    w.poll(100, usize::MAX, Duration::ZERO).unwrap();
    // The driver's batches hold one record, and its reader takes `MAX_IN_FLIGHT` batches and one more past it.
    for _ in 0..=smeltr::runtime::MAX_IN_FLIGHT {
        assert_eq!(w.transform().step(Duration::ZERO).unwrap(), 1);
    }
    assert_eq!(
        w.transform().step(Duration::ZERO).unwrap(),
        0,
        "the depth stops the next fill"
    );

    until("the batches to reach the destination", || {
        dest.outstanding().len() == smeltr::runtime::MAX_IN_FLIGHT + 1
    });
    dest.complete(dest.outstanding()[0]);
    w.settle_until("the first batch to retire", |r| {
        r.commits.depth() == smeltr::runtime::MAX_IN_FLIGHT
    })
    .unwrap();
    assert_eq!(
        w.transform().step(Duration::ZERO).unwrap(),
        1,
        "a retired batch frees one fill"
    );
    assert_eq!(w.transform().step(Duration::ZERO).unwrap(), 0);
}

/// A serve that fails is a failed poll: the step says so, and the next serves again.
#[test]
fn a_failed_serve_fails_the_readers_step() {
    let src = FakeSource::filling((0..1).map(record));
    let dest = AsyncDestination::new();
    let mut w = worker(&src, &dest);
    src.fail_serves(1);
    let short = Duration::from_millis(10);
    assert!(w.poll(100, usize::MAX, short).is_err());
    assert!(matches!(w.poll(100, usize::MAX, short).unwrap(), Polled::Idle));
    assert_eq!(src.serves(), 2);
}

/// A record big enough that two do not fit in the handoff together.
fn big_record(offset: i64) -> SourceRecord {
    let mut raw = br#"{"a":""#.to_vec();
    raw.extend(std::iter::repeat_n(
        b'x',
        smeltr::runtime::handoff::HANDOFF_BYTES * 3 / 4,
    ));
    raw.extend_from_slice(br#""}"#);
    SourceRecord::of_topic(raw, "t", 0, offset)
}

/// A tracked batch the queue refuses stays with the reader and is
/// offered again: it is delivered, and the commit waits for it.
#[test]
fn a_batch_the_queue_refuses_is_kept_and_still_commits() {
    let source = FakeSource::new([big_record(1), big_record(2), big_record(3)]);
    let dest = AsyncDestination::new();
    let mut w = worker(&source, &dest);
    let short = Duration::from_millis(10);
    let one = 1;

    assert!(matches!(w.poll(one, usize::MAX, short).unwrap(), Polled::Handed));
    assert!(matches!(w.poll(one, usize::MAX, short).unwrap(), Polled::Full));

    w.transform().step(Duration::ZERO).unwrap();
    assert!(matches!(w.poll(one, usize::MAX, short).unwrap(), Polled::Handed));
    w.transform().step(Duration::ZERO).unwrap();
    w.poll(one, usize::MAX, short).unwrap();
    w.transform().step(Duration::ZERO).unwrap();

    // In dispatch order: the batches of records 1, 2 and 3. Record 2's is the one the queue refused.
    until("the refused batch to be delivered, not dropped", || {
        dest.outstanding().len() == 3
    });
    let out = dest.outstanding();
    let tp = TopicPartition::new("t".into(), 0);
    let committed = || source.committed().last().map(|m| m[&tp]);

    dest.complete(out[0]);
    dest.complete(out[2]);
    w.settle_until("the first batch to commit", |_| committed() == Some(1))
        .unwrap();
    std::thread::sleep(SETTLED);
    w.settle_until("the commit to settle", |_| true).unwrap();
    assert_eq!(committed(), Some(1), "the commit waits for the refused batch");

    dest.complete(out[1]);
    w.settle().unwrap();
    assert_eq!(committed(), Some(3), "everything delivered was committed");
}

/// A source that never polls empty still commits on every step.
#[test]
fn a_busy_source_still_commits_and_never_sticks_at_the_depth_limit() {
    let source = FakeSource::new((1..=12).map(record));
    let dest = AsyncDestination::new();
    let mut w = worker(&source, &dest);
    let one = 1;
    let short = Duration::from_millis(10);

    for _ in 0..12 {
        let polled = w.poll(one, usize::MAX, short).unwrap();
        assert!(
            matches!(polled, Polled::Handed),
            "the reader stopped taking work while everything before was acknowledged"
        );
        w.transform().step(Duration::ZERO).unwrap();
        until("the batch to reach the destination", || !dest.outstanding().is_empty());
        for b in dest.outstanding() {
            dest.complete(b);
        }
        w.settle().unwrap();
    }

    let tp = TopicPartition::new("t".into(), 0);
    let commits = source.committed();
    assert!(
        commits.len() >= 8,
        "commits should have happened all along, not once at the end: {}",
        commits.len()
    );
    assert_eq!(commits.last().map(|m| m[&tp]), Some(12));
    assert!(w.reader().commits.is_empty());
}

/// Past the depth limit, a step waits for an acknowledgment rather than
/// returning at once, so the reader loop needs no sleep of its own.
#[test]
fn a_full_reader_waits_for_an_acknowledgment() {
    let source = FakeSource::new((0..8).map(record));
    let dest = AsyncDestination::new();
    let mut w = worker(&source, &dest);
    let short = Duration::from_millis(10);

    // Hand every batch over and run them, acknowledging nothing.
    for _ in 0..=smeltr::runtime::MAX_IN_FLIGHT {
        assert!(matches!(w.poll(1, usize::MAX, short).unwrap(), Polled::Handed));
        w.transform().step(Duration::ZERO).unwrap();
    }
    let started = Instant::now();
    assert!(matches!(
        w.poll(1, usize::MAX, Duration::from_millis(100)).unwrap(),
        Polled::Full
    ));
    assert!(
        started.elapsed() >= Duration::from_millis(100),
        "a full reader waits its timeout for an acknowledgment"
    );

    // An acknowledgment wakes the reader before its timeout. Transform collects it on a thread of its own, as in a
    // worker.
    until("the batches to reach the destination", || {
        !dest.outstanding().is_empty()
    });
    let Built {
        mut reader,
        mut transform,
        acks,
        egress,
    } = w.into_built();
    let lane = transform.lanes[0].clone();
    let stop = Arc::new(AtomicBool::new(false));
    let collecting = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = transform.step(Duration::from_millis(5));
            }
        })
    };
    dest.complete(dest.outstanding()[0]);
    let started = Instant::now();
    let polled = reader
        .step(&lane.batches, &acks, 1, usize::MAX, Duration::from_secs(5))
        .unwrap();
    stop.store(true, Ordering::Relaxed);
    collecting.join().unwrap();
    drop(egress);
    assert!(matches!(polled, Polled::Handed));
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// One source whose pipeline declares `n` and delivers to destination 0, drained by `transform` with `captures`, and
/// the destination behind its egress thread.
fn capturing(
    dest: &AsyncDestination,
    captures: &Arc<smeltr::worker::capture::session::Captures>,
) -> (Transform, Arc<Lane>, Target) {
    capturing_route(
        dest,
        captures,
        RouteConfig {
            id: "orders".to_string(),
            name: "orders".to_string(),
            source: SourceId::new(0),
            cond: None,
            pipeline: 0,
            deliver: deliver_to(&[DestId::new(0)]),
            on_exception: Default::default(),
        },
    )
}

/// `capturing`, over `route`.
fn capturing_route(
    dest: &AsyncDestination,
    captures: &Arc<smeltr::worker::capture::session::Captures>,
    route: RouteConfig,
) -> (Transform, Arc<Lane>, Target) {
    capturing_routes(
        dest,
        captures,
        vec![route],
        vec![pipeline(0, "n: i64; Object.assign($, json(_raw)); doubled = n * 2;")],
    )
}

/// A pipeline `id` of one code step, `body`.
fn pipeline(id: usize, body: &str) -> PipelineConfig {
    PipelineConfig {
        id,
        name: format!("pipeline-{id}"),
        body: vec![code(0, body)],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }
}

/// `capturing`, over `routes` from source 0 and their `pipelines`.
fn capturing_routes(
    dest: &AsyncDestination,
    captures: &Arc<smeltr::worker::capture::session::Captures>,
    routes: Vec<RouteConfig>,
    pipelines: Vec<PipelineConfig>,
) -> (Transform, Arc<Lane>, Target) {
    capturing_to(async_target(DestId::new(0), dest), captures, routes, pipelines)
}

/// `capturing_routes`, to destination 0 as `target`.
fn capturing_to(
    target: Target,
    captures: &Arc<smeltr::worker::capture::session::Captures>,
    routes: Vec<RouteConfig>,
    pipelines: Vec<PipelineConfig>,
) -> (Transform, Arc<Lane>, Target) {
    let (transform, lane, target, _) = read_from(FakeSource::default(), 1, target, captures, routes, pipelines);
    (transform, lane, target)
}

/// `capturing_to`, whose source 0 is `source`, and a turn of its reader that reads up to the records it is given. The
/// lane's queue has room for `queued` batches, and always for one.
fn read_from(
    source: FakeSource,
    queued: usize,
    mut target: Target,
    captures: &Arc<smeltr::worker::capture::session::Captures>,
    routes: Vec<RouteConfig>,
    pipelines: Vec<PipelineConfig>,
) -> (Transform, Arc<Lane>, Target, impl FnMut(usize) + use<>) {
    let topology = Arc::new(compile_topology(&routes, &pipelines).unwrap());
    let ready = Arc::new(Ready::new());
    let of = smeltr::runtime::LaneSource {
        id: SourceId::new(0),
        name: Some("source-0"),
        source: Box::new(source),
        captures: Some(captures),
        writers: None,
    };
    let depth = smeltr::runtime::Depth {
        lane: queued,
        batch_bytes: 8_000_000,
        ack: 0,
    };
    let metrics = |thread: &str| MetricsHandle::new(Arc::new(Metrics::new()), thread);
    let (mut reader, lane, acks) = smeltr::runtime::lane(&topology, of, ready.clone(), depth, metrics("reader-0"));
    let transform = Transform::new(
        vec![lane.clone()],
        ready,
        topology,
        vec![target.handle()],
        MemoryBudget::unlimited(),
        metrics("transform-0"),
    )
    .with_captures(captures.clone());
    let batches = lane.clone();
    let turn = move |rows| {
        reader
            .step(&batches.batches, &acks, rows, 1 << 20, Duration::ZERO)
            .unwrap();
    };
    (transform, lane, target, turn)
}

fn at_destination(filter: Option<&str>) -> smeltr::heartbeat::CaptureInvitation {
    smeltr::heartbeat::CaptureInvitation {
        raw: false,
        original: false,
        session: "s1".to_string(),
        group: "g".to_string(),
        source: None,
        destination: Some("0".to_string()),
        filter: filter.map(str::to_string),
        start: None,
        max_matches: 10,
        max_bytes: 1_000_000,
        deadline_secs: 60,
        secrets: Vec::new(),
    }
}

/// A capture at a destination keeps the rows its filter matches, each as its pipeline finished it: the fields the
/// pipeline writes, typed as declared, then where the destination files it and the route that made it.
#[test]
fn a_destination_capture_keeps_the_finished_rows_its_filter_matches() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[at_destination(Some("doubled > 2"))]);
    let (mut transform, lane, _dest) = capturing(&dest, &captures);

    push(&lane, 1, br#"{"n":1}"#);
    push(&lane, 2, br#"{"n":2}"#);
    for _ in 0..4 {
        let _ = transform.step(Duration::ZERO);
    }

    let report = captures.reports("w1").remove(0);
    let [batch] = &report.batches[..] else {
        panic!("one route, one batch: {report:?}")
    };
    assert_eq!(batch.rows.len(), 1, "the filter read the pipeline's output: {report:?}");
    let column = |name: &str| batch.column(name).unwrap_or_else(|| panic!("no {name}: {report:?}"));
    assert_eq!(
        batch.columns[column("n")].ty,
        "i64",
        "typed as the pipeline declares it"
    );
    assert_eq!(batch.rows[0].values[column("n")], serde_json::json!(2));
    assert_eq!(batch.rows[0].values[column("doubled")], serde_json::json!(4));
    assert_eq!(
        batch.rows[0].values[column("__destination.route")],
        serde_json::json!("orders")
    );
}

/// A filter naming what a route's pipeline does not write ends the capture, saying which route.
#[test]
fn a_destination_filter_a_route_cannot_read_ends_the_capture() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[at_destination(Some("nothing_here > 1"))]);
    let (mut transform, lane, _dest) = capturing(&dest, &captures);

    push(&lane, 1, br#"{"n":1}"#);
    let _ = transform.step(Duration::ZERO);

    let report = captures.reports("w1").remove(0);
    assert!(
        matches!(&report.finished, Some(smeltr::heartbeat::CaptureEnd::Failed(why)) if why.contains("on route orders:")),
        "{report:?}"
    );
}

/// Where routes of different shapes deliver to one destination, a filter keeps what it matches on the routes it
/// compiles on and passes over the others.
#[test]
fn a_destination_filter_reads_the_routes_it_compiles_on() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[at_destination(Some("doubled > 2"))]);
    let route = |id: &str, pipeline| RouteConfig {
        id: id.to_string(),
        name: id.to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    };
    let (mut transform, lane, _dest) = capturing_routes(
        &dest,
        &captures,
        vec![route("orders", 0), route("audit", 1)],
        vec![
            pipeline(0, "n: i64; Object.assign($, json(_raw)); doubled = n * 2;"),
            pipeline(1, "seen = true;"),
        ],
    );

    push(&lane, 1, br#"{"n":2}"#);
    for _ in 0..4 {
        let _ = transform.step(Duration::ZERO);
    }

    let report = captures.reports("w1").remove(0);
    assert_eq!(report.finished, None, "{report:?}");
    let rows: Vec<_> = report.batches.iter().flat_map(|b| &b.rows).collect();
    assert_eq!(rows.len(), 1, "{report:?}");
    assert_eq!(
        held_column(&report, "__destination.route"),
        vec![serde_json::json!("orders")]
    );
}

/// A filter may read what the source declares, though the pipeline reads none of it.
#[test]
fn a_destination_filter_reads_the_source_s_fields() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[at_destination(Some(r#"__source.topic == "t""#))]);
    let (mut transform, lane, _dest) = capturing(&dest, &captures);

    push(&lane, 1, br#"{"n":1}"#);
    let _ = transform.step(Duration::ZERO);

    let report = captures.reports("w1").remove(0);
    assert_eq!(report.batches[0].rows.len(), 1, "{report:?}");
}

/// A capture at a destination shows every `__` field the row holds, though no filter or pipeline reads them.
#[test]
fn a_destination_capture_carries_the_row_s_internal_fields() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[at_destination(None)]);
    let (mut transform, lane, _dest) = capturing(&dest, &captures);

    push(&lane, 1, br#"{"n":1}"#);
    let _ = transform.step(Duration::ZERO);

    let report = captures.reports("w1").remove(0);
    let batch = &report.batches[0];
    let column = |name: &str| batch.column(name).unwrap_or_else(|| panic!("no {name}: {report:?}"));
    assert_eq!(batch.rows[0].values[column("__source.topic")], serde_json::json!("t"));
}

/// A transform thread copies no more than a capture's bytes still hold, whatever its count allows.
#[test]
fn a_destination_capture_copies_no_more_than_its_bytes_allow() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    captures.admit(&[smeltr::heartbeat::CaptureInvitation {
        max_bytes: 1,
        ..at_destination(None)
    }]);
    let (mut transform, lane, _dest) = capturing(&dest, &captures);
    let room = captures.at_destinations()[0].room;
    assert_eq!(room, 1);

    push(&lane, 1, br#"{"n":1}"#);
    let _ = transform.step(Duration::ZERO);

    let report = captures.reports("w1").remove(0);
    assert_eq!(report.finished, Some(smeltr::heartbeat::CaptureEnd::Bytes));
    assert!(report.batches.iter().all(|b| b.rows.is_empty()), "{report:?}");
}

/// A capture of what `source-0` reads, keeping every record.
fn at_source() -> smeltr::heartbeat::CaptureInvitation {
    smeltr::heartbeat::CaptureInvitation {
        source: Some(smeltr::config_file::SourceDto {
            folder: None,
            id: "source-0".to_string(),
            kind: smeltr::config_file::SourceKindDto::Kafka(KafkaSourceDto {
                unknown: Default::default(),
                schema_registry: None,
                read: Default::default(),
                brokers: "b1:9092".to_string(),
                topics: vec!["t".to_string()],
                group_id: "production-group".to_string(),
                tls: Default::default(),
                start: Default::default(),
                stop: None,
                encoding: Default::default(),
                props: Default::default(),
            }),
        }),
        destination: None,
        ..at_destination(None)
    }
}

/// A capture of the original records that blocked the destination named `destination`.
fn original_at(destination: &str) -> smeltr::heartbeat::CaptureInvitation {
    smeltr::heartbeat::CaptureInvitation {
        destination: Some(destination.to_string()),
        original: true,
        ..at_destination(None)
    }
}

/// One batch of `values`, each at its own offset.
fn push_each(lane: &Lane, batch: u64, values: &[&[u8]]) {
    let records = values
        .iter()
        .enumerate()
        .map(|(offset, value)| SourceRecord::of_topic(value, "t", 0, offset as i64))
        .collect();
    lane.batches
        .push(Handed { batch, records }, Duration::from_secs(1))
        .unwrap();
}

/// What `name` holds on each row of the batch that has a column `name`.
fn held_column(report: &smeltr::heartbeat::CaptureReport, name: &str) -> Vec<serde_json::Value> {
    report
        .batches
        .iter()
        .filter_map(|b| b.column(name).map(|at| (b, at)))
        .flat_map(|(b, at)| b.rows.iter().map(move |r| r.values[at].clone()))
        .collect()
}

/// A capture opened on a source a block holds is shown the records that blocked, and only those, once, each with
/// why it blocked.
#[test]
fn a_capture_of_a_blocked_source_is_shown_the_records_that_blocked() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    let route = RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: smeltr::plan::config::OnException::every(Answer::Block),
    };
    let (mut transform, lane, _dest, mut turn) = read_from(
        FakeSource::default(),
        1,
        async_target(DestId::new(0), &dest),
        &captures,
        vec![route],
        vec![pipeline(0, "n: i64; Object.assign($, json(_raw)); doubled = n * 2;")],
    );

    push_each(&lane, 1, &[br#"{"n":1}"#, b"oops", br#"{"n":3}"#]);
    transform.step(Duration::ZERO).expect_err("the batch blocks");

    captures.admit(&[at_source()]);
    for _ in 0..3 {
        transform.step(Duration::ZERO).expect("a held batch is not run again");
        turn(1);
    }

    let report = captures.reports("w1").remove(0);
    let why = held_column(&report, smeltr::worker::capture::rows::EXCEPTION_MESSAGE);
    assert_eq!(why.len(), 1, "the one record that blocked, once: {report:?}");
    assert!(why[0].as_str().unwrap().contains("json"), "{why:?}");
    assert_eq!(held_column(&report, "_raw"), [serde_json::json!("oops")]);
    assert_eq!(held_column(&report, "__source.offset"), [serde_json::json!(1)]);
}

/// A capture opened on a source a block holds is also shown, once, every record of the batches queued behind the one that
/// blocked, each saying that it waits.
#[test]
fn a_capture_of_a_blocked_source_is_shown_the_batches_waiting_behind_the_one_that_blocked() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    let route = RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: Some(r#"!_raw.includes("9")"#.to_string()),
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    };
    let (mut transform, lane, _dest, mut turn) = read_from(
        FakeSource::default(),
        1,
        async_target(DestId::new(0), &dest),
        &captures,
        vec![route],
        vec![pipeline(0, "n: i64; Object.assign($, json(_raw)); doubled = n * 2;")],
    );

    push_each(&lane, 1, &[br#"{"n":9}"#]);
    transform.step(Duration::ZERO).expect_err("the batch blocks");
    push_each(&lane, 2, &[br#"{"n":1}"#, br#"{"n":2}"#]);
    push_each(&lane, 3, &[br#"{"n":3}"#]);

    captures.admit(&[at_source()]);
    for _ in 0..3 {
        transform
            .step(Duration::ZERO)
            .expect("nothing runs behind a held batch");
        turn(1);
    }

    let report = captures.reports("w1").remove(0);
    let raws = [9, 1, 2, 3].map(|n| serde_json::json!(format!(r#"{{"n":{n}}}"#)));
    assert_eq!(held_column(&report, "_raw"), raws, "{report:?}");
    let waiting = "waiting for its source to be unblocked";
    assert_eq!(
        held_column(&report, smeltr::worker::capture::rows::EXCEPTION_MESSAGE),
        ["matched no route", waiting, waiting, waiting].map(|why| serde_json::json!(why))
    );
    assert!(dest.units().is_empty(), "none of them was handed over");
}

/// While its source is blocked, a reader shows each capture of the source all that waits there, once and in order: the
/// record that blocked, the batch its queue had no room for, and what the source keeps. Nothing is taken by showing it.
#[test]
fn a_blocked_reader_shows_each_capture_all_that_waits_at_its_source() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    let route = RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: smeltr::plan::config::OnException::every(Answer::Block),
    };
    let steps = pipeline(0, "n: i64; Object.assign($, json(_raw)); doubled = n * 2;");
    let raws = ["oops", r#"{"n":2}"#, r#"{"n":3}"#, r#"{"n":4}"#];
    let source = FakeSource::new((0..).zip(raws).map(|(at, raw)| SourceRecord::of_topic(raw, "t", 0, at)));
    let target = async_target(DestId::new(0), &dest);
    let (mut transform, _lane, _dest, mut turn) =
        read_from(source.clone(), 0, target, &captures, vec![route], vec![steps]);

    captures.admit(&[smeltr::heartbeat::CaptureInvitation {
        session: "before".to_string(),
        ..at_source()
    }]);
    turn(1);
    turn(1);
    transform.step(Duration::ZERO).expect_err("the first batch blocks");
    turn(10);
    assert!(source.is_blocked());
    captures.admit(&[at_source()]);
    let later = captures.reports("w1");
    assert!(
        later.iter().all(|r| r.session == "before"),
        "nothing before what waits: {later:?}"
    );
    turn(10);
    let mut shown = later;
    shown.extend(captures.reports("w1"));
    turn(10);
    let _ = transform.step(Duration::ZERO);
    shown.extend(captures.reports("w1"));

    for session in ["before", "s1"] {
        let of_session = || shown.iter().filter(|r| r.session == session);
        let column = |name| of_session().flat_map(|r| held_column(r, name)).collect::<Vec<_>>();
        assert_eq!(column("_raw"), raws, "{session}: {shown:?}");
        let why = column(smeltr::worker::capture::rows::EXCEPTION_MESSAGE);
        assert_eq!(why.last().unwrap(), "waiting for its source to be unblocked", "{why:?}");
    }
    assert!(source.committed().is_empty());
}

/// A capture opened on a source that waits for a destination with no room is shown the batches that wait once the source
/// counts as blocked, and once each. They stay in the queue until then, and go out in order when room returns.
#[test]
fn a_capture_of_a_source_waiting_for_a_full_destination_is_shown_the_batches_that_wait() {
    let stall_after = Duration::from_millis(200);
    let route = || RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    };
    let to = |dest: &AsyncDestination, room: usize, captures: &Arc<_>, registry: &Arc<Metrics>| {
        let egress = Egress::start(
            DestId::new(0),
            "0",
            Box::new(dest.clone()),
            stall_after,
            room,
            crate::harness::account(room),
            MetricsHandle::new(registry.clone(), "egress-0"),
        );
        let target = Target::of(DestId::new(0), egress);
        let steps = vec![pipeline(0, "seen = true;")];
        read_from(FakeSource::default(), 1, target, captures, vec![route()], steps)
    };
    let one_unit = {
        let (dest, registry) = (AsyncDestination::new(), Arc::new(Metrics::new()));
        let (mut transform, lane, _dest, _) = to(&dest, 16_000_000, &crate::harness::captures(), &registry);
        push(&lane, 1, br#"{"n":1}"#);
        until("the unit to reach its destination", || {
            let _ = transform.step(Duration::ZERO);
            !dest.units().is_empty()
        });
        crate::harness::tick::queue_bytes(&registry)
    };

    let (dest, captures) = (AsyncDestination::new(), crate::harness::captures());
    let (mut transform, lane, _dest, mut turn) = to(&dest, one_unit, &captures, &Arc::new(Metrics::new()));
    push(&lane, 1, br#"{"n":1}"#);
    push(&lane, 2, br#"{"n":2}"#);
    push(&lane, 3, br#"{"n":3}"#);
    until("the first batch to go out alone", || {
        let _ = transform.step(Duration::ZERO);
        dest.outstanding().len() == 1
    });
    // The second batch is taken and parked by now. Past the threshold, the next step finds the source blocked, so a
    // capture opened from then on waits for the batch.
    let _ = transform.step(Duration::ZERO);
    std::thread::sleep(stall_after);
    let _ = transform.step(Duration::ZERO);
    assert!(
        !lane.batches.is_empty(),
        "with no capture open, the queue keeps the last batch"
    );
    captures.admit(&[at_source()]);
    turn(1);
    let mut shown = captures.reports("w1");
    for sent in 2..=3 {
        dest.complete(dest.outstanding()[0]);
        until("the next batch that waited to go out", || {
            let _ = transform.step(Duration::ZERO);
            dest.units().len() == sent
        });
    }
    shown.extend(captures.reports("w1"));
    let column = |name| shown.iter().flat_map(|r| held_column(r, name)).collect::<Vec<_>>();
    let raws = [2, 3].map(|n| serde_json::json!(format!(r#"{{"n":{n}}}"#)));
    assert_eq!(column("_raw"), raws, "{shown:?}");
    let waiting = serde_json::json!("waiting for its source to be unblocked");
    assert_eq!(
        column(smeltr::worker::capture::rows::EXCEPTION_MESSAGE),
        [waiting.clone(), waiting]
    );
}

/// A record no route took, under block, is shown saying so.
#[test]
fn a_capture_of_a_source_blocked_on_unmatched_records_is_shown_them() {
    let dest = AsyncDestination::new();
    let captures = crate::harness::captures();
    let route = RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: Some("__source.offset == 0".to_string()),
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    };
    let target = async_target(DestId::new(0), &dest);
    let steps = pipeline(0, "seen = true;");
    let (mut transform, lane, _dest, mut turn) =
        read_from(FakeSource::default(), 1, target, &captures, vec![route], vec![steps]);

    push_each(&lane, 1, &[br#"{"n":1}"#, br#"{"n":2}"#]);
    transform.step(Duration::ZERO).expect_err("the batch blocks");
    captures.admit(&[at_source()]);
    transform.step(Duration::ZERO).expect("a held batch is not run again");
    turn(1);

    let report = captures.reports("w1").remove(0);
    assert_eq!(
        held_column(&report, smeltr::worker::capture::rows::EXCEPTION_MESSAGE),
        [serde_json::json!("matched no route")]
    );
    assert_eq!(held_column(&report, "__source.offset"), [serde_json::json!(1)]);
}

/// What `registry` reads of destination `id`'s metric `name`, a gauge or a counter.
fn of_destination(registry: &Metrics, name: &str, id: u32) -> f64 {
    let id = id.to_string();
    let is_of = |labels: &[(&'static str, String)]| labels.iter().any(|(k, v)| *k == "destination" && *v == id);
    (registry.snapshot().into_iter())
        .filter(|s| s.key.name == name && is_of(&s.key.labels))
        .map(|s| match s.value {
            MetricValue::Gauge(v) => v,
            MetricValue::Counter(v) => v as f64,
            other => panic!("{name} is {other:?}"),
        })
        .sum()
}

/// A capture of the original records at a destination, or at a DLQ, that refuses records and holds them for a block is
/// shown those records as their source read them, each once however many rows it became, with why the first was refused.
/// A capture there of the processed records is shown the rows, and one of the source none of them.
#[test]
fn a_capture_of_original_records_is_shown_the_records_a_destination_refused() {
    for dlq_blocks in [false, true] {
        let captures = crate::harness::captures();
        let (main, dlq) = (FakeDestination::new(), FakeDestination::new());
        let (refusing, refusing_id) = if dlq_blocks { (&dlq, 1) } else { (&main, 0) };
        let registry = Arc::new(Metrics::new());
        let egress = |id: u32, dest: &FakeDestination, holds: bool| {
            let started = Egress::start(
                DestId::new(id),
                &format!("dest-{id}"),
                Box::new(dest.clone()),
                Duration::from_secs(5),
                1_000_000,
                crate::harness::account(1_000_000),
                MetricsHandle::new(registry.clone(), format!("egress-{id}")),
            )
            .with_captures(captures.clone());
            if holds { started.holding_refusals() } else { started }
        };
        let mut targets = [
            Target::of(DestId::new(0), egress(0, &main, !dlq_blocks)),
            Target::of(DestId::new(1), egress(1, &dlq, dlq_blocks)),
        ];
        if dlq_blocks {
            targets[0].on_reject = Answer::Deliver(vec![DestId::new(1)]);
            main.reject_next_sends(2);
        }

        let route = RouteConfig {
            id: "orders".to_string(),
            name: "orders".to_string(),
            source: SourceId::new(0),
            cond: None,
            pipeline: 0,
            deliver: deliver_to(&[DestId::new(0)]),
            on_exception: Default::default(),
        };
        let mut split = pipeline(0, "tags: array<i64>; Object.assign($, json(_raw));");
        split.body.push(code(1, "unroll(tags);"));
        let mut topology = compile_topology(&[route], &[split]).unwrap();
        topology
            .dlq_of
            .extend(dlq_blocks.then(|| (DestId::new(0), vec![DestId::new(1)])));
        let topology = Arc::new(topology);
        let ready = Arc::new(Ready::new());
        let (lane, _acks) = crate::harness::tick::lane(&topology, SourceId::new(0), Some("source-0"), ready.clone());
        let mut transform = Transform::new(
            vec![lane.clone()],
            ready,
            topology,
            targets.iter_mut().map(Target::handle).collect(),
            MemoryBudget::unlimited(),
            MetricsHandle::new(Arc::new(Metrics::new()), "transform-0"),
        )
        .with_captures(captures.clone());

        let metric = |name: &str| of_destination(&registry, name, refusing_id);

        // The two rows of the first record are refused, and refused again for as long as the test runs.
        refusing.reject_next_sends(2);
        push_each(&lane, 1, &[br#"{"tags":[1,2]}"#, br#"{"tags":[3]}"#]);
        transform.step(Duration::ZERO).unwrap();
        crate::harness::wait_until("the refused rows to be held", Duration::from_secs(5), || {
            let _ = transform.step(Duration::ZERO);
            metric("smeltr_destination_held_rows") == 2.0
        });
        refusing.reject_next_sends(usize::MAX);

        let processed = smeltr::heartbeat::CaptureInvitation {
            session: "processed".to_string(),
            ..original_at(&format!("dest-{refusing_id}"))
        };
        captures.admit(&[
            original_at(&format!("dest-{refusing_id}")),
            smeltr::heartbeat::CaptureInvitation {
                original: false,
                ..processed
            },
            smeltr::heartbeat::CaptureInvitation {
                session: "source".to_string(),
                ..at_source()
            },
        ]);
        let mut shown = Vec::new();
        crate::harness::wait_until("the refused record to be shown", Duration::from_secs(5), || {
            shown.extend(captures.reports("w1"));
            let sessions = ["s1", "processed"];
            (sessions.iter()).all(|s| shown.iter().any(|r| r.session == *s && !r.batches.is_empty()))
        });
        crate::harness::wait_until("the rows to be refused again", Duration::from_secs(10), || {
            metric("smeltr_rows_rejected_total") >= 4.0
        });
        shown.extend(captures.reports("w1"));
        let of = |session: &str, name| {
            let reports = shown.iter().filter(|r| r.session == session);
            reports.flat_map(|r| held_column(r, name)).collect::<Vec<_>>()
        };
        assert_eq!(of("processed", "tags"), [1, 2].map(|tag| serde_json::json!(tag)));
        assert!(of("source", "_raw").is_empty(), "{shown:?}");
        let column = |name| of("s1", name);
        assert_eq!(column("_raw"), [serde_json::json!(r#"{"tags":[1,2]}"#)], "{dlq_blocks}");
        assert_eq!(column("__source.offset"), [serde_json::json!(0)]);
        assert_eq!(
            column(smeltr::worker::capture::rows::EXCEPTION_MESSAGE),
            [serde_json::json!("fake destination: record refused")]
        );
    }
}

/// A payload that decodes into several records, as an OTLP export does, shows only those of them that were refused, each
/// with its own reason.
#[test]
fn a_capture_of_original_records_shows_only_the_refused_records_of_an_export() {
    use smeltr::io::settings::{Receiver, ReceiverConfig, SourceKind};
    use smeltr::plan::fields::Signal;
    use std::io::{Read, Write};

    let listen = crate::harness::port::free_loopback();
    let receiver = ReceiverConfig {
        receiver: Receiver::Otlp(Signal::Logs),
        listen,
        tokens: Vec::new(),
        max_request_bytes: 1 << 16,
        answer_after_delivery: false,
        connections: Default::default(),
    };
    let mut source = crate::harness::open_source(
        &crate::harness::source(SourceKind::Receiver(receiver)),
        &Default::default(),
        smeltr::io::receiver::INBOX_BYTES,
    )
    .expect("opens");
    let logs = ["paid", "declined", "shipped"].map(|body| format!(r#"{{"body":{{"stringValue":"{body}"}}}}"#));
    let export = format!(
        r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{}]}}]}}]}}"#,
        logs.join(",")
    );
    let mut sender = std::net::TcpStream::connect(listen).unwrap();
    write!(
        sender,
        "POST /v1/logs HTTP/1.1\r\nHost: receiver\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{export}",
        export.len()
    )
    .unwrap();
    let request = crate::harness::receiver::poll_until(&mut source, 1);
    let mut answer = String::new();
    sender.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");

    let captures = crate::harness::captures();
    let registry = Arc::new(Metrics::new());
    let dest = FakeDestination::new();
    dest.reject_when_acknowledged(&[1]);
    let egress = Egress::start(
        DestId::new(0),
        "dest-0",
        Box::new(dest.clone()),
        Duration::from_secs(5),
        1_000_000,
        crate::harness::account(1_000_000),
        MetricsHandle::new(registry.clone(), "egress-0"),
    )
    .with_captures(captures.clone())
    .holding_refusals();
    let route = RouteConfig {
        id: "orders".to_string(),
        name: "orders".to_string(),
        source: SourceId::new(0),
        cond: None,
        pipeline: 0,
        deliver: deliver_to(&[DestId::new(0)]),
        on_exception: Default::default(),
    };
    let metas = [(SourceId::new(0), smeltr::plan::fields::SourceMeta::OTLP_LOGS)].into();
    let topology =
        smeltr::topology::compile_topology_with(&[route], &[pipeline(0, "seen = true;")], Default::default(), &metas);
    let topology = Arc::new(topology.unwrap());
    let ready = Arc::new(Ready::new());
    let (lane, _acks) = crate::harness::tick::lane(&topology, SourceId::new(0), Some("source-0"), ready.clone());
    let mut target = Target::of(DestId::new(0), egress);
    let mut transform = Transform::new(
        vec![lane.clone()],
        ready,
        topology,
        vec![target.handle()],
        MemoryBudget::unlimited(),
        MetricsHandle::new(Arc::new(Metrics::new()), "transform-0"),
    )
    .with_captures(captures.clone());
    let records = request.iter().cloned().collect();
    lane.batches
        .push(Handed { batch: 1, records }, Duration::from_secs(1))
        .unwrap();
    transform.step(Duration::ZERO).unwrap();
    crate::harness::wait_until("the refused record to be held", Duration::from_secs(5), || {
        of_destination(&registry, "smeltr_destination_held_rows", 0) == 1.0
    });
    dest.reject_next_sends(usize::MAX);

    captures.admit(&[original_at("dest-0")]);
    let mut shown = Vec::new();
    crate::harness::wait_until("the refused record to be shown", Duration::from_secs(5), || {
        shown.extend(captures.reports("w1"));
        shown.iter().any(|r| !r.batches.is_empty())
    });
    let column = |name| shown.iter().flat_map(|r| held_column(r, name)).collect::<Vec<_>>();
    assert_eq!(column("body"), [serde_json::json!("declined")], "{shown:?}");
    assert_eq!(
        column(smeltr::worker::capture::rows::EXCEPTION_MESSAGE),
        [serde_json::json!("fake refusal")]
    );
}
