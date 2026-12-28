//! The object source's core (`io::object_source`) over `object_store`'s in-memory store and a queue held in memory:
//! how objects become records, and when a message is extended and deleted.

use smeltr::sync::Mutex;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use smeltr::io::framing::Framing;
use smeltr::io::line_breaker::LineBreaker;
use smeltr::io::object_source::{Contents, Message, ObjectRef, ObjectSource, Queue, Unread};
use smeltr::io::{IoError, PartitionLag, Source, SourceRecord, TopicPartition};

use crate::harness::fake::{self, Batches};

#[derive(Default)]
struct Calls {
    inbox: Vec<Message>,
    receives: usize,
    /// How long a receive takes to answer.
    delay: Duration,
    extended: Vec<String>,
    /// Extended by zero: shown again at once.
    shown: Vec<String>,
    deleted: Vec<String>,
    /// A delete waits while this is set.
    deletes_wait: bool,
    /// How many deletes fail before one succeeds.
    deletes_failing: usize,
    /// How many deletes were asked for.
    deletes: usize,
    /// Messages whose every delete fails.
    never_deleted: Vec<String>,
    /// Each message recorded; while `keeps` is set, none is left to delete, as under a listing's `keep`.
    recorded: Vec<String>,
    keeps: bool,
    /// What a depth call answers, or none for a queue that cannot count.
    depth: Option<Result<i64, String>>,
}

/// Hands out what is in its inbox once, and remembers every extend and delete.
#[derive(Clone, Default)]
struct FakeQueue(Arc<Mutex<Calls>>);

impl Queue for FakeQueue {
    fn name(&self) -> &str {
        "fake"
    }

    fn receive(&self, max: usize, _: Duration, _: Duration) -> Result<Vec<Message>, IoError> {
        let delay = self.0.lock().delay;
        std::thread::sleep(delay);
        let mut calls = self.0.lock();
        calls.receives += 1;
        let n = calls.inbox.len().min(max);
        Ok(calls.inbox.drain(..n).collect())
    }

    fn extend(&self, handles: &[String], visibility: Duration) -> Vec<(String, String)> {
        let mut calls = self.0.lock();
        let to = if visibility.is_zero() {
            &mut calls.shown
        } else {
            &mut calls.extended
        };
        to.extend_from_slice(handles);
        Vec::new()
    }

    fn record(&self, handle: &str) -> bool {
        let mut calls = self.0.lock();
        calls.recorded.push(handle.to_string());
        !calls.keeps
    }

    fn delete(&self, handles: &[String]) -> Vec<(String, String)> {
        // Bounded, so a source that waits on its deletes fails its test rather than hang it.
        let _ = crate::harness::wait_for("the test to let deletes through", WAIT, || {
            (!self.0.lock().deletes_wait).then_some(())
        });
        let mut calls = self.0.lock();
        calls.deletes += 1;
        if calls.deletes_failing > 0 {
            calls.deletes_failing -= 1;
            return handles.iter().map(|h| (h.clone(), "refused".to_string())).collect();
        }
        let (failed, deleted): (Vec<String>, Vec<String>) =
            handles.iter().cloned().partition(|h| calls.never_deleted.contains(h));
        calls.deleted.extend(deleted);
        failed.into_iter().map(|h| (h, "refused".to_string())).collect()
    }

    fn depth(&self) -> Option<Result<PartitionLag, Unread>> {
        let depth = self.0.lock().depth.clone()?;
        Some(depth.map_err(Unread::Failed).map(|lag| PartitionLag {
            partition: TopicPartition::new(Arc::from("orders"), 0),
            lag,
        }))
    }
}

struct Setup {
    queue: FakeQueue,
    store: Arc<InMemory>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl Setup {
    fn new() -> Setup {
        Setup {
            queue: FakeQueue::default(),
            store: Arc::new(InMemory::new()),
            runtime: smeltr::io::objects::runtime().unwrap(),
        }
    }

    fn put(&self, key: &str, body: &[u8]) {
        let path = Path::parse(key).unwrap();
        let put = self.store.put(&path, PutPayload::from(body.to_vec()));
        self.runtime.block_on(put).unwrap();
    }

    /// A message `handle` announcing `keys` in bucket `logs`.
    fn announce(&self, handle: &str, keys: &[&str]) {
        let objects = keys
            .iter()
            .map(|k| ObjectRef {
                bucket: "logs".to_string(),
                key: k.to_string(),
                version: None,
            })
            .collect();
        self.queue.0.lock().inbox.push(Message {
            handle: handle.to_string(),
            objects: Ok(objects),
        });
    }

    fn source(&self, framing: Framing, visibility: Duration) -> ObjectSource {
        self.source_up_to(framing, visibility, smeltr::io::PAYLOAD_RESERVE)
    }

    /// A source whose reserve holds a record of `reserved_record` bytes, and nothing to borrow above it.
    fn source_up_to(&self, framing: Framing, visibility: Duration, reserved_record: u64) -> ObjectSource {
        let store: Arc<dyn ObjectStore> = self.store.clone();
        ObjectSource::new(
            Arc::new(self.queue.clone()),
            Box::new(move |_: &str| Ok(store.clone())),
            self.runtime.clone(),
            Contents::frames(framing),
            visibility,
            &smeltr::memory_bank::MemoryBank::new(0),
            reserved_record,
        )
        .unwrap()
    }

    fn deleted(&self) -> Vec<String> {
        self.queue.0.lock().deleted.clone()
    }

    /// What the queue was asked to delete, once it was asked for `n`. The source deletes on a thread of its own,
    /// started and answered when the source is tended, so this tends it while it waits.
    fn deleted_once(&self, source: &mut ObjectSource, n: usize) -> Vec<String> {
        crate::harness::wait_for("the source to delete what it finished", WAIT, || {
            source.keep_membership(Duration::ZERO).unwrap();
            Some(self.deleted()).filter(|deleted| deleted.len() >= n)
        })
        .unwrap()
    }
}

/// Long enough for a source's fetches to have queued all they will before a reader takes more.
const FETCHED: Duration = Duration::from_millis(500);
const HOUR: Duration = Duration::from_secs(3600);
const POLL: Duration = Duration::from_millis(50);
/// Long enough for a loaded machine. A wait for something that comes ends when it comes.
const WAIT: Duration = Duration::from_secs(10);

/// What is announced, read. Waits for the receive, and ends once everything received is read.
fn poll(source: &mut ObjectSource) -> Batches {
    fake::poll(source, 1000, 1 << 20, WAIT).unwrap()
}

/// The next `n` records, each a batch of its own.
fn poll_each(source: &mut ObjectSource, n: usize) -> Vec<Batches> {
    (0..n).map(|_| fake::poll(source, 1, 1 << 20, WAIT).unwrap()).collect()
}

/// One short poll, for a source that should hand out nothing: with nothing to read it waits out its whole timeout.
fn poll_briefly(source: &mut ObjectSource) -> Batches {
    fake::poll(source, 1000, 1 << 20, POLL).unwrap()
}

/// What the queue was asked to extend, once it was asked: the source extends on a thread of its own, on its own clock.
fn extended(s: &Setup) -> Vec<String> {
    crate::harness::wait_for("the source to ask the queue to extend", WAIT, || {
        Some(s.queue.0.lock().extended.clone()).filter(|extended| !extended.is_empty())
    })
    .unwrap_or_default()
}

fn raw(records: &[SourceRecord]) -> Vec<&str> {
    records
        .iter()
        .map(|r| std::str::from_utf8(r.bytes().unwrap()).unwrap())
        .collect()
}

/// Marks every batch of `read` done.
fn commit(source: &mut ObjectSource, read: &Batches) {
    source.commit(&read.ids).unwrap();
}

fn gzip(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        let mut member = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        member.write_all(part).unwrap();
        out.extend(member.finish().unwrap());
    }
    out
}

#[test]
fn lines_become_records_whatever_their_compression() {
    let s = Setup::new();
    s.put("plain.log", b"one\r\ntwo\n\nlast");
    s.put("multi.gz", &gzip(&[b"one\r\ntwo\n", b"\nlast"]));
    let zst = zstd::bulk::compress(b"one\r\ntwo\n\nlast", 3).unwrap();
    s.put("frame.zst", &zst);
    let mut lz4 = lz4_flex::frame::FrameEncoder::new(Vec::new());
    lz4.write_all(b"one\r\ntwo\n\nlast").unwrap();
    let lz4 = lz4.finish().unwrap();
    s.put("frame.lz4", &lz4);
    let mut snappy = snap::write::FrameEncoder::new(Vec::new());
    snappy.write_all(b"one\r\ntwo\n\nlast").unwrap();
    s.put("frame.sz", &snappy.into_inner().unwrap());
    // A skippable frame, which lz4 and zstd share: a magic number from 0x184D2A50 to 0x184D2A5F, the length of its
    // data, and the data.
    let skippable = [&0x184D_2A53_u32.to_le_bytes()[..], &3_u32.to_le_bytes(), b"abc"].concat();
    s.put("skip.frame.zst", &[&skippable[..], &zst].concat());
    s.put("skip.frame.lz4", &[&skippable[..], &lz4].concat());
    // A legacy lz4 frame: its magic number, then each block preceded by its compressed length.
    let block = lz4_flex::block::compress(b"one\r\ntwo\n\nlast");
    let length = u32::try_from(block.len()).unwrap().to_le_bytes();
    s.put(
        "legacy.lz4",
        &[&0x184C_2102_u32.to_le_bytes()[..], &length, &block].concat(),
    );
    s.put("empty.log", b"");
    for key in [
        "plain.log",
        "multi.gz",
        "frame.zst",
        "frame.lz4",
        "frame.sz",
        "skip.frame.zst",
        "skip.frame.lz4",
    ] {
        s.announce(key, &[key]);
        let records = poll(&mut s.source(Framing::Lines, HOUR));
        assert_eq!(raw(&records), ["one", "two", "", "last"], "{key}");
        assert!(
            records
                .iter()
                .all(|r| crate::harness::object_of(r) == format!("logs/{key}"))
        );
        assert_eq!(
            records.iter().map(crate::harness::offset).collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
    }
    s.announce("empty", &["empty.log"]);
    let mut source = s.source(Framing::Lines, HOUR);
    // Read by the first poll after the queue has answered the receive, and deleted by a later one.
    crate::harness::wait_until("an empty object to be read and deleted", WAIT, || {
        assert!(poll_briefly(&mut source).is_empty());
        s.deleted() == ["empty"]
    });
}

#[test]
fn an_object_framed_whole_is_one_record() {
    let s = Setup::new();
    s.put("trail.json.gz", &gzip(&[b"{\"Records\":[\n{},\n{}]}\n"]));
    s.announce("m", &["trail.json.gz"]);
    let mut source = s.source(Framing::Object, HOUR);
    let records = poll(&mut source);
    assert_eq!(raw(&records), ["{\"Records\":[\n{},\n{}]}\n"]);
    commit(&mut source, &records);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

/// An escapedLines object's lines come back as the bytes a bytes destination escaped; a `\\` before any other byte stays.
#[test]
fn escaped_lines_are_unescaped() {
    let s = Setup::new();
    s.put("archive.raw", b"two\\nlines\r\nc:\\\\dir\\x\n");
    s.announce("m", &["archive.raw"]);
    let records = poll(&mut s.source(Framing::EscapedLines, HOUR));
    assert_eq!(raw(&records), ["two\nlines", "c:\\dir\\x"]);
}

#[test]
fn a_line_breaker_keeps_a_stack_trace_in_one_record() {
    let s = Setup::new();
    s.put(
        "app.log.gz",
        &gzip(&[
            b"2026-10-11 ERROR failed\n    at a.C.run(C.java:10)\r\n",
            b"    at a.D.main(D.java:3)\n2026-10-11 INFO ok",
        ]),
    );
    s.announce("m", &["app.log.gz"]);
    let mut source = s.source(broken(r"([\r\n]+)\d{4}-"), HOUR);
    let records = poll(&mut source);
    assert_eq!(
        raw(&records),
        [
            "2026-10-11 ERROR failed\n    at a.C.run(C.java:10)\r\n    at a.D.main(D.java:3)",
            "2026-10-11 INFO ok"
        ]
    );
    commit(&mut source, &records);
    assert_eq!(
        s.deleted_once(&mut source, 1),
        ["m"],
        "the object's last event is its last record"
    );
}

fn broken(line_breaker: &str) -> Framing {
    Framing::LineBreaker(LineBreaker(regex::bytes::Regex::new(line_breaker).unwrap()))
}

#[test]
fn a_line_breaker_cuts_an_object_where_its_group_matches() {
    let s = Setup::new();
    s.put("events.xml", b"<e>1</e><e>2</e>\n<e>3</e>");
    s.announce("m", &["events.xml"]);
    let mut source = s.source(broken(r"</e>(\s*)"), HOUR);
    let records = poll(&mut source);
    assert_eq!(raw(&records), ["<e>1</e>", "<e>2</e>", "<e>3</e>"]);
    commit(&mut source, &records);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

#[test]
fn a_line_breaker_passes_over_an_event_of_only_whitespace() {
    let s = Setup::new();
    s.put("events.raw", b"a\x00 \t\x00\x00b\x00\n");
    s.announce("m", &["events.raw"]);
    let mut source = s.source(broken(r"(\x00)"), HOUR);
    let records = poll(&mut source);
    assert_eq!(raw(&records), ["a", "b"]);
    commit(&mut source, &records);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

/// More bytes than one read and one search take, so breaks fall across both.
#[test]
fn a_line_breaker_cuts_events_across_reads() {
    let s = Setup::new();
    let mut body = String::new();
    let mut want = Vec::new();
    for i in 0..15_000 {
        body.push_str(&format!("<e>{i}</e>"));
        body.push_str(if i % 7 == 0 { "\r\n" } else { "" });
        want.push(format!("<e>{i}</e>"));
    }
    s.put("events.xml.gz", &gzip(&[body.as_bytes()]));
    s.announce("m", &["events.xml.gz"]);
    let mut source = s.source(broken(r"</e>(\s*)"), HOUR);
    let records = fake::poll(&mut source, 20_000, 1 << 20, Duration::from_secs(10)).unwrap();
    assert_eq!(raw(&records), want);
    commit(&mut source, &records);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

#[test]
fn a_line_breaker_finding_no_break_holds_no_more_than_the_longest() {
    let s = Setup::new();
    s.put("unbroken", &[b'a'; 200_000]);
    s.put("fits", b"<e>1</e>");
    s.announce("unbroken", &["unbroken"]);
    s.announce("fits", &["fits"]);
    let records = poll(&mut s.source_up_to(broken(r"</e>(\s*)"), HOUR, 1024));
    assert_eq!(raw(&records), ["<e>1</e>"]);
}

#[test]
fn an_object_streams_across_polls_under_a_byte_cap() {
    let s = Setup::new();
    let lines: Vec<String> = (0..50).map(|i| format!("line {i:03}")).collect();
    s.put("big.gz", &gzip(&[lines.join("\n").as_bytes()]));
    s.announce("m", &["big.gz"]);
    let mut source = s.source(Framing::Lines, HOUR);
    // A record over the cap still comes back, alone.
    let mut all = fake::poll(&mut source, 1000, 1, WAIT).unwrap();
    assert_eq!(all.len(), 1);
    commit(&mut source, &all);
    while all.len() < lines.len() {
        let records = fake::poll(&mut source, 1000, 20, WAIT).unwrap();
        assert!(!records.is_empty(), "the object ended early");
        assert!(records.len() <= 2, "{} records over 20 bytes", records.len());
        commit(&mut source, &records);
        all.extend(records);
    }
    assert_eq!(raw(&all), lines.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(
        all.iter()
            .enumerate()
            .all(|(i, r)| crate::harness::offset(r) == i as i64)
    );
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

#[test]
fn a_source_holds_the_record_a_batch_had_no_room_for() {
    let s = Setup::new();
    s.put("small", b"a\nbbbb\n");
    s.announce("m", &["small"]);
    let mut source = s.source(Framing::Lines, HOUR);
    assert_eq!(source.held_bytes(), Some(0));
    let first = fake::poll(&mut source, 1000, 1, WAIT).unwrap();
    assert_eq!(raw(&first), ["a"]);
    // Its fetch gives back its chunk and the rest once it has sent the object's end, and holds the record left, whose
    // payload `bbbb` is three bytes longer than the first's `a`.
    let left = (first[0].size() + 3) as u64;
    crate::harness::wait_until("the fetch to end", WAIT, || source.held_bytes() == Some(left));
    assert_eq!(raw(&poll(&mut source)), ["bbbb"]);
    assert_eq!(source.held_bytes(), Some(0));
}

#[test]
fn a_message_is_deleted_once_every_record_of_every_object_is_committed() {
    let s = Setup::new();
    s.put("a", b"1\n2\n");
    s.put("b", b"3\n4\n");
    s.announce("m", &["a", "b", "a"]);
    let mut source = s.source(Framing::Lines, HOUR);
    let batches = poll_each(&mut source, 6);
    let records: Vec<SourceRecord> = batches.iter().flat_map(|b| b.records.clone()).collect();
    let offsets = records.iter().map(crate::harness::offset);
    let mut read: Vec<(&str, i64)> = raw(&records).into_iter().zip(offsets).collect();
    read.sort_unstable();
    assert_eq!(
        read,
        [("1", 0), ("1", 0), ("2", 1), ("2", 1), ("3", 0), ("4", 1)],
        "each read of an object counts its records from its start"
    );
    // The poll after the last record sees its object end.
    assert!(poll_briefly(&mut source).is_empty());
    for batch in &batches[..5] {
        commit(&mut source, batch);
    }
    assert!(
        s.deleted().is_empty(),
        "one read of an object is not committed to its end"
    );
    commit(&mut source, &batches[5]);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

/// Each object is finished on its own: a message whose objects are done is deleted while one announced before it
/// still waits.
#[test]
fn an_object_is_finished_once_its_batches_are_done_whatever_was_read_before_it() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.put("b", b"2\n");
    s.announce("first", &["a"]);
    s.announce("second", &["b"]);
    let mut source = s.source(Framing::Lines, HOUR);
    let mut batches = poll_each(&mut source, 2);
    batches.sort_by_key(|batch| raw(batch).concat());
    let [a, b]: [Batches; 2] = batches.try_into().unwrap();
    assert_eq!((raw(&a), raw(&b)), (vec!["1"], vec!["2"]));
    assert!(poll_briefly(&mut source).is_empty());
    commit(&mut source, &b);
    assert_eq!(s.deleted_once(&mut source, 1), ["second"]);
    commit(&mut source, &a);
    assert_eq!(s.deleted_once(&mut source, 2), ["second", "first"]);
}

/// Objects are fetched side by side ahead of the one being read, so a store's round trips overlap rather than add up.
#[test]
fn objects_are_fetched_ahead_of_the_one_read() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let s = Setup::new();
    let keys: Vec<String> = (0..8).map(|i| format!("{i}")).collect();
    for key in &keys {
        s.put(key, format!("{key}\n").as_bytes());
    }
    s.announce("m", &keys.iter().map(String::as_str).collect::<Vec<_>>());
    let call = Duration::from_millis(300);
    let config = ThrottleConfig {
        wait_get_per_call: call,
        ..ThrottleConfig::default()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(s.store.clone(), config));
    let mut source = ObjectSource::new(
        Arc::new(s.queue.clone()),
        Box::new(move |_: &str| Ok(store.clone())),
        s.runtime.clone(),
        Contents::frames(Framing::Lines),
        HOUR,
        &smeltr::memory_bank::MemoryBank::new(0),
        smeltr::io::PAYLOAD_RESERVE,
    )
    .unwrap();
    let started = Instant::now();
    let mut records = Vec::new();
    while records.len() < keys.len() && started.elapsed() < WAIT {
        records.extend(fake::poll(&mut source, 1000, 1 << 20, WAIT).unwrap());
    }
    let mut read = raw(&records);
    read.sort_unstable();
    assert_eq!(read, keys);
    // Read one after another, each object's HEAD and GET take 16 calls.
    let serial = call * 2 * keys.len() as u32;
    assert!(
        started.elapsed() < serial / 2,
        "{:?} reading what takes {serial:?} serially",
        started.elapsed()
    );
}

/// A reader that never waits does not have more objects fetched for it: what a source holds stays near what one
/// object's fetch queues.
#[test]
fn a_reader_that_keeps_up_has_no_more_fetched_for_it() {
    let s = Setup::new();
    let line = format!("{}\n", "x".repeat(1023));
    let keys: Vec<String> = (0..8).map(|i| format!("{i}")).collect();
    for key in &keys {
        s.put(key, line.repeat(5 * 1024).as_bytes());
    }
    s.announce("m", &keys.iter().map(String::as_str).collect::<Vec<_>>());
    let mut source = s.source(Framing::Lines, HOUR);
    assert_eq!(fake::poll(&mut source, 1, 1 << 20, WAIT).unwrap().len(), 1);
    std::thread::sleep(FETCHED);
    let held = source.held_bytes().unwrap();
    // Each fetch queues about 4 MB and holds its 8 MB chunk: the one read and the two its first wait asked for, not
    // all eight.
    assert!(held < 48 << 20, "{held} bytes held");
}

/// Objects whose zstd windows need more than the objects fetched ahead may hold are each read once their turn comes,
/// rather than decoded ahead.
#[test]
fn objects_too_large_to_decode_ahead_are_read_in_turn() {
    use std::io::Write;
    let s = Setup::new();
    let keys: Vec<String> = (0..3).map(|i| format!("{i}.zst")).collect();
    for key in &keys {
        let mut object = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        object.window_log(27).unwrap();
        object.write_all(format!("{key}\n").as_bytes()).unwrap();
        s.put(key, &object.finish().unwrap());
    }
    s.announce("m", &keys.iter().map(String::as_str).collect::<Vec<_>>());
    let mut source = s.source(Framing::Lines, HOUR);
    let started = Instant::now();
    let mut records = Vec::new();
    while records.len() < keys.len() && started.elapsed() < WAIT {
        records.extend(fake::poll(&mut source, 1000, 1 << 20, WAIT).unwrap());
    }
    assert_eq!(raw(&records), keys);
}

/// An object of long records a reader has not taken queues a few megabytes of them, not the object.
#[test]
fn a_fetch_queues_records_up_to_a_budget_of_bytes() {
    let s = Setup::new();
    let record = format!("{}\n", "x".repeat((1 << 20) - 1));
    s.put("long", record.repeat(64).as_bytes());
    s.announce("m", &["long"]);
    let mut source = s.source(Framing::Lines, HOUR);
    assert_eq!(fake::poll(&mut source, 1, 1 << 20, WAIT).unwrap().len(), 1);
    std::thread::sleep(FETCHED);
    let held = source.held_bytes().unwrap();
    // Its 8 MB chunk, its framer, and about 4 MB of records queued.
    assert!(held < 16 << 20, "{held} bytes held");
}

#[test]
fn an_unreadable_object_leaves_its_message_on_the_queue() {
    let s = Setup::new();
    s.put("good", b"x\n");
    s.put("corrupt.gz", &[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 1, 2, 3]);
    s.announce("missing", &["good", "nowhere"]);
    s.announce("corrupt", &["corrupt.gz"]);
    s.announce("fine", &["good"]);
    s.queue.0.lock().inbox.push(Message {
        handle: "stranger".to_string(),
        objects: Err("no notification".to_string()),
    });
    s.queue.0.lock().inbox.push(Message {
        handle: "test-event".to_string(),
        objects: Ok(Vec::new()),
    });
    let visibility = Duration::from_millis(400);
    let mut source = s.source(Framing::Lines, visibility);
    let records = poll(&mut source);
    // The object named beside the missing one is read only if its records arrive before the other is found missing.
    assert!([&["x"][..], &["x", "x"]].contains(&&raw(&records)[..]));
    // The test event is finished and kept hidden until its delete answers; the unreadable are left to lapse.
    let extended = extended(&s);
    assert!(
        !extended.is_empty() && extended.iter().all(|h| h == "fine" || h == "test-event"),
        "{extended:?}"
    );
    commit(&mut source, &records);
    let mut deleted = s.deleted_once(&mut source, 2);
    deleted.sort();
    assert_eq!(deleted, ["fine", "test-event"]);
}

#[test]
fn a_message_that_names_no_object_is_recorded_and_kept_where_the_queue_keeps() {
    let s = Setup::new();
    s.queue.0.lock().keeps = true;
    s.queue.0.lock().inbox.push(Message {
        handle: "test-event".to_string(),
        objects: Ok(Vec::new()),
    });
    let mut source = s.source(Framing::Lines, HOUR);
    assert!(poll(&mut source).is_empty());
    assert_eq!(s.queue.0.lock().recorded, ["test-event"]);
    assert_eq!(source.take_finished(), 1);
    // A source deletes what is left before its drop returns.
    drop(source);
    let calls = s.queue.0.lock();
    assert!(calls.deleted.is_empty() && calls.extended.is_empty() && calls.shown.is_empty());
}

#[test]
fn a_record_over_the_longest_makes_its_object_unreadable() {
    let s = Setup::new();
    s.put("bomb.gz", &gzip(&[&[b'a'; 4096], b"\n"]));
    s.put("lines.gz", &gzip(&[b"short\n", &[b'b'; 4096]]));
    s.put("fits", &[b'c'; 1024]);
    s.announce("bomb", &["bomb.gz"]);
    s.announce("lines", &["lines.gz"]);
    s.announce("fits", &["fits"]);
    let records = poll(&mut s.source_up_to(Framing::Lines, HOUR, 1024));
    let mut read = raw(&records);
    read.sort_unstable();
    assert_eq!(read, ["c".repeat(1024), "short".to_string()]);
    s.announce("whole", &["bomb.gz"]);
    assert!(poll_briefly(&mut s.source_up_to(Framing::Object, HOUR, 1024)).is_empty());
}

/// A line's end is not part of its record, so a line of the longest fits whichever end it has.
#[test]
fn a_line_of_the_longest_fits_whatever_its_line_end() {
    let s = Setup::new();
    let mut body = [b'a'; 1024].to_vec();
    body.extend(b"\r\n");
    body.extend([b'b'; 1024]);
    body.extend(b"\n");
    s.put("crlf", &body);
    s.put("over", &[&[b'c'; 1025][..], b"\r\n"].concat());
    s.announce("crlf", &["crlf"]);
    s.announce("over", &["over"]);
    let records = poll(&mut s.source_up_to(Framing::Lines, HOUR, 1024));
    assert_eq!(raw(&records), ["a".repeat(1024), "b".repeat(1024)]);
}

#[test]
fn a_dropped_source_shows_what_it_holds_again_once_its_receive_answers() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.announce("m", &["a"]);
    let mut source = s.source(Framing::Lines, HOUR);
    assert_eq!(raw(&poll(&mut source)), ["1"]);
    s.queue.0.lock().delay = POLL * 4;
    s.announce("late", &["a"]);
    assert!(poll_briefly(&mut source).is_empty(), "the receive is still under way");
    drop(source);
    let calls = s.queue.0.lock();
    assert_eq!(calls.shown, ["late", "m"]);
    assert!(calls.extended.is_empty() && calls.deleted.is_empty());
}

#[test]
fn a_held_message_is_extended_past_half_its_time_and_while_blocked() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.announce("m", &["a"]);
    let visibility = Duration::from_secs(2);
    let mut source = s.source(Framing::Lines, visibility);
    let records = poll(&mut source);
    assert_eq!(records.len(), 1);
    source.keep_membership(POLL).unwrap();
    assert!(s.queue.0.lock().extended.is_empty(), "more than half its time is left");

    source.block().unwrap();
    s.announce("later", &["a"]);
    // Extended with no read under way: a read blocked on the store does not hold it back.
    assert_eq!(extended(&s), ["m"]);
    assert!(poll_briefly(&mut source).is_empty());
    assert_eq!(s.queue.0.lock().receives, 1, "a blocked source receives nothing");

    source.release().unwrap();
    assert_eq!(raw(&poll(&mut source)), ["1"]);
}

/// A delete runs on a thread of the source's own: commit and poll return while it waits, and the next message is
/// read meanwhile.
#[test]
fn a_slow_delete_holds_back_neither_commit_nor_poll() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.put("b", b"2\n");
    s.announce("first", &["a"]);
    let mut source = s.source(Framing::Lines, HOUR);
    let first = poll(&mut source);
    s.queue.0.lock().deletes_wait = true;
    s.announce("second", &["b"]);
    commit(&mut source, &first);
    assert_eq!(raw(&poll(&mut source)), ["2"]);
    assert!(s.deleted().is_empty(), "read while the delete waits");
    s.queue.0.lock().deletes_wait = false;
    assert_eq!(s.deleted_once(&mut source, 1), ["first"]);
}

/// A finished message is kept hidden while its delete is under way, so no one reads it again before it is gone.
#[test]
fn a_finished_message_is_extended_until_its_delete_answers() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.announce("m", &["a"]);
    let visibility = Duration::from_millis(400);
    let mut source = s.source(Framing::Lines, visibility);
    let records = poll(&mut source);
    s.queue.0.lock().deletes_wait = true;
    commit(&mut source, &records);
    s.queue.0.lock().extended.clear();
    let extended = extended(&s);
    assert!(
        !extended.is_empty() && extended.iter().all(|h| h == "m"),
        "{extended:?}"
    );
    s.queue.0.lock().deletes_wait = false;
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
}

/// A delete that fails is tried again, and a source closed meanwhile does not show a committed message again.
#[test]
fn a_failed_delete_is_tried_again_and_never_shown_again() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.announce("m", &["a"]);
    let mut source = s.source(Framing::Lines, Duration::from_millis(400));
    let records = poll(&mut source);
    s.queue.0.lock().deletes_failing = usize::MAX;
    commit(&mut source, &records);
    s.queue.0.lock().extended.clear();
    let extended = extended(&s);
    assert!(
        !extended.is_empty() && extended.iter().all(|h| h == "m"),
        "kept hidden while its delete fails"
    );
    s.queue.0.lock().deletes_failing = 0;
    assert_eq!(s.deleted_once(&mut source, 1), ["m"], "tried again on a later tend");

    s.put("b", b"2\n");
    s.announce("n", &["b"]);
    let records = poll(&mut source);
    s.queue.0.lock().deletes_failing = usize::MAX;
    commit(&mut source, &records);
    drop(source);
    let calls = s.queue.0.lock();
    assert_eq!(calls.deleted, ["m"]);
    assert!(
        calls.shown.is_empty(),
        "a committed message was shown again: {:?}",
        calls.shown
    );
}

/// Less than the first backoff after a failed delete, so no delete is tried again within it.
const WITHIN_BACKOFF: Duration = Duration::from_millis(500);

/// A delete that keeps failing is tried again only once its backoff has passed, however often the source is tended.
#[test]
fn a_failing_delete_waits_its_backoff_before_it_is_tried_again() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.announce("m", &["a"]);
    let mut source = s.source(Framing::Lines, HOUR);
    let records = poll(&mut source);
    s.queue.0.lock().deletes_failing = usize::MAX;
    commit(&mut source, &records);
    crate::harness::wait_for("the first delete", WAIT, || {
        (s.queue.0.lock().deletes > 0).then_some(())
    })
    .unwrap();
    let started = Instant::now();
    while started.elapsed() < WITHIN_BACKOFF {
        source.keep_membership(Duration::ZERO).unwrap();
        std::thread::sleep(POLL);
    }
    assert_eq!(s.queue.0.lock().deletes, 1, "not tried again within its backoff");
    s.queue.0.lock().deletes_failing = 0;
    assert_eq!(s.deleted_once(&mut source, 1), ["m"], "tried again once it passed");
}

/// A message whose delete keeps failing waits its own backoff, and a message finished later is deleted at once.
#[test]
fn a_message_whose_delete_keeps_failing_holds_back_no_other() {
    let s = Setup::new();
    s.put("a", b"1\n");
    s.put("b", b"2\n");
    s.announce("bad", &["a"]);
    s.announce("m", &["b"]);
    let mut source = s.source(Framing::Lines, HOUR);
    s.queue.0.lock().never_deleted.push("bad".to_string());
    let records = poll(&mut source);
    commit(&mut source, &records);
    assert_eq!(s.deleted_once(&mut source, 1), ["m"]);
    s.put("c", b"3\n");
    s.announce("n", &["c"]);
    let records = poll(&mut source);
    commit(&mut source, &records);
    let started = Instant::now();
    assert_eq!(s.deleted_once(&mut source, 2), ["m", "n"]);
    assert!(
        started.elapsed() < WITHIN_BACKOFF,
        "a message finished later waited out the failing one's backoff"
    );
}

/// A bucket's listing as the queue: each object is read once, and once committed is in the progress a later assigned
/// worker resumes from.
#[test]
fn a_listed_object_is_read_and_its_progress_taken_once_committed() {
    use smeltr::io::listing::{Listing, Settings};
    use smeltr::io::settings::{AfterCommit, ListStart, ReadWhen};

    let s = Setup::new();
    s.put("in/a.log", b"one\ntwo\n");
    s.put("in/b.log", b"three\n");
    s.put("out/c.log", b"elsewhere\n");
    let listing = |s: &Setup| {
        let settings = Settings {
            poll_interval: Duration::ZERO,
            start: ListStart::Everything,
            after_commit: AfterCommit::Keep,
            read_when: ReadWhen::Immediately,
            connections: 1,
        };
        Listing::new(
            s.store.clone(),
            "logs",
            "in/",
            settings,
            s.runtime.clone(),
            &smeltr::memory_bank::MemoryBank::new(1 << 30),
            &crate::harness::ledgers(),
        )
        .unwrap()
    };
    let open = |s: &Setup| {
        let store: Arc<dyn ObjectStore> = s.store.clone();
        ObjectSource::new(
            Arc::new(listing(s)),
            Box::new(move |_: &str| Ok(store.clone())),
            s.runtime.clone(),
            Contents::frames(Framing::Lines),
            HOUR,
            &smeltr::memory_bank::MemoryBank::new(0),
            smeltr::io::PAYLOAD_RESERVE,
        )
        .unwrap()
    };

    let mut source = open(&s);
    source.resume(smeltr::io::Progress::default()).unwrap();
    let mut records = Batches::default();
    for _ in 0..20 {
        records.extend(poll(&mut source));
        if records.len() >= 3 {
            break;
        }
    }
    let mut lines = raw(&records);
    lines.sort();
    assert_eq!(lines, ["one", "three", "two"]);
    assert_eq!(source.take_progress(), None, "nothing committed yet");
    commit(&mut source, &records);
    let progress = source.take_progress().unwrap();
    let mut items: Vec<&str> = progress.added.iter().map(|e| e.item.as_str()).collect();
    items.sort();
    assert_eq!(items, ["in/a.log", "in/b.log"]);
    assert!(progress.removed.is_empty());
    drop(source);

    let mut next = open(&s);
    next.resume(progress).unwrap();
    for _ in 0..3 {
        assert!(poll_briefly(&mut next).is_empty(), "the ledger holds everything listed");
    }
}

/// What the source reports as lag, once its sampler has asked: the sampler asks on a thread of its own.
fn lag(source: &mut ObjectSource) -> Vec<PartitionLag> {
    crate::harness::wait_for("the source to report lag", WAIT, || {
        Some(source.lag()).filter(|lag| !lag.is_empty())
    })
    .unwrap_or_default()
}

#[test]
fn a_queues_depth_is_its_lag_and_each_deleted_message_is_finished() {
    let s = Setup::new();
    s.queue.0.lock().depth = Some(Ok(7));
    s.put("a.log", b"one\n");
    s.announce("m1", &["a.log"]);
    let mut source = s.source(Framing::Lines, HOUR);
    assert_eq!(
        lag(&mut source),
        [PartitionLag {
            partition: TopicPartition::new(Arc::from("orders"), 0),
            lag: 7
        }]
    );
    assert!(source.lag().is_empty(), "a sample is taken once");

    let records = poll(&mut source);
    commit(&mut source, &records);
    let finished = crate::harness::wait_for("the delete to be taken", WAIT, || {
        source.keep_membership(Duration::ZERO).unwrap();
        Some(source.take_finished()).filter(|n| *n > 0)
    });
    assert_eq!(finished, Ok(1));
    assert_eq!(s.deleted(), ["m1"]);
    assert_eq!(source.take_finished(), 0, "counted once");
}

#[test]
fn a_queue_that_cannot_count_or_did_not_reports_no_lag() {
    for depth in [None, Some(Err("refused".to_string()))] {
        let s = Setup::new();
        s.queue.0.lock().depth = depth.clone();
        let mut source = s.source(Framing::Lines, HOUR);
        std::thread::sleep(POLL);
        assert!(source.lag().is_empty(), "{depth:?}");
    }
}
