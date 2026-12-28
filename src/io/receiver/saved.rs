//! What a closing receiver still has, saved to a file so that its buffers survive a restart.
//!
//! ```text
//!   close ──► every request it answered on receipt and still has ──► <id>.jsonl
//!   next open ──► file opened and deleted ──► read back into the inbox, as if sent again
//! ```
//!
//! The file is not synced: it carries memory from one runtime to the next, and a host that crashes loses it.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{ChunkRows, Cutter, Framed, cut};
use crate::io::roles_anywhere::sha256_hex;
use crate::io::values::{self, Value};
use crate::io::{RecordChunk, elastic_receiver, hec, http::percent_encode};
use crate::metrics::Metrics;
use crate::ops::webops::percent_decode;

/// The folder under a worker's state folder that its receivers save to.
const FOLDER: &str = "undelivered";

const EXTENSION: &str = ".jsonl";

/// The longest name, not counting its extension, that is not cut short. File systems allow 255 bytes.
const MOST_NAME: usize = 200;

/// One request, as its line holds it.
#[derive(Serialize, Deserialize)]
struct Line {
    remote: String,
    records: Vec<Record>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    #[serde(with = "values::base64")]
    bytes: Vec<u8>,
    /// What it is filed under, by [`hec::Filed`]'s keys.
    filed: BTreeMap<String, Value>,
}

/// One receiver's file.
pub(crate) struct Saved(PathBuf);

impl Saved {
    /// The file of receiver `source`, under the worker's state folder.
    pub(in super::super) fn new(state: &Path, source: &str) -> Saved {
        // A file system may not tell a capital from a small letter, so capitals are encoded too.
        let encoded = source.chars().map(|c| match c {
            'A'..='Z' => format!("%{:02X}", u32::from(c)),
            _ => percent_encode(&c.to_string()),
        });
        let mut name: String = encoded.collect();
        if name.len() > MOST_NAME {
            name.truncate(MOST_NAME / 2);
            name = format!("{name}-{}", sha256_hex(source.as_bytes()));
        }
        Saved(state.join(FOLDER).join(name + EXTENSION))
    }

    pub(super) fn path(&self) -> &Path {
        &self.0
    }

    /// Writes each of `requests` as a line, in place of any file already there. No request writes no file.
    pub(super) fn write(&self, requests: &[Arc<RecordChunk>]) -> std::io::Result<()> {
        if requests.is_empty() {
            return Ok(());
        }
        crate::disk::create_private_dir(self.0.parent().expect("a file in a folder"))?;
        // A file that could not be deleted when it was read is removed here. Left in place, it would block this write.
        let _ = std::fs::remove_file(&self.0);
        let mut out = BufWriter::new(crate::disk::create(&self.0)?);
        for request in requests {
            serde_json::to_writer(&mut out, &line_of(request))?;
            out.write_all(b"\n")?;
        }
        out.flush()
    }

    /// Deletes the file, and gives `take` each request it had with the bytes it uses. Skips a line that is
    /// damaged, such as one a kill cut off, and returns the error from the last damaged line.
    pub(super) fn read(&self, mut take: impl FnMut(ChunkRows, usize)) -> std::io::Result<()> {
        let file = match std::fs::File::open(&self.0) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            file => file?,
        };
        // First, so that a start that is killed for using this much memory does not repeat at the next start.
        let deleted = std::fs::remove_file(&self.0);
        let mut damaged = Ok(());
        let read = BufReader::new(file).split(b'\n').try_for_each(|line| {
            match serde_json::from_slice(&line?) {
                Ok(Line { remote, records }) => {
                    if let Some((request, bytes)) = cut(records_of(records), &remote) {
                        take(request, bytes);
                    }
                }
                Err(e) => damaged = Err(e.into()),
            }
            Ok(())
        });
        deleted.and(read).and(damaged)
    }
}

fn line_of(request: &Arc<RecordChunk>) -> Line {
    let mut rows = ChunkRows::new(request.clone());
    let mut line = Line {
        remote: String::new(),
        records: Vec::with_capacity(rows.left()),
    };
    while !rows.is_done() {
        let record = rows.take();
        // One sender sent them all.
        line.remote = record.text("__source.remote").unwrap_or_default().into_owned();
        line.records.push(Record {
            bytes: record.bytes().unwrap_or_default().to_vec(),
            filed: hec::stored(&record),
        });
    }
    line
}

fn records_of(records: Vec<Record>) -> Cutter {
    let mut filed = Vec::with_capacity(records.len());
    let framed = Framed::of(|out| {
        for record in records {
            out.push(&record.bytes);
            hec::file_under(&mut filed, hec::restored(record.filed));
        }
    });
    Cutter::Documents(elastic_receiver::Documents { framed, filed })
}

/// Deletes each file under the worker's `state` folder whose source is none of `sources`, and counts and logs its
/// records as lost.
pub(crate) fn delete_others(state: &Path, sources: &[&str], metrics: &Metrics) -> std::io::Result<()> {
    let files = match std::fs::read_dir(state.join(FOLDER)) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        files => files?,
    };
    let kept: Vec<PathBuf> = sources.iter().map(|source| Saved::new(state, source).0).collect();
    for file in files {
        let path = file?.path();
        if kept.contains(&path) {
            continue;
        }
        let source = path.file_stem().unwrap_or_default().to_string_lossy();
        let source = percent_decode(source.as_bytes(), false, true).unwrap_or_default();
        let source = String::from_utf8_lossy(&source);
        let mut records = 0;
        let read = Saved(path).read(|request, _| records += request.left() as u64);
        metrics.incr("smeltr_source_dropped_total", &[("source", &source)], records);
        tracing::error!(name: "undelivered_deleted", target: "sources", %source, dropped = records, unreadable = read.is_err(), "a receiver was removed before its undelivered records were delivered, so they are lost");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::tests::{BATCH, http_config, lines, remote, taken};
    use super::super::*;
    use super::*;

    /// A folder of the test's own.
    fn state(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-undelivered-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        crate::disk::create_private_dir(&dir).unwrap();
        dir
    }

    /// Receiver `source` under `state`, opened as each start of it is, whose bank lends it `bank` bytes.
    fn receiver(source: &str, state: &Path, bank: usize) -> Arc<Shared> {
        let mut shared = Shared::new(MemoryBank::new(bank).open(0));
        shared.saved = Some(Saved::new(state, source));
        shared.take_back();
        Arc::new(shared)
    }

    /// Offers `body`'s lines to `shared`, whose sender `waits` to hear them delivered or not.
    fn send(shared: &Shared, body: &str, waits: bool) -> Admitted {
        let charge = shared.account.growing_grant();
        let records = lines(body.as_bytes().to_vec());
        shared.admit(records, body.len(), remote(), None, waits, charge)
    }

    /// Takes up to `rows` records as batch `batch`.
    fn take(shared: &Shared, batch: BatchId, rows: usize) -> Vec<String> {
        let records = shared.take(batch, rows, usize::MAX, Duration::ZERO);
        (records.iter())
            .map(|r| String::from_utf8(r.bytes().unwrap().to_vec()).unwrap())
            .collect()
    }

    /// What the next start of receiver `r` takes back.
    fn after_restart(state: &Path) -> Vec<String> {
        take(&receiver("r", state, INBOX_BYTES), BATCH, usize::MAX)
    }

    /// What a receiver answered for and did not see delivered is what its next start hands over, whether it was
    /// queued or handed over already. What was delivered is not, and neither is what its sender sends again.
    #[test]
    fn what_was_not_delivered_survives_a_restart_once() {
        let state = state("restart");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "delivered\n", false);
        assert_eq!(take(&shared, 1, 9), ["delivered"]);
        send(&shared, "handed over\n", false);
        assert_eq!(take(&shared, 2, 9), ["handed over"]);
        shared.answer_done(&[1]);
        send(&shared, "queued\n", false);
        let _sender = send(&shared, "sent again\n", true);
        shared.save();

        assert_eq!(after_restart(&state), ["handed over", "queued"]);
        assert_eq!(after_restart(&state), [""; 0], "the file is deleted once read back");
    }

    /// A request that a batch has taken only part of is saved whole, once and in order, even when that batch is delivered.
    #[test]
    fn a_partly_taken_request_is_saved_once() {
        for delivered in [false, true] {
            let state = state(&format!("partly-{delivered}"));
            let shared = receiver("r", &state, INBOX_BYTES);
            send(&shared, "a\nb\n", false);
            send(&shared, "c\n", false);
            assert_eq!(take(&shared, 1, 1), ["a"]);
            if delivered {
                shared.answer_done(&[1]);
            }
            shared.save();
            assert_eq!(after_restart(&state), ["a", "b", "c"], "delivered: {delivered}");
        }
    }

    /// A UDP receiver saves the datagrams in its queue. One that a batch has taken is logged as lost.
    #[test]
    fn a_udp_receiver_saves_only_its_queue() {
        let state = state("udp");
        let datagrams = crate::io::settings::SocketReceiverConfig {
            transport: Transport::Udp,
            ..Default::default()
        };
        let config = ReceiverConfig {
            receiver: Receiver::Socket(datagrams),
            ..http_config(1024)
        };
        let shared = Shared::opened(&config, &MemoryBank::new(INBOX_BYTES), Saved::new(&state, "r"));
        send(&shared, "taken\n", false);
        send(&shared, "queued\n", false);
        assert_eq!(take(&shared, 1, 1), ["taken"]);
        assert!(shared.state.lock().receipts.is_empty());
        assert_eq!(shared.state.lock().uncopied(), 1);
        shared.save();
        assert_eq!(after_restart(&state), ["queued"]);
    }

    /// Nothing undelivered leaves no file.
    #[test]
    fn a_receiver_that_delivered_everything_saves_nothing() {
        let state = state("nothing");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "a\n", false);
        take(&shared, 1, 9);
        shared.answer_done(&[1]);
        shared.save();
        assert!(!state.join(FOLDER).exists());
    }

    /// Records keep who sent them, each key any receiver files a record under, and bytes that are not text.
    #[test]
    fn a_saved_record_keeps_all_it_is_filed_under() {
        let state = state("fields");
        let shared = receiver("r", &state, INBOX_BYTES);
        let mut object = Vec::new();
        crate::io::chunk::text_object(&mut object, [("pod", &b"a"[..])].into_iter());
        let filed = vec![
            ("host", b"web-1".to_vec()),
            (hec::TIME, b"-1".to_vec()),
            (hec::FIELDS, object),
            (hec::CONTENT_TYPE, b"application/json".to_vec()),
        ];
        let framed = Framed::of(|out| {
            out.push(b"\xff\0\n");
            out.push(b"");
        });
        let grant = shared.account.growing_grant();
        shared.admit(Cutter::Filed(framed, Arc::new(filed)), 8, remote(), None, false, grant);
        send(&shared, "plain\n", false);
        let shown = |shared: &Shared| -> Vec<_> {
            (shared.take(BATCH, 9, usize::MAX, Duration::ZERO).iter())
                .map(|r| {
                    let sender = r.text("__source.remote").unwrap().into_owned();
                    (sender, r.bytes().unwrap().to_vec(), hec::stored(r))
                })
                .collect()
        };
        let before = shown(&shared);
        assert_eq!((before.len(), before[0].2.len()), (3, 4), "{before:?}");
        shared.save();
        assert_eq!(shown(&receiver("r", &state, INBOX_BYTES)), before);
    }

    /// A receiver takes back more than its memory, and nothing else until there is room again, so what it saves never
    /// grows from one restart to the next.
    #[test]
    fn a_full_receiver_takes_back_everything_and_nothing_more() {
        let state = state("full");
        let shared = receiver("r", &state, INBOX_BYTES);
        let sent: Vec<String> = (0..4000).map(|n| format!("{n}-{}", "x".repeat(1000))).collect();
        for request in sent.chunks(50) {
            send(&shared, &(request.join("\n") + "\n"), false);
        }
        shared.save();

        let shared = receiver("r", &state, 1 << 20);
        assert!(!shared.ready());
        assert!(matches!(send(&shared, "more\n", false), Admitted::Busy));
        assert!(take(&shared, BATCH, usize::MAX) == sent, "every record once, in order");
        assert!(matches!(send(&shared, "more\n", false), Admitted::Now));
    }

    /// A connection waiting for a blocked source has its request in the inbox, so a stop saves it, and it ends.
    #[tokio::test]
    async fn a_stop_saves_what_a_waiting_connection_read() {
        let state = state("waiting");
        let shared = receiver("r", &state, INBOX_BYTES);
        shared.state.lock().blocked = true;
        let waiting = tokio::spawn({
            let shared = shared.clone();
            async move {
                let request = lines(b"read already\n".to_vec());
                shared.admit_waiting(request, taken(&shared, 13), remote(), false).await
            }
        });
        let started = Instant::now();
        while shared.state.lock().queued.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "it was never queued");
            tokio::task::yield_now().await;
        }
        assert!(!waiting.is_finished(), "it reads no more while the source is blocked");
        shared.stop_taking();
        assert!(matches!(waiting.await.unwrap(), Err(Closed)));
        shared.save();
        assert_eq!(after_restart(&state), ["read already"]);
    }

    /// Copies use only memory nobody else wants, so they refuse no request and are let go for one, oldest first.
    #[test]
    fn copies_give_way_to_requests() {
        let state = state("give-way");
        let shared = receiver("r", &state, 32 << 20);
        let record = |n: u64| format!("{n}{}\n", "x".repeat(1 << 20));
        let kept = |shared: &Shared| shared.state.lock().receipts.carried().count();
        for batch in 0..40 {
            assert!(
                matches!(send(&shared, &record(batch), false), Admitted::Now),
                "batch {batch}"
            );
            assert_eq!(take(&shared, batch, 9).len(), 1);
        }
        let most = kept(&shared);
        assert!((8..=31).contains(&most), "{most} kept");
        shared.answer_done(&[0]);
        assert_eq!(kept(&shared), most - 1, "a delivered request's copy is freed");

        let large = "y".repeat(12 << 20);
        assert!(
            matches!(send(&shared, &large, false), Admitted::Now),
            "copies take no room from a request"
        );
        let left = kept(&shared);
        assert!((1..most - 1).contains(&left), "{left} left");
        assert!(!shared.account.spare_wanted());
        assert_eq!(
            shared.state.lock().uncopied(),
            39 - left,
            "each record no copy is left of"
        );
        shared.save();
        let newest = (most - left..most).map(|n| record(n as u64).trim_end().to_string());
        assert!(after_restart(&state).into_iter().eq(newest.chain([large])));
    }

    /// Ids that differ only in case are two files, on a file system that ignores case too.
    #[test]
    fn ids_that_differ_in_case_have_files_of_their_own() {
        let name = |source| Saved::new("".as_ref(), source).path().to_string_lossy().to_lowercase();
        assert_ne!(name("logs"), name("Logs"));
        assert_ne!(name("a%4c"), name("aL"));
    }

    /// What was given back or given up was counted lost then, so a stop does not save it.
    #[test]
    fn what_was_counted_lost_is_not_saved() {
        let state = state("lost");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "a\nb\n", false);
        take(&shared, 1, 9);
        assert_eq!(shared.give_up(&[(1, 2)]), 2);
        shared.answer_done(&[1]);
        send(&shared, "queued\n", false);
        assert_eq!(shared.give_back(), 1);
        shared.save();
        assert!(!state.join(FOLDER).exists());
    }

    /// One destination gives a batch up while another has yet to deliver it, so a stop still saves its requests.
    #[test]
    fn a_batch_one_destination_gave_up_is_saved_for_the_others() {
        let state = state("given-up");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "a\nb\n", false);
        take(&shared, 1, 9);
        shared.give_up(&[(1, 1)]);
        shared.save();
        assert_eq!(after_restart(&state), ["a", "b"]);
    }

    /// A stop logs as lost each record in flight whose request has no copy, whichever batch has it.
    #[test]
    fn records_without_a_copy_are_counted_by_batch() {
        // Room for a request, and none for a copy, which costs more.
        let shared = receiver("r", &state("uncopied"), COPY_COST);
        let uncopied = || shared.state.lock().uncopied();
        send(&shared, "a\nb\nc\n", false);
        take(&shared, 1, 2);
        take(&shared, 2, 9);
        assert_eq!(uncopied(), 3);
        shared.answer_done(&[2]);
        assert_eq!(uncopied(), 2, "the later batch is done first");
        assert_eq!(shared.give_up(&[(1, 1)]), 1);
        assert_eq!(uncopied(), 1, "one was counted lost already");
        shared.answer_done(&[1]);

        send(&shared, "d\ne\n", false);
        take(&shared, 3, 1);
        assert_eq!(uncopied(), 0, "a request still queued has its copy");
        assert_eq!(shared.give_back(), 1);
        assert_eq!(uncopied(), 1, "given back once partly taken");
    }

    /// A source id has no length limit, but a file name does.
    #[test]
    fn a_source_with_a_long_id_is_saved() {
        let state = state("long-id");
        for source in ["日".repeat(100), "日".repeat(101)] {
            let shared = receiver(&source, &state, INBOX_BYTES);
            send(&shared, "a\n", false);
            shared.save();
            assert_eq!(take(&receiver(&source, &state, INBOX_BYTES), BATCH, 9), ["a"]);
        }
    }

    /// The file is gone before its records are taken, so if a start is killed while taking them, the next start does not
    /// try again.
    #[test]
    fn a_file_is_deleted_before_its_records_are_taken() {
        let state = state("deleted-first");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "a\n", false);
        shared.save();
        let file = Saved::new(&state, "r");
        let mut there = Vec::new();
        file.read(|_, _| there.push(file.path().exists())).unwrap();
        assert_eq!(there, [false]);
    }

    /// The file outlives the build that wrote it: a line as a release wrote it reads the same, and a key this build does
    /// not know is ignored. A damaged line costs only its own records, and the file is deleted all the same.
    #[test]
    fn a_file_an_earlier_build_wrote_is_read() {
        let state = state("earlier");
        let file = Saved::new(&state, "r");
        crate::disk::create_private_dir(&state.join(FOLDER)).unwrap();
        let line = r#"{"remote":"10.0.0.1","records":[{"bytes":"YQ==","filed":{"content-type":{"str":"application/json"},"fields":{"json":{"pod":"a"}},"host":{"str":"web-1"},"time":{"time":-1}}}]}"#;
        let later = line.replace(r#""filed":{"#, r#""filed":{"added-later":{"int":1},"#);
        std::fs::write(file.path(), format!("{later}\n{{\"remote\":\"10.\n{line}\n")).unwrap();
        let mut read = Vec::new();
        let damaged = file.read(|request, _| read.push(serde_json::to_string(&line_of(request.chunk())).unwrap()));
        assert!(damaged.is_err());
        assert_eq!(read, [line, line]);
        assert!(!file.path().exists());
    }

    /// A file that could not be deleted when it was read does not stop the next save.
    #[test]
    fn a_save_replaces_a_file_left_behind() {
        let state = state("left-behind");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, "a\n", false);
        crate::disk::create_private_dir(&state.join(FOLDER)).unwrap();
        std::fs::write(Saved::new(&state, "r").path(), "left behind").unwrap();
        shared.save();
        assert_eq!(after_restart(&state), ["a"]);
    }

    /// A receiver whose address is taken saves what it read back, for the next try to open it. A sender that connects
    /// while the file is read back does not get ahead of the requests in the file.
    #[test]
    fn a_file_is_read_back_before_the_receiver_serves() {
        const SAVED: usize = 200_000;
        let state = state("before-serving");
        let shared = receiver("r", &state, INBOX_BYTES);
        send(&shared, &"saved\n".repeat(SAVED), false);
        shared.save();
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let listen = taken.local_addr().unwrap();
        let open = || {
            let config = ReceiverConfig {
                listen,
                ..http_config(1024)
            };
            let bank = MemoryBank::new(INBOX_BYTES);
            super::super::open(&config, None, &HeldSecrets::default(), &bank, Saved::new(&state, "r"))
        };
        assert!(open().is_err());
        drop(taken);
        let sender = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(60);
            while ureq::post(format!("http://{listen}/")).send("{}").is_err() {
                assert!(Instant::now() < deadline, "the receiver never answered");
            }
        });
        let mut source = open().unwrap();
        sender.join().unwrap();
        let records = source
            .poll_batch(BATCH, usize::MAX, usize::MAX, Duration::ZERO)
            .unwrap();
        assert_eq!(records.len(), SAVED + 1);
        assert_eq!(records[SAVED].bytes().unwrap(), b"{}");
    }

    /// Only the files of receivers that are gone are deleted, and their records counted by the source they were of.
    #[test]
    fn a_removed_receivers_file_is_deleted_and_its_records_counted() {
        let state = state("removed");
        let metrics = Metrics::new();
        delete_others(&state, &["r"], &metrics).unwrap();
        for source in ["r", "Gone for good"] {
            let shared = receiver(source, &state, INBOX_BYTES);
            send(&shared, "a\nb\n", false);
            shared.save();
        }
        delete_others(&state, &["r"], &metrics).unwrap();
        let counted = metrics.snapshot();
        assert_eq!(counted.len(), 1);
        assert_eq!(counted[0].key.labels, [("source", "Gone for good".to_string())]);
        assert!(matches!(counted[0].value, crate::metrics::MetricValue::Counter(2)));
        assert_eq!(after_restart(&state), ["a", "b"]);
        assert_eq!(std::fs::read_dir(state.join(FOLDER)).unwrap().count(), 0);
    }
}
