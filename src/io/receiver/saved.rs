//! What a stopping receiver still has, saved to a file so that its buffers survive a restart.
//!
//! ```text
//!   stop ──► every record it answered for on receipt and has not seen delivered ──► <id>.jsonl
//!   next start ──► read back into the inbox, as from one more sender ──► file deleted
//! ```
//!
//! Each line is one record: each field the receiver read, its payload included, by name and as `values::Value` stores
//! a value. The file is not synced: it carries memory from one runtime to the next, and a host that crashes loses it.

use std::io::{BufRead, BufReader, BufWriter, ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::core::column::DataType;
use crate::core::variant::EncodedBuf;
use crate::io::RecordChunkBuilder;
use crate::io::chunk::SourceColumn;
use crate::io::values::Value;
use crate::plan::fields::SOURCE_BYTES;

/// The folder under a worker's state folder that its receivers save to.
const FOLDER: &str = "undelivered";

const EXTENSION: &str = ".jsonl";

/// The suffix on a file's name until the file is written whole.
const CUT_OFF: &str = ".new";

/// One record, as its line holds it.
type Line = BTreeMap<String, Value>;

/// One receiver's file.
pub(crate) struct Saved {
    path: PathBuf,
    /// How much of the file the inbox has taken. A stop before the end carries the rest over to the next file.
    taken: AtomicU64,
}

impl Saved {
    /// The file of receiver `source`, under the worker's state folder.
    pub(in super::super) fn new(state: &Path, source: &str) -> Saved {
        Saved {
            path: state.join(FOLDER).join(file_name(source)),
            taken: AtomicU64::new(0),
        }
    }

    /// Notes that the inbox took the next `bytes` of the file.
    pub(super) fn took(&self, bytes: u64) {
        self.taken.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Replaces the file with the records of `chunks`, then those of the file that were not read back.
    pub(super) fn write(&self, chunks: &[Arc<RecordChunk>]) -> std::io::Result<()> {
        let unread = match std::fs::File::open(&self.path) {
            Ok(file) => Some(file),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if chunks.is_empty() && unread.is_none() {
            return Ok(());
        }
        crate::disk::create_private_dir(self.path.parent().expect("a file in a folder"))?;
        let beside = PathBuf::from(format!("{}{CUT_OFF}", self.path.display()));
        drop(std::fs::remove_file(&beside));
        let mut out = BufWriter::new(crate::disk::create(&beside)?);
        for chunk in chunks {
            let mut rows = ChunkRows::new(chunk.clone());
            while !rows.is_done() {
                serde_json::to_writer(&mut out, &line_of(&rows.take()))?;
                out.write_all(b"\n")?;
            }
        }
        if let Some(mut unread) = unread {
            unread.seek(SeekFrom::Start(self.taken.load(Ordering::Relaxed)))?;
            std::io::copy(&mut unread, &mut out)?;
        }
        out.flush()?;
        drop(out);
        std::fs::rename(beside, &self.path)
    }

    /// The records of the next lines of `file`, as one chunk, and the bytes those lines take. `None` at its end. As much
    /// as a connection reads at once, or one record, so that the receiver's reserve has room for it.
    fn next(&self, file: &mut impl BufRead) -> std::io::Result<Option<(Arc<RecordChunk>, u64)>> {
        let (mut lines, mut bytes, mut line) = (Vec::new(), 0, Vec::new());
        while bytes < READ_STEP {
            line.clear();
            let read = file.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            bytes += read;
            lines.push(serde_json::from_slice(&line)?);
        }
        Ok((!lines.is_empty()).then(|| (Arc::new(chunk_of(&lines)), bytes as u64)))
    }
}

fn line_of(record: &SourceRecord) -> Line {
    let values = record.metas().filter_map(|(name, meta)| {
        let value = match meta {
            Meta::Null => return None,
            // A chunk holds text as UTF-8 (`Meta::Str`).
            Meta::Str(text) => Value::Str(String::from_utf8_lossy(text).into_owned()),
            Meta::Bytes(bytes) => Value::Bytes(bytes.to_vec()),
            Meta::I64(n) => Value::Int(n),
            Meta::Time(micros) => Value::Time(micros),
            Meta::Variant(value, _) => Value::Json(EncodedBuf::check(value.to_vec())),
        };
        Some((name.to_string(), value))
    });
    values.collect()
}

/// Field `name` of `line`, null where it has none.
fn meta<'l>(line: &'l Line, name: &str) -> Meta<'l> {
    match line.get(name) {
        Some(Value::Str(text)) => Meta::Str(text.as_bytes()),
        Some(Value::Bytes(bytes)) => Meta::Bytes(bytes),
        Some(Value::Int(n)) => Meta::I64(*n),
        Some(Value::Time(micros)) => Meta::Time(*micros),
        Some(Value::Json(value)) => Meta::Variant(value.get().bytes(), false),
        _ => Meta::Null,
    }
}

/// The records of `lines`, as `cut` made them.
fn chunk_of(lines: &[Line]) -> RecordChunk {
    let payloads = lines.iter().map(|line| match meta(line, SOURCE_BYTES) {
        Meta::Bytes(payload) => payload,
        _ => &[],
    });
    let mut chunk = RecordChunkBuilder::new(&[], payloads.clone().map(<[u8]>::len).sum());
    payloads.for_each(|payload| chunk.push(&[payload], &[]));
    let read = hec::columns().chain([(REMOTE, DataType::Str)]);
    read.filter(|(name, _)| lines.iter().any(|line| line.contains_key(*name)))
        .fold(chunk.into_chunk(), |chunk, (name, data_type)| {
            chunk.with_source(SourceColumn::of(
                name,
                data_type,
                lines.iter().map(|line| meta(line, name)),
            ))
        })
}

/// The name of receiver `source`'s file.
fn file_name(source: &str) -> String {
    crate::io::http::percent_encode(source) + EXTENSION
}

/// Deletes each file under the worker's state folder that none of `receivers` will read back: its source is gone.
/// Returns how many records each had, by its source.
pub(crate) fn delete_others(state: &Path, receivers: &[&str]) -> std::io::Result<Vec<(String, u64)>> {
    let files = match std::fs::read_dir(state.join(FOLDER)) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        files => files?,
    };
    let kept: Vec<String> = receivers.iter().map(|source| file_name(source)).collect();
    let mut lost = Vec::new();
    for file in files {
        let (path, name) = file.map(|f| (f.path(), f.file_name().to_string_lossy().into_owned()))?;
        let whole = name.strip_suffix(CUT_OFF).unwrap_or(&name);
        if kept.iter().any(|kept| kept == whole) {
            continue;
        }
        let mut records = 0;
        let mut lines = BufReader::new(std::fs::File::open(&path)?);
        while lines.skip_until(b'\n')? > 0 {
            records += 1;
        }
        std::fs::remove_file(&path)?;
        lost.push((whole.trim_end_matches(EXTENSION).to_string(), records));
    }
    Ok(lost)
}

/// Reads back what the receiver's last runtime saved, waiting for memory as a connection does, and deletes the file. It
/// ends early when the receiver stops, whose own save carries the rest. So does the save after a file that cannot be
/// read, which stays for a build that can.
pub(super) async fn read_back(shared: Arc<Shared>) {
    let Some(saved) = &shared.saved else { return };
    let read = async {
        let mut file = match std::fs::File::open(&saved.path) {
            Ok(file) => BufReader::new(file),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let mut held = shared.held(Arc::from("a file of undelivered records"));
        let mut records = 0;
        while let Some((chunk, bytes)) = saved.next(&mut file)? {
            records += chunk.len();
            let size = chunk.held();
            if held.hold(size).await.is_err() || shared.queue_saved(chunk, held.part(size), bytes).is_err() {
                return Ok(());
            }
        }
        // Under the lock and only while open: a stop closes the inbox, then puts a file of its own in this one's place.
        let inbox = shared.state.lock();
        if !inbox.closed {
            tracing::info!(name: "undelivered_read_back", target: "sources", records, "a receiver took back the records its last runtime had not delivered");
            std::fs::remove_file(&saved.path)?;
        }
        Ok(())
    };
    let read: std::io::Result<()> = read.await;
    if let Err(e) = read {
        tracing::error!(
            name: "undelivered_unreadable", target: "sources",
            file = %saved.path.display(),
            error = %e,
            "a receiver could not read back the records its last runtime had not delivered"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{BATCH, lines, remote, taken};
    use super::*;

    /// A folder of the test's own.
    fn state(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-undelivered-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        crate::disk::create_private_dir(&dir).unwrap();
        dir
    }

    /// Receiver `r` under `state`, as each start of it makes one, whose bank lends it `bank` bytes.
    fn receiver(state: &Path, bank: usize) -> Arc<Shared> {
        named("r", state, bank)
    }

    /// As [`receiver`], of source `source`.
    fn named(source: &str, state: &Path, bank: usize) -> Arc<Shared> {
        let mut shared = Shared::new(MemoryBank::new(bank).open(0));
        shared.saved = Some(Saved::new(state, source));
        Arc::new(shared)
    }

    /// Offers `body`'s lines to `shared`, whose sender `waits` to hear them delivered or not.
    fn send(shared: &Shared, body: &str, waits: bool) -> Admitted {
        let charge = shared.account.growing_grant();
        shared.admit(
            lines(body.as_bytes().to_vec()),
            body.len(),
            remote(),
            None,
            waits,
            charge,
        )
    }

    /// Takes up to `rows` records as batch `batch`.
    fn take(shared: &Shared, batch: BatchId, rows: usize) -> Vec<String> {
        let records = shared.take(batch, rows, usize::MAX, Duration::ZERO);
        (records.iter())
            .map(|r| String::from_utf8(r.bytes().unwrap().to_vec()).unwrap())
            .collect()
    }

    /// What the next start of receiver `r` takes back.
    async fn after_restart(state: &Path) -> Vec<String> {
        let shared = receiver(state, INBOX_BYTES);
        read_back(shared.clone()).await;
        take(&shared, BATCH, usize::MAX)
    }

    /// What a receiver answered for and did not see delivered is what its next start hands over, whether it was
    /// queued or handed over already. What was delivered is not, and neither is what its sender sends again.
    #[tokio::test]
    async fn what_was_not_delivered_survives_a_restart_once() {
        let state = state("restart");
        let shared = receiver(&state, INBOX_BYTES);
        send(&shared, "delivered\n", false);
        assert_eq!(take(&shared, 1, 9), ["delivered"]);
        send(&shared, "handed over\n", false);
        assert_eq!(take(&shared, 2, 9), ["handed over"]);
        shared.answer_done(&[1]);
        send(&shared, "queued\n", false);
        let _sender = send(&shared, "sent again\n", true);
        assert_eq!(shared.save_undelivered(), 0);

        assert_eq!(after_restart(&state).await, ["handed over", "queued"]);
        assert_eq!(
            after_restart(&state).await,
            [""; 0],
            "the file is deleted once read back"
        );
    }

    /// Nothing undelivered leaves no file.
    #[test]
    fn a_receiver_that_delivered_everything_saves_nothing() {
        let state = state("nothing");
        let shared = receiver(&state, INBOX_BYTES);
        send(&shared, "a\n", false);
        take(&shared, 1, 9);
        shared.answer_done(&[1]);
        assert_eq!(shared.save_undelivered(), 0);
        assert!(!state.join(FOLDER).exists());
    }

    /// Records keep each field any receiver reads beside them, and bytes that are not text.
    #[tokio::test]
    async fn a_saved_record_keeps_every_field_its_receiver_read() {
        let state = state("fields");
        let shared = receiver(&state, INBOX_BYTES);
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
        // Another shape in the same file, whose records have none of those fields.
        send(&shared, "plain\n", false);
        let shown = |shared: &Shared| -> Vec<Line> {
            (shared.take(BATCH, 9, usize::MAX, Duration::ZERO).iter())
                .map(line_of)
                .collect()
        };
        let before = shown(&shared);
        assert_eq!(
            before[0].len(),
            6,
            "the payload, its sender and what it is filed under: {before:?}"
        );
        assert_eq!(shared.save_undelivered(), 0);

        let shared = receiver(&state, INBOX_BYTES);
        read_back(shared.clone()).await;
        assert_eq!(shown(&shared), before);
    }

    /// A receiver blocked with a full memory reads its file back as far as it has room, and a stop then carries the
    /// rest over: each record is in the next file once.
    #[tokio::test]
    async fn a_stop_while_the_file_is_read_back_keeps_the_rest() {
        let state = state("again");
        let shared = receiver(&state, INBOX_BYTES);
        let sent: Vec<String> = (0..4000).map(|n| format!("{n}-{}", "x".repeat(1000))).collect();
        for request in sent.chunks(50) {
            send(&shared, &(request.join("\n") + "\n"), false);
        }
        assert_eq!(shared.save_undelivered(), 0);

        let shared = receiver(&state, 8 * READ_STEP);
        shared.state.lock().blocked = true;
        let reading = tokio::spawn(read_back(shared.clone()));
        let started = Instant::now();
        while shared.full.load(Ordering::Relaxed) == 0 {
            assert!(started.elapsed() < Duration::from_secs(10), "it never ran out of room");
            tokio::task::yield_now().await;
        }
        let queued = shared.state.lock().queued.len();
        assert!(queued > 0, "it read back what it had room for");
        assert_eq!(shared.save_undelivered(), 0);
        reading.await.unwrap();

        let shared = receiver(&state, INBOX_BYTES);
        read_back(shared.clone()).await;
        assert!(take(&shared, BATCH, usize::MAX) == sent, "every record once, in order");
    }

    /// A connection waiting for a blocked source has its request in the inbox, so a stop saves it, and it ends.
    #[tokio::test]
    async fn a_stop_saves_what_a_waiting_connection_read() {
        let state = state("waiting");
        let shared = receiver(&state, INBOX_BYTES);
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
        assert_eq!(shared.save_undelivered(), 0);
        assert_eq!(after_restart(&state).await, ["read already"]);
    }

    /// A receiver whose copies fill its memory with nothing left to hand over lets them go and reads on: a destination
    /// may hold what it was handed for longer than the receiver has room for. A stop then counts them lost.
    #[tokio::test]
    async fn copies_give_way_to_what_arrives() {
        let state = state("give-way");
        // Room for one such record, not two.
        let (a, b) = ("a".repeat(60_000), "b".repeat(60_000));
        let shared = receiver(&state, 100_000);
        assert!(matches!(send(&shared, &a, false), Admitted::Now));
        assert!(
            matches!(send(&shared, &b, false), Admitted::Busy),
            "the first is still queued"
        );
        assert_eq!(take(&shared, 1, 9).len(), 1);
        assert!(shared.account.held() > a.len(), "its copy holds its memory");
        assert!(matches!(send(&shared, &b, false), Admitted::Now));
        assert_eq!(shared.save_undelivered(), 1, "the first request's only record");
        assert!(after_restart(&state).await == [b]);
    }

    /// What a receiver gives back to the others is not saved: what was queued is counted when it is given back, and what
    /// was handed over when the receiver stops, if it is still not delivered.
    #[tokio::test]
    async fn what_was_given_back_is_not_saved() {
        let state = state("given-back");
        let shared = receiver(&state, INBOX_BYTES);
        for body in ["delivered\n", "handed over\n", "queued\n"] {
            send(&shared, body, false);
        }
        take(&shared, 1, 1);
        take(&shared, 2, 1);
        assert_eq!(shared.give_back(), 1, "the one still queued");
        assert_eq!(shared.account.held(), 0);
        shared.answer_done(&[1]);
        assert_eq!(shared.save_undelivered(), 1);
        assert_eq!(after_restart(&state).await, [""; 0]);
    }

    /// What no destination will take was counted lost when it was given up, so a stop neither saves nor counts it.
    #[test]
    fn what_was_given_up_is_neither_saved_nor_counted_again() {
        let state = state("given-up");
        let shared = receiver(&state, INBOX_BYTES);
        send(&shared, "a\nb\n", false);
        take(&shared, 1, 9);
        assert_eq!(shared.give_up(&[(1, 2)]), 2);
        assert_eq!(shared.save_undelivered(), 0);
        assert!(!state.join(FOLDER).exists());
    }

    /// Records that cannot be saved are counted lost.
    #[test]
    fn records_that_cannot_be_saved_are_lost() {
        let state = state("unwritable");
        std::fs::write(state.join(FOLDER), "a file where the folder goes").unwrap();
        let shared = receiver(&state, INBOX_BYTES);
        send(&shared, "a\nb\n", false);
        assert_eq!(shared.save_undelivered(), 2);
    }

    /// A file this build cannot read stays, and what arrives after it is delivered.
    #[tokio::test]
    async fn a_file_that_cannot_be_read_stays() {
        let state = state("unreadable");
        let folder = state.join(FOLDER);
        crate::disk::create_private_dir(&folder).unwrap();
        std::fs::write(folder.join("r.jsonl"), "not a record\n").unwrap();
        let shared = receiver(&state, INBOX_BYTES);
        read_back(shared.clone()).await;
        send(&shared, "a\n", false);
        assert_eq!(take(&shared, BATCH, 9), ["a"]);
        shared.answer_done(&[BATCH]);
        assert_eq!(shared.save_undelivered(), 0);
        assert_eq!(
            std::fs::read_to_string(folder.join("r.jsonl")).unwrap(),
            "not a record\n"
        );
    }

    /// The file outlives the build that wrote it: a line as a release wrote it reads the same, and a field this build
    /// does not know is ignored.
    #[test]
    fn a_line_an_earlier_build_wrote_is_read() {
        let line = r#"{"__source.bytes":{"bytes":"YQ=="},"__source.fields":{"json":{"pod":"a"}},
            "__source.host":{"str":"web-1"},"__source.later":{"int":1},"__source.remote":{"str":"10.0.0.1"},
            "__source.time":{"time":-1},"content-type":{"str":"application/json"}}"#;
        let mut line: Line = serde_json::from_str(line).unwrap();
        let read = ChunkRows::new(Arc::new(chunk_of(std::slice::from_ref(&line)))).take();
        line.remove("__source.later");
        assert_eq!(line_of(&read), line);
    }

    /// Only the files of receivers that are gone are deleted, and their records counted by the source they were of. A
    /// file cut off as it was written is its receiver's, which writes it again.
    #[test]
    fn a_removed_receivers_file_is_deleted_and_its_records_counted() {
        let state = state("removed");
        assert_eq!(delete_others(&state, &["r"]).unwrap(), [], "no receiver ever saved");
        for source in ["r", "gone"] {
            let shared = named(source, &state, INBOX_BYTES);
            send(&shared, "a\nb\n", false);
            assert_eq!(shared.save_undelivered(), 0);
        }
        let folder = state.join(FOLDER);
        std::fs::write(folder.join("r.jsonl.new"), "cut o").unwrap();
        assert_eq!(delete_others(&state, &["r"]).unwrap(), [("gone".to_string(), 2)]);
        assert!(folder.join("r.jsonl").exists());
        assert!(!folder.join("gone.jsonl").exists());
    }
}
