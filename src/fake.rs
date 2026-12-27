//! In-memory sources and destinations for tests, and a git host.
//!
//! Test-only: the crate's unit tests reach it as `crate::fake`, and `tests/harness` compiles this same file as its
//! own `fake`. The module that holds it must have `io`, `plan` and `sync` as its own items, as the crate root does and
//! `tests/harness` does by importing them from `smeltr`.

use super::io::kafka::Offsets;
use super::io::parquet::Columns;
use super::io::{
    BatchCompletion, BatchId, CommitMap, Destination, IoError, ListedColumns, OwnedRecord, Rejection, Source,
    SourceRecord, TopicPartition, Undelivered, Unsent,
};
use super::plan::config::Payload;
use super::sync::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
struct SourceState {
    pending: VecDeque<SourceRecord>,
    committed: Vec<CommitMap>,
    blocked: bool,
    /// How many further `commit` calls should fail.
    fail_commits: usize,
    /// `keep_membership` calls so far.
    membership_kept: usize,
    /// What it handed out and has not committed, kept as a Kafka source keeps it.
    offsets: Offsets,
    /// Whether transform threads fill its batches (`FakeSource::filling`).
    fills: bool,
    /// How many further `serve` calls should fail.
    fail_serves: usize,
    /// `serve` calls so far.
    serves: usize,
    /// What its fills' threads are woken with.
    wake: Option<Box<dyn Fn() + Send + Sync>>,
}

impl SourceState {
    /// Takes up to `max_rows` records, and up to `max_bytes` past the first, into batch `batch`. Nothing while blocked,
    /// as a paused Kafka consumer hands back nothing.
    fn take(&mut self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Vec<SourceRecord> {
        let mut out = Vec::new();
        if self.blocked {
            return out;
        }
        let mut bytes = 0usize;
        while out.len() < max_rows {
            let Some(r) = self.pending.front() else {
                break;
            };
            if !out.is_empty() && bytes + r.size() > max_bytes {
                break;
            }
            bytes += r.size();
            out.push(self.pending.pop_front().unwrap());
        }
        self.offsets.read(batch, &out);
        out
    }
}

/// Replays a fixed queue of records, never blocking, and records what each `commit` call committed. Commits each
/// partition in order, as a Kafka source does. `Arc`-backed so a test keeps a handle after boxing a clone into a
/// worker.
#[derive(Clone, Default)]
pub struct FakeSource(Arc<Mutex<SourceState>>);

impl FakeSource {
    pub fn new(records: impl IntoIterator<Item = SourceRecord>) -> Self {
        FakeSource(Arc::new(Mutex::new(SourceState {
            pending: records.into_iter().collect(),
            ..SourceState::default()
        })))
    }

    /// A source whose batches transform threads fill (`io::Fill`), as a Kafka source's are.
    pub fn filling(records: impl IntoIterator<Item = SourceRecord>) -> Self {
        let source = FakeSource::new(records);
        source.0.lock().fills = true;
        source
    }

    /// Make the next `n` `serve` calls fail.
    pub fn fail_serves(&self, n: usize) {
        self.0.lock().fail_serves = n;
    }

    /// How many times its reader served it.
    pub fn serves(&self) -> usize {
        self.0.lock().serves
    }

    /// What each `commit` call that committed something committed, in order: each partition's last offset.
    pub fn committed(&self) -> Vec<CommitMap> {
        self.0.lock().committed.clone()
    }

    pub fn is_blocked(&self) -> bool {
        self.0.lock().blocked
    }

    /// Move `partition` to another member of the group, as a rebalance does: what was read from it never commits.
    pub fn revoke(&self, partition: TopicPartition) {
        self.0.lock().offsets.lose(&partition);
    }

    /// How many times the reader kept this source's membership in place of polling it.
    pub fn membership_kept(&self) -> usize {
        self.0.lock().membership_kept
    }

    /// Make the next `n` `commit` calls fail.
    pub fn fail_commits(&self, n: usize) {
        self.0.lock().fail_commits = n;
    }

    /// Put records back for the next poll or fill, and wake the threads that fill it.
    pub fn requeue(&self, records: impl IntoIterator<Item = SourceRecord>) {
        let mut s = self.0.lock();
        s.pending.extend(records);
        if let Some(wake) = &s.wake {
            wake();
        }
    }
}

/// Fills a `FakeSource::filling` source's batches.
struct FakeFill(Arc<Mutex<SourceState>>);

impl super::io::Fill for FakeFill {
    fn fill(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> super::io::Filled {
        super::io::Filled {
            records: self.0.lock().take(batch, max_rows, max_bytes),
            serve: false,
        }
    }

    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>) {
        self.0.lock().wake = Some(wake);
    }
}

impl Source for FakeSource {
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        Ok(self.0.lock().take(batch, max_rows, max_bytes))
    }

    fn filler(&self) -> Option<Arc<dyn super::io::Fill>> {
        let fills = self.0.lock().fills;
        fills.then(|| Arc::new(FakeFill(Arc::clone(&self.0))) as Arc<dyn super::io::Fill>)
    }

    fn serve(&mut self) -> Result<(), IoError> {
        let mut s = self.0.lock();
        s.serves += 1;
        if s.fail_serves > 0 {
            s.fail_serves -= 1;
            return Err(IoError::transient("serve refused".to_string()));
        }
        Ok(())
    }

    fn block(&mut self) -> Result<(), IoError> {
        self.0.lock().blocked = true;
        Ok(())
    }

    fn keep_membership(&mut self, _timeout: Duration) -> Result<(), IoError> {
        self.0.lock().membership_kept += 1;
        Ok(())
    }

    fn release(&mut self) -> Result<(), IoError> {
        self.0.lock().blocked = false;
        Ok(())
    }

    fn waiting(&self) -> usize {
        self.0.lock().offsets.waiting()
    }

    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        let mut s = self.0.lock();
        let committed = s.offsets.done(done);
        if s.fail_commits > 0 {
            s.fail_commits -= 1;
            return Err(IoError::transient("commit refused".to_string()));
        }
        if !committed.is_empty() {
            s.committed.push(committed);
        }
        Ok(())
    }
}

/// What polls of a source returned, and the batches they made: commit them by `ids`.
#[derive(Debug, Default)]
pub struct Batches {
    pub ids: Vec<BatchId>,
    pub records: Vec<SourceRecord>,
}

impl Batches {
    /// Adds what a later poll returned.
    pub fn extend(&mut self, later: Batches) {
        self.ids.extend(later.ids);
        self.records.extend(later.records);
    }
}

impl std::ops::Deref for Batches {
    type Target = Vec<SourceRecord>;

    fn deref(&self) -> &Vec<SourceRecord> {
        &self.records
    }
}

impl IntoIterator for Batches {
    type Item = SourceRecord;
    type IntoIter = std::vec::IntoIter<SourceRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.into_iter()
    }
}

/// Polls `source` once, as a batch of its own. A poll that returns nothing makes no batch.
pub fn poll(source: &mut dyn Source, max_rows: usize, max_bytes: usize, timeout: Duration) -> Result<Batches, IoError> {
    let batch = super::io::next_batch_id();
    let records = source.poll_batch(batch, max_rows, max_bytes, timeout)?;
    let ids = if records.is_empty() { Vec::new() } else { vec![batch] };
    Ok(Batches { ids, records })
}

#[derive(Clone, Debug, PartialEq)]
pub struct SentRecord {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub payload: Payload,
    pub placement: Option<String>,
    pub doc_id: Option<String>,
    pub listed: Option<Arc<ListedColumns>>,
    pub kept: Vec<(Payload, Arc<[u8]>)>,
    pub columns: Option<Columns>,
}

#[derive(Default)]
struct DestinationState {
    sent: Vec<SentRecord>,
    flushes: usize,
    fail_sends: usize,
    reject: bool,
    /// Whether it rejects as too large, not as refused.
    too_large: bool,
    late_rejections: Vec<Rejection>,
    fail_acknowledgments: usize,
    /// Batches sent and not yet polled for.
    ready: Vec<BatchCompletion>,
}

/// How long [`hand_over`] waits for a destination to take a batch, and [`answered`] for its completions.
pub const ANSWER_WITHIN: Duration = Duration::from_secs(30);

/// Hands `rows` to `dest` as `batch`, preparing them each time the hand-over would wait, as the egress thread does. Errs
/// once [`ANSWER_WITHIN`] has passed. Preparing once may not be enough: at each commit, a file destination closes a
/// named table that took no rows since the last commit, and any table it could not open.
pub fn hand_over(dest: &dyn Destination, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, IoError> {
    let deadline = Instant::now() + ANSWER_WITHIN;
    loop {
        match dest.send(batch, rows) {
            Ok(refused) => return Ok(refused),
            Err(Unsent::Failed(e)) => return Err(e),
            Err(Unsent::Waits) if Instant::now() >= deadline => {
                return Err(IoError::transient("a prepared hand-over would still wait"));
            }
            Err(Unsent::Waits) => dest.prepare(rows)?,
        }
    }
}

/// The completions `dest` reports until `n` batches are answered, or the first failure it reports. Errs once
/// [`ANSWER_WITHIN`] has passed. A destination that holds batches until it commits answers them sooner once told to
/// `finish`.
pub fn answered(dest: &dyn Destination, n: usize) -> Result<Vec<BatchCompletion>, IoError> {
    let deadline = std::time::Instant::now() + ANSWER_WITHIN;
    let mut done = Vec::new();
    loop {
        done.extend(dest.poll_completions()?);
        if done.len() >= n {
            return Ok(done);
        }
        if std::time::Instant::now() >= deadline {
            return Err(IoError::transient(format!(
                "{} of {n} batches answered after {ANSWER_WITHIN:?}",
                done.len()
            )));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A destination that acknowledges out of band: a batch completes only when the test says so. `FakeDestination`
/// answers every batch at the next poll, so it cannot hold anything in flight.
#[derive(Clone, Default)]
pub struct AsyncDestination(Arc<Mutex<AsyncState>>);

#[derive(Default)]
struct AsyncState {
    dispatched: Vec<BatchId>,
    ready: Vec<BatchCompletion>,
    sent: usize,
    /// Every batch `send` took, with the rows it carried.
    units: Vec<(BatchId, Vec<Vec<u8>>)>,
    /// The same rows whole, as `egress` keeps them to hand back with a refusal.
    records: Vec<(BatchId, Vec<OwnedRecord>)>,
    fail_next_poll: Option<String>,
    fail_next_deliver: Option<String>,
    connection_error: Option<String>,
    /// How many times `held_back_until` was asked.
    asked_held_back_until: usize,
    /// The thread each batch was sent on, in order.
    threads: Vec<Option<String>>,
    /// Whether each batch is answered as it is sent ([`AsyncDestination::complete_on_send`]).
    complete_on_send: bool,
    /// Whether the next send would wait on the network ([`AsyncDestination::waits_once`]).
    waits_once: bool,
}

impl AsyncDestination {
    pub fn new() -> Self {
        AsyncDestination::default()
    }

    /// Makes its next send return [`super::io::Unsent::Waits`], as if it would wait on the network.
    pub fn waits_once(&self) {
        self.0.lock().waits_once = true;
    }

    /// Answers each batch delivered as it is sent, so its answer can come before its send returns.
    pub fn complete_on_send(&self) {
        self.0.lock().complete_on_send = true;
    }

    /// The name of the thread each batch was sent on, in order.
    pub fn threads(&self) -> Vec<Option<String>> {
        self.0.lock().threads.clone()
    }

    /// Batches handed over and not yet acknowledged.
    pub fn outstanding(&self) -> Vec<BatchId> {
        self.0.lock().dispatched.clone()
    }

    pub fn sent(&self) -> usize {
        self.0.lock().sent
    }

    /// Every batch `send` took, in order, with the row values it carried.
    pub fn units(&self) -> Vec<(BatchId, Vec<Vec<u8>>)> {
        self.0.lock().units.clone()
    }

    /// Acknowledge `batch`, in any order.
    pub fn complete(&self, batch: BatchId) {
        self.complete_with(batch, Vec::new());
    }

    /// Acknowledge `batch`, reporting records it refused.
    pub fn complete_with(&self, batch: BatchId, mut rejections: Vec<Rejection>) {
        let mut st = self.0.lock();
        st.dispatched.retain(|b| *b != batch);
        // Each refusal gets its document back from the latest unit taken under `batch`, as egress does.
        if let Some((_, rows)) = st.records.iter().rev().find(|(b, _)| *b == batch) {
            for r in &mut rejections {
                if r.record.is_none() {
                    r.record = rows.get(r.doc).cloned();
                }
            }
        }
        st.ready.push(BatchCompletion::answered(batch, rejections));
    }

    /// Answer `batch` with `rows` of it undelivered, for `why`, and `rejections` refused: the rest were delivered.
    pub fn fail_rows(&self, batch: BatchId, rows: Vec<usize>, rejections: Vec<Rejection>, why: &str) {
        let mut st = self.0.lock();
        st.dispatched.retain(|b| *b != batch);
        st.ready.push(BatchCompletion {
            batch,
            rejections,
            throttled: false,
            undelivered: Some(Undelivered {
                error: IoError::transient(why),
                rows,
            }),
        });
    }

    /// Answer `batch` as the service asking to be sent less, `wait` first, of its `rows`.
    pub fn throttle_rows(&self, batch: BatchId, rows: Vec<usize>, wait: Duration) {
        let mut st = self.0.lock();
        st.dispatched.retain(|b| *b != batch);
        st.ready.push(BatchCompletion {
            batch,
            rejections: Vec::new(),
            throttled: true,
            undelivered: Some(Undelivered {
                error: IoError::throttled("asked to be sent less", wait),
                rows,
            }),
        });
    }

    /// Every batch `send` took, in order, with the rows it carried whole.
    pub fn records(&self) -> Vec<(BatchId, Vec<OwnedRecord>)> {
        self.0.lock().records.clone()
    }

    /// Make the next `poll_completions` report a delivery failure.
    pub fn fail_next_poll(&self, msg: &str) {
        self.0.lock().fail_next_poll = Some(msg.to_string());
    }

    /// Make the next `send` fail, as a full producer queue does.
    pub fn fail_next_deliver(&self, msg: &str) {
        self.0.lock().fail_next_deliver = Some(msg.to_string());
    }

    /// What `connection_error` answers from now on, as a client that loses and regains its brokers does.
    pub fn set_connection_error(&self, error: Option<&str>) {
        self.0.lock().connection_error = error.map(str::to_string);
    }

    /// How many times egress has asked `held_back_until`, as it asks a client whose service enforces a quota.
    pub fn asked_held_back_until(&self) -> usize {
        self.0.lock().asked_held_back_until
    }

    /// Acknowledge every batch handed over and not yet acknowledged.
    pub fn acknowledge_all(&self) {
        let mut st = self.0.lock();
        let pending = std::mem::take(&mut st.dispatched);
        st.ready.extend(
            pending
                .into_iter()
                .map(|batch| BatchCompletion::answered(batch, Vec::new())),
        );
    }
}

impl Destination for AsyncDestination {
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, super::io::Unsent> {
        let mut st = self.0.lock();
        if std::mem::take(&mut st.waits_once) {
            return Err(super::io::Unsent::Waits);
        }
        st.sent += rows.len();
        if let Some(msg) = st.fail_next_deliver.take() {
            return Err(IoError::transient(msg).into());
        }
        st.threads.push(std::thread::current().name().map(str::to_string));
        st.units.push((batch, rows.iter().map(|r| r.value.clone()).collect()));
        st.records.push((batch, rows.to_vec()));
        if st.complete_on_send {
            st.ready.push(BatchCompletion::answered(batch, Vec::new()));
        } else {
            st.dispatched.push(batch);
        }
        Ok(Vec::new())
    }

    /// As a file destination does: what it holds is acknowledged without waiting for `complete`.
    fn finish(&self) {
        self.acknowledge_all();
    }

    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut st = self.0.lock();
        if let Some(msg) = st.fail_next_poll.take() {
            // What was outstanding is forgotten, as the Kafka
            // destination's tracker does on a delivery failure.
            st.dispatched.clear();
            st.ready.clear();
            return Err(IoError::transient(msg));
        }
        Ok(std::mem::take(&mut st.ready))
    }

    fn connection_error(&self) -> Option<String> {
        self.0.lock().connection_error.clone()
    }

    fn held_back_until(&self) -> Option<std::time::Instant> {
        self.0.lock().asked_held_back_until += 1;
        None
    }
}

/// Collects every row verbatim and answers each batch at the first poll after its send.
#[derive(Clone, Default)]
pub struct FakeDestination(Arc<Mutex<DestinationState>>);

impl FakeDestination {
    pub fn new() -> Self {
        FakeDestination::default()
    }

    /// Every row taken so far, in order.
    pub fn sent(&self) -> Vec<SentRecord> {
        self.0.lock().sent.clone()
    }

    pub fn flushes(&self) -> usize {
        self.0.lock().flushes
    }

    /// Make the next `n` rows handed over fail transiently. A batch with any of them fails whole.
    pub fn fail_next_sends(&self, n: usize) {
        self.0.lock().fail_sends = n;
    }

    /// A destination whose every hand-over fails.
    pub fn always_failing() -> Self {
        let d = FakeDestination::default();
        d.fail_next_sends(usize::MAX);
        d
    }

    /// Make the next `n` rows handed over be refused.
    pub fn reject_next_sends(&self, n: usize) {
        let mut st = self.0.lock();
        st.fail_sends = n;
        st.reject = true;
    }

    /// Reject the next `n` records sent as costing more alone than the destination could ever hold.
    pub fn reject_next_sends_as_too_large(&self, n: usize) {
        self.reject_next_sends(n);
        self.0.lock().too_large = true;
    }

    /// Refuse these positions of the next batch as it is acknowledged, as a batched acknowledgment does.
    pub fn reject_when_acknowledged(&self, docs: &[usize]) {
        self.0.lock().late_rejections = docs
            .iter()
            .map(|&doc| Rejection::of(&[], doc, "fake refusal"))
            .collect();
    }

    /// Make the next `n` sends take their rows and fail without acknowledging them.
    pub fn fail_next_acknowledgments(&self, n: usize) {
        self.0.lock().fail_acknowledgments = n;
    }

    /// A destination that takes records and never acknowledges them.
    pub fn stalled() -> Self {
        let d = FakeDestination::default();
        d.fail_next_acknowledgments(usize::MAX);
        d
    }
}

impl Destination for FakeDestination {
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, super::io::Unsent> {
        let mut rejections = Vec::new();
        let mut failed = None;
        {
            let mut st = self.0.lock();
            for (i, row) in rows.iter().enumerate() {
                if let Some(why) = &row.unfit {
                    rejections.push(Rejection::of(rows, i, why.as_str()));
                    continue;
                }
                if st.fail_sends > 0 {
                    st.fail_sends -= 1;
                    if st.reject && st.too_large {
                        rejections.push(Rejection::too_large(rows, i, "fake destination: record too large"));
                    } else if st.reject {
                        rejections.push(Rejection::of(rows, i, "fake destination: record refused"));
                    } else {
                        failed = Some(IoError::transient("fake destination: send failed"));
                    }
                    continue;
                }
                st.sent.push(SentRecord {
                    key: row.key.clone(),
                    value: row.value.clone(),
                    payload: row.payload.clone(),
                    placement: row.placement.clone(),
                    doc_id: row.doc_id.clone(),
                    listed: row.listed.clone(),
                    kept: row.kept.clone(),
                    columns: row.columns.clone(),
                });
            }
        }
        if let Some(e) = failed {
            return Err(e.into());
        }
        let mut st = self.0.lock();
        if st.fail_acknowledgments > 0 {
            st.fail_acknowledgments -= 1;
            return Err(IoError::transient("fake destination: stalled, never acknowledged").into());
        }
        st.flushes += 1;
        for mut r in std::mem::take(&mut st.late_rejections) {
            r.record = rows.get(r.doc).cloned();
            rejections.push(r);
        }
        st.ready.push(BatchCompletion::answered(batch, Vec::new()));
        Ok(rejections)
    }

    /// Every batch is answered at the first poll after its send.
    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        Ok(std::mem::take(&mut self.0.lock().ready))
    }
}

/// git's own `http-backend`, taking pushes, as a git host runs it: its status, headers and body.
pub fn git_http_backend(
    repo: &std::path::Path,
    path: &str,
    method: &str,
    query: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> (u16, Vec<(String, String)>, Vec<u8>) {
    use std::io::Write;
    let mut cmd = std::process::Command::new("git");
    cmd.args(["-c", "http.receivepack=true", "http-backend"])
        .env("GIT_PROJECT_ROOT", repo.parent().unwrap())
        .env("GIT_HTTP_EXPORT_ALL", "1")
        .env(
            "PATH_INFO",
            format!("/{}/{path}", repo.file_name().unwrap().to_string_lossy()),
        )
        .env("REQUEST_METHOD", method)
        .env("QUERY_STRING", query)
        .env("CONTENT_LENGTH", body.len().to_string())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped());
    if let Some(content_type) = content_type {
        cmd.env("CONTENT_TYPE", content_type);
    }
    let mut child = cmd.spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let body = body.to_vec();
    // On its own thread: the backend can fill its stdout before it has read all of stdin.
    let writer = std::thread::spawn(move || stdin.write_all(&body));
    let out = child.wait_with_output().unwrap().stdout;
    let _ = writer.join();
    let split = out.windows(4).position(|w| w == b"\r\n\r\n").map(|i| (i, i + 4));
    let (head, start) = split
        .or_else(|| out.windows(2).position(|w| w == b"\n\n").map(|i| (i, i + 2)))
        .expect("http-backend writes its headers");
    let mut status = 200;
    let mut headers = Vec::new();
    for line in String::from_utf8_lossy(&out[..head]).lines() {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        match name.trim().eq_ignore_ascii_case("status") {
            true => status = value.trim()[..3].parse().unwrap(),
            false => headers.push((name.trim().to_string(), value.trim().to_string())),
        }
    }
    (status, headers, out[start..].to_vec())
}
