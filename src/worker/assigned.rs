//! A deployment's sources as its readers open them. Each is read through a [`DeployedSource`], which opens it, and
//! tries again while it cannot be opened.
//!
//! Every worker of a group runs the same bundle, so every one of them deploys a single-worker source; the leader
//! assigns it to one of them (`HeartbeatResponse::assignments`). Its [`DeployedSource`] opens it only while assigned,
//! and resumes it from what the leader says an earlier assigned worker delivered:
//!
//! ```text
//!   supervisor                               runtime: frame thread              reader thread
//!       |--- Assignments: one, ledger file ---->| Assigned::apply                    |
//!       |                                       |   Slot::grant ---------------->| opens the source, resumes it
//!       |                                       |                                | polls, commits
//!       |<-- Report: progress ------------------|<-- outbox <--------------------| take_progress per poll and commit
//!       |--- Assignments: without it ---------->|   Slot::revoke --------------->| drops the source
//! ```
//!
//! A revoke drops the source at once, with batches still in flight. Their commits are ignored, so the worker it
//! goes to next reads them again: duplicates, never lost rows.
//!
//! Progress the leader has not taken is bounded. Past [`BACKLOG_FULL`], here or in the supervisor, assigned sources
//! read nothing new until it is back under [`BACKLOG_EASED`]; what they already read still commits and reports.

use crate::sync::{Condvar, Mutex};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::heartbeat::{
    Assignment, LedgerEntry, MAX_CURSOR, MAX_LEDGER_ENTRY, MAX_LEDGER_ITEM, SourceKey, SourceProgress,
};
use crate::io::{BatchId, GivenBack, IoError, Opener, PartitionLag, Progress, Source, SourceRecord};

/// One assignment as the supervisor hands it to its runtime: what the leader said, and where the supervisor wrote the
/// ledger it fetched for it. With no file, the source is only kept reading where it already is, never granted:
/// granted without its ledger, it would read everything again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Granted {
    pub(crate) assignment: Assignment,
    pub(crate) ledger_file: Option<std::path::PathBuf>,
}

impl Granted {
    /// Remove this assignment's ledger file, if it has one, for an assignment that will not be granted from it.
    pub(crate) fn discard_ledger(&self) {
        if let Some(file) = &self.ledger_file {
            let _ = std::fs::remove_file(file);
        }
    }
}

impl ResumePoint {
    /// Resumes `source` from here. After an error, a source opened afresh can be resumed from here again.
    fn resume(&self, source: &mut dyn Source) -> Result<(), IoError> {
        let unreadable = |e: std::io::Error| IoError::transient(format!("failed to read ledger: {e}"));
        let ledger = self
            .ledger
            .as_ref()
            .map(ledger_entries)
            .transpose()
            .map_err(unreadable)?;
        let mut entries = ledger.into_iter().flatten().peekable();
        loop {
            let part = entries.by_ref().take(RESUMED_AT_ONCE);
            source.resume(Progress {
                cursor: self.cursor.clone(),
                added: part.collect::<Result<_, _>>().map_err(unreadable)?,
                removed: Vec::new(),
            })?;
            if entries.peek().is_none() {
                return Ok(());
            }
        }
    }
}

/// The entries of `ledger`, from its first, each parsed as it is asked for.
fn ledger_entries(mut ledger: &std::fs::File) -> std::io::Result<impl Iterator<Item = std::io::Result<LedgerEntry>>> {
    std::io::Seek::rewind(&mut ledger)?;
    let entries = serde_json::Deserializer::from_reader(std::io::BufReader::new(ledger)).into_iter();
    Ok(entries.map(|entry| entry.map_err(std::io::Error::from)))
}

/// Opens the ledger `file` and reads it through, so a grant is made only from one that can be read.
fn open_ledger(file: &std::path::Path) -> std::io::Result<std::fs::File> {
    let ledger = std::fs::File::open(file)?;
    ledger_entries(&ledger)?.try_for_each(|entry| entry.map(drop))?;
    Ok(ledger)
}

/// Whether one source is assigned now, shared between the frame thread that hears it and the reader thread that acts
/// on it. Each grant and each revoke is a new generation, so a reader that missed both still sees the change.
#[derive(Default)]
struct Slot {
    grant: Mutex<Grant>,
    changed: Condvar,
}

#[derive(Default)]
struct Grant {
    generation: u64,
    assigned: bool,
    /// Where the reader resumes from, until it takes it.
    from: Option<ResumePoint>,
}

/// How many entries of a ledger one [`Source::resume`] call is given. A source then resumes in the memory these take,
/// however large its ledger is.
const RESUMED_AT_ONCE: usize = 8192;

/// Where a source resumes from: the default is the start.
#[derive(Default)]
struct ResumePoint {
    cursor: Option<String>,
    /// The ledger the supervisor fetched, one [`LedgerEntry`] per line. It has no name on the disk any more, so it is
    /// gone once this is dropped.
    ledger: Option<std::fs::File>,
}

impl Slot {
    fn grant(&self, from: ResumePoint) {
        let mut grant = self.grant.lock();
        grant.generation += 1;
        grant.assigned = true;
        grant.from = Some(from);
        self.changed.notify_all();
    }

    fn revoke(&self) {
        let mut grant = self.grant.lock();
        grant.generation += 1;
        grant.assigned = false;
        grant.from = None;
        self.changed.notify_all();
    }

    fn is_assigned(&self) -> bool {
        self.grant.lock().assigned
    }

    fn generation(&self) -> u64 {
        self.grant.lock().generation
    }
}

/// Every single-worker source this runtime deploys, by key, and the progress their commits have yielded and the
/// supervisor has not taken yet. One per runtime: the frame thread applies assignments to it, and the report takes from
/// it.
#[derive(Default)]
pub struct Assigned {
    slots: Mutex<HashMap<SourceKey, Arc<Slot>>>,
    outbox: Arc<Outbox>,
    /// The sequence number of the last assignments frame applied, so the supervisor can tell a grant that failed from
    /// one this runtime has not reached yet.
    applied: AtomicU64,
}

impl Assigned {
    /// A source of this deployment read through an assignment: `open` builds it each time it is granted.
    pub(crate) fn source(&self, key: SourceKey, open: Opener<dyn Source>) -> DeployedSource {
        let slot = self.slots.lock().entry(key.clone()).or_default().clone();
        let assignee = Assignee {
            key,
            slot,
            seen: 0,
            outbox: self.outbox.clone(),
        };
        DeployedSource::new(Some(assignee), open, None)
    }

    /// Every single-worker source deployed here, for the leader to know which workers it may assign it to.
    pub(crate) fn keys(&self) -> Vec<SourceKey> {
        let mut keys: Vec<SourceKey> = self.slots.lock().keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Every single-worker source assigned to this runtime now. A source the supervisor named and this leaves out is
    /// one whose grant failed, once [`Assigned::applied`] has reached the frame that named it.
    pub(crate) fn granted(&self) -> Vec<SourceKey> {
        let mut keys: Vec<SourceKey> = self
            .slots
            .lock()
            .iter()
            .filter(|(_, slot)| slot.is_assigned())
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort();
        keys
    }

    /// The sequence number of the last assignments frame applied.
    pub(crate) fn applied(&self) -> u64 {
        self.applied.load(Ordering::Relaxed)
    }

    /// Follow the supervisor's list, frame `seq`, which is whole: grant each source it names that is not assigned,
    /// and revoke each assigned one it leaves out. A source already assigned is left reading, whatever the list says it
    /// resumes from: the leader's copy of its progress trails what it has read.
    ///
    /// A ledger file is opened and removed. A grant comes with its ledger file; one without it, or whose file cannot
    /// be read, is not made: the source stays unassigned rather than reading everything again.
    /// The supervisor sees it missing from [`Assigned::granted`] and offers it again, with the ledger fetched afresh.
    pub(crate) fn apply(&self, seq: u64, granted: Vec<Granted>) {
        let slots = self.slots.lock();
        let named: BTreeSet<&SourceKey> = granted.iter().map(|h| &h.assignment.key).collect();
        for (key, slot) in slots.iter() {
            if slot.is_assigned() && !named.contains(key) {
                slot.revoke();
            }
        }
        for granted in &granted {
            let slot = match slots.get(&granted.assignment.key) {
                Some(slot) if !slot.is_assigned() => slot,
                _ => {
                    granted.discard_ledger();
                    continue;
                }
            };
            let Some(file) = &granted.ledger_file else {
                continue;
            };
            let ledger = open_ledger(file);
            // A ledger file is this runtime's to remove, whatever comes of the grant: nothing else reads it.
            granted.discard_ledger();
            match ledger {
                Ok(ledger) => slot.grant(ResumePoint {
                    cursor: granted.assignment.cursor.clone(),
                    ledger: Some(ledger),
                }),
                Err(e) => tracing::warn!(
                    name: "ledger_unreadable", target: "pipelines",
                    source = %granted.assignment.key.source,
                    error = %e,
                    "the ledger of a source now assigned to this worker could not be read, so the source is not read \
                     until the supervisor fetches it again"
                ),
            }
        }
        self.applied.fetch_max(seq, Ordering::Relaxed);
    }

    /// What commits have yielded, oldest first, while its JSON fits in `bytes`. See [`take_ledger`].
    pub(crate) fn take_progress(&self, bytes: usize) -> Vec<SourceProgress> {
        take_ledger(&mut self.outbox.pending.lock(), bytes)
    }

    /// Progress a report could not carry, ahead of whatever commits have yielded since.
    pub(crate) fn untake_progress(&self, unsent: Vec<SourceProgress>) {
        if unsent.is_empty() {
            return;
        }
        let mut outbox = self.outbox.pending.lock();
        let since = std::mem::take(&mut *outbox);
        *outbox = unsent;
        outbox.extend(since);
    }

    /// Whether the supervisor's own backlog for the leader is past its bound. Held sources read nothing new while
    /// it is, as while this runtime's is.
    pub(crate) fn set_upstream_backlogged(&self, backlogged: bool) {
        self.outbox.upstream.store(backlogged, Ordering::Relaxed);
    }

    /// Whether assigned sources are reading nothing new for the backlog.
    #[cfg(test)]
    pub(crate) fn paused(&self) -> bool {
        self.outbox.paused()
    }
}

/// How much progress, as [`backlog`] weighs it, may wait for the leader before assigned sources stop reading: four
/// times the bytes a beat carries. A leader briefly away, or a burst past one beat, costs nothing, and a long outage
/// holds the worker to this much memory of progress, here and in the supervisor each, rather than all it can read.
pub(crate) const BACKLOG_FULL: usize = 4 * super::report::PROGRESS_BYTES_PER_HEARTBEAT;

/// Where a full backlog has drained far enough for reading to resume: half the bound, so a backlog hovering at the
/// bound does not stop and start the read on every report.
pub(crate) const BACKLOG_EASED: usize = BACKLOG_FULL / 2;

/// How much `pending` weighs against [`BACKLOG_FULL`]: an estimate of the bytes it holds in memory, so a source that
/// yields only cursors is bounded too.
pub(crate) fn backlog(pending: &[SourceProgress]) -> usize {
    use std::mem::size_of;
    pending
        .iter()
        .map(|p| {
            let added: usize = p
                .progress
                .added
                .iter()
                .map(|a| size_of::<LedgerEntry>() + a.item.len() + a.entry.len())
                .sum();
            let removed: usize = p.progress.removed.iter().map(|r| size_of::<String>() + r.len()).sum();
            size_of::<SourceProgress>()
                + p.key.source.len()
                + p.key.place.len()
                + p.progress.cursor.as_ref().map_or(0, String::len)
                + added
                + removed
        })
        .sum()
}

/// Whether a backlog of `weight` is full, given whether it `was`: full from [`BACKLOG_FULL`], until it eases to
/// [`BACKLOG_EASED`].
pub(crate) fn backlogged(was: bool, weight: usize) -> bool {
    if was {
        weight > BACKLOG_EASED
    } else {
        weight >= BACKLOG_FULL
    }
}

/// What commits have yielded and no report has carried yet, and whether assigned sources may read more.
#[derive(Default)]
struct Outbox {
    pending: Mutex<Vec<SourceProgress>>,
    /// This outbox is past its bound, moved on each check.
    full: AtomicBool,
    /// The supervisor's backlog is past its bound, as its last frame said.
    upstream: AtomicBool,
}

impl Outbox {
    fn paused(&self) -> bool {
        let weight = backlog(&self.pending.lock());
        let was = self.full.load(Ordering::Relaxed);
        let now = backlogged(was, weight);
        // Said once per change, by whichever reader saw it first.
        if now != was
            && self
                .full
                .compare_exchange(was, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            if now {
                tracing::warn!(
                    name: "progress_backlogged", target: "pipelines",
                    weight,
                    "more progress is waiting for the supervisor than this runtime keeps, so assigned sources read \
                     nothing new until it drains"
                );
            } else {
                tracing::info!(
                    name: "progress_drained", target: "pipelines",
                    weight,
                    "the progress waiting for the supervisor has drained, so assigned sources read again"
                );
            }
        }
        now || self.upstream.load(Ordering::Relaxed)
    }
}

/// Takes from the front of `pending` while its JSON fits in `bytes`, counting a fixed allowance for each progress's
/// field names and punctuation. A progress that does not fit whole is split, and its cursor rides the remainder,
/// since a cursor says everything before it was delivered. The first entry is always taken, whatever it weighs, so
/// nothing in `pending` can hold back what is behind it.
pub(crate) fn take_ledger(pending: &mut Vec<SourceProgress>, bytes: usize) -> Vec<SourceProgress> {
    let mut bytes_left = bytes;
    let mut whole = 0;
    let mut part = None;
    for p in pending.iter() {
        let taken_any = whole > 0;
        let head = head_len(p);
        if head > bytes_left && taken_any {
            break;
        }
        bytes_left = bytes_left.saturating_sub(head);
        let mut fits = |weight: usize, first: bool| {
            if weight > bytes_left && !first {
                return false;
            }
            bytes_left = bytes_left.saturating_sub(weight);
            true
        };
        let removed = p
            .progress
            .removed
            .iter()
            .enumerate()
            .take_while(|(i, r)| fits(json_len(r) + 1, !taken_any && *i == 0))
            .count();
        let added = if removed == p.progress.removed.len() {
            p.progress
                .added
                .iter()
                .enumerate()
                .take_while(|(i, a)| fits(json_len(a) + 1, !taken_any && removed == 0 && *i == 0))
                .count()
        } else {
            0
        };
        if removed == p.progress.removed.len() && added == p.progress.added.len() {
            whole += 1;
            continue;
        }
        part = Some((removed, added));
        break;
    }
    let mut taken: Vec<SourceProgress> = pending.drain(..whole).collect();
    if let Some((removed, added)) = part.filter(|&(r, a)| r + a > 0)
        && let Some(next) = pending.first_mut()
    {
        taken.push(SourceProgress {
            key: next.key.clone(),
            progress: Progress {
                cursor: None,
                removed: next.progress.removed.drain(..removed).collect(),
                added: next.progress.added.drain(..added).collect(),
            },
        });
    }
    taken
}

/// What one progress costs on the wire beyond its key, its cursor and its entries: field names and punctuation.
const PROGRESS_FRAMING: usize = 64;

/// Returns the bytes `p` takes on the wire before its entries: its key, its cursor and [`PROGRESS_FRAMING`].
fn head_len(p: &SourceProgress) -> usize {
    json_len(&p.key) + p.progress.cursor.as_ref().map_or(0, json_len) + PROGRESS_FRAMING
}

fn json_len(value: &impl serde::Serialize) -> usize {
    serde_json::to_vec(value).map_or(0, |v| v.len())
}

/// `progress` without what is over the limits the leader keeps a ledger to, which it would refuse anyway. Dropped
/// here so no report carries more than those limits allow: what is dropped is read again by the next assigned worker,
/// duplicates and never lost rows.
fn admitted(key: &SourceKey, mut progress: Progress) -> Progress {
    let (cursor_refused, refused) = progress.admit();
    if cursor_refused {
        tracing::warn!(
            name: "progress_refused", target: "pipelines",
            source = %key.source,
            "a cursor longer than {MAX_CURSOR} bytes was refused, so the source resumes from the one before it"
        );
    }
    if refused > 0 {
        tracing::warn!(
            name: "progress_refused", target: "pipelines",
            source = %key.source,
            refused,
            "ledger entries over {MAX_LEDGER_ITEM} bytes of item or {MAX_LEDGER_ENTRY} of entry were refused, so \
             their items are read again by the next assigned worker"
        );
    }
    progress
}

/// A deployment's source, opened by its reader. While it cannot be opened, each poll tries again and returns the error,
/// so the rest of the deployment runs without it. A single-worker source is read only while its [`Assignee`] says it is
/// assigned: unassigned, a poll waits out its timeout and returns nothing, and a commit is ignored.
pub(crate) struct DeployedSource {
    /// `None` for a source every worker reads.
    assignee: Option<Assignee>,
    open: Opener<dyn Source>,
    inner: Option<Box<dyn Source>>,
    /// Where to resume from once opened. `None` when it is open or not assigned.
    resume_from: Option<ResumePoint>,
    blocked: bool,
}

/// This worker's side of one single-worker source's assignment.
struct Assignee {
    key: SourceKey,
    slot: Arc<Slot>,
    /// The slot's generation this has acted on.
    seen: u64,
    outbox: Arc<Outbox>,
}

impl DeployedSource {
    /// A source every worker reads.
    pub(crate) fn unassigned(open: Opener<dyn Source>) -> DeployedSource {
        DeployedSource::new(None, open, Some(ResumePoint::default()))
    }

    fn new(assignee: Option<Assignee>, open: Opener<dyn Source>, resume_from: Option<ResumePoint>) -> DeployedSource {
        DeployedSource {
            assignee,
            open,
            inner: None,
            resume_from,
            blocked: false,
        }
    }

    /// Act on a grant or revoke the slot has had since the last call.
    fn follow(&mut self) {
        let Some(assignee) = &mut self.assignee else {
            return;
        };
        let mut grant = assignee.slot.grant.lock();
        if grant.generation == assignee.seen {
            return;
        }
        assignee.seen = grant.generation;
        self.resume_from = grant.from.take();
        drop(grant);
        // Its batches still in flight never commit: the source a regrant opens did not read them, so it knows none of
        // their ids.
        self.inner = None;
    }

    /// Opens the source when it is due to be read and is not open. Answers whether it opened it.
    fn open_due(&mut self) -> Result<bool, IoError> {
        let Some(from) = &self.resume_from else {
            return Ok(false);
        };
        let mut source = (self.open)()?;
        from.resume(source.as_mut())?;
        if self.blocked {
            source.block()?;
        }
        self.resume_from = None;
        self.inner = Some(source);
        Ok(true)
    }

    /// Acts on what the open source answered to being asked for its memory or to read again. One to open again is closed
    /// here, with its batches in flight never committing. The next poll opens it from its transport's progress. A
    /// single-worker source gives up its assignment instead, and the supervisor grants it again with the progress the
    /// leader holds.
    fn given_back(&mut self, answer: GivenBack) -> GivenBack {
        if answer != GivenBack::Reopen {
            return answer;
        }
        self.hand_over_progress();
        self.inner = None;
        match &self.assignee {
            // One revoked or granted since is `follow`'s to act on.
            Some(assignee) if assignee.slot.generation() == assignee.seen => assignee.slot.revoke(),
            Some(_) => {}
            None => self.resume_from = Some(ResumePoint::default()),
        }
        GivenBack::Lost(0)
    }

    /// Moves what the open source has delivered since it was last asked into the outbox for the leader.
    fn hand_over_progress(&mut self) {
        let progress = self.inner.as_mut().and_then(|s| s.take_progress());
        let (Some(assignee), Some(progress)) = (&self.assignee, progress) else {
            return;
        };
        let progress = admitted(&assignee.key, progress);
        assignee.outbox.pending.lock().push(SourceProgress {
            key: assignee.key.clone(),
            progress,
        });
    }
}

impl Source for DeployedSource {
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        self.follow();
        // A source opened just now is read from the next poll: its reader first asks for its filler and sets its
        // headers.
        if self.open_due()? {
            return Ok(Vec::new());
        }
        let paused = self.assignee.as_ref().is_some_and(|a| a.outbox.paused());
        let Some(inner) = self.inner.as_mut().filter(|_| !paused) else {
            // Unassigned, or assigned with the backlog full: read nothing, waking for a grant or a revoke rather than
            // sleeping through it. What was read already still commits.
            if let Some(a) = &self.assignee {
                let grant = a.slot.grant.lock();
                let _ = (a.slot.changed).wait_timeout_while(grant, timeout, |g| g.generation == a.seen);
            }
            return Ok(Vec::new());
        };
        let records = inner.poll_batch(batch, max_rows, max_bytes, timeout);
        if records.as_ref().is_err_and(IoError::is_replaced) {
            self.inner = None;
            self.resume_from = Some(ResumePoint::default());
        }
        let records = records?;
        // A poll can make progress with nothing to commit: a listing's first, which marks where a start from new
        // begins, must reach the leader before a failover can lose it.
        self.hand_over_progress();
        Ok(records)
    }

    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        // Read from a source since dropped: whichever worker it is assigned to now reads these again.
        if (self.assignee.as_ref()).is_some_and(|a| a.slot.generation() != a.seen) {
            return Ok(());
        }
        let Some(inner) = self.inner.as_mut() else {
            return Ok(());
        };
        inner.commit(done)?;
        self.hand_over_progress();
        Ok(())
    }

    fn block(&mut self) -> Result<(), IoError> {
        self.blocked = true;
        self.inner.as_mut().map_or(Ok(()), |s| s.block())
    }

    fn held(&mut self, max_rows: usize) -> Vec<SourceRecord> {
        (self.inner.as_mut()).map_or_else(Vec::new, |s| s.held(max_rows))
    }

    fn release(&mut self) -> Result<(), IoError> {
        self.blocked = false;
        self.inner.as_mut().map_or(Ok(()), |s| s.release())
    }

    fn stop_taking(&mut self) -> bool {
        // With the backlog full, no poll reads the source, so it hands nothing over.
        let paused = self.assignee.as_ref().is_some_and(|a| a.outbox.paused());
        !paused && self.inner.as_mut().is_some_and(|s| s.stop_taking())
    }

    fn wanted(&self, down: bool) -> bool {
        self.inner.as_ref().is_some_and(|s| s.wanted(down))
    }

    fn give_back(&mut self) -> Result<GivenBack, IoError> {
        let answer = self.inner.as_mut().map(|s| s.give_back()).transpose()?;
        Ok(self.given_back(answer.unwrap_or(GivenBack::Lost(0))))
    }

    fn read_again(&mut self, given_up: &[(BatchId, u64)]) -> Result<GivenBack, IoError> {
        let answer = self.inner.as_mut().map(|s| s.read_again(given_up)).transpose()?;
        Ok(self.given_back(answer.unwrap_or(GivenBack::Lost(0))))
    }

    fn take_dropped(&mut self) -> u64 {
        self.inner.as_mut().map_or(0, |s| s.take_dropped())
    }

    fn take_full(&mut self) -> u64 {
        self.inner.as_mut().map_or(0, |s| s.take_full())
    }

    fn take_refused(&mut self) -> Vec<(&'static str, u64)> {
        self.inner.as_mut().map_or_else(Vec::new, |s| s.take_refused())
    }

    fn counts_messages(&self) -> bool {
        self.inner.as_ref().is_some_and(|s| s.counts_messages())
    }

    fn waiting(&self) -> usize {
        self.inner.as_ref().map_or(0, |s| s.waiting())
    }

    /// 0 while a single-worker source is not open, so the bytes it held before its assignment was revoked are not still
    /// reported.
    fn held_bytes(&self) -> Option<u64> {
        let held = self.inner.as_ref().and_then(|s| s.held_bytes());
        held.or(self.assignee.as_ref().map(|_| 0))
    }

    fn take_finished(&mut self) -> u64 {
        self.inner.as_mut().map_or(0, |s| s.take_finished())
    }

    fn keep_headers(&mut self, keep: bool) {
        if let Some(s) = self.inner.as_mut() {
            s.keep_headers(keep);
        }
    }

    fn keep_membership(&mut self, timeout: Duration) -> Result<(), IoError> {
        self.inner.as_mut().map_or(Ok(()), |s| s.keep_membership(timeout))
    }

    fn assigned_partitions(&self) -> Vec<(String, i32)> {
        self.inner.as_ref().map(|s| s.assigned_partitions()).unwrap_or_default()
    }

    fn lag(&mut self) -> Vec<PartitionLag> {
        self.inner.as_mut().map(|s| s.lag()).unwrap_or_default()
    }

    fn connection_error(&self) -> Option<String> {
        self.inner.as_ref().and_then(|s| s.connection_error())
    }

    fn filler(&self) -> Option<Arc<dyn crate::io::Fill>> {
        self.inner.as_ref().and_then(|s| s.filler())
    }

    fn serve(&mut self) -> Result<(), IoError> {
        self.inner.as_mut().map_or(Ok(()), |s| s.serve())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::FakeSource;
    use crate::worker::tests::progress_weighing;

    /// A fake that yields progress on commit and records where it was resumed from. Each open is a new one, as a
    /// real source would be, sharing what it was resumed from with the test.
    #[derive(Clone, Default)]
    struct Ledgered {
        records: FakeSource,
        resumed: Arc<Mutex<Vec<Progress>>>,
    }

    impl Source for Ledgered {
        fn poll_batch(
            &mut self,
            batch: BatchId,
            rows: usize,
            bytes: usize,
            timeout: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            self.records.poll_batch(batch, rows, bytes, timeout)
        }

        fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
            self.records.commit(done)
        }

        fn take_progress(&mut self) -> Option<Progress> {
            let committed = self.records.committed();
            let last = committed.last()?;
            let (_, offset) = last.iter().next()?;
            Some(Progress {
                cursor: Some(offset.to_string()),
                added: vec![LedgerEntry {
                    item: format!("item-{offset}"),
                    entry: "read".to_string(),
                }],
                removed: vec![],
            })
        }

        fn resume(&mut self, from: Progress) -> Result<(), IoError> {
            self.resumed.lock().push(from);
            Ok(())
        }

        fn block(&mut self) -> Result<(), IoError> {
            self.records.block()
        }

        fn held_bytes(&self) -> Option<u64> {
            Some(3)
        }

        fn stop_taking(&mut self) -> bool {
            true
        }
    }

    fn record(offset: i64) -> SourceRecord {
        SourceRecord::of_topic(format!("r{offset}").into_bytes(), "listing", 0, offset)
    }

    fn key() -> SourceKey {
        SourceKey {
            source: "bucket".to_string(),
            place: "s3://logs/a/".to_string(),
        }
    }

    /// A grant from `cursor` with an empty ledger file of its own, which the grant removes once read.
    fn assignment(cursor: Option<&str>) -> Granted {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let file = std::env::temp_dir().join(format!(
            "smeltr-assigned-empty-{}-{}.ndjson",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&file, "").unwrap();
        Granted {
            assignment: Assignment {
                key: key(),
                cursor: cursor.map(str::to_string),
            },
            ledger_file: Some(file),
        }
    }

    /// An assigned source over `fake`, and how many times it has been opened.
    fn assigned_source(assigned: &Assigned, fake: &Ledgered) -> (DeployedSource, Arc<Mutex<usize>>) {
        let opened = Arc::new(Mutex::new(0));
        let source = assigned.source(key(), {
            let (fake, opened) = (fake.clone(), opened.clone());
            Box::new(move || {
                *opened.lock() += 1;
                Ok(Box::new(fake.clone()) as Box<dyn Source>)
            })
        });
        (source, opened)
    }

    /// The batch id each poll in these tests is handed, so a test can commit what it polled.
    const BATCH: BatchId = 1;

    fn poll(source: &mut DeployedSource) -> Vec<i64> {
        poll_as(source, BATCH)
    }

    /// What a poll reads, after the poll that opens the source when one is due.
    fn poll_as(source: &mut DeployedSource, batch: BatchId) -> Vec<i64> {
        if source.inner.is_none() {
            let opening = source.poll_batch(batch, 10, 1 << 20, Duration::ZERO).expect("a poll");
            assert!(opening.is_empty(), "the poll that opens a source reads nothing");
        }
        source
            .poll_batch(batch, 10, 1 << 20, Duration::from_millis(5))
            .expect("a poll")
            .iter()
            .map(|r| r.int("__source.offset").unwrap())
            .collect()
    }

    #[test]
    fn progress_made_by_a_poll_reaches_the_outbox_without_a_commit() {
        /// A source whose first poll makes progress and reads nothing, as a listing's first does.
        struct Marks(bool);
        impl Source for Marks {
            fn poll_batch(
                &mut self,
                _batch: BatchId,
                _: usize,
                _: usize,
                _: Duration,
            ) -> Result<Vec<SourceRecord>, IoError> {
                Ok(Vec::new())
            }
            fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
                Ok(())
            }
            fn take_progress(&mut self) -> Option<Progress> {
                std::mem::take(&mut self.0).then(|| Progress {
                    cursor: Some("listed".to_string()),
                    ..Progress::default()
                })
            }
        }
        let assigned = Assigned::default();
        let mut source = assigned.source(key(), Box::new(|| Ok(Box::new(Marks(true)) as Box<dyn Source>)));
        assigned.apply(1, vec![assignment(None)]);

        assert!(poll(&mut source).is_empty());
        let sent = assigned.take_progress(usize::MAX);
        assert_eq!(
            sent.iter().map(|p| p.progress.cursor.as_deref()).collect::<Vec<_>>(),
            [Some("listed")],
            "a poll's progress waited for a commit"
        );
    }

    #[test]
    fn a_source_not_assigned_reads_nothing_and_commits_nothing() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut source, opened) = assigned_source(&assigned, &fake);

        assert!(poll(&mut source).is_empty(), "an unassigned source was read");
        source.commit(&[BATCH]).expect("an ignored commit");
        assert_eq!(*opened.lock(), 0, "an unassigned source was opened");
        assert!(fake.records.committed().is_empty());
        assert_eq!(
            assigned.keys(),
            vec![key()],
            "a deployed source was not offered for assignment"
        );
    }

    #[test]
    fn a_grant_opens_the_source_and_resumes_it_from_the_grant() {
        let dir = std::env::temp_dir().join(format!("smeltr-assigned-grant-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("ledger.ndjson");
        std::fs::write(
            &file,
            "{\"item\":\"a.log\",\"entry\":\"v1\"}\n{\"item\":\"b.log\",\"entry\":\"v2\"}\n",
        )
        .unwrap();

        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1), record(2)]),
            ..Default::default()
        };
        let (mut source, opened) = assigned_source(&assigned, &fake);
        let mut grant = assignment(Some("c7"));
        let _ = std::fs::remove_file(grant.ledger_file.replace(file.clone()).unwrap());
        assigned.apply(1, vec![grant]);

        assert_eq!(poll(&mut source), vec![1, 2]);
        assert_eq!(*opened.lock(), 1);
        let resumed = fake.resumed.lock().clone();
        assert_eq!(resumed.len(), 1, "{resumed:?}");
        assert_eq!(resumed[0].cursor.as_deref(), Some("c7"));
        let items: Vec<&str> = resumed[0].added.iter().map(|e| e.item.as_str()).collect();
        assert_eq!(items, ["a.log", "b.log"], "the ledger was not what it resumed from");
        assert!(!file.exists(), "a ledger file read was left behind");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_assigned_source_reports_what_its_source_holds_once_open() {
        let assigned = Assigned::default();
        let (mut source, _) = assigned_source(&assigned, &Ledgered::default());
        assert_eq!(source.held_bytes(), Some(0));
        assigned.apply(1, vec![assignment(None)]);
        poll(&mut source);
        assert_eq!(source.held_bytes(), Some(3));
    }

    #[test]
    fn progress_a_commit_yields_reaches_the_outbox() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut source, _) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(None)]);
        assert_eq!(poll(&mut source), vec![1]);

        source.commit(&[BATCH]).expect("a commit");
        let sent = assigned.take_progress(usize::MAX);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0].key, key());
        assert_eq!(sent[0].progress.cursor.as_deref(), Some("1"));
        assert!(
            assigned.take_progress(usize::MAX).is_empty(),
            "progress was offered twice"
        );
    }

    /// A revoke drops the source with a batch in flight. That batch never commits: whichever worker the source is
    /// assigned to now reads it again.
    #[test]
    fn a_revoke_stops_the_read_and_ignores_what_was_in_flight() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1), record(2)]),
            ..Default::default()
        };
        let (mut source, _) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(None)]);
        assert_eq!(poll(&mut source), vec![1, 2]);

        assigned.apply(1, vec![]);
        source.commit(&[BATCH]).expect("an ignored commit");
        assert!(
            fake.records.committed().is_empty(),
            "a batch read before the revoke committed"
        );
        fake.records.requeue([record(3)]);
        assert!(poll(&mut source).is_empty(), "a revoked source was still read");
        assert!(assigned.take_progress(usize::MAX).is_empty());
    }

    /// Held again, the source is opened afresh from the new grant.
    #[test]
    fn a_regrant_reopens_from_the_new_grant() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut source, opened) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(Some("first"))]);
        assert_eq!(poll(&mut source), vec![1]);

        assigned.apply(1, vec![]);
        assigned.apply(1, vec![assignment(Some("second"))]);
        fake.records.requeue([record(2)]);
        assert!(
            poll(&mut source).is_empty(),
            "the poll that opens a source reads nothing"
        );
        assert_eq!(poll_as(&mut source, 2), vec![2]);
        assert_eq!(*opened.lock(), 2);
        let cursors: Vec<Option<String>> = fake.resumed.lock().iter().map(|p| p.cursor.clone()).collect();
        assert_eq!(cursors, [Some("first".to_string()), Some("second".to_string())]);
    }

    /// What the source reads was replaced, so it is opened again with no progress.
    #[test]
    fn a_source_whose_table_was_replaced_is_opened_as_a_new_one() {
        struct Replaced;
        impl Source for Replaced {
            fn poll_batch(
                &mut self,
                _: BatchId,
                _: usize,
                _: usize,
                _: Duration,
            ) -> Result<Vec<SourceRecord>, IoError> {
                Err(IoError::replaced("another table"))
            }
            fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
                Ok(())
            }
        }
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut first, next) = (true, fake.clone());
        let mut source = assigned.source(
            key(),
            Box::new(move || {
                Ok(match std::mem::take(&mut first) {
                    true => Box::new(Replaced) as Box<dyn Source>,
                    false => Box::new(next.clone()),
                })
            }),
        );
        assigned.apply(1, vec![assignment(Some("old"))]);
        let opening = source.poll_batch(BATCH, 10, 1 << 20, Duration::ZERO);
        assert!(opening.is_ok_and(|records| records.is_empty()));
        let polled = source.poll_batch(BATCH, 10, 1 << 20, Duration::from_millis(5));
        assert!(polled.is_err_and(|e| e.is_replaced()));
        assert_eq!(poll(&mut source), vec![1]);
        assert_eq!(*fake.resumed.lock(), [Progress::default()]);
    }

    /// A source already assigned keeps reading when the list names it again: the leader's copy of its progress trails
    /// what it has read, and reopening there would read it again.
    #[test]
    fn an_assignment_named_again_is_left_reading() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut source, opened) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(Some("first"))]);
        assert_eq!(poll(&mut source), vec![1]);
        assigned.apply(1, vec![assignment(Some("later"))]);
        fake.records.requeue([record(2)]);
        assert_eq!(poll(&mut source), vec![2]);
        assert_eq!(*opened.lock(), 1, "an assignment named again was reopened");
    }

    fn progress(added: usize, removed: usize, cursor: Option<&str>) -> SourceProgress {
        SourceProgress {
            key: key(),
            progress: Progress {
                cursor: cursor.map(str::to_string),
                added: (0..added)
                    .map(|i| LedgerEntry {
                        item: format!("a{i}"),
                        entry: String::new(),
                    })
                    .collect(),
                removed: (0..removed).map(|i| format!("r{i}")).collect(),
            },
        }
    }

    /// Oldest first up to the cap. A progress straddling it is split, its cursor left with the rest, which is the
    /// part that completes it.
    #[test]
    fn taking_the_ledger_stops_at_the_cap_and_splits_what_straddles_it() {
        let mut pending = vec![
            progress(2, 0, Some("c1")),
            progress(3, 2, Some("c2")),
            progress(1, 0, None),
        ];
        // Bytes for the first progress whole and three entries of the second.
        let added = json_len(&pending[0].progress.added[0]) + 1;
        let removed = json_len(&pending[1].progress.removed[0]) + 1;
        let bytes = head_len(&pending[0]) + 2 * added + head_len(&pending[1]) + 2 * removed + added;
        let taken = take_ledger(&mut pending, bytes);
        assert_eq!(taken.len(), 2, "{taken:?}");
        assert_eq!(taken[0], progress(2, 0, Some("c1")));
        assert_eq!(taken[1].progress.removed, ["r0", "r1"]);
        assert_eq!(taken[1].progress.added.len(), 1);
        assert_eq!(taken[1].progress.cursor, None, "a cursor went ahead of what it covers");

        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].progress.added.len(), 2);
        assert!(pending[0].progress.removed.is_empty());
        assert_eq!(pending[0].progress.cursor.as_deref(), Some("c2"));

        // However small the cap, a cursor alone still goes.
        let mut cursors = vec![progress(0, 0, Some("c3"))];
        assert_eq!(take_ledger(&mut cursors, 0).len(), 1);
    }

    /// However small the cap, the first entry goes, so nothing in the queue can hold back what is behind it.
    #[test]
    fn taking_the_ledger_stops_at_its_bytes_and_always_takes_one_entry() {
        let big = |n: usize| SourceProgress {
            key: key(),
            progress: Progress {
                cursor: Some("c".to_string()),
                added: (0..n)
                    .map(|i| LedgerEntry {
                        item: format!("{i:0>1000}"),
                        entry: "e".repeat(200),
                    })
                    .collect(),
                removed: vec![],
            },
        };
        let mut pending = vec![big(10)];
        let taken = take_ledger(&mut pending, 5_000);
        let carried: usize = taken.iter().map(|p| p.progress.added.len()).sum();
        assert!((1..10).contains(&carried), "{carried} entries of about 1.2 KB fit 5 KB");
        assert!(json_len(&taken) <= 5_000 + 1_300, "{} bytes", json_len(&taken));
        assert_eq!(pending[0].progress.added.len(), 10 - carried);

        let mut pending = vec![big(2)];
        let taken = take_ledger(&mut pending, 1);
        assert_eq!(taken.iter().map(|p| p.progress.added.len()).sum::<usize>(), 1);
    }

    /// Only bytes bind: short keys go as many at once as their bytes allow.
    #[test]
    fn taking_the_ledger_takes_as_many_short_entries_as_fit_its_bytes() {
        let mut pending = vec![progress(20_000, 0, Some("c"))];
        let taken = take_ledger(&mut pending, 4 * 1024 * 1024);
        assert_eq!(taken, vec![progress(20_000, 0, Some("c"))]);
        assert!(pending.is_empty());
    }

    /// What is over the leader's limits never leaves this runtime: a report stays inside its frame, and the
    /// leader would refuse it anyway.
    #[test]
    fn progress_over_the_ledger_limits_is_dropped_before_it_is_reported() {
        let mut progress = progress(0, 0, Some(&"c".repeat(MAX_CURSOR + 1))).progress;
        progress.added = vec![
            LedgerEntry {
                item: "fits".to_string(),
                entry: "e".repeat(MAX_LEDGER_ENTRY),
            },
            LedgerEntry {
                item: "i".repeat(MAX_LEDGER_ITEM + 1),
                entry: String::new(),
            },
            LedgerEntry {
                item: "long".to_string(),
                entry: "e".repeat(MAX_LEDGER_ENTRY + 1),
            },
        ];
        progress.removed = vec!["gone".to_string(), "r".repeat(MAX_LEDGER_ITEM + 1)];
        let kept = admitted(&key(), progress);
        assert_eq!(kept.cursor, None);
        let items: Vec<&str> = kept.added.iter().map(|e| e.item.as_str()).collect();
        assert_eq!(items, ["fits"]);
        assert_eq!(kept.removed, ["gone"]);
    }

    /// A grant is made only with its ledger. Without one, or with one that cannot be read, the source stays
    /// unassigned, and the runtime says so once it has applied the frame, for the supervisor to offer it again.
    #[test]
    fn a_grant_without_its_ledger_is_not_made() {
        let assigned = Assigned::default();
        let fake = Ledgered::default();
        let (mut source, opened) = assigned_source(&assigned, &fake);
        let with_ledger = |file: Option<std::path::PathBuf>| Granted {
            assignment: Assignment {
                key: key(),
                cursor: None,
            },
            ledger_file: file,
        };

        assigned.apply(4, vec![with_ledger(None)]);
        assert_eq!(assigned.applied(), 4);
        assert!(
            assigned.granted().is_empty(),
            "a source whose ledger was not handed over was granted"
        );

        assigned.apply(
            5,
            vec![with_ledger(Some(std::path::PathBuf::from(
                "/nonexistent/ledger.ndjson",
            )))],
        );
        assert_eq!(assigned.applied(), 5);
        assert!(
            assigned.granted().is_empty(),
            "a source whose ledger could not be read was granted"
        );
        assert!(poll(&mut source).is_empty());
        assert_eq!(*opened.lock(), 0);

        assigned.apply(6, vec![assignment(None)]);
        assert_eq!(assigned.granted(), vec![key()]);
    }

    /// Every ledger file a frame hands over is removed, whether or not it grants anything: one for a source this
    /// runtime does not deploy, and one for a source already assigned to it, included.
    #[test]
    fn a_ledger_file_is_removed_whatever_the_grant_comes_to() {
        let assigned = Assigned::default();
        let fake = Ledgered::default();
        let (_source, _) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(None)]);

        let again = assignment(Some("again"));
        let mut elsewhere = assignment(None);
        elsewhere.assignment.key.source = "not-deployed".to_string();
        let files: Vec<std::path::PathBuf> = [&again, &elsewhere]
            .iter()
            .filter_map(|h| h.ledger_file.clone())
            .collect();
        assigned.apply(2, vec![again, elsewhere]);
        for file in files {
            assert!(!file.exists(), "{} was left behind", file.display());
        }
    }

    /// A line that is not an entry refuses the grant.
    #[test]
    fn a_ledger_with_a_bad_line_is_refused_whole() {
        let assigned = Assigned::default();
        let (_source, _) = assigned_source(&assigned, &Ledgered::default());
        let granted = assignment(None);
        let bad = granted.ledger_file.clone().unwrap();
        std::fs::write(&bad, "{\"item\":\"a\",\"entry\":\"e\"}\nnot an entry\n").unwrap();
        assigned.apply(1, vec![granted]);
        assert!(assigned.granted().is_empty(), "a ledger with a bad line was granted");
        assert!(!bad.exists(), "a refused ledger was left behind");
    }

    /// A large ledger resumes its source in parts, each entry once and in order, and a source that could not be opened or
    /// resumed starts again from the first.
    #[test]
    fn a_large_ledger_is_resumed_in_parts_and_from_its_start_again() {
        /// Fails the second `resume` call it gets, partway through the ledger.
        struct Fails(Ledgered);
        impl Source for Fails {
            fn poll_batch(
                &mut self,
                _: BatchId,
                _: usize,
                _: usize,
                _: Duration,
            ) -> Result<Vec<SourceRecord>, IoError> {
                Ok(Vec::new())
            }
            fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
                Ok(())
            }
            fn resume(&mut self, from: Progress) -> Result<(), IoError> {
                self.0.resume(from)?;
                match self.0.resumed.lock().len() {
                    2 => Err(IoError::transient("the disk is full")),
                    _ => Ok(()),
                }
            }
        }
        let assigned = Assigned::default();
        let fake = Ledgered::default();
        let opened = fake.clone();
        let mut source = assigned.source(key(), Box::new(move || Ok(Box::new(Fails(opened.clone())))));
        let granted = assignment(Some("c7"));
        let names: Vec<String> = (0..2 * RESUMED_AT_ONCE + 1).map(|i| format!("i{i}")).collect();
        let lines: String = names
            .iter()
            .map(|i| format!("{{\"item\":\"{i}\",\"entry\":\"e\"}}\n"))
            .collect();
        std::fs::write(granted.ledger_file.as_ref().unwrap(), lines).unwrap();
        assigned.apply(1, vec![granted]);

        assert!(source.poll_batch(BATCH, 10, 1 << 20, Duration::ZERO).is_err());
        assert!(source.poll_batch(BATCH, 10, 1 << 20, Duration::ZERO).is_ok());
        let resumed = fake.resumed.lock();
        let parts: Vec<usize> = resumed.iter().map(|p| p.added.len()).collect();
        assert_eq!(
            parts,
            [RESUMED_AT_ONCE, RESUMED_AT_ONCE, RESUMED_AT_ONCE, RESUMED_AT_ONCE, 1]
        );
        assert!(resumed.iter().all(|p| p.cursor.as_deref() == Some("c7")));
        let items: Vec<&str> = resumed[2..]
            .iter()
            .flat_map(|p| &p.added)
            .map(|e| e.item.as_str())
            .collect();
        assert_eq!(items, names);
    }

    /// Past the bound, assigned sources read nothing new while what they read still commits and reports; they read
    /// again only once the backlog has eased to the lower mark, and while the supervisor says its own is full.
    #[test]
    fn a_full_backlog_stops_the_read_until_it_eases() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1)]),
            ..Default::default()
        };
        let (mut source, _) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(None)]);
        assert_eq!(poll(&mut source), vec![1]);

        // Two progresses, one entry each: the first below the lower mark, the rest above it.
        let first = progress_weighing("a", BACKLOG_FULL - BACKLOG_EASED - 10);
        assigned.untake_progress(vec![first, progress_weighing("a", BACKLOG_EASED + 10)]);
        fake.records.requeue([record(2)]);
        assert!(poll(&mut source).is_empty(), "a full backlog still read");
        assert!(assigned.paused());
        source.commit(&[BATCH]).expect("a commit");
        assert_eq!(fake.records.committed().len(), 1, "a full backlog stopped a commit");

        assert!(!source.stop_taking(), "a stop waits for a source no poll reads");

        // Taken down to between the marks: still paused, so a backlog at the bound does not flap.
        assert_eq!(assigned.take_progress(1).len(), 1);
        assert!(poll(&mut source).is_empty(), "the read resumed above the lower mark");
        let _ = assigned.take_progress(usize::MAX);
        assert_eq!(poll(&mut source), vec![2], "an eased backlog did not resume the read");

        assigned.set_upstream_backlogged(true);
        fake.records.requeue([record(3)]);
        assert!(
            poll(&mut source).is_empty(),
            "the supervisor's full backlog did not stop the read"
        );
        assigned.set_upstream_backlogged(false);
        assert_eq!(poll(&mut source), vec![3]);
    }

    #[test]
    fn a_backlog_is_full_from_the_bound_until_it_eases() {
        assert!(!backlogged(false, BACKLOG_FULL - 1));
        assert!(backlogged(false, BACKLOG_FULL));
        assert!(backlogged(true, BACKLOG_EASED + 1));
        assert!(!backlogged(true, BACKLOG_EASED));
        let cursors = vec![
            SourceProgress {
                key: key(),
                progress: Progress::default(),
            };
            3
        ];
        assert!(
            backlog(&cursors[..1]) > 0,
            "progress that is only a cursor weighed nothing"
        );
        assert_eq!(backlog(&cursors), 3 * backlog(&cursors[..1]));
    }

    /// A single-worker source that gives back its memory gives up its assignment, hands over what it had delivered,
    /// and reads again from the next grant. It stays blocked across it.
    #[test]
    fn an_assigned_source_reads_again_from_its_next_grant() {
        let assigned = Assigned::default();
        let fake = Ledgered {
            records: FakeSource::new([record(1), record(2)]),
            ..Default::default()
        };
        let (mut source, opened) = assigned_source(&assigned, &fake);
        assigned.apply(1, vec![assignment(None)]);
        assert_eq!(poll(&mut source), vec![1, 2]);
        source.block().unwrap();

        assert_eq!(source.read_again(&[(BATCH, 2)]).unwrap(), GivenBack::Lost(0));
        assert!(
            assigned.granted().is_empty(),
            "the supervisor sees it is to be granted again"
        );
        source.commit(&[BATCH]).unwrap();
        assert!(fake.records.committed().is_empty(), "what was given up never commits");
        assert_eq!(
            source.give_back().unwrap(),
            GivenBack::Lost(0),
            "closed, it holds nothing"
        );

        assigned.apply(2, vec![assignment(Some("again"))]);
        assert!(source.poll_batch(2, 10, 1 << 20, Duration::ZERO).unwrap().is_empty());
        assert_eq!(*opened.lock(), 2);
        assert_eq!(fake.resumed.lock().last().unwrap().cursor.as_deref(), Some("again"));
        assert!(fake.records.is_blocked());
    }

    /// A source every worker reads is opened again at the next poll.
    #[test]
    fn an_unassigned_source_that_gives_back_is_opened_again() {
        let (opened, fake) = (Arc::new(Mutex::new(0)), FakeSource::new([record(1)]));
        let mut source = DeployedSource::unassigned({
            let (opened, fake) = (opened.clone(), fake.clone());
            Box::new(move || {
                *opened.lock() += 1;
                Ok(Box::new(fake.clone()) as Box<dyn Source>)
            })
        });
        assert_eq!(poll(&mut source), vec![1]);
        assert_eq!(source.give_back().unwrap(), GivenBack::Lost(0));
        fake.requeue([record(1)]);
        assert_eq!(poll(&mut source), vec![1]);
        assert_eq!(*opened.lock(), 2);
    }
}
