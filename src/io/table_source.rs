//! A [`Queue`] over a table's log: each data file a commit adds is a message of its own, and an
//! [`ObjectSource`](crate::io::object_source::ObjectSource) reads its rows. The table's format says what each read of
//! its log finds ([`TableLog`]).
//!
//! ```mermaid
//! flowchart LR
//!   start[the start position] --> whole[every file of the table at one version]
//!   start --> commit
//!   whole --> commit[the files the next commit adds]
//!   commit --> commit
//!   whole & commit --> offer[receive: one file per message]
//!   offer -->|every row of the file committed| ledger[the file joins the ledger]
//!   ledger -->|every file of the read committed| cursor[the cursor moves to the next read,<br/>and the ledger drops the files]
//! ```
//!
//! The rules:
//!
//! 1. A read is the whole table at one version, or one commit. Reads are made in the log's order, and the files of
//!    several may be in flight at once.
//! 2. The cursor names the oldest read that is not finished. The ledger names each file committed since, of that read
//!    or a later one. Both go to the leader as [`Progress`], so the worker that holds the source next reads only the
//!    files this one did not commit. The cursor also names the table's id: when another table has taken its place, the
//!    source reads that one as a new source does.
//! 3. A read of many files is taken [`FILES_AT_ONCE`] files at a time. The log is read again for the rest, less those
//!    in the ledger.
//! 4. A file handed out and not committed in time has lapsed. Before it is handed out again, the table's store is asked
//!    whether it still holds it. While the store does not answer, the lapse is not counted. A file the store no longer
//!    holds stops the source. A file that lapsed [`MAX_LAPSES`] times is unreadable: it counts as read, and a log line
//!    says so.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::path::Path;

use crate::core::column::DataType;
use crate::io::ledger::{Generation, Ledger, Unkept};
use crate::io::object_source::{
    Contents, MAX_LAPSES, Message, ObjectRef, ObjectSource, Queue, TableFile, Unread, queue_lag,
};
use crate::io::objects::{self, Objects};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{TableSourceConfig, Tls};
use crate::io::sql_source::Described;
use crate::io::{IoError, PAYLOAD_RESERVE, PartitionLag, Progress, Source};
use crate::memory_bank::MemoryBank;
use crate::plan::fields::SourceMeta;
use crate::sync::{Condvar, Mutex, MutexGuard};

/// The most files of one read held at once (rule 3).
const FILES_AT_ONCE: usize = 10_000;

/// What a table source always has of the sources' bank to read the table's log and the deletes of the files being
/// read. It borrows what a large log needs past it.
pub(crate) const RESERVE: usize = 16 * 1024 * 1024;

/// How long one call to a table's store, or to its catalog, may take.
pub(crate) const STALL_AFTER: Duration = Duration::from_secs(60);

/// How long a file is hidden once handed out, extended while its rows are in flight.
const VISIBILITY: Duration = Duration::from_secs(300);

/// What one read of a table's log is of (rule 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Read {
    /// Every row the table holds at this version.
    Table(i64),
    /// The rows this version's commit added.
    Commit(i64),
}

impl Read {
    pub(crate) fn version(self) -> i64 {
        match self {
            Read::Table(version) | Read::Commit(version) => version,
        }
    }
}

/// How far a source has read its table (rule 2). As JSON it is the source's cursor.
#[derive(serde::Serialize, serde::Deserialize)]
struct Cursor {
    #[serde(flatten)]
    next: Read,
    /// The id of the table that `next` is a read of.
    id: String,
}

/// A table's log, as its format reads it.
pub(crate) trait TableLog: Send + Sync {
    /// A data file, and what its format needs to read it.
    type File: Clone + Send;

    /// The table's id as it is now, which no other table has.
    fn id(&self) -> Result<String, String>;

    /// Whether the table's id was `id` at `version`, for a format whose tables can take a new one.
    fn had_id(&self, id: &str, version: i64) -> Result<bool, String>;

    /// What the source reads first when it has no progress. None when its start position is a time no commit has
    /// reached yet.
    fn start(&self) -> Result<Option<Read>, String>;

    /// Calls `each` with every file of `read` that has rows to send, and with the path that names the file in the
    /// table. Answers the table's id, with false when the log does not have the commit yet. Err when the log no longer
    /// has what `read` needs.
    fn files(&self, read: Read, each: &mut dyn FnMut(&str, Self::File)) -> Result<(String, bool), String>;

    /// How the table reads `file`.
    fn open(&self, file: &Self::File) -> Result<TableFile, String>;

    /// The first file the table's store no longer holds, of those `file` is read from. `None` when it holds
    /// them all.
    fn gone(&self, file: &Self::File) -> Result<Option<String>, String>;

    /// How many commits of version `from` or later the log holds.
    fn commits_from(&self, from: i64) -> Result<usize, String>;
}

/// A table a source reads, of one table format.
pub(crate) trait SourceTable: TableLog + Sized + 'static {
    /// Where the format's tables are found.
    type At: Clone;
    /// What the format's records carry before the source declares its fields.
    const META: SourceMeta;

    /// Opens the table `config` names, its memory held of `sources`.
    fn connect(
        config: &TableSourceConfig<Self::At>,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        sources: &Arc<MemoryBank>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Self, IoError>;

    /// The table as its author named it.
    fn name(&self) -> String;

    /// The store its files are in.
    fn objects(&self) -> &Objects;

    /// The table's columns as they are now, each suggested as the type that holds its values.
    fn describe(&self) -> Result<Vec<Described>, String>;

    /// Reads `fields` of the table's rows, each from the column of its name.
    fn reading(self, fields: Arc<[(String, DataType)]>) -> Self;
}

/// Opens the table `config` names as a live source, its clients speaking `tls`, its memory held of `sources` and its
/// ledger kept in `ledgers`.
pub(crate) fn open<T: SourceTable>(
    config: &TableSourceConfig<T::At>,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    sources: &Arc<MemoryBank>,
    ledgers: &std::path::Path,
) -> Result<Box<dyn Source>, IoError> {
    let table = T::connect(config, tls, secrets, sources, objects::runtime()?)?;
    Ok(Box::new(source(table, config.poll_interval, sources, ledgers)?))
}

/// The source that reads `table`, looking for a new commit every `poll_interval`.
pub(crate) fn source<T: SourceTable>(
    table: T,
    poll_interval: Duration,
    sources: &Arc<MemoryBank>,
    ledgers: &std::path::Path,
) -> Result<ObjectSource, IoError> {
    let objects = table.objects().clone();
    let name = table.name();
    let queue = Arc::new(TableQueue::new(&name, table, poll_interval, sources, ledgers));
    let files = queue.clone();
    ObjectSource::new(
        queue,
        Box::new(move |_| Ok(objects.store.clone())),
        objects.runtime,
        Contents::table(Arc::new(move |object| files.file(object))),
        VISIBILITY,
        sources,
        PAYLOAD_RESERVE,
    )
}

/// The first of `paths` that `objects` does not hold. `None` when it holds them all.
pub(crate) fn missing(objects: &Objects, paths: &[Path]) -> Result<Option<String>, String> {
    for path in paths {
        if objects.head(path)?.is_none() {
            return Ok(Some(path.to_string()));
        }
    }
    Ok(None)
}

/// The generation the ledger keeps a file of the read of `version` at.
fn generation(version: i64) -> Generation {
    Generation::at(u64::try_from(version).expect("a table's versions count up from 0"))
}

/// The version of the read that found the file `name` names, and its path in the table: `name` is the two with a `/`
/// between, in the ledger and as a message's handle.
fn file_of(name: &str) -> (i64, &str) {
    let (version, path) = name.split_once('/').unwrap_or_default();
    (version.parse().unwrap_or_default(), path)
}

/// See the module doc.
pub(crate) struct TableQueue<L: TableLog> {
    /// The table as its author named it.
    name: String,
    log: L,
    poll_interval: Duration,
    state: Mutex<State<L::File>>,
    /// Taken only by a receive and [`Queue::resume`], after `state`.
    ledger: Mutex<Ledger>,
    /// Wakes a waiting receive when a read's last file is committed, or the source closes.
    changed: Condvar,
}

struct State<F> {
    /// The next read, or None before the start is known.
    next: Option<Read>,
    /// The reads begun and not finished, by version.
    open: BTreeMap<i64, Open>,
    /// Each by its name ([`file_of`]).
    found: VecDeque<(String, F)>,
    /// Sorted by name, so lapsed files are offered again in the same order every run, and a fuzzer's failing seed
    /// replays exactly.
    in_flight: BTreeMap<String, InFlight<F>>,
    /// The table's id as of the last read, or before that as of the first look at the table. Empty before both.
    id: String,
    /// The files committed since the last receive, which puts them into the ledger.
    read: Unkept,
    /// When the log was last found to have no next commit.
    ended: Option<Instant>,
    /// The reads finished since the last [`Queue::take_finished`].
    finished: u64,
    stopping: bool,
}

/// A read begun and not finished.
struct Open {
    read: Read,
    /// Its files found and not yet committed.
    left: usize,
    /// The log holds more of its files than were taken (rule 3).
    more: bool,
}

/// A file handed out and not yet committed.
struct InFlight<F> {
    file: F,
    /// When it is offered again unless extended.
    until: Instant,
    /// How many times it was handed out before and lapsed.
    lapses: u32,
}

impl<F> State<F> {
    /// Counts the file `name` names as read.
    fn commit(&mut self, name: &str) {
        if let Some(open) = self.open.get_mut(&file_of(name).0) {
            open.left -= 1;
        }
        self.read.keep(name.to_string(), String::new());
        self.finish();
    }

    /// Moves the cursor to `read`.
    fn begin(&mut self, read: Read) {
        let id = self.id.clone();
        self.read.cursor = Some(serde_json::to_string(&Cursor { next: read, id }).expect("a cursor serializes"));
    }

    /// Moves the cursor past each of the oldest reads that is finished, and forgets its files (rule 2).
    fn finish(&mut self) {
        let mut finished = None;
        while let Some(oldest) = self.open.first_entry()
            && oldest.get().left == 0
            && !oldest.get().more
        {
            finished = Some(oldest.remove().read.version());
            self.finished += 1;
        }
        let Some(version) = finished else { return };
        self.begin(Read::Commit(version + 1));
        self.read.forget(|name| file_of(name).0 <= version);
        self.read.draining = Some(generation(version + 1));
    }
}

impl<L: TableLog> TableQueue<L> {
    /// Reads `log`, the log of the table `name`, looking for a new commit every `poll_interval`, its ledger kept in
    /// `ledgers` and its reserve held of `sources`.
    pub(crate) fn new(
        name: &str,
        log: L,
        poll_interval: Duration,
        sources: &Arc<MemoryBank>,
        ledgers: &std::path::Path,
    ) -> TableQueue<L> {
        TableQueue {
            name: name.to_string(),
            log,
            poll_interval,
            state: Mutex::new(State {
                next: None,
                open: BTreeMap::new(),
                found: VecDeque::new(),
                in_flight: BTreeMap::new(),
                id: String::new(),
                read: Unkept::default(),
                ended: None,
                finished: 0,
                stopping: false,
            }),
            ledger: Mutex::new(Ledger::new(ledgers, sources)),
            changed: Condvar::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State<L::File>> {
        // Each field is whole at every point the lock is released.
        self.state.lock()
    }

    fn failed(&self, why: &str) -> IoError {
        IoError::transient(format!("table {}: {why}", self.name))
    }

    /// Whether the table with id `id`, from which `next` was to be read, has been replaced.
    fn replaced(&self, id: &str, next: Read) -> Result<bool, String> {
        let done = match next {
            Read::Table(version) => version,
            Read::Commit(version) => version - 1,
        };
        Ok(self.log.id()? != id && !self.log.had_id(id, done)?)
    }

    /// Why the source cannot read on: `why`, or that the table was replaced, in which case the source opens it as a new
    /// source does.
    fn stuck(&self, why: &str) -> IoError {
        let (id, next) = {
            let state = self.state();
            (state.id.clone(), state.next)
        };
        let replaced = match next {
            Some(next) => self.replaced(&id, next),
            None => self.log.id().map(|now| !id.is_empty() && now != id),
        };
        match replaced {
            Ok(true) => IoError::replaced(format!(
                "table {}: another table replaced it, so the source starts again on the new one",
                self.name
            )),
            _ => self.failed(why),
        }
    }

    /// How the table reads the file `object`, of a message this queue handed out, names.
    pub(crate) fn file(&self, object: &ObjectRef) -> Result<TableFile, String> {
        let handle = format!("{}/{}", object.version.as_deref().unwrap_or_default(), object.key);
        let file = (self.state().in_flight.get(&handle)).map(|f| f.file.clone());
        self.log.open(&file.ok_or("its message lapsed")?)
    }

    /// Up to `max` files, each in flight for `visibility` from now: those that lapsed, then those found and not yet
    /// offered. Asks the table's store for a lapsed file before offering it again (rule 4). Err when the store does not
    /// answer, or no longer holds the file: its rows may be in a file that replaced it, whose commit sends none of
    /// them, so the source goes no further.
    fn offer(&self, max: usize, visibility: Duration) -> Result<Vec<Message>, String> {
        let asked_at = Instant::now();
        let lapsed: Vec<(String, L::File)> = (self.state().in_flight.iter())
            .filter(|(_, f)| f.until <= asked_at)
            .take(max)
            .map(|(name, f)| (name.clone(), f.file.clone()))
            .collect();
        for (name, file) in &lapsed {
            if let Some(deleted) = self.log.gone(file)? {
                let (version, _) = file_of(name);
                return Err(format!(
                    "the file {deleted} of version {version} was deleted before this source read it"
                ));
            }
        }
        // The store is asked for every file before any lapse is counted, so an error costs no file a try.
        let now = Instant::now();
        let mut offered = Vec::new();
        let mut state = self.state();
        for (name, _) in lapsed {
            // A file committed or extended meanwhile has not lapsed.
            let Some(f) = (state.in_flight.get_mut(&name)).filter(|f| f.until <= asked_at) else {
                continue;
            };
            f.lapses += 1;
            if f.lapses < MAX_LAPSES {
                f.until = now + visibility;
                offered.push(self.message(&name));
                continue;
            }
            let (version, path) = file_of(&name);
            tracing::warn!(
                name: "table_file_unreadable", target: "sources",
                table = %self.name,
                version,
                "could not read the data file {path} in {MAX_LAPSES} tries; skipping its rows"
            );
            state.in_flight.remove(&name);
            state.commit(&name);
        }
        while offered.len() < max
            && let Some((name, file)) = state.found.pop_front()
        {
            offered.push(self.message(&name));
            let handed_out = InFlight {
                file,
                until: now + visibility,
                lapses: 0,
            };
            state.in_flight.insert(name, handed_out);
        }
        Ok(offered)
    }

    fn message(&self, name: &str) -> Message {
        let (version, path) = file_of(name);
        Message {
            handle: name.to_string(),
            objects: Ok(vec![ObjectRef {
                bucket: self.name.clone(),
                key: path.to_string(),
                // A path may be of two reads at once.
                version: Some(version.to_string()),
            }]),
        }
    }

    /// Makes the next read of the log: the rest of a read that had more files than it took, else the read after the
    /// last. Answers false when there is nothing to read yet.
    fn pull(&self) -> Result<bool, String> {
        self.settle()?;
        let rest = |open: &Open| open.more.then_some((open.read, open.left));
        let state = self.state();
        let (read, waiting) = match (state.open.values().next_back().and_then(rest), state.next) {
            (Some((_, 1..)), _) => return Ok(false),
            // The files committed since `settle` must be in the ledger before the log is read for the rest.
            (Some(_), _) if !state.read.to_keep.is_empty() => return Ok(true),
            (Some((read, 0)), _) | (None, Some(read)) => (Some(read), state.ended),
            (None, None) => (None, state.ended),
        };
        if waiting.is_some_and(|at| at.elapsed() < self.poll_interval) {
            return Ok(false);
        }
        drop(state);
        if read.is_none() && self.state().id.is_empty() {
            let id = self.log.id()?;
            self.state().id = id;
        }
        let Some(read) = read.map_or_else(|| self.log.start(), |read| Ok(Some(read)))? else {
            self.state().ended = Some(Instant::now());
            return Ok(false);
        };
        let version = read.version();
        let (mut files, mut more, mut unread) = (Vec::new(), false, None);
        let (id, there) = {
            let ledger = self.ledger.lock();
            self.log.files(read, &mut |path, file| {
                let name = format!("{version}/{path}");
                match ledger.holds(&name, "") {
                    Ok(true) => {}
                    Ok(false) if files.len() == FILES_AT_ONCE => more = true,
                    Ok(false) => files.push((name, file)),
                    Err(why) => unread = Some(why),
                }
            })?
        };
        if let Some(why) = unread {
            return Err(why);
        }
        let before = self.state().id.clone();
        if !before.is_empty() && before != id && self.replaced(&before, read)? {
            return Err("another table replaced it".to_string());
        }
        let mut state = self.state();
        state.id = id;
        if state.next.is_none() {
            // The start is fixed from here on, whichever worker holds the source.
            state.begin(read);
        }
        state.next = Some(Read::Commit(version + 1));
        if !there {
            state.next = Some(read);
            state.ended = Some(Instant::now());
            return Ok(false);
        }
        state.ended = None;
        let left = files.len();
        state.open.insert(version, Open { read, left, more });
        state.found.extend(files);
        state.finish();
        Ok(true)
    }

    /// Puts what was committed since the last receive into the ledger, and takes a batch of the files of finished reads
    /// out of it. On Err a later receive tries again.
    fn settle(&self) -> Result<(), String> {
        let to_keep = std::mem::take(&mut self.state().read.to_keep);
        let entries = to_keep.iter().map(|(name, entry)| (name.as_str(), entry.as_str()));
        let kept = (self.ledger.lock()).keep(entries, |name| generation(file_of(name).0));
        let mut state = self.state();
        if kept.is_err() {
            state.read.put_back(to_keep);
            return kept;
        }
        match state.read.draining {
            Some(before) => state.read.take_gone(&mut self.ledger.lock(), before),
            None => Ok(()),
        }
    }
}

impl<L: TableLog> Queue for TableQueue<L> {
    fn name(&self) -> &str {
        &self.name
    }

    /// The files found and not yet offered, reading the log further when there are none. With nothing in the log to
    /// read, waits up to `wait` for the next look at it, a read to finish or the source to close, and answers nothing.
    fn receive(&self, max: usize, wait: Duration, visibility: Duration) -> Result<Vec<Message>, IoError> {
        loop {
            let offered = self.offer(max, visibility).map_err(|why| self.stuck(&why))?;
            if !offered.is_empty() || self.state().stopping {
                return Ok(offered);
            }
            if !self.pull().map_err(|why| self.stuck(&why))? {
                let state = self.state();
                let due = state.ended.map_or(wait, |at| {
                    (at + self.poll_interval).saturating_duration_since(Instant::now())
                });
                let committed = state.read.to_keep.len();
                let _ = (self.changed).wait_timeout_while(state, wait.min(due), |s| {
                    !s.stopping && s.read.to_keep.len() == committed
                });
                return Ok(Vec::new());
            }
        }
    }

    /// In flight for `visibility` from now; zero offers it again on the next receive and counts a lapse, unless the
    /// source is closing.
    fn extend(&self, handles: &[String], visibility: Duration) -> Vec<(String, String)> {
        let until = Instant::now() + visibility;
        let mut state = self.state();
        for handle in handles {
            // One no longer in flight is committed: nothing is left to extend.
            if let Some(f) = state.in_flight.get_mut(handle) {
                f.until = until;
            }
        }
        Vec::new()
    }

    fn record(&self, handle: &str) -> bool {
        let mut state = self.state();
        if state.in_flight.remove(handle).is_some() {
            state.commit(handle);
            self.changed.notify_all();
        }
        false
    }

    /// Nothing is deleted: `record` answers false for every message.
    fn delete(&self, _: &[String]) -> Vec<(String, String)> {
        Vec::new()
    }

    fn take_progress(&self) -> Option<Progress> {
        self.state().read.take_progress()
    }

    fn resume(&self, from: Progress) -> Result<(), IoError> {
        let Some(cursor) = from.cursor else {
            return Ok(());
        };
        let Cursor { next: read, id } =
            serde_json::from_str(&cursor).map_err(|e| self.failed(&format!("its progress {cursor:?}: {e}")))?;
        if self.replaced(&id, read).map_err(|why| self.failed(&why))? {
            tracing::warn!(
                name: "table_replaced", target: "sources",
                table = %self.name,
                "another table replaced it, so the source starts again on the new one"
            );
            return Ok(());
        }
        let mut state = self.state();
        state.id = id;
        state.next = Some(read);
        state.read.to_keep = (from.added.into_iter()).map(|kept| (kept.item, kept.entry)).collect();
        // What a finished read left behind is of an earlier version than the cursor's.
        state.read.draining = Some(generation(read.version()));
        drop(state);
        self.settle().map_err(|why| self.failed(&why))
    }

    /// How many commits the source has not finished. A table being read whole counts as one.
    fn depth(&self) -> Option<Result<PartitionLag, Unread>> {
        let state = self.state();
        let oldest = match state.open.values().next() {
            Some(open) => Some(open.read),
            // The log held nothing new when it was last looked at, so it is not listed again before the next look.
            None if state.ended.is_some_and(|at| at.elapsed() < self.poll_interval) => None,
            None => state.next,
        };
        drop(state);
        let behind = match oldest {
            None => Ok(0),
            Some(Read::Commit(version)) => self.log.commits_from(version),
            Some(Read::Table(version)) => self.log.commits_from(version + 1).map(|commits| commits + 1),
        };
        let lag = |commits| queue_lag(&self.name, i64::try_from(commits).unwrap_or(i64::MAX));
        Some(behind.map(lag).map_err(Unread::Failed))
    }

    fn take_finished(&self) -> Option<u64> {
        Some(std::mem::take(&mut self.state().finished))
    }

    fn stop(&self) {
        self.state().stopping = true;
        self.changed.notify_all();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use serde_json::json;

    use super::*;
    use crate::heartbeat::LedgerEntry;
    use crate::io::ledger::GONE_AT_ONCE;

    const HOUR: Duration = Duration::from_secs(3600);

    /// How long a test waits for rows it expects.
    pub(crate) const DEADLINE: Duration = Duration::from_secs(30);

    /// How often a test's source looks for a new commit.
    pub(crate) const POLL: Duration = Duration::from_millis(20);

    /// How long a test polls to show that no more rows come.
    const QUIET: Duration = Duration::from_millis(300);

    /// The ids of the next `rows` records `source` hands over, sorted, each committed and its body checked, and that
    /// no more come.
    pub(crate) fn read(source: &mut ObjectSource, rows: usize) -> Vec<i64> {
        let (deadline, mut quiet) = (Instant::now() + DEADLINE, None);
        let mut ids = Vec::new();
        while quiet.is_none_or(|until| Instant::now() < until) {
            assert!(Instant::now() < deadline, "{} of {rows} rows came: {ids:?}", ids.len());
            let batch = crate::fake::poll(source, 1000, 1 << 20, Duration::from_millis(20)).unwrap();
            for r in &batch.records {
                let id = r.chunk.column(0).i64().unwrap().values[r.row as usize];
                let body = r.chunk.column(1).var().unwrap().get(r.row as usize).to_vec();
                assert_eq!(String::from_utf8(body).unwrap(), format!("row {id}"));
                ids.push(id);
            }
            source.commit(&batch.ids).unwrap();
            if ids.len() >= rows && source.read_once().is_some() {
                quiet.get_or_insert(Instant::now() + QUIET);
            }
        }
        ids.sort_unstable();
        ids
    }

    /// Adds what `change` holds to `progress`, as the leader does.
    pub(crate) fn keep(progress: &mut Progress, change: Option<Progress>) {
        let Some(change) = change else { return };
        progress.cursor = change.cursor.or(progress.cursor.take());
        progress.added.retain(|e| !change.removed.contains(&e.item));
        progress.added.extend(change.added);
    }

    /// The workers that take turns to read a fuzzed table. Each goes on from where the last one stopped.
    #[derive(Default)]
    pub(crate) struct Turns {
        pub(crate) worker: Option<ObjectSource>,
        progress: Progress,
    }

    impl Turns {
        /// Reads on, and returns an error if the rows sent are not `expected`, which it empties. When no worker has the
        /// table, the source that `open` returns takes over.
        pub(crate) fn read(
            &mut self,
            open: impl FnOnce() -> ObjectSource,
            expected: &mut Vec<i64>,
        ) -> Result<(), String> {
            let source = self.worker.get_or_insert_with(|| {
                let mut source = open();
                source.resume(self.progress.clone()).unwrap();
                source
            });
            let mut expected = std::mem::take(expected);
            let sent = read(source, expected.len());
            expected.sort_unstable();
            if sent != expected {
                return Err(format!("sent {sent:?} where the commits hold {expected:?}"));
            }
            keep(&mut self.progress, source.take_progress());
            Ok(())
        }
    }

    /// Polls `source`, which has nothing left to send, until it finds that its table was replaced.
    pub(crate) fn replaced(source: &mut ObjectSource) {
        let deadline = Instant::now() + DEADLINE;
        let why = loop {
            assert!(Instant::now() < deadline, "the source never noticed");
            match crate::fake::poll(source, 10, 1 << 20, POLL) {
                Ok(batch) => assert!(batch.records.is_empty(), "it read the new table as the old"),
                Err(why) => break why,
            }
        };
        assert!(why.is_replaced(), "{}", why.message);
    }

    /// Reads `log` from `from` on until it cannot be, and gives why.
    pub(crate) fn stopped(log: impl TableLog, from: Progress) -> String {
        let ledgers = crate::io::ledger::tests::folder("table-stopped");
        let queue = TableQueue::new("t", log, POLL, &MemoryBank::new(1 << 28), &ledgers);
        queue.resume(from).unwrap();
        let deadline = Instant::now() + DEADLINE;
        loop {
            assert!(Instant::now() < deadline, "the source never stopped");
            // Each message lapses at once.
            if let Err(why) = queue.receive(10, Duration::from_millis(10), Duration::ZERO) {
                return why.message;
            }
        }
    }

    /// The names of the files a source of `log` finds from `from` on, until it finds no more or cannot read on.
    pub(crate) fn found(log: impl TableLog, from: Progress) -> Vec<String> {
        let ledgers = crate::io::ledger::tests::folder("table-found");
        let queue = TableQueue::new("t", log, POLL, &MemoryBank::new(1 << 28), &ledgers);
        let mut found = Vec::new();
        if queue.resume(from).is_ok() {
            while let Ok(received) = queue.receive(10, POLL, HOUR)
                && !received.is_empty()
            {
                found.extend(received.into_iter().map(|message| message.handle));
            }
        }
        found
    }

    /// The progress of a source of `log` whose files each lapse until it gives them up.
    pub(crate) fn lapsing(log: impl TableLog) -> Progress {
        let ledgers = crate::io::ledger::tests::folder("table-lapsing");
        let queue = TableQueue::new("t", log, POLL, &MemoryBank::new(1 << 28), &ledgers);
        for _ in 0..=MAX_LAPSES {
            receive(&queue, 10, Duration::ZERO);
        }
        queue.take_progress().unwrap()
    }

    /// The progress of a source that has read every commit before `version`.
    pub(crate) fn at_commit(version: i64) -> Progress {
        Progress {
            cursor: Some(json!({"commit": version, "id": "t"}).to_string()),
            ..Progress::default()
        }
    }

    /// A log of `whole` files at version 0 and `commits`' files after it, read and never opened.
    struct Listed {
        whole: usize,
        commits: Arc<Mutex<Vec<usize>>>,
        /// How many more times the store answers whether it holds a file.
        answers: AtomicUsize,
        /// Every read of a commit fails.
        refused: AtomicBool,
    }

    impl TableLog for Listed {
        type File = ();

        fn id(&self) -> Result<String, String> {
            Ok("t".to_string())
        }

        fn had_id(&self, _: &str, _: i64) -> Result<bool, String> {
            Ok(false)
        }

        fn start(&self) -> Result<Option<Read>, String> {
            Ok(Some(Read::Table(0)))
        }

        fn files(&self, read: Read, each: &mut dyn FnMut(&str, ())) -> Result<(String, bool), String> {
            let files = match read {
                Read::Table(_) => self.whole,
                Read::Commit(_) if self.refused.load(Ordering::Relaxed) => return Err("refused".to_string()),
                Read::Commit(version) => match self.commits.lock().get(usize::try_from(version).unwrap() - 1) {
                    Some(&files) => files,
                    None => return Ok(("t".to_string(), false)),
                },
            };
            (0..files).for_each(|at| each(&format!("part/{at}"), ()));
            Ok(("t".to_string(), true))
        }

        fn open(&self, _: &()) -> Result<TableFile, String> {
            Err("no test opens a file".to_string())
        }

        fn gone(&self, _: &()) -> Result<Option<String>, String> {
            (self
                .answers
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1)))
            .map(|_| None)
            .map_err(|_| "the store is down".to_string())
        }

        fn commits_from(&self, from: i64) -> Result<usize, String> {
            Ok((self.commits.lock().len() + 1).saturating_sub(usize::try_from(from).unwrap()))
        }
    }

    fn queue(whole: usize, commits: &Arc<Mutex<Vec<usize>>>) -> TableQueue<Listed> {
        let log = Listed {
            whole,
            commits: commits.clone(),
            answers: AtomicUsize::new(usize::MAX),
            refused: AtomicBool::new(false),
        };
        let ledgers = crate::io::ledger::tests::folder("table-source");
        TableQueue::new("t", log, Duration::ZERO, &MemoryBank::new(1 << 30), &ledgers)
    }

    fn commits(files: &[usize]) -> Arc<Mutex<Vec<usize>>> {
        Arc::new(Mutex::new(files.to_vec()))
    }

    /// The handles of one receive.
    fn receive<L: TableLog>(queue: &TableQueue<L>, max: usize, visibility: Duration) -> Vec<String> {
        let messages = queue.receive(max, Duration::ZERO, visibility).unwrap();
        messages.into_iter().map(|m| m.handle).collect()
    }

    #[test]
    fn the_cursor_waits_for_the_oldest_read_and_the_ledger_names_what_is_past_it() {
        let commits = commits(&[2, 1]);
        let queue = queue(1, &commits);
        assert_eq!(receive(&queue, 10, HOUR), ["0/part/0"]);
        assert_eq!(receive(&queue, 10, HOUR), ["1/part/0", "1/part/1"]);
        assert_eq!(receive(&queue, 10, HOUR), ["2/part/0"]);
        let mut leader = Default::default();
        queue.record("2/part/0");
        queue.record("1/part/1");
        keep(&mut leader, queue.take_progress());
        assert_eq!(leader.cursor.as_deref(), Some(r#"{"table":0,"id":"t"}"#));
        assert_eq!(
            leader.added.iter().map(|e| &e.item).collect::<Vec<_>>(),
            ["1/part/1", "2/part/0"]
        );
        queue.record("0/part/0");
        queue.record("1/part/0");
        // The receive puts what was committed into the ledger and takes finished reads out of it.
        assert!(receive(&queue, 10, HOUR).is_empty());
        keep(&mut leader, queue.take_progress());
        assert_eq!(leader, at_commit(3));
    }

    #[test]
    fn progress_of_another_table_is_not_resumed_from() {
        let queue = queue(1, &commits(&[1, 1, 1]));
        queue
            .resume(Progress {
                cursor: Some(r#"{"commit":3,"id":"replaced"}"#.to_string()),
                ..Progress::default()
            })
            .unwrap();
        assert_eq!(receive(&queue, 10, HOUR), ["0/part/0"]);
    }

    #[test]
    fn a_resume_in_parts_removes_one_batch_of_finished_files_at_a_time() {
        let queue = queue(0, &commits(&[1]));
        for part in 0..3 {
            let files = part * GONE_AT_ONCE..(part + 1) * GONE_AT_ONCE;
            let added = files.map(|at| LedgerEntry {
                item: format!("0/part/{at}"),
                entry: String::new(),
            });
            queue
                .resume(Progress {
                    added: added.collect(),
                    ..at_commit(1)
                })
                .unwrap();
        }
        let mut removed = Vec::new();
        for _ in 0..4 {
            receive(&queue, 1, HOUR);
            let batch = queue.take_progress().map_or_else(Vec::new, |progress| progress.removed);
            assert!(batch.len() <= GONE_AT_ONCE, "{} at once", batch.len());
            removed.extend(batch);
        }
        assert_eq!(removed.len(), 3 * GONE_AT_ONCE);
    }

    #[test]
    fn commits_without_files_remove_one_batch_of_finished_files_at_a_time() {
        let queue = queue(0, &commits(&[0, 0, 0, 1]));
        let added = (0..3 * GONE_AT_ONCE).map(|at| LedgerEntry {
            item: format!("0/part/{at}"),
            entry: String::new(),
        });
        let from = Progress {
            added: added.collect(),
            ..at_commit(1)
        };
        queue.resume(from).unwrap();
        let mut removed = Vec::new();
        for _ in 0..4 {
            receive(&queue, 1, HOUR);
            let batch = queue.take_progress().map_or_else(Vec::new, |progress| progress.removed);
            assert!(batch.len() <= GONE_AT_ONCE, "{} at once", batch.len());
            removed.extend(batch);
        }
        assert_eq!(removed.len(), 3 * GONE_AT_ONCE);
    }

    #[test]
    fn a_read_of_more_files_than_are_held_at_once_is_read_whole() {
        let files = 2 * FILES_AT_ONCE + 7;
        let commits = commits(&[1]);
        let queue = queue(files, &commits);
        let mut leader = Default::default();
        let mut read = BTreeSet::new();
        for _ in 0..files {
            for handle in receive(&queue, 1000, HOUR) {
                assert!(!queue.record(&handle), "nothing is left to delete");
                assert!(read.insert(handle));
            }
            if read.len() > files {
                break;
            }
        }
        assert_eq!(read.len(), files + 1);
        for _ in 0..files / GONE_AT_ONCE + 2 {
            assert!(receive(&queue, 10, HOUR).is_empty());
            keep(&mut leader, queue.take_progress());
        }
        assert_eq!(leader, at_commit(2));
    }

    #[test]
    fn a_file_that_keeps_lapsing_is_given_up_and_the_cursor_goes_on() {
        let queue = queue(1, &commits(&[]));
        for _ in 0..MAX_LAPSES {
            assert_eq!(receive(&queue, 10, Duration::ZERO), ["0/part/0"]);
        }
        assert!(receive(&queue, 10, Duration::ZERO).is_empty());
        let cursor = queue.take_progress().unwrap().cursor;
        assert_eq!(cursor.as_deref(), Some(r#"{"commit":1,"id":"t"}"#));
    }

    #[test]
    fn lapsed_files_are_offered_again_in_order() {
        let queue = queue(10, &commits(&[]));
        let first = receive(&queue, 10, Duration::ZERO);
        assert_eq!(first.len(), 10);
        assert_eq!(receive(&queue, 10, Duration::ZERO), first);
    }

    /// The store answers for none of the lapsed files, or for the first of them only.
    #[test]
    fn a_store_that_does_not_answer_for_every_file_uses_up_no_tries() {
        let both = ["0/part/0", "0/part/1"].map(String::from);
        for answered in [0, 1] {
            let queue = queue(2, &commits(&[]));
            let received = || BTreeSet::from_iter(receive(&queue, 10, Duration::ZERO));
            assert_eq!(received(), both.clone().into());
            for _ in 0..2 * MAX_LAPSES {
                queue.log.answers.store(answered, Ordering::Relaxed);
                let refused = queue.receive(10, Duration::ZERO, Duration::ZERO).unwrap_err();
                assert!(refused.message.contains("the store is down"), "{}", refused.message);
            }
            queue.log.answers.store(usize::MAX, Ordering::Relaxed);
            for _ in 1..MAX_LAPSES {
                assert_eq!(received(), both.clone().into());
            }
            assert!(received().is_empty());
        }
    }

    #[test]
    fn the_lag_is_the_commits_not_yet_finished() {
        let commits = commits(&[1, 1]);
        let queue = queue(1, &commits);
        let lag = || queue.depth().unwrap().ok().unwrap().lag;
        assert_eq!(lag(), 0, "the start is not known yet");
        assert_eq!(receive(&queue, 10, HOUR), ["0/part/0"]);
        assert_eq!(lag(), 3, "the whole table and two commits");
        assert_eq!(receive(&queue, 10, HOUR), ["1/part/0"]);
        queue.record("1/part/0");
        assert_eq!(lag(), 3, "the table is not read yet");
        assert_eq!(queue.take_finished(), Some(0));
        queue.record("0/part/0");
        assert_eq!(lag(), 1);
        assert_eq!(queue.take_finished(), Some(2), "what the lag fell by");
        assert_eq!(receive(&queue, 10, HOUR), ["2/part/0"]);
        queue.record("2/part/0");
        assert_eq!(lag(), 0);
        // The source has read all there is, and cannot read what comes next.
        assert!(receive(&queue, 10, HOUR).is_empty());
        queue.log.refused.store(true, Ordering::Relaxed);
        commits.lock().extend([1, 1]);
        assert!(queue.receive(10, Duration::ZERO, HOUR).is_err());
        assert_eq!(lag(), 2);
    }

    /// The queue's offline fuzzer: commits of any number of files arrive while files are handed out, committed in any
    /// order or left to lapse, and while the source moves to another worker with what the leader last heard. Every file
    /// is committed or, once it has lapsed [`MAX_LAPSES`] times, given up. None is handed out again once the leader has
    /// heard of it.
    #[test]
    fn a_table_fuzz_reads_every_file_across_workers() {
        use crate::fuzz::{Coverage, Rng};
        let mut coverage = Coverage::new([
            "lapsed",
            "given up",
            "moved",
            "moved unheard",
            "moved past a file given up",
            "empty commit",
            "finished late",
        ]);
        crate::fuzz::run(0..200, |seed| {
            let mut rng = Rng::seeded(seed);
            let whole = rng.below(6);
            // In some seeds the fourth file of each read cannot be read, so it lapses until it is given up.
            let unreadable = rng.chance(4).then_some("part/3");
            let commits = commits(&[]);
            let mut queue = queue(whole, &commits);
            let mut leader = Progress::default();
            let (mut held, mut read, mut heard): (Vec<String>, BTreeSet<String>, BTreeSet<String>) = Default::default();
            // How many times each file lapsed on the source's assigned worker.
            let mut lapses: BTreeMap<String, u32> = BTreeMap::new();
            let mut expected: BTreeSet<String> = (0..whole).map(|at| format!("0/part/{at}")).collect();
            let mut committing = true;
            for step in 0.. {
                if step > 2_000 {
                    return Err(format!(
                        "{:?} never came",
                        expected.difference(&read).collect::<Vec<_>>()
                    ));
                }
                committing &= step < 60;
                match rng.below(8) {
                    0 if committing => {
                        let files = rng.below(5);
                        let version = commits.lock().len() + 1;
                        if files == 0 {
                            coverage.reach("empty commit");
                        }
                        expected.extend((0..files).map(|at| format!("{version}/part/{at}")));
                        commits.lock().push(files);
                    }
                    1..=3 if !held.is_empty() => {
                        let handle = held.swap_remove(rng.below(held.len()));
                        if unreadable == Some(file_of(&handle).1) || rng.chance(9) {
                            coverage.reach("lapsed");
                            queue.extend(std::slice::from_ref(&handle), Duration::ZERO);
                            *lapses.entry(handle).or_default() += 1;
                            continue;
                        }
                        if held.iter().any(|h| file_of(h) < file_of(&handle)) {
                            coverage.reach("finished late");
                        }
                        queue.record(&handle);
                        read.insert(handle);
                    }
                    4 => {
                        keep(&mut leader, queue.take_progress());
                        heard = read.clone();
                    }
                    5 if rng.chance(6) => {
                        coverage.reach(if heard == read { "moved" } else { "moved unheard" });
                        if heard.iter().any(|file| lapses.get(file) == Some(&MAX_LAPSES)) {
                            coverage.reach("moved past a file given up");
                        }
                        queue = super::tests::queue(whole, &commits);
                        let (mut first, mut rest) = (leader.clone(), leader.clone());
                        rest.added = first.added.split_off(first.added.len() / 2);
                        queue.resume(first).unwrap();
                        queue.resume(rest).unwrap();
                        held.clear();
                        lapses.clear();
                        // What the leader never heard of is read again.
                        read = heard.clone();
                    }
                    _ => {
                        for handle in receive(&queue, 1 + rng.below(4), HOUR) {
                            if heard.contains(&handle) {
                                return Err(format!("{handle} was read, and the leader had heard of it"));
                            }
                            if held.contains(&handle) {
                                return Err(format!("{handle} is in flight, and was handed out again"));
                            }
                            if lapses.get(&handle) == Some(&MAX_LAPSES) {
                                return Err(format!("{handle} lapsed {MAX_LAPSES} times, and was handed out again"));
                            }
                            held.push(handle);
                        }
                        // A receive may leave a lapsed file for the next receive, so only the queue knows when it gave
                        // one up.
                        let in_flight = &queue.state().in_flight;
                        for (file, _) in lapses.iter().filter(|&(_, &times)| times == MAX_LAPSES) {
                            if !in_flight.contains_key(file) {
                                coverage.reach("given up");
                                read.insert(file.clone());
                            }
                        }
                    }
                }
                if !committing && read == expected {
                    return Ok(());
                }
            }
            unreachable!("the steps end")
        });
        coverage.assert_complete();
    }
}
