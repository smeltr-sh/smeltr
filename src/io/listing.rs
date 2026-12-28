//! A [`Queue`] over one bucket's listing: each object under a prefix is a message of its own, offered when a listing
//! finds it new or changed since it was last read.
//!
//! ```text
//!   list, page by page ──► new or changed? ──► receive: one object per message ──► ObjectSource reads it
//!         │                                                                                  │
//!         └── a ledger key unseen: gone ◄── ledger ◄── record: every record committed ◄───────┘
//!                                                       └─ or delete: delete the object, or move it under another prefix
//! ```
//!
//! What is read is kept in a ledger of key and version, handed to the leader as [`Progress`], so whichever worker
//! holds the source next reads only what this one did not. Deleted or moved after commit, the bucket is its own queue and no
//! ledger is kept.
//!
//! An object handed out [`MAX_LAPSES`] times and never committed is unreadable, and no longer offered until it changes:
//! the listing's own redrive. Kept, it goes into the ledger as read; deleted or moved, it stays in the bucket.

use crate::sync::{Condvar, Mutex, MutexGuard};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};

use crate::heartbeat::LedgerEntry;
use crate::io::http_api::parse_time;
use crate::io::ledger::{Generation, Ledger, Seen, Unkept};
use crate::io::object_source::{MAX_LAPSES, Message, ObjectRef, Queue, within};
use crate::io::settings::{AfterCommit, ListStart, ReadWhen};
use crate::io::{IoError, Progress};
use crate::logs::stamp;
use crate::memory_bank::MemoryBank;

/// How long a listing waits for its next key before it fails.
const PAGE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long one HEAD or delete after commit may take before it fails, to be tried again.
const CHANGE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the rename of a move may take before it fails, to be tried again. A bucket copies a large object whole.
const COPY_TIMEOUT: Duration = Duration::from_secs(600);

/// How many deletes or moves after commit run at once.
const CHANGES_AT_ONCE: usize = 16;

/// The most keys [`ReadWhen::Unchanged`] waits on for a second listing, so a listing of many new objects costs a
/// bounded amount of memory. A key over it is recorded by a later listing, once those waiting are read. While that
/// many keys keep changing, a key listed after them is not read.
const UNCHANGED_WAITING: usize = 10_000;

/// A listing marks one key in this many. The next listing is split at the marks. It is as many keys as a page has.
const MARK_EVERY: usize = 1000;

/// The fewest marks a range spans, so that few of the pages read run past the end of their range.
const MARKS_PER_RANGE: usize = 10;

/// How many ranges a listing has for each connection, so that one slow range holds up little of it.
const RANGES_PER_CONNECTION: usize = 8;

/// The objects under a prefix of one bucket, as a [`Queue`]. A message's handle is its object's key.
pub struct Listing {
    store: Arc<dyn ObjectStore>,
    bucket: String,
    /// Only keys that start with it, as S3 means a prefix: not only whole segments.
    prefix: String,
    /// What a listing asks the store for: `prefix` up to its last `/`. The store matches whole segments only.
    listed_under: Option<Path>,
    settings: Settings,
    runtime: Arc<tokio::runtime::Runtime>,
    /// [`PAGE_TIMEOUT`] but in tests.
    page_timeout: Duration,
    state: Mutex<State>,
    /// What has been read, by key. Kept only after commit, or resumed from a build that kept what its start skipped.
    /// Taken only by a receive and [`Queue::resume`], and never held while they wait for `state`.
    ledger: Mutex<Ledger>,
    /// Wakes a receive waiting for the next listing when the source closes.
    stopped: Condvar,
}

/// How a [`Listing`] lists, and what it does once a record is committed.
pub struct Settings {
    /// How long after one listing starts the next starts.
    pub poll_interval: Duration,
    pub start: ListStart,
    pub after_commit: AfterCommit,
    pub read_when: ReadWhen,
    /// How many ranges of the keys are listed at once. More than one needs a store that lists in the order of the
    /// keys' bytes and starts at any key.
    pub connections: usize,
}

#[derive(Default)]
struct State {
    /// What was read since the last receive, which puts it into the ledger. What a receive could not write the next
    /// tries again, and each takes another batch of the keys the last listing found gone.
    read: Unkept,
    /// What the last listing found new or changed and no receive has taken yet.
    found: VecDeque<Found>,
    /// Empty objects the last listing found, with the ETag listed, to delete or move unread: they hold no record.
    empty: Vec<(String, Option<String>)>,
    in_flight: HashMap<String, InFlight>,
    /// Keys deleted or moved after commit, by the listing under way when they were: one started before may still see
    /// them.
    committed: HashMap<String, Committed>,
    /// Objects deleted or moved after commit that lapsed [`MAX_LAPSES`] times, left in the bucket while unchanged.
    unreadable: HashMap<String, Read>,
    /// The source is closing: no listing goes on, and an object shown again has not lapsed.
    stopping: bool,
    /// For [`ReadWhen::Unchanged`], each waiting key's entry at the last listing that found it new or changed, with
    /// that listing's number; at most [`UNCHANGED_WAITING`] keys.
    waiting: HashMap<String, (String, Generation)>,
    /// The pages of the listing under way, or `None` when none is.
    pages: Option<BoxStream<'static, object_store::Result<ObjectMeta>>>,
    /// The last listing started.
    generation: Generation,
    last_listing: Option<Instant>,
    /// How long the listing under way has been walked, without the time it paused for its objects to be read.
    walked: Duration,
    /// Set from when a listing has been walked for longer than the poll interval until one ends within it.
    slow: Option<crate::logs::Repeat>,
    /// The total number of keys that all listings so far have found.
    listed: usize,
    /// One key in [`MARK_EVERY`] of the last listing, or of the ledger the source resumed from. The next listing is
    /// split at them.
    marks: Vec<Path>,
    /// The source has started listing, on this worker or one before it, so its start is fixed.
    started: bool,
    /// From a start from new, when the source started: an object last modified before it is not read.
    since: Option<SystemTime>,
}

/// An object that could not be read, not read again until it changes.
struct Read {
    /// Its version read, as [`Version`] writes it.
    entry: String,
    /// The last listing that saw it.
    generation: Generation,
}

/// An object a listing found to read.
struct Found {
    key: String,
    entry: String,
    e_tag: Option<String>,
    version: Option<String>,
}

/// An object handed out and not yet committed.
struct InFlight {
    /// When it may be offered again unless extended.
    until: Instant,
    entry: String,
    /// What a delete or move after commit checks the object still holds.
    e_tag: Option<String>,
    /// The last listing that saw it.
    generation: Generation,
    /// How many times this entry was handed out before and lapsed.
    lapses: u32,
}

/// A key deleted or moved after commit.
struct Committed {
    /// The listing under way when the object was deleted or moved; `None` for one whose delete or move failed, until
    /// it is tried again.
    generation: Option<Generation>,
    /// The version read, which a retried delete or move checks.
    e_tag: Option<String>,
}

/// What a delete or move after commit did.
enum Change {
    Done,
    /// The key holds another version than the one read, which is left to be read.
    Replaced,
}

/// Which version of an object was read, as a listing compares it. JSON, so another kind of listing can add fields.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct Version<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    e_tag: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<&'a str>,
}

/// A ledger entry as the leader stores it, read back as the [`Version`] it names. Fields it does not name, such as the
/// `bytes` and `tail` of a build that read objects in parts, are left out, so the entry compares with what a listing
/// finds. An entry this build cannot parse is compared as it is.
fn stored_version(stored: String) -> String {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Entry {
        e_tag: Option<String>,
        version: Option<String>,
    }
    match serde_json::from_str::<Entry>(&stored) {
        Ok(entry) => serde_json::to_string(&Version {
            e_tag: entry.e_tag.as_deref(),
            version: entry.version.as_deref(),
        })
        .expect("two strings serialize"),
        Err(_) => stored,
    }
}

impl Listing {
    /// Lists `bucket` in `store` for keys under `prefix` by `settings`, on `runtime`, its ledger kept in `ledgers` and
    /// its reserve held of `sources`. A prefix the store cannot list is an error here.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        bucket: &str,
        prefix: &str,
        settings: Settings,
        runtime: Arc<tokio::runtime::Runtime>,
        sources: &Arc<MemoryBank>,
        ledgers: &std::path::Path,
    ) -> Result<Listing, IoError> {
        let segments = prefix.rfind('/').map_or("", |at| &prefix[..at]);
        let listed_under = if segments.is_empty() {
            None
        } else {
            Some(
                Path::parse(segments)
                    .map_err(|e| IoError::transient(format!("bucket {bucket}: prefix {prefix:?}: {e}")))?,
            )
        };
        Ok(Listing {
            store,
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            listed_under,
            settings,
            runtime,
            page_timeout: PAGE_TIMEOUT,
            state: Mutex::default(),
            ledger: Mutex::new(Ledger::new(ledgers, sources)),
            stopped: Condvar::new(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Each field is whole at every point the lock is released.
        self.state.lock()
    }

    /// Up to `max` of what the last listing found, each in flight for `visibility` from now.
    fn offer(&self, max: usize, visibility: Duration) -> Result<Vec<Message>, IoError> {
        let now = Instant::now();
        let mut state = self.state();
        let ledger = self.ledger.lock();
        let mut out = Vec::new();
        while out.len() < max
            && let Some(found) = state.found.pop_front()
        {
            let taken = state.in_flight.get(&found.key).is_some_and(|f| f.until > now)
                || state.committed.contains_key(&found.key)
                || state.read.to_keep.get(&found.key) == Some(&found.entry);
            let taken = taken
                || match ledger.holds(&found.key, &found.entry) {
                    Ok(held) => held,
                    Err(why) => {
                        // What is already in flight is handed out, so no object is lost unread. The object being
                        // checked waits for the next receive.
                        state.found.push_front(found);
                        return if out.is_empty() {
                            Err(self.failed(&why))
                        } else {
                            Ok(out)
                        };
                    }
                }
                || state.unreadable.get(&found.key).is_some_and(|r| r.entry == found.entry);
            if taken {
                continue;
            }
            // Still in flight, it was handed out and lapsed.
            let lapses = match state.in_flight.get(&found.key) {
                Some(f) if f.entry == found.entry => f.lapses + 1,
                _ => 0,
            };
            if lapses >= MAX_LAPSES {
                self.give_up(&mut state, found);
                continue;
            }
            state.unreadable.remove(&found.key);
            let generation = state.generation;
            state.in_flight.insert(
                found.key.clone(),
                InFlight {
                    until: now + visibility,
                    entry: found.entry,
                    e_tag: found.e_tag,
                    generation,
                    lapses,
                },
            );
            out.push(Message {
                handle: found.key.clone(),
                objects: Ok(vec![ObjectRef {
                    bucket: self.bucket.clone(),
                    key: found.key,
                    version: found.version,
                }]),
            });
        }
        Ok(out)
    }

    /// The source's error for `why`, a failure of its ledger.
    fn failed(&self, why: &str) -> IoError {
        IoError::transient(format!("bucket {}: {why}", self.bucket))
    }

    /// No longer offers `found`, which lapsed [`MAX_LAPSES`] times: kept, it is recorded as read; deleted or moved, it
    /// is left in the bucket.
    fn give_up(&self, state: &mut State, found: Found) {
        state.in_flight.remove(&found.key);
        let keep = self.settings.after_commit == AfterCommit::Keep;
        tracing::warn!(
            name: "listing_unreadable", target: "sources",
            bucket = %self.bucket,
            key = %found.key,
            lapses = MAX_LAPSES,
            "an object was handed out {MAX_LAPSES} times and never committed; it is no longer read until it changes{}",
            if keep { ", and is recorded as read" } else { ", and is skipped" }
        );
        if keep {
            state.read.keep(found.key, found.entry);
        } else {
            let read = Read {
                entry: found.entry,
                generation: state.generation,
            };
            state.unreadable.insert(found.key, read);
        }
    }

    /// Lists every key, in ranges split at `marks`, [`Settings::connections`] ranges at a time.
    fn pages(&self, mut marks: Vec<Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let connections = self.settings.connections;
        marks.sort_unstable();
        let span = (marks.len() / (connections * RANGES_PER_CONNECTION)).max(MARKS_PER_RANGE);
        if connections == 1 || marks.len() <= span {
            return self.store.list(self.listed_under.as_ref());
        }
        // `object_store` drops the `/` that a key starts with. The key then looks as if it is past the end of its
        // range, and the rest of the range is not listed. So a range ends at `0`, the character after `/`: in it, only
        // an object named `0` comes after the keys that start with `/`. Those keys cannot be read in any case, because
        // the source asks for them without their `/`.
        let after_slash = self.listed_under.is_none().then(|| Path::from("0"));
        let mut ends: Vec<Path> = marks.into_iter().step_by(span).skip(1).chain(after_slash).collect();
        ends.sort_unstable();
        let starts = std::iter::once(None).chain(ends.iter().map(Some));
        let ranges: Vec<_> = (starts.zip(ends.iter().cloned().map(Some).chain([None])))
            .map(|(start, end)| {
                let keys = match start {
                    Some(start) => self.store.list_with_offset(self.listed_under.as_ref(), start),
                    None => self.store.list(self.listed_under.as_ref()),
                };
                keys.take_while(move |listed| {
                    let past = matches!((listed, &end), (Ok(meta), Some(end)) if meta.location > *end);
                    std::future::ready(!past)
                })
            })
            .collect();
        let (found, mut listed) = tokio::sync::mpsc::channel(MARK_EVERY);
        // A task of its own, because a listing pauses while its objects are read, and a request must not pause with its
        // answer half read.
        let walk = self
            .runtime
            .spawn(
                stream::iter(ranges.into_iter().map(Ok)).try_for_each_concurrent(connections, move |mut keys| {
                    let found = found.clone();
                    async move {
                        while let Some(listed) = keys.next().await {
                            found.send(listed).await?;
                        }
                        Ok::<_, tokio::sync::mpsc::error::SendError<_>>(())
                    }
                }),
            );
        // A walk that panicked listed only part of the keys, so the listing fails.
        let failed = stream::once(walk).filter_map(|walked| {
            std::future::ready(walked.err().map(|e| {
                Err(object_store::Error::Generic {
                    store: "listing",
                    source: Box::new(e),
                })
            }))
        });
        stream::poll_fn(move |cx| listed.poll_recv(cx)).chain(failed).boxed()
    }

    /// Walks the listing under way, or starts one, until it has found `max` objects to read. Marks each ledger key
    /// found as seen and finds what is new or changed, so at most a page for each connection, and [`MARK_EVERY`] keys,
    /// wait to be read. A first listing that starts from [`ListStart::New`] walks to the end. Answers whether the
    /// listing goes on; only one that completes says what is gone. One the source's closing stops fails.
    fn pull(&self, max: usize) -> Result<bool, IoError> {
        self.keep_read()?;
        {
            let mut state = self.state();
            if let Some(generation) = state.read.draining {
                (state.read.take_gone(&mut self.ledger.lock(), generation)).map_err(|why| self.failed(&why))?;
            }
        }
        let (mut pages, generation) = {
            let mut state = self.state();
            let pages = state.pages.take().unwrap_or_else(|| {
                if !std::mem::replace(&mut state.started, true) && self.settings.start == ListStart::New {
                    let now = SystemTime::now();
                    // Rounded down to the millisecond, so a worker that resumes from it starts no later than this one did.
                    // The start is fixed only once the leader has kept it, which a heartbeat carries: a worker that stops
                    // before its first heartbeat leaves the next worker to stamp its own.
                    state.read.cursor = Some(stamp(now));
                    state.since = Some(now);
                }
                state.generation = state.generation.next();
                state.last_listing = Some(Instant::now());
                if std::mem::take(&mut state.walked) <= self.settings.poll_interval {
                    state.slow = None;
                }
                state.found.clear();
                state.empty.clear();
                let marks = std::mem::take(&mut state.marks);
                self.pages(marks)
            });
            (pages, state.generation)
        };
        let walked = self.runtime.block_on(async {
            let mut since = Instant::now();
            loop {
                if self.state().stopping {
                    return Err("the source is closing".to_string());
                }
                if self.state().found.len() >= max {
                    return Ok(true);
                }
                let listed = tokio::time::timeout(self.page_timeout, pages.next()).await;
                self.walked(since.elapsed());
                since = Instant::now();
                match listed {
                    Err(_) => return Err(format!("no answer within {:?}", self.page_timeout)),
                    Ok(None) => return Ok(false),
                    Ok(Some(Err(e))) => return Err(listing_failed(&e)),
                    Ok(Some(Ok(meta))) => self.saw(generation, &meta)?,
                }
            }
        });
        let more = walked.map_err(|why| {
            // Only part of the bucket. Left to read, a start from new would read what its first listing that
            // completes takes as already there.
            self.state().found.clear();
            IoError::transient(format!("bucket {}: listing: {why}", self.bucket))
        })?;
        if more {
            self.state().pages = Some(pages);
        } else {
            self.completed(generation).map_err(|why| self.failed(&why))?;
        }
        let empty = std::mem::take(&mut self.state().empty);
        let changed = self.change(&empty);
        for ((key, _), changed) in empty.into_iter().zip(changed) {
            // A folder marker is gone by its listed key, so it counts as done and is left; any other failure is
            // tried again on the next listing.
            if let Err(why) = changed {
                tracing::warn!(name: "empty", target: "sources", bucket = %self.bucket, key, error = %why,
                    "an empty object was not removed; trying again on the next listing");
            }
        }
        Ok(more)
    }

    /// Adds `took` to the time of the listing under way, and warns while listings take longer than the poll interval.
    fn walked(&self, took: Duration) {
        let mut state = self.state();
        state.walked += took;
        if state.walked > self.settings.poll_interval {
            state.slow.get_or_insert_default();
        }
        if state.slow.as_mut().is_some_and(|slow| slow.due()) {
            tracing::warn!(name: "listing_slow", target: "sources", bucket = %self.bucket, prefix = %self.prefix,
                "listing takes longer than the source's poll interval, so new objects or files are read late; for S3 or GCS, increase `listConnections`");
        }
    }

    /// Err says why the ledger could not be read.
    fn saw(&self, generation: Generation, meta: &ObjectMeta) -> Result<(), String> {
        let key = meta.location.as_ref();
        let since = {
            let mut state = self.state();
            state.listed += 1;
            if state.listed.is_multiple_of(MARK_EVERY) {
                state.marks.push(meta.location.clone());
            }
            state.since
        };
        if !key.starts_with(&self.prefix) || since.is_some_and(|since| before(meta.last_modified.into(), since)) {
            return Ok(());
        }
        let entry = serde_json::to_string(&Version {
            e_tag: meta.e_tag.as_deref(),
            version: meta.version.as_deref(),
        })
        .expect("two strings serialize");
        // An empty object holds no record, and a folder marker (`logs/`) is listed as a key with its `/` gone, which
        // no GET finds. Neither is read. Delete and move still take an empty object, so the store drains, but only once
        // it is ready to read: a file just created is empty until it is written.
        if meta.size == 0 {
            let mut state = self.state();
            if self.settings.after_commit != AfterCommit::Keep
                && self.ready_to_read(&mut state, generation, meta, &entry)
            {
                state.empty.push((key.to_string(), meta.e_tag.clone()));
            }
            return Ok(());
        }
        if let Seen::Same | Seen::Again = self.ledger.lock().stamp(key, &entry, generation)? {
            return Ok(());
        }
        let now = Instant::now();
        let mut state = self.state();
        // Already read: its entry waits for the next receive to put it into the ledger.
        if state.read.to_keep.get(key) == Some(&entry) {
            return Ok(());
        }
        if let Some(f) = state.in_flight.get_mut(key) {
            f.generation = generation;
            if f.until > now {
                // A listing that finds the object still in flight keeps it waiting with its current entry, so a read
                // that lapses is offered again on the next listing.
                if self.settings.read_when == ReadWhen::Unchanged
                    && (state.waiting.len() < UNCHANGED_WAITING || state.waiting.contains_key(key))
                {
                    state.waiting.insert(key.to_string(), (entry, generation));
                }
                return Ok(());
            }
        }
        if let Some(skipped) = state.unreadable.get_mut(key) {
            skipped.generation = generation;
            if skipped.entry == entry {
                return Ok(());
            }
        }
        if state.committed.contains_key(key) || !self.ready_to_read(&mut state, generation, meta, &entry) {
            return Ok(());
        }
        state.found.push_back(Found {
            key: key.to_string(),
            entry,
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
        });
        Ok(())
    }

    /// Whether `meta`, listed as `entry`, is ready to read by this listing's [`ReadWhen`].
    fn ready_to_read(&self, state: &mut State, generation: Generation, meta: &ObjectMeta, entry: &str) -> bool {
        let key = meta.location.as_ref();
        match self.settings.read_when {
            ReadWhen::Immediately => true,
            ReadWhen::Settled => {
                SystemTime::from(meta.last_modified) + self.settings.poll_interval <= SystemTime::now()
            }
            ReadWhen::Unchanged => match state.waiting.get_mut(key) {
                Some((seen, _)) if seen == entry => {
                    state.waiting.remove(key);
                    true
                }
                Some(seen) => {
                    *seen = (entry.to_string(), generation);
                    false
                }
                // A key over the limit is not recorded; a later listing records it once those waiting are read.
                None => {
                    if state.waiting.len() < UNCHANGED_WAITING {
                        state.waiting.insert(key.to_string(), (entry.to_string(), generation));
                    }
                    false
                }
            },
        }
    }

    /// Err says why the ledger could not be read, and changes nothing.
    fn completed(&self, generation: Generation) -> Result<(), String> {
        let now = Instant::now();
        let mut state = self.state();
        if self.settings.after_commit == AfterCommit::Keep {
            state.read.take_gone(&mut self.ledger.lock(), generation)?;
        }
        // A listing that started after a delete no longer sees what it deleted.
        state
            .committed
            .retain(|_, c| c.generation.is_none_or(|g| g >= generation));
        state.waiting.retain(|_, (_, seen)| *seen == generation);
        state.unreadable.retain(|_, r| r.generation == generation);
        // One lapsed and gone is never offered again.
        state
            .in_flight
            .retain(|_, f| f.until > now || f.generation == generation);
        Ok(())
    }

    /// Puts into the ledger what was committed since the last receive. Err, and nothing kept, when the
    /// ledger could not be written; a later receive tries again.
    fn keep_read(&self) -> Result<(), IoError> {
        let (to_keep, generation) = {
            let mut state = self.state();
            (std::mem::take(&mut state.read.to_keep), state.generation)
        };
        let entries = to_keep.iter().map(|(key, entry)| (key.as_str(), entry.as_str()));
        let Err(why) = self.ledger.lock().keep(entries, |_| generation) else {
            return Ok(());
        };
        self.state().read.put_back(to_keep);
        Err(self.failed(&why))
    }

    /// Deletes `key`, or moves it under the move prefix in place of the source's own, if it still holds `e_tag`, the
    /// version read. One gone was deleted by an earlier try, and is done, but for a move that did not reach its
    /// destination.
    async fn after_commit(&self, key: &str, e_tag: Option<&str>) -> Result<Change, String> {
        let path = Path::parse(key).map_err(|e| e.to_string())?;
        let to = match &self.settings.after_commit {
            AfterCommit::Move { prefix } => {
                let to = format!("{prefix}{}", key.strip_prefix(&self.prefix).unwrap_or(key));
                Some(Path::parse(&to).map_err(|e| format!("cannot move to {to:?}: {e}"))?)
            }
            _ => None,
        };
        match within(CHANGE_TIMEOUT, self.store.head(&path)).await? {
            Ok(meta) => {
                // Azure lists an ETag bare and answers a HEAD with it quoted.
                let bare = |t: &str| t.trim_matches('"').to_string();
                if e_tag.is_some() && meta.e_tag.as_deref().map(bare) != e_tag.map(bare) {
                    return Ok(Change::Replaced);
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                let Some(to) = to else { return Ok(Change::Done) };
                return match within(CHANGE_TIMEOUT, self.store.head(&to)).await? {
                    Ok(_) => Ok(Change::Done),
                    // Something else removed it, and no retry can move what is not there.
                    Err(e) => {
                        tracing::warn!(
                            name: "moved_away", target: "sources",
                            bucket = %self.bucket,
                            key,
                            error = %e,
                            "an object read was gone before it could be moved, and is not under the move prefix"
                        );
                        Ok(Change::Done)
                    }
                };
            }
            Err(e) => return Err(e.to_string()),
        }
        // A rename: a copy and a delete in a bucket, one call on a file server.
        let changed = match &to {
            Some(to) => within(COPY_TIMEOUT, self.store.rename(&path, to)).await?,
            None => within(CHANGE_TIMEOUT, self.store.delete(&path)).await?,
        };
        changed.map_err(|e| e.to_string())?;
        Ok(Change::Done)
    }

    /// Deletes or moves each of `objects`, each a key and the ETag read, as [`Listing::after_commit`] does,
    /// [`CHANGES_AT_ONCE`] at a time. Answers what each did, in the order given.
    fn change(&self, objects: &[(String, Option<String>)]) -> Vec<Result<Change, String>> {
        let changes = objects
            .iter()
            .map(|(key, e_tag)| self.after_commit(key, e_tag.as_deref()));
        let changes = futures_util::stream::iter(changes).buffered(CHANGES_AT_ONCE);
        self.runtime.block_on(changes.collect())
    }
}

/// Whether `modified` is before `since`. A time with no fraction of a second is from a store that keeps none, so it
/// counts as before only if its whole second is: an object written in the second the source started is read.
fn before(modified: SystemTime, since: SystemTime) -> bool {
    match modified.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(at) if at.subsec_nanos() == 0 => modified + Duration::from_secs(1) <= since,
        _ => modified < since,
    }
}

/// Why a listing failed. A key the store cannot parse fails every listing, so its error, which names the key, says so.
fn listing_failed(e: &object_store::Error) -> String {
    match e {
        object_store::Error::InvalidPath { .. } => {
            format!("{e}; the prefix cannot be listed until that key is renamed or removed")
        }
        _ => e.to_string(),
    }
}

impl Queue for Listing {
    fn name(&self) -> &str {
        &self.bucket
    }

    /// What the listing under way has found, walking it further if need be; or, with none under way and one due, what
    /// a new listing finds. Otherwise waits until one is due, up to `wait` or until the source closes, and answers
    /// nothing.
    fn receive(&self, max: usize, wait: Duration, visibility: Duration) -> Result<Vec<Message>, IoError> {
        let offered = self.offer(max, visibility)?;
        if !offered.is_empty() {
            return Ok(offered);
        }
        let state = self.state();
        let due = state.last_listing.map(|at| at + self.settings.poll_interval);
        let now = Instant::now();
        if state.pages.is_none()
            && let Some(due) = due.filter(|due| *due > now)
        {
            let _ = self
                .stopped
                .wait_timeout_while(state, wait.min(due - now), |s| !s.stopping);
            return Ok(Vec::new());
        }
        drop(state);
        loop {
            let more = self.pull(max)?;
            let offered = self.offer(max, visibility)?;
            if !offered.is_empty() || !more {
                return Ok(offered);
            }
        }
    }

    /// In flight for `visibility` from now; zero offers it again on the next listing, a lapse unless the source is
    /// closing.
    fn extend(&self, handles: &[String], visibility: Duration) -> Vec<(String, String)> {
        let until = Instant::now() + visibility;
        let mut state = self.state();
        // Shown again as the source closes, it is forgotten rather than lapsed.
        let forget = visibility.is_zero() && state.stopping;
        // One no longer in flight is committed or forgotten: nothing is left to extend.
        for handle in handles {
            if forget {
                state.in_flight.remove(handle);
            } else if let Some(f) = state.in_flight.get_mut(handle) {
                f.until = until;
            }
        }
        Vec::new()
    }

    /// Under `Keep`, puts the object into the ledger and answers false, as nothing is left to delete; otherwise answers
    /// true.
    fn record(&self, handle: &str) -> bool {
        if self.settings.after_commit != AfterCommit::Keep {
            return true;
        }
        let mut state = self.state();
        // One no longer in flight lapsed and went from the bucket: nothing is left to keep.
        if let Some(f) = state.in_flight.remove(handle) {
            state.read.keep(handle.to_string(), f.entry);
        }
        false
    }

    /// Deletes or moves each.
    fn delete(&self, handles: &[String]) -> Vec<(String, String)> {
        let objects: Vec<(String, Option<String>)> = {
            let state = self.state();
            let e_tag = |h| match (state.in_flight.get(h), state.committed.get(h)) {
                (Some(f), _) => f.e_tag.clone(),
                (None, Some(c)) => c.e_tag.clone(),
                (None, None) => None,
            };
            handles.iter().map(|h| (h.clone(), e_tag(h))).collect()
        };
        let changed = self.change(&objects);
        let mut failed = Vec::new();
        let mut state = self.state();
        for ((handle, e_tag), done) in objects.into_iter().zip(changed) {
            state.in_flight.remove(&handle);
            let generation = match &done {
                Ok(Change::Done) => Some(state.generation),
                Ok(Change::Replaced) => {
                    // The next listing finds the version that replaced it.
                    state.committed.remove(&handle);
                    continue;
                }
                Err(_) => None,
            };
            state.committed.insert(handle.clone(), Committed { generation, e_tag });
            if let Err(why) = done {
                failed.push((handle, why));
            }
        }
        failed
    }

    fn take_progress(&self) -> Option<Progress> {
        self.state().read.take_progress()
    }

    fn resume(&self, from: Progress) -> Result<(), IoError> {
        let marks = (from.added.iter().step_by(MARK_EVERY)).filter_map(|kept| Path::parse(&kept.item).ok());
        self.state().marks.extend(marks);
        let added: HashMap<String, String> = (from.added.into_iter())
            .map(|LedgerEntry { item, entry }| (item, stored_version(entry)))
            .collect();
        // A source switched to a mode that keeps no ledger ignores the ledger it resumed with. It reads again what the
        // ledger held.
        if self.settings.after_commit.keeps_ledger() {
            let added = added.iter().map(|(key, entry)| (key.as_str(), entry.as_str()));
            (self.ledger.lock())
                .keep(added, |_| Generation::default())
                .map_err(|why| self.failed(&why))?;
        }
        let mut state = self.state();
        if let Some(cursor) = from.cursor.filter(|_| self.settings.start == ListStart::New) {
            state.started = true;
            // A cursor that names no time, `listed`, is a source whose ledger holds what its start skipped.
            state.since = parse_time(&cursor);
        }
        Ok(())
    }

    /// A listing under way stops at its next page, and fails; a receive waiting for the next answers at once.
    fn stop(&self) {
        self.state().stopping = true;
        self.stopped.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions, PutOptions, PutPayload,
        PutResult,
    };

    use super::*;
    use crate::io::PAYLOAD_RESERVE;
    use crate::io::Source;
    use crate::io::framing::Framing;
    use crate::io::object_source::{Contents, ObjectSource};
    use crate::memory_bank::MemoryBank;

    impl Listing {
        fn read_when(mut self, read_when: ReadWhen) -> Listing {
            self.settings.read_when = read_when;
            self
        }
    }

    /// Settings that list every `poll_interval` and read each object as soon as it shows.
    fn settings(poll_interval: Duration, start: ListStart, after_commit: AfterCommit) -> Settings {
        Settings {
            poll_interval,
            start,
            after_commit,
            read_when: ReadWhen::Immediately,
            connections: 1,
        }
    }

    /// A bank no test listing fills.
    fn sources() -> Arc<MemoryBank> {
        MemoryBank::new(1 << 30)
    }

    /// A folder of its own for a listing's ledger.
    fn ledgers() -> std::path::PathBuf {
        crate::io::ledger::tests::folder("listing")
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// The cursor of a source that started from new by recording its first listing in its ledger as read, as builds
    /// before the start time was kept did: it reads everything its ledger does not hold.
    const LISTED: &str = "listed";

    /// Past the millisecond an object was written in, which a source that starts in it reads: a cursor keeps its
    /// start to the millisecond.
    const NEXT_MILLISECOND: Duration = Duration::from_millis(2);

    struct Setup {
        store: Arc<InMemory>,
        runtime: Arc<tokio::runtime::Runtime>,
    }

    impl Setup {
        fn new() -> Setup {
            Setup {
                store: Arc::new(InMemory::new()),
                runtime: crate::io::objects::runtime().unwrap(),
            }
        }

        fn put(&self, key: &str, body: &str) {
            let path = Path::parse(key).unwrap();
            let put = self.store.put(&path, PutPayload::from(body.to_string()));
            self.runtime.block_on(put).unwrap();
        }

        fn remove(&self, key: &str) {
            self.runtime
                .block_on(self.store.delete(&Path::parse(key).unwrap()))
                .unwrap();
        }

        fn exists(&self, key: &str) -> bool {
            let path = Path::parse(key).unwrap();
            self.runtime.block_on(self.store.head(&path)).is_ok()
        }

        /// Lists on every receive that finds nothing waiting.
        fn listing(&self, prefix: &str, start: ListStart, after_commit: AfterCommit) -> Listing {
            Listing::new(
                self.store.clone(),
                "logs",
                prefix,
                settings(Duration::ZERO, start, after_commit),
                self.runtime.clone(),
                &sources(),
                &ledgers(),
            )
            .unwrap()
        }
    }

    /// The keys one receive hands out, sorted.
    fn receive(listing: &Listing) -> Vec<String> {
        let mut keys: Vec<String> = listing
            .receive(100, Duration::ZERO, HOUR)
            .unwrap()
            .into_iter()
            .map(|m| {
                let objects = m.objects.unwrap();
                assert_eq!(objects.len(), 1);
                assert_eq!((objects[0].bucket.as_str(), &objects[0].key), ("logs", &m.handle));
                m.handle
            })
            .collect();
        keys.sort();
        keys
    }

    /// Records each of `handles` as the object source does once committed, and deletes those still to delete.
    fn commit(listing: &Listing, handles: &[String]) -> Vec<(String, String)> {
        let to_delete: Vec<String> = handles.iter().filter(|h| listing.record(h)).cloned().collect();
        listing.delete(&to_delete)
    }

    fn handles(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| k.to_string()).collect()
    }

    fn items(progress: &Progress) -> Vec<&str> {
        progress.added.iter().map(|e| e.item.as_str()).collect()
    }

    #[test]
    fn a_new_object_is_read_once() {
        let s = Setup::new();
        s.put("a", "1");
        s.put("b", "2");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        assert_eq!(receive(&listing), ["a", "b"]);
        assert!(receive(&listing).is_empty(), "in flight");
        assert!(commit(&listing, &handles(&["a", "b"])).is_empty());
        let progress = listing.take_progress().unwrap();
        assert_eq!((progress.cursor.as_deref(), items(&progress)), (None, vec!["a", "b"]));
        assert!(
            progress
                .added
                .iter()
                .all(|e| e.entry.len() <= crate::heartbeat::MAX_LEDGER_ENTRY)
        );
        assert!(receive(&listing).is_empty(), "in the ledger");
        assert_eq!(listing.take_progress(), None);
    }

    #[test]
    fn a_changed_object_is_read_again() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        assert_eq!(receive(&listing), ["a"]);
        commit(&listing, &handles(&["a"]));
        let first = listing.take_progress().unwrap().added;
        s.put("a", "2");
        assert_eq!(receive(&listing), ["a"]);
        commit(&listing, &handles(&["a"]));
        let second = listing.take_progress().unwrap();
        assert_eq!(items(&second), ["a"]);
        assert_ne!(second.added[0].entry, first[0].entry);
    }

    #[test]
    fn a_gone_object_leaves_the_ledger_only_after_a_completed_listing() {
        let s = Setup::new();
        s.put("a", "1");
        s.put("b", "2");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        receive(&listing);
        commit(&listing, &handles(&["a", "b"]));
        listing.take_progress();
        s.remove("a");
        assert!(receive(&listing).is_empty());
        let progress = listing.take_progress().unwrap();
        assert_eq!((progress.removed, progress.added), (handles(&["a"]), Vec::new()));

        // An object held in flight is not gone while it is read.
        s.put("c", "3");
        assert_eq!(receive(&listing), ["c"]);
        s.remove("c");
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress(), None);
    }

    /// A listing that fails says nothing of what it did not see.
    #[test]
    fn a_failed_listing_removes_nothing() {
        let s = Setup::new();
        s.put("a", "1");
        let throttle = object_store::throttle::ThrottleConfig {
            wait_list_per_entry: Duration::from_millis(500),
            ..Default::default()
        };
        let slow = object_store::throttle::ThrottledStore::new(s.store.clone(), throttle);
        let listing = Listing {
            page_timeout: Duration::from_millis(50),
            ..Listing::new(
                Arc::new(slow),
                "logs",
                "",
                settings(Duration::ZERO, ListStart::Everything, AfterCommit::Keep),
                s.runtime.clone(),
                &sources(),
                &ledgers(),
            )
            .unwrap()
        };
        listing
            .resume(Progress {
                cursor: Some(LISTED.to_string()),
                added: vec![LedgerEntry {
                    item: "gone".to_string(),
                    entry: "{}".to_string(),
                }],
                removed: Vec::new(),
            })
            .unwrap();
        let failed = listing.receive(100, Duration::ZERO, HOUR).unwrap_err();
        assert!(failed.message.contains("no answer"), "{}", failed.message);
        assert_eq!(listing.take_progress(), None);
    }

    /// Over the keys `in/00000` on and two outside the prefix, listed over `connections`.
    fn many(s: &Setup, keys: usize, connections: usize) -> Listing {
        s.put("before", "0");
        s.put("on", "0");
        for at in 0..keys {
            s.put(&format!("in/{at:05}"), "1");
        }
        let mut listing = s.listing("in/", ListStart::Everything, AfterCommit::Keep);
        listing.settings.connections = connections;
        listing
    }

    #[test]
    fn a_listing_in_ranges_lists_every_key_once() {
        const KEYS: usize = 3000;
        let s = Setup::new();
        let listing = many(&s, KEYS, 4);
        let every = |step: usize| (0..KEYS).step_by(step).map(|at| format!("in/{at:05}"));
        for marks in [
            Vec::new(),
            every(100).collect(),
            every(100).rev().collect(),
            every(1).collect(),
            // No key is at a mark, and some marks are past every key.
            every(50).map(|key| format!("{key}-gone")).collect(),
            (0..100).map(|at| format!("later/{at}")).collect(),
        ] {
            let marks = marks.iter().map(|key| Path::parse(key).unwrap()).collect();
            let listed = listing.pages(marks).map(|meta| meta.unwrap().location.to_string());
            let mut listed: Vec<String> = s.runtime.block_on(listed.collect());
            listed.sort_unstable();
            assert!(listed.iter().cloned().eq(every(1)), "{} keys", listed.len());
        }
    }

    #[test]
    fn a_listing_is_split_at_the_keys_the_last_one_or_the_ledger_marked() {
        const KEYS: usize = 25 * MARK_EVERY;
        let s = Setup::new();
        let first = many(&s, KEYS, 4);
        let found = first.receive(KEYS, Duration::ZERO, HOUR).unwrap();
        assert_eq!(found.len(), KEYS);
        assert_eq!(first.state().marks.len(), 25);
        for message in &found {
            assert!(!first.record(&message.handle));
        }
        let progress = first.take_progress().unwrap();
        assert!(receive(&first).is_empty(), "the end of the first listing");

        let mut next = s.listing("in/", ListStart::Everything, AfterCommit::Keep);
        next.settings.connections = 4;
        next.resume(progress).unwrap();
        assert_eq!(next.state().marks.len(), 25);
        for listing in [&first, &next] {
            s.put("in/12345", "changed");
            s.put("in/99999", "new");
            assert_eq!(receive(listing), ["in/12345", "in/99999"]);
            // Every key was seen, so none is gone.
            assert!(receive(listing).is_empty());
            assert_eq!(listing.take_progress(), None);
            s.remove("in/99999");
        }
        s.remove("in/20000");
        assert!(receive(&first).is_empty());
        assert_eq!(first.take_progress().unwrap().removed, ["in/20000"]);
    }

    /// The keys of a bucket, which lists them in the order of their bytes. A key's [`Path`] has no `/` at its start.
    #[derive(Debug)]
    struct Keys(std::collections::BTreeSet<String>);

    impl Keys {
        fn after(&self, offset: &str) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            let keys: Vec<_> = (self.0.iter().filter(|key| key.as_str() > offset))
                .map(|key| {
                    Ok(ObjectMeta {
                        location: Path::parse(key)?,
                        last_modified: SystemTime::UNIX_EPOCH.into(),
                        size: 1,
                        e_tag: None,
                        version: None,
                    })
                })
                .collect();
            stream::iter(keys).boxed()
        }
    }

    impl std::fmt::Display for Keys {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Keys")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Keys {
        fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.after("")
        }

        fn list_with_offset(
            &self,
            _: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.after(offset.as_ref())
        }

        async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> object_store::Result<PutResult> {
            unreachable!("only lists")
        }

        async fn put_multipart_opts(
            &self,
            _: &Path,
            _: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            unreachable!("only lists")
        }

        async fn get_opts(&self, _: &Path, _: GetOptions) -> object_store::Result<GetResult> {
            unreachable!("only lists")
        }

        fn delete_stream(
            &self,
            _: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            unreachable!("only lists")
        }

        async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
            unreachable!("only lists")
        }

        async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
            unreachable!("only lists")
        }
    }

    #[test]
    fn a_listing_in_ranges_misses_no_key_after_one_that_starts_with_a_slash() {
        let s = Setup::new();
        let mut listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        listing.settings.connections = 4;
        // `!` and `-` come before `/`; `00`, `1` and `app` come after it.
        let mut expected: Vec<String> = ["!early", "-early", "00", "1"].map(String::from).to_vec();
        expected.extend((0..3000).map(|at| format!("app/{at:05}")));
        let mut keys = std::collections::BTreeSet::from_iter(expected.iter().cloned());
        keys.extend((0..30).map(|at| format!("/old/{at}")));
        listing.store = Arc::new(Keys(keys));
        for marked in [&expected, &vec!["zz".to_string(); 30]] {
            let marks = marked.iter().map(|key| Path::parse(key).unwrap()).collect();
            let listed = listing.pages(marks).map(|meta| meta.unwrap().location.to_string());
            let mut listed: Vec<String> = s.runtime.block_on(listed.collect());
            listed.retain(|key| !key.starts_with("old/"));
            listed.sort_unstable();
            assert!(listed == expected, "{} of {} keys", listed.len(), expected.len());
        }
    }

    #[test]
    fn a_listing_whose_walk_ends_early_fails() {
        let s = Setup::new();
        let listing = many(&s, 3000, 4);
        let marks = (0..3000).step_by(100).map(|at| Path::from(format!("in/{at:05}")));
        let mut pages = listing.pages(marks.collect());
        // Its runtime ends with the walk under way, as a panic would end it.
        let Setup { store: _, runtime } = s;
        runtime.block_on(pages.next()).unwrap().unwrap();
        drop(listing);
        Arc::try_unwrap(runtime).unwrap().shutdown_background();
        let last = crate::io::objects::runtime()
            .unwrap()
            .block_on(pages.collect::<Vec<_>>());
        assert!(last.last().unwrap().is_err());
    }

    #[test]
    fn a_prefix_matches_part_of_a_segment() {
        let s = Setup::new();
        s.put("logs/2024-01.json", "1");
        s.put("logs/2024/02.json", "2");
        s.put("logs/2025-01.json", "3");
        s.put("logs2024", "4");
        s.put("logs/2024-empty", "");
        let listing = s.listing("logs/2024", ListStart::Everything, AfterCommit::Keep);
        assert_eq!(receive(&listing), ["logs/2024-01.json", "logs/2024/02.json"]);
        let whole = s.listing("logs", ListStart::Everything, AfterCommit::Keep);
        assert_eq!(receive(&whole).len(), 4);
    }

    /// A start from new reads only what is modified after the source started, whatever it does after commit, and keeps
    /// none of what it skipped. Its start goes to the leader as its cursor, so a later assigned worker starts there
    /// too.
    #[test]
    fn a_start_from_new_reads_only_what_arrives_after_the_source_started() {
        let s = Setup::new();
        s.put("old", "1");
        std::thread::sleep(NEXT_MILLISECOND);
        for after_commit in [AfterCommit::Keep, AfterCommit::Delete] {
            let listing = s.listing("", ListStart::New, after_commit.clone());
            assert!(receive(&listing).is_empty());
            let cursor = listing.take_progress().unwrap();
            assert!(cursor.added.is_empty(), "the old object is not kept");
            assert!(parse_time(cursor.cursor.as_deref().unwrap()).is_some());
            s.put("new", "2");
            assert_eq!(receive(&listing), ["new"]);
            assert!(!listing.ledger.lock().opened(), "nothing kept");

            let later = s.listing("", ListStart::New, after_commit);
            later.resume(cursor).unwrap();
            assert_eq!(receive(&later), ["new"]);
            s.remove("new");
        }

        // Resumed from a source that recorded its first listing in its ledger, everything it does not hold is new.
        let resumed = s.listing("", ListStart::New, AfterCommit::Keep);
        resumed
            .resume(Progress {
                cursor: Some(LISTED.to_string()),
                ..Progress::default()
            })
            .unwrap();
        s.put("new", "2");
        assert_eq!(receive(&resumed), ["new", "old"]);
    }

    #[test]
    fn a_source_changed_to_start_from_everything_reads_what_is_older_than_its_start() {
        let s = Setup::new();
        s.put("old", "1");
        std::thread::sleep(NEXT_MILLISECOND);
        let new = s.listing("", ListStart::New, AfterCommit::Keep);
        assert!(receive(&new).is_empty());
        let everything = s.listing("", ListStart::Everything, AfterCommit::Keep);
        everything.resume(new.take_progress().unwrap()).unwrap();
        assert_eq!(receive(&everything), ["old"]);
    }

    #[test]
    fn a_resumed_listing_skips_what_its_ledger_holds() {
        let s = Setup::new();
        s.put("a", "1");
        s.put("b", "2");
        let first = s.listing("", ListStart::Everything, AfterCommit::Keep);
        assert_eq!(receive(&first), ["a", "b"]);
        commit(&first, &handles(&["a"]));
        let progress = first.take_progress().unwrap();

        let next = s.listing("", ListStart::Everything, AfterCommit::Keep);
        next.resume(progress).unwrap();
        assert_eq!(receive(&next), ["b"]);
    }

    /// More objects than a bank of [`SMALL`] could hold the keys of.
    const MANY: usize = 2000;

    /// A bank too small for the keys of [`MANY`] objects.
    const SMALL: usize = 16 * 1024;

    /// A listing that keeps after commit, its ledger in `ledgers`.
    fn kept_in(s: &Setup, ledgers: &std::path::Path) -> Listing {
        let settings = settings(Duration::ZERO, ListStart::Everything, AfterCommit::Keep);
        Listing::new(
            s.store.clone(),
            "logs",
            "",
            settings,
            s.runtime.clone(),
            &sources(),
            ledgers,
        )
        .unwrap()
    }

    /// A folder no ledger can be made in until [`writable`] is called on it: a file stands in its place.
    fn unwritable() -> std::path::PathBuf {
        let folder = ledgers();
        std::fs::write(&folder, "").unwrap();
        folder
    }

    fn writable(folder: &std::path::Path) {
        std::fs::remove_file(folder).unwrap();
    }

    /// A ledger holds its reserve of the sources' bank and borrows nothing, so it keeps however many objects are read.
    #[test]
    fn a_ledger_keeps_more_than_the_sources_bank_could_hold() {
        let s = Setup::new();
        let keys: Vec<String> = (0..MANY).map(|i| format!("k{i:04}")).collect();
        for key in &keys {
            s.put(key, "1");
        }
        let sources = MemoryBank::new(SMALL);
        let settings = settings(Duration::ZERO, ListStart::Everything, AfterCommit::Keep);
        let listing = Listing::new(
            s.store.clone(),
            "logs",
            "",
            settings,
            s.runtime.clone(),
            &sources,
            &ledgers(),
        )
        .unwrap();
        assert_eq!(listing.receive(usize::MAX, Duration::ZERO, HOUR).unwrap().len(), MANY);
        assert!(commit(&listing, &keys).is_empty());
        assert!(receive(&listing).is_empty(), "kept as read");
        assert_eq!(sources.borrowed(), 0);
        assert!(listing.state().read.to_keep.is_empty());
        for key in &keys {
            s.remove(key);
        }
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress().unwrap().removed.len(), MANY);
    }

    fn resumed(n: usize) -> Progress {
        let added = (0..n)
            .map(|i| LedgerEntry {
                item: format!("k{i:04}"),
                entry: "{}".to_string(),
            })
            .collect();
        Progress {
            cursor: None,
            added,
            removed: Vec::new(),
        }
    }

    /// A listing that finds more keys gone than one batch hands the leader one batch, and the next receive the rest.
    #[test]
    fn keys_gone_past_one_batch_are_handed_on_by_later_receives() {
        let s = Setup::new();
        let listing = kept_in(&s, &ledgers());
        listing.resume(resumed(crate::io::ledger::GONE_AT_ONCE + 5)).unwrap();
        assert!(receive(&listing).is_empty());
        let first = listing.take_progress().unwrap().removed.len();
        assert_eq!(first, crate::io::ledger::GONE_AT_ONCE);
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress().unwrap().removed.len(), 5, "the rest");
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress(), None);
        assert!(listing.state().read.draining.is_none());
    }

    #[test]
    fn a_resumed_ledger_is_kept_however_large() {
        let s = Setup::new();
        let listing = kept_in(&s, &ledgers());
        let mut first = resumed(MANY);
        let rest = Progress {
            added: first.added.split_off(MANY / 2),
            ..Progress::default()
        };
        listing.resume(first).unwrap();
        listing.resume(rest).unwrap();
        assert!(listing.state().read.to_keep.is_empty());
        for key in ["k0000", "k1999"] {
            assert!(listing.ledger.lock().holds(key, "{}").unwrap(), "{key}");
        }
    }

    /// A source switched from `keep` to deleting reads again what its old ledger held, and keeps no ledger.
    #[test]
    fn a_source_switched_to_delete_leaves_its_old_ledger_behind() {
        let s = Setup::new();
        s.put("k0000", "1");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Delete);
        listing.resume(resumed(1)).unwrap();
        assert!(!listing.ledger.lock().opened());
        assert_eq!(receive(&listing), ["k0000"]);
    }

    /// An offer whose ledger cannot be read hands out every object it marked in flight, and the object it was checking
    /// waits for the next receive.
    #[test]
    fn a_ledger_that_cannot_be_read_strands_no_object() {
        let s = Setup::new();
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        listing.resume(resumed(1)).unwrap();
        let found = |key: &str| Found {
            key: key.to_string(),
            entry: "{}".to_string(),
            e_tag: None,
            version: None,
        };
        listing.state().found.extend([found("a"), found("b")]);
        crate::io::ledger::tests::break_reads(&listing.ledger.lock());
        assert!(listing.offer(100, HOUR).is_err());
        let state = listing.state();
        assert!(state.in_flight.is_empty());
        assert_eq!(state.found.len(), 2, "both wait");
        drop(state);
        crate::io::ledger::tests::mend(&listing.ledger.lock());
        assert_eq!(listing.offer(100, HOUR).unwrap().len(), 2);
    }

    /// A resume whose ledger cannot be written fails, to be tried again.
    #[test]
    fn a_resumed_ledger_that_cannot_be_written_fails_the_resume() {
        let s = Setup::new();
        let folder = unwritable();
        let failed = kept_in(&s, &folder).resume(resumed(1)).unwrap_err();
        assert!(!failed.is_rejection(), "tried again");
        assert!(failed.message.contains("ledger"), "{}", failed.message);
        writable(&folder);
    }

    /// A key waiting for the ledger to be written is not read again while it waits.
    #[test]
    fn a_key_waiting_for_the_ledger_is_not_found_again() {
        let s = Setup::new();
        s.put("a", "1");
        let folder = unwritable();
        let listing = kept_in(&s, &folder).read_when(ReadWhen::Unchanged);
        assert!(receive(&listing).is_empty(), "seen once");
        assert_eq!(receive(&listing), ["a"]);
        assert!(commit(&listing, &handles(&["a"])).is_empty());
        assert!(listing.receive(100, Duration::ZERO, HOUR).is_err());
        let state = listing.state();
        assert_eq!(state.read.to_keep.len(), 1, "not written yet");
        assert!(state.found.is_empty() && state.waiting.is_empty());
        drop(state);
        writable(&folder);
    }

    /// What a receive could not write to the ledger, a later receive writes, and the object is read once.
    #[test]
    fn a_ledger_that_cannot_be_written_keeps_what_was_read_on_a_later_receive() {
        let s = Setup::new();
        s.put("a", "1");
        let folder = unwritable();
        let listing = kept_in(&s, &folder);
        assert_eq!(receive(&listing), ["a"]);
        assert!(commit(&listing, &handles(&["a"])).is_empty());
        assert!(listing.receive(100, Duration::ZERO, HOUR).is_err());
        assert_eq!(listing.state().read.to_keep.len(), 1, "not written yet");
        writable(&folder);
        assert!(receive(&listing).is_empty(), "committed, so not read again");
        assert!(listing.state().read.to_keep.is_empty());
        assert!(listing.ledger.lock().opened(), "kept once it can be written");
    }

    /// An object committed while a listing walks, and not yet in the ledger when that listing ends without finding it,
    /// is handed on as read; the next listing that misses it removes it.
    #[test]
    fn a_key_waiting_for_the_ledger_is_handed_on_though_gone() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = kept_in(&s, &ledgers());
        assert_eq!(receive(&listing), ["a"]);
        assert!(commit(&listing, &handles(&["a"])).is_empty());
        assert!(receive(&listing).is_empty());
        listing.take_progress();
        s.put("a", "2");
        assert_eq!(receive(&listing), ["a"]);
        s.remove("a");
        let ending = listing.state().generation.next();
        assert!(commit(&listing, &handles(&["a"])).is_empty());
        listing.completed(ending).unwrap();
        let progress = listing.take_progress().unwrap();
        assert_eq!((items(&progress), progress.removed.len()), (vec!["a"], 0));
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress().unwrap().removed, handles(&["a"]));
    }

    #[test]
    fn a_lapsed_object_is_offered_again() {
        let s = Setup::new();
        s.put("a", "1");
        s.put("b", "2");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        let offered = listing.receive(100, Duration::ZERO, Duration::from_millis(50)).unwrap();
        assert_eq!(offered.len(), 2);
        assert!(listing.extend(&handles(&["a"]), HOUR).is_empty());
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(receive(&listing), ["b"], "a was extended");
        assert!(listing.extend(&handles(&["a"]), Duration::ZERO).is_empty());
        assert_eq!(receive(&listing), ["a"], "shown again at once");
    }

    #[test]
    fn a_committed_object_is_deleted() {
        let s = Setup::new();
        s.put("in/a", "1");
        s.put("other", "2");
        let listing = s.listing("in/", ListStart::Everything, AfterCommit::Delete);
        assert_eq!(receive(&listing), ["in/a"]);
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());
        assert_eq!((s.exists("in/a"), s.exists("other")), (false, true));
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress(), None);
    }

    /// A listing walks only as far as a receive needs, and completes once a receive walks it to its end.
    #[test]
    fn a_listing_walks_only_as_far_as_it_reads() {
        let s = Setup::new();
        let keys: Vec<String> = (0..10).map(|i| format!("k{i:02}")).collect();
        for key in &keys {
            s.put(key, "1");
        }
        let listing = s.listing("", ListStart::Everything, AfterCommit::Delete);
        let mut read = Vec::new();
        while read.len() < keys.len() {
            let handles: Vec<String> = (listing.receive(3, Duration::ZERO, HOUR).unwrap().into_iter())
                .map(|m| m.handle)
                .collect();
            assert_eq!(handles.len(), 3.min(keys.len() - read.len()));
            assert!(listing.state().found.is_empty(), "nothing found beyond what was read");
            let ended = read.len() + handles.len() == keys.len();
            assert_eq!(
                listing.state().pages.is_none(),
                ended,
                "only the last receive walks to the end"
            );
            assert!(listing.delete(&handles).is_empty());
            read.extend(handles);
        }
        assert_eq!(read, keys);
    }

    /// A store that keeps no fraction of a second may have written an object in the second the source started, so
    /// that object is read; a finer time is compared as it is.
    #[test]
    fn an_object_from_the_second_a_source_started_is_read() {
        let since = parse_time("2026-12-06T04:00:00.500Z").unwrap();
        let at = |t: &str| parse_time(t).unwrap();
        assert!(!before(at("2026-12-06T04:00:00.000Z"), since));
        assert!(before(at("2026-12-06T03:59:59.000Z"), since));
        assert!(before(at("2026-12-06T04:00:00.499Z"), since));
        assert!(!before(at("2026-12-06T04:00:00.500Z"), since));
    }

    /// A walk that fails part way removes nothing from the ledger, and the next listing starts over without offering
    /// again what is in flight. A walk that ends removes what it did not see.
    #[test]
    fn a_walk_that_fails_part_way_starts_over() {
        let s = Setup::new();
        let keys: Vec<String> = (0..10).map(|i| format!("k{i:02}")).collect();
        for key in &keys {
            s.put(key, "1");
        }
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        let gone = LedgerEntry {
            item: "gone".to_string(),
            entry: "{}".to_string(),
        };
        (listing.resume(Progress {
            cursor: Some(LISTED.to_string()),
            added: vec![gone],
            removed: Vec::new(),
        }))
        .unwrap();
        let first: Vec<String> = (listing.receive(3, Duration::ZERO, HOUR).unwrap().into_iter())
            .map(|m| m.handle)
            .collect();
        assert_eq!(first, keys[..3]);
        listing.state().stopping = true;
        assert!(listing.receive(3, Duration::ZERO, HOUR).is_err());
        listing.state().stopping = false;
        assert!(
            listing.ledger.lock().holds("gone", "{}").unwrap(),
            "a failed walk removes nothing"
        );
        assert_eq!(
            receive(&listing),
            keys[3..],
            "the next listing starts over, skipping what is in flight"
        );
        assert!(
            !listing.ledger.lock().holds("gone", "{}").unwrap(),
            "a walk that ends removes what it did not see"
        );
    }

    /// How long each delete takes in [`a_commit_deletes_its_objects_side_by_side`].
    const SLOW_DELETE: Duration = Duration::from_millis(500);

    /// A commit of [`CHANGES_AT_ONCE`] objects deletes them side by side: one after another, they would take
    /// [`CHANGES_AT_ONCE`] times [`SLOW_DELETE`].
    #[test]
    fn a_commit_deletes_its_objects_side_by_side() {
        let s = Setup::new();
        let keys: Vec<String> = (0..CHANGES_AT_ONCE).map(|i| format!("k{i:02}")).collect();
        for key in &keys {
            s.put(key, "1");
        }
        let throttle = object_store::throttle::ThrottleConfig {
            wait_delete_per_call: SLOW_DELETE,
            ..Default::default()
        };
        let slow = object_store::throttle::ThrottledStore::new(s.store.clone(), throttle);
        let listing = Listing::new(
            Arc::new(slow),
            "logs",
            "",
            settings(Duration::ZERO, ListStart::Everything, AfterCommit::Delete),
            s.runtime.clone(),
            &sources(),
            &ledgers(),
        )
        .unwrap();
        assert_eq!(receive(&listing), keys);
        let started = Instant::now();
        assert!(listing.delete(&keys).is_empty());
        let took = started.elapsed();
        assert!(keys.iter().all(|k| !s.exists(k)));
        // Under four times one delete's time: one after another would take `CHANGES_AT_ONCE` times it.
        assert!(took < SLOW_DELETE * 4, "{took:?} for {} deletes", keys.len());
    }

    #[test]
    fn an_empty_object_is_deleted_unread_and_kept_unread() {
        let s = Setup::new();
        s.put("in/empty", "");
        let kept = s.listing("in/", ListStart::Everything, AfterCommit::Keep);
        assert!(receive(&kept).is_empty());
        assert!(s.exists("in/empty"));
        let deleting = s.listing("in/", ListStart::Everything, AfterCommit::Delete);
        assert!(receive(&deleting).is_empty());
        assert!(!s.exists("in/empty"));
    }

    #[test]
    fn a_committed_object_is_moved() {
        let s = Setup::new();
        s.put("in/a", "1");
        let listing = s.listing(
            "in/",
            ListStart::Everything,
            AfterCommit::Move {
                prefix: "archive/".to_string(),
            },
        );
        assert_eq!(receive(&listing), ["in/a"]);
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());
        assert_eq!((s.exists("in/a"), s.exists("archive/a")), (false, true));
        assert!(receive(&listing).is_empty());
        assert_eq!(listing.take_progress(), None);
    }

    /// A key gone and read again in one change is removed, then added: removals apply first.
    #[test]
    fn a_change_removes_before_it_adds() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        receive(&listing);
        commit(&listing, &handles(&["a"]));
        listing.take_progress();
        s.remove("a");
        receive(&listing);
        s.put("a", "2");
        assert_eq!(receive(&listing), ["a"]);
        commit(&listing, &handles(&["a"]));
        let progress = listing.take_progress().unwrap();
        assert_eq!((&progress.removed, items(&progress)), (&handles(&["a"]), vec!["a"]));

        // Gone before it was sent, an addition is never sent.
        s.put("b", "1");
        assert_eq!(receive(&listing), ["b"]);
        commit(&listing, &handles(&["b"]));
        s.remove("b");
        receive(&listing);
        let progress = listing.take_progress().unwrap();
        assert_eq!((progress.removed, progress.added), (handles(&["b"]), Vec::new()));
    }

    /// The keys one receive hands out, each in flight for `visibility`.
    fn receive_for(listing: &Listing, visibility: Duration) -> Vec<String> {
        let messages = listing.receive(100, Duration::ZERO, visibility).unwrap();
        messages.into_iter().map(|m| m.handle).collect()
    }

    /// Over `store`, which answers each listed object after `per_object`.
    fn slow(s: &Setup, per_object: Duration, start: ListStart, poll_interval: Duration) -> Listing {
        let throttle = object_store::throttle::ThrottleConfig {
            wait_list_per_entry: per_object,
            ..Default::default()
        };
        let slow = object_store::throttle::ThrottledStore::new(s.store.clone(), throttle);
        Listing::new(
            Arc::new(slow),
            "logs",
            "",
            settings(poll_interval, start, AfterCommit::Keep),
            s.runtime.clone(),
            &sources(),
            &ledgers(),
        )
        .unwrap()
    }

    #[test]
    fn an_object_that_lapses_too_often_is_kept_as_read() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        for _ in 0..MAX_LAPSES {
            assert_eq!(receive_for(&listing, Duration::ZERO), ["a"]);
        }
        assert!(receive_for(&listing, Duration::ZERO).is_empty(), "unreadable");
        assert_eq!(
            items(&listing.take_progress().unwrap()),
            ["a"],
            "kept by the leader too"
        );

        // Rewritten, it is read again from a count of none.
        s.put("a", "2");
        for _ in 0..MAX_LAPSES {
            assert_eq!(receive_for(&listing, Duration::ZERO), ["a"]);
        }
        assert!(receive(&listing).is_empty());
    }

    /// How many times `f` warns of a slow listing.
    fn slow_warnings(f: impl FnOnce()) -> usize {
        let said = crate::logs::said(f);
        said.iter().filter(|(_, _, name, _)| name == "listing_slow").count()
    }

    #[test]
    fn a_listing_longer_than_the_poll_interval_is_warned_of_until_one_is_not() {
        const KEYS: usize = 20;
        const PER_OBJECT: Duration = Duration::from_millis(25);
        let s = Setup::new();
        for at in 0..KEYS {
            s.put(&format!("{at:02}"), "1");
        }
        let mut listing = slow(&s, PER_OBJECT, ListStart::Everything, PER_OBJECT * 10);
        assert_eq!(slow_warnings(|| assert_eq!(receive(&listing).len(), KEYS)), 1);
        assert_eq!(
            slow_warnings(|| while listing.pull(100).unwrap() {}),
            0,
            "warned already"
        );
        listing.state().slow.as_mut().unwrap().clear();
        listing.store = s.store.clone();
        assert_eq!(
            slow_warnings(|| while listing.pull(100).unwrap() {}),
            1,
            "the last one was slow"
        );
        assert_eq!(slow_warnings(|| while listing.pull(100).unwrap() {}), 0);
        assert_eq!(listing.state().slow, None);
    }

    #[test]
    fn a_listing_slow_only_after_its_last_object_is_warned_of() {
        const POLL_INTERVAL: Duration = Duration::from_millis(50);
        let s = Setup::new();
        let mut listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        listing.settings.poll_interval = POLL_INTERVAL;
        let end = stream::once(async { tokio::time::sleep(POLL_INTERVAL * 2).await });
        listing.state().pages = Some(end.filter_map(|()| std::future::ready(None)).boxed());
        assert_eq!(slow_warnings(|| assert!(!listing.pull(100).unwrap())), 1);
    }

    #[test]
    fn a_listing_that_waits_for_its_objects_to_be_read_is_not_slow() {
        const POLL_INTERVAL: Duration = Duration::from_secs(1);
        let s = Setup::new();
        for key in ["a", "b", "c"] {
            s.put(key, "1");
        }
        let mut listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        listing.settings.poll_interval = POLL_INTERVAL;
        let warned = slow_warnings(|| {
            for key in ["a", "b", "c"] {
                assert_eq!(listing.receive(1, Duration::ZERO, HOUR).unwrap()[0].handle, key);
                std::thread::sleep(POLL_INTERVAL);
            }
            assert!(receive(&listing).is_empty());
        });
        assert_eq!(warned, 0);
    }

    /// The poll interval of a settled listing in these tests.
    const SETTLE: Duration = Duration::from_secs(2);

    fn settled(s: &Setup, after_commit: AfterCommit) -> Listing {
        Listing::new(
            s.store.clone(),
            "logs",
            "",
            settings(SETTLE, ListStart::Everything, after_commit),
            s.runtime.clone(),
            &sources(),
            &ledgers(),
        )
        .unwrap()
        .read_when(ReadWhen::Settled)
    }

    #[test]
    fn a_settled_listing_reads_an_object_once_unwritten_for_a_poll_interval() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = settled(&s, AfterCommit::Keep);
        assert!(receive(&listing).is_empty(), "just written");
        std::thread::sleep(SETTLE);
        s.put("a", "12");
        assert!(receive(&listing).is_empty(), "written again");
        std::thread::sleep(SETTLE);
        assert_eq!(receive(&listing), ["a"], "unwritten for a poll interval");
        assert!(listing.state().found.is_empty());
    }

    #[test]
    fn a_settled_listing_deletes_an_empty_object_once_unwritten_for_a_poll_interval() {
        let s = Setup::new();
        s.put("a", "");
        let listing = settled(&s, AfterCommit::Delete);
        assert!(receive(&listing).is_empty());
        assert!(s.exists("a"), "just written");
        std::thread::sleep(SETTLE);
        assert!(receive(&listing).is_empty());
        assert!(!s.exists("a"), "unwritten for a poll interval");
    }

    #[test]
    fn a_settled_object_whose_read_lapses_is_offered_on_the_next_listing() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = settled(&s, AfterCommit::Delete);
        std::thread::sleep(SETTLE);
        assert_eq!(receive(&listing), ["a"]);
        listing.extend(&handles(&["a"]), Duration::ZERO);
        std::thread::sleep(SETTLE);
        assert_eq!(receive(&listing), ["a"], "still unwritten");
    }

    #[test]
    fn an_unchanged_listing_reads_an_object_once_two_listings_find_it_the_same() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s
            .listing("", ListStart::Everything, AfterCommit::Keep)
            .read_when(ReadWhen::Unchanged);
        assert!(receive(&listing).is_empty(), "seen once");
        s.put("a", "12");
        assert!(receive(&listing).is_empty(), "changed since");
        assert_eq!(receive(&listing), ["a"], "the same twice");
        assert!(listing.state().waiting.is_empty(), "no longer waiting");
    }

    #[test]
    fn an_unchanged_object_whose_read_lapses_is_offered_on_the_next_listing() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s
            .listing("", ListStart::Everything, AfterCommit::Delete)
            .read_when(ReadWhen::Unchanged);
        assert!(receive(&listing).is_empty(), "seen once");
        assert_eq!(receive(&listing), ["a"]);
        assert!(receive(&listing).is_empty(), "in flight");
        listing.extend(&handles(&["a"]), Duration::ZERO);
        assert_eq!(receive(&listing), ["a"], "still the same");
    }

    #[test]
    fn an_unchanged_listing_deletes_an_empty_object_once_two_listings_find_it_the_same() {
        let s = Setup::new();
        s.put("a", "");
        let listing = s
            .listing("", ListStart::Everything, AfterCommit::Delete)
            .read_when(ReadWhen::Unchanged);
        assert!(receive(&listing).is_empty());
        assert!(s.exists("a"), "seen once");
        assert!(receive(&listing).is_empty());
        assert!(!s.exists("a"), "the same twice");
    }

    #[test]
    fn an_unchanged_listing_holds_a_bounded_number_waiting() {
        let s = Setup::new();
        let keys: Vec<String> = (0..=UNCHANGED_WAITING).map(|i| format!("k{i:05}")).collect();
        for key in &keys {
            s.put(key, "1");
        }
        let listing = s
            .listing("", ListStart::Everything, AfterCommit::Delete)
            .read_when(ReadWhen::Unchanged);
        let read = |listing: &Listing| listing.receive(usize::MAX, Duration::ZERO, HOUR).unwrap().len();
        assert_eq!(read(&listing), 0, "seen once");
        assert_eq!(listing.state().waiting.len(), UNCHANGED_WAITING);
        assert_eq!(read(&listing), UNCHANGED_WAITING, "those waiting, the same twice");
        assert_eq!(
            listing.state().waiting.len(),
            1,
            "the one over the limit, recorded once room was made"
        );
        assert_eq!(read(&listing), 1);
        assert_eq!(read(&listing), 0, "all in flight");
        assert_eq!(
            listing.state().waiting.len(),
            UNCHANGED_WAITING,
            "in flight and full, each still kept for a lapse"
        );
    }

    #[test]
    fn an_object_shown_again_too_often_is_left_in_the_bucket() {
        let s = Setup::new();
        s.put("in/a", "1");
        let listing = s.listing("in/", ListStart::Everything, AfterCommit::Delete);
        for _ in 0..MAX_LAPSES {
            assert_eq!(receive(&listing), ["in/a"]);
            listing.extend(&handles(&["in/a"]), Duration::ZERO);
        }
        assert!(receive(&listing).is_empty(), "unreadable");
        assert!(receive(&listing).is_empty(), "skipped while unchanged");
        assert!(s.exists("in/a"));

        s.put("in/a", "2");
        assert_eq!(receive(&listing), ["in/a"]);
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());
        assert!(!s.exists("in/a"));
    }

    #[test]
    fn an_object_shown_again_as_the_source_closes_has_not_lapsed() {
        let s = Setup::new();
        s.put("a", "1");
        let listing = s.listing("", ListStart::Everything, AfterCommit::Keep);
        for _ in 0..MAX_LAPSES - 1 {
            assert_eq!(receive_for(&listing, Duration::ZERO), ["a"]);
        }
        listing.state().stopping = true;
        listing.extend(&handles(&["a"]), Duration::ZERO);
        assert!(listing.state().in_flight.is_empty(), "forgotten");
    }

    /// What a failed listing found is not read, and the start of a source from new is fixed when it first lists.
    #[test]
    fn a_failed_listing_leaves_nothing_to_read() {
        let s = Setup::new();
        for key in ["a", "b", "c", "d"] {
            s.put(key, "1");
        }
        let listing = Arc::new(slow(&s, Duration::from_millis(100), ListStart::New, Duration::ZERO));
        let stopper = {
            let listing = listing.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(250));
                listing.stop();
            })
        };
        let failed = listing.receive(100, Duration::ZERO, HOUR).unwrap_err();
        stopper.join().unwrap();
        assert!(failed.message.contains("closing"), "{}", failed.message);
        assert!(listing.state().found.is_empty());
        let start = listing.take_progress().unwrap().cursor;
        assert!(start.is_some());

        // Reopened, as no source is but in this test, so the next listing completes from the same start.
        listing.state().stopping = false;
        assert!(receive(&listing).is_empty(), "all were there at the start");
        assert_eq!(listing.take_progress(), None);
    }

    #[test]
    fn stopping_ends_a_listing_and_a_wait() {
        let s = Setup::new();
        for i in 0..20 {
            s.put(&format!("k{i:02}"), "1");
        }
        let listing = Arc::new(slow(&s, Duration::from_millis(100), ListStart::Everything, HOUR));
        let stop_after = |listing: &Arc<Listing>| {
            let listing = listing.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(150));
                listing.stop();
            })
        };
        let started = Instant::now();
        let stopper = stop_after(&listing);
        assert!(listing.receive(100, Duration::ZERO, HOUR).is_err());
        stopper.join().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1), "stopped between pages");
        assert_eq!(listing.take_progress(), None, "a stopped listing removes nothing");

        // A receive waiting for the next listing.
        listing.state().stopping = false;
        let started = Instant::now();
        let stopper = stop_after(&listing);
        assert!(listing.receive(100, HOUR, HOUR).unwrap().is_empty());
        stopper.join().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1), "woken");
    }

    #[test]
    fn an_object_replaced_since_its_read_is_not_deleted() {
        let s = Setup::new();
        s.put("in/a", "1");
        let listing = s.listing("in/", ListStart::Everything, AfterCommit::Delete);
        assert_eq!(receive(&listing), ["in/a"]);
        s.put("in/a", "2");
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());
        assert!(s.exists("in/a"));
        assert_eq!(receive(&listing), ["in/a"], "the new version is read");
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());
        assert!(!s.exists("in/a"));
    }

    #[test]
    fn a_move_retried_after_its_source_is_gone_is_done() {
        let s = Setup::new();
        s.put("in/a", "1");
        s.put("in/b", "1");
        let listing = s.listing(
            "in/",
            ListStart::Everything,
            AfterCommit::Move {
                prefix: "archive/".to_string(),
            },
        );
        assert_eq!(receive(&listing), ["in/a", "in/b"]);
        // A try whose answer was lost: copied and deleted.
        s.put("archive/a", "1");
        s.remove("in/a");
        assert!(commit(&listing, &handles(&["in/a"])).is_empty());

        // Gone, and never copied: nothing is left to move, so no retry is asked for.
        s.remove("in/b");
        assert!(commit(&listing, &handles(&["in/b"])).is_empty());
    }

    #[test]
    fn a_key_the_store_cannot_parse_is_named() {
        let source = Path::parse("in/a//b").unwrap_err();
        let why = listing_failed(&object_store::Error::InvalidPath { source });
        assert!(why.contains("\"in/a//b\""), "{why}");
        assert!(why.contains("renamed or removed"), "{why}");
    }

    /// A source reading what `listing` offers from the setup's store, line by line.
    fn source(s: &Setup, listing: Listing) -> ObjectSource {
        let store: Arc<dyn ObjectStore> = s.store.clone();
        ObjectSource::new(
            Arc::new(listing),
            Box::new(move |_: &str| Ok(store.clone())),
            s.runtime.clone(),
            Contents::frames(Framing::Lines),
            HOUR,
            &MemoryBank::new(0),
            PAYLOAD_RESERVE,
        )
        .unwrap()
    }

    /// The lines of the polls from the first that reads any up to the next that reads none, each committed. A poll
    /// that reaches its deadline ends mid-object.
    fn read_lines(source: &mut ObjectSource) -> Vec<String> {
        let mut lines = Vec::new();
        for _ in 0..20 {
            let batch = crate::io::next_batch_id();
            let records = source
                .poll_batch(batch, 1000, 1 << 20, Duration::from_millis(50))
                .unwrap();
            if records.is_empty() {
                if lines.is_empty() {
                    continue;
                }
                break;
            }
            source.commit(&[batch]).unwrap();
            lines.extend(
                records
                    .into_iter()
                    .map(|r| String::from_utf8(r.bytes().unwrap().to_vec()).unwrap()),
            );
        }
        lines
    }

    #[test]
    fn a_grown_object_is_read_whole_again() {
        let s = Setup::new();
        s.put("a", "a\nb");
        let mut source = source(&s, s.listing("", ListStart::Everything, AfterCommit::Keep));
        assert_eq!(
            read_lines(&mut source),
            ["a", "b"],
            "a last line with no newline is read"
        );
        s.put("a", "a\nb\nc\n");
        assert_eq!(read_lines(&mut source), ["a", "b", "c"]);
        assert!(read_lines(&mut source).is_empty());
    }

    #[test]
    fn a_rewritten_object_is_read_whole() {
        let s = Setup::new();
        s.put("a", "a\nb\n");
        let mut source = source(&s, s.listing("", ListStart::Everything, AfterCommit::Keep));
        assert_eq!(read_lines(&mut source), ["a", "b"]);
        s.put("a", "x\n");
        assert_eq!(read_lines(&mut source), ["x"]);
        assert!(read_lines(&mut source).is_empty());
    }

    /// A build that read objects in parts stored how far it read beside the version. Resumed, that entry is the
    /// version alone, so the object it names is not read again.
    #[test]
    fn a_ledger_entry_with_a_read_count_is_its_version() {
        let s = Setup::new();
        s.put("a", "a\nb\n");
        let mut first = source(&s, s.listing("", ListStart::Everything, AfterCommit::Keep));
        assert_eq!(read_lines(&mut first), ["a", "b"]);
        let mut progress = first.take_progress().unwrap();
        drop(first);
        let mut entry: serde_json::Value = serde_json::from_str(&progress.added[0].entry).unwrap();
        entry["bytes"] = 4.into();
        entry["tail"] = "0".repeat(64).into();
        progress.added[0].entry = entry.to_string();

        let next = s.listing("", ListStart::Everything, AfterCommit::Keep);
        next.resume(progress).unwrap();
        let mut next = source(&s, next);
        assert!(read_lines(&mut next).is_empty());
    }
}
