//! A source's ledger: what it has read, each key with its entry, a string that changes when what is read of the key
//! does. It is kept between reads so that a key read again unchanged is not read twice, and a key no longer there is
//! found gone. The owner is the source that holds the ledger.
//!
//! ```text
//!   a read's keys ──► stamp(key, entry, generation) ──► New / Changed: to keep once read
//!                                                       Same: nothing to read
//!                                                       Again: the read named the key twice
//!   keep(entries, generation) ──► entries
//!   gone(generation) ──► at most GONE_AT_ONCE keys last stamped before that generation, removed
//! ```
//!
//! The rules:
//!
//! 1. A ledger holds, for each key, the entry last kept for it and the last generation that stamped it.
//! 2. A ledger is a file on the worker's disk, read through a page cache of fixed size. The cache is all the memory it
//!    holds: its own account's reserve, [`RESERVE`], whatever the number of keys. So a ledger borrows nothing of the
//!    sources' bank.
//! 3. The file needs no crash safety: what a ledger keeps goes to the leader as its owner's progress, and the next
//!    owner rebuilds it from there. It is deleted when the ledger is dropped, and the folder it is in is emptied when
//!    a worker's runtime starts. A write that fails rolls back.
//! 4. Stamps and removals share one open transaction, so a listing or a poll is not a write per key. A keep, a settle
//!    or a gone commits it first, and runs in a transaction of its own.
//! 5. A gone takes at most [`GONE_AT_ONCE`] keys, and its owner hands them to the leader as progress, so the progress
//!    waiting for the leader is bounded. A key last stamped before a generation is still gone at any later generation,
//!    so the next gone takes the rest.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::{Connection, OptionalExtension, params};

use crate::heartbeat::LedgerEntry;
use crate::io::Progress;
use crate::memory_bank::{MemoryBank, MemoryGrant};

/// The page cache a ledger reads its file through, in KiB.
const CACHE_KIB: usize = 8 * 1024;

/// What a ledger holds of the sources' bank: its page cache, and what SQLite takes besides it.
pub(crate) const RESERVE: usize = CACHE_KIB * 1024 + 2 * 1024 * 1024;

/// The most keys one gone takes (rule 5), each at most [`crate::heartbeat::MAX_LEDGER_ITEM`] bytes long.
pub(crate) const GONE_AT_ONCE: usize = 8192;

/// The folder under a worker's state folder that its sources' ledgers are kept in.
pub(crate) const FOLDER: &str = "ledgers";

/// Names one read of a source: it stamps each key it finds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Generation(u64);

impl Generation {
    /// The generation numbered `at`, for a ledger whose keys carry a number of their own.
    pub(crate) fn at(at: u64) -> Generation {
        Generation(at)
    }

    /// The generation after this one.
    pub(crate) fn next(self) -> Generation {
        Generation(self.0 + 1)
    }

    /// As SQLite stores it. A generation counts reads, so it never nears `i64::MAX`.
    fn stored(self) -> i64 {
        i64::try_from(self.0).expect("a generation counts reads")
    }
}

/// What a read found for one key, against the ledger.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// The ledger has no entry for the key.
    New,
    /// The ledger has another entry for the key.
    Changed,
    /// The ledger has this entry for the key.
    Same,
    /// This generation stamped the key already.
    Again,
}

/// What a source has read, by key; see the module doc. Its file is made when it first keeps a key, so a source that
/// never keeps a key holds no reserve and no file.
pub(crate) struct Ledger {
    /// The folder its file is made in, and the bank its reserve is held of.
    folder: PathBuf,
    sources: Arc<MemoryBank>,
    file: Option<File>,
}

/// A ledger's file, open.
struct File {
    db: Connection,
    /// Declared after `db`, so the connection is closed before this deletes the file; Windows cannot delete an open
    /// file.
    path: Deleted,
    /// Its reserve, held for as long as the file is open (rule 2).
    _held: MemoryGrant,
}

/// A file's path. The file is deleted when the path is dropped.
struct Deleted(PathBuf);

impl Drop for Deleted {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

impl File {
    /// Opens an empty ledger file in `folder` and holds [`RESERVE`] of `sources` on an account of its own for as long
    /// as the file is open.
    fn open(folder: &Path, sources: &Arc<MemoryBank>) -> Result<File, String> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let held = sources
            .open(RESERVE)
            .try_take(RESERVE)
            .map_err(|e| e.to_string())?
            .expect("a ledger's own reserve always has room for it");
        crate::disk::create_private_dir(folder).map_err(|e| format!("{}: {e}", folder.display()))?;
        let name = format!("{}-{}.sqlite", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let path = Deleted(folder.join(name));
        let failed = |e: rusqlite::Error| format!("the ledger file {}: {e}", path.0.display());
        let db = Connection::open(&path.0).map_err(failed)?;
        db.execute_batch(&format!(
            // No syncing: the file is rebuilt from the leader rather than recovered. The journal stays, so a write that
            // fails rolls back (rule 3).
            "PRAGMA journal_mode = TRUNCATE;
             PRAGMA synchronous = OFF;
             PRAGMA cache_size = -{CACHE_KIB};
             PRAGMA temp_store = FILE;
             CREATE TABLE ledger (key TEXT PRIMARY KEY, entry TEXT NOT NULL, stamped INTEGER NOT NULL) WITHOUT ROWID;"
        ))
        .map_err(failed)?;
        Ok(File { db, path, _held: held })
    }

    fn failed(&self, e: &rusqlite::Error) -> String {
        format!("the ledger file {}: {e}", self.path.0.display())
    }

    /// Opens the transaction stamps and removals share, when it is not open (rule 4).
    fn begin(&self) -> Result<(), String> {
        match self.db.is_autocommit() {
            true => self.db.execute_batch("BEGIN").map_err(|e| self.failed(&e)),
            false => Ok(()),
        }
    }

    /// Commits the transaction stamps and removals share, if it is open (rule 4).
    fn commit(&self) -> Result<(), String> {
        match self.db.is_autocommit() {
            true => Ok(()),
            false => self.db.execute_batch("COMMIT").map_err(|e| self.failed(&e)),
        }
    }

    /// Returns `key`'s entry and the generation that last stamped it.
    fn get(&self, key: &str) -> Result<Option<(String, i64)>, String> {
        self.db
            .prepare_cached("SELECT entry, stamped FROM ledger WHERE key = ?1")
            .and_then(|mut s| s.query_row(params![key], |r| Ok((r.get(0)?, r.get(1)?))).optional())
            .map_err(|e| self.failed(&e))
    }
}

impl Ledger {
    /// Returns an empty ledger. Its file is made in `folder`, and its reserve is held of `sources`, the sources' bank,
    /// when it first keeps a key.
    pub(crate) fn new(folder: &Path, sources: &Arc<MemoryBank>) -> Ledger {
        Ledger {
            folder: folder.to_path_buf(),
            sources: sources.clone(),
            file: None,
        }
    }

    /// Returns whether the ledger keeps `entry` for `key`.
    pub(crate) fn holds(&self, key: &str, entry: &str) -> Result<bool, String> {
        let Some(file) = &self.file else {
            return Ok(false);
        };
        Ok(file.get(key)?.is_some_and(|(kept, _)| kept == entry))
    }

    /// Returns what a read that finds `key` with `entry` finds against the ledger. Stamps `key` with `generation` when
    /// the ledger has an entry for the key, so a key the ledger lacks is New each time it is found.
    pub(crate) fn stamp(&mut self, key: &str, entry: &str, generation: Generation) -> Result<Seen, String> {
        let Some(file) = &self.file else {
            return Ok(Seen::New);
        };
        let Some((kept, stamped)) = file.get(key)? else {
            return Ok(Seen::New);
        };
        if stamped == generation.stored() {
            return Ok(Seen::Again);
        }
        file.begin()?;
        file.db
            .prepare_cached("UPDATE ledger SET stamped = ?2 WHERE key = ?1")
            .and_then(|mut s| s.execute(params![key, generation.stored()]))
            .map_err(|e| file.failed(&e))?;
        Ok(match kept == entry {
            true => Seen::Same,
            false => Seen::Changed,
        })
    }

    /// Keeps each of `entries`, a key and its entry, stamped with the generation `stamped` gives its key, all or none. A
    /// key given twice keeps its last entry.
    pub(crate) fn keep<'e>(
        &mut self,
        entries: impl Iterator<Item = (&'e str, &'e str)>,
        stamped: impl Fn(&str) -> Generation,
    ) -> Result<(), String> {
        let mut entries = entries.peekable();
        if entries.peek().is_none() {
            return Ok(());
        }
        let file = self.file()?;
        file.commit()?;
        let kept = (|| {
            let tx = file.db.transaction()?;
            put(&tx, entries, stamped)?;
            tx.commit()
        })();
        kept.map_err(|e| file.failed(&e))
    }

    /// Keeps `entries` as [`keep`](Self::keep) does, and removes what [`gone`](Self::gone) does, returning those keys,
    /// all or none: for a read that finds every key at once, so a failure leaves no key kept that was not sent.
    pub(crate) fn settle<'e>(
        &mut self,
        entries: impl Iterator<Item = (&'e str, &'e str)>,
        generation: Generation,
    ) -> Result<Vec<String>, String> {
        let mut entries = entries.peekable();
        if entries.peek().is_none() && self.file.is_none() {
            return Ok(Vec::new());
        }
        let file = self.file()?;
        file.commit()?;
        let settled = (|| {
            let tx = file.db.transaction()?;
            put(&tx, entries, |_| generation)?;
            let gone = gone(&tx, generation)?;
            tx.commit()?;
            Ok(gone)
        })();
        settled.map_err(|e| file.failed(&e))
    }

    /// Removes `key`'s entry, if it has one.
    pub(crate) fn remove(&mut self, key: &str) -> Result<(), String> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        file.begin()?;
        file.db
            .prepare_cached("DELETE FROM ledger WHERE key = ?1")
            .and_then(|mut s| s.execute(params![key]))
            .map(drop)
            .map_err(|e| file.failed(&e))
    }

    /// Removes at most [`GONE_AT_ONCE`] keys last stamped before `generation`, and returns them (rule 5).
    pub(crate) fn gone(&mut self, generation: Generation) -> Result<Vec<String>, String> {
        let Some(file) = &self.file else {
            return Ok(Vec::new());
        };
        file.commit()?;
        gone(&file.db, generation).map_err(|e| file.failed(&e))
    }

    /// Returns whether the ledger has made its file.
    #[cfg(test)]
    pub(crate) fn opened(&self) -> bool {
        self.file.is_some()
    }

    /// Returns the ledger's file, made if it has none yet.
    fn file(&mut self) -> Result<&mut File, String> {
        if self.file.is_none() {
            self.file = Some(File::open(&self.folder, &self.sources)?);
        }
        Ok(self.file.as_mut().expect("opened above"))
    }
}

/// Puts each of `entries` in `db`, stamped with the generation `stamped` gives its key.
fn put<'e>(
    db: &Connection,
    entries: impl Iterator<Item = (&'e str, &'e str)>,
    stamped: impl Fn(&str) -> Generation,
) -> rusqlite::Result<()> {
    let mut put = db.prepare_cached(
        "INSERT INTO ledger (key, entry, stamped) VALUES (?1, ?2, ?3)
         ON CONFLICT (key) DO UPDATE SET entry = excluded.entry, stamped = excluded.stamped",
    )?;
    for (key, entry) in entries {
        put.execute(params![key, entry, stamped(key).stored()])?;
    }
    Ok(())
}

/// Deletes from `db` at most [`GONE_AT_ONCE`] keys last stamped before `generation`, and returns them.
fn gone(db: &Connection, generation: Generation) -> rusqlite::Result<Vec<String>> {
    // A cast that loses nothing: [`GONE_AT_ONCE`] is far below the range of the type.
    let at_most = GONE_AT_ONCE as i64;
    db.prepare_cached(
        "DELETE FROM ledger WHERE key IN (SELECT key FROM ledger WHERE stamped < ?1 LIMIT ?2) RETURNING key",
    )?
    .query_map(params![generation.stored(), at_most], |r| r.get(0))?
    .collect()
}

/// What a queue has read and its ledger or the leader has not been given yet. The queue holds it in its state, apart from
/// the ledger, so a commit never waits on the ledger's file.
#[derive(Default)]
pub(crate) struct Unkept {
    /// The keys committed and not yet in the ledger, with their entries.
    pub(crate) to_keep: HashMap<String, String>,
    /// While the ledger may hold keys that are gone: the generation those were last stamped before.
    pub(crate) draining: Option<Generation>,
    /// What [`take_progress`](Self::take_progress) hands out next. `added` is by key, so a key read twice is sent once.
    pub(crate) cursor: Option<String>,
    added: BTreeMap<String, String>,
    removed: Vec<String>,
}

impl Unkept {
    /// Records `key` as read at `entry`, for the ledger and the leader.
    pub(crate) fn keep(&mut self, key: String, entry: String) {
        self.added.insert(key.clone(), entry.clone());
        self.to_keep.insert(key, entry);
    }

    /// Takes back what the ledger could not be given. A key committed again since then holds its newer entry.
    pub(crate) fn put_back(&mut self, to_keep: HashMap<String, String>) {
        for (key, entry) in to_keep {
            self.to_keep.entry(key).or_insert(entry);
        }
    }

    /// Forgets each key `gone` names that the leader was not given yet, which neither it nor the ledger needs. One the
    /// leader was given goes into the ledger, and so comes out of it as removed.
    pub(crate) fn forget(&mut self, gone: impl Fn(&str) -> bool) {
        let to_keep = &mut self.to_keep;
        self.added.retain(|key, _| {
            let keep = !gone(key);
            if !keep {
                to_keep.remove(key);
            }
            keep
        });
    }

    /// Takes a batch of the keys last stamped before `generation` out of `ledger`, to hand to the leader as removed. Err
    /// says why the ledger could not be read, and changes nothing.
    pub(crate) fn take_gone(&mut self, ledger: &mut Ledger, generation: Generation) -> Result<(), String> {
        let gone = ledger.gone(generation)?;
        self.draining = (gone.len() == GONE_AT_ONCE).then_some(generation);
        for key in gone {
            // A key committed but not yet put into the ledger is handed on as read; a later read that does not find it
            // removes it.
            if self.to_keep.contains_key(&key) {
                continue;
            }
            self.added.remove(&key);
            self.removed.push(key);
        }
        Ok(())
    }

    /// The change since the last call, for the leader; None when nothing changed.
    pub(crate) fn take_progress(&mut self) -> Option<Progress> {
        let progress = Progress {
            cursor: self.cursor.take(),
            added: (std::mem::take(&mut self.added).into_iter())
                .map(|(item, entry)| LedgerEntry { item, entry })
                .collect(),
            removed: std::mem::take(&mut self.removed),
        };
        (progress != Progress::default()).then_some(progress)
    }
}

/// Empties `folder` of what earlier runtimes' ledgers left, when a runtime starts with `folder` as its ledgers' folder.
pub(crate) fn clear(folder: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(folder) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Makes every read of `ledger`'s open file fail, until [`mend`] is called on it.
    pub(crate) fn break_reads(ledger: &Ledger) {
        let file = ledger.file.as_ref().expect("an open ledger");
        file.db.execute_batch("ALTER TABLE ledger RENAME TO broken").unwrap();
    }

    /// Undoes [`break_reads`].
    pub(crate) fn mend(ledger: &Ledger) {
        let file = ledger.file.as_ref().expect("an open ledger");
        file.db.execute_batch("ALTER TABLE broken RENAME TO ledger").unwrap();
    }

    /// A folder of its own for a test's ledgers, emptied first.
    pub(crate) fn folder(tag: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let folder = std::env::temp_dir().join(format!("smeltr-ledgers-{}-{tag}-{n}", std::process::id()));
        clear(&folder).unwrap();
        folder
    }

    fn ledger(tag: &str) -> (Ledger, Arc<MemoryBank>) {
        let bank = MemoryBank::new(RESERVE);
        (Ledger::new(&folder(tag), &bank), bank)
    }

    fn entries(n: usize, entry: &str) -> Vec<(String, String)> {
        (0..n).map(|i| (format!("key-{i}"), entry.to_string())).collect()
    }

    fn pairs(entries: &[(String, String)]) -> impl Iterator<Item = (&str, &str)> {
        entries.iter().map(|(key, entry)| (key.as_str(), entry.as_str()))
    }

    /// Rule 2: a ledger holds its reserve and no more, however many keys it keeps, and holds nothing before it first keeps a key.
    #[test]
    fn a_ledger_holds_its_reserve_whatever_it_keeps() {
        let bank = MemoryBank::new(RESERVE + 1024);
        let mut ledger = Ledger::new(&folder("reserve"), &bank);
        assert!(
            bank.open(0).try_take(RESERVE + 1024).unwrap().is_some(),
            "nothing kept, nothing held"
        );
        ledger
            .keep(pairs(&entries(100_000, "abc")), |_| Generation::default())
            .unwrap();
        assert_eq!(bank.borrowed(), 0, "a hundred thousand keys borrow nothing");
        assert!(bank.open(0).try_take(1025).is_err(), "the reserve is its own");
        assert!(ledger.holds("key-99999", "abc").unwrap());
    }

    #[test]
    fn a_stamp_tells_new_same_changed_and_again() {
        let (mut ledger, _bank) = ledger("stamp");
        let first = Generation::default();
        ledger.keep(pairs(&entries(2, "a")), |_| first).unwrap();
        let next = first.next();
        assert_eq!(ledger.stamp("key-0", "a", next), Ok(Seen::Same));
        assert_eq!(ledger.stamp("key-1", "b", next), Ok(Seen::Changed));
        assert_eq!(ledger.stamp("key-2", "a", next), Ok(Seen::New));
        assert_eq!(ledger.stamp("key-0", "a", next), Ok(Seen::Again));
    }

    #[test]
    fn keys_a_generation_did_not_stamp_are_gone() {
        let (mut ledger, _bank) = ledger("gone");
        let first = Generation::default();
        ledger.keep(pairs(&entries(3, "a")), |_| first).unwrap();
        let next = first.next();
        assert_eq!(ledger.stamp("key-1", "a", next), Ok(Seen::Same));
        let mut gone = ledger.gone(next).unwrap();
        gone.sort();
        assert_eq!(gone, ["key-0", "key-2"]);
        assert!(ledger.holds("key-1", "a").unwrap());
        assert!(!ledger.holds("key-0", "a").unwrap());
        assert!(ledger.gone(next).unwrap().is_empty(), "each is gone once");
    }

    /// Rule 5: a gone takes at most [`GONE_AT_ONCE`] keys, and a later gone takes the rest, even once a later
    /// generation has stamped other keys.
    #[test]
    fn a_gone_takes_a_bounded_batch_and_the_next_the_rest() {
        let (mut ledger, _bank) = ledger("batches");
        let first = Generation::default();
        ledger.keep(pairs(&entries(GONE_AT_ONCE + 10, "a")), |_| first).unwrap();
        let next = first.next();
        assert_eq!(ledger.gone(next).unwrap().len(), GONE_AT_ONCE);
        let later = next.next();
        ledger.keep([("new", "a")].into_iter(), |_| later).unwrap();
        assert_eq!(ledger.gone(next).unwrap().len(), 10, "the rest");
        assert!(ledger.holds("new", "a").unwrap(), "stamped since");
        assert!(ledger.gone(next).unwrap().is_empty());
    }

    #[test]
    fn a_kept_key_takes_its_last_entry() {
        let (mut ledger, _bank) = ledger("last");
        let first = Generation::default();
        ledger.keep([("k", "a"), ("k", "b")].into_iter(), |_| first).unwrap();
        assert!(ledger.holds("k", "b").unwrap());
        ledger.keep([("k", "c")].into_iter(), |_| first.next()).unwrap();
        assert!(ledger.holds("k", "c").unwrap());
        assert_eq!(
            ledger.stamp("k", "c", first.next()),
            Ok(Seen::Again),
            "keeping stamps it"
        );
    }

    #[test]
    fn a_removed_key_is_new_again() {
        let (mut ledger, _bank) = ledger("remove");
        let first = Generation::default();
        ledger.keep(pairs(&entries(1, "a")), |_| first).unwrap();
        ledger.remove("key-0").unwrap();
        ledger.remove("never kept").unwrap();
        assert_eq!(ledger.stamp("key-0", "a", first.next()), Ok(Seen::New));
    }

    /// Rule 3: a dropped ledger's file is deleted, and clearing the folder removes what is left.
    #[test]
    fn a_dropped_ledgers_file_is_deleted() {
        let folder = folder("drop");
        let bank = MemoryBank::new(2 * RESERVE);
        let mut ledger = Ledger::new(&folder, &bank);
        ledger
            .keep([("k", "a")].into_iter(), |_| Generation::default())
            .unwrap();
        let path = ledger.file.as_ref().unwrap().path.0.clone();
        assert!(path.exists());
        drop(ledger);
        assert!(!path.exists());
        assert_eq!(bank.borrowed(), 0);
        clear(&folder).unwrap();
        assert!(!folder.exists());
    }

    /// Rule 3: a settle that fails partway keeps none of its entries and removes nothing.
    #[test]
    fn a_settle_that_fails_partway_keeps_nothing() {
        let (mut ledger, _bank) = ledger("rollback");
        let first = Generation::default().next();
        ledger.keep(pairs(&entries(10, "a")), |_| first).unwrap();
        let file = ledger.file.as_ref().unwrap();
        let pages: i64 = file.db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
        file.db
            .execute_batch(&format!("PRAGMA max_page_count = {pages}"))
            .unwrap();
        let more: Vec<(String, String)> = (0..10_000).map(|i| (format!("more-{i}"), "b".repeat(100))).collect();
        assert!(ledger.settle(pairs(&more), first.next()).is_err(), "the file is full");
        assert!(!ledger.holds("more-0", &"b".repeat(100)).unwrap(), "none kept");
        assert!(ledger.holds("key-0", "a").unwrap(), "none removed");
    }

    /// Rule 4: stamps share one transaction, which the next gone commits.
    #[test]
    fn stamps_share_one_transaction_that_a_gone_commits() {
        let (mut ledger, _bank) = ledger("shared");
        ledger.keep(pairs(&entries(3, "a")), |_| Generation::default()).unwrap();
        let next = Generation::default().next();
        assert_eq!(ledger.stamp("key-0", "a", next).unwrap(), Seen::Same);
        assert_eq!(ledger.stamp("key-1", "b", next).unwrap(), Seen::Changed);
        assert!(!ledger.file.as_ref().unwrap().db.is_autocommit(), "open");
        assert_eq!(ledger.gone(next).unwrap(), ["key-2"]);
        assert!(ledger.file.as_ref().unwrap().db.is_autocommit(), "committed");
    }
}
