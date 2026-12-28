//! `ledgers.db`: for each assignment whose source keeps a ledger, the items its assigned workers have read, each with
//! its entry (`docs/architecture/control-plane.md`, Assignments).
//!
//! It is a file of its own beside `leader.db`, on a connection of its own, so the rows a beat carries never make
//! anything in `leader.db` wait. A ledger can be made again by reading its items again, so a damaged file is set aside
//! and an empty one started, and a power loss may roll back its last commits: either costs duplicates, never lost
//! records.
//!
//! ```text
//!   assignments: id ── grp, source, place, entries
//!   ledger:      (assignment, item) ── entry
//! ```
//!
//! An assignment's row is made by the first write to its ledger, and `entries` is kept by every write, so the map reads
//! a ledger's size without counting it.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction};

use super::sqlite_store::{SetAside, make_private, open_or_set_aside};
use super::store::StoreError;
use crate::heartbeat::{LedgerEntry, SourceKey};
use crate::sync::Mutex;

/// Every step this file has taken, oldest first (`steps`). Append; never edit one that has shipped.
pub(crate) const STEPS: &[&str] = &[
    // 1 -- a hold's ledger, keyed by a small id so a row does not repeat its group, source and place.
    "CREATE TABLE holds (
         id      INTEGER PRIMARY KEY,
         grp     TEXT NOT NULL,
         source  TEXT NOT NULL,
         place   TEXT NOT NULL,
         entries INTEGER NOT NULL DEFAULT 0,
         UNIQUE (grp, source, place)
     );
     CREATE TABLE ledger (
         hold  INTEGER NOT NULL,
         item  TEXT NOT NULL,
         entry TEXT NOT NULL,
         PRIMARY KEY (hold, item)
     ) WITHOUT ROWID;",
    // 2 -- a ledger belongs to an assignment, and the names say so. Breaking: an older build cannot read the renamed
    // tables.
    "ALTER TABLE holds RENAME TO assignments;
     ALTER TABLE ledger RENAME COLUMN hold TO assignment;",
];

/// The most ledger rows one transaction writes. A transaction holds the connection for as long as it writes, and each
/// commit writes again the pages it touched, so fewer rows to a transaction cost more in total. This many cost little
/// more in total than one transaction for a whole beat, and hold the connection for a sixth as long.
pub(super) const ROWS_AT_ONCE: usize = 16_384;

/// The leader's ledgers; see the module doc. Blocking.
pub(crate) struct Ledgers {
    conn: Mutex<Connection>,
}

/// An assignment, as `grp`, `source` and `place` name it in both stores.
pub(crate) type AssignmentName = (String, String, String);

impl Ledgers {
    /// Opens `ledgers.db` at `path`, setting a damaged one aside for an empty one. The bool is whether the file
    /// opened holds no ledger yet, whatever left it so: a new file, one just set aside, or one left by a start that
    /// stopped before the copy of the ledgers.
    pub(crate) fn open(path: &Path) -> Result<(Ledgers, bool), StoreError> {
        let (mut conn, aside) = open_or_set_aside(path)?;
        if let Some(SetAside { kept, damage }) = aside {
            tracing::warn!(
                name: "rebuilt", target: "store",
                path = %path.display(),
                kept = %kept.display(),
                %damage,
                "ledgers.db was damaged: set it aside and started an empty one, so sources read again what it held"
            );
        }
        super::steps::say_statements(&mut conn, super::steps::Store::Ledgers)?;
        // Synchronous NORMAL: in WAL it is safe from corruption and from a process crash. Its only cost is that the
        // last commits may roll back after a power loss, which costs reading those items again.
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        make_private(path)?;
        super::steps::upgrade_sqlite(&mut conn, "ledgers.db", STEPS).map_err(StoreError::failed)?;
        let assigned: bool = conn.query_row("SELECT EXISTS (SELECT 1 FROM assignments)", [], |row| row.get(0))?;
        Ok((Ledgers { conn: Mutex::new(conn) }, !assigned))
    }

    /// Writes `removed`, then `added`, into `key`'s ledger in `group`: an added entry replaces its item's, and a
    /// removed item leaves the ledger.
    ///
    /// It writes [`ROWS_AT_ONCE`] rows to a transaction, so the connection is free between transactions. An error can
    /// leave some rows written: the assigned worker sends the same progress again, and writing it again has the result
    /// of writing it once.
    pub(crate) fn write(
        &self,
        group: &str,
        key: &SourceKey,
        mut removed: &[String],
        mut added: &[LedgerEntry],
    ) -> Result<(), StoreError> {
        while !removed.is_empty() || !added.is_empty() {
            let (removing, removed_rest) = removed.split_at(removed.len().min(ROWS_AT_ONCE));
            let (adding, added_rest) = added.split_at(added.len().min(ROWS_AT_ONCE - removing.len()));
            let mut conn = self.conn.lock();
            let tx = conn.transaction()?;
            let assignment = assignment_id(&tx, group, key)?;
            let mut change: i64 = 0;
            {
                // Removals first (`Progress`): an item gone and back in one change is held.
                let mut remove = tx.prepare_cached("DELETE FROM ledger WHERE assignment = ?1 AND item = ?2")?;
                for item in removing {
                    change -= i64::from(remove.execute((assignment, item))? > 0);
                }
                // An insert, then an update when the item was there: only the insert changes the count, and an item
                // read for the first time, the usual one, takes one statement.
                let mut insert = tx.prepare_cached(
                    "INSERT INTO ledger (assignment, item, entry) VALUES (?1, ?2, ?3) ON CONFLICT (assignment, item) DO NOTHING",
                )?;
                let mut update =
                    tx.prepare_cached("UPDATE ledger SET entry = ?3 WHERE assignment = ?1 AND item = ?2")?;
                for entry in adding {
                    if insert.execute((assignment, &entry.item, &entry.entry))? > 0 {
                        change += 1;
                    } else {
                        update.execute((assignment, &entry.item, &entry.entry))?;
                    }
                }
            }
            tx.execute(
                "UPDATE assignments SET entries = entries + ?2 WHERE id = ?1",
                (assignment, change),
            )?;
            tx.commit()?;
            (removed, added) = (removed_rest, added_rest);
        }
        Ok(())
    }

    /// Up to `limit` of `key`'s ledger entries in `group`, in item order, starting after the item `after`. A caller
    /// reads a page at a time, so a ledger of any size never holds the connection for long.
    pub(crate) fn page(
        &self,
        group: &str,
        key: &SourceKey,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        let conn = self.conn.lock();
        // One bare comparison, which SQLite seeks by, so a page costs the same wherever it starts. Every item sorts
        // after the empty text the first page starts from.
        let mut stmt = conn.prepare_cached(
            "SELECT l.item, l.entry FROM ledger l JOIN assignments a ON a.id = l.assignment
              WHERE a.grp = ?1 AND a.source = ?2 AND a.place = ?3 AND l.item > ?4
              ORDER BY l.item LIMIT ?5",
        )?;
        let (after, limit) = (after.unwrap_or_default(), i64::try_from(limit).unwrap_or(i64::MAX));
        let rows = stmt
            .query_map((group, &key.source, &key.place, after, limit), |row| {
                Ok(LedgerEntry {
                    item: row.get(0)?,
                    entry: row.get(1)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Returns how many items each assignment's ledger keeps. An assignment with no ledger is not named.
    pub(crate) fn sizes(&self) -> Result<HashMap<AssignmentName, u64>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached("SELECT grp, source, place, entries FROM assignments")?;
        let rows = stmt
            .query_map([], |row| {
                let entries: i64 = row.get(3)?;
                Ok((
                    (row.get(0)?, row.get(1)?, row.get(2)?),
                    u64::try_from(entries).unwrap_or(0),
                ))
            })?
            .collect::<Result<HashMap<_, _>, _>>()?;
        Ok(rows)
    }

    /// Forgets `key`'s whole ledger in `group`, in one transaction.
    pub(crate) fn forget(&self, group: &str, key: &SourceKey) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let assignment: Option<i64> = tx
            .query_row(
                "SELECT id FROM assignments WHERE grp = ?1 AND source = ?2 AND place = ?3",
                (group, &key.source, &key.place),
                |row| row.get(0),
            )
            .optional()?;
        if let Some(assignment) = assignment {
            tx.execute("DELETE FROM ledger WHERE assignment = ?1", [assignment])?;
            tx.execute("DELETE FROM assignments WHERE id = ?1", [assignment])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Copies, in one transaction, the ledgers `leader.db` kept, for each assignment it still keeps. Returns how
    /// many rows it copied.
    pub(crate) fn copy_from(&self, leader: &Connection) -> Result<usize, StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let mut rows = leader.prepare(
            "SELECT l.grp, l.source, l.place, l.item, l.entry
               FROM source_ledger l JOIN assignments a USING (grp, source, place)",
        )?;
        let mut copied = 0;
        {
            let mut insert = tx.prepare("INSERT INTO ledger (assignment, item, entry) VALUES (?1, ?2, ?3)")?;
            let mut assignments: HashMap<AssignmentName, i64> = HashMap::new();
            let mut read = rows.query([])?;
            while let Some(row) = read.next()? {
                let name: AssignmentName = (row.get(0)?, row.get(1)?, row.get(2)?);
                let assignment = match assignments.get(&name) {
                    Some(&assignment) => assignment,
                    None => {
                        let key = SourceKey {
                            source: name.1.clone(),
                            place: name.2.clone(),
                        };
                        let assignment = assignment_id(&tx, &name.0, &key)?;
                        assignments.insert(name, assignment);
                        assignment
                    }
                };
                insert.execute((assignment, row.get::<_, String>(3)?, row.get::<_, String>(4)?))?;
                copied += 1;
            }
        }
        tx.execute(
            "UPDATE assignments SET entries = (SELECT count(*) FROM ledger WHERE assignment = assignments.id)",
            [],
        )?;
        tx.commit()?;
        Ok(copied)
    }
}

#[cfg(test)]
impl Ledgers {
    /// Runs `sql` on the file, for a test that breaks it.
    pub(super) fn run(&self, sql: &str) {
        self.conn.lock().execute_batch(sql).unwrap();
    }
}

/// Returns `key`'s assignment id in `group`, made if it has none.
fn assignment_id(tx: &Transaction<'_>, group: &str, key: &SourceKey) -> rusqlite::Result<i64> {
    tx.execute(
        "INSERT INTO assignments (grp, source, place) VALUES (?1, ?2, ?3) ON CONFLICT (grp, source, place) DO NOTHING",
        (group, &key.source, &key.place),
    )?;
    tx.query_row(
        "SELECT id FROM assignments WHERE grp = ?1 AND source = ?2 AND place = ?3",
        (group, &key.source, &key.place),
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI32, Ordering};

    use rusqlite::StatementStatus;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};

    use super::*;

    fn key() -> SourceKey {
        SourceKey {
            source: "logs".to_string(),
            place: "s3://b/".to_string(),
        }
    }

    fn entry(item: &str, entry: &str) -> LedgerEntry {
        LedgerEntry {
            item: item.to_string(),
            entry: entry.to_string(),
        }
    }

    fn size(ledgers: &Ledgers) -> u64 {
        ledgers.sizes().unwrap()[&("g".to_string(), "logs".to_string(), "s3://b/".to_string())]
    }

    /// The count follows the rows: an item read again keeps one entry, and removing an item the ledger never held
    /// changes nothing.
    #[test]
    fn a_ledgers_count_follows_its_rows() {
        let (ledgers, empty) = Ledgers::open(Path::new(":memory:")).unwrap();
        assert!(empty);
        ledgers
            .write("g", &key(), &[], &[entry("a", "1"), entry("b", "1")])
            .unwrap();
        ledgers
            .write(
                "g",
                &key(),
                &["b".to_string(), "never".to_string()],
                &[entry("a", "2"), entry("c", "1")],
            )
            .unwrap();
        assert_eq!(
            ledgers.page("g", &key(), None, 10).unwrap(),
            [entry("a", "2"), entry("c", "1")]
        );
        assert_eq!(size(&ledgers), 2);

        ledgers.forget("g", &key()).unwrap();
        assert!(ledgers.page("g", &key(), None, 10).unwrap().is_empty());
        assert!(
            ledgers.sizes().unwrap().is_empty(),
            "a forgotten assignment kept its row"
        );
    }

    /// A page seeks to the item it starts after, so reading a whole ledger page by page takes time in proportion to its
    /// size.
    #[test]
    fn a_page_seeks_to_where_it_starts() {
        let (ledgers, _) = Ledgers::open(Path::new(":memory:")).unwrap();
        let items: Vec<LedgerEntry> = (0..50_000).map(|i| entry(&format!("{i:06}"), "e")).collect();
        ledgers.write("g", &key(), &[], &items).unwrap();
        static STEPS_TAKEN: AtomicI32 = AtomicI32::new(0);
        fn count(event: TraceEvent) {
            if let TraceEvent::Profile(statement, _) = event {
                STEPS_TAKEN.store(statement.get_status(StatementStatus::VmStep), Ordering::Relaxed);
            }
        }
        (ledgers.conn.lock())
            .trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(count))
            .unwrap();
        assert_eq!(ledgers.page("g", &key(), Some("049989"), 100).unwrap(), items[49_990..]);
        let taken = STEPS_TAKEN.load(Ordering::Relaxed);
        assert!((1..1000).contains(&taken), "{taken} steps for a page of 10 entries");
    }

    /// A damaged file is set aside beside its path, and an empty one started in its place.
    #[test]
    fn a_damaged_file_is_set_aside_and_started_empty() {
        let dir = std::env::temp_dir().join(format!("smeltr-ledgers-damaged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ledgers.db");
        {
            let (ledgers, _) = Ledgers::open(&path).unwrap();
            ledgers.write("g", &key(), &[], &[entry("a", "1")]).unwrap();
            ledgers.run("PRAGMA wal_checkpoint(TRUNCATE);");
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[..100].fill(0xA5);
        std::fs::write(&path, &bytes).unwrap();

        let (ledgers, empty) = Ledgers::open(&path).unwrap();
        assert!(empty, "a file set aside was not reported empty");
        assert!(ledgers.page("g", &key(), None, 10).unwrap().is_empty());
        let kept = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                let name = name.to_str().unwrap();
                name.starts_with("ledgers.db.damaged-") && !name.ends_with("-wal") && !name.ends_with("-shm")
            })
            .count();
        assert_eq!(kept, 1, "the damaged file was not kept");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The step that renames to assignments is breaking, and keeps every ledger with its group, source and place.
    #[test]
    fn the_assignments_step_keeps_every_ledger() {
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "ledgers.db", &STEPS[..1]).unwrap();
        conn.execute_batch(
            "INSERT INTO holds (id, grp, source, place, entries) VALUES (1, 'g', 'logs', 'p', 1);
             INSERT INTO ledger (hold, item, entry) VALUES (1, 'a', 'e');",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "ledgers.db", STEPS).unwrap();
        let rows: Vec<(String, String, String, i64, String, String)> = conn
            .prepare(
                "SELECT a.grp, a.source, a.place, a.entries, l.item, l.entry
                   FROM ledger l JOIN assignments a ON a.id = l.assignment",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let kept = (
            "g".to_string(),
            "logs".to_string(),
            "p".to_string(),
            1,
            "a".to_string(),
            "e".to_string(),
        );
        assert_eq!(rows, [kept]);
        assert!(!super::super::steps::is_additive(STEPS[1]), "a rename is breaking");
    }
}
