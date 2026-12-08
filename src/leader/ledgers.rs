//! `ledgers.db`: for each hold whose source keeps a ledger, the items its holders have read, each with its entry
//! (`docs/architecture/control-plane.md`, Holds).
//!
//! It is a file of its own beside `leader.db`, on a connection of its own, so the rows a beat carries never make
//! anything in `leader.db` wait. A ledger can be made again by reading its items again, so a damaged file is set aside
//! and an empty one started, and a power loss may roll back its last commits: either costs duplicates, never lost
//! records.
//!
//! ```text
//!   holds:  id ── grp, source, place, entries
//!   ledger: (hold, item) ── entry
//! ```
//!
//! A hold's row is made by the first write to its ledger, and `entries` is kept by every write, so the map reads a
//! ledger's size without counting it.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction};

use super::sqlite_store::{Check, damage, make_private, set_aside};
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
];

/// The most ledger rows one transaction writes. A transaction holds the connection for as long as it writes, and each
/// commit writes again the pages it touched, so fewer rows to a transaction cost more in total. This many cost little
/// more in total than one transaction for a whole beat, and hold the connection for a sixth as long.
pub(super) const ROWS_AT_ONCE: usize = 16_384;

/// The leader's ledgers; see the module doc. Blocking.
pub(crate) struct Ledgers {
    conn: Mutex<Connection>,
}

/// A hold, as `grp`, `source` and `place` name it in both stores.
pub(crate) type HoldName = (String, String, String);

impl Ledgers {
    /// Opens `ledgers.db` at `path`, setting a damaged one aside for an empty one. The bool is whether the file
    /// opened had no ledger yet: new, or just set aside.
    pub(crate) fn open(path: &Path) -> Result<(Ledgers, bool), StoreError> {
        let mut conn = Connection::open(path)?;
        if let Some(found) = damage(&conn, Check::Quick)? {
            // Closed first: the sidecars are renamed with the file, and a fresh connection must not find them.
            drop(conn);
            let kept = set_aside(path)?;
            tracing::warn!(
                name: "rebuilt", target: "store",
                path = %path.display(),
                kept = %kept.display(),
                damage = %found,
                "ledgers.db was damaged: set it aside and started an empty one, so sources read again what it held"
            );
            conn = Connection::open(path)?;
        }
        super::steps::say_statements(&mut conn, super::steps::Store::Ledgers)?;
        // Synchronous NORMAL: in WAL it is safe from corruption and from a process crash. Its only cost is that the
        // last commits may roll back after a power loss, which costs reading those items again.
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        make_private(path)?;
        let applied: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        super::steps::upgrade_sqlite(&mut conn, "ledgers.db", STEPS).map_err(StoreError::failed)?;
        Ok((Ledgers { conn: Mutex::new(conn) }, applied == 0))
    }

    /// Writes `removed`, then `added`, into `key`'s ledger in `group`: an added entry replaces its item's, and a
    /// removed item leaves the ledger.
    ///
    /// It writes [`ROWS_AT_ONCE`] rows to a transaction, so the connection is free between transactions. An error can
    /// leave some rows written: the holder sends the same progress again, and writing it again has the result of
    /// writing it once.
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
            let hold = hold_id(&tx, group, key)?;
            let mut change: i64 = 0;
            {
                // Removals first (`Progress`): an item gone and back in one change is held.
                let mut remove = tx.prepare_cached("DELETE FROM ledger WHERE hold = ?1 AND item = ?2")?;
                for item in removing {
                    change -= i64::from(remove.execute((hold, item))? > 0);
                }
                // An insert, then an update when the item was there: only the insert changes the count, and an item
                // read for the first time, the usual one, takes one statement.
                let mut insert = tx.prepare_cached(
                    "INSERT INTO ledger (hold, item, entry) VALUES (?1, ?2, ?3) ON CONFLICT (hold, item) DO NOTHING",
                )?;
                let mut update = tx.prepare_cached("UPDATE ledger SET entry = ?3 WHERE hold = ?1 AND item = ?2")?;
                for entry in adding {
                    if insert.execute((hold, &entry.item, &entry.entry))? > 0 {
                        change += 1;
                    } else {
                        update.execute((hold, &entry.item, &entry.entry))?;
                    }
                }
            }
            tx.execute("UPDATE holds SET entries = entries + ?2 WHERE id = ?1", (hold, change))?;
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
        // `?4 IS NULL` rather than two statements: the first page is the one with nothing before it.
        let mut stmt = conn.prepare_cached(
            "SELECT l.item, l.entry FROM ledger l JOIN holds h ON h.id = l.hold
              WHERE h.grp = ?1 AND h.source = ?2 AND h.place = ?3 AND (?4 IS NULL OR l.item > ?4)
              ORDER BY l.item LIMIT ?5",
        )?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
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

    /// Returns how many items each hold's ledger keeps. A hold with no ledger is not named.
    pub(crate) fn sizes(&self) -> Result<HashMap<HoldName, u64>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached("SELECT grp, source, place, entries FROM holds")?;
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
        let hold: Option<i64> = tx
            .query_row(
                "SELECT id FROM holds WHERE grp = ?1 AND source = ?2 AND place = ?3",
                (group, &key.source, &key.place),
                |row| row.get(0),
            )
            .optional()?;
        if let Some(hold) = hold {
            tx.execute("DELETE FROM ledger WHERE hold = ?1", [hold])?;
            tx.execute("DELETE FROM holds WHERE id = ?1", [hold])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Copies, in one transaction, the ledgers `leader.db` kept for the holds that `leader.db` still keeps. Returns
    /// how many rows it copied.
    pub(crate) fn copy_from(&self, leader: &Connection) -> Result<usize, StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let mut rows = leader.prepare(
            "SELECT l.grp, l.source, l.place, l.item, l.entry
               FROM source_ledger l JOIN source_holds h USING (grp, source, place)",
        )?;
        let mut copied = 0;
        {
            let mut insert = tx.prepare("INSERT INTO ledger (hold, item, entry) VALUES (?1, ?2, ?3)")?;
            let mut holds: HashMap<HoldName, i64> = HashMap::new();
            let mut read = rows.query([])?;
            while let Some(row) = read.next()? {
                let name: HoldName = (row.get(0)?, row.get(1)?, row.get(2)?);
                let hold = match holds.get(&name) {
                    Some(&hold) => hold,
                    None => {
                        let key = SourceKey {
                            source: name.1.clone(),
                            place: name.2.clone(),
                        };
                        let hold = hold_id(&tx, &name.0, &key)?;
                        holds.insert(name, hold);
                        hold
                    }
                };
                insert.execute((hold, row.get::<_, String>(3)?, row.get::<_, String>(4)?))?;
                copied += 1;
            }
        }
        tx.execute(
            "UPDATE holds SET entries = (SELECT count(*) FROM ledger WHERE hold = holds.id)",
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

/// Returns `key`'s hold id in `group`, made if it has none.
fn hold_id(tx: &Transaction<'_>, group: &str, key: &SourceKey) -> rusqlite::Result<i64> {
    tx.execute(
        "INSERT INTO holds (grp, source, place) VALUES (?1, ?2, ?3) ON CONFLICT (grp, source, place) DO NOTHING",
        (group, &key.source, &key.place),
    )?;
    tx.query_row(
        "SELECT id FROM holds WHERE grp = ?1 AND source = ?2 AND place = ?3",
        (group, &key.source, &key.place),
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {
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
        assert!(ledgers.sizes().unwrap().is_empty(), "a forgotten hold kept its row");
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
}
