//! Which worker each single-worker source and table is assigned to, and how far each source has read.

use rusqlite::OptionalExtension;

use super::Store;
use crate::heartbeat::{AssignmentKey, AssignmentKind, LedgerEntry, SourceKey};
use crate::io::Progress;
use crate::leader::store::{AssignedSource, SourceAssignment, StoreError};

impl Store {
    /// Which worker `key` is assigned to in `group`, and the cursor a source resumes from. `None` when no worker ever
    /// has.
    pub(crate) fn assignment(&self, group: &str, key: &AssignmentKey) -> Result<Option<SourceAssignment>, StoreError> {
        let conn = self.conn();
        let assignment = conn
            .query_row(
                "SELECT worker, cursor FROM assignments WHERE grp = ?1 AND kind = ?2 AND name = ?3 AND place = ?4",
                (group, key.kind.as_str(), &key.name, &key.place),
                |row| {
                    Ok(SourceAssignment {
                        worker: row.get(0)?,
                        cursor: row.get(1)?,
                    })
                },
            )
            .optional()?;
        Ok(assignment)
    }

    /// Gives `key` in `group` to `worker`, and returns the cursor the source resumes from. The source's progress is
    /// kept.
    pub(crate) fn assign(&self, group: &str, key: &AssignmentKey, worker: &str) -> Result<Option<String>, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let cursor = tx.query_row(
            "INSERT INTO assignments (grp, kind, name, place, worker) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(grp, kind, name, place) DO UPDATE SET worker = excluded.worker
             RETURNING cursor",
            (group, key.kind.as_str(), &key.name, &key.place, worker),
            |row| row.get(0),
        )?;
        tx.commit()?;
        Ok(cursor)
    }

    /// Records what the assigned worker has delivered of `key`: an added entry replaces its item's, a removed item leaves
    /// the ledger, and a cursor replaces the one kept. The caller has checked that the progress is the assigned
    /// worker's, and keeps the assignment where it is until this returns. A key with no assigned worker keeps no
    /// cursor.
    ///
    /// The ledger is written first ([`crate::leader::ledgers::Ledgers::write`]) and the cursor after it, so an error
    /// leaves the cursor where it was: the assigned worker sends the same progress again, and writing it again has the
    /// result of writing it once.
    pub(crate) fn apply_source_progress(
        &self,
        group: &str,
        key: &SourceKey,
        progress: &Progress,
    ) -> Result<(), StoreError> {
        self.ledgers.write(group, key, &progress.removed, &progress.added)?;
        if let Some(cursor) = &progress.cursor {
            self.conn().execute(
                "UPDATE assignments SET cursor = ?4 WHERE grp = ?1 AND kind = 'source' AND name = ?2 AND place = ?3",
                (group, &key.source, &key.place, cursor),
            )?;
        }
        Ok(())
    }

    /// Up to `limit` of `key`'s ledger entries in item order, starting after the item `after`
    /// ([`crate::leader::ledgers::Ledgers::page`]).
    pub(crate) fn ledger_page(
        &self,
        group: &str,
        key: &SourceKey,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        self.ledgers.page(group, key, after, limit)
    }

    /// Every assignment of a source, in every group and at every place, with its ledger's size. One read of each store
    /// for the whole fleet, so a page polling it costs two queries however many sources there are. The size is kept as
    /// the ledger changes, so reading it counts nothing.
    pub fn assigned_sources(&self) -> Result<Vec<AssignedSource>, StoreError> {
        let sizes = self.ledgers.sizes()?;
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT grp, name, place, worker FROM assignments WHERE kind = 'source' ORDER BY grp, name, place",
        )?;
        let rows = stmt
            .query_map([], |row| {
                let name: (String, String, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
                let ledger_entries = sizes.get(&name).copied().unwrap_or(0);
                let (group, source, place) = name;
                Ok(AssignedSource {
                    group,
                    key: SourceKey { source, place },
                    worker: row.get(3)?,
                    ledger_entries,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Every hold of either kind, by group.
    pub(crate) fn assigned(&self) -> Result<Vec<(String, AssignmentKey)>, StoreError> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT grp, kind, name, place FROM assignments ORDER BY grp, kind, name, place")?;
        let rows = stmt
            .query_map([], |row| {
                let kind = match row.get::<_, String>(1)?.as_str() {
                    "source" => AssignmentKind::Source,
                    "table" => AssignmentKind::Table,
                    other => {
                        let unknown = format!("an assignment of the unknown kind {other:?}").into();
                        return Err(rusqlite::Error::FromSqlConversionFailure(
                            1,
                            rusqlite::types::Type::Text,
                            unknown,
                        ));
                    }
                };
                Ok((
                    row.get(0)?,
                    AssignmentKey {
                        kind,
                        name: row.get(2)?,
                        place: row.get(3)?,
                    },
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Forgets `key` in `group`: its assignment, and a source's cursor and whole ledger. For a source no bundle reads
    /// any more, or a table no worker writes; a source or table that comes back starts afresh. The ledger goes first,
    /// so an error between the two leaves an assignment that reads everything again rather than a ledger nobody keeps.
    pub(crate) fn forget(&self, group: &str, key: &AssignmentKey) -> Result<(), StoreError> {
        let source = key.kind == AssignmentKind::Source;
        if source {
            let ledger = SourceKey {
                source: key.name.clone(),
                place: key.place.clone(),
            };
            self.ledgers.forget(group, &ledger)?;
        }
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM assignments WHERE grp = ?1 AND kind = ?2 AND name = ?3 AND place = ?4",
            (group, key.kind.as_str(), &key.name, &key.place),
        )?;
        if source {
            tx.execute(
                "DELETE FROM source_ledger WHERE grp = ?1 AND source = ?2 AND place = ?3",
                (group, &key.name, &key.place),
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{store, temp_key};
    use super::*;

    /// A fresh file takes the step, and an assignment with its cursor and ledger reads back the same after reopening.
    #[test]
    fn an_assignment_and_its_progress_survive_reopening() {
        let dir = std::env::temp_dir().join(format!("smeltr-holds-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("holds.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();
        let source = SourceKey {
            source: "logs".to_string(),
            place: "bucket/prefix".to_string(),
        };
        let entry = |item: &str, entry: &str| LedgerEntry {
            item: item.to_string(),
            entry: entry.to_string(),
        };

        let first = Store::open(&db, &key).unwrap();
        assert_eq!(first.assignment("g", &AssignmentKey::from(&source)).unwrap(), None);
        first.assign("g", &AssignmentKey::from(&source), "w1").unwrap();
        first
            .apply_source_progress(
                "g",
                &source,
                &Progress {
                    cursor: Some("c1".to_string()),
                    added: vec![entry("a", "v1"), entry("b", "v1"), entry("c", "v1")],
                    removed: Vec::new(),
                },
            )
            .unwrap();
        first
            .apply_source_progress(
                "g",
                &source,
                &Progress {
                    cursor: None,
                    added: vec![entry("a", "v2")],
                    removed: vec!["b".to_string(), "never-there".to_string()],
                },
            )
            .unwrap();
        // A new assigned worker keeps what the old one delivered.
        let resumes_from = first.assign("g", &AssignmentKey::from(&source), "w2").unwrap();
        assert_eq!(resumes_from.as_deref(), Some("c1"));
        drop(first);

        let again = Store::open(&db, &key).unwrap();
        assert_eq!(
            again.assignment("g", &AssignmentKey::from(&source)).unwrap(),
            Some(SourceAssignment {
                worker: "w2".to_string(),
                cursor: Some("c1".to_string()),
            })
        );
        assert_eq!(again.ledger_page("g", &source, None, 10).unwrap().len(), 2);
        assert_eq!(again.ledger_page("g", &source, None, 1).unwrap(), [entry("a", "v2")]);
        assert_eq!(
            again.ledger_page("g", &source, Some("a"), 10).unwrap(),
            [entry("c", "v1")]
        );
        // Another group, another place: nothing of this one's.
        assert_eq!(again.assignment("h", &AssignmentKey::from(&source)).unwrap(), None);
        let moved = SourceKey {
            place: "bucket/other".to_string(),
            ..source.clone()
        };
        assert!(again.ledger_page("g", &moved, None, 1).unwrap().is_empty());
    }

    /// An assignment whose commit fails is an error, and the worker it had keeps it.
    #[test]
    fn an_assignment_that_is_not_committed_is_an_error() {
        let store = store();
        let key = AssignmentKey::from(&SourceKey {
            source: "logs".to_string(),
            place: "bucket/prefix".to_string(),
        });
        store.assign("g", &key, "w1").unwrap();
        // SQLite checks a deferred foreign key at the commit, not at the statement, so this row fails the commit.
        let refuse = "PRAGMA foreign_keys = ON;
             CREATE TEMP TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TEMP TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TEMP TRIGGER refuse AFTER UPDATE ON assignments BEGIN INSERT INTO child VALUES (1); END;";
        store.conn().execute_batch(refuse).unwrap();

        store.assign("g", &key, "w2").unwrap_err();
        assert_eq!(store.assignment("g", &key).unwrap().unwrap().worker, "w1");
    }

    /// Forgetting a source drops its assignment and its ledger, and nothing of the same source in another group or at
    /// another place. Taken again, it starts afresh.
    #[test]
    fn a_forgotten_source_starts_afresh() {
        let store = store();
        let here = SourceKey {
            source: "s".to_string(),
            place: "bucket/a".to_string(),
        };
        let there = SourceKey {
            place: "bucket/b".to_string(),
            ..here.clone()
        };
        let progress = Progress {
            cursor: Some("listed".to_string()),
            added: vec![LedgerEntry {
                item: "x".to_string(),
                entry: "v".to_string(),
            }],
            removed: Vec::new(),
        };
        for (group, key) in [("g", &here), ("g", &there), ("h", &here)] {
            store.assign(group, &AssignmentKey::from(key), "w1").unwrap();
            store.apply_source_progress(group, key, &progress).unwrap();
        }

        store.forget("g", &AssignmentKey::from(&here)).unwrap();

        assert_eq!(store.assignment("g", &AssignmentKey::from(&here)).unwrap(), None);
        assert!(store.ledger_page("g", &here, None, 10).unwrap().is_empty());
        let left: Vec<_> = store
            .assigned_sources()
            .unwrap()
            .into_iter()
            .map(|h| (h.group, h.key.place, h.ledger_entries))
            .collect();
        assert_eq!(
            left,
            [
                ("g".to_string(), "bucket/b".to_string(), 1),
                ("h".to_string(), "bucket/a".to_string(), 1)
            ]
        );

        store.assign("g", &AssignmentKey::from(&here), "w2").unwrap();
        assert_eq!(
            store.assignment("g", &AssignmentKey::from(&here)).unwrap(),
            Some(SourceAssignment {
                worker: "w2".to_string(),
                cursor: None,
            })
        );
        assert_eq!(store.assigned_sources().unwrap()[0].ledger_entries, 0);
    }

    /// Every assignment reads back with its own ledger's size: one with no ledger counts none, and a ledger left at
    /// another place or in another group is not counted toward this one.
    #[test]
    fn assigned_sources_counts_each_assignments_own_ledger() {
        let store = store();
        let key = |source: &str, place: &str| SourceKey {
            source: source.to_string(),
            place: place.to_string(),
        };
        let items = |names: &[&str]| Progress {
            cursor: None,
            added: names
                .iter()
                .map(|item| LedgerEntry {
                    item: item.to_string(),
                    entry: "v1".to_string(),
                })
                .collect(),
            removed: Vec::new(),
        };
        let (logs, moved, cursor) = (key("logs", "s3://b/new"), key("logs", "s3://b/old"), key("tables", "t"));
        store.assign("g", &AssignmentKey::from(&logs), "w1").unwrap();
        store.apply_source_progress("g", &logs, &items(&["a", "b"])).unwrap();
        store.assign("g", &AssignmentKey::from(&moved), "w0").unwrap();
        store
            .apply_source_progress("g", &moved, &items(&["a", "b", "c"]))
            .unwrap();
        store.assign("g", &AssignmentKey::from(&cursor), "w2").unwrap();
        store.assign("h", &AssignmentKey::from(&logs), "w3").unwrap();
        store.apply_source_progress("h", &logs, &items(&["z"])).unwrap();

        let assigned = |group: &str, key: &SourceKey, worker: &str, ledger_entries: u64| AssignedSource {
            group: group.to_string(),
            key: key.clone(),
            worker: worker.to_string(),
            ledger_entries,
        };
        assert_eq!(
            store.assigned_sources().unwrap(),
            vec![
                assigned("g", &logs, "w1", 2),
                assigned("g", &moved, "w0", 3),
                assigned("g", &cursor, "w2", 0),
                assigned("h", &logs, "w3", 1),
            ]
        );

        // An item read again keeps one entry; an item gone leaves the count.
        store.apply_source_progress("g", &logs, &items(&["a"])).unwrap();
        let gone = Progress {
            cursor: None,
            added: Vec::new(),
            removed: vec!["b".to_string(), "never-held".to_string()],
        };
        store.apply_source_progress("g", &logs, &gone).unwrap();
        assert_eq!(store.assigned_sources().unwrap()[0], assigned("g", &logs, "w1", 1));
    }

    /// Progress of more rows than one transaction holds is written whole, removals before additions, and its cursor
    /// only after every row. A write that fails partway leaves the cursor where it was, and the same progress sent
    /// again has the result of one write.
    #[test]
    fn progress_past_one_transaction_lands_whole_and_again_as_once() {
        let store = store();
        let key = SourceKey {
            source: "logs".to_string(),
            place: "s3://b/".to_string(),
        };
        let entry = |item: String| LedgerEntry {
            item,
            entry: "v".to_string(),
        };
        let rows = crate::leader::ledgers::ROWS_AT_ONCE + 5;
        store.assign("g", &AssignmentKey::from(&key), "w1").unwrap();
        let first = Progress {
            cursor: Some("c0".to_string()),
            added: (0..rows).map(|i| entry(format!("old-{i}"))).collect(),
            removed: Vec::new(),
        };
        store.apply_source_progress("g", &key, &first).unwrap();

        // Every old item goes, and old-0 comes back last, a transaction after the one that removed it.
        let progress = Progress {
            cursor: Some("c1".to_string()),
            added: (0..rows)
                .map(|i| entry(format!("new-{i}")))
                .chain([entry("old-0".to_string())])
                .collect(),
            removed: (0..rows).map(|i| format!("old-{i}")).collect(),
        };
        store.ledgers.run(
            "CREATE TEMP TRIGGER refuse BEFORE INSERT ON ledger WHEN NEW.item = 'old-0'
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        );
        store.apply_source_progress("g", &key, &progress).unwrap_err();
        let cursor = || {
            store
                .assignment("g", &AssignmentKey::from(&key))
                .unwrap()
                .unwrap()
                .cursor
        };
        assert_eq!(
            cursor().as_deref(),
            Some("c0"),
            "the cursor moved past rows not written"
        );

        store.ledgers.run("DROP TRIGGER refuse");
        store.apply_source_progress("g", &key, &progress).unwrap();
        assert_eq!(cursor().as_deref(), Some("c1"));
        let mut items: Vec<String> = store
            .ledger_page("g", &key, None, 2 * rows)
            .unwrap()
            .into_iter()
            .map(|e| e.item)
            .collect();
        let mut expected: Vec<String> = (0..rows).map(|i| format!("new-{i}")).collect();
        expected.push("old-0".to_string());
        items.sort_unstable();
        expected.sort_unstable();
        assert_eq!(items, expected);
        let counted = store.assigned_sources().unwrap()[0].ledger_entries;
        assert_eq!(
            counted,
            u64::try_from(rows + 1).unwrap(),
            "the ledger's count drifted from its rows"
        );
    }
}
