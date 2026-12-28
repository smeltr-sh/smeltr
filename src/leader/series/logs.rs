//! Logs: what the fleet's workers and the leader itself logged, stored and searched.

use super::super::AppState;
use super::*;

/// One stored log, as the leader holds it. Every string here already passed through the heartbeat's
/// bounds (`heartbeat::MAX_TEXT_LEN` and friends), so what is here is what the fleet delivered rather
/// than what its call site said.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StoredLog {
    pub(crate) id: i64,
    pub(crate) at_ms: i64,
    pub(crate) worker_id: String,
    pub(crate) group_id: Option<String>,
    pub(crate) thread_name: Option<String>,
    pub(crate) level: String,
    pub(crate) class: Option<String>,
    pub(crate) r#type: String,
    pub(crate) service: Option<String>,
    pub(crate) message: String,
    /// The field list as it was delivered, still JSON: nothing here reads it, and whatever renders it wants
    /// the pairs rather than a shape this layer invented.
    pub(crate) fields_json: String,
}

/// What one worker last logged of one class and type about one subject, as [`RegistryStore::latest_log_by_type`]
/// reads it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LoggedType {
    pub(crate) worker_id: String,
    pub(crate) class: Option<String>,
    pub(crate) r#type: String,
    /// The group the latest row was delivered under.
    pub(crate) group_id: Option<String>,
    /// The latest row's level, message and fields.
    pub(crate) level: String,
    pub(crate) message: String,
    /// As [`StoredLog::fields_json`] holds it.
    pub(crate) fields_json: String,
    /// When the latest row was logged.
    pub(crate) at_ms: i64,
    /// When the earliest row read of this class and type about this subject was logged.
    pub(crate) first_ms: i64,
}

/// Which rows a read of the logs table may answer with, by the group each is filed under.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) enum Filed<'a> {
    #[default]
    Any,
    /// Only rows filed under some group.
    InAGroup,
    /// Only rows filed under one of these groups.
    In(&'a [String]),
}

/// What to narrow a read of the logs table by. Every field is optional and absent means "any", so the
/// default asks for the newest of everything.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LogFilter<'a> {
    /// Exactly these levels. Levels do not nest here: asking for `warn` is asking for `warn`, and a caller
    /// wanting warnings and errors together asks for both.
    pub(crate) levels: &'a [String],
    pub(crate) worker_id: Option<&'a str>,
    pub(crate) group_id: Option<&'a str>,
    pub(crate) filed: Filed<'a>,
    pub(crate) class: Option<&'a str>,
    /// Matched anywhere in the type, the same as `message_contains` is against the message, or whole when
    /// `type_exact`: a type that names one line can be part of another's.
    pub(crate) r#type: Option<&'a str>,
    pub(crate) type_exact: bool,
    pub(crate) service: Option<&'a str>,
    /// The sources, destinations and pipelines a line must be about, all of them, each by the field that names it
    /// (`source = "orders"`).
    pub(crate) about: Vec<(&'static str, &'a str)>,
    /// Matched anywhere in the message. Truncated at delivery, so this cannot find what was cut.
    pub(crate) message_contains: Option<&'a str>,
    pub(crate) since_ms: Option<i64>,
    pub(crate) until_ms: Option<i64>,
    /// Rows below this id -- the "older" page. At most one of `before_id`/`after_id` is set; both together
    /// read as a range.
    pub(crate) before_id: Option<i64>,
    /// Rows above this id -- the "newer" page, walking back toward the current head.
    pub(crate) after_id: Option<i64>,
}

/// Logs the leader keeps for the fleet. A row cap rather than an age: a quiet fleet should still have its
/// last words, and a loud one must not grow the store without bound. `id` rises with arrival, so the newest rows
/// are the ones past the cap from the other end.
pub(super) const LOGS_KEPT: i64 = 100_000;

/// `%` and `_` are wildcards to `LIKE`, so a search for them must say so. Paired with `ESCAPE '\\'` at every
/// call, and `\\` itself is escaped first or it would escape the escape.
fn like_escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

impl RegistryStore {
    /// Record what one worker said about itself. Best-effort like the series: a heartbeat must not fail because
    /// the leader could not write down what it carried. Each line is filed under `group_id`, the group that said it,
    /// or, where none did, under the group its own `group` field names: that group's viewers read it.
    pub(crate) fn record_logs(
        &self,
        worker_id: &str,
        boot_id: u64,
        group_id: Option<&str>,
        events: &[crate::heartbeat::LogDto],
    ) -> Result<(), StoreError> {
        if events.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            // `OR IGNORE` against the unique key: a heartbeat whose answer was lost is sent again with the same
            // events, and the second arrival must leave the table as the first did.
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO logs \
                 (at_ms, worker_id, boot_id, seq, thread_name, level, class, type, service, site, message, \
                  fields_json, group_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            )?;
            for event in events {
                let fields = serde_json::to_string(&event.fields).unwrap_or_else(|_| "[]".to_string());
                let (class, kind) = event.class_and_type();
                stmt.execute(params![
                    event.timestamp_ms,
                    worker_id,
                    // A log from the worker's runtime counts its sequence in that process's life, not this
                    // request's, so it dedupes against the right one.
                    event.boot_id.unwrap_or(boot_id) as i64,
                    event.seq as i64,
                    event.thread,
                    event.level,
                    class,
                    kind,
                    event.service,
                    // What a build before lines had types reads, should the leader be rolled back to one.
                    event.site,
                    event.message,
                    fields,
                    group_id.or_else(|| event.named_group()),
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Newest first, at most `limit`, from a keyset position: [`LogFilter::before_id`] and
    /// [`LogFilter::after_id`] bound `id`, so a result stays correct against the row cap `maintain`
    /// enforces -- pruning deletes only the oldest rows, which a bounding id never revisits, where an
    /// offset would silently skip or repeat rows as the table shifts under it.
    ///
    /// `after_id` walks toward the newest and is fetched ascending so `LIMIT` bounds the right end of the
    /// range, then reversed; every other case is already newest-first.
    ///
    /// No index covers `level`, `class`, `type`, `service`, `message` or the fields (only `at_ms` and the delivery
    /// key). At the cap of [`LOGS_KEPT`] the worst case -- a substring or an object that matches nothing, so every
    /// row is read -- measures ~13 ms for a substring and ~30 ms for an object, and an ordinary filtered page ~1-4 ms
    /// (an object's measured on an in-memory store of 100,000 lines with three fields each). The cap is doing the
    /// work an index would, so there is none.
    pub(crate) fn logs(&self, filter: &LogFilter, limit: usize) -> Result<Vec<StoredLog>, StoreError> {
        let mut sql = String::from(
            "SELECT id, at_ms, worker_id, group_id, thread_name, level, class, type, service, message, fields_json \
             FROM logs WHERE 1 = 1",
        );
        let mut args: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();

        if !filter.levels.is_empty() {
            let holes = std::iter::repeat_n("?", filter.levels.len())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND level IN ({holes})"));
            for level in filter.levels {
                args.push(Box::new(level.clone()));
            }
        }
        match filter.filed {
            Filed::Any => {}
            Filed::InAGroup => sql.push_str(" AND group_id IS NOT NULL"),
            Filed::In(groups) => {
                let holes = std::iter::repeat_n("?", groups.len()).collect::<Vec<_>>().join(", ");
                sql.push_str(&format!(" AND group_id IN ({holes})"));
                for group in groups {
                    args.push(Box::new(group.clone()));
                }
            }
        }
        for (column, value) in [
            ("worker_id", filter.worker_id),
            ("group_id", filter.group_id),
            ("class", filter.class),
            ("type", filter.r#type.filter(|_| filter.type_exact)),
            ("service", filter.service),
        ] {
            if let Some(value) = value {
                sql.push_str(&format!(" AND {column} = ?"));
                args.push(Box::new(value.to_string()));
            }
        }
        // A line names what it is about among its fields; a line a shared client logs names each source it serves.
        // The pair is found in the column's text as `record_logs` wrote it, so no row is parsed.
        for &(field, id) in &filter.about {
            sql.push_str(" AND instr(fields_json, ?) > 0");
            let pair = (field, crate::heartbeat::FieldValueDto::Str(id.to_string()));
            args.push(Box::new(serde_json::to_string(&pair).expect("a name and a string")));
        }
        // `escape`d, so a type or message containing `%` or `_` searches for those characters rather than for
        // every row.
        let type_contains = filter.r#type.filter(|_| !filter.type_exact);
        for (column, value) in [("type", type_contains), ("message", filter.message_contains)] {
            if let Some(text) = value {
                sql.push_str(&format!(" AND {column} LIKE ? ESCAPE '\\'"));
                args.push(Box::new(format!("%{}%", like_escape(text))));
            }
        }
        for (op, value) in [(">=", filter.since_ms), ("<=", filter.until_ms)] {
            if let Some(value) = value {
                sql.push_str(&format!(" AND at_ms {op} ?"));
                args.push(Box::new(value));
            }
        }
        if let Some(id) = filter.after_id {
            sql.push_str(" AND id > ?");
            args.push(Box::new(id));
        }
        if let Some(id) = filter.before_id {
            sql.push_str(" AND id < ?");
            args.push(Box::new(id));
        }
        // Ascending only for `after_id`, so `LIMIT` keeps the rows nearest it rather than the oldest ones.
        let ascending = filter.after_id.is_some();
        sql.push_str(if ascending {
            " ORDER BY id ASC LIMIT ?"
        } else {
            " ORDER BY id DESC LIMIT ?"
        });
        args.push(Box::new(limit as i64));

        let conn = self.conn.lock();
        let mut stmt = conn.prepare(&sql)?;
        let mut rows: Vec<StoredLog> = stmt
            .query_map(rusqlite::params_from_iter(args.iter().map(|a| a.as_ref())), |r| {
                Ok(StoredLog {
                    id: r.get(0)?,
                    at_ms: r.get(1)?,
                    worker_id: r.get(2)?,
                    group_id: r.get(3)?,
                    thread_name: r.get(4)?,
                    level: r.get(5)?,
                    class: r.get(6)?,
                    r#type: r.get(7)?,
                    service: r.get(8)?,
                    message: r.get(9)?,
                    fields_json: r.get(10)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        if ascending {
            rows.reverse();
        }
        Ok(rows)
    }

    /// The latest row each worker logged of each class and type about each subject (whichever of its `source`,
    /// `destination`, `pipeline` or `subject` fields the line carries first, or none) at one of `levels`, within
    /// `[since_ms, until_ms]` -- one entry per (worker, class, type, subject), not one per row. Per subject because
    /// one worker can log one line about two destinations, and each is told on its own warning.
    /// `worker_logged_warnings` wants one warning per worker, class and type, so it does the grouping here rather
    /// than paging through every qualifying row itself: a page walk needs a cap on how many pages to read, and any
    /// cap short of the whole table can let a noisy worker's rows fill it before the scan reaches an older, quieter
    /// one's own inside the same window. A single query has no such cap to pick -- it reads the window once,
    /// whatever the table holds, and groups as it goes.
    ///
    /// Window functions rather than a bare column beside `MAX(at_ms)`: an entry wants both the latest row and the
    /// earliest time, and SQLite says which row a bare column comes from only when one `MIN` or `MAX` stands alone.
    /// Two rows at the same `at_ms` go to the one that arrived last.
    pub(crate) fn latest_log_by_type(
        &self,
        levels: &[String],
        since_ms: i64,
        until_ms: i64,
    ) -> Result<Vec<LoggedType>, StoreError> {
        if levels.is_empty() {
            return Ok(Vec::new());
        }
        let holes = std::iter::repeat_n("?", levels.len()).collect::<Vec<_>>().join(", ");
        let sql = format!(
            "SELECT worker_id, class, type, group_id, level, message, fields_json, at_ms, first_ms FROM ( \
                 SELECT worker_id, class, type, group_id, level, message, fields_json, at_ms, \
                     MIN(at_ms) OVER (PARTITION BY worker_id, class, type, subject) AS first_ms, \
                     ROW_NUMBER() OVER (PARTITION BY worker_id, class, type, subject ORDER BY at_ms DESC, id DESC) \
                         AS nth \
                 FROM ( \
                     SELECT *, (SELECT CAST(json_extract(f.value, '$[1].value') AS TEXT) \
                                FROM json_each(logs.fields_json) AS f \
                                WHERE json_extract(f.value, '$[0]') IN ('source', 'destination', 'pipeline', 'subject') \
                                LIMIT 1) AS subject \
                     FROM logs WHERE level IN ({holes}) AND at_ms >= ? AND at_ms <= ? \
                 ) \
             ) WHERE nth = 1"
        );
        let mut args: Vec<Box<dyn rusqlite::ToSql>> = levels
            .iter()
            .map(|level| Box::new(level.clone()) as Box<dyn rusqlite::ToSql>)
            .collect();
        args.push(Box::new(since_ms));
        args.push(Box::new(until_ms));

        let conn = self.conn.lock();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(args.iter().map(|a| a.as_ref())), |r| {
                Ok(LoggedType {
                    worker_id: r.get(0)?,
                    class: r.get(1)?,
                    r#type: r.get(2)?,
                    group_id: r.get(3)?,
                    level: r.get(4)?,
                    message: r.get(5)?,
                    fields_json: r.get(6)?,
                    at_ms: r.get(7)?,
                    first_ms: r.get(8)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }
}

/// The worker id a leader's own logs are kept under, where no worker of its own carries them.
pub(crate) const LEADER_LOGS: &str = "leader";

/// How often a leader writes what it has logged into its store.
const LEADER_LOGS_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// Write what this leader logs into its own store, where `GET /api/logs` reads the fleet's. Runs for the life of the
/// process; [`crate::logs::mark_leader_thread`] is what queues them.
pub async fn keep_own_logs(state: AppState) {
    loop {
        tokio::time::sleep(LEADER_LOGS_EVERY).await;
        let registry = state.registry.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let events = crate::logs::leader_pending_map(crate::heartbeat::LOGS_PER_HEARTBEAT, |event| {
                crate::heartbeat::LogDto::from(event)
            });
            // Best-effort like a heartbeat's: a store that refuses them says so, and they are not held for a retry
            // that would refuse them again.
            registry.record_logs(LEADER_LOGS, crate::logs::boot_id(), None, &events);
            crate::logs::leader_delivered(events.len());
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::memory_store;
    use super::*;

    /// `line` as `class.type`, or `class.type@service`.
    fn named(line: &str) -> (Option<String>, String, Option<String>) {
        let (line, service) = line
            .split_once('@')
            .map_or((line, None), |(l, s)| (l, Some(s.to_string())));
        let (class, kind) = line.split_once('.').expect("a class and a type");
        (Some(class.to_string()), kind.to_string(), service)
    }

    fn log(seq: u64, line: &str) -> crate::heartbeat::LogDto {
        let (class, r#type, service) = named(line);
        crate::heartbeat::LogDto {
            seq,
            timestamp_ms: 1,
            level: "warn".to_string(),
            class,
            r#type,
            service,
            site: String::new(),
            message: "a source is blocked".to_string(),
            thread: Some("reader-0".to_string()),
            boot_id: None,
            fields: vec![(
                "subject".to_string(),
                crate::heartbeat::FieldValueDto::Str("orders".to_string()),
            )],
        }
    }

    fn kept(store: &RegistryStore) -> i64 {
        store
            .conn
            .lock()
            .query_row("SELECT COUNT(*) FROM logs", [], |r| r.get(0))
            .unwrap()
    }

    /// The group a log was delivered under is stored beside it, including for a worker running nothing --
    /// which is the case the column exists for, since such a worker reports no threads and so no group anywhere
    /// else in its heartbeat.
    #[test]
    fn a_log_keeps_the_group_it_was_delivered_under() {
        let store = memory_store();
        store
            .record_logs("w-1", 7, Some("west"), &[log(0, "deploy.commit_not_loadable")])
            .unwrap();
        // A worker too old to state one: no group, rather than a group named "".
        store
            .record_logs("w-2", 7, None, &[log(0, "processes.started")])
            .unwrap();

        let groups: Vec<Option<String>> = store
            .conn
            .lock()
            .prepare("SELECT group_id FROM logs ORDER BY worker_id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(groups, vec![Some("west".to_string()), None]);
    }

    fn at(seq: u64, at_ms: i64, level: &str, line: &str, message: &str) -> crate::heartbeat::LogDto {
        let (class, r#type, service) = named(line);
        crate::heartbeat::LogDto {
            seq,
            timestamp_ms: at_ms,
            level: level.to_string(),
            class,
            r#type,
            service,
            site: String::new(),
            message: message.to_string(),
            thread: Some("reader-0".to_string()),
            boot_id: None,
            fields: Vec::new(),
        }
    }

    fn seeded() -> RegistryStore {
        let store = memory_store();
        store
            .record_logs(
                "w-1",
                7,
                Some("west"),
                &[
                    at(0, 100, "info", "processes.started", "worker starting"),
                    at(
                        1,
                        200,
                        "warn",
                        "enrollment.enroll_failed",
                        "enrollment failed, and will be retried",
                    ),
                    at(2, 300, "error", "pipelines.rows_rejected", "a destination refused rows"),
                ],
            )
            .unwrap();
        store
            .record_logs(
                "w-2",
                7,
                Some("east"),
                &[at(
                    0,
                    400,
                    "error",
                    "destinations.bulk_refused@elasticsearch",
                    "100% refused",
                )],
            )
            .unwrap();
        store
    }

    /// One entry per worker, class and type: the latest row's words and group, beside the earliest row's time.
    /// Levels not asked for and rows outside the window are not read at all.
    #[test]
    fn latest_log_by_type_gives_each_lines_latest_row_and_earliest_time() {
        let store = memory_store();
        store
            .record_logs(
                "w-1",
                7,
                Some("west"),
                &[
                    at(0, 50, "warn", "deploy.fetch_failed", "before the window"),
                    at(1, 100, "warn", "deploy.fetch_failed", "first"),
                    at(2, 150, "info", "deploy.fetch_failed", "not a level asked for"),
                    at(3, 200, "warn", "heartbeats.failed", "other line"),
                ],
            )
            .unwrap();
        // The same line, delivered later under another group.
        store
            .record_logs(
                "w-1",
                8,
                Some("east"),
                &[at(0, 300, "error", "deploy.fetch_failed", "latest")],
            )
            .unwrap();
        store
            .record_logs(
                "w-2",
                7,
                None,
                &[at(0, 250, "warn", "deploy.fetch_failed", "another worker")],
            )
            .unwrap();

        let levels = ["warn".to_string(), "error".to_string()];
        let mut rows = store.latest_log_by_type(&levels, 100, 1_000).unwrap();
        rows.sort_by(|a, b| (&a.worker_id, &a.class, &a.r#type).cmp(&(&b.worker_id, &b.class, &b.r#type)));
        assert_eq!(
            rows,
            vec![
                LoggedType {
                    worker_id: "w-1".to_string(),
                    class: Some("deploy".to_string()),
                    r#type: "fetch_failed".to_string(),
                    group_id: Some("east".to_string()),
                    level: "error".to_string(),
                    message: "latest".to_string(),
                    fields_json: "[]".to_string(),
                    at_ms: 300,
                    first_ms: 100,
                },
                LoggedType {
                    worker_id: "w-1".to_string(),
                    class: Some("heartbeats".to_string()),
                    r#type: "failed".to_string(),
                    group_id: Some("west".to_string()),
                    level: "warn".to_string(),
                    message: "other line".to_string(),
                    fields_json: "[]".to_string(),
                    at_ms: 200,
                    first_ms: 200,
                },
                LoggedType {
                    worker_id: "w-2".to_string(),
                    class: Some("deploy".to_string()),
                    r#type: "fetch_failed".to_string(),
                    group_id: None,
                    level: "warn".to_string(),
                    message: "another worker".to_string(),
                    fields_json: "[]".to_string(),
                    at_ms: 250,
                    first_ms: 250,
                },
            ]
        );
        assert!(store.latest_log_by_type(&[], 0, 1_000).unwrap().is_empty());
    }

    /// Each row's `class.type`.
    fn lines(rows: &[StoredLog]) -> Vec<String> {
        rows.iter()
            .map(|r| format!("{}.{}", r.class.as_deref().unwrap_or_default(), r.r#type))
            .collect()
    }

    /// Newest first, which is what makes paging safe against the row cap: `maintain` takes the oldest, so the top
    /// of the table never moves under a reader.
    #[test]
    fn an_unfiltered_read_gives_the_newest_first() {
        let rows = seeded().logs(&LogFilter::default(), 10).unwrap();
        assert_eq!(
            lines(&rows),
            vec![
                "destinations.bulk_refused",
                "pipelines.rows_rejected",
                "enrollment.enroll_failed",
                "processes.started"
            ]
        );
        assert_eq!(rows[0].group_id.as_deref(), Some("east"));
    }

    #[test]
    fn a_limit_takes_the_newest_rather_than_the_first_found() {
        let rows = seeded().logs(&LogFilter::default(), 2).unwrap();
        assert_eq!(
            lines(&rows),
            vec!["destinations.bulk_refused", "pipelines.rows_rejected"]
        );
    }

    /// `before_id`/`after_id` bound `id` directly -- the mechanism the pager rests on. `after_id` is fetched
    /// ascending to keep `LIMIT` on the right edge; this is what proves the result comes back reversed to
    /// newest-first regardless.
    #[test]
    fn before_and_after_id_bound_by_id_rather_than_skip() {
        let store = seeded();
        let all = store.logs(&LogFilter::default(), 10).unwrap();
        let ids: Vec<i64> = all.iter().map(|r| r.id).collect(); // newest first, same order as `all`

        let older = store
            .logs(
                &LogFilter {
                    before_id: Some(ids[0]),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(
            lines(&older),
            lines(&all[1..]),
            "everything below the cursor, still newest first"
        );

        let newer = store
            .logs(
                &LogFilter {
                    after_id: Some(ids[2]),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(
            lines(&newer),
            lines(&all[..2]),
            "everything above the cursor, restored to newest first"
        );
    }

    /// Levels do not nest: asking for `warn` and `error` together is asking for both by name.
    #[test]
    fn levels_are_named_rather_than_a_floor() {
        let levels = ["warn".to_string(), "error".to_string()];
        let rows = seeded()
            .logs(
                &LogFilter {
                    levels: &levels,
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        assert_eq!(
            lines(&rows),
            vec![
                "destinations.bulk_refused",
                "pipelines.rows_rejected",
                "enrollment.enroll_failed"
            ]
        );
    }

    /// A line is about what its fields name, by the field that names it: a destination of one name is not a source
    /// of that name, and a line a shared client logs, naming each of its sources, is about every one of them.
    #[test]
    fn about_finds_a_line_by_any_field_that_names_it() {
        use crate::heartbeat::FieldValueDto::Str;
        let store = memory_store();
        let naming = |seq, line, fields: &[(&str, &str)]| crate::heartbeat::LogDto {
            fields: fields
                .iter()
                .map(|(n, v)| (n.to_string(), Str(v.to_string())))
                .collect(),
            ..at(seq, 100 + seq as i64, "warn", line, "a line")
        };
        let lines_of = [
            naming(0, "destinations.stalled", &[("destination", "orders")]),
            naming(1, "sources.poll_failed", &[("source", "orders")]),
            naming(
                2,
                "sources.rebalance_failed",
                &[("source", "orders"), ("source", "payments")],
            ),
            naming(3, "status.began", &[("subject", "payments")]),
            naming(4, "destinations.quoted", &[("destination", r#"say "hi""#)]),
        ];
        store.record_logs("w-1", 7, Some("west"), &lines_of).unwrap();
        let about = |field, id| {
            let filter = LogFilter {
                about: vec![(field, id)],
                ..Default::default()
            };
            lines(&store.logs(&filter, 10).unwrap())
        };
        assert_eq!(about("destination", "orders"), vec!["destinations.stalled"]);
        assert_eq!(
            about("source", "orders"),
            vec!["sources.rebalance_failed", "sources.poll_failed"]
        );
        assert_eq!(about("source", "payments"), vec!["sources.rebalance_failed"]);
        assert!(about("pipeline", "orders").is_empty());
        assert!(about("destination", "order").is_empty(), "a name is matched whole");
        let both = LogFilter {
            about: vec![("source", "orders"), ("source", "payments")],
            ..Default::default()
        };
        assert_eq!(
            lines(&store.logs(&both, 10).unwrap()),
            vec!["sources.rebalance_failed"],
            "every object named"
        );
        assert_eq!(about("destination", r#"say "hi""#), vec!["destinations.quoted"]);
    }

    #[test]
    fn every_criterion_narrows_and_they_combine() {
        let store = seeded();
        let one = |f: LogFilter| store.logs(&f, 10).unwrap();

        assert_eq!(
            lines(&one(LogFilter {
                worker_id: Some("w-2"),
                ..Default::default()
            })),
            vec!["destinations.bulk_refused"]
        );
        assert_eq!(
            lines(&one(LogFilter {
                group_id: Some("east"),
                ..Default::default()
            })),
            vec!["destinations.bulk_refused"]
        );
        // Matched anywhere, not just at the front: "refused" ends the one type that has it.
        assert_eq!(
            lines(&one(LogFilter {
                r#type: Some("refused"),
                ..Default::default()
            })),
            vec!["destinations.bulk_refused"]
        );
        // Whole, when asked: "refused" is only part of "bulk_refused".
        let whole = |kind| {
            lines(&one(LogFilter {
                r#type: Some(kind),
                type_exact: true,
                ..Default::default()
            }))
        };
        assert!(whole("refused").is_empty());
        assert_eq!(whole("bulk_refused"), vec!["destinations.bulk_refused"]);
        assert_eq!(
            lines(&one(LogFilter {
                class: Some("pipelines"),
                ..Default::default()
            })),
            vec!["pipelines.rows_rejected"]
        );
        assert_eq!(
            lines(&one(LogFilter {
                service: Some("elasticsearch"),
                ..Default::default()
            })),
            vec!["destinations.bulk_refused"]
        );
        assert_eq!(
            lines(&one(LogFilter {
                message_contains: Some("refused"),
                ..Default::default()
            })),
            vec!["destinations.bulk_refused", "pipelines.rows_rejected"]
        );
        assert_eq!(
            lines(&one(LogFilter {
                since_ms: Some(200),
                until_ms: Some(300),
                ..Default::default()
            })),
            vec!["pipelines.rows_rejected", "enrollment.enroll_failed"]
        );
        // Combined, not one winning.
        let levels = ["error".to_string()];
        assert_eq!(
            lines(&one(LogFilter {
                levels: &levels,
                worker_id: Some("w-1"),
                ..Default::default()
            })),
            vec!["pipelines.rows_rejected"]
        );
    }

    /// `%` and `_` are `LIKE`'s own wildcards. Searching for one must find the character, not every row.
    #[test]
    fn a_search_for_a_wildcard_character_finds_that_character() {
        let store = seeded();
        let hits = |text: &str| {
            store
                .logs(
                    &LogFilter {
                        message_contains: Some(text),
                        ..Default::default()
                    },
                    10,
                )
                .unwrap()
        };
        assert_eq!(
            lines(&hits("100%")),
            vec!["destinations.bulk_refused"],
            "the percent is a character here"
        );
        assert!(hits("%").len() == 1, "an unescaped `%` would match every row");
        assert!(
            hits("_").is_empty(),
            "an unescaped `_` would match every row with any character"
        );
    }

    /// What the fleet said is bounded by a row cap rather than an age: a quiet fleet keeps its last words, and a
    /// loud one cannot grow the store without bound.
    #[test]
    fn maintain_keeps_the_newest_logs_and_drops_the_rest() {
        // The cap, lowered rather than reached, so this runs `maintain` itself rather than a copy of its `DELETE`.
        let mut store = memory_store();
        store.logs_kept = 4;

        let events: Vec<_> = (0..10).map(|i| log(i, &format!("logs.line_{i}"))).collect();
        store.record_logs("w-1", 7, Some("prod"), &events).unwrap();
        assert_eq!(kept(&store), 10, "everything a heartbeat carried is written");

        store.maintain(1, |_| ()).unwrap();
        assert_eq!(kept(&store), 4, "past the cap, oldest first");

        let newest: String = store
            .conn
            .lock()
            .query_row("SELECT type FROM logs ORDER BY id DESC LIMIT 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(newest, "line_9", "and the end it keeps is the recent one");
    }

    /// `HeartbeatClient::send` retries once, and its own doc comment says an accumulating downstream needs a key
    /// before it may: a response lost after the leader committed would otherwise write every row twice.
    #[test]
    fn the_same_batch_delivered_twice_is_written_once() {
        let store = memory_store();
        let events: Vec<_> = (0..5).map(|i| log(i, "pipelines.rows_rejected")).collect();

        store.record_logs("w-1", 7, Some("prod"), &events).unwrap();
        store.record_logs("w-1", 7, Some("prod"), &events).unwrap();
        assert_eq!(kept(&store), 5, "the retry left the table as the first arrival did");

        // A restart reuses the sequence from zero, and must not be mistaken for that retry.
        store.record_logs("w-1", 8, Some("prod"), &events).unwrap();
        assert_eq!(kept(&store), 10, "a new life of the same worker is new events");

        store.record_logs("w-2", 7, Some("prod"), &events).unwrap();
        assert_eq!(
            kept(&store),
            15,
            "and so is another worker that happens to share a boot id"
        );
    }
}
