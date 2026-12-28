//! Streams: the fields and parsers seen in each source's records, as the fleet's heartbeats report them.

use std::collections::{HashMap, HashSet};

use super::super::senders::Rows;
use super::*;

/// One Parser's shape as the leader has accumulated it (`heartbeat::ParserShape`, summed over every heartbeat of
/// every worker of the group), with when it was first and last reported.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredParserShape {
    pub(crate) group_id: String,
    source: String,
    route: String,
    pipeline: String,
    step: String,
    rows: i64,
    fields_dropped: i64,
    first_seen_ms: i64,
    last_seen_ms: i64,
    fields: Vec<StoredFieldShape>,
}

/// One field of a [`StoredParserShape`] (`heartbeat::FieldShape`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct StoredFieldShape {
    name: String,
    declared: bool,
    suggested: String,
    present: i64,
    bools: i64,
    ints: i64,
    floats: i64,
    strings: i64,
    arrays: i64,
    objects: i64,
    failed: i64,
    /// Values that read as a time (`heartbeat::FieldShape::times`).
    times: i64,
    first_seen_ms: i64,
    last_seen_ms: i64,
}

/// The rows of one source no route took, by stream, as the leader has accumulated them
/// (`heartbeat::UnmatchedStreams`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredUnmatched {
    pub(crate) group_id: String,
    pub(crate) source: String,
    pub(crate) rows: i64,
    pub(crate) keys_dropped: i64,
    pub(crate) first_seen_ms: i64,
    pub(crate) last_seen_ms: i64,
    pub(crate) keys: Vec<StoredStreamKey>,
}

/// One stream of a [`StoredUnmatched`] (`heartbeat::StreamKey`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredStreamKey {
    pub(crate) key: String,
    pub(crate) rows: i64,
    pub(crate) first_seen_ms: i64,
    pub(crate) last_seen_ms: i64,
    /// The route condition that takes this stream (`SourceMeta::stream_condition`). Not stored: `GET /api/streams`
    /// fills it from the source's kind in the group's deployed bundle, and leaves it out where that bundle has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) condition: Option<String>,
    /// Whether a `StreamUnrouted` warning names it ([`RegistryStore::unrouted_since`]). Not stored:
    /// `GET /api/streams` sets it.
    pub(crate) recent: bool,
}

/// What one beat gathered beyond its points, and which window of one worker process's life it is
/// ([`crate::heartbeat::HeartbeatRequest`]'s `streams_window`), so a window sent twice is recorded once.
#[derive(Default)]
pub struct Window {
    pub boot_id: u64,
    /// None from a worker too old to number its beats, whose every beat is recorded.
    pub seq: Option<u64>,
    pub streams: Option<Streams>,
}

/// What one beat reported of its group's streams, or several beats summed ([`RegistryStore::hold_streams`]).
pub struct Streams {
    pub(crate) group_id: String,
    pub(crate) report: crate::heartbeat::StreamReport,
    /// Whether the report comes from a commit that runs what its group is deployed at
    /// (`crate::leader::git::ContentId`).
    pub(crate) deployed: bool,
    /// What its group is deployed at, as [`crate::leader::git::ContentId::key`] names it. `None` with nothing
    /// deployed.
    pub(crate) config: Option<String>,
    /// When the beat came, the last of them where several are summed.
    pub(crate) seen_ms: i64,
}

/// [`write_streams`] in a transaction of its own.
pub(super) fn record_streams_of(conn: &mut Connection, streams: &Streams) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    write_streams(&tx, streams)?;
    tx.commit()
}

/// Whether window `seq` of `boot_id` is one `worker_id` has not had recorded, and if so, records that it now has. A
/// window is recorded when its boot is new or its number is past the last one recorded.
pub(super) fn claim_window(tx: &Connection, worker_id: &str, boot_id: u64, seq: u64) -> rusqlite::Result<bool> {
    let last: Option<(i64, i64)> = tx
        .prepare_cached("SELECT boot_id, seq FROM windows WHERE worker_id = ?1")?
        .query_row(params![worker_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    if last.is_some_and(|(last_boot, last_seq)| last_boot == boot_id as i64 && last_seq >= seq as i64) {
        return Ok(false);
    }
    tx.prepare_cached(
        "INSERT INTO windows (worker_id, boot_id, seq) VALUES (?1, ?2, ?3) \
         ON CONFLICT (worker_id) DO UPDATE SET boot_id = excluded.boot_id, seq = excluded.seq",
    )?
    .execute(params![worker_id, boot_id as i64, seq as i64])?;
    Ok(true)
}

/// Everything the leader has accumulated of the fleet's streams.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredStreams {
    pub(crate) parsers: Vec<StoredParserShape>,
    pub(crate) unmatched: Vec<StoredUnmatched>,
}

impl RegistryStore {
    /// Sums a beat's `streams` into those in memory, but for its senders, which [`RegistryStore::count_senders`]
    /// counts.
    pub(super) fn hold_streams(&self, mut streams: Streams) {
        streams.report.senders.clear();
        let mut held = self.streams.lock();
        // Each run of one configuration is summed apart and kept in order, so the newest is written last: a
        // configuration that declares other fields starts a step's counts over (`write_streams`).
        let same = |h: &&mut Streams| h.group_id == streams.group_id && h.deployed == streams.deployed;
        match held.iter_mut().rfind(same).filter(|h| h.config == streams.config) {
            Some(held) => {
                held.report.absorb(streams.report);
                held.seen_ms = streams.seen_ms;
            }
            None => held.push(streams),
        }
    }

    /// One beat's streams, recorded as [`RegistryStore::record_heartbeat`] records them but without the rest of a
    /// beat.
    #[cfg(test)]
    pub(crate) fn record_streams(
        &self,
        group_id: &str,
        report: &crate::heartbeat::StreamReport,
        deployed: bool,
        config: Option<&str>,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let streams = Streams {
            group_id: group_id.to_string(),
            report: report.clone(),
            deployed,
            config: config.map(str::to_string),
            seen_ms: now_ms,
        };
        let mut conn = self.conn.lock();
        record_streams_of(&mut conn, &streams)?;
        self.count_senders(&mut conn, Some(&streams), now_ms);
        Ok(())
    }
}

/// Add `streams`' `report`, seen at `seen_ms`, to what `group_id` has accumulated: every count summed, the
/// first and last seen times widened to take it in, and a field's type taken from the newest report. Beats of
/// one group commit in whatever order they reach the lock, so an older one can follow a newer. The wire's caps
/// hold here too: a field or key the table already holds the cap of is counted as dropped rather than added, so
/// the tables grow with the configuration and never with the traffic.
///
/// `deployed` is whether the report comes from a commit that runs what its group is deployed at. A step whose
/// declarations differ from those held starts its counts over from such a report, and is left out of any other:
/// during a rollout the workers still on the old configuration neither restart the new counts nor add to them. Rows
/// no route took count only from such a report, and the run of them starts over when `config` changes.
pub(super) fn write_streams(tx: &Connection, streams: &Streams) -> rusqlite::Result<()> {
    let &Streams {
        ref group_id,
        ref report,
        deployed,
        ref config,
        seen_ms: now_ms,
    } = streams;
    if report.is_empty() {
        return Ok(());
    }
    for shape in &report.parsers {
        let at = params![group_id, shape.source, shape.route, shape.pipeline, shape.step];
        // A step reports every field it declares, present or not, with its type. One whose declarations differ
        // from what is held runs another pipeline than the one counted.
        let held_declared: std::collections::BTreeSet<(String, String)> = tx
            .prepare(
                "SELECT field, suggested FROM stream_fields WHERE group_id = ?1 AND source = ?2 AND route = ?3 \
                     AND pipeline = ?4 AND step = ?5 AND declared = 1",
            )?
            .query_map(at, |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let declared: std::collections::BTreeSet<(String, String)> = shape
            .fields
            .iter()
            .filter(|f| f.declared)
            .map(|f| (f.name.clone(), f.suggested.clone()))
            .collect();
        if held_declared != declared {
            let held: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM stream_parsers WHERE group_id = ?1 AND source = ?2 AND route = ?3 \
                     AND pipeline = ?4 AND step = ?5)",
                at,
                |row| row.get(0),
            )?;
            if held && !deployed {
                continue;
            }
            for table in [
                "stream_fields",
                "stream_parsers",
                "stream_field_days",
                "stream_parser_days",
            ] {
                tx.execute(
                    &format!(
                        "DELETE FROM {table} WHERE group_id = ?1 AND source = ?2 AND route = ?3 \
                             AND pipeline = ?4 AND step = ?5"
                    ),
                    at,
                )?;
            }
        }
        let held: i64 = tx.query_row(
            "SELECT COUNT(*) FROM stream_fields \
             WHERE group_id = ?1 AND source = ?2 AND route = ?3 AND pipeline = ?4 AND step = ?5",
            at,
            |row| row.get(0),
        )?;
        let mut room = crate::heartbeat::STREAM_FIELDS_PER_PARSER.saturating_sub(held as usize);
        let mut dropped = shape.fields_dropped as i64;
        for field in &shape.fields {
            let known: bool = tx.query_row(
                "SELECT COUNT(*) FROM stream_fields \
                 WHERE group_id = ?1 AND source = ?2 AND route = ?3 AND pipeline = ?4 AND step = ?5 AND field = ?6",
                params![
                    group_id,
                    shape.source,
                    shape.route,
                    shape.pipeline,
                    shape.step,
                    field.name
                ],
                |row| row.get::<_, i64>(0).map(|n| n > 0),
            )?;
            // A declaration is bounded by the config, so it takes a row past the cap: drift reads it.
            if !known && !field.declared {
                if room == 0 {
                    dropped += field.present as i64;
                    continue;
                }
                room -= 1;
            }
            tx.execute(
                "INSERT INTO stream_fields (group_id, source, route, pipeline, step, field, declared, suggested, \
                     first_seen_ms, last_seen_ms, present_last_ms, failed_last_ms, failing_since_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9, \
                     CASE WHEN ?10 > 0 THEN ?9 END, CASE WHEN ?11 > 0 THEN ?9 END, CASE WHEN ?11 > 0 THEN ?9 END) \
                 ON CONFLICT (group_id, source, route, pipeline, step, field) DO UPDATE SET \
                     declared = CASE WHEN excluded.last_seen_ms >= last_seen_ms THEN excluded.declared ELSE declared END, \
                     suggested = CASE WHEN excluded.last_seen_ms >= last_seen_ms THEN excluded.suggested ELSE suggested END, \
                     present_last_ms = CASE WHEN ?10 > 0 THEN MAX(COALESCE(present_last_ms, 0), ?9) \
                         ELSE present_last_ms END, \
                     failing_since_ms = CASE WHEN ?11 = 0 THEN failing_since_ms \
                         WHEN failed_last_ms IS NULL OR ?9 - failed_last_ms > ?12 THEN ?9 \
                         ELSE failing_since_ms END, \
                     failed_last_ms = CASE WHEN ?11 > 0 THEN MAX(COALESCE(failed_last_ms, 0), ?9) \
                         ELSE failed_last_ms END, \
                     first_seen_ms = MIN(first_seen_ms, excluded.first_seen_ms), \
                 last_seen_ms = MAX(last_seen_ms, excluded.last_seen_ms)",
                params![
                    group_id,
                    shape.source,
                    shape.route,
                    shape.pipeline,
                    shape.step,
                    field.name,
                    field.declared,
                    field.suggested,
                    now_ms,
                    field.present as i64,
                    field.failed as i64,
                    millis(DRIFT_WINDOW),
                ],
            )?;
            add_to_day(
                tx,
                "stream_field_days",
                &[
                    &group_id,
                    &shape.source,
                    &shape.route,
                    &shape.pipeline,
                    &shape.step,
                    &field.name,
                ],
                &[
                    ("present", field.present),
                    ("bools", field.bools),
                    ("ints", field.ints),
                    ("floats", field.floats),
                    ("strings", field.strings),
                    ("arrays", field.arrays),
                    ("objects", field.objects),
                    ("failed", field.failed),
                    ("times", field.times),
                ],
                now_ms,
            )?;
        }
        tx.execute(
            "INSERT INTO stream_parsers (group_id, source, route, pipeline, step, fields_dropped, \
                 first_seen_ms, last_seen_ms, read_last_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?7, ?8, ?8, CASE WHEN ?6 > 0 THEN ?8 END) \
             ON CONFLICT (group_id, source, route, pipeline, step) DO UPDATE SET \
                 fields_dropped = fields_dropped + excluded.fields_dropped, \
                 read_last_ms = CASE WHEN ?6 > 0 THEN MAX(COALESCE(read_last_ms, 0), ?8) \
                     ELSE read_last_ms END, \
                 first_seen_ms = MIN(first_seen_ms, excluded.first_seen_ms), \
                 last_seen_ms = MAX(last_seen_ms, excluded.last_seen_ms)",
            params![
                group_id,
                shape.source,
                shape.route,
                shape.pipeline,
                shape.step,
                shape.rows as i64,
                dropped,
                now_ms
            ],
        )?;
        add_to_day(
            tx,
            "stream_parser_days",
            &[&group_id, &shape.source, &shape.route, &shape.pipeline, &shape.step],
            &[("rows", shape.rows)],
            now_ms,
        )?;
    }
    // A stream is unrouted by what is deployed, so rows another configuration left are not counted against it.
    for streams in report.unmatched.iter().filter(|_| deployed) {
        let held: i64 = tx.query_row(
            "SELECT COUNT(*) FROM stream_keys WHERE group_id = ?1 AND source = ?2",
            params![group_id, streams.source],
            |row| row.get(0),
        )?;
        let mut room = crate::heartbeat::STREAM_KEYS_PER_SOURCE.saturating_sub(held as usize);
        let mut dropped = streams.keys_dropped as i64;
        for key in &streams.keys {
            let known: bool = tx.query_row(
                "SELECT COUNT(*) FROM stream_keys WHERE group_id = ?1 AND source = ?2 AND key = ?3",
                params![group_id, streams.source, key.key],
                |row| row.get::<_, i64>(0).map(|n| n > 0),
            )?;
            if !known {
                if room == 0 {
                    dropped += key.rows as i64;
                    continue;
                }
                room -= 1;
            }
            tx.execute(
                "INSERT INTO stream_keys (group_id, source, key, rows, first_seen_ms, last_seen_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5) \
                 ON CONFLICT (group_id, source, key) DO UPDATE SET \
                     rows = rows + excluded.rows, first_seen_ms = MIN(first_seen_ms, excluded.first_seen_ms), \
                 last_seen_ms = MAX(last_seen_ms, excluded.last_seen_ms)",
                params![group_id, streams.source, key.key, key.rows as i64, now_ms],
            )?;
        }
        tx.execute(
            "INSERT INTO stream_unmatched (group_id, source, rows, keys_dropped, first_seen_ms, last_seen_ms, \
                 unrouted_since_ms, config) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?5, ?7) \
             ON CONFLICT (group_id, source) DO UPDATE SET \
                 rows = rows + excluded.rows, keys_dropped = keys_dropped + excluded.keys_dropped, \
                 unrouted_since_ms = CASE WHEN unrouted_since_ms IS NULL OR ?5 - last_seen_ms > ?6 \
                     OR config IS NOT ?7 THEN ?5 ELSE unrouted_since_ms END, \
                 config = ?7, \
                 first_seen_ms = MIN(first_seen_ms, excluded.first_seen_ms), \
                 last_seen_ms = MAX(last_seen_ms, excluded.last_seen_ms)",
            params![
                group_id,
                streams.source,
                streams.rows as i64,
                dropped,
                now_ms,
                millis(DRIFT_WINDOW),
                config
            ],
        )?;
    }
    Ok(())
}

/// The key columns of a Parser's day rows; `stream_field_days` adds the field to them.
const PARSER_KEY: [&str; 5] = ["group_id", "source", "route", "pipeline", "step"];

/// Adds each count to its column in the bucket of `now_ms`, in the day row of `table` that `key` names: for a Parser,
/// [`PARSER_KEY`], and for `stream_field_days` that key plus the field.
fn add_to_day(
    tx: &Connection,
    table: &str,
    key: &[&dyn rusqlite::ToSql],
    counts: &[(&str, u64)],
    now_ms: i64,
) -> rusqlite::Result<()> {
    let bucket = super::super::senders::TIER.align(now_ms);
    let day = super::super::senders::day_of(bucket);
    let key_columns: Vec<&str> = PARSER_KEY
        .iter()
        .copied()
        .chain((key.len() > PARSER_KEY.len()).then_some("field"))
        .collect();
    let columns: Vec<&str> = counts.iter().map(|(c, _)| *c).collect();
    let at = key_columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{c} = ?{}", i + 1))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut params: Vec<&dyn rusqlite::ToSql> = key.to_vec();
    params.push(&day);
    let mut kept: Vec<Rows> = tx
        .prepare_cached(&format!(
            "SELECT {} FROM {table} WHERE {at} AND day_ms = ?{}",
            columns.join(", "),
            key.len() + 1
        ))?
        .query_row(params.as_slice(), |row| {
            (0..columns.len()).map(|i| row.get(i)).collect()
        })
        .optional()?
        .unwrap_or_else(|| vec![Vec::new(); columns.len()]);
    for (rows, (_, n)) in kept.iter_mut().zip(counts) {
        if *n > 0 {
            super::super::senders::add_rows(rows, bucket, *n);
        }
    }
    params.extend(kept.iter().map(|k| k as &dyn rusqlite::ToSql));
    let all: Vec<&str> = key_columns
        .iter()
        .copied()
        .chain(["day_ms"])
        .chain(columns.iter().copied())
        .collect();
    let marks = (1..=all.len()).map(|i| format!("?{i}")).collect::<Vec<_>>().join(", ");
    tx.prepare_cached(&format!(
        "INSERT OR REPLACE INTO {table} ({}) VALUES ({marks})",
        all.join(", ")
    ))?
    .execute(params.as_slice())?;
    Ok(())
}

impl RegistryStore {
    /// Everything accumulated of every group's streams, each shape with its fields and each source with its keys,
    /// in key order. A Parser's counts are those of the buckets from `since_ms` on: a Parser that read nothing since
    /// is left out, and so is a field it neither declares nor has held since.
    pub(crate) fn streams(&self, since_ms: i64) -> Result<StoredStreams, StoreError> {
        let conn = self.conn.lock();
        let mut parsers: Vec<StoredParserShape> = conn
            .prepare(
                "SELECT group_id, source, route, pipeline, step, fields_dropped, first_seen_ms, last_seen_ms \
                 FROM stream_parsers ORDER BY group_id, source, route, pipeline, step",
            )?
            .query_map([], |row| {
                Ok(StoredParserShape {
                    group_id: row.get(0)?,
                    source: row.get(1)?,
                    route: row.get(2)?,
                    pipeline: row.get(3)?,
                    step: row.get(4)?,
                    rows: 0,
                    fields_dropped: row.get(5)?,
                    first_seen_ms: row.get(6)?,
                    last_seen_ms: row.get(7)?,
                    fields: Vec::new(),
                })
            })?
            .collect::<Result<_, _>>()?;
        let mut fields = conn.prepare(
            "SELECT field, declared, suggested, first_seen_ms, last_seen_ms FROM stream_fields \
             WHERE group_id = ?1 AND source = ?2 AND route = ?3 AND pipeline = ?4 AND step = ?5 \
             ORDER BY first_seen_ms, field",
        )?;
        for shape in &mut parsers {
            shape.fields = fields
                .query_map(
                    params![shape.group_id, shape.source, shape.route, shape.pipeline, shape.step],
                    |row| {
                        Ok(StoredFieldShape {
                            name: row.get(0)?,
                            declared: row.get(1)?,
                            suggested: row.get(2)?,
                            present: 0,
                            bools: 0,
                            ints: 0,
                            floats: 0,
                            strings: 0,
                            arrays: 0,
                            objects: 0,
                            failed: 0,
                            first_seen_ms: row.get(3)?,
                            last_seen_ms: row.get(4)?,
                            times: 0,
                        })
                    },
                )?
                .collect::<Result<_, _>>()?;
        }
        let since_bucket = super::super::senders::TIER.align(since_ms);
        let since_day = super::super::senders::day_of(since_bucket);
        let since = |day_ms: i64, kept: &[u8]| -> i64 {
            super::super::senders::each_held(day_ms, kept)
                .filter(|&(bucket, _)| bucket >= since_bucket)
                .map(|(_, rows)| rows as i64)
                .sum()
        };
        let mut parser_days = conn.prepare(
            "SELECT day_ms, rows FROM stream_parser_days \
             WHERE group_id = ?1 AND source = ?2 AND route = ?3 AND pipeline = ?4 AND step = ?5 AND day_ms >= ?6",
        )?;
        let mut field_days = conn.prepare(
            "SELECT field, day_ms, present, bools, ints, floats, strings, arrays, objects, failed, times \
             FROM stream_field_days \
             WHERE group_id = ?1 AND source = ?2 AND route = ?3 AND pipeline = ?4 AND step = ?5 AND day_ms >= ?6",
        )?;
        for shape in &mut parsers {
            let at = params![
                shape.group_id,
                shape.source,
                shape.route,
                shape.pipeline,
                shape.step,
                since_day
            ];
            shape.rows = parser_days
                .query_map(at, |row| Ok(since(row.get(0)?, &row.get::<_, Rows>(1)?)))?
                .sum::<Result<i64, _>>()?;
            let mut held: HashMap<String, [i64; 9]> = HashMap::new();
            for row in field_days.query_map(at, |row| {
                let day_ms: i64 = row.get(1)?;
                let mut counts = [0; 9];
                for (i, count) in counts.iter_mut().enumerate() {
                    *count = since(day_ms, &row.get::<_, Rows>(i + 2)?);
                }
                Ok((row.get::<_, String>(0)?, counts))
            })? {
                let (field, counts) = row?;
                let sum = held.entry(field).or_default();
                sum.iter_mut().zip(counts).for_each(|(s, c)| *s += c);
            }
            shape.fields.retain_mut(|f| {
                let counts = held.get(&f.name).copied().unwrap_or_default();
                let [present, bools, ints, floats, strings, arrays, objects, failed, times] = counts;
                (f.present, f.bools, f.ints, f.floats, f.strings) = (present, bools, ints, floats, strings);
                (f.arrays, f.objects, f.failed, f.times) = (arrays, objects, failed, times);
                f.declared || counts.iter().any(|&n| n > 0)
            });
        }
        parsers.retain(|p| p.rows > 0);
        let mut unmatched: Vec<StoredUnmatched> = conn
            .prepare(
                "SELECT group_id, source, rows, keys_dropped, first_seen_ms, last_seen_ms \
                 FROM stream_unmatched ORDER BY group_id, source",
            )?
            .query_map([], |row| {
                Ok(StoredUnmatched {
                    group_id: row.get(0)?,
                    source: row.get(1)?,
                    rows: row.get(2)?,
                    keys_dropped: row.get(3)?,
                    first_seen_ms: row.get(4)?,
                    last_seen_ms: row.get(5)?,
                    keys: Vec::new(),
                })
            })?
            .collect::<Result<_, _>>()?;
        let mut keys = conn.prepare(
            "SELECT key, rows, first_seen_ms, last_seen_ms FROM stream_keys \
             WHERE group_id = ?1 AND source = ?2 ORDER BY first_seen_ms, key",
        )?;
        for streams in &mut unmatched {
            streams.keys = keys
                .query_map(params![streams.group_id, streams.source], |row| {
                    Ok(StoredStreamKey {
                        key: row.get(0)?,
                        rows: row.get(1)?,
                        first_seen_ms: row.get(2)?,
                        last_seen_ms: row.get(3)?,
                        condition: None,
                        recent: false,
                    })
                })?
                .collect::<Result<_, _>>()?;
        }
        Ok(StoredStreams { parsers, unmatched })
    }

    /// Forgets what every source outside `kept`, by `(group, source)`, showed of its streams.
    pub(crate) fn forget_streams_except(
        &self,
        kept: &std::collections::HashSet<(String, String)>,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let held: Vec<(String, String)> = tx
            .prepare(
                "SELECT group_id, source FROM stream_parsers UNION SELECT group_id, source FROM stream_fields \
                 UNION SELECT group_id, source FROM stream_unmatched UNION SELECT group_id, source FROM stream_keys",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (group, source) in held.iter().filter(|g| !kept.contains(*g)) {
            for table in [
                "stream_parsers",
                "stream_fields",
                "stream_parser_days",
                "stream_field_days",
                "stream_unmatched",
                "stream_keys",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE group_id = ?1 AND source = ?2"),
                    params![group, source],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Each source that received rows no route took at or after `since_ms` while its group was deployed at what it is
    /// now, naming the streams it received them under since then. `deployed` answers what a group is deployed at, as
    /// [`write_streams`] was given it.
    pub(crate) fn unrouted_since(
        &self,
        since_ms: i64,
        deployed: impl Fn(&str) -> Option<String>,
    ) -> Result<Vec<UnroutedSource>, StoreError> {
        let conn = self.conn.lock();
        let mut sources: Vec<UnroutedSource> = conn
            .prepare(
                "SELECT group_id, source, unrouted_since_ms, config FROM stream_unmatched WHERE last_seen_ms >= ?1 \
                 ORDER BY group_id, source",
            )?
            .query_map(params![since_ms], |row| {
                Ok((
                    UnroutedSource {
                        group_id: row.get(0)?,
                        source: row.get(1)?,
                        since_ms: row.get(2)?,
                        keys: Vec::new(),
                    },
                    row.get::<_, Option<String>>(3)?,
                ))
            })?
            .filter(|row| !matches!(row, Ok((s, config)) if *config != deployed(&s.group_id)))
            .map(|row| row.map(|(s, _)| s))
            .collect::<Result<_, _>>()?;
        // Since the run began too: the streams of rows another deployment left are not this run's.
        let mut keys = conn.prepare(
            "SELECT key FROM stream_keys WHERE group_id = ?1 AND source = ?2 AND last_seen_ms >= MAX(?3, ?4) \
             ORDER BY first_seen_ms, key",
        )?;
        for s in &mut sources {
            s.keys = keys
                .query_map(
                    params![s.group_id, s.source, since_ms, s.since_ms.unwrap_or(since_ms)],
                    |row| row.get(0),
                )?
                .collect::<Result<_, _>>()?;
        }
        Ok(sources)
    }

    /// Every declared field of every step, summed over the sources and routes of its group that ran the step, with
    /// how it has drifted as of `now_ms`: what a drift warning reads.
    pub(crate) fn declared_fields(&self, now_ms: i64) -> Result<Vec<DeclaredField>, StoreError> {
        let window = millis(DRIFT_WINDOW);
        let conn = self.conn.lock();
        let mut fields: Vec<DeclaredField> = conn
            .prepare(
                "SELECT f.group_id, f.pipeline, f.step, f.field, \
                     MIN(CASE WHEN f.failed_last_ms >= ?1 THEN f.failing_since_ms END), \
                     CASE WHEN MAX(p.read_last_ms) >= ?1 AND MAX(p.read_last_ms) - MAX(f.present_last_ms) > ?2 \
                         THEN MAX(f.present_last_ms) END \
                 FROM stream_fields f JOIN stream_parsers p \
                     USING (group_id, source, route, pipeline, step) \
                 WHERE f.declared = 1 \
                 GROUP BY f.group_id, f.pipeline, f.step, f.field \
                 ORDER BY f.group_id, f.pipeline, f.step, MIN(f.first_seen_ms), f.field",
            )?
            .query_map(params![now_ms - window, window], |row| {
                Ok(DeclaredField {
                    group_id: row.get(0)?,
                    pipeline: row.get(1)?,
                    step: row.get(2)?,
                    field: row.get(3)?,
                    failing_since_ms: row.get(4)?,
                    gone_since_ms: row.get(5)?,
                })
            })?
            .collect::<Result<_, _>>()?;
        // The first rows after a quiet spell always come long after the field was last present, so elapsed time alone
        // does not show that the field is gone.
        let mut days = conn.prepare(
            "SELECT day_ms, rows FROM stream_parser_days \
             WHERE group_id = ?1 AND pipeline = ?2 AND step = ?3 AND day_ms >= ?4",
        )?;
        let needed = usize::try_from(window / super::super::senders::TIER.bucket_ms()).unwrap_or(usize::MAX);
        for f in &mut fields {
            let Some(present_ms) = f.gone_since_ms else { continue };
            let present_bucket = super::super::senders::TIER.align(present_ms);
            let mut read_buckets: HashSet<i64> = HashSet::new();
            let mut rows = days.query(params![
                f.group_id,
                f.pipeline,
                f.step,
                super::super::senders::day_of(present_bucket)
            ])?;
            while read_buckets.len() < needed
                && let Some(row) = rows.next()?
            {
                let kept: Rows = row.get(1)?;
                let held = super::super::senders::each_held(row.get(0)?, &kept).map(|(bucket, _)| bucket);
                read_buckets.extend(held.filter(|&bucket| bucket > present_bucket));
            }
            if read_buckets.len() < needed {
                f.gone_since_ms = None;
            }
        }
        Ok(fields)
    }
}

/// One source of one group that received rows no route took (`RegistryStore::unrouted_since`): the streams they
/// came under, in the order each was first seen. An empty key is a row its source files under no stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnroutedSource {
    pub(crate) group_id: String,
    pub(crate) source: String,
    /// When its latest run of rows no route took began; `None` for a run recorded before the store kept it.
    pub(crate) since_ms: Option<i64>,
    pub(crate) keys: Vec<String>,
}

/// How long a step reads without a row that holds a declared field before the field is gone, counted in the
/// five-minute buckets it read rows in, so quiet time does not count. An hour of tallied batches is enough that a
/// field most rows hold is not missed by chance.
///
/// Two failures of a field further apart than this belong to separate runs of failures.
pub(crate) const DRIFT_WINDOW: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// One declared field of one step of a group's pipeline (`RegistryStore::declared_fields`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeclaredField {
    pub(crate) group_id: String,
    pub(crate) pipeline: String,
    pub(crate) step: String,
    pub(crate) field: String,
    /// When its current run of failures began: no two of them fell further apart than [`DRIFT_WINDOW`]. `None` when
    /// no failure fell within the last drift window.
    pub(crate) failing_since_ms: Option<i64>,
    /// When it was last present, which is when it began to be gone. `None` when it is not gone ([`DRIFT_WINDOW`]).
    pub(crate) gone_since_ms: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::super::tests::{cleanup, memory_store, temp_path};
    use super::*;

    fn stream_report(fields: &[&str], keys: &[&str]) -> crate::heartbeat::StreamReport {
        use crate::heartbeat::*;
        StreamReport {
            senders: Vec::new(),
            parsers: vec![ParserShape {
                source: "orders".into(),
                route: "to-es".into(),
                pipeline: "normalize".into(),
                step: "parse".into(),
                rows: 10,
                fields: fields
                    .iter()
                    .map(|name| FieldShape {
                        name: name.to_string(),
                        declared: false,
                        suggested: "str".into(),
                        present: 10,
                        strings: 10,
                        times: 4,
                        ..Default::default()
                    })
                    .collect(),
                fields_dropped: 0,
            }],
            unmatched: vec![UnmatchedStreams {
                source: "hec".into(),
                rows: keys.len() as u64,
                keys: keys
                    .iter()
                    .map(|key| StreamKey {
                        key: key.to_string(),
                        rows: 1,
                    })
                    .collect(),
                keys_dropped: 0,
            }],
        }
    }

    /// A declared field `ts`, present in `present` of a window's rows, `failed` of which would not coerce.
    fn declared_window(present: u64, failed: u64) -> crate::heartbeat::StreamReport {
        let mut report = stream_report(&["ts"], &[]);
        report.unmatched.clear();
        let field = &mut report.parsers[0].fields[0];
        (field.declared, field.suggested, field.present, field.failed) = (true, "datetime".into(), present, failed);
        report
    }

    /// When the one step held last read a row, and when its one field was last present, last failed and began failing.
    fn drift_times(store: &RegistryStore) -> (Option<i64>, Option<i64>, Option<i64>, Option<i64>) {
        store
            .conn
            .lock()
            .query_row(
                "SELECT read_last_ms, present_last_ms, failed_last_ms, failing_since_ms \
                 FROM stream_fields JOIN stream_parsers USING (group_id, source, route, pipeline, step)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
    }

    /// A declared field keeps when it was last present and last failed, apart from when it was last reported, and
    /// a failure further than the drift window from the one before starts a new run.
    #[test]
    fn a_declared_field_keeps_when_it_was_last_present_and_when_its_failures_began() {
        let store = memory_store();
        let hour = millis(DRIFT_WINDOW);
        let windows = [
            (10, 0, 1_000),
            (10, 2, 2_000),
            (10, 1, 3_000),
            (0, 0, 4_000),
            (10, 3, 5_000 + hour),
        ];
        let mut seen = Vec::new();
        for (present, failed, at) in windows {
            store
                .record_streams("prod", &declared_window(present, failed), true, None, at)
                .unwrap();
            seen.push(drift_times(&store));
        }
        assert_eq!(
            seen,
            [
                (Some(1_000), Some(1_000), None, None),
                (Some(2_000), Some(2_000), Some(2_000), Some(2_000)),
                (Some(3_000), Some(3_000), Some(3_000), Some(2_000)),
                (Some(4_000), Some(3_000), Some(3_000), Some(2_000)),
                (
                    Some(5_000 + hour),
                    Some(5_000 + hour),
                    Some(5_000 + hour),
                    Some(5_000 + hour)
                ),
            ]
        );
    }

    /// A step a guard kept from every row read nothing, and a declaration a report leaves out is no longer one.
    #[test]
    fn a_step_reads_only_the_rows_it_parsed_and_declares_only_what_it_reports() {
        let store = memory_store();
        store
            .record_streams("prod", &declared_window(10, 0), true, None, 1_000)
            .unwrap();
        let mut guarded = declared_window(0, 0);
        guarded.parsers[0].rows = 0;
        store.record_streams("prod", &guarded, true, None, 2_000).unwrap();
        assert_eq!(drift_times(&store).0, Some(1_000));
        let mut undeclared = declared_window(0, 0);
        undeclared.parsers[0].fields.clear();
        store.record_streams("prod", &undeclared, true, None, 3_000).unwrap();
        assert!(store.declared_fields(3_000).unwrap().is_empty());
    }

    /// A step whose declarations change starts its counts over; one that keeps them adds to them.
    #[test]
    fn a_step_counts_afresh_once_its_declarations_change() {
        let store = memory_store();
        let rows = |store: &RegistryStore| store.streams(0).unwrap().parsers[0].rows;
        store
            .record_streams("prod", &declared_window(10, 0), true, None, 1_000)
            .unwrap();
        store
            .record_streams("prod", &declared_window(10, 0), true, None, 2_000)
            .unwrap();
        assert_eq!(rows(&store), 20);
        let mut retyped = declared_window(10, 0);
        retyped.parsers[0].fields[0].suggested = "str".into();
        store.record_streams("prod", &retyped, true, None, 3_000).unwrap();
        assert_eq!(rows(&store), 10);
        assert_eq!(store.streams(0).unwrap().parsers[0].first_seen_ms, 3_000);
    }

    /// During a rollout a step's report from a commit other than the deployed one, with other declarations, is
    /// left out; a first report is taken from any commit.
    #[test]
    fn a_rollout_neither_restarts_nor_mixes_a_steps_counts() {
        let store = memory_store();
        let rows = |store: &RegistryStore| store.streams(0).unwrap().parsers[0].rows;
        let mut older = declared_window(10, 0);
        older.parsers[0].fields[0].suggested = "str".into();
        store.record_streams("prod", &older, false, None, 1_000).unwrap();
        assert_eq!(rows(&store), 10);
        store
            .record_streams("prod", &declared_window(10, 0), true, None, 2_000)
            .unwrap();
        store.record_streams("prod", &older, false, None, 3_000).unwrap();
        store
            .record_streams("prod", &declared_window(10, 0), false, None, 4_000)
            .unwrap();
        assert_eq!(rows(&store), 20);
    }

    /// What a stream has not shown for the last tier's window goes; what it still shows stays.
    #[test]
    fn a_stream_unseen_for_the_last_window_is_forgotten() {
        let store = memory_store();
        store
            .record_streams("prod", &stream_report(&["old"], &["k1"]), true, None, 1_000)
            .unwrap();
        let later = 2_000 + Tier::OneHour.retention_ms();
        let mut newer = stream_report(&["new"], &[]);
        newer.unmatched.clear();
        store.record_streams("prod", &newer, true, None, later).unwrap();
        store.maintain(later, |_| ()).unwrap();
        let streams = store.streams(0).unwrap();
        let fields: Vec<_> = streams.parsers[0].fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(fields, ["new"]);
        assert!(streams.unmatched.is_empty(), "{:?}", streams.unmatched);
    }

    /// A source no kept bundle reads takes its streams with it; one still read keeps them.
    #[test]
    fn a_removed_source_takes_its_streams_with_it() {
        let store = memory_store();
        store
            .record_streams("prod", &stream_report(&["a"], &["k1"]), true, None, 1_000)
            .unwrap();
        let kept = [("prod".to_string(), "orders".to_string())].into();
        store.forget_streams_except(&kept).unwrap();
        let streams = store.streams(0).unwrap();
        assert_eq!(
            (streams.parsers.len(), streams.unmatched.len()),
            (1, 0),
            "hec is not read"
        );
        store.forget_streams_except(&Default::default()).unwrap();
        assert!(store.streams(0).unwrap().parsers.is_empty());
    }

    /// Two heartbeats of one shape are one shape with both windows' counts, first seen at the first and last at the
    /// second.
    #[test]
    fn streams_accumulate_across_heartbeats() {
        let store = memory_store();
        store
            .record_streams("prod", &stream_report(&["a", "b"], &["k1"]), true, None, 1_000)
            .unwrap();
        store
            .record_streams("prod", &stream_report(&["b", "c"], &["k1", "k2"]), true, None, 2_000)
            .unwrap();
        store
            .record_streams("staging", &stream_report(&["a"], &[]), true, None, 3_000)
            .unwrap();

        let streams = store.streams(0).unwrap();
        assert_eq!(streams.parsers.len(), 2, "one shape per group");
        let prod = &streams.parsers[0];
        assert_eq!((prod.group_id.as_str(), prod.rows), ("prod", 20));
        assert_eq!((prod.first_seen_ms, prod.last_seen_ms), (1_000, 2_000));
        let by_name: Vec<(&str, i64, i64, i64)> = prod
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.present, f.first_seen_ms, f.last_seen_ms))
            .collect();
        assert_eq!(
            by_name,
            vec![
                ("a", 10, 1_000, 1_000),
                ("b", 20, 1_000, 2_000),
                ("c", 10, 2_000, 2_000)
            ]
        );
        assert_eq!(prod.fields[1].times, 8, "the times are summed with the rest");
        let hec = &streams.unmatched[0];
        assert_eq!((hec.rows, hec.keys.len()), (3, 2));
        assert_eq!(hec.keys[0].rows, 2);
    }

    /// The count columns `stream_parsers` and `stream_fields` held before step 18.
    const STREAM_TOTALS: [(&str, &str); 10] = [
        ("stream_parsers", "rows"),
        ("stream_fields", "present"),
        ("stream_fields", "bools"),
        ("stream_fields", "ints"),
        ("stream_fields", "floats"),
        ("stream_fields", "strings"),
        ("stream_fields", "arrays"),
        ("stream_fields", "objects"),
        ("stream_fields", "failed"),
        ("stream_fields", "times"),
    ];

    fn stream_totals_held(conn: &Connection) -> Vec<(&'static str, &'static str)> {
        STREAM_TOTALS
            .into_iter()
            .filter(|(table, column)| {
                conn.query_row(
                    "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
                    params![table, column],
                    |row| row.get(0),
                )
                .unwrap()
            })
            .collect()
    }

    /// What a Parser read and what each of its fields held is counted in its day rows alone.
    #[test]
    fn a_parsers_counts_are_kept_in_its_day_rows_alone() {
        let store = memory_store();
        assert_eq!(stream_totals_held(&store.conn.lock()), []);
        let report = declared_window(10, 2);
        store.record_streams("prod", &report, true, None, 1_000).unwrap();
        store.record_streams("prod", &report, true, None, 2_000).unwrap();
        let streams = store.streams(0).unwrap();
        let field = &streams.parsers[0].fields[0];
        assert_eq!((streams.parsers[0].rows, field.present, field.failed), (20, 20, 4));
    }

    /// Step 18 drops the totals, and a store at step 17 reads its counts from its day rows as before, keeping the
    /// columns that are not totals.
    #[test]
    fn a_file_from_step_17_keeps_its_streams_and_reads_their_counts_from_the_day_rows() {
        let path = temp_path("step-17");
        let now = 1_000;
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..17]).unwrap();
            conn.execute_batch(
                "INSERT INTO stream_parsers (group_id, source, route, pipeline, step, rows, fields_dropped, \
                     first_seen_ms, last_seen_ms, read_last_ms) \
                 VALUES ('prod', 'hec', 'r', 'p', 's', 999, 3, 1000, 1000, 1000);
                 INSERT INTO stream_fields (group_id, source, route, pipeline, step, field, declared, suggested, \
                     present, bools, ints, floats, strings, arrays, objects, failed, times, first_seen_ms, \
                     last_seen_ms, present_last_ms, failed_last_ms, failing_since_ms) \
                 VALUES ('prod', 'hec', 'r', 'p', 's', 'ts', 1, 'datetime', 999, 0, 0, 0, 999, 0, 0, 999, 999, \
                     1000, 1000, 1000, 1000, 1000);",
            )
            .unwrap();
            let key: [&dyn rusqlite::ToSql; 5] = [&"prod", &"hec", &"r", &"p", &"s"];
            add_to_day(&conn, "stream_parser_days", &key, &[("rows", 10)], now).unwrap();
            let key: [&dyn rusqlite::ToSql; 6] = [&"prod", &"hec", &"r", &"p", &"s", &"ts"];
            let counts = [
                ("present", 10),
                ("bools", 0),
                ("ints", 0),
                ("floats", 0),
                ("strings", 10),
                ("arrays", 0),
                ("objects", 0),
                ("failed", 2),
                ("times", 4),
            ];
            add_to_day(&conn, "stream_field_days", &key, &counts, now).unwrap();
        }
        assert!(
            !super::super::super::steps::is_additive(STEPS[17]),
            "a dropped column is breaking"
        );
        let store = RegistryStore::open(&path).unwrap();
        assert_eq!(stream_totals_held(&store.conn.lock()), []);
        let streams = store.streams(0).unwrap();
        let parser = &streams.parsers[0];
        assert_eq!((parser.rows, parser.fields_dropped), (10, 3));
        let field = &parser.fields[0];
        assert_eq!(
            (field.present, field.strings, field.failed, field.times),
            (10, 10, 2, 4)
        );
        assert_eq!(
            drift_times(&store),
            (Some(1_000), Some(1_000), Some(1_000), Some(1_000))
        );
        drop(store);
        cleanup(&path);
    }

    /// A Parser's counts are those of the buckets a range reaches, across days: a field held only before it is left
    /// out, and a Parser that read nothing in it too.
    #[test]
    fn a_parsers_counts_are_read_over_a_range() {
        let store = memory_store();
        let day = 24 * 60 * 60_000;
        let at = |ms: i64| 10 * day + ms;
        for (fields, now) in [
            (&["old"][..], at(-day)),
            (&["a"][..], at(-60_000)),
            (&["a", "b"][..], at(10 * 60_000)),
        ] {
            store
                .record_streams("prod", &stream_report(fields, &[]), true, None, now)
                .unwrap();
        }
        let counts = |since: i64| {
            let streams = store.streams(since).unwrap();
            streams.parsers.first().map(|p| {
                let fields: Vec<(String, i64)> = p.fields.iter().map(|f| (f.name.clone(), f.present)).collect();
                (p.rows, fields)
            })
        };
        assert_eq!(
            counts(at(-2 * day)),
            Some((30, vec![("old".into(), 10), ("a".into(), 20), ("b".into(), 10)]))
        );
        assert_eq!(
            counts(at(-5 * 60_000)),
            Some((20, vec![("a".into(), 20), ("b".into(), 10)])),
            "yesterday's field is out of range; the bucket before midnight is in"
        );
        assert_eq!(
            counts(at(5 * 60_000)),
            Some((10, vec![("a".into(), 10), ("b".into(), 10)]))
        );
        assert_eq!(counts(at(15 * 60_000)), None, "nothing read since");
    }

    /// A beat taken at an earlier time can commit after a later one; the times and types stay those of the newest.
    #[test]
    fn an_older_beat_committed_late_moves_nothing_back() {
        let store = memory_store();
        let mut newer = stream_report(&["a"], &["k1"]);
        newer.parsers[0].fields[0].suggested = "i64".into();
        store.record_streams("prod", &newer, true, None, 2_000).unwrap();
        store
            .record_streams("prod", &stream_report(&["a"], &["k1"]), true, None, 1_000)
            .unwrap();

        let streams = store.streams(0).unwrap();
        let prod = &streams.parsers[0];
        assert_eq!((prod.first_seen_ms, prod.last_seen_ms), (1_000, 2_000));
        let a = &prod.fields[0];
        assert_eq!((a.first_seen_ms, a.last_seen_ms, a.present), (1_000, 2_000, 20));
        assert_eq!(a.suggested, "i64", "the newer beat's type stands");
        let hec = &streams.unmatched[0];
        assert_eq!((hec.first_seen_ms, hec.last_seen_ms), (1_000, 2_000));
        assert_eq!((hec.keys[0].first_seen_ms, hec.keys[0].last_seen_ms), (1_000, 2_000));
    }

    /// A window sent again, because its beat's answer was lost, is counted once -- its points and its streams --
    /// while the state it rides with is written; the next one, or the first of a new life, is counted.
    #[test]
    fn a_window_is_recorded_once() {
        let store = memory_store();
        let report = stream_report(&["a"], &["k1"]);
        let beat = |boot_id, seq, report_json: &str, now_ms| {
            let points = [SeriesPoint {
                metric: "smeltr_rows_polled_total",
                subject_key: "src".to_string(),
                counter: true,
                value: 5.0,
            }];
            store
                .record_heartbeat(HeartbeatRows {
                    worker_id: "w1",
                    threads: &[LatestRow {
                        thread_id: "t1",
                        report_json: report_json.to_string(),
                    }],
                    points: &points,
                    window: Window {
                        boot_id,
                        seq: Some(seq),
                        streams: Some(Streams {
                            group_id: "prod".to_string(),
                            report: report.clone(),
                            deployed: true,
                            config: None,
                            seen_ms: now_ms,
                        }),
                    },
                    stop_after_unreachable_secs: None,
                    commit: None,
                    smeltr_version: "",
                    release: None,
                    supervising_json: None,
                    authority_expires_millis: None,
                    stopped_at_ms: None,
                    now_ms,
                })
                .unwrap();
        };
        let polled = || {
            store
                .points("smeltr_rows_polled_total", "src", Tier::TenSeconds)
                .unwrap()
        };
        beat(7, 1, r#"{"a":1}"#, 1_000);
        beat(7, 1, r#"{"a":2}"#, 61_000);
        assert_eq!(polled(), vec![(0, 5.0)], "the repeat's points were not counted");
        store.maintain(61_000, |_| ()).unwrap();
        assert_eq!(
            store.streams(0).unwrap().parsers[0].rows,
            10,
            "the repeat's streams were not counted"
        );
        assert_eq!(
            store.load_latest_state().unwrap()[0].report_json,
            r#"{"a":2}"#,
            "the repeat's state was written"
        );
        beat(7, 2, r#"{"a":3}"#, 62_000);
        beat(8, 1, r#"{"a":4}"#, 63_000);
        assert_eq!(polled(), vec![(0, 5.0), (60_000, 10.0)]);
        store.maintain(121_000, |_| ()).unwrap();
        assert_eq!(store.streams(0).unwrap().parsers[0].rows, 30);
    }

    /// Beats between two writes are summed and written as one, each configuration's apart: a step that declares other
    /// fields in the later one starts its counts over there, and takes nothing from the earlier.
    #[test]
    fn held_streams_are_summed_for_each_configuration() {
        let store = memory_store();
        let hold = |suggested: &str, config: &str, seen_ms| {
            let mut report = declared_window(10, 0);
            report.parsers[0].fields[0].suggested = suggested.into();
            store.hold_streams(Streams {
                group_id: "prod".to_string(),
                report,
                deployed: true,
                config: Some(config.to_string()),
                seen_ms,
            });
        };
        hold("datetime", "one", 1_000);
        hold("datetime", "one", 2_500);
        store.maintain(3_000, |_| ()).unwrap();
        let parser = store.streams(0).unwrap().parsers.remove(0);
        assert_eq!((parser.rows, parser.last_seen_ms), (20, 2_500));

        hold("datetime", "one", 4_000);
        hold("str", "two", 5_000);
        hold("str", "two", 6_500);
        store.maintain(7_000, |_| ()).unwrap();
        let parser = store.streams(0).unwrap().parsers.remove(0);
        assert_eq!((parser.rows, parser.fields[0].suggested.as_str()), (20, "str"));
        store.maintain(8_000, |_| ()).unwrap();
        assert_eq!(store.streams(0).unwrap().parsers[0].rows, 20, "written once");

        hold("datetime", "one", 9_000);
        hold("str", "two", 10_000);
        hold("datetime", "one", 11_000);
        store.maintain(12_000, |_| ()).unwrap();
        let parser = store.streams(0).unwrap().parsers.remove(0);
        assert_eq!(
            (parser.rows, parser.fields[0].suggested.as_str()),
            (10, "datetime"),
            "a rollback before the write leaves the newest configuration's counts"
        );
    }

    /// Streams that will not write are left out, wholly, and everything else heartbeats brought is written: they fail
    /// on what they carry, so they would fail again every time.
    #[test]
    fn streams_that_will_not_write_leave_the_rest_of_the_beat_recorded() {
        let store = memory_store();
        store
            .conn
            .lock()
            .execute_batch(
                "CREATE TRIGGER refused BEFORE INSERT ON stream_fields BEGIN SELECT RAISE(ABORT, 'refused'); END",
            )
            .unwrap();
        let report = stream_report(&["a"], &["k1"]);
        let points = [SeriesPoint {
            metric: "smeltr_rows_polled_total",
            subject_key: "src".to_string(),
            counter: true,
            value: 5.0,
        }];
        store
            .record_heartbeat(HeartbeatRows {
                worker_id: "w1",
                threads: &[LatestRow {
                    thread_id: "t1",
                    report_json: r#"{"a":1}"#.to_string(),
                }],
                points: &points,
                window: Window {
                    boot_id: 7,
                    seq: Some(1),
                    streams: Some(Streams {
                        group_id: "prod".to_string(),
                        report: report.clone(),
                        deployed: true,
                        config: None,
                        seen_ms: 1_000,
                    }),
                },
                stop_after_unreachable_secs: None,
                commit: None,
                smeltr_version: "",
                release: None,
                supervising_json: None,
                authority_expires_millis: None,
                stopped_at_ms: None,
                now_ms: 1_000,
            })
            .expect("a beat whose streams will not write is still recorded");
        store.maintain(60_000, |_| ()).expect("and so is the rest of a write");

        assert!(
            store.streams(0).unwrap().parsers.is_empty(),
            "half of the streams were written"
        );
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "src", Tier::TenSeconds)
                .unwrap(),
            vec![(0, 5.0)]
        );
        assert_eq!(store.load_latest_state().unwrap()[0].report_json, r#"{"a":1}"#);
    }

    /// The tables grow with the configuration, never the traffic: a name past the cap is counted, not kept.
    #[test]
    fn a_stream_table_holds_the_caps_worth_of_names_and_counts_the_rest() {
        let store = memory_store();
        let many: Vec<String> = (0..crate::heartbeat::STREAM_FIELDS_PER_PARSER)
            .map(|i| format!("f{i}"))
            .collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        store
            .record_streams("prod", &stream_report(&many, &[]), true, None, 1)
            .unwrap();
        store
            .record_streams("prod", &stream_report(&["one-more", "f0"], &[]), true, None, 2)
            .unwrap();

        let streams = store.streams(0).unwrap();
        let shape = &streams.parsers[0];
        assert_eq!(shape.fields.len(), crate::heartbeat::STREAM_FIELDS_PER_PARSER);
        assert_eq!(shape.fields_dropped, 10, "the rows of the field that did not fit");
        assert_eq!(
            shape.fields.iter().find(|f| f.name == "f0").unwrap().present,
            20,
            "a known field still sums"
        );
    }
}
