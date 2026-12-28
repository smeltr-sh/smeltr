//! The registry's own database (`RegistryStore`): one file, one connection, separate from `leader.db`
//! (`store::Store`) because a per-heartbeat write must never queue behind an operator's config save.
//! Two tables with opposite write patterns share this file without sharing a table (design brief for this work):
//! `latest_state`, one row per (worker, thread), replaced once a minute and bounded by fleet size; and `series_points`,
//! append-only counters and gauges aggregated on arrival into fixed buckets, keyed by subject rather than by the
//! thread that reported them (E2/E6 ask about a source or a destination, not a thread -- per-thread detail is a
//! health question `latest_state` already answers), or by worker for a sample about the worker itself. A point names its series by id; `series` holds each series'
//! metric and subject once, and loses a series when its last point expires. A third table, `fact_clock`, is the
//! same shape as `latest_state` and rides along for the same reason: `registry::Registry::observe_facts` needs its
//! start times to survive a restart too.
//!
//! **What one heartbeat costs.** One transaction ([`RegistryStore::record_heartbeat`]) that writes little to disk.
//! Nearly every row a heartbeat changes lies on a page of its own, so its points and streams stay in memory, summed
//! with those of the heartbeats before it, and are written once a minute ([`RegistryStore::maintain`]). A worker's
//! latest state is written as often. A leader that stops writes what it has in memory
//! (`housekeeping::stop_before_exit`); one that is killed loses up to a minute of it. The connection runs at
//! synchronous NORMAL, which gives up only the most recent commits after a power loss -- this file is the leader's
//! operational view, and what belongs somewhere durable leaves as data through a smeltr logs or smeltr metrics source.
//!
//! **Steps.** [`STEPS`] is the file's ordered list of forward steps, run at open (`steps`).
//!
//! **Retention.** [`Tier`] names the four windows E2 asks for: 10s buckets for 60 minutes, 1m for 24 hours, 5m for 29
//! days and an hour, 1h for 30 days. A sample lands in the finest tier's open bucket, in memory ([`write_point`],
//! whether one sample seeds it or a heartbeat carries hundreds). [`RegistryStore::maintain`] is what moves data
//! outward. It writes each bucket that has ended to disk. A fine bucket about to age out of its tier's window is
//! summed (counter) or maxed (gauge) into the coarse bucket that covers it, then deleted, so it is counted exactly
//! once on its way through. The last tier has nowhere to roll to and only expires. A bucket nothing landed in is a
//! bucket with no row: there is nothing to promote and nothing to delete, so an outage reads as absent rather than as
//! a zero.

use crate::core::time::millis;
use crate::sync::Mutex;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, params};

use super::store::StoreError;

mod logs;
mod senders;
mod streams;

pub use logs::*;
pub use streams::*;

/// One fixed retention window. Ordered finest first; a bucket goes to the next one once it ages out of this one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    TenSeconds,
    OneMinute,
    FiveMinutes,
    OneHour,
}

impl Tier {
    /// Every tier, finest first.
    pub const ALL: [Tier; 4] = [Tier::TenSeconds, Tier::OneMinute, Tier::FiveMinutes, Tier::OneHour];

    /// This tier and every finer one, finest first: a bucket this tier's width stays in the finer ones until
    /// [`RegistryStore::maintain`] moves it up, so these are where a window of this tier's buckets lies.
    pub(crate) fn and_finer(self) -> &'static [Tier] {
        &Self::ALL[..=self.code() as usize]
    }

    /// The `series_points.tier` value. A small fixed integer rather than the bucket duration itself, so a row's
    /// tier is unambiguous even though `FiveMinutes`' bucket and a hypothetical difference-shaped tier could
    /// otherwise collide.
    fn code(self) -> i64 {
        match self {
            Tier::TenSeconds => 0,
            Tier::OneMinute => 1,
            Tier::FiveMinutes => 2,
            Tier::OneHour => 3,
        }
    }

    /// The finest tier that still holds a bucket `age_ms` old: [`RegistryStore::maintain`] moves each bucket on
    /// once it is older than its tier keeps.
    pub(crate) fn holding(age_ms: i64) -> Tier {
        Tier::ALL
            .into_iter()
            .find(|tier| tier.retention_ms() >= age_ms)
            .unwrap_or(Tier::OneHour)
    }

    /// This tier's bucket width.
    pub const fn bucket_ms(self) -> i64 {
        match self {
            Tier::TenSeconds => 10_000,
            Tier::OneMinute => 60_000,
            Tier::FiveMinutes => 5 * 60_000,
            Tier::OneHour => 60 * 60_000,
        }
    }

    /// How long a bucket stays in this tier before [`RegistryStore::maintain`] moves it on.
    pub fn retention_ms(self) -> i64 {
        match self {
            Tier::TenSeconds => 60 * 60_000,     // 60 minutes
            Tier::OneMinute => 24 * 60 * 60_000, // 24 hours
            // 29 days and an hour: `throughput` learns as of an hour's start, from four weeks and a day before it.
            Tier::FiveMinutes => (29 * 24 + 1) * 60 * 60_000,
            Tier::OneHour => 30 * 24 * 60 * 60_000, // 30 days
        }
    }

    /// `ms` rounded down to this tier's bucket boundary -- both where a fresh sample lands, and where an aging
    /// bucket's timestamp maps to in the next tier.
    pub fn align(self, ms: i64) -> i64 {
        ms.div_euclid(self.bucket_ms()) * self.bucket_ms()
    }

    /// The coarsest tier whose buckets fit whole in a point `point_ms` wide that starts `offset_ms` past the epoch's
    /// boundaries: what such a point is summed from. A day starting on a half hour is summed from buckets no wider
    /// than half an hour.
    fn within_from(point_ms: i64, offset_ms: i64) -> Tier {
        Tier::ALL
            .into_iter()
            .rev()
            .find(|tier| tier.bucket_ms() <= point_ms && offset_ms.rem_euclid(tier.bucket_ms()) == 0)
            .unwrap_or(Tier::TenSeconds)
    }
}

/// The most points a chart draws: a few hundred pixels' worth.
const CHART_POINTS: i64 = 360;

/// The widest point a chart draws, which keeps thirty days to 120 points.
const WIDEST_POINT_MS: i64 = 6 * 60 * 60_000;

/// How wide each point of a chart over `window` is: the narrowest tier's bucket that keeps the chart to
/// [`CHART_POINTS`], or [`WIDEST_POINT_MS`] when none does. The tier a point that wide is summed from holds the whole
/// window.
pub(crate) fn chart_point_ms(window: std::time::Duration) -> i64 {
    let window_ms = millis(window);
    Tier::ALL
        .map(Tier::bucket_ms)
        .into_iter()
        .chain([WIDEST_POINT_MS])
        .find(|&point| window_ms <= CHART_POINTS * point)
        .unwrap_or(WIDEST_POINT_MS)
}

/// Which points a read takes: each `point_ms` wide and starting `offset_ms` past the epoch's boundaries, from the
/// point `since_ms` is in to the last bucket before `until_ms`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Points {
    pub(crate) point_ms: i64,
    pub(crate) offset_ms: i64,
    pub(crate) since_ms: i64,
    pub(crate) until_ms: i64,
}

/// One span a fact held for its subject ([`RegistryStore::fact_spans`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FactSpan {
    pub(crate) entry: String,
    pub(crate) started_ms: i64,
    /// None while it still holds.
    pub(crate) ended_ms: Option<i64>,
    /// Why it began, as [`RegistryStore::keep_reasons`] kept it.
    pub(crate) reason: Option<String>,
}

/// One subject's points, oldest first: bucket start (epoch milliseconds) and value. What
/// [`RegistryStore::series_since`] groups every subject's rows into.
pub(crate) type SubjectPoints = Vec<(i64, f64)>;

/// One thread's `latest_state` row. `report_json` is the caller's encoding of what that thread reported
/// (`registry::Registry` uses `serde_json` over the wire `ThreadHeartbeat`); this file stores it opaquely, so a
/// field added to the wire type needs no step here.
pub(crate) struct LatestRow<'a> {
    pub(crate) thread_id: &'a str,
    /// Owned: the caller encodes it for this write and nothing else holds it, so borrowing would only cost the
    /// caller a second pass to keep the encodings alive.
    pub(crate) report_json: String,
}

/// One sample to fold into the fine bucket its heartbeat landed in. `subject_key` is the caller's
/// (`registry::subject_key`); a counter sums within the bucket and a gauge keeps its maximum.
pub(crate) struct SeriesPoint<'a> {
    pub(crate) metric: &'a str,
    /// Owned, for the reason [`LatestRow::report_json`] is.
    pub(crate) subject_key: String,
    pub(crate) counter: bool,
    pub(crate) value: f64,
}

/// What one heartbeat writes, assembled by the caller: it owns the wire types, the encoding and the subject keys,
/// and this file owns the transaction.
pub(crate) struct HeartbeatRows<'a> {
    pub(crate) worker_id: &'a str,
    pub(crate) threads: &'a [LatestRow<'a>],
    pub(crate) points: &'a [SeriesPoint<'a>],
    /// What the beat gathered beside `points`, and which window of the worker's life they are.
    pub(crate) window: Window,
    /// The worker process's own settings, which ride beside each report rather than inside it.
    pub(crate) stop_after_unreachable_secs: Option<u64>,
    pub(crate) commit: Option<&'a str>,
    /// The worker process's own build. Empty from a worker too old to report one.
    pub(crate) smeltr_version: &'a str,
    /// The release that build is, where it is one.
    pub(crate) release: Option<&'a str>,
    /// Owned, for the reason [`LatestRow::report_json`] is.
    pub(crate) supervising_json: Option<String>,
    /// When the authority that worker verifies the leader against expires. Mirrored with the rest, because the
    /// worker this warns about is one that can no longer reach the leader to say it again.
    pub(crate) authority_expires_millis: Option<i64>,
    /// When this heartbeat said the worker was stopping, if it did. Mirrored with the rest, because the worker it
    /// describes has stopped and will not say it again. Its `threads` are then every row the worker keeps.
    pub(crate) stopped_at_ms: Option<i64>,
    /// One "now" for the whole heartbeat: `last_seen_ms`, and the bucket every point lands in.
    pub(crate) now_ms: i64,
}

const COUNTER: &str = "counter";
const GAUGE: &str = "gauge";

/// Every step this file has taken, oldest first (`steps`). Append; never edit one that has shipped.
pub(crate) const STEPS: &[&str] = &[
    // 1 -- the schema of the first release.
    "CREATE TABLE latest_state (
         worker_id    TEXT NOT NULL,
         thread_id    TEXT NOT NULL,
         report_json  TEXT NOT NULL,
         last_seen_ms INTEGER NOT NULL,
         stop_after_unreachable_secs INTEGER,
         commit_sha   TEXT,
         -- When the worker's authority stops being valid. The warning this feeds is about a worker that cannot
         -- reach the leader, so waiting for it to say this again is waiting forever. Null from a worker on plain
         -- HTTP.
         authority_expires_ms INTEGER,
         -- The worker's supervisor state, so a leader restart does not read every worker as no longer behind its
         -- target -- which would delete the `fact_clock` start times that make such a warning age.
         supervising_json TEXT,
         -- The worker's own build, so a leader restart does not forget a mixed-version fleet.
         smeltr_version TEXT,
         -- When the worker said it was stopping, so a leader restart does not read a worker that stopped on
         -- purpose as one that failed. Null on every row of a worker that has not said it.
         stopped_at_ms INTEGER,
         PRIMARY KEY (worker_id, thread_id)
     );
     CREATE TABLE fact_clock (
         entry      TEXT NOT NULL,
         subject    TEXT NOT NULL,
         started_ms INTEGER NOT NULL,
         PRIMARY KEY (entry, subject)
     );
     -- The subject in `labels_json` carries the reporting group (`registry::subject_key`): a source or destination
     -- id is unique only within its group.
     CREATE TABLE series_points (
         tier        INTEGER NOT NULL,
         metric      TEXT NOT NULL,
         labels_json TEXT NOT NULL,
         bucket_ms   INTEGER NOT NULL,
         kind        TEXT NOT NULL,
         value       REAL NOT NULL,
         PRIMARY KEY (tier, metric, labels_json, bucket_ms)
     );
     CREATE INDEX series_points_tier_bucket ON series_points (tier, bucket_ms);
     -- `thread_name`, not `thread_id`: this holds what the OS thread is called (`smeltr-3`, `egress-1`, `main`),
     -- which is not the `reader-0` that `latest_state.thread_id` holds. One name per thing.
     --
     -- `(worker_id, boot_id, seq)` is unique because `HeartbeatClient::send` retries once, and unlike the metrics
     -- beside them these rows accumulate rather than overwrite -- which that retry's own doc comment says needs a
     -- key first.
     --
     -- `group_id` is which group said it, stored rather than joined: the worker states its group on the heartbeat
     -- that carries these, and that is a fact about the delivery. Joining `latest_state` instead would re-file
     -- every old row under a worker's current group, and answer nothing at all for a worker that never deployed.
     CREATE TABLE logs (
         id          INTEGER PRIMARY KEY AUTOINCREMENT,
         at_ms       INTEGER NOT NULL,
         worker_id   TEXT    NOT NULL,
         boot_id     INTEGER NOT NULL,
         seq         INTEGER NOT NULL,
         thread_name TEXT,
         level       TEXT    NOT NULL,
         site        TEXT    NOT NULL,
         message     TEXT    NOT NULL,
         fields_json TEXT    NOT NULL,
         group_id    TEXT
     );
     CREATE INDEX logs_at ON logs (at_ms);
     CREATE UNIQUE INDEX logs_once ON logs (worker_id, boot_id, seq);",
    // 2 -- a series' metric and labels are kept once, in `series`, and each point names its series by id. Keyed by
    // text, every point carried both twice over (once in the row, once in its key), ten times what it now costs.
    // The points the old layout held are dropped rather than carried across: this file is the leader's operational
    // view, and its charts refill as the fleet reports.
    "DROP TABLE series_points;
     CREATE TABLE series (
         id          INTEGER PRIMARY KEY,
         metric      TEXT NOT NULL,
         labels_json TEXT NOT NULL,
         kind        TEXT NOT NULL,
         UNIQUE (metric, labels_json)
     );
     CREATE TABLE series_points (
         series_id INTEGER NOT NULL REFERENCES series (id),
         tier      INTEGER NOT NULL,
         bucket_ms INTEGER NOT NULL,
         value     REAL NOT NULL,
         PRIMARY KEY (series_id, tier, bucket_ms)
     ) WITHOUT ROWID;
     CREATE INDEX series_points_tier_bucket ON series_points (tier, bucket_ms);",
    // 3 -- the release the worker's build is, beside the build itself.
    "ALTER TABLE latest_state ADD COLUMN release TEXT;",
    // 4 -- what the fleet sees of its streams (design doc, Observability: Streams), summed from every heartbeat: the
    // fields each Parser produced on one source's route, and the keys of the rows each source received that no route
    // took. Each row keeps when it was first and last seen, which is what tells a field that stopped arriving from
    // one that never did. Additive: nothing older reads it.
    "CREATE TABLE stream_parsers (
         group_id       TEXT NOT NULL,
         source         TEXT NOT NULL,
         route          TEXT NOT NULL,
         pipeline       TEXT NOT NULL,
         step           TEXT NOT NULL,
         rows           INTEGER NOT NULL,
         -- Rows of fields no row here names: past the cap, or with a name too long for the wire.
         fields_dropped INTEGER NOT NULL,
         first_seen_ms  INTEGER NOT NULL,
         last_seen_ms   INTEGER NOT NULL,
         PRIMARY KEY (group_id, source, route, pipeline, step)
     ) WITHOUT ROWID;
     CREATE TABLE stream_fields (
         group_id      TEXT NOT NULL,
         source        TEXT NOT NULL,
         route         TEXT NOT NULL,
         pipeline      TEXT NOT NULL,
         step          TEXT NOT NULL,
         field         TEXT NOT NULL,
         declared      INTEGER NOT NULL,
         suggested     TEXT NOT NULL,
         present       INTEGER NOT NULL,
         bools         INTEGER NOT NULL,
         ints          INTEGER NOT NULL,
         floats        INTEGER NOT NULL,
         strings       INTEGER NOT NULL,
         arrays        INTEGER NOT NULL,
         objects       INTEGER NOT NULL,
         failed        INTEGER NOT NULL,
         first_seen_ms INTEGER NOT NULL,
         last_seen_ms  INTEGER NOT NULL,
         PRIMARY KEY (group_id, source, route, pipeline, step, field)
     ) WITHOUT ROWID;
     CREATE TABLE stream_unmatched (
         group_id      TEXT NOT NULL,
         source        TEXT NOT NULL,
         rows          INTEGER NOT NULL,
         keys_dropped  INTEGER NOT NULL,
         first_seen_ms INTEGER NOT NULL,
         last_seen_ms  INTEGER NOT NULL,
         PRIMARY KEY (group_id, source)
     ) WITHOUT ROWID;
     CREATE TABLE stream_keys (
         group_id      TEXT NOT NULL,
         source        TEXT NOT NULL,
         key           TEXT NOT NULL,
         rows          INTEGER NOT NULL,
         first_seen_ms INTEGER NOT NULL,
         last_seen_ms  INTEGER NOT NULL,
         PRIMARY KEY (group_id, source, key)
     ) WITHOUT ROWID;
     -- The last window recorded from each worker, in the life of the process that sent it: a beat sent again
     -- carries a window this already holds, and is recorded once.
     CREATE TABLE stream_windows (
         worker_id TEXT NOT NULL PRIMARY KEY,
         boot_id   INTEGER NOT NULL,
         seq       INTEGER NOT NULL
     ) WITHOUT ROWID;",
    // 5 -- how many of a field's values read as a time, which is what proposes a field production saw as a
    // `datetime`. Zero on every field summed before it: those windows did not count.
    "ALTER TABLE stream_fields ADD COLUMN times INTEGER NOT NULL DEFAULT 0;",
    // 6 -- when a field was last present and last failed, and when its latest run of failures began, and when its
    // step last read a row: what tells a declared field that stopped arriving, or stopped coercing, from one that
    // once did (design doc, Observability: Streams). A declared field is reported on every tallied batch, present
    // or not, and a step under a guard on every batch, read or not, so `last_seen_ms` cannot. NULL on every row
    // summed before it: those windows did not say.
    "ALTER TABLE stream_parsers ADD COLUMN read_last_ms INTEGER;
     ALTER TABLE stream_fields ADD COLUMN present_last_ms INTEGER;
     ALTER TABLE stream_fields ADD COLUMN failed_last_ms INTEGER;
     ALTER TABLE stream_fields ADD COLUMN failing_since_ms INTEGER;",
    // 7 -- when a source's latest run of rows no route took began: when its unrouted-stream warning started. A run
    // ends when an hour passes with none. NULL on every row summed before it: those windows did not say.
    "ALTER TABLE stream_unmatched ADD COLUMN unrouted_since_ms INTEGER;",
    // 8 -- every metric named by the Prometheus standard: a counter's name ends in _total, and a time is in seconds,
    // named _seconds. A time's points are rescaled to seconds, so its charts keep their history.
    "UPDATE series_points SET value = value / 1000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_destination_rtt_ms');
     UPDATE series_points SET value = value / 1000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_destination_throttled_ms');
     UPDATE series_points SET value = value / 1000000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_function_micros');
     UPDATE series_points SET value = value / 1000000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_memory_abandoned_micros');
     UPDATE series_points SET value = value / 1000000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_tick_flush_micros');
     UPDATE series_points SET value = value / 1000000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_tick_poll_micros');
     UPDATE series_points SET value = value / 1000000.0
         WHERE series_id IN (SELECT id FROM series WHERE metric = 'smeltr_tick_process_micros');
     UPDATE series SET metric = 'smeltr_batches_dlq_total' WHERE metric = 'smeltr_batches_dlq';
     UPDATE series SET metric = 'smeltr_batches_poisoned_total' WHERE metric = 'smeltr_batches_poisoned';
     UPDATE series SET metric = 'smeltr_batches_waiting_for_room_total' WHERE metric = 'smeltr_batches_waiting_for_room';
     UPDATE series SET metric = 'smeltr_bytes_delivered_total' WHERE metric = 'smeltr_bytes_delivered';
     UPDATE series SET metric = 'smeltr_bytes_polled_total' WHERE metric = 'smeltr_bytes_polled';
     UPDATE series SET metric = 'smeltr_capture_records_total' WHERE metric = 'smeltr_capture_records';
     UPDATE series SET metric = 'smeltr_commits_total' WHERE metric = 'smeltr_commits';
     UPDATE series SET metric = 'smeltr_commits_dropped_total' WHERE metric = 'smeltr_commits_dropped';
     UPDATE series SET metric = 'smeltr_destination_rtt_seconds' WHERE metric = 'smeltr_destination_rtt_ms';
     UPDATE series SET metric = 'smeltr_destination_stalls_total' WHERE metric = 'smeltr_destination_stalls';
     UPDATE series SET metric = 'smeltr_destination_throttled_seconds_total' WHERE metric = 'smeltr_destination_throttled_ms';
     UPDATE series SET metric = 'smeltr_destination_unwritten_total' WHERE metric = 'smeltr_destination_unwritten';
     UPDATE series SET metric = 'smeltr_flushes_total' WHERE metric = 'smeltr_flushes';
     UPDATE series SET metric = 'smeltr_function_calls_total' WHERE metric = 'smeltr_function_calls';
     UPDATE series SET metric = 'smeltr_function_seconds_total' WHERE metric = 'smeltr_function_micros';
     UPDATE series SET metric = 'smeltr_logs_dropped_total' WHERE metric = 'smeltr_logs_dropped';
     UPDATE series SET metric = 'smeltr_logs_undelivered_total' WHERE metric = 'smeltr_logs_undelivered';
     UPDATE series SET metric = 'smeltr_logs_unread_total' WHERE metric = 'smeltr_logs_unread';
     UPDATE series SET metric = 'smeltr_logs_unwritable_total' WHERE metric = 'smeltr_logs_unwritable';
     UPDATE series SET metric = 'smeltr_logs_written_total' WHERE metric = 'smeltr_logs_written';
     UPDATE series SET metric = 'smeltr_memory_abandoned_seconds_total' WHERE metric = 'smeltr_memory_abandoned_micros';
     UPDATE series SET metric = 'smeltr_memory_splits_total' WHERE metric = 'smeltr_memory_splits';
     UPDATE series SET metric = 'smeltr_route_matched_total' WHERE metric = 'smeltr_route_matched';
     UPDATE series SET metric = 'smeltr_rows_delivered_total' WHERE metric = 'smeltr_rows_delivered';
     UPDATE series SET metric = 'smeltr_rows_dlq_over_budget_total' WHERE metric = 'smeltr_rows_dlq_over_budget';
     UPDATE series SET metric = 'smeltr_rows_dropped_total' WHERE metric = 'smeltr_rows_dropped';
     UPDATE series SET metric = 'smeltr_rows_errored_total' WHERE metric = 'smeltr_rows_errored';
     UPDATE series SET metric = 'smeltr_rows_in_total' WHERE metric = 'smeltr_rows_in';
     UPDATE series SET metric = 'smeltr_rows_lost_total' WHERE metric = 'smeltr_rows_lost';
     UPDATE series SET metric = 'smeltr_rows_out_total' WHERE metric = 'smeltr_rows_out';
     UPDATE series SET metric = 'smeltr_rows_polled_total' WHERE metric = 'smeltr_rows_polled';
     UPDATE series SET metric = 'smeltr_rows_rejected_total' WHERE metric = 'smeltr_rows_rejected';
     UPDATE series SET metric = 'smeltr_rows_salvaged_total' WHERE metric = 'smeltr_rows_salvaged';
     UPDATE series SET metric = 'smeltr_rows_send_failed_total' WHERE metric = 'smeltr_rows_send_failed';
     UPDATE series SET metric = 'smeltr_rows_sent_total' WHERE metric = 'smeltr_rows_sent';
     UPDATE series SET metric = 'smeltr_rows_unmatched_total' WHERE metric = 'smeltr_rows_unmatched';
     UPDATE series SET metric = 'smeltr_rows_unrouted_total' WHERE metric = 'smeltr_rows_unrouted';
     UPDATE series SET metric = 'smeltr_rows_without_doc_id_total' WHERE metric = 'smeltr_rows_without_doc_id';
     UPDATE series SET metric = 'smeltr_source_dropped_total' WHERE metric = 'smeltr_source_dropped';
     UPDATE series SET metric = 'smeltr_source_full_total' WHERE metric = 'smeltr_source_full';
     UPDATE series SET metric = 'smeltr_source_messages_finished_total' WHERE metric = 'smeltr_source_messages_finished';
     UPDATE series SET metric = 'smeltr_source_poll_failures_total' WHERE metric = 'smeltr_source_poll_failures';
     UPDATE series SET metric = 'smeltr_source_refused_total' WHERE metric = 'smeltr_source_refused';
     UPDATE series SET metric = 'smeltr_tick_batches_total' WHERE metric = 'smeltr_tick_batches';
     UPDATE series SET metric = 'smeltr_tick_flush_seconds_total' WHERE metric = 'smeltr_tick_flush_micros';
     UPDATE series SET metric = 'smeltr_tick_idle_polls_total' WHERE metric = 'smeltr_tick_idle_polls';
     UPDATE series SET metric = 'smeltr_tick_poll_seconds_total' WHERE metric = 'smeltr_tick_poll_micros';
     UPDATE series SET metric = 'smeltr_tick_process_seconds_total' WHERE metric = 'smeltr_tick_process_micros';",
    // 9 -- a warning's facts once they end, so a chart can mark when one held. `fact_clock` holds those still active.
    "CREATE TABLE fact_history (
         entry      TEXT NOT NULL,
         subject    TEXT NOT NULL,
         started_ms INTEGER NOT NULL,
         ended_ms   INTEGER NOT NULL,
         PRIMARY KEY (entry, subject, started_ms)
     );
     CREATE INDEX fact_history_subject ON fact_history (subject, ended_ms);
     CREATE INDEX fact_history_ended ON fact_history (ended_ms);",
    // 10 -- the last window recorded from each worker, which numbers a beat's points and its streams.
    "ALTER TABLE stream_windows RENAME TO windows;",
    // 11 -- how far each source's rate swung inside each five-minute bucket, at a finer width (`Swing`). Kept as
    // long as the five-minute tier and never rolled up, since a swing does not sum.
    "CREATE TABLE swings (
         group_id  TEXT NOT NULL,
         source    TEXT NOT NULL,
         width_ms  INTEGER NOT NULL,
         bucket_ms INTEGER NOT NULL,
         low       REAL NOT NULL,
         high      REAL NOT NULL,
         PRIMARY KEY (group_id, source, width_ms, bucket_ms)
     ) WITHOUT ROWID;
     CREATE INDEX swings_bucket ON swings (bucket_ms);",
    // 12 -- a log's class, type and service beside its site (`crate::logs::Event`), which is still written for a
    // build before lines had types. A row that build wrote is split as the store opens (`SPLIT_SITES`).
    "ALTER TABLE logs ADD COLUMN class TEXT;
     ALTER TABLE logs ADD COLUMN type TEXT NOT NULL DEFAULT '';
     ALTER TABLE logs ADD COLUMN service TEXT;",
    // 13 -- what the rows no route took were judged against: the configuration their group was deployed at
    // (`git::ContentId::key`). A stream is unrouted only by what is deployed now. Rows summed before this step have
    // NULL, which no deployment matches, so a warning they raised clears with the first rows recorded after the step.
    "ALTER TABLE stream_unmatched ADD COLUMN config TEXT;",
    // 14 -- each source's quiet spells of the past year, which its gap learns from (`throughput`), and how far its rows
    // have been read for them (`Watch`).
    "CREATE TABLE silences (
         group_id  TEXT NOT NULL,
         source    TEXT NOT NULL,
         ended_ms  INTEGER NOT NULL,
         length_ms INTEGER NOT NULL,
         PRIMARY KEY (group_id, source, ended_ms)
     ) WITHOUT ROWID;
     CREATE INDEX silences_ended ON silences (ended_ms);
     CREATE TABLE silence_watch (
         group_id   TEXT NOT NULL,
         source     TEXT NOT NULL,
         watched_ms INTEGER NOT NULL,
         read_ms    INTEGER NOT NULL,
         row_ms     INTEGER,
         quiet_ms   INTEGER NOT NULL,
         PRIMARY KEY (group_id, source)
     ) WITHOUT ROWID;",
    // 15 -- what each sender field and each of its values sent (`senders`), a day row each: the five-minute buckets a
    // field was counted in, a bit each, and whether a worker said it passed its cap of values; the buckets each value
    // held a row in, and for a watched value the rows it held in each. Keyed by day first, so the rows a bucket rewrites,
    // all of them today's, lie together; the indexes read one field's or one value's days.
    "CREATE TABLE sender_fields (
         group_id TEXT NOT NULL,
         source   TEXT NOT NULL,
         field    TEXT NOT NULL,
         day_ms   INTEGER NOT NULL,
         counted  BLOB NOT NULL,
         over     INTEGER NOT NULL,
         PRIMARY KEY (day_ms, group_id, source, field)
     ) WITHOUT ROWID;
     CREATE INDEX sender_fields_by_field ON sender_fields (group_id, source, field, day_ms);
     CREATE TABLE sender_values (
         group_id TEXT NOT NULL,
         source   TEXT NOT NULL,
         field    TEXT NOT NULL,
         value    TEXT NOT NULL,
         day_ms   INTEGER NOT NULL,
         sent     BLOB NOT NULL,
         rows     BLOB,
         PRIMARY KEY (day_ms, group_id, source, field, value)
     ) WITHOUT ROWID;
     CREATE INDEX sender_values_by_value ON sender_values (group_id, source, field, value, day_ms);",
    // 16 -- why a warning began, as the warning keeps it (`throughput::Reason`): what was read against which range, kept
    // with its start and its end. A warning no reason was kept for has none.
    "ALTER TABLE fact_clock ADD COLUMN reason TEXT;
     ALTER TABLE fact_history ADD COLUMN reason TEXT;",
    // 17 -- what each Parser read and each of its fields held, a day row each, counted per five-minute bucket the way
    // senders' rows are (`senders::Rows`), so the counts can be read over a range. The totals in `stream_parsers` and
    // `stream_fields` cannot be split by time, so a range reads nothing until new counts arrive.
    "CREATE TABLE stream_parser_days (
         group_id TEXT NOT NULL,
         source   TEXT NOT NULL,
         route    TEXT NOT NULL,
         pipeline TEXT NOT NULL,
         step     TEXT NOT NULL,
         day_ms   INTEGER NOT NULL,
         rows     BLOB NOT NULL,
         PRIMARY KEY (group_id, source, route, pipeline, step, day_ms)
     ) WITHOUT ROWID;
     CREATE TABLE stream_field_days (
         group_id TEXT NOT NULL,
         source   TEXT NOT NULL,
         route    TEXT NOT NULL,
         pipeline TEXT NOT NULL,
         step     TEXT NOT NULL,
         field    TEXT NOT NULL,
         day_ms   INTEGER NOT NULL,
         present  BLOB NOT NULL,
         bools    BLOB NOT NULL,
         ints     BLOB NOT NULL,
         floats   BLOB NOT NULL,
         strings  BLOB NOT NULL,
         arrays   BLOB NOT NULL,
         objects  BLOB NOT NULL,
         failed   BLOB NOT NULL,
         times    BLOB NOT NULL,
         PRIMARY KEY (group_id, source, route, pipeline, step, field, day_ms)
     ) WITHOUT ROWID;",
    // 18 -- what a Parser read and what each of its fields held is counted in the day rows of step 17 alone, so the
    // totals beside them go. Breaking: a build from before this step still writes the totals, so it cannot use a
    // store at this step.
    "ALTER TABLE stream_parsers DROP COLUMN rows;
     ALTER TABLE stream_fields DROP COLUMN present;
     ALTER TABLE stream_fields DROP COLUMN bools;
     ALTER TABLE stream_fields DROP COLUMN ints;
     ALTER TABLE stream_fields DROP COLUMN floats;
     ALTER TABLE stream_fields DROP COLUMN strings;
     ALTER TABLE stream_fields DROP COLUMN arrays;
     ALTER TABLE stream_fields DROP COLUMN objects;
     ALTER TABLE stream_fields DROP COLUMN failed;
     ALTER TABLE stream_fields DROP COLUMN times;",
    // 19 -- an issue's facts kept under its condition's name (`warnings::Fact`), the one name the log and the
    // catalog give it. Where a fact is held under both names, the one under the old name timed the issue, so it is
    // kept and the other goes.
    "CREATE TEMP TABLE renamed (old TEXT PRIMARY KEY, new TEXT NOT NULL);
     INSERT INTO renamed (old, new) VALUES
         ('source_blocked', 'sourceBlocked'),
         ('source_refused', 'sourceRefused'),
         ('source_waiting', 'sourceWaiting'),
         ('source_unreachable', 'sourceUnreachable'),
         ('destination_refusing', 'destinationRefusing'),
         ('destination_unreachable', 'destinationUnreachable'),
         ('source_rows_below', 'sourceRowsBelow'),
         ('source_rows_above', 'sourceRowsAbove'),
         ('group_not_deployed', 'groupNotDeployed'),
         ('deploy_does_not_load', 'deployDoesNotLoad'),
         ('deploy_breaks_schemas', 'deployBreaksSchemas');
     DELETE FROM fact_clock WHERE EXISTS (
         SELECT 1 FROM renamed r JOIN fact_clock o ON o.entry = r.old
         WHERE r.new = fact_clock.entry AND o.subject = fact_clock.subject);
     UPDATE fact_clock SET entry = (SELECT new FROM renamed WHERE old = fact_clock.entry)
         WHERE entry IN (SELECT old FROM renamed);
     DELETE FROM fact_history WHERE EXISTS (
         SELECT 1 FROM renamed r JOIN fact_history o ON o.entry = r.old
         WHERE r.new = fact_history.entry AND o.subject = fact_history.subject
             AND o.started_ms = fact_history.started_ms);
     UPDATE fact_history SET entry = (SELECT new FROM renamed WHERE old = fact_history.entry)
         WHERE entry IN (SELECT old FROM renamed);
     DROP TABLE renamed;",
    // 20 -- an object's stream is named by all its directories, those with a digit in them written `*`
    // (`SourceMeta::stream_key`), where it was named by those before the first digit. A sender counted under a name no
    // worker files a record under any more would read as one gone quiet, so the senders counted under an object's
    // directories are forgotten, and learned again.
    "DELETE FROM sender_fields WHERE field = '__source.key';
     DELETE FROM sender_values WHERE field = '__source.key';",
    // 21 -- points that move or expire are deleted by primary key (`delete_buckets`), so this index only added work:
    // every point written or deleted changed it too.
    "DROP INDEX series_points_tier_bucket;",
];

/// Gives each log a build before lines had types wrote, before step 12 or after a rollback to it, its class and
/// type from its site: split at the first dot, its class before and its type after; a library's, which has no dot,
/// is its type alone.
const SPLIT_SITES: &str = "UPDATE logs SET
     class = CASE WHEN instr(site, '.') > 0 THEN substr(site, 1, instr(site, '.') - 1) END,
     type = CASE WHEN instr(site, '.') > 0 THEN substr(site, instr(site, '.') + 1) ELSE site END
 WHERE type = '' AND site <> '';";

/// The low and high rate one source read at `width_ms` inside the five-minute bucket starting at `bucket_ms`, in rows
/// per second (`throughput::swing`): how far its reading swung within the bucket, which the bucket's own sum does not
/// say.
#[derive(Debug, Clone, PartialEq)]
pub struct Swing {
    pub group: String,
    pub source: String,
    pub width_ms: i64,
    pub bucket_ms: i64,
    pub low: f64,
    pub high: f64,
}

/// How long a source's quiet spells, and the warnings about it they are learned against, are kept.
pub(crate) const YEAR_MS: i64 = 365 * 24 * 60 * 60_000;

/// A quiet spell one source made: a run of five-minute buckets with no rows, each reported by a worker, between two
/// with rows. It ended at `ended_ms`, the start of the bucket whose rows ended it, and lasted `length_ms`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Silence {
    pub(crate) group: String,
    pub(crate) source: String,
    pub(crate) ended_ms: i64,
    pub(crate) length_ms: i64,
}

/// How far one source's rows have been read for its quiet spells ([`Silence`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Watch {
    /// Its first bucket read.
    pub(crate) watched_ms: i64,
    /// Every bucket before this one has been read.
    pub(crate) read_ms: i64,
    /// The end of its last bucket with rows.
    pub(crate) row_ms: Option<i64>,
    /// Where the quiet spell under way began: the end of its last bucket with rows, or of the last one no worker
    /// reported it in, whichever is later. A run counts as a quiet spell only if, when it ends, this equals `row_ms`:
    /// no unreported bucket broke it.
    pub(crate) quiet_ms: i64,
}

/// How often [`RegistryStore::maintain`] writes what heartbeats brought, and how often a worker's latest state is
/// written: the most a killed leader loses.
pub(super) const WRITE_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

/// `held_points` is the points not yet on disk, laid out as `series_points` is, and `points` is every point, wherever
/// it lies. Both are this connection's own and no part of the file. `held_points` is a SQLite table, so a heartbeat's
/// points roll back with it.
const HELD_POINTS: &str = "PRAGMA temp_store = MEMORY;
     CREATE TEMP TABLE held_points (
         series_id INTEGER NOT NULL,
         tier      INTEGER NOT NULL,
         bucket_ms INTEGER NOT NULL,
         value     REAL NOT NULL,
         PRIMARY KEY (series_id, tier, bucket_ms)
     ) WITHOUT ROWID;
     CREATE TEMP VIEW points AS SELECT * FROM series_points UNION ALL SELECT * FROM held_points;";

const INSERT_LATEST: &str = "INSERT OR REPLACE INTO latest_state
     (worker_id, thread_id, report_json, stop_after_unreachable_secs, commit_sha, smeltr_version,
      supervising_json, authority_expires_ms, stopped_at_ms, last_seen_ms, release)
 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)";

/// Every row one worker has.
const FORGET_WORKER_ROWS: &str = "DELETE FROM latest_state WHERE worker_id = ?1";

/// Fold a sample into whatever its bucket in memory has: a counter's samples sum, and a gauge keeps its maximum, a
/// level rather than an amount, so a spike survives the window.
const HOLD_POINT: &str = "INSERT INTO held_points (series_id, tier, bucket_ms, value) VALUES (?1,?2,?3,?4)
     ON CONFLICT DO UPDATE SET value = CASE WHEN ?5 THEN value + excluded.value ELSE MAX(value, excluded.value) END";

/// The most series [`RegistryStore::maintain`] writes in one transaction. A heartbeat waits for the whole transaction,
/// and the pages of one series are written together, so smaller transactions cost little more in total.
const SERIES_AT_ONCE: usize = 1_000;

/// Moves every bucket of `tier` that starts before `before_ms`, of the [`SERIES_AT_ONCE`] series from id `first` on,
/// from `table` into `into`'s bucket that covers it in `series_points`: a counter adds to what that bucket has, and a
/// gauge keeps the higher.
fn move_buckets(
    tx: &Connection,
    first: i64,
    table: &str,
    tier: Tier,
    into: Tier,
    before_ms: i64,
) -> rusqlite::Result<()> {
    // A CROSS JOIN reads each series' points by primary key.
    tx.prepare_cached(&format!(
        "INSERT INTO series_points (series_id, tier, bucket_ms, value) \
         SELECT s.id, ?2, p.bucket_ms / ?3 * ?3 AS covering, \
             CASE s.kind WHEN '{COUNTER}' THEN SUM(p.value) ELSE MAX(p.value) END \
         FROM series s CROSS JOIN {table} p ON p.series_id = s.id \
         WHERE s.id >= ?5 AND s.id < ?5 + {SERIES_AT_ONCE} AND p.tier = ?1 AND p.bucket_ms < ?4 GROUP BY s.id, covering \
         ON CONFLICT DO UPDATE SET value = CASE (SELECT kind FROM series WHERE id = series_id) \
             WHEN '{COUNTER}' THEN value + excluded.value ELSE MAX(value, excluded.value) END"
    ))?
    .execute(params![tier.code(), into.code(), into.bucket_ms(), before_ms, first])?;
    delete_buckets(tx, first, table, tier, before_ms)
}

/// Deletes every bucket of `tier` that starts before `before_ms`, of the [`SERIES_AT_ONCE`] series from id
/// `first` on, from `table`.
fn delete_buckets(tx: &Connection, first: i64, table: &str, tier: Tier, before_ms: i64) -> rusqlite::Result<()> {
    // Naming every series lets SQLite seek each one's old buckets by primary key rather than read the whole table.
    tx.prepare_cached(&format!(
        "DELETE FROM {table} WHERE series_id IN (SELECT id FROM series WHERE id >= ?3 AND id < ?3 + {SERIES_AT_ONCE}) \
             AND tier = ?1 AND bucket_ms < ?2"
    ))?
    .execute(params![tier.code(), before_ms, first])?;
    Ok(())
}

/// The id of the series `metric` and `subject_key` name, created on first use with the kind its first point has.
fn series_id(conn: &Connection, metric: &str, subject_key: &str, counter: bool) -> rusqlite::Result<i64> {
    let found = conn
        .prepare_cached("SELECT id FROM series WHERE metric = ?1 AND labels_json = ?2")?
        .query_row(params![metric, subject_key], |r| r.get(0))
        .optional()?;
    if let Some(id) = found {
        return Ok(id);
    }
    conn.prepare_cached("INSERT INTO series (metric, labels_json, kind) VALUES (?1, ?2, ?3)")?
        .execute(params![metric, subject_key, if counter { COUNTER } else { GAUGE }])?;
    Ok(conn.last_insert_rowid())
}

/// Write one point into the fine bucket covering `now_ms`, in memory. The one place a sample's tier, bucket and kind
/// are decided, so a heartbeat's hundreds and a single seeded point cannot drift apart.
fn write_point(conn: &Connection, point: &SeriesPoint<'_>, now_ms: i64) -> rusqlite::Result<()> {
    let tier = Tier::TenSeconds;
    let id = series_id(conn, point.metric, &point.subject_key, point.counter)?;
    conn.prepare_cached(HOLD_POINT)?.execute(params![
        id,
        tier.code(),
        tier.align(now_ms),
        point.value,
        point.counter
    ])?;
    Ok(())
}

/// One row of `latest_state`: what a thread last reported, and what the leader knew about the worker that sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LatestState {
    pub(crate) worker_id: String,
    pub(crate) thread_id: String,
    /// The caller's encoding of the thread's report, stored opaquely (see [`LatestRow`]).
    pub(crate) report_json: String,
    pub(crate) stop_after_unreachable_secs: Option<u64>,
    /// The commit whose bundle the worker was running when it sent this.
    pub(crate) commit: Option<String>,
    /// The worker's own build when it sent this. Empty from a worker too old to report one, and from a row
    /// written before this column.
    pub(crate) smeltr_version: String,
    /// The release that build is. `None` on any other build, and from a row written before this column.
    pub(crate) release: Option<String>,
    /// The caller's encoding of what the worker's supervisor was doing, stored opaquely (see [`LatestRow`]).
    pub(crate) supervising_json: Option<String>,
    /// When the authority the worker verifies the leader against expires, as of this report.
    pub(crate) authority_expires_millis: Option<i64>,
    /// When the worker said it was stopping, where that is the last thing it said.
    pub(crate) stopped_at_ms: Option<i64>,
    pub(crate) last_seen_ms: i64,
}

/// The registry's durable half: `latest_state`, `fact_clock`, and `series_points`, behind one connection guarded
/// by one `Mutex` -- the same shape `store::Store` uses for `leader.db`, in a file of its own.
pub struct RegistryStore {
    /// A panic that held this lock leaves the data consistent: a `Transaction` rolls back as it drops.
    conn: Mutex<Connection>,
    /// Logs kept, as [`LOGS_KEPT`] except where a test lowers it. A field rather than a constant so
    /// that `maintain` is what a test exercises, rather than a copy of its `DELETE`.
    logs_kept: i64,
    /// The senders of the bucket not yet written, and the values whose rows are kept (`senders`). Lock order: taken
    /// after `conn` when both are held.
    senders: Mutex<super::senders::Held>,
    /// The streams not yet written, in the order they came. Lock order as `senders`.
    streams: Mutex<Vec<Streams>>,
    /// [`RegistryStore::points_this_bucket`]'s reads in the current ten-second bucket.
    points_read: Mutex<PointsRead>,
}

/// A read's metric, whether it counts, point width, offset and start.
type PointsKey = (String, bool, i64, i64, i64);

/// The reads of one ten-second bucket, each by its [`PointsKey`].
#[derive(Default)]
struct PointsRead {
    bucket_ms: i64,
    reads: std::collections::HashMap<PointsKey, std::sync::Arc<Vec<(String, SubjectPoints)>>>,
}

impl RegistryStore {
    /// A damaged file is set aside and a fresh one started. The next heartbeats bring back what workers report now,
    /// but not the registry's past.
    pub fn open(path: &Path) -> Result<RegistryStore, StoreError> {
        let (mut conn, aside) = super::sqlite_store::open_or_set_aside(path)?;
        if let Some(super::sqlite_store::SetAside { kept, damage }) = aside {
            tracing::warn!(
                name: "rebuilt", target: "heartbeats",
                path = %path.display(),
                kept = %kept.display(),
                %damage,
                "registry.db was damaged: set it aside and started a fresh one"
            );
        }
        // Synchronous NORMAL rather than the default: in WAL that is safe from corruption and from a process
        // crash, and gives up only that the most recent commits may roll back after a power loss or a hard reset.
        // This file is the leader's operational view, not anyone's system of record -- what belongs somewhere
        // durable goes there as data, through a smeltr logs or smeltr metrics source routed to a real destination.
        // `leader.db` holds the configuration, on a different connection at the default.
        // `auto_vacuum` first: it is fixed once page 1 is written, and the switch to WAL writes it. Asked for
        // after the switch, it is refused without a word and `incremental_vacuum` reclaims nothing.
        super::steps::say_statements(&mut conn, super::steps::Store::Registry)?;
        conn.execute_batch("PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        super::steps::upgrade_sqlite(&mut conn, "registry.db", STEPS).map_err(StoreError::failed)?;
        conn.execute_batch(SPLIT_SITES)?;
        conn.execute_batch(HELD_POINTS)?;
        Ok(RegistryStore {
            conn: Mutex::new(conn),
            logs_kept: LOGS_KEPT,
            senders: Mutex::default(),
            streams: Mutex::default(),
            points_read: Mutex::default(),
        })
    }

    // -- latest state --------------------------------------------------------

    /// Every thread in each worker's latest heartbeat, unordered.
    pub(crate) fn load_latest_state(&self) -> Result<Vec<LatestState>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT worker_id, thread_id, report_json, stop_after_unreachable_secs, commit_sha, smeltr_version,
                    supervising_json, authority_expires_ms, stopped_at_ms, last_seen_ms, release
             FROM latest_state
             -- A leader up to 1.5.0 also kept the rows of threads that a worker no longer ran.
             WHERE last_seen_ms = (SELECT max(last_seen_ms) FROM latest_state AS own
                                   WHERE own.worker_id = latest_state.worker_id)",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(LatestState {
                    worker_id: r.get(0)?,
                    thread_id: r.get(1)?,
                    report_json: r.get(2)?,
                    stop_after_unreachable_secs: r.get::<_, Option<i64>>(3)?.map(|v| v as u64),
                    commit: r.get(4)?,
                    smeltr_version: r.get::<_, Option<String>>(5)?.unwrap_or_default(),
                    supervising_json: r.get(6)?,
                    authority_expires_millis: r.get(7)?,
                    stopped_at_ms: r.get(8)?,
                    last_seen_ms: r.get(9)?,
                    release: r.get(10)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Drops every row a worker has. What the registry mirrors when the leader forgets one.
    pub(crate) fn forget_worker(&self, worker_id: &str) -> Result<(), StoreError> {
        let conn = self.conn.lock();
        conn.execute(FORGET_WORKER_ROWS, params![worker_id])?;
        // Its last window, which only that worker's next beat would be checked against.
        conn.execute("DELETE FROM windows WHERE worker_id = ?1", params![worker_id])?;
        Ok(())
    }

    // -- fact clock -----------------------------------------------------------

    /// Mirrors one call to `registry::Registry::observe_facts`: `removed` facts are no longer active, so they move
    /// to `fact_history` as having ended at `now_ms`; `inserted` are newly active and are stamped `now_ms` -- but
    /// only if nothing is there yet, so a fact this call already knows the true start of (loaded at open, or
    /// inserted on an earlier call) keeps it.
    pub(crate) fn sync_fact_clock(
        &self,
        removed: &[(String, String)],
        inserted: &[(String, String)],
        now_ms: i64,
    ) -> Result<(), StoreError> {
        if removed.is_empty() && inserted.is_empty() {
            return Ok(());
        }
        let conn = self.conn.lock();
        for (entry, subject) in removed {
            conn.execute(
                "INSERT OR IGNORE INTO fact_history (entry, subject, started_ms, ended_ms, reason) \
                 SELECT entry, subject, started_ms, ?3, reason FROM fact_clock WHERE entry = ?1 AND subject = ?2",
                params![entry, subject, now_ms],
            )?;
            conn.execute(
                "DELETE FROM fact_clock WHERE entry = ?1 AND subject = ?2",
                params![entry, subject],
            )?;
        }
        for (entry, subject) in inserted {
            conn.execute(
                "INSERT OR IGNORE INTO fact_clock (entry, subject, started_ms) VALUES (?1, ?2, ?3)",
                params![entry, subject, now_ms],
            )?;
        }
        Ok(())
    }

    /// Keeps why each of `reasons`' facts began: (entry, subject, reason). A fact keeps the first reason given while it
    /// holds, as of the reading that began it or the first after; one not active yet is given its reason on a later call.
    pub(crate) fn keep_reasons(&self, reasons: &[(String, String, String)]) -> Result<(), StoreError> {
        let conn = self.conn.lock();
        let mut keep = conn
            .prepare_cached("UPDATE fact_clock SET reason = ?3 WHERE entry = ?1 AND subject = ?2 AND reason IS NULL")?;
        for (entry, subject, reason) in reasons {
            keep.execute(params![entry, subject, reason])?;
        }
        Ok(())
    }

    /// Every currently-active fact's true start: (entry, subject, started).
    pub(crate) fn load_fact_clock(&self) -> Result<Vec<(String, String, i64)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT entry, subject, started_ms FROM fact_clock")?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// When each of `entries` held for `subject` and overlapped the time since `since_ms`, oldest first.
    pub(crate) fn fact_spans(
        &self,
        entries: &[&str],
        subject: &str,
        since_ms: i64,
    ) -> Result<Vec<FactSpan>, StoreError> {
        let conn = self.conn.lock();
        let span = |r: &rusqlite::Row| {
            Ok(FactSpan {
                entry: r.get(0)?,
                started_ms: r.get(1)?,
                ended_ms: r.get(2)?,
                reason: r.get(3)?,
            })
        };
        let mut out = Vec::new();
        let mut ended = conn.prepare_cached(
            "SELECT entry, started_ms, ended_ms, reason FROM fact_history WHERE subject = ?1 AND ended_ms >= ?2",
        )?;
        for row in ended.query_map(params![subject, since_ms], span)? {
            out.push(row?);
        }
        let mut active =
            conn.prepare_cached("SELECT entry, started_ms, NULL, reason FROM fact_clock WHERE subject = ?1")?;
        for row in active.query_map(params![subject], span)? {
            out.push(row?);
        }
        out.retain(|s| entries.contains(&s.entry.as_str()));
        out.sort_by_key(|s| s.started_ms);
        Ok(out)
    }

    /// The subject of each fact of `entry` that began at `started_ms` and has ended.
    pub(crate) fn facts_started(&self, entry: &str, started_ms: i64) -> Result<Vec<String>, StoreError> {
        let conn = self.conn.lock();
        // A fact ends after it began, so the index on its end reads only the facts that ended since.
        let mut stmt = conn.prepare_cached(
            "SELECT subject FROM fact_history WHERE ended_ms >= ?2 AND entry = ?1 AND started_ms = ?2",
        )?;
        let subjects = stmt
            .query_map(params![entry, started_ms], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(subjects)
    }

    // -- series -----------------------------------------------------------------

    /// Add a counter's delta into the fine bucket covering `bucket_ms`. Deltas already: the heartbeat's cursor
    /// (`Metrics::peek_delta`) subtracts what a subscriber last committed, so two samples landing in one
    /// bucket are summed here, not replaced. In memory until [`RegistryStore::maintain`] writes it.
    pub fn record_delta(&self, metric: &str, subject_key: &str, bucket_ms: i64, delta: f64) -> Result<(), StoreError> {
        self.record_point(metric, subject_key, bucket_ms, true, delta)
    }

    /// Keep a gauge's maximum within the fine bucket covering `bucket_ms`. A gauge is a level, not an amount, so a
    /// bucket does not sum it; the maximum is what a reader watching for lag climbing (E6) needs to still see a
    /// spike that a last-value or an average would have smoothed away, and it composes without re-deriving
    /// anything: the maximum of a set of maxima is the maximum of the whole set, so a rollup can fold it forward
    /// tier by tier and never has to look back at raw samples.
    #[cfg(test)]
    pub(crate) fn record_gauge_max(
        &self,
        metric: &str,
        subject_key: &str,
        bucket_ms: i64,
        value: f64,
    ) -> Result<(), StoreError> {
        self.record_point(metric, subject_key, bucket_ms, false, value)
    }

    /// One point, through the statement its kind names. What seeds a series outside a heartbeat; a heartbeat's own
    /// points take the same path in bulk ([`RegistryStore::record_heartbeat`]).
    fn record_point(
        &self,
        metric: &str,
        subject_key: &str,
        bucket_ms: i64,
        counter: bool,
        value: f64,
    ) -> Result<(), StoreError> {
        let conn = self.conn.lock();
        write_point(
            &conn,
            &SeriesPoint {
                metric,
                subject_key: subject_key.to_string(),
                counter,
                value,
            },
            bucket_ms,
        )?;
        Ok(())
    }

    /// One heartbeat, in one transaction: each thread's latest state where it is due, and every point its samples fold
    /// into and its streams, unless its window is one already recorded. A beat sent again because its answer was lost
    /// carries a window already recorded, which is not counted twice.
    ///
    /// The latest state is due when the worker says it is stopping, on the first beat after that, and otherwise once
    /// in [`WRITE_EVERY`]: only a restarted leader reads it, until the worker's next beat.
    ///
    /// One transaction, because a half-recorded heartbeat is a claim about a window that never was. An error is the
    /// whole beat unrecorded, which the worker sends again under the same window.
    pub(crate) fn record_heartbeat(&self, beat: HeartbeatRows<'_>) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let unseen = match beat.window.seq {
            Some(seq) => claim_window(&tx, beat.worker_id, beat.window.boot_id, seq)?,
            None => true,
        };
        // Cached on the connection, not compiled per beat: the same statements run for every heartbeat this
        // leader will ever take.
        let written_ms: Option<i64> = tx
            .prepare_cached(
                "SELECT last_seen_ms FROM latest_state WHERE worker_id = ?1 AND stopped_at_ms IS NULL LIMIT 1",
            )?
            .query_row(params![beat.worker_id], |r| r.get(0))
            .optional()?;
        let fresh = written_ms.is_some_and(|at| (at..at + millis(WRITE_EVERY)).contains(&beat.now_ms));
        if beat.stopped_at_ms.is_some() || !fresh {
            tx.prepare_cached(FORGET_WORKER_ROWS)?
                .execute(params![beat.worker_id])?;
            let mut latest = tx.prepare_cached(INSERT_LATEST)?;
            for thread in beat.threads {
                latest.execute(params![
                    beat.worker_id,
                    thread.thread_id,
                    thread.report_json,
                    beat.stop_after_unreachable_secs.map(|v| v as i64),
                    beat.commit,
                    beat.smeltr_version,
                    beat.supervising_json,
                    beat.authority_expires_millis,
                    beat.stopped_at_ms,
                    beat.now_ms,
                    beat.release
                ])?;
            }
        }
        if unseen {
            for point in beat.points {
                write_point(&tx, point, beat.now_ms)?;
            }
        }
        tx.commit()?;
        let streams = beat.window.streams.filter(|_| unseen);
        self.count_senders(&mut conn, streams.as_ref(), beat.now_ms);
        if let Some(streams) = streams {
            self.hold_streams(streams);
        }
        Ok(())
    }

    /// Every point of one series at one tier, oldest first. A bucket nothing landed in has no row and so no entry
    /// here -- absence, not a zero.
    #[cfg(test)]
    pub(crate) fn points(&self, metric: &str, subject_key: &str, tier: Tier) -> Result<Vec<(i64, f64)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT p.bucket_ms, p.value FROM series s JOIN points p ON p.series_id = s.id \
             WHERE p.tier = ?1 AND s.metric = ?2 AND s.labels_json = ?3 ORDER BY p.bucket_ms",
        )?;
        let rows = stmt
            .query_map(params![tier.code(), metric, subject_key], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Every subject of `metric` at `tier` with a point at or after `since_ms`, oldest first within each subject --
    /// what E6's lag-climbing check wants: every source or destination's series at once, not one subject looked up at a
    /// time. A subject with nothing in range is missing from the result outright.
    pub fn series_since(
        &self,
        metric: &str,
        tier: Tier,
        since_ms: i64,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let mut out = Vec::new();
        self.each_series(metric, &[tier], since_ms, |subject_key, points| {
            out.push((subject_key, points));
        })?;
        Ok(out)
    }

    /// Gives `each` every subject of `metric` with a point at or after `since_ms`, one at a time, with its points at
    /// `tiers`, so only one subject's points are in memory at once. The points come in the order of `tiers`, oldest
    /// first within each. A subject's tiers are read together: [`RegistryStore::maintain`] cannot move a bucket from
    /// one to the next between them, which would count it in both. The store is unlocked between subjects, so a
    /// heartbeat does not wait for the whole read.
    pub(crate) fn each_series(
        &self,
        metric: &str,
        tiers: &[Tier],
        since_ms: i64,
        mut each: impl FnMut(String, SubjectPoints),
    ) -> Result<(), StoreError> {
        let series: Vec<(i64, String)> = {
            let conn = self.conn.lock();
            conn.prepare_cached("SELECT id, labels_json FROM series WHERE metric = ?1 ORDER BY labels_json")?
                .query_map([metric], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?
        };
        for (id, subject_key) in series {
            let mut points = SubjectPoints::new();
            {
                let conn = self.conn.lock();
                let mut read = conn.prepare_cached(
                    "SELECT bucket_ms, value FROM points WHERE series_id = ?1 AND tier = ?2 AND bucket_ms >= ?3 \
                     ORDER BY bucket_ms",
                )?;
                for tier in tiers {
                    for point in read.query_map(params![id, tier.code(), since_ms], |r| Ok((r.get(0)?, r.get(1)?)))? {
                        points.push(point?);
                    }
                }
            }
            if !points.is_empty() {
                each(subject_key, points);
            }
        }
        Ok(())
    }

    /// Every subject of `metric` with a point at or after `since_ms`, each point keyed by its start, `point_ms` wide,
    /// oldest first. A point is summed from the coarsest tier that fits in it, and from the finer tiers that still
    /// hold the window's newest buckets: a point may hold several buckets, which a counter adds and a gauge takes the
    /// highest of, as [`RegistryStore::maintain`] rolls them up. A point that began before `since_ms` is left out,
    /// since only part of it would be read.
    pub(crate) fn series_at(
        &self,
        metric: &str,
        point_ms: i64,
        since_ms: i64,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let points = Points {
            point_ms,
            offset_ms: 0,
            since_ms,
            until_ms: i64::MAX,
        };
        self.series_at_from(metric, points, |points| points)
    }

    /// [`RegistryStore::series_at`] over `points`. `points`' `offset_ms` starts a day at a reader's midnight rather
    /// than UTC's. Buckets from `until_ms` on are left out before they are added into a point, so a window ending
    /// mid-day ends its last point there too.
    fn series_at_from(
        &self,
        metric: &str,
        points: Points,
        merged: impl Fn(SubjectPoints) -> SubjectPoints,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let Points {
            point_ms,
            offset_ms,
            since_ms,
            until_ms,
        } = points;
        let mut out = Vec::new();
        let tiers = Tier::within_from(point_ms, offset_ms).and_finer();
        self.each_series(metric, tiers, since_ms, |subject_key, points| {
            let mut points: SubjectPoints = points
                .into_iter()
                .filter(|(at, _)| *at < until_ms)
                .map(|(at, value)| ((at - offset_ms).div_euclid(point_ms) * point_ms + offset_ms, value))
                .filter(|(at, _)| *at >= since_ms)
                .collect();
            if !points.is_empty() {
                points.sort_by_key(|(at, _)| *at);
                out.push((subject_key, merged(points)));
            }
        })?;
        Ok(out)
    }

    /// [`RegistryStore::points_from`] up to now, asked of the store at most once per ten-second bucket of `now_ms`
    /// for each metric and window: every open Status page polls faster than data lands, and a window over every
    /// subject is the costliest read a page makes. What lands later in the same bucket waits for the next one.
    pub(crate) fn points_this_bucket(
        &self,
        metric: &str,
        counter: bool,
        points: Points,
        now_ms: i64,
    ) -> Result<std::sync::Arc<Vec<(String, SubjectPoints)>>, StoreError> {
        let bucket_ms = Tier::TenSeconds.align(now_ms);
        let key = (
            metric.to_string(),
            counter,
            points.point_ms,
            points.offset_ms,
            points.since_ms,
        );
        {
            let mut read = self.points_read.lock();
            if read.bucket_ms != bucket_ms {
                *read = PointsRead {
                    bucket_ms,
                    ..PointsRead::default()
                };
            } else if let Some(points) = read.reads.get(&key) {
                return Ok(points.clone());
            }
        }
        let read_now = std::sync::Arc::new(self.points_from(metric, counter, points)?);
        let mut read = self.points_read.lock();
        if read.bucket_ms == bucket_ms {
            read.reads.insert(key, read_now.clone());
        }
        Ok(read_now)
    }

    /// [`RegistryStore::series_at`] for a gauge: one value per point, its highest.
    pub(crate) fn peaks_since(
        &self,
        metric: &str,
        point_ms: i64,
        since_ms: i64,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let points = Points {
            point_ms,
            offset_ms: 0,
            since_ms,
            until_ms: i64::MAX,
        };
        self.points_from(metric, false, points)
    }

    /// Every subject of `metric` with a point among `points`, its buckets added for a counter and the highest taken
    /// for a gauge.
    pub(crate) fn points_from(
        &self,
        metric: &str,
        counter: bool,
        points: Points,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let merge: fn(f64, f64) -> f64 = if counter { |sum, value| sum + value } else { f64::max };
        self.series_at_from(metric, points, |points| {
            let mut merged = SubjectPoints::new();
            for (at, value) in points {
                match merged.last_mut() {
                    Some((bucket, held)) if *bucket == at => *held = merge(*held, value),
                    _ => merged.push((at, value)),
                }
            }
            merged
        })
    }

    /// Whether `metric` is a counter, or `None` when the store holds no series of it.
    pub(crate) fn is_counter(&self, metric: &str) -> Result<Option<bool>, StoreError> {
        let conn = self.conn.lock();
        let kind: Option<String> = conn
            .query_row("SELECT kind FROM series WHERE metric = ?1 LIMIT 1", [metric], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(kind.map(|k| k == COUNTER))
    }

    /// Every metric the store holds a series of, each with every subject it has one for and whether it counts.
    pub(crate) fn metric_subjects(&self) -> Result<Vec<(String, String, bool)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT metric, labels_json, kind FROM series ORDER BY metric, labels_json")?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)? == COUNTER)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    /// Write `swings`, each over any already held for its source, width and bucket.
    pub fn record_swings(&self, swings: &[Swing]) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            let mut write = tx.prepare_cached(
                "INSERT OR REPLACE INTO swings (group_id, source, width_ms, bucket_ms, low, high) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for s in swings {
                write.execute(params![s.group, s.source, s.width_ms, s.bucket_ms, s.low, s.high])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// One source's swings at `width_ms` from `since_ms` on, oldest first.
    pub(crate) fn swings_since(
        &self,
        group: &str,
        source: &str,
        width_ms: i64,
        since_ms: i64,
    ) -> Result<Vec<Swing>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT bucket_ms, low, high FROM swings \
             WHERE group_id = ?1 AND source = ?2 AND width_ms = ?3 AND bucket_ms >= ?4 ORDER BY bucket_ms",
        )?;
        let rows = stmt
            .query_map(params![group, source, width_ms, since_ms], |r| {
                Ok(Swing {
                    group: group.to_string(),
                    source: source.to_string(),
                    width_ms,
                    bucket_ms: r.get(0)?,
                    low: r.get(1)?,
                    high: r.get(2)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// The start of the newest bucket any swing is held for.
    pub(crate) fn last_swing_ms(&self) -> Result<Option<i64>, StoreError> {
        let conn = self.conn.lock();
        Ok(conn.query_row("SELECT MAX(bucket_ms) FROM swings", [], |r| r.get(0))?)
    }

    /// Write each source's `watches` over the one held, and add `silences`. One transaction, so a quiet spell is never
    /// read twice.
    pub(crate) fn record_silences(
        &self,
        watches: &[((String, String), Watch)],
        silences: &[Silence],
    ) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            let mut watch = tx.prepare_cached(
                "INSERT OR REPLACE INTO silence_watch (group_id, source, watched_ms, read_ms, row_ms, quiet_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for ((group, source), w) in watches {
                watch.execute(params![group, source, w.watched_ms, w.read_ms, w.row_ms, w.quiet_ms])?;
            }
            let mut silence = tx.prepare_cached(
                "INSERT OR REPLACE INTO silences (group_id, source, ended_ms, length_ms) VALUES (?1, ?2, ?3, ?4)",
            )?;
            for s in silences {
                silence.execute(params![s.group, s.source, s.ended_ms, s.length_ms])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// How far each source's rows have been read for its quiet spells.
    pub(crate) fn watches(&self) -> Result<BTreeMap<(String, String), Watch>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt =
            conn.prepare_cached("SELECT group_id, source, watched_ms, read_ms, row_ms, quiet_ms FROM silence_watch")?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    (r.get(0)?, r.get(1)?),
                    Watch {
                        watched_ms: r.get(2)?,
                        read_ms: r.get(3)?,
                        row_ms: r.get(4)?,
                        quiet_ms: r.get(5)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    /// `group`'s `source`'s quiet spells that began from `since_ms` on, oldest first, as (ended, length).
    pub(crate) fn source_silences(
        &self,
        group: &str,
        source: &str,
        since_ms: i64,
    ) -> Result<Vec<(i64, i64)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT ended_ms, length_ms FROM silences WHERE group_id = ?1 AND source = ?2 AND ended_ms - length_ms >= ?3 \
             ORDER BY ended_ms",
        )?;
        let rows = stmt
            .query_map(params![group, source, since_ms], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(rows)
    }

    /// Write what heartbeats brought and has ended, roll every bucket that has aged out of its tier into the next one,
    /// then expire the last tier outright, [`SERIES_AT_ONCE`] at a time. Between two transactions the connection is
    /// free, and `rest` is given how long the last one took. A bucket is folded into the one that covers it and deleted
    /// in one transaction, so it moves exactly once no matter how many times `maintain` runs -- a later call finds
    /// nothing left to re-process until more buckets age past the (moving) cutoff.
    ///
    /// Also trims the logs table to its row cap, and drops what else is too old to be read.
    pub fn maintain(&self, now_ms: i64, rest: impl Fn(Duration)) -> Result<(), StoreError> {
        let _pass =
            tracing::trace_span!(target: "status", "a background pass", task = "trim the registry's logs and series")
                .entered();
        let cutoff = now_ms - Tier::OneHour.retention_ms();
        let last: i64 = (self.conn.lock()).query_row("SELECT coalesce(max(id), 0) FROM series", [], |r| r.get(0))?;
        for first in (0..=last).step_by(SERIES_AT_ONCE) {
            let mut conn = self.conn.lock();
            let began = Instant::now();
            let tx = conn.transaction()?;
            // The bucket still open stays in memory until it has ended.
            let open_ms = Tier::TenSeconds.align(now_ms);
            move_buckets(&tx, first, "held_points", Tier::TenSeconds, Tier::TenSeconds, open_ms)?;
            for (&tier, &next) in Tier::ALL.iter().zip(&Tier::ALL[1..]) {
                move_buckets(&tx, first, "series_points", tier, next, now_ms - tier.retention_ms())?;
            }
            // The last tier has nowhere to roll to: past its window a point is simply gone.
            delete_buckets(&tx, first, "series_points", Tier::OneHour, cutoff)?;
            tx.commit()?;
            drop(conn);
            rest(began.elapsed());
        }

        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        // Past the cap, oldest first. `AUTOINCREMENT` makes `id` monotonic even across deletes, so this cannot
        // start keeping the wrong end.
        tx.execute(
            "DELETE FROM logs WHERE id <= (SELECT MAX(id) FROM logs) - ?1",
            params![self.logs_kept],
        )?;

        // A warning older than the last tier keeps is older than any chart. One about a source or one of its senders
        // is kept a year, because two things read that year: the source's gap learns from a year of quiet spells, less
        // the spells the source warned through; and an editor marks each warning of the past year Normal or Outage
        // (`throughput`).
        let year = now_ms - YEAR_MS;
        let about_a_source: Vec<String> = super::warnings::SOURCE_SPANS
            .iter()
            .map(|(condition, _)| condition.name())
            .chain([super::warnings::Fact::SenderRowsBelow.name()])
            .map(|name| format!("'{name}'"))
            .collect();
        let about_a_source = about_a_source.join(", ");
        tx.execute(
            &format!(
                "DELETE FROM fact_history WHERE ended_ms < ?1 AND (ended_ms < ?2 OR entry NOT IN ({about_a_source}))"
            ),
            params![cutoff, year],
        )?;
        let day = super::senders::day_of(cutoff);
        for (table, at, before_ms) in [
            ("swings", "bucket_ms", now_ms - Tier::FiveMinutes.retention_ms()),
            ("silences", "ended_ms", year),
            // A source no worker has reported for a year has nothing left to learn from.
            ("silence_watch", "read_ms", year),
            // What the fleet's streams have not shown for as long as the last tier keeps: a stream that stopped, or
            // a field it stopped carrying, so a cap's room goes to what arrives now. A live step's declared fields are
            // reported on every tallied batch and so never age.
            ("stream_fields", "last_seen_ms", cutoff),
            ("stream_parsers", "last_seen_ms", cutoff),
            ("stream_keys", "last_seen_ms", cutoff),
            ("stream_unmatched", "last_seen_ms", cutoff),
            // A day row older than the longest tier is older than any range a count is read over.
            ("stream_field_days", "day_ms", day),
            ("stream_parser_days", "day_ms", day),
        ] {
            tx.execute(&format!("DELETE FROM {table} WHERE {at} < ?1"), [before_ms])?;
        }
        // A series whose last point just expired: a subject no longer reported, which would otherwise keep its
        // row for good as workers and subjects come and go.
        tx.execute(
            "DELETE FROM series WHERE NOT EXISTS (SELECT 1 FROM points WHERE series_id = series.id)",
            [],
        )?;

        tx.commit()?;
        for held in self.streams.lock().drain(..) {
            if let Err(e) = record_streams_of(&mut conn, &held) {
                tracing::warn!(
                    name: "streams_not_recorded", target: "status",
                    group = %held.group_id,
                    error = %e,
                    "what a group's workers saw of their streams since the last write could not be recorded, so it is \
                     missing from the group's counts"
                );
            }
        }
        // Best-effort: reclaiming the pages `DELETE` freed is bookkeeping, not correctness, and must not fail the write
        // over it. At most 2,000 pages, 8 MB, in each pass: every page moved goes through the write-ahead log, which
        // keeps the size it grew to, so giving back a large file at once could fill the disk. Read to its last row:
        // SQLite frees one page for each row, and `execute_batch` stops after the first row.
        let _ = conn.pragma(None, "incremental_vacuum", 2_000, |_| Ok(()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Step 20 forgets the senders counted under an object's directories, and no other field's.
    #[test]
    fn a_store_at_step_19_forgets_the_senders_named_by_an_objects_directories() {
        let path = temp_path("step-19");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..19]).unwrap();
            conn.execute_batch(
                "INSERT INTO sender_fields (group_id, source, field, day_ms, counted, over) VALUES
                     ('g', 's', '__source.key', 0, x'01', 0),
                     ('g', 's', 'host', 0, x'01', 0);
                 INSERT INTO sender_values (group_id, source, field, value, day_ms, sent) VALUES
                     ('g', 's', '__source.key', 'landing/AWSLogs/', 0, x'01'),
                     ('g', 's', 'host', 'fw-01', 0, x'01');",
            )
            .unwrap();
        }
        let store = RegistryStore::open(&path).unwrap();
        let fields: Vec<String> = store
            .sender_fields_since(0)
            .unwrap()
            .into_keys()
            .map(|key| key.2)
            .collect();
        assert_eq!(fields, ["host"]);
        let mut values = Vec::new();
        store
            .each_sender_value(0, |_, value, _| values.push(value.to_string()))
            .unwrap();
        assert_eq!(values, ["fw-01"]);
        drop(store);
        cleanup(&path);
    }

    /// Step 19 keeps an issue's facts under its condition's name, with their starts, ends and reasons. Where the
    /// issue's own name already held a fact for the subject, the one under the old name stays.
    #[test]
    fn a_store_at_step_18_keeps_its_facts_under_their_conditions_names() {
        let path = temp_path("step-18");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..18]).unwrap();
            conn.execute_batch(
                "INSERT INTO fact_clock (entry, subject, started_ms, reason) VALUES
                     ('source_rows_below', 's', 1000, 'why'),
                     ('group_not_deployed', 'w1', 2000, NULL),
                     ('groupNotDeployed', 'w1', 5000, NULL),
                     ('sender_rows_below', 'x', 3000, NULL);
                 INSERT INTO fact_history (entry, subject, started_ms, ended_ms, reason) VALUES
                     ('destination_refusing', 'd', 100, 200, NULL),
                     ('deploy_breaks_schemas', 't', 300, 400, NULL),
                     ('deployBreaksSchemas', 't', 300, 450, NULL);",
            )
            .unwrap();
        }
        let store = RegistryStore::open(&path).unwrap();
        let mut clock = store.load_fact_clock().unwrap();
        clock.sort();
        assert_eq!(
            clock,
            [
                ("groupNotDeployed".to_string(), "w1".to_string(), 2000),
                ("sender_rows_below".to_string(), "x".to_string(), 3000),
                ("sourceRowsBelow".to_string(), "s".to_string(), 1000),
            ]
        );
        let spans = store.fact_spans(&["sourceRowsBelow"], "s", 0).unwrap();
        assert_eq!(spans[0].reason.as_deref(), Some("why"));
        let ended = |entry: &str, subject: &str| {
            let spans = store.fact_spans(&[entry], subject, 0).unwrap();
            spans.iter().map(|s| (s.started_ms, s.ended_ms)).collect::<Vec<_>>()
        };
        assert_eq!(ended("destinationRefusing", "d"), [(100, Some(200))]);
        assert_eq!(ended("deployBreaksSchemas", "t"), [(300, Some(400))]);
        assert!(!super::super::steps::is_additive(STEPS[18]), "a rename is breaking");
        drop(store);
        cleanup(&path);
    }

    /// A second read in the same ten-second bucket is the first one's answer; the next bucket reads the store again.
    #[test]
    fn points_are_read_once_per_bucket() {
        let store = memory_store();
        let (point, now) = (Tier::TenSeconds.bucket_ms(), 1_000_000_000_000);
        store.record_delta("m", "s", now, 1.0).unwrap();
        let sum = |now_ms| -> f64 {
            let points = Points {
                point_ms: point,
                offset_ms: 0,
                since_ms: 0,
                until_ms: i64::MAX,
            };
            let read = store.points_this_bucket("m", true, points, now_ms).unwrap();
            read.iter().flat_map(|(_, points)| points.iter().map(|(_, v)| v)).sum()
        };
        assert_eq!(sum(now), 1.0);
        store.record_delta("m", "s", now, 2.0).unwrap();
        assert_eq!(sum(now + 1), 1.0, "the same bucket");
        assert_eq!(sum(now + point), 3.0, "the next bucket");
    }

    pub(super) fn memory_store() -> RegistryStore {
        RegistryStore::open(Path::new(":memory:")).unwrap()
    }

    pub(super) fn temp_path(label: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("smeltr-series-test-{label}-{}-{n}.db", std::process::id()));
        cleanup(&path);
        path
    }

    pub(super) fn cleanup(path: &Path) {
        let _ = std::fs::remove_file(path);
        for suffix in ["-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            let _ = std::fs::remove_file(std::path::PathBuf::from(p));
        }
    }

    /// What lets a heartbeat's mirror cost one commit rather than one disk sync per sample -- and only in that
    /// pairing: NORMAL is safe from a process crash because the journal is WAL. Asserted against a file, since
    /// an in-memory database has no journal to be in and no disk to sync. Incremental vacuum holds only when it
    /// is asked for before the first write to the file, so the order of the pragmas is asserted with them.
    #[test]
    fn the_connection_opens_at_wal_synchronous_normal_and_incremental_vacuum() {
        let path = std::env::temp_dir().join(format!("smeltr-series-pragmas-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        {
            let store = RegistryStore::open(&path).unwrap();
            let conn = store.conn.lock();
            let journal: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
            let level: i64 = conn.pragma_query_value(None, "synchronous", |r| r.get(0)).unwrap();
            let vacuum: i64 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0)).unwrap();
            assert_eq!(journal, "wal");
            assert_eq!(level, 1, "1 is NORMAL; the default, 2, is FULL");
            assert_eq!(
                vacuum, 2,
                "2 is INCREMENTAL; 0 is NONE, what a file fixed before the pragma keeps"
            );
        }
        for suffix in ["", "-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            let _ = std::fs::remove_file(std::path::PathBuf::from(p));
        }
    }

    /// A panic under the lock is one bug, not a leader that has stopped answering. This test panics on purpose, so
    /// the "thread panicked" line it prints is the test working.
    #[test]
    fn a_poisoned_connection_still_serves_reads_and_writes() {
        let store = memory_store();
        store
            .record_delta("smeltr_rows_polled_total", "k", 10_000, 5.0)
            .unwrap();

        std::thread::scope(|s| {
            let panicked = s.spawn(|| {
                let _held = store.conn.lock();
                panic!("a bug under the lock");
            });
            assert!(panicked.join().is_err());
        });

        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(10_000, 5.0)],
            "the read a chart or a warning makes"
        );
        store
            .record_delta("smeltr_rows_polled_total", "k", 10_000, 3.0)
            .unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(10_000, 8.0)],
            "and the write a heartbeat makes"
        );
    }

    /// One call, one transaction, every row: both threads' latest state and both subjects' points.
    #[test]
    fn one_heartbeat_writes_every_thread_and_every_point_it_carried() {
        let store = memory_store();
        let threads = [
            LatestRow {
                thread_id: "reader-0",
                report_json: r#"{"a":1}"#.to_string(),
            },
            LatestRow {
                thread_id: "egress-1",
                report_json: r#"{"a":2}"#.to_string(),
            },
        ];
        let points = [
            SeriesPoint {
                metric: "smeltr_rows_polled_total",
                subject_key: "src".to_string(),
                counter: true,
                value: 5.0,
            },
            SeriesPoint {
                metric: "smeltr_source_lag",
                subject_key: "src".to_string(),
                counter: false,
                value: 12.0,
            },
        ];
        let beat = HeartbeatRows {
            worker_id: "w1",
            threads: &threads,
            points: &points,
            window: Window::default(),
            stop_after_unreachable_secs: Some(300),
            commit: Some("c0ffee"),
            smeltr_version: "2026.9.20+main.c0ffee",
            release: Some("1.0.0"),
            supervising_json: Some("{\"phase\":\"running\"}".to_string()),
            authority_expires_millis: Some(99_000),
            stopped_at_ms: None,
            now_ms: 10_000,
        };
        store.record_heartbeat(beat).unwrap();

        let mut latest = store.load_latest_state().unwrap();
        latest.sort_by(|a, b| a.thread_id.cmp(&b.thread_id));
        assert_eq!(latest.len(), 2);
        assert_eq!(latest[0].thread_id, "egress-1");
        assert_eq!(latest[1].report_json, r#"{"a":1}"#);
        assert_eq!(latest[1].commit.as_deref(), Some("c0ffee"));
        assert_eq!(latest[1].smeltr_version, "2026.9.20+main.c0ffee");
        assert_eq!(latest[1].release.as_deref(), Some("1.0.0"));
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "src", Tier::TenSeconds)
                .unwrap(),
            vec![(10_000, 5.0)]
        );
        assert_eq!(
            store.points("smeltr_source_lag", "src", Tier::TenSeconds).unwrap(),
            vec![(10_000, 12.0)]
        );
    }

    /// The batch path folds into an open bucket the way a single point does -- six or seven heartbeats land in each
    /// ten-second bucket, and a counter sums while a gauge keeps its maximum.
    #[test]
    fn heartbeats_landing_in_one_bucket_sum_their_counters_and_max_their_gauges() {
        let store = memory_store();
        let beat = |counter: f64, gauge: f64, now_ms: i64| {
            let points = [
                SeriesPoint {
                    metric: "smeltr_rows_polled_total",
                    subject_key: "src".to_string(),
                    counter: true,
                    value: counter,
                },
                SeriesPoint {
                    metric: "smeltr_source_lag",
                    subject_key: "src".to_string(),
                    counter: false,
                    value: gauge,
                },
            ];
            store
                .record_heartbeat(HeartbeatRows {
                    worker_id: "w1",
                    threads: &[],
                    points: &points,
                    window: Window::default(),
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
        beat(5.0, 12.0, 10_000);
        beat(3.0, 7.0, 11_500);

        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "src", Tier::TenSeconds)
                .unwrap(),
            vec![(10_000, 8.0)],
            "counters sum"
        );
        assert_eq!(
            store.points("smeltr_source_lag", "src", Tier::TenSeconds).unwrap(),
            vec![(10_000, 12.0)],
            "a gauge keeps the spike, not the last word"
        );
    }

    #[test]
    fn a_delta_counter_sums_within_one_bucket() {
        let store = memory_store();
        store
            .record_delta("smeltr_rows_polled_total", "k", 10_000, 5.0)
            .unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "k", 10_000, 3.0)
            .unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(10_000, 8.0)]
        );
    }

    #[test]
    fn a_delta_lands_in_the_bucket_its_timestamp_aligns_to() {
        let store = memory_store();
        store
            .record_delta("smeltr_rows_polled_total", "k", 14_999, 5.0)
            .unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(10_000, 5.0)]
        );
    }

    #[test]
    fn a_gauge_keeps_the_max_within_one_bucket_not_the_sum() {
        let store = memory_store();
        store.record_gauge_max("smeltr_source_lag", "k", 10_000, 5.0).unwrap();
        store.record_gauge_max("smeltr_source_lag", "k", 10_000, 2.0).unwrap();
        assert_eq!(
            store.points("smeltr_source_lag", "k", Tier::TenSeconds).unwrap(),
            vec![(10_000, 5.0)]
        );
    }

    #[test]
    fn a_bucket_nothing_landed_in_is_absent_not_zero() {
        let store = memory_store();
        store.record_delta("smeltr_rows_polled_total", "k", 0, 5.0).unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "k", 20_000, 7.0)
            .unwrap();
        // 10_000, the bucket between them, never got a sample.
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(0, 5.0), (20_000, 7.0)],
            "no zero-valued row for the skipped bucket"
        );
    }

    #[test]
    fn distinct_subjects_of_the_same_metric_are_separate_series() {
        let store = memory_store();
        store
            .record_delta("smeltr_rows_polled_total", "source-a", 0, 5.0)
            .unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "source-b", 0, 9.0)
            .unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "source-a", Tier::TenSeconds)
                .unwrap(),
            vec![(0, 5.0)]
        );
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "source-b", Tier::TenSeconds)
                .unwrap(),
            vec![(0, 9.0)]
        );
    }

    #[test]
    fn a_chart_draws_no_more_than_its_points_and_each_point_from_a_tier_that_holds_its_window() {
        let minutes = |m: u64| Duration::from_secs(60 * m);
        let points = [10, 60, 6 * 60, 24 * 60, 7 * 24 * 60, 30 * 24 * 60].map(|m| chart_point_ms(minutes(m)) / 1000);
        assert_eq!(points, [10, 10, 60, 5 * 60, 60 * 60, 6 * 60 * 60]);
        for m in [1, 60, 61, 6 * 60 + 1, 30 * 60 + 1, 15 * 24 * 60 + 1, 30 * 24 * 60] {
            let window = minutes(m);
            let point = chart_point_ms(window);
            assert!(millis(window) <= CHART_POINTS * point, "{m} minutes");
            assert!(
                Tier::within_from(point, 0).retention_ms() >= millis(window),
                "{m} minutes"
            );
        }
    }

    #[test]
    fn series_since_groups_every_subjects_points_ordered_oldest_first() {
        let store = memory_store();
        store
            .record_delta("smeltr_rows_polled_total", "a", 10_000, 2.0)
            .unwrap();
        store.record_delta("smeltr_rows_polled_total", "a", 0, 1.0).unwrap();
        store.record_delta("smeltr_rows_polled_total", "b", 0, 9.0).unwrap();

        let series = store
            .series_since("smeltr_rows_polled_total", Tier::TenSeconds, 0)
            .unwrap();
        assert_eq!(
            series,
            vec![
                ("a".to_string(), vec![(0, 1.0), (10_000, 2.0)]),
                ("b".to_string(), vec![(0, 9.0)]),
            ]
        );
    }

    #[test]
    fn series_since_omits_a_subject_with_nothing_at_or_after_the_cutoff() {
        let store = memory_store();
        store.record_delta("smeltr_rows_polled_total", "a", 0, 1.0).unwrap();
        let series = store
            .series_since("smeltr_rows_polled_total", Tier::TenSeconds, 10_000)
            .unwrap();
        assert!(
            series.is_empty(),
            "the only point is before the cutoff -- absent, not an empty series"
        );
    }

    #[test]
    fn series_since_drops_only_the_points_before_the_cutoff_not_the_whole_subject() {
        let store = memory_store();
        store.record_delta("smeltr_rows_polled_total", "a", 0, 1.0).unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "a", 20_000, 2.0)
            .unwrap();
        let series = store
            .series_since("smeltr_rows_polled_total", Tier::TenSeconds, 10_000)
            .unwrap();
        assert_eq!(series, vec![("a".to_string(), vec![(20_000, 2.0)])]);
    }

    /// A swing is kept as long as the five-minute bucket it swung in, and written again replaces the one held.
    #[test]
    fn a_swing_is_kept_as_long_as_its_bucket() {
        let store = memory_store();
        let kept = Tier::FiveMinutes.retention_ms();
        let swing = |bucket_ms: i64, high: f64| Swing {
            group: "g".into(),
            source: "s".into(),
            width_ms: 10_000,
            bucket_ms,
            low: 1.0,
            high,
        };
        let now = 10 * kept;
        store
            .record_swings(&[
                swing(now - kept - 300_000, 2.0),
                swing(now - kept, 2.0),
                swing(now - kept, 3.0),
            ])
            .unwrap();
        store.maintain(now, |_| ()).unwrap();
        assert_eq!(
            store.swings_since("g", "s", 10_000, 0).unwrap(),
            vec![swing(now - kept, 3.0)]
        );
        assert_eq!(store.last_swing_ms().unwrap(), Some(now - kept));
        assert_eq!(store.swings_since("g", "s", 60_000, 0).unwrap(), vec![]);
    }

    #[test]
    fn maintain_leaves_a_fine_bucket_within_its_window_untouched() {
        let store = memory_store();
        let now = 100_000i64;
        store
            .record_delta("smeltr_rows_polled_total", "k", now - 5_000, 5.0)
            .unwrap();
        store.maintain(now, |_| ()).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(Tier::TenSeconds.align(now - 5_000), 5.0)],
            "well within the 60-minute window, so it stays in the fine tier"
        );
    }

    /// The pages of points that expired go back to the disk.
    #[test]
    fn maintain_gives_back_the_pages_it_frees() {
        let store = memory_store();
        for bucket in 0..2_000 {
            store.record_delta("rows", "k", bucket * 10_000, 1.0).unwrap();
        }
        store.maintain(2_000 * 10_000, |_| ()).unwrap();
        let pragma = |name| -> i64 { store.conn.lock().pragma_query_value(None, name, |r| r.get(0)).unwrap() };
        let full = pragma("page_count");
        store.maintain(2 * Tier::OneHour.retention_ms(), |_| ()).unwrap();
        assert_eq!(on_disk(&store), 0);
        assert_eq!(pragma("freelist_count"), 0);
        assert!(pragma("page_count") < full - 1, "{} of {full}", pragma("page_count"));
    }

    /// How many points are on disk.
    fn on_disk(store: &RegistryStore) -> i64 {
        let conn = store.conn.lock();
        conn.query_row("SELECT COUNT(*) FROM series_points", [], |r| r.get(0))
            .unwrap()
    }

    /// A sample is read back at once, and written once its bucket has ended. One that comes later for a bucket already
    /// written joins it there.
    #[test]
    fn a_bucket_is_written_once_it_has_ended_and_reads_the_same_before_and_after() {
        let store = memory_store();
        let read = |metric: &str| store.points(metric, "k", Tier::TenSeconds).unwrap();
        for at in [1_000, 2_500, 11_000] {
            store.record_delta("rows", "k", at, 5.0).unwrap();
            store.record_gauge_max("lag", "k", at, at as f64).unwrap();
        }
        let (rows, lag) = (vec![(0, 10.0), (10_000, 5.0)], vec![(0, 2_500.0), (10_000, 11_000.0)]);
        assert_eq!((read("rows"), read("lag")), (rows.clone(), lag.clone()));
        assert_eq!(on_disk(&store), 0, "nothing is written as it comes");

        store.maintain(12_000, |_| ()).unwrap();
        assert_eq!(on_disk(&store), 2, "the bucket that ended, and not the open one");
        assert_eq!((read("rows"), read("lag")), (rows, lag));

        store.record_delta("rows", "k", 9_000, 1.0).unwrap();
        store.record_gauge_max("lag", "k", 9_000, 9.0).unwrap();
        store.maintain(20_000, |_| ()).unwrap();
        assert_eq!(on_disk(&store), 4);
        assert_eq!(read("rows"), [(0, 11.0), (10_000, 5.0)]);
        assert_eq!(read("lag"), [(0, 2_500.0), (10_000, 11_000.0)]);
    }

    /// A heartbeat that is not recorded leaves none of its points in memory, so its window sent again counts once.
    #[test]
    fn held_points_roll_back_with_their_heartbeat() {
        let store = memory_store();
        let point = SeriesPoint {
            metric: "rows",
            subject_key: "k".to_string(),
            counter: true,
            value: 5.0,
        };
        {
            let mut conn = store.conn.lock();
            let tx = conn.transaction().unwrap();
            write_point(&tx, &point, 1_000).unwrap();
        }
        assert!(store.points("rows", "k", Tier::TenSeconds).unwrap().is_empty());
    }

    /// Between two transactions a heartbeat gets its turn, and together the transactions write every series.
    #[test]
    fn a_heartbeat_gets_its_turn_between_two_transactions() {
        let store = memory_store();
        let subject = |n: usize| format!("s{n}");
        for n in 0..=2 * SERIES_AT_ONCE {
            store.record_delta("rows", &subject(n), 0, 5.0).unwrap();
            store.record_delta("rows", &subject(n), 10_000, 7.0).unwrap();
        }
        let turns = std::cell::Cell::new(0);
        store
            .maintain(20_000, |_| {
                turns.set(turns.get() + 1);
                store.record_delta("beats", "k", 20_000, 1.0).unwrap();
            })
            .unwrap();
        assert_eq!(turns.get(), 3);
        assert_eq!(on_disk(&store), 2 * (2 * SERIES_AT_ONCE as i64 + 1));

        store
            .maintain(Tier::TenSeconds.retention_ms() + 30_000, |_| ())
            .unwrap();
        for n in [0, SERIES_AT_ONCE - 1, SERIES_AT_ONCE, 2 * SERIES_AT_ONCE] {
            assert_eq!(store.points("rows", &subject(n), Tier::TenSeconds).unwrap(), vec![]);
            assert_eq!(
                store.points("rows", &subject(n), Tier::OneMinute).unwrap(),
                vec![(0, 12.0)]
            );
        }
        assert_eq!(store.points("beats", "k", Tier::OneMinute).unwrap(), vec![(0, 3.0)]);
    }

    /// A write that fails part way keeps what it had written, and the next one writes the rest, so every series is
    /// written once.
    #[test]
    fn the_next_write_finishes_one_that_failed_part_way() {
        let store = memory_store();
        let series = 2 * SERIES_AT_ONCE;
        for n in 0..series {
            store.record_delta("rows", &format!("s{n}"), 0, 5.0).unwrap();
        }
        let sql = |sql: &str| store.conn.lock().execute_batch(sql).unwrap();
        sql(&format!(
            "CREATE TEMP TRIGGER refuse BEFORE INSERT ON series_points WHEN NEW.series_id > {SERIES_AT_ONCE}
             BEGIN SELECT RAISE(ABORT, 'refused'); END"
        ));
        store.maintain(10_000, |_| ()).unwrap_err();
        assert_eq!(on_disk(&store), SERIES_AT_ONCE as i64 - 1);

        sql("DROP TRIGGER refuse");
        store.maintain(10_000, |_| ()).unwrap();
        assert_eq!(on_disk(&store), series as i64);
        for n in 0..series {
            assert_eq!(
                store.points("rows", &format!("s{n}"), Tier::TenSeconds).unwrap(),
                vec![(0, 5.0)]
            );
        }
    }

    #[test]
    fn a_rollup_sums_counters_into_the_coarse_tier_without_double_counting() {
        let store = memory_store();
        let coarse_bucket = Tier::OneMinute.align(1_000_000);
        store
            .record_delta("smeltr_rows_polled_total", "k", coarse_bucket, 5.0)
            .unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "k", coarse_bucket + 10_000, 7.0)
            .unwrap();

        store.maintain(5_000_000, |_| ()).unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::TenSeconds)
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::OneMinute).unwrap(),
            vec![(coarse_bucket, 12.0)]
        );

        // Nothing left in the fine tier to roll a second time.
        store.maintain(5_000_000, |_| ()).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::OneMinute).unwrap(),
            vec![(coarse_bucket, 12.0)],
            "a repeat rollup must not add the same points again"
        );
    }

    #[test]
    fn a_rollup_keeps_the_gauge_maximum_not_the_sum() {
        let store = memory_store();
        let coarse_bucket = Tier::OneMinute.align(1_000_000);
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket, 3.0)
            .unwrap();
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket + 10_000, 9.0)
            .unwrap();
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket + 20_000, 4.0)
            .unwrap();

        store.maintain(5_000_000, |_| ()).unwrap();
        assert_eq!(
            store.points("smeltr_source_lag", "k", Tier::OneMinute).unwrap(),
            vec![(coarse_bucket, 9.0)]
        );
    }

    /// `maintain` runs while subjects are read, and never between one subject's tiers: each subject is given once, with
    /// each of its rows in one tier.
    #[test]
    fn each_series_counts_every_row_once_while_maintain_moves_its_buckets() {
        const SUBJECTS: i64 = 20;
        const BUCKETS: i64 = 200;
        const READERS: usize = 3;
        let store = memory_store();
        let ten = Tier::TenSeconds.bucket_ms();
        for subject in 0..SUBJECTS {
            for bucket in 0..BUCKETS {
                store
                    .record_delta("smeltr_rows_polled_total", &format!("k{subject:02}"), bucket * ten, 1.0)
                    .unwrap();
            }
        }
        let expected: Vec<(String, f64)> = (0..SUBJECTS).map(|s| (format!("k{s:02}"), BUCKETS as f64)).collect();
        let read = || {
            let mut out = Vec::new();
            store
                .each_series(
                    "smeltr_rows_polled_total",
                    Tier::FiveMinutes.and_finer(),
                    0,
                    |key, points| {
                        out.push((key, points.iter().map(|(_, rows)| rows).sum::<f64>()));
                    },
                )
                .unwrap();
            out
        };
        // Each step starts the reads and the move of one bucket together, so the move lands amid the reads.
        let step = std::sync::Barrier::new(READERS + 1);
        std::thread::scope(|scope| {
            for _ in 0..READERS {
                scope.spawn(|| {
                    let wrong = (0..BUCKETS).filter(|_| {
                        step.wait();
                        read() != expected
                    });
                    assert_eq!(wrong.count(), 0, "reads that counted a row twice, or not at all");
                });
            }
            for bucket in 1..=BUCKETS {
                step.wait();
                store
                    .maintain(Tier::TenSeconds.retention_ms() + bucket * ten, |_| ())
                    .unwrap();
            }
        });
        assert_eq!(read(), expected);
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k00", Tier::TenSeconds)
                .unwrap(),
            vec![],
            "every bucket moved while it was read"
        );
    }

    /// The store is unlocked while a subject is handled, so a heartbeat does not wait for the rest of the read.
    #[test]
    fn each_series_leaves_the_store_unlocked_between_subjects() {
        let store = memory_store();
        for key in ["a", "b"] {
            store.record_delta("smeltr_rows_polled_total", key, 0, 1.0).unwrap();
        }
        let mut given = Vec::new();
        store
            .each_series("smeltr_rows_polled_total", &[Tier::TenSeconds], 0, |key, points| {
                store.record_delta("smeltr_rows_polled_total", "b", 0, 2.0).unwrap();
                given.push((key, points));
            })
            .unwrap();
        assert_eq!(
            given,
            vec![("a".to_string(), vec![(0, 1.0)]), ("b".to_string(), vec![(0, 3.0)])]
        );
    }

    /// A window read at a coarse width is the same peaks whether `maintain` has moved its buckets up yet or not.
    #[test]
    fn peaks_since_reads_a_gauge_at_a_coarse_width_across_the_tiers_it_still_lies_in() {
        let store = memory_store();
        let old = Tier::FiveMinutes.align(1_000_000);
        let new = old + Tier::FiveMinutes.bucket_ms();
        for (at, lag) in [(old, 3.0), (old + 10_000, 9.0), (new, 5.0), (new + 70_000, 2.0)] {
            store.record_gauge_max("smeltr_source_lag", "k", at, lag).unwrap();
        }
        let before = store
            .peaks_since("smeltr_source_lag", Tier::FiveMinutes.bucket_ms(), old)
            .unwrap();
        assert_eq!(before, vec![("k".to_string(), vec![(old, 9.0), (new, 5.0)])]);

        store.maintain(5_000_000, |_| ()).unwrap();
        assert!(
            store
                .points("smeltr_source_lag", "k", Tier::TenSeconds)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .peaks_since("smeltr_source_lag", Tier::FiveMinutes.bucket_ms(), old)
                .unwrap(),
            before
        );
    }

    /// One point, driven through every tier by advancing `now_ms` past each retention window in turn -- proof the
    /// whole pipeline (fine -> minute -> five minutes -> hour -> gone) holds one value the entire way, and that the
    /// last tier really does expire rather than roll up again.
    #[test]
    fn a_point_rolls_all_the_way_to_the_hour_tier_and_then_truly_expires() {
        let store = memory_store();
        store.record_delta("smeltr_rows_polled_total", "k", 0, 42.0).unwrap();

        store.maintain(Tier::TenSeconds.retention_ms() + 1, |_| ()).unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::TenSeconds)
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::OneMinute).unwrap(),
            vec![(0, 42.0)]
        );

        store
            .maintain(
                Tier::OneMinute.retention_ms() + Tier::TenSeconds.retention_ms() + 1,
                |_| (),
            )
            .unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::OneMinute)
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::FiveMinutes)
                .unwrap(),
            vec![(0, 42.0)]
        );

        store.maintain(Tier::FiveMinutes.retention_ms() + 1, |_| ()).unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::FiveMinutes)
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::OneHour).unwrap(),
            vec![(0, 42.0)]
        );

        let far_future = Tier::OneHour.retention_ms() + 1;
        store.maintain(far_future, |_| ()).unwrap();
        assert_eq!(
            store
                .points("smeltr_rows_polled_total", "k", Tier::OneHour)
                .unwrap()
                .len(),
            0,
            "past 30 days there is nowhere left to roll to"
        );
        let series: i64 = store
            .conn
            .lock()
            .query_row("SELECT COUNT(*) FROM series", [], |r| r.get(0))
            .unwrap();
        assert_eq!(series, 0, "a series with no point left is gone too");
    }

    /// One thread's state, written by the heartbeat it arrived on.
    fn record_latest(
        store: &RegistryStore,
        thread_id: &str,
        report_json: &str,
        stop_after_unreachable_secs: Option<u64>,
        commit: Option<&str>,
        authority_expires_millis: Option<i64>,
        now_ms: i64,
    ) {
        store
            .record_heartbeat(HeartbeatRows {
                worker_id: "w1",
                threads: &[LatestRow {
                    thread_id,
                    report_json: report_json.to_string(),
                }],
                points: &[],
                window: Window::default(),
                stop_after_unreachable_secs,
                commit,
                smeltr_version: "",
                release: None,
                supervising_json: None,
                authority_expires_millis,
                stopped_at_ms: None,
                now_ms,
            })
            .unwrap();
    }

    #[test]
    fn latest_state_round_trips_through_record_and_load() {
        let store = memory_store();
        record_latest(
            &store,
            "reader-0",
            "{\"threadId\":\"reader-0\"}",
            Some(300),
            Some("c0ffee"),
            Some(99_000),
            12_345,
        );
        assert_eq!(
            store.load_latest_state().unwrap(),
            vec![LatestState {
                worker_id: "w1".to_string(),
                thread_id: "reader-0".to_string(),
                report_json: "{\"threadId\":\"reader-0\"}".to_string(),
                stop_after_unreachable_secs: Some(300),
                commit: Some("c0ffee".to_string()),
                smeltr_version: String::new(),
                release: None,
                supervising_json: None,
                authority_expires_millis: Some(99_000),
                stopped_at_ms: None,
                last_seen_ms: 12_345,
            }]
        );
    }

    /// A leader up to 1.5.0 kept the rows of threads that a worker no longer ran, and a worker silent since before the
    /// upgrade sends no heartbeat to replace them.
    #[test]
    fn a_removed_threads_row_from_an_older_leader_is_not_loaded() {
        let store = memory_store();
        record_latest(&store, "reader-0", "last", None, None, None, 2);
        store
            .conn
            .lock()
            .execute(
                "INSERT INTO latest_state (worker_id, thread_id, report_json, last_seen_ms)
                 VALUES ('w1', 'reader-1', 'removed', 1), ('w2', 'reader-1', 'other', 1)",
                [],
            )
            .unwrap();
        let mut loaded: Vec<String> = store
            .load_latest_state()
            .unwrap()
            .into_iter()
            .map(|row| row.report_json)
            .collect();
        loaded.sort();
        assert_eq!(loaded, ["last", "other"]);
    }

    /// A worker's state is written once a minute, and at once when it says it is stopping and when it is back.
    #[test]
    fn the_latest_state_is_written_when_it_is_due() {
        let store = memory_store();
        let beat = |said: &str, stopped_at_ms, now_ms| {
            store
                .record_heartbeat(HeartbeatRows {
                    worker_id: "w1",
                    threads: &[LatestRow {
                        thread_id: "t0",
                        report_json: said.to_string(),
                    }],
                    points: &[],
                    window: Window::default(),
                    stop_after_unreachable_secs: None,
                    commit: None,
                    smeltr_version: "",
                    release: None,
                    supervising_json: None,
                    authority_expires_millis: None,
                    stopped_at_ms,
                    now_ms,
                })
                .unwrap();
            store.load_latest_state().unwrap().remove(0).report_json
        };
        assert_eq!(beat("first", None, 100_000), "first");
        assert_eq!(beat("soon", None, 159_999), "first");
        assert_eq!(beat("a minute on", None, 160_000), "a minute on");
        assert_eq!(beat("stopping", Some(161_000), 161_000), "stopping");
        assert_eq!(beat("back", None, 162_000), "back");
        assert_eq!(beat("clock set back", None, 90_000), "clock set back");
    }

    #[test]
    fn recording_latest_state_again_for_the_same_thread_replaces_it() {
        let store = memory_store();
        record_latest(&store, "reader-0", "old", Some(60), Some("c0ffee"), Some(99_000), 1);
        record_latest(&store, "reader-0", "new", None, None, None, 60_001);
        let rows = store.load_latest_state().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].report_json, "new");
        assert_eq!(rows[0].stop_after_unreachable_secs, None);
        assert_eq!(rows[0].commit, None, "every column of the row, not only the report");
        assert_eq!(rows[0].last_seen_ms, 60_001);
    }

    #[test]
    fn fact_clock_sync_inserts_new_and_removes_gone_facts() {
        let store = memory_store();
        store
            .sync_fact_clock(&[], &[("sourceBlocked".to_string(), "7".to_string())], 1_000)
            .unwrap();
        assert_eq!(
            store.load_fact_clock().unwrap(),
            vec![("sourceBlocked".to_string(), "7".to_string(), 1_000)]
        );

        store
            .sync_fact_clock(&[("sourceBlocked".to_string(), "7".to_string())], &[], 2_000)
            .unwrap();
        assert!(store.load_fact_clock().unwrap().is_empty());
    }

    #[test]
    fn a_fact_that_ends_is_kept_with_its_span_until_the_last_tier_forgets_it() {
        let store = memory_store();
        let fact = || vec![("destinationRefusing".to_string(), "7".to_string())];
        store.sync_fact_clock(&[], &fact(), 1_000).unwrap();
        store.sync_fact_clock(&fact(), &[], 2_000).unwrap();
        store.sync_fact_clock(&[], &fact(), 3_000).unwrap();

        let span = |started_ms, ended_ms| FactSpan {
            entry: "destinationRefusing".to_string(),
            started_ms,
            ended_ms,
            reason: None,
        };
        assert_eq!(
            store.fact_spans(&["destinationRefusing"], "7", 0).unwrap(),
            vec![span(1_000, Some(2_000)), span(3_000, None)],
            "the ended span and the active one, oldest first"
        );
        assert_eq!(
            store.fact_spans(&["destinationRefusing"], "7", 2_500).unwrap().len(),
            1,
            "one that ended before"
        );
        assert!(
            store
                .fact_spans(&["destinationUnreachable"], "7", 0)
                .unwrap()
                .is_empty(),
            "another entry"
        );
        store
            .maintain(2_000 + Tier::OneHour.retention_ms() + 1, |_| ())
            .unwrap();
        assert_eq!(
            store.fact_spans(&["destinationRefusing"], "7", 0).unwrap(),
            vec![span(3_000, None)],
            "past the last tier, an ended span is gone; an active one stays"
        );
    }

    /// A fact keeps the first reason given while it holds, and takes it into its history when it ends.
    #[test]
    fn a_fact_keeps_the_reason_it_began_for() {
        let store = memory_store();
        let fact = || vec![("sourceRowsBelow".to_string(), "7".to_string())];
        let reason = |r: &str| [("sourceRowsBelow".to_string(), "7".to_string(), r.to_string())];
        store.keep_reasons(&reason("before")).unwrap();
        store.sync_fact_clock(&[], &fact(), 1_000).unwrap();
        store.keep_reasons(&reason("first")).unwrap();
        store.keep_reasons(&reason("second")).unwrap();
        let reasons = |store: &RegistryStore| -> Vec<Option<String>> {
            let spans = store.fact_spans(&["sourceRowsBelow"], "7", 0).unwrap();
            spans.into_iter().map(|s| s.reason).collect()
        };
        assert_eq!(
            reasons(&store),
            [Some("first".to_string())],
            "kept once, while it holds"
        );
        store.sync_fact_clock(&fact(), &[], 2_000).unwrap();
        assert_eq!(reasons(&store), [Some("first".to_string())], "and when it ended");
    }

    #[test]
    fn a_warning_about_a_source_is_kept_a_year() {
        let store = memory_store();
        let fact = || vec![("sourceBlocked".to_string(), "7".to_string())];
        store.sync_fact_clock(&[], &fact(), 1_000).unwrap();
        store.sync_fact_clock(&fact(), &[], 2_000).unwrap();
        store
            .maintain(2_000 + Tier::OneHour.retention_ms() + 1, |_| ())
            .unwrap();
        assert_eq!(store.fact_spans(&["sourceBlocked"], "7", 0).unwrap().len(), 1);
        store.maintain(2_000 + YEAR_MS + 1, |_| ()).unwrap();
        assert!(store.fact_spans(&["sourceBlocked"], "7", 0).unwrap().is_empty());
    }

    #[test]
    fn a_warning_about_a_sender_is_kept_a_year() {
        let store = memory_store();
        let fact = || {
            vec![(
                super::super::warnings::Fact::SenderRowsBelow.name().to_string(),
                "7".to_string(),
            )]
        };
        store.sync_fact_clock(&[], &fact(), 1_000).unwrap();
        store.sync_fact_clock(&fact(), &[], 2_000).unwrap();
        store
            .maintain(2_000 + Tier::OneHour.retention_ms() + 1, |_| ())
            .unwrap();
        assert_eq!(store.facts_started(&fact()[0].0, 1_000).unwrap(), ["7"]);
        store.maintain(2_000 + YEAR_MS + 1, |_| ()).unwrap();
        assert!(store.facts_started(&fact()[0].0, 1_000).unwrap().is_empty());
    }

    #[test]
    fn a_sources_quiet_spells_and_watch_are_kept_a_year() {
        let store = memory_store();
        let key = ("g".to_string(), "s".to_string());
        let watch = Watch {
            watched_ms: 0,
            read_ms: 4_000,
            row_ms: Some(3_000),
            quiet_ms: 3_500,
        };
        let silence = |ended_ms, length_ms| Silence {
            group: "g".into(),
            source: "s".into(),
            ended_ms,
            length_ms,
        };
        store
            .record_silences(&[(key.clone(), watch)], &[silence(1_000, 500), silence(2_500, 1_000)])
            .unwrap();
        assert_eq!(store.watches().unwrap().get(&key), Some(&watch));
        assert_eq!(store.source_silences("g", "s", 1_500).unwrap(), [(2_500, 1_000)]);
        assert_eq!(store.source_silences("g", "s", 1_501).unwrap(), []);
        assert_eq!(
            store.source_silences("g", "s", 0).unwrap(),
            [(1_000, 500), (2_500, 1_000)]
        );
        store.maintain(2_000 + YEAR_MS, |_| ()).unwrap();
        assert_eq!(store.source_silences("g", "s", 0).unwrap(), [(2_500, 1_000)]);
        assert!(store.watches().unwrap().contains_key(&key));
        store.maintain(4_000 + YEAR_MS + 1, |_| ()).unwrap();
        assert!(
            store.watches().unwrap().is_empty(),
            "a source no worker reported for a year has no watch"
        );
        assert!(
            super::super::steps::is_additive(STEPS[13]),
            "a build before this one never reads the new store"
        );
    }

    #[test]
    fn fact_clock_sync_does_not_overwrite_an_existing_start() {
        let store = memory_store();
        store
            .sync_fact_clock(&[], &[("sourceBlocked".to_string(), "7".to_string())], 1_000)
            .unwrap();
        // Inserted again, as `Registry::observe_facts` would while the fact is still active.
        store
            .sync_fact_clock(&[], &[("sourceBlocked".to_string(), "7".to_string())], 9_000)
            .unwrap();
        assert_eq!(store.load_fact_clock().unwrap()[0].2, 1_000);
    }

    #[test]
    fn reopening_an_existing_database_does_not_fail_or_lose_data() {
        let path = temp_path("reopen");
        {
            let store = RegistryStore::open(&path).unwrap();
            store.record_delta("smeltr_rows_polled_total", "k", 0, 5.0).unwrap();
            store
                .sync_fact_clock(&[], &[("sourceBlocked".to_string(), "7".to_string())], 1_000)
                .unwrap();
            store.maintain(Tier::TenSeconds.bucket_ms(), |_| ()).unwrap();
        }
        let store = RegistryStore::open(&path).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(0, 5.0)]
        );
        assert_eq!(
            store.load_fact_clock().unwrap(),
            vec![("sourceBlocked".to_string(), "7".to_string(), 1_000)]
        );
        cleanup(&path);
    }

    /// A file SQLite cannot read is set aside, byte for byte, and the store opens fresh in its place.
    #[test]
    fn a_damaged_file_is_set_aside_and_started_fresh() {
        let path = temp_path("damaged");
        {
            let store = RegistryStore::open(&path).unwrap();
            store.record_delta("smeltr_rows_polled_total", "k", 0, 5.0).unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[..100].fill(0xA5);
        std::fs::write(&path, &bytes).unwrap();

        let store = RegistryStore::open(&path).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![]
        );
        assert_eq!(store.load_latest_state().unwrap(), vec![]);

        let dir = path.parent().unwrap();
        let name = path.file_name().unwrap().to_str().unwrap();
        let kept: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with(&format!("{name}.damaged-"))
            })
            .collect();
        assert_eq!(kept.len(), 1, "{kept:?}");
        assert_eq!(std::fs::read(&kept[0]).unwrap(), bytes);
        drop(store);
        cleanup(&path);
        let _ = std::fs::remove_file(&kept[0]);
    }

    /// One damaged page of points in a file that otherwise reads is found as the store opens.
    #[test]
    fn a_damaged_page_of_points_is_found_at_the_start() {
        let path = temp_path("damaged-page");
        {
            let store = RegistryStore::open(&path).unwrap();
            for bucket in 0..2_000 {
                store.record_delta("rows", "k", bucket * 10_000, 1.0).unwrap();
            }
            store.maintain(2_000 * 10_000, |_| ()).unwrap();
        }
        let conn = Connection::open(&path).unwrap();
        let (root, page): (u32, u32) = conn
            .query_row(
                "SELECT rootpage, (SELECT page_size FROM pragma_page_size) FROM sqlite_schema WHERE name = 'series_points'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        drop(conn);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[((root - 1) * page) as usize..(root * page) as usize].fill(0xA5);
        std::fs::write(&path, &bytes).unwrap();

        let (_, aside) = super::super::sqlite_store::open_or_set_aside(&path).unwrap();
        let kept = aside.expect("the damaged file is set aside").kept;
        assert_eq!(std::fs::read(&kept).unwrap(), bytes);
        cleanup(&path);
        let _ = std::fs::remove_file(&kept);
    }

    /// Step 2 drops the points a file kept under the text-keyed layout, and the file takes new ones in the new
    /// layout straight after.
    #[test]
    fn a_file_from_step_1_drops_its_points_and_takes_new_ones() {
        let path = temp_path("step-1");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..1]).unwrap();
            conn.execute(
                "INSERT INTO series_points (tier, metric, labels_json, bucket_ms, kind, value)
                 VALUES (0, 'smeltr_rows_polled_total', 'k', 0, 'counter', 5.0)",
                [],
            )
            .unwrap();
        }
        let store = RegistryStore::open(&path).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![]
        );
        store.record_delta("smeltr_rows_polled_total", "k", 0, 3.0).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(0, 3.0)]
        );
        cleanup(&path);
    }

    /// Step 21 drops the index on bucket time, and a file's points move and expire without it.
    #[test]
    fn a_file_from_step_20_moves_its_points_without_the_index_on_time() {
        let path = temp_path("step-20");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..20]).unwrap();
            conn.execute_batch(&format!(
                "INSERT INTO series (id, metric, labels_json, kind) VALUES (1, 'rows', 'k', '{COUNTER}');
                 INSERT INTO series_points (series_id, tier, bucket_ms, value) VALUES (1, 0, 0, 2), (1, 0, 10000, 3);"
            ))
            .unwrap();
        }
        let store = RegistryStore::open(&path).unwrap();
        let indexes: i64 = store
            .conn
            .lock()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'series_points_tier_bucket'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(indexes, 0);
        store
            .maintain(Tier::TenSeconds.retention_ms() + 20_000, |_| ())
            .unwrap();
        assert_eq!(store.points("rows", "k", Tier::TenSeconds).unwrap(), vec![]);
        assert_eq!(store.points("rows", "k", Tier::OneMinute).unwrap(), vec![(0, 5.0)]);
        store
            .maintain(Tier::OneHour.retention_ms() + 2 * Tier::OneHour.bucket_ms(), |_| ())
            .unwrap();
        assert_eq!(on_disk(&store), 0, "past the last tier it is gone");
        drop(store);
        cleanup(&path);
    }

    /// Step 10 renames the table of windows, and the windows a file already recorded are still recorded once.
    #[test]
    fn a_file_from_step_9_keeps_the_windows_it_recorded() {
        let path = temp_path("step-9");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..9]).unwrap();
            conn.execute(
                "INSERT INTO stream_windows (worker_id, boot_id, seq) VALUES ('w1', 7, 1)",
                [],
            )
            .unwrap();
        }
        assert!(!super::super::steps::is_additive(STEPS[9]), "a rename is breaking");
        let store = RegistryStore::open(&path).unwrap();
        let conn = store.conn.lock();
        assert!(!claim_window(&conn, "w1", 7, 1).unwrap());
        assert!(claim_window(&conn, "w1", 7, 2).unwrap());
        drop(conn);
        cleanup(&path);
    }

    /// Each log stored before step 12 gets a class and a type from its site: split at the first dot, and a
    /// library's, which has none, its type alone.
    #[test]
    fn a_file_from_step_11_splits_each_logs_site_into_its_class_and_type() {
        let path = temp_path("step-11");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..11]).unwrap();
            for (seq, site) in [(1, "kafka.assigned"), (2, "ureq::pool")] {
                conn.execute(
                    "INSERT INTO logs (at_ms, worker_id, boot_id, seq, level, site, message, fields_json) \
                     VALUES (1, 'w1', 7, ?1, 'warn', ?2, 'said', '[]')",
                    params![seq, site],
                )
                .unwrap();
            }
        }
        assert!(super::super::steps::is_additive(STEPS[11]));
        let store = RegistryStore::open(&path).unwrap();
        let rows = store.logs(&LogFilter::default(), 10).unwrap();
        let named: Vec<(Option<&str>, &str, Option<&str>)> = rows
            .iter()
            .map(|r| (r.class.as_deref(), r.r#type.as_str(), r.service.as_deref()))
            .collect();
        assert_eq!(named, [(None, "ureq::pool", None), (Some("kafka"), "assigned", None)]);
        drop(store);
        cleanup(&path);
    }

    /// Step 8 renames each stored series by the Prometheus standard, and a time's points read in seconds.
    #[test]
    fn a_file_from_step_7_keeps_its_series_under_their_new_names() {
        let path = temp_path("step-7");
        {
            let mut conn = Connection::open(&path).unwrap();
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..7]).unwrap();
            for (id, metric, kind, value) in [
                (1, "smeltr_rows_polled", COUNTER, 5.0),
                (2, "smeltr_tick_poll_micros", COUNTER, 2_500_000.0),
                (3, "smeltr_destination_rtt_ms", GAUGE, 120.0),
                (4, "smeltr_destination_queue_bytes", GAUGE, 64.0),
            ] {
                conn.execute(
                    "INSERT INTO series (id, metric, labels_json, kind) VALUES (?1, ?2, 'k', ?3)",
                    params![id, metric, kind],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO series_points (series_id, tier, bucket_ms, value) VALUES (?1, 0, 0, ?2)",
                    params![id, value],
                )
                .unwrap();
            }
        }
        let store = RegistryStore::open(&path).unwrap();
        for (metric, value) in [
            ("smeltr_rows_polled_total", 5.0),
            ("smeltr_tick_poll_seconds_total", 2.5),
            ("smeltr_destination_rtt_seconds", 0.12),
            ("smeltr_destination_queue_bytes", 64.0),
        ] {
            assert_eq!(
                store.points(metric, "k", Tier::TenSeconds).unwrap(),
                vec![(0, value)],
                "{metric}"
            );
        }
        assert_eq!(
            store.points("smeltr_rows_polled", "k", Tier::TenSeconds).unwrap(),
            vec![]
        );
        cleanup(&path);
    }
}
