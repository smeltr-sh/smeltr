//! The registry's own database (`RegistryStore`): one file, one connection, separate from `leader.db`
//! (`store::Store`) because a per-heartbeat write must never queue behind an operator's config save.
//! Two tables with opposite write patterns share this file without sharing a table (design brief for this work):
//! `latest_state`, one row per (worker, thread) upserted every beat and bounded by fleet size; and `series_points`,
//! append-only counters and gauges aggregated on arrival into fixed buckets, keyed by subject rather than by the
//! thread that reported them (E2/E6 ask about a source or a destination, not a thread -- per-thread detail is a
//! health question `latest_state` already answers), or by worker for a sample about the worker itself. A point names its series by id; `series` holds each series'
//! metric and subject once, and loses a series when its last point expires. A third table, `fact_clock`, is the
//! same shape as `latest_state` and rides along for the same reason: `registry::Registry::observe_facts` needs its
//! start times to survive a restart too.
//!
//! **What one heartbeat costs.** One transaction ([`RegistryStore::record_heartbeat`]), whatever it carries: a
//! commit is what costs, and the statements inside it are microseconds each, so the fleet's write load follows its
//! heartbeat rate rather than its sample rate. The connection runs at synchronous NORMAL, which gives up only the
//! most recent commits after a power loss -- this file is the leader's operational view, and what belongs
//! somewhere durable leaves as data through a smeltr logs or smeltr metrics source.
//!
//! **Steps.** [`STEPS`] is the file's ordered list of forward steps, run at open (`steps`).
//!
//! **Retention.** [`Tier`] names the four windows E2 asks for: 10s buckets for 60 minutes, 1m for 24 hours, 5m for 29
//! days and an hour, 1h for 30 days. A bucket is written only at the finest tier ([`write_point`], whether one sample
//! seeds it or a heartbeat carries hundreds); [`RegistryStore::maintain`] is what moves data outward -- a fine bucket
//! about to age out of its tier's window is summed (counter) or maxed (gauge) into the coarse bucket that covers it,
//! then deleted, so it is counted exactly once on its way through. The last tier has nowhere to roll to and only
//! expires. A bucket nothing landed in is a bucket with no row: there is nothing to promote and nothing to delete, so
//! an outage reads as absent rather than as a zero.

use crate::core::time::millis;
use crate::sync::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};

use rusqlite::{Connection, ErrorCode, OptionalExtension, params};

use axum::extract::{Query, State};

use super::envelope::{Envelope, Refusal};
use super::senders::{Buckets, Days, FieldDays, FieldKey, Pending, Rows, Sender, SenderKey};
use super::store::StoreError;
use super::{AppState, access, blocking};
use crate::heartbeat::SenderCounts;

/// One fixed retention window. Ordered finest first; [`Tier::next`] is where a bucket goes once it ages out of
/// this one.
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

    /// The tier a bucket promotes into once it leaves this one's window. `None` for the last tier: past 30 days a
    /// point has nowhere left to go, so it only expires.
    fn next(self) -> Option<Tier> {
        match self {
            Tier::TenSeconds => Some(Tier::OneMinute),
            Tier::OneMinute => Some(Tier::FiveMinutes),
            Tier::FiveMinutes => Some(Tier::OneHour),
            Tier::OneHour => None,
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
    pub(crate) window: Window<'a>,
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

/// [`RegistryStore::series_since`] on a connection the caller holds.
fn series_since_on(
    conn: &Connection,
    metric: &str,
    tier: Tier,
    since_ms: i64,
) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
    // A CROSS JOIN makes SQLite read the metric's series by index and then each one's points by primary key, which is
    // the order wanted. A plain JOIN lets it start from the tier's points of every metric and sort what is left.
    let mut stmt = conn.prepare(
        "SELECT s.labels_json, p.bucket_ms, p.value FROM series s CROSS JOIN series_points p ON p.series_id = s.id \
         WHERE p.tier = ?1 AND s.metric = ?2 AND p.bucket_ms >= ?3 ORDER BY s.labels_json, p.bucket_ms",
    )?;
    let rows: Vec<(String, i64, f64)> = stmt
        .query_map(params![tier.code(), metric, since_ms], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;

    // Grouping by a linear scan rather than a map: the query is already ordered by `labels_json`, so each
    // subject's rows arrive together.
    let mut out: Vec<(String, SubjectPoints)> = Vec::new();
    for (subject_key, bucket_ms, value) in rows {
        match out.last_mut() {
            Some((key, points)) if *key == subject_key => points.push((bucket_ms, value)),
            _ => out.push((subject_key, vec![(bucket_ms, value)])),
        }
    }
    Ok(out)
}

/// Logs the leader keeps for the fleet. A row cap rather than an age: a quiet fleet should still have its
/// last words, and a loud one must not grow the store without bound. `id` rises with arrival, so the newest rows
/// are the ones past the cap from the other end.
const LOGS_KEPT: i64 = 100_000;

/// `%` and `_` are wildcards to `LIKE`, so a search for them must say so. Paired with `ESCAPE '\\'` at every
/// call, and `\\` itself is escaped first or it would escape the escape.
fn like_escape(text: &str) -> String {
    text.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

const UPSERT_LATEST: &str = "INSERT INTO latest_state
     (worker_id, thread_id, report_json, stop_after_unreachable_secs, commit_sha, smeltr_version,
      supervising_json, authority_expires_ms, stopped_at_ms, last_seen_ms, release)
 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
 ON CONFLICT(worker_id, thread_id) DO UPDATE SET
     report_json = excluded.report_json,
     stop_after_unreachable_secs = excluded.stop_after_unreachable_secs,
     commit_sha = excluded.commit_sha,
     smeltr_version = excluded.smeltr_version,
     release = excluded.release,
     supervising_json = excluded.supervising_json,
     authority_expires_ms = excluded.authority_expires_ms,
     stopped_at_ms = excluded.stopped_at_ms,
     last_seen_ms = excluded.last_seen_ms";

/// Every row one worker has.
const FORGET_WORKER_ROWS: &str = "DELETE FROM latest_state WHERE worker_id = ?1";

/// What a heartbeat says about the worker rather than the thread, onto every row that worker already has.
const REFRESH_WORKER_FACTS: &str = "UPDATE latest_state
    SET stop_after_unreachable_secs = ?2, commit_sha = ?3, smeltr_version = ?4, authority_expires_ms = ?5,
        supervising_json = ?6, stopped_at_ms = ?7, release = ?8
  WHERE worker_id = ?1";

/// Fold a counter's delta into whatever the bucket already holds: two samples landing in one bucket sum.
const UPSERT_COUNTER: &str = "INSERT INTO series_points (series_id, tier, bucket_ms, value) VALUES (?1,?2,?3,?4)
     ON CONFLICT(series_id, tier, bucket_ms) DO UPDATE SET value = value + excluded.value";

/// Keep a gauge's maximum within the bucket: a level, not an amount, so a spike survives the window.
const UPSERT_GAUGE: &str = "INSERT INTO series_points (series_id, tier, bucket_ms, value) VALUES (?1,?2,?3,?4)
     ON CONFLICT(series_id, tier, bucket_ms) DO UPDATE SET value = MAX(value, excluded.value)";

fn upsert_sql(kind: &str) -> &'static str {
    if kind == COUNTER { UPSERT_COUNTER } else { UPSERT_GAUGE }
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

/// Write one point into the fine bucket covering `now_ms`, through [`UPSERT_COUNTER`] or [`UPSERT_GAUGE`],
/// whichever the point's kind names. The one place a sample's tier, bucket and kind are decided, so a heartbeat's
/// hundreds and a single seeded point cannot drift apart.
fn write_point(conn: &Connection, point: &SeriesPoint<'_>, now_ms: i64) -> rusqlite::Result<()> {
    write_point_at(conn, point, Tier::TenSeconds, now_ms)
}

/// [`write_point`] into `tier`'s bucket covering `now_ms`: for a series kept no finer than that tier.
fn write_point_at(conn: &Connection, point: &SeriesPoint<'_>, tier: Tier, now_ms: i64) -> rusqlite::Result<()> {
    let id = series_id(conn, point.metric, &point.subject_key, point.counter)?;
    conn.prepare_cached(if point.counter { UPSERT_COUNTER } else { UPSERT_GAUGE })?
        .execute(params![id, tier.code(), tier.align(now_ms), point.value])?;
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
    /// When [`RegistryStore::maybe_maintain`] should next actually run `maintain` -- epoch milliseconds. Rollup and
    /// expiry cost a table scan per promoting tier; throttling them to once per fine bucket, the same cadence data
    /// arrives at, keeps that cost off every single heartbeat.
    next_maintenance_due_ms: AtomicI64,
    /// Logs kept, as [`LOGS_KEPT`] except where a test lowers it. A field rather than a constant so
    /// that `maintain` is what a test exercises, rather than a copy of its `DELETE`.
    logs_kept: i64,
    /// The senders of the bucket not yet written, and the values whose rows are kept (`senders`). Lock order: taken
    /// after `conn` when both are held.
    senders: Mutex<super::senders::Held>,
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

impl RegistryStore {
    /// A damaged file is set aside and a fresh one started: what it held comes back with the next heartbeats.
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
        Ok(RegistryStore {
            conn: Mutex::new(conn),
            next_maintenance_due_ms: AtomicI64::new(0),
            logs_kept: LOGS_KEPT,
            senders: Mutex::default(),
            points_read: Mutex::default(),
        })
    }

    // -- latest state --------------------------------------------------------

    /// Every thread's last report, unordered.
    pub(crate) fn load_latest_state(&self) -> Result<Vec<LatestState>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT worker_id, thread_id, report_json, stop_after_unreachable_secs, commit_sha, smeltr_version,
                    supervising_json, authority_expires_ms, stopped_at_ms, last_seen_ms, release
             FROM latest_state",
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
    /// (`heartbeat::peek_for_heartbeat`) subtracts what a subscriber last committed, so two samples landing in one
    /// bucket are summed here, not replaced.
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

    /// One heartbeat's durable mirror, in one transaction: each thread's latest state, and every point its samples
    /// fold into and its streams, unless its window is one already recorded. A beat sent again because its answer
    /// was lost carries fresh state and a window this holds: the state is written and the window is not counted
    /// twice.
    ///
    /// One transaction rather than one per row. A commit is what costs -- the statements inside it are a few
    /// microseconds each -- so a fleet's write load is its heartbeat rate, not its sample rate. It is also the
    /// truthful unit: a half-written heartbeat is a claim about a window that never held. An error is the whole
    /// beat unwritten, which the worker sends again under the same window.
    ///
    /// Streams that will not write are the exception, left out and said: they fail on what they hold, so the same
    /// window sent again would fail again, and the worker could never be heard.
    pub(crate) fn record_heartbeat(&self, beat: &HeartbeatRows<'_>) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let mut tx = conn.transaction()?;
        let unseen;
        {
            unseen = match beat.window.seq {
                Some(seq) => claim_window(&tx, beat.worker_id, beat.window.boot_id, seq)?,
                None => true,
            };
            // Cached on the connection, not compiled per beat: the same three statements run for every heartbeat
            // this leader will ever take.
            if beat.stopped_at_ms.is_some() {
                // A stopping heartbeat's rows are every row its worker keeps, so the rest go.
                tx.prepare_cached(FORGET_WORKER_ROWS)?
                    .execute(params![beat.worker_id])?;
            } else {
                // Onto every row this worker already has, before its own are written: a heartbeat carrying no
                // thread still said what the process behind them holds, and these are the only rows that can say
                // it.
                tx.prepare_cached(REFRESH_WORKER_FACTS)?.execute(params![
                    beat.worker_id,
                    beat.stop_after_unreachable_secs.map(|v| v as i64),
                    beat.commit,
                    beat.smeltr_version,
                    beat.authority_expires_millis,
                    beat.supervising_json,
                    beat.stopped_at_ms,
                    beat.release
                ])?;
            }
            let mut latest = tx.prepare_cached(UPSERT_LATEST)?;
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
            if unseen {
                for point in beat.points {
                    write_point(&tx, point, beat.now_ms)?;
                }
            }
        }
        if unseen && let Some(streams) = &beat.window.streams {
            let apart = tx.savepoint()?;
            match write_streams(&apart, streams, beat.now_ms) {
                Ok(()) => apart.commit()?,
                // The store's own trouble, not the streams': the window goes again.
                Err(e)
                    if matches!(
                        e.sqlite_error_code(),
                        Some(
                            ErrorCode::DatabaseBusy
                                | ErrorCode::DatabaseLocked
                                | ErrorCode::DiskFull
                                | ErrorCode::SystemIoFailure
                        )
                    ) =>
                {
                    return Err(e.into());
                }
                // Dropped, the savepoint rolls back.
                Err(e) => tracing::warn!(
                    name: "streams_not_recorded", target: "status",
                    subject = %beat.worker_id,
                    group = %streams.group_id,
                    error = %e,
                    "a heartbeat's streams could not be recorded, so its window is missing from what the group's \
                     streams counted; the rest of the heartbeat was recorded"
                ),
            }
        }
        tx.commit()?;
        let senders = match &beat.window.streams {
            Some(streams) if unseen => Some((streams.group_id, streams.report.senders.as_slice())),
            _ => None,
        };
        self.count_senders(&mut conn, senders, beat.now_ms);
        Ok(())
    }

    /// Every point of one series at one tier, oldest first. A bucket nothing landed in has no row and so no entry
    /// here -- absence, not a zero.
    #[cfg(test)]
    pub(crate) fn points(&self, metric: &str, subject_key: &str, tier: Tier) -> Result<Vec<(i64, f64)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT p.bucket_ms, p.value FROM series s JOIN series_points p ON p.series_id = s.id \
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
        let conn = self.conn.lock();
        series_since_on(&conn, metric, tier, since_ms)
    }

    /// [`RegistryStore::series_since`] at each of `tiers`, read together: [`RegistryStore::maintain`] cannot move a
    /// bucket from one tier to the next between them, which would count it in both.
    pub fn series_since_at(
        &self,
        metric: &str,
        tiers: &[Tier],
        since_ms: i64,
    ) -> Result<Vec<Vec<(String, SubjectPoints)>>, StoreError> {
        let conn = self.conn.lock();
        tiers
            .iter()
            .map(|tier| series_since_on(&conn, metric, *tier, since_ms))
            .collect()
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
        self.series_at_from(metric, points)
    }

    /// [`RegistryStore::series_at`] over `points`. `points`' `offset_ms` starts a day at a reader's midnight rather
    /// than UTC's. Buckets from `until_ms` on are left out before they are added into a point, so a window ending
    /// mid-day ends its last point there too.
    fn series_at_from(&self, metric: &str, points: Points) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        let Points {
            point_ms,
            offset_ms,
            since_ms,
            until_ms,
        } = points;
        let mut by_subject: BTreeMap<String, SubjectPoints> = BTreeMap::new();
        for (subject_key, points) in self
            .series_since_at(metric, Tier::within_from(point_ms, offset_ms).and_finer(), since_ms)?
            .into_iter()
            .flatten()
        {
            let of = by_subject.entry(subject_key).or_default();
            of.extend(
                points
                    .into_iter()
                    .filter(|(at, _)| *at < until_ms)
                    .map(|(at, value)| ((at - offset_ms).div_euclid(point_ms) * point_ms + offset_ms, value))
                    .filter(|(at, _)| *at >= since_ms),
            );
        }
        Ok(by_subject
            .into_iter()
            .filter(|(_, points)| !points.is_empty())
            .map(|(subject_key, mut points)| {
                points.sort_by_key(|(at, _)| *at);
                (subject_key, points)
            })
            .collect())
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
        self.merged_at(metric, points, f64::max)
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
        self.merged_at(metric, points, merge)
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

    /// [`RegistryStore::series_at`] with each point's values merged into one by `merge`.
    fn merged_at(
        &self,
        metric: &str,
        points: Points,
        merge: fn(f64, f64) -> f64,
    ) -> Result<Vec<(String, SubjectPoints)>, StoreError> {
        Ok(self
            .series_at_from(metric, points)?
            .into_iter()
            .map(|(subject_key, points)| {
                let mut merged: SubjectPoints = Vec::new();
                for (at, value) in points {
                    match merged.last_mut() {
                        Some((bucket, held)) if *bucket == at => *held = merge(*held, value),
                        _ => merged.push((at, value)),
                    }
                }
                (subject_key, merged)
            })
            .collect())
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

    /// Roll every bucket that has aged out of its tier into the next one, then expire the last tier outright.
    /// One transaction: a fine bucket is read, folded into its coarse bucket, and deleted together, so a bucket is
    /// promoted exactly once no matter how many times `maintain` runs -- a later call finds nothing left to
    /// re-process until more buckets age past the (moving) cutoff.
    ///
    /// Also trims the logs table to its row cap, since that is the other thing here that grows.
    pub fn maintain(&self, now_ms: i64) -> Result<(), StoreError> {
        let _pass =
            tracing::trace_span!(target: "status", "a background pass", task = "trim the registry's logs and series")
                .entered();
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;

        for tier in [Tier::TenSeconds, Tier::OneMinute, Tier::FiveMinutes] {
            let next = tier.next().expect("every promoting tier has a next");
            let cutoff = now_ms - tier.retention_ms();
            let aged: Vec<(i64, i64, String, f64)> = {
                let mut stmt = tx.prepare(
                    "SELECT p.series_id, p.bucket_ms, s.kind, p.value \
                     FROM series_points p JOIN series s ON s.id = p.series_id \
                     WHERE p.tier = ?1 AND p.bucket_ms < ?2",
                )?;
                stmt.query_map(params![tier.code(), cutoff], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?
                .collect::<rusqlite::Result<_>>()?
            };
            for (series_id, bucket_ms, kind, value) in &aged {
                tx.prepare_cached(upsert_sql(kind))?.execute(params![
                    series_id,
                    next.code(),
                    next.align(*bucket_ms),
                    value
                ])?;
            }
            tx.execute(
                "DELETE FROM series_points WHERE tier = ?1 AND bucket_ms < ?2",
                params![tier.code(), cutoff],
            )?;
        }

        tx.execute(
            "DELETE FROM swings WHERE bucket_ms < ?1",
            params![now_ms - Tier::FiveMinutes.retention_ms()],
        )?;

        // Past the cap, oldest first. `AUTOINCREMENT` makes `id` monotonic even across deletes, so this cannot
        // start keeping the wrong end.
        tx.execute(
            "DELETE FROM logs WHERE id <= (SELECT MAX(id) FROM logs) - ?1",
            params![self.logs_kept],
        )?;

        // The last tier has nowhere to roll to: past its window a point is simply gone.
        let cutoff = now_ms - Tier::OneHour.retention_ms();
        tx.execute(
            "DELETE FROM series_points WHERE tier = ?1 AND bucket_ms < ?2",
            params![Tier::OneHour.code(), cutoff],
        )?;
        // A warning older than the last tier keeps is older than any chart. One about a source or one of its senders
        // is kept a year, because two things read that year: the source's gap learns from a year of quiet spells, less
        // the spells the source warned through; and an editor marks each warning of the past year Normal or Outage
        // (`throughput`).
        let about_a_source: Vec<String> = super::warnings::SOURCE_SPANS
            .iter()
            .map(|(condition, _)| condition.name())
            .chain([super::warnings::Fact::SenderRowsBelow.name()])
            .map(|name| format!("'{name}'"))
            .collect();
        tx.execute(
            &format!(
                "DELETE FROM fact_history WHERE ended_ms < ?1 AND entry NOT IN ({})",
                about_a_source.join(", ")
            ),
            params![cutoff],
        )?;
        let year = now_ms - YEAR_MS;
        tx.execute("DELETE FROM fact_history WHERE ended_ms < ?1", params![year])?;
        tx.execute("DELETE FROM silences WHERE ended_ms < ?1", params![year])?;
        // A source no worker has reported for a year has nothing left to learn from.
        tx.execute("DELETE FROM silence_watch WHERE read_ms < ?1", params![year])?;
        // What the fleet's streams have not shown for as long as the last tier keeps: a stream that stopped, or
        // a field it stopped carrying, so a cap's room goes to what arrives now. A live step's declared fields are
        // reported on every tallied batch and so never age.
        for table in ["stream_fields", "stream_parsers", "stream_keys", "stream_unmatched"] {
            tx.execute(&format!("DELETE FROM {table} WHERE last_seen_ms < ?1"), params![cutoff])?;
        }
        // A day row older than the longest tier is older than any range a count is read over.
        for table in ["stream_field_days", "stream_parser_days"] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE day_ms < ?1"),
                params![super::senders::day_of(cutoff)],
            )?;
        }
        // A series whose last point just expired: a subject no longer reported, which would otherwise keep its
        // row for good as workers and subjects come and go.
        tx.execute(
            "DELETE FROM series WHERE NOT EXISTS (SELECT 1 FROM series_points WHERE series_id = series.id)",
            [],
        )?;

        tx.commit()?;
        // Best-effort: reclaiming the pages `DELETE` freed is bookkeeping, not correctness, and must not fail a
        // heartbeat over it.
        let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
        Ok(())
    }

    /// `maintain`, throttled to once per fine bucket -- the cadence data actually arrives at, so rollup never falls
    /// behind ingestion but also never runs more than data justifies. Failure is reported and dropped: a heartbeat
    /// must not fail because housekeeping did.
    pub(crate) fn maybe_maintain(&self, now_ms: i64) {
        let due = self.next_maintenance_due_ms.load(Ordering::Relaxed);
        if now_ms < due {
            return;
        }
        self.next_maintenance_due_ms
            .store(now_ms + Tier::TenSeconds.bucket_ms(), Ordering::Relaxed);
        if let Err(e) = self.maintain(now_ms) {
            tracing::warn!(
                name: "maintenance_failed", target: "status",
                error = %e,
                "registry series maintenance failed, so old points are not being rolled up or dropped"
            );
        }
    }
}

// -- streams ------------------------------------------------------------------

/// One Parser's shape as the leader has accumulated it (`heartbeat::ParserShape`, summed over every heartbeat of
/// every worker of the group), with when it was first and last reported.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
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
pub struct Window<'a> {
    pub boot_id: u64,
    /// None from a worker too old to number its beats, whose every beat is recorded.
    pub seq: Option<u64>,
    pub streams: Option<Streams<'a>>,
}

/// One beat's streams, and whose they are.
pub struct Streams<'a> {
    pub(crate) group_id: &'a str,
    pub(crate) report: &'a crate::heartbeat::StreamReport,
    /// Whether the report comes from a commit that runs what its group is deployed at
    /// (`crate::leader::git::ContentId`).
    pub(crate) deployed: bool,
    /// What its group is deployed at, as [`crate::leader::git::ContentId::key`] names it. `None` with nothing
    /// deployed.
    pub(crate) config: Option<&'a str>,
}

/// Whether window `seq` of `boot_id` is one `worker_id` has not had recorded, and if so, records that it now has. A
/// window is recorded when its boot is new or its number is past the last one recorded.
fn claim_window(tx: &Connection, worker_id: &str, boot_id: u64, seq: u64) -> rusqlite::Result<bool> {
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
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        write_streams(
            &tx,
            &Streams {
                group_id,
                report,
                deployed,
                config,
            },
            now_ms,
        )?;
        tx.commit()?;
        self.count_senders(&mut conn, Some((group_id, &report.senders)), now_ms);
        Ok(())
    }
}

impl RegistryStore {
    /// Adds a beat's `senders`, of the group named with them, to the bucket `now_ms` falls in, once the bucket held
    /// before is written. A bucket that cannot be written is logged and dropped: its senders read as not counted in it.
    fn count_senders(&self, conn: &mut Connection, senders: Option<(&str, &[SenderCounts])>, now_ms: i64) {
        let mut held = self.senders.lock();
        let bucket = super::senders::TIER.align(now_ms);
        if held.pending.bucket_ms != bucket {
            let ended = std::mem::replace(
                &mut held.pending,
                Pending {
                    bucket_ms: bucket,
                    ..Pending::default()
                },
            );
            if let Err(e) = write_senders(conn, &ended, held.watched.as_ref()) {
                tracing::warn!(
                    name: "senders_not_recorded", target: "status", error = %e,
                    "a bucket's senders could not be recorded, so they are not judged in it"
                );
            }
        }
        if let Some((group, senders)) = senders {
            held.pending.add(group, senders);
        }
    }

    /// From the next bucket written on, keeps the rows of the `watched` values only (`senders::keep`).
    pub(crate) fn watch_senders(&self, watched: HashSet<SenderKey>) {
        self.senders.lock().watched = Some(watched);
    }

    /// Every sender field's days from `since_day_ms`, by group, source and name.
    pub(crate) fn sender_fields_since(&self, since_day_ms: i64) -> Result<BTreeMap<FieldKey, FieldDays>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare("SELECT group_id, source, field, day_ms, counted, over FROM sender_fields WHERE day_ms >= ?1")?;
        let mut rows = stmt.query(params![since_day_ms])?;
        let mut out: BTreeMap<FieldKey, FieldDays> = BTreeMap::new();
        while let Some(r) = rows.next()? {
            let of = out.entry((r.get(0)?, r.get(1)?, r.get(2)?)).or_default();
            let day: i64 = r.get(3)?;
            of.counted.insert(day, r.get(4)?);
            if r.get::<_, bool>(5)? {
                of.over.insert(day);
            }
        }
        Ok(out)
    }

    /// Calls `each` with every sender value's days from `since_day_ms`, one value at a time and a field's values one
    /// after another, so only one value's days are held at once.
    pub(crate) fn each_sender_value(
        &self,
        since_day_ms: i64,
        mut each: impl FnMut(&FieldKey, &str, Days),
    ) -> Result<(), StoreError> {
        let conn = self.conn.lock();
        // In the order of `sender_values_by_value`: no sort.
        let mut stmt = conn.prepare(
            "SELECT group_id, source, field, value, day_ms, sent FROM sender_values WHERE day_ms >= ?1 \
             ORDER BY group_id, source, field, value, day_ms",
        )?;
        let mut rows = stmt.query(params![since_day_ms])?;
        let mut at: Option<(FieldKey, String, Days)> = None;
        while let Some(r) = rows.next()? {
            let (group, source, field, value): (String, String, String, String) =
                (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            let same = at
                .as_ref()
                .is_some_and(|(k, v, _)| (&k.0, &k.1, &k.2, v) == (&group, &source, &field, &value));
            if !same && let Some((key, value, days)) = at.replace(((group, source, field), value, Vec::new())) {
                each(&key, &value, days);
            }
            if let Some((_, _, days)) = at.as_mut() {
                days.push((r.get(4)?, r.get(5)?));
            }
        }
        if let Some((key, value, days)) = at {
            each(&key, &value, days);
        }
        Ok(())
    }

    /// The buckets `group`'s `source`'s `field` was counted in on each day from `since_day_ms`, oldest first.
    pub(crate) fn sender_field_days(
        &self,
        group: &str,
        source: &str,
        field: &str,
        since_day_ms: i64,
    ) -> Result<Days, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT day_ms, counted FROM sender_fields \
             WHERE group_id = ?1 AND source = ?2 AND field = ?3 AND day_ms >= ?4 ORDER BY day_ms",
        )?;
        let days = stmt
            .query_map(params![group, source, field, since_day_ms], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(days)
    }

    /// The buckets each value of each of `group`'s `source`'s fields held a row in, on each day from `since_day_ms`,
    /// as (field, day, buckets).
    pub(crate) fn sender_value_days(
        &self,
        group: &str,
        source: &str,
        since_day_ms: i64,
    ) -> Result<Vec<(String, i64, Buckets)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT field, day_ms, sent FROM sender_values WHERE group_id = ?1 AND source = ?2 AND day_ms >= ?3",
        )?;
        let days = stmt
            .query_map(params![group, source, since_day_ms], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(days)
    }

    /// The rows `group`'s `source`'s `field`'s `value` held, on each day it keeps them, oldest first.
    pub(crate) fn sender_rows(
        &self,
        group: &str,
        source: &str,
        field: &str,
        value: &str,
    ) -> Result<Vec<(i64, Rows)>, StoreError> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare_cached(
            "SELECT day_ms, rows FROM sender_values \
             WHERE group_id = ?1 AND source = ?2 AND field = ?3 AND value = ?4 AND rows IS NOT NULL ORDER BY day_ms",
        )?;
        let days = stmt
            .query_map(params![group, source, field, value], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(days)
    }

    /// Keeps rows only for the `watched` values; forgets each value's day row before `values_before_ms` that holds no
    /// rows, and every value's and field's day rows before `kept_before_ms`.
    pub(crate) fn forget_senders(
        &self,
        watched: &HashSet<SenderKey>,
        values_before_ms: i64,
        kept_before_ms: i64,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            let kept: Vec<SenderKey> = tx
                .prepare("SELECT DISTINCT group_id, source, field, value FROM sender_values WHERE rows IS NOT NULL")?
                .query_map([], |r| {
                    let sender = Sender {
                        field: r.get(2)?,
                        value: r.get(3)?,
                    };
                    Ok((r.get(0)?, r.get(1)?, sender))
                })?
                .collect::<rusqlite::Result<_>>()?;
            let mut drop = tx.prepare(
                "UPDATE sender_values SET rows = NULL \
                 WHERE group_id = ?1 AND source = ?2 AND field = ?3 AND value = ?4",
            )?;
            for (group, source, sender) in kept.iter().filter(|key| !watched.contains(*key)) {
                drop.execute(params![group, source, sender.field, sender.value])?;
            }
        }
        tx.execute(
            "DELETE FROM sender_values WHERE day_ms < ?1 AND (rows IS NULL OR day_ms < ?2)",
            params![values_before_ms, kept_before_ms],
        )?;
        tx.execute("DELETE FROM sender_fields WHERE day_ms < ?1", params![kept_before_ms])?;
        tx.commit()?;
        Ok(())
    }
}

/// Writes the bucket `pending` holds into each of its fields' and values' day, and each watched value's rows, every
/// value's while `watched` is `None`.
fn write_senders(
    conn: &mut Connection,
    pending: &Pending,
    watched: Option<&HashSet<SenderKey>>,
) -> rusqlite::Result<()> {
    let bucket = pending.bucket_ms;
    let day = super::senders::day_of(bucket);
    let tx = conn.transaction()?;
    {
        let mut field_read = tx.prepare_cached(
            "SELECT counted, over FROM sender_fields WHERE group_id = ?1 AND source = ?2 AND field = ?3 AND day_ms = ?4",
        )?;
        // An update, not a replace: a replace would rewrite the row's index entry too, and that lies far from today's
        // rows.
        let mut field_write = tx.prepare_cached(
            "INSERT INTO sender_fields (group_id, source, field, day_ms, counted, over) VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT DO UPDATE SET counted = excluded.counted, over = excluded.over",
        )?;
        let mut value_read = tx.prepare_cached(
            "SELECT sent, rows FROM sender_values \
             WHERE group_id = ?1 AND source = ?2 AND field = ?3 AND value = ?4 AND day_ms = ?5",
        )?;
        let mut value_write = tx.prepare_cached(
            "INSERT INTO sender_values (group_id, source, field, value, day_ms, sent, rows) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT DO UPDATE SET sent = excluded.sent, rows = excluded.rows",
        )?;
        for (group, sources) in &pending.fields {
            for (source, fields) in sources {
                for (field, counts) in fields {
                    let (mut counted, over): (Buckets, bool) = field_read
                        .query_row(params![group, source, field, day], |r| Ok((r.get(0)?, r.get(1)?)))
                        .optional()?
                        .unwrap_or_default();
                    if counts.counted {
                        super::senders::mark(&mut counted, bucket);
                    }
                    field_write.execute(params![group, source, field, day, counted, over || counts.over])?;
                    for (value, &rows) in &counts.values {
                        let (mut sent, kept): (Buckets, Option<Rows>) = value_read
                            .query_row(params![group, source, field, value, day], |r| {
                                Ok((r.get(0)?, r.get(1)?))
                            })
                            .optional()?
                            .unwrap_or_default();
                        super::senders::mark(&mut sent, bucket);
                        let key = (
                            group.clone(),
                            source.clone(),
                            Sender {
                                field: field.clone(),
                                value: value.clone(),
                            },
                        );
                        // A value not watched keeps no rows.
                        let kept = watched.is_none_or(|w| w.contains(&key)).then(|| {
                            let mut kept = kept.unwrap_or_default();
                            super::senders::add_rows(&mut kept, bucket, rows);
                            kept
                        });
                        value_write.execute(params![group, source, field, value, day, sent, kept])?;
                    }
                }
            }
        }
    }
    tx.commit()
}

/// Add one beat's `report`, seen at `now_ms`, to what `group_id` has accumulated: every count summed, the
/// first and last seen times widened to take it in, and a field's type taken from the newest report. Beats of
/// one group commit in whatever order they reach the lock, so an older one can follow a newer. The wire's caps
/// hold here too: a field or key the table already holds the cap of is counted as dropped rather than added, so
/// the tables grow with the configuration and never with the traffic.
///
/// `deployed` is whether the report comes from a commit that runs what its group is deployed at. A step whose
/// declarations differ from those held starts its counts over from such a report, and is left out of any other:
/// during a rollout the workers still on the old configuration neither restart the new counts nor add to them. Rows
/// no route took count only from such a report, and the run of them starts over when `config` changes.
fn write_streams(tx: &Connection, streams: &Streams<'_>, now_ms: i64) -> rusqlite::Result<()> {
    let Streams {
        group_id,
        report,
        deployed,
        config,
    } = *streams;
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
    let bucket = super::senders::TIER.align(now_ms);
    let day = super::senders::day_of(bucket);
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
            super::senders::add_rows(rows, bucket, *n);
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
        let since_bucket = super::senders::TIER.align(since_ms);
        let since_day = super::senders::day_of(since_bucket);
        let since = |day_ms: i64, kept: &[u8]| -> i64 {
            super::senders::each_held(day_ms, kept)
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

    /// Every declared field of every Parser shape, with when its step last read rows, it was last present and it
    /// last failed: what a drift warning reads.
    pub(crate) fn declared_fields(&self) -> Result<Vec<DeclaredField>, StoreError> {
        let conn = self.conn.lock();
        let fields = conn
            .prepare(
                "SELECT f.group_id, f.pipeline, f.step, f.field, f.suggested, p.read_last_ms, f.present_last_ms, \
                     f.failed_last_ms, f.failing_since_ms \
                 FROM stream_fields f JOIN stream_parsers p \
                     USING (group_id, source, route, pipeline, step) \
                 WHERE f.declared = 1 \
                 ORDER BY f.group_id, f.pipeline, f.step, f.first_seen_ms, f.field",
            )?
            .query_map([], |row| {
                Ok(DeclaredField {
                    group_id: row.get(0)?,
                    pipeline: row.get(1)?,
                    step: row.get(2)?,
                    field: row.get(3)?,
                    declared: row.get(4)?,
                    read_last_ms: row.get(5)?,
                    present_last_ms: row.get(6)?,
                    failed_last_ms: row.get(7)?,
                    failing_since_ms: row.get(8)?,
                })
            })?
            .collect::<Result<_, _>>()?;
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

/// How long a declared field may go without a row that holds it, while its step reads rows, before it is gone; and
/// how far apart two failures may fall and still be one run of them. An hour of tallied batches is enough that a
/// field most rows hold is not missed by chance.
pub(crate) const DRIFT_WINDOW: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// One declared field of one Parser shape (`RegistryStore::declared_fields`). `None` where no window since the
/// store began keeping it said so.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeclaredField {
    pub(crate) group_id: String,
    pub(crate) pipeline: String,
    pub(crate) step: String,
    pub(crate) field: String,
    /// Its declared type.
    declared: String,
    /// When its step last read a row on this shape.
    pub(crate) read_last_ms: Option<i64>,
    pub(crate) present_last_ms: Option<i64>,
    pub(crate) failed_last_ms: Option<i64>,
    /// When the run of failures that ends at `failed_last_ms` began: no two of its failures fell further apart than
    /// [`DRIFT_WINDOW`].
    pub(crate) failing_since_ms: Option<i64>,
}

// -- logs ---------------------------------------------------------------------

/// The worker id a leader's own logs are kept under, where no worker of its own carries them.
const LEADER_LOGS: &str = "leader";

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

/// `GET /api/logs`'s query. Every filter is optional and absent means "any", so the bare path asks for the newest
/// of everything.
#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct LogsQuery {
    /// Comma-separated: `?level=warn,error`. Levels do not nest here, so an operator wanting both names both.
    ///
    /// One key rather than a repeated one because `Query` decodes through `serde_urlencoded`, which has no
    /// notion of a repeated key and refuses a sequence outright -- a refused request rather than a wrong answer.
    level: Option<String>,
    worker: Option<String>,
    group: Option<String>,
    class: Option<String>,
    /// Matched anywhere in the type, or the whole type with `typeExact=true`.
    r#type: Option<String>,
    type_exact: bool,
    service: Option<String>,
    /// The source whose lines are asked for, by the id its author gave it. A line is returned only when it is about
    /// every source, destination and pipeline asked for.
    source: Option<String>,
    /// The destination whose lines are asked for, by the id its author gave it.
    destination: Option<String>,
    /// The pipeline whose lines are asked for, by the id its author gave it.
    pipeline: Option<String>,
    /// Matched anywhere in the message.
    q: Option<String>,
    since_millis: Option<i64>,
    until_millis: Option<i64>,
    limit: Option<usize>,
    /// Page toward the oldest: rows below this id. Set from the previous page's `nextBefore`, never
    /// typed by an operator.
    before: Option<i64>,
    /// Page toward the newest: rows above this id. Set from `nextAfter`.
    after: Option<i64>,
}

/// How many rows one read answers with unless the caller asks for fewer.
const LOGS_PAGE: usize = 200;
/// The most one read will answer with. A page is rendered in a browser, and past this the cost lands on whatever
/// has to draw it rather than on the query, which stays flat to the row cap.
const LOGS_PAGE_MAX: usize = 1000;

/// One row of [`LogsResponse`]. `fields` is the delivered list of name/value pairs, passed through as JSON rather
/// than reshaped: what a call site said is what a reader indexes.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct LogRow {
    id: i64,
    at_millis: i64,
    worker_id: String,
    group: Option<String>,
    thread: Option<String>,
    level: String,
    class: Option<String>,
    r#type: String,
    service: Option<String>,
    message: String,
    fields: serde_json::Value,
}

/// What `GET /api/logs` serves: what the fleet's workers and this leader have said, newest first.
///
/// A leader writes its own under [`LEADER_LOGS`], whether or not a worker runs in the same process (design doc,
/// Observability).
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogsResponse {
    rows: Vec<LogRow>,
    /// What the caller asked for, after clamping, so a page that came back short is told apart from one cut off.
    limit: usize,
    /// How long a delivered message may be before the heartbeat cuts it (`heartbeat::MAX_TEXT_LEN`). A
    /// search cannot match past this, and a reader should say so rather than quietly find nothing.
    message_limit: usize,
    /// The cursor for "older", present only while a row exists below the page. Absent means these are the
    /// last rows the filter has.
    next_before: Option<i64>,
    /// The cursor for "newer", present only while a row exists above the page. Absent on the head, which a
    /// page reached with no cursor already is.
    next_after: Option<i64>,
    /// Every class and service a line can name, for a reader to narrow by.
    classes: &'static [&'static str],
    services: Vec<&'static str>,
}

#[cfg(test)]
mod logs_query_tests {
    use super::*;

    fn decode(query: &str) -> LogsQuery {
        let uri: axum::http::Uri = format!("http://leader/api/logs?{query}").parse().unwrap();
        Query::<LogsQuery>::try_from_uri(&uri)
            .unwrap_or_else(|e| panic!("{query:?} is not a query this endpoint accepts: {e}"))
            .0
    }

    /// Through the extractor a request actually uses, rather than by building the struct: `Query` decodes with
    /// `serde_urlencoded`, which has no notion of a repeated key, and a handler test that skips it would not
    /// notice a shape the wire cannot carry.
    #[test]
    fn several_severities_travel_as_one_comma_separated_key() {
        assert_eq!(decode("level=warn,error").level.as_deref(), Some("warn,error"));
        let query = decode("level=info&class=sources&type=poll&service=kafka");
        assert_eq!(
            (
                query.class.as_deref(),
                query.r#type.as_deref(),
                query.service.as_deref()
            ),
            (Some("sources"), Some("poll"), Some("kafka"))
        );
        assert!(decode("").level.is_none(), "the bare path asks for everything");
    }
}

/// One page of the log, of the rows the caller may read: an administrator every row, anyone else the rows filed under
/// a group they view (`RegistryStore::record_logs`). A row filed under no group is the leader's own, about
/// the whole fleet: its accounts, secrets and sign-ins among them.
pub(crate) async fn get_logs(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<LogsQuery>,
) -> Result<Envelope<LogsResponse>, Refusal> {
    let limit = query.limit.unwrap_or(LOGS_PAGE).clamp(1, LOGS_PAGE_MAX);
    let levels: Vec<String> = query
        .level
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    let before_id = query.before;
    let after_id = query.after;
    let registry = state.registry.clone();
    // Off the runtime's threads: this is a blocking read behind the same lock every heartbeat's write takes, and
    // at the row cap an unindexed search reads the whole table.
    let mut rows = blocking::<_, StoreError>(move || {
        let Some(store) = registry.series() else {
            return Ok(Vec::new());
        };
        let viewed = access.viewed();
        store.logs(
            &LogFilter {
                levels: &levels,
                worker_id: query.worker.as_deref(),
                group_id: query.group.as_deref(),
                filed: match &viewed {
                    _ if access.is_administrator() => Filed::Any,
                    None => Filed::InAGroup,
                    Some(groups) => Filed::In(groups),
                },
                class: query.class.as_deref(),
                r#type: query.r#type.as_deref(),
                type_exact: query.type_exact,
                service: query.service.as_deref(),
                about: [
                    ("source", &query.source),
                    ("destination", &query.destination),
                    ("pipeline", &query.pipeline),
                ]
                .into_iter()
                .filter_map(|(field, id)| Some((field, id.as_deref()?)))
                .collect(),
                message_contains: query.q.as_deref(),
                since_ms: query.since_millis,
                until_ms: query.until_millis,
                before_id,
                after_id,
            },
            limit + 1,
        )
    })
    .await?;

    // One row past the page: whether it came back is what tells a page cut short by `limit` from one that
    // ended on the last row, since both are the same length. A cursor offered on length alone steps onto an
    // empty page at either end.
    let more = rows.len() > limit;
    if more {
        // `more` and the extra row both belong to the edge the scan was limited on: the newest for an
        // `after_id` scan (fetched ascending, then reversed), the oldest for every other -- the bare,
        // cursor-less case included.
        if after_id.is_some() {
            rows.remove(0);
        } else {
            rows.pop();
        }
    }

    // `rows` is newest-first however it was fetched (`logs`'s doc). The edge a request arrived from
    // needs no test: a cursor came from an adjacent page, so that page still exists.
    let newest = rows.first().map(|r| r.id);
    let oldest = rows.last().map(|r| r.id);
    let (next_before, next_after) = if after_id.is_some() {
        (oldest, more.then_some(newest).flatten())
    } else {
        (
            more.then_some(oldest).flatten(),
            before_id.is_some().then_some(newest).flatten(),
        )
    };

    Ok(Envelope::ok(LogsResponse {
        rows: rows
            .into_iter()
            .map(|r| LogRow {
                id: r.id,
                at_millis: r.at_ms,
                worker_id: r.worker_id,
                group: r.group_id,
                thread: r.thread_name,
                level: r.level,
                class: r.class,
                r#type: r.r#type,
                service: r.service,
                message: r.message,
                // Stored as the delivered list; a row whose JSON will not parse carries an empty list rather
                // than failing the page it is one row of.
                fields: serde_json::from_str(&r.fields_json).unwrap_or(serde_json::Value::Array(Vec::new())),
            })
            .collect(),
        limit,
        message_limit: crate::heartbeat::MAX_TEXT_LEN,
        next_before,
        next_after,
        classes: crate::logs::levels::CLASSES,
        services: crate::logs::levels::services(),
    }))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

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
            let f = store.declared_fields().unwrap().remove(0);
            seen.push((f.read_last_ms, f.present_last_ms, f.failed_last_ms, f.failing_since_ms));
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
        assert_eq!(store.declared_fields().unwrap()[0].read_last_ms, Some(1_000));
        let mut undeclared = declared_window(0, 0);
        undeclared.parsers[0].fields.clear();
        store.record_streams("prod", &undeclared, true, None, 3_000).unwrap();
        assert!(store.declared_fields().unwrap().is_empty());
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
        store.maintain(later).unwrap();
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
            super::super::steps::upgrade_sqlite(&mut conn, "registry.db", &STEPS[..17]).unwrap();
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
            !super::super::steps::is_additive(STEPS[17]),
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
        let declared = store.declared_fields().unwrap().remove(0);
        assert_eq!(
            (
                declared.read_last_ms,
                declared.present_last_ms,
                declared.failing_since_ms
            ),
            (Some(1_000), Some(1_000), Some(1_000))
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
                .record_heartbeat(&HeartbeatRows {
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
                            group_id: "prod",
                            report: &report,
                            deployed: true,
                            config: None,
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
        beat(7, 1, r#"{"a":2}"#, 1_000);
        assert_eq!(polled(), vec![(0, 5.0)], "the repeat's points were not counted");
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
        beat(7, 2, r#"{"a":3}"#, 2_000);
        beat(8, 1, r#"{"a":4}"#, 3_000);
        assert_eq!(polled(), vec![(0, 15.0)]);
        assert_eq!(store.streams(0).unwrap().parsers[0].rows, 30);
    }

    /// Streams that will not write are left out, wholly, and the rest of the beat is recorded: they fail on what
    /// they hold, so refusing the beat would refuse the same window every time it came again.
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
            .record_heartbeat(&HeartbeatRows {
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
                        group_id: "prod",
                        report: &report,
                        deployed: true,
                        config: None,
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

    fn memory_store() -> RegistryStore {
        RegistryStore::open(Path::new(":memory:")).unwrap()
    }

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

        store.maintain(1).unwrap();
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

    fn temp_path(label: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("smeltr-series-test-{label}-{}-{n}.db", std::process::id()));
        cleanup(&path);
        path
    }

    fn cleanup(path: &Path) {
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
        store.record_heartbeat(&beat).unwrap();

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
                .record_heartbeat(&HeartbeatRows {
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
        store.maintain(now).unwrap();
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
        store.maintain(now).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::TenSeconds).unwrap(),
            vec![(Tier::TenSeconds.align(now - 5_000), 5.0)],
            "well within the 60-minute window, so it stays in the fine tier"
        );
    }

    #[test]
    fn a_rollup_sums_counters_into_the_coarse_tier_without_double_counting() {
        let store = memory_store();
        let coarse_bucket = Tier::OneMinute.align(-4_000_000);
        store
            .record_delta("smeltr_rows_polled_total", "k", coarse_bucket, 5.0)
            .unwrap();
        store
            .record_delta("smeltr_rows_polled_total", "k", coarse_bucket + 10_000, 7.0)
            .unwrap();

        store.maintain(0).unwrap();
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
        store.maintain(0).unwrap();
        assert_eq!(
            store.points("smeltr_rows_polled_total", "k", Tier::OneMinute).unwrap(),
            vec![(coarse_bucket, 12.0)],
            "a repeat rollup must not add the same points again"
        );
    }

    #[test]
    fn a_rollup_keeps_the_gauge_maximum_not_the_sum() {
        let store = memory_store();
        let coarse_bucket = Tier::OneMinute.align(-4_000_000);
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket, 3.0)
            .unwrap();
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket + 10_000, 9.0)
            .unwrap();
        store
            .record_gauge_max("smeltr_source_lag", "k", coarse_bucket + 20_000, 4.0)
            .unwrap();

        store.maintain(0).unwrap();
        assert_eq!(
            store.points("smeltr_source_lag", "k", Tier::OneMinute).unwrap(),
            vec![(coarse_bucket, 9.0)]
        );
    }

    /// A window read at a coarse width is the same peaks whether `maintain` has moved its buckets up yet or not.
    #[test]
    fn peaks_since_reads_a_gauge_at_a_coarse_width_across_the_tiers_it_still_lies_in() {
        let store = memory_store();
        let old = Tier::FiveMinutes.align(-4_000_000);
        let new = old + Tier::FiveMinutes.bucket_ms();
        for (at, lag) in [(old, 3.0), (old + 10_000, 9.0), (new, 5.0), (new + 70_000, 2.0)] {
            store.record_gauge_max("smeltr_source_lag", "k", at, lag).unwrap();
        }
        let before = store
            .peaks_since("smeltr_source_lag", Tier::FiveMinutes.bucket_ms(), old)
            .unwrap();
        assert_eq!(before, vec![("k".to_string(), vec![(old, 9.0), (new, 5.0)])]);

        store.maintain(0).unwrap();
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

        store.maintain(Tier::TenSeconds.retention_ms() + 1).unwrap();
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
            .maintain(Tier::OneMinute.retention_ms() + Tier::TenSeconds.retention_ms() + 1)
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

        store.maintain(Tier::FiveMinutes.retention_ms() + 1).unwrap();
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
        store.maintain(far_future).unwrap();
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
            .record_heartbeat(&HeartbeatRows {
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

    #[test]
    fn recording_latest_state_again_for_the_same_thread_replaces_it() {
        let store = memory_store();
        record_latest(&store, "reader-0", "old", Some(60), Some("c0ffee"), Some(99_000), 1);
        record_latest(&store, "reader-0", "new", None, None, None, 2);
        let rows = store.load_latest_state().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].report_json, "new");
        assert_eq!(rows[0].stop_after_unreachable_secs, None);
        assert_eq!(
            rows[0].commit, None,
            "every column the upsert writes, not only the report"
        );
        assert_eq!(rows[0].last_seen_ms, 2);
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
        store.maintain(2_000 + Tier::OneHour.retention_ms() + 1).unwrap();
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
        store.maintain(2_000 + Tier::OneHour.retention_ms() + 1).unwrap();
        assert_eq!(store.fact_spans(&["sourceBlocked"], "7", 0).unwrap().len(), 1);
        store.maintain(2_000 + YEAR_MS + 1).unwrap();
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
        store.maintain(2_000 + Tier::OneHour.retention_ms() + 1).unwrap();
        assert_eq!(store.facts_started(&fact()[0].0, 1_000).unwrap(), ["7"]);
        store.maintain(2_000 + YEAR_MS + 1).unwrap();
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
        store.maintain(2_000 + YEAR_MS).unwrap();
        assert_eq!(store.source_silences("g", "s", 0).unwrap(), [(2_500, 1_000)]);
        assert!(store.watches().unwrap().contains_key(&key));
        store.maintain(4_000 + YEAR_MS + 1).unwrap();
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

#[cfg(test)]
mod logs_endpoint_tests {
    use crate::leader::*;
    use std::sync::Arc;

    use store::Store;

    use super::*;

    fn state() -> AppState {
        AppState {
            store: Arc::new(Store::open(std::path::Path::new(":memory:"), &test_secret_key("logs")).unwrap()),
            registry: Arc::new(Registry::open(std::path::Path::new(":memory:")).unwrap()),
            captures: Arc::new(capture::Captures::default()),
            entitlements: Arc::new(Entitlements::default()),
            verify_limiter: Arc::new(VerifyLimiter::default()),
            expiries: Default::default(),
            throughput: Default::default(),
            deploy_checks: Default::default(),
            origin_hosts: Vec::new(),
            remote: Default::default(),
            updates: Default::default(),
            alerts: Default::default(),
            directives: Default::default(),
            log_levels: Default::default(),
            data_dir: std::env::temp_dir(),
        }
    }

    /// A line of `class` and `kind`.
    fn said(seq: u64, level: &str, (class, kind): (&str, &str), message: &str) -> crate::heartbeat::LogDto {
        crate::heartbeat::LogDto {
            seq,
            timestamp_ms: 1_000 + seq as i64,
            level: level.to_string(),
            class: Some(class.to_string()),
            r#type: kind.to_string(),
            service: None,
            site: String::new(),
            message: message.to_string(),
            thread: Some("main".to_string()),
            boot_id: None,
            fields: vec![(
                "subject".to_string(),
                crate::heartbeat::FieldValueDto::Str("orders".to_string()),
            )],
        }
    }

    async fn get(state: &AppState, query: LogsQuery) -> LogsResponse {
        read_as(state, access::Access::Administrator, query).await
    }

    async fn read_as(state: &AppState, access: access::Access, query: LogsQuery) -> LogsResponse {
        get_logs(State(state.clone()), axum::Extension(access), Query(query))
            .await
            .unwrap()
            .body
    }

    /// A line of the leader's own, naming `group` in its `group` field as an issue's line does.
    fn about(seq: u64, group: &str) -> crate::heartbeat::LogDto {
        let mut line = said(seq, "info", ("status", "cleared"), "an issue cleared");
        line.fields = vec![(
            "group".to_string(),
            crate::heartbeat::FieldValueDto::Str(group.to_string()),
        )];
        line
    }

    #[tokio::test]
    async fn a_viewer_reads_the_lines_filed_under_the_groups_they_view() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[said(0, "info", ("processes", "started"), "west")],
        );
        state.registry.record_logs(
            "w-2",
            7,
            Some("east"),
            &[said(0, "info", ("processes", "started"), "east")],
        );
        let leader = [
            about(0, "east"),
            said(1, "warn", ("accounts", "sign_in_refused"), "the fleet's own"),
        ];
        state.registry.record_logs(LEADER_LOGS, 1, None, &leader);
        let messages = |answer: LogsResponse| -> Vec<String> { answer.rows.into_iter().map(|r| r.message).collect() };

        let east = access::Access::Areas([("east".to_string(), access::Level::Viewer)].into());
        assert_eq!(
            messages(read_as(&state, east.clone(), LogsQuery::default()).await),
            ["an issue cleared", "east"],
            "the worker's line, and the leader's line naming east, filed under it"
        );
        assert_eq!(
            messages(get(&state, LogsQuery::default()).await).len(),
            4,
            "an administrator reads every line"
        );
        let agent = access::Access::Administrator.for_agent(access::AgentPermissions::default());
        assert_eq!(
            messages(read_as(&state, agent, LogsQuery::default()).await),
            ["an issue cleared", "east", "west"],
            "an administrator's agent reads every group, not the fleet's own lines"
        );
        let shared = access::Access::Areas([("shared".to_string(), access::Level::Deployer)].into());
        assert!(
            read_as(&state, shared, LogsQuery::default()).await.rows.is_empty(),
            "no group, no lines"
        );
    }

    #[tokio::test]
    async fn a_workers_logs_come_back_newest_first_with_their_fields() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[
                said(0, "info", ("processes", "started"), "worker starting"),
                said(1, "error", ("pipelines", "rows_rejected"), "a destination refused rows"),
            ],
        );

        let answer = get(&state, LogsQuery::default()).await;
        assert_eq!(answer.rows.len(), 2);
        assert_eq!(
            (answer.rows[0].class.as_deref(), answer.rows[0].r#type.as_str()),
            (Some("pipelines"), "rows_rejected"),
            "newest first"
        );
        assert_eq!(answer.rows[0].group.as_deref(), Some("west"));
        assert_eq!(answer.rows[0].worker_id, "w-1");
        // The fields pass through as delivered rather than reshaped, so what a call site said is what is indexed.
        assert_eq!(answer.rows[0].fields[0][0], "subject");
        assert_eq!(answer.rows[0].fields[0][1]["value"], "orders");
        // A reader is told where search stops, rather than quietly finding nothing past it.
        assert_eq!(answer.message_limit, crate::heartbeat::MAX_TEXT_LEN);
    }

    #[tokio::test]
    async fn the_query_narrows_and_the_limit_is_clamped_rather_than_refused() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[
                said(0, "info", ("processes", "started"), "worker starting"),
                said(1, "error", ("pipelines", "rows_rejected"), "a destination refused rows"),
            ],
        );

        let only_errors = get(
            &state,
            LogsQuery {
                level: Some("error".to_string()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(only_errors.rows.len(), 1);
        assert_eq!(only_errors.rows[0].level, "error");

        let by_class = get(
            &state,
            LogsQuery {
                class: Some("processes".to_string()),
                r#type: Some("art".to_string()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(by_class.rows.len(), 1);
        assert_eq!(by_class.rows[0].r#type, "started");

        // Asked for more than a page may carry, and told what it was given rather than refused.
        let huge = get(
            &state,
            LogsQuery {
                limit: Some(usize::MAX),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(huge.limit, LOGS_PAGE_MAX);
        // And zero is not a way to ask for nothing.
        let zero = get(
            &state,
            LogsQuery {
                limit: Some(0),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(zero.limit, 1);
    }

    /// A leader with no durable registry has no logs to serve, which is a state rather than a failure.
    #[tokio::test]
    async fn a_leader_with_no_durable_registry_answers_empty() {
        let state = AppState {
            registry: Arc::new(Registry::default()),
            ..state()
        };
        assert!(get(&state, LogsQuery::default()).await.rows.is_empty());
    }

    /// The pager, end to end: a page with rows below it offers `before`, following it offers `after`, and
    /// `after` reconstructs the page it was reached from.
    #[tokio::test]
    async fn walking_older_then_newer_reconstructs_the_page_it_started_from() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            None,
            &[
                said(0, "info", ("logs", "a"), "row 0"),
                said(1, "info", ("logs", "a"), "row 1"),
                said(2, "info", ("logs", "a"), "row 2"),
                said(3, "info", ("logs", "a"), "row 3"),
                said(4, "info", ("logs", "a"), "row 4"),
                said(5, "info", ("logs", "a"), "row 5"),
                said(6, "info", ("logs", "a"), "row 6"),
            ],
        );
        let msgs = |r: &LogsResponse| r.rows.iter().map(|row| row.message.clone()).collect::<Vec<_>>();

        let page1 = get(
            &state,
            LogsQuery {
                limit: Some(3),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&page1), ["row 6", "row 5", "row 4"]);
        assert!(page1.next_after.is_none(), "the head page has nothing newer to page to");
        let before = page1.next_before.expect("a full page may hold more below it");

        let page2 = get(
            &state,
            LogsQuery {
                limit: Some(3),
                before: Some(before),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&page2), ["row 3", "row 2", "row 1"]);
        let after = page2
            .next_after
            .expect("reached by a cursor, so a page above it exists");

        // Walking back up reconstructs page 1's rows exactly, `next_before` included: going older from here
        // is still possible, and nothing about paging newer changes that.
        let back = get(
            &state,
            LogsQuery {
                limit: Some(3),
                after: Some(after),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&back), msgs(&page1));
        assert_eq!(back.next_before, page1.next_before);
        // Exactly `limit` rows, the same shape it had going down, and nothing above it: the row fetched
        // past the page is what tells those apart.
        assert!(
            back.next_after.is_none(),
            "walked back to the head, so there is nothing newer to offer"
        );
    }

    /// The same question at the other end: a filter whose rows number exactly one page has nothing below it,
    /// which the page's own length cannot say.
    #[tokio::test]
    async fn a_page_that_ends_on_the_last_row_offers_nothing_older() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            3,
            None,
            &[
                said(0, "info", ("logs", "a"), "row 0"),
                said(1, "info", ("logs", "a"), "row 1"),
                said(2, "info", ("logs", "a"), "row 2"),
            ],
        );
        let page = get(
            &state,
            LogsQuery {
                limit: Some(3),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(page.rows.len(), 3);
        assert!(page.next_before.is_none() && page.next_after.is_none());
    }
}
