//! The metrics registry (design doc, Observability): one `Arc<Metrics>` per process, written through a
//! per-thread [`MetricsHandle`], read through cursors, one per subscriber. Writes are per batch or per instruction,
//! never per row. [`MetricsSource`] reads it back as an ordinary `Source`.
//!
//! A hot path writes through a [`Counter`] or [`FloatCounter`] it resolved once: the series' own total, shared with
//! the registry, so each write is one atomic add, with no lock and no key built. Every other write finds its series
//! under the registry's lock.

use crate::core::time::millis;
use crate::sync::Mutex;
use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::format::json::write_json_string;
use crate::io::{CommitMap, IoError, Source, SourceRecord};

/// A metric name plus its label set. Labels are structural -- pipeline, function, route, source, destination, thread --
/// never row data, so the key count is bounded by the topology.
#[derive(Clone, PartialEq, Eq, Debug, Hash)]
pub struct MetricKey {
    pub name: &'static str,
    pub labels: Vec<(&'static str, String)>,
}

impl MetricKey {
    fn new(name: &'static str, labels: &[(&'static str, &str)]) -> MetricKey {
        MetricKey {
            name,
            labels: labels.iter().map(|(k, v)| (*k, v.to_string())).collect(),
        }
    }
}

/// A `Counter` sums across writes; a `Gauge` is last-write-wins and always reports its current value. A
/// `FloatCounter` sums as a `Counter` does, for a total that is not a whole number, such as seconds spent.
#[derive(Clone, Copy, Debug)]
pub enum MetricValue {
    Counter(u64),
    FloatCounter(f64),
    Gauge(f64),
}

impl MetricValue {
    fn is_counter(&self) -> bool {
        matches!(self, MetricValue::Counter(_) | MetricValue::FloatCounter(_))
    }

    /// A counter's increase of nothing, which a reader may drop before one that moved.
    fn is_idle(&self) -> bool {
        matches!(self, MetricValue::Counter(0)) || matches!(self, MetricValue::FloatCounter(v) if *v == 0.0)
    }
}

/// One sample: what [`MetricsSource`] turns into one JSON row.
#[derive(Clone, Debug)]
pub struct MetricSample {
    pub key: MetricKey,
    pub value: MetricValue,
}

impl MetricSample {
    /// Tidy, not wide: `{"metric":"...", <label>:"...", ..., "value":N,"ts":N}`, every label a string field.
    fn write_json(&self, ts_millis: i64, out: &mut Vec<u8>) {
        out.push(b'{');
        out.extend_from_slice(b"\"metric\":");
        write_json_string(self.key.name.as_bytes(), out);
        for (k, v) in &self.key.labels {
            out.push(b',');
            write_json_string(k.as_bytes(), out);
            out.push(b':');
            write_json_string(v.as_bytes(), out);
        }
        out.extend_from_slice(b",\"value\":");
        match self.value {
            MetricValue::Counter(v) => write!(out, "{v}").unwrap(),
            MetricValue::FloatCounter(v) | MetricValue::Gauge(v) => write!(out, "{v}").unwrap(),
        }
        out.extend_from_slice(b",\"ts\":");
        write!(out, "{ts_millis}").unwrap();
        out.push(b'}');
    }
}

/// A counter series' total, shared by the registry and every handle to the series. Adding to it is all a write is.
#[derive(Clone, Default, Debug)]
pub(crate) struct Counter(Arc<AtomicU64>);

impl Counter {
    pub(crate) fn add(&self, delta: u64) {
        // Relaxed: a reader wants each total, never an order between series.
        self.0.fetch_add(delta, Ordering::Relaxed);
    }

    fn raise_to(&self, total: u64) {
        self.0.fetch_max(total, Ordering::Relaxed);
    }

    fn total(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// A [`Counter`] whose total is not a whole number, such as seconds spent. The total is an `f64`, held as its bits.
#[derive(Clone, Default, Debug)]
pub(crate) struct FloatCounter(Arc<AtomicU64>);

impl FloatCounter {
    pub(crate) fn add(&self, delta: f64) {
        if delta == 0.0 {
            return;
        }
        // It retries only when another write to this series completes between its load and its store.
        let _ = (self.0).try_update(Ordering::Relaxed, Ordering::Relaxed, |bits| {
            Some((f64::from_bits(bits) + delta).to_bits())
        });
    }

    fn total(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Relaxed))
    }
}

/// One series as the registry holds it: a counter's total shared with its handles, or a gauge's last value.
enum Series {
    Counter(Counter),
    FloatCounter(FloatCounter),
    Gauge(f64),
}

impl Series {
    fn counter() -> Series {
        Series::Counter(Counter::default())
    }

    fn float_counter() -> Series {
        Series::FloatCounter(FloatCounter::default())
    }

    fn value(&self) -> MetricValue {
        match self {
            Series::Counter(c) => MetricValue::Counter(c.total()),
            Series::FloatCounter(c) => MetricValue::FloatCounter(c.total()),
            Series::Gauge(g) => MetricValue::Gauge(*g),
        }
    }
}

/// The heartbeat's cursor, kept in the registry by name because it moves only once the window it read is off the
/// process's hands: in a supervisor once the leader has answered the beat, in a runtime once the report frame is on
/// the supervisor's pipe. A metrics source holds its own ([`Cursor`]).
pub const SUBSCRIBER_HEARTBEAT: &str = "heartbeat";

/// The supervisor's cursor for what it has sent its runtime to mirror, moved once the frame is on the pipe.
pub(crate) const SUBSCRIBER_MIRROR: &str = "mirror";

/// Where one subscriber has read the registry to: each counter's total as of its last move. Gauges need none.
pub type Cursor = HashMap<MetricKey, MetricValue>;

/// The process-wide registry. Counters are monotonic and never reset by a read: each subscriber remembers what it
/// last took and gets the difference, so any number of subscribers coexist. A named cursor moves once its delivery
/// has landed, so a failed delivery there loses nothing; a metrics source's own cursor moves on the read.
#[derive(Default)]
pub struct Metrics {
    values: Mutex<HashMap<MetricKey, Series>>,
    /// The named cursors, each moved only once its delivery has landed.
    cursors: Mutex<HashMap<String, Cursor>>,
    /// What another process of this worker recorded and sent here ([`Metrics::mirror`]). A metrics source and the
    /// metrics endpoint read it beside `values`; no named cursor does, so it is never reported onward and the leader
    /// hears each series once, from the process that owns it.
    mirrored: Mutex<HashMap<MetricKey, MetricValue>>,
}

impl Metrics {
    pub fn new() -> Metrics {
        Metrics::default()
    }

    /// Add `delta` to `name{labels}`. A no-op on a name already used as a `Gauge`: mixing kinds is a caller bug, and it
    /// degrades rather than aborts. A `delta` of 0 returns before the lock, since hot paths make it per batch for every
    /// idle route; [`Metrics::start`] is what starts a series at 0.
    pub fn incr(&self, name: &'static str, labels: &[(&'static str, &str)], delta: u64) {
        if delta == 0 {
            return;
        }
        self.with_counter(name, labels, |c| c.add(delta));
    }

    /// The handle to counter `name{labels}`, starting the series at 0 if nothing has written it. On a name already
    /// used as another kind, a handle to no series, whose writes no reader sees, as [`Metrics::incr`] degrades.
    pub(crate) fn counter(&self, name: &'static str, labels: &[(&'static str, &str)]) -> Counter {
        let mut handle = Counter::default();
        self.with_counter(name, labels, |c| handle = c.clone());
        handle
    }

    /// [`Metrics::counter`] for a total that is not a whole number.
    pub(crate) fn float_counter(&self, name: &'static str, labels: &[(&'static str, &str)]) -> FloatCounter {
        let mut handle = FloatCounter::default();
        self.with_float_counter(name, labels, |c| handle = c.clone());
        handle
    }

    /// Run `write` on counter `name{labels}` under the lock, starting the series at 0 if nothing has written it. A
    /// write that keeps no handle needs no clone of the counter, so none is made. `write` is not run for a name
    /// already used as another kind.
    fn with_counter(&self, name: &'static str, labels: &[(&'static str, &str)], write: impl FnOnce(&Counter)) {
        let key = MetricKey::new(name, labels);
        if let Series::Counter(c) = self.values.lock().entry(key).or_insert_with(Series::counter) {
            write(c);
        }
    }

    /// [`Metrics::with_counter`] for a total that is not a whole number.
    fn with_float_counter(
        &self,
        name: &'static str,
        labels: &[(&'static str, &str)],
        write: impl FnOnce(&FloatCounter),
    ) {
        let key = MetricKey::new(name, labels);
        if let Series::FloatCounter(c) = self.values.lock().entry(key).or_insert_with(Series::float_counter) {
            write(c);
        }
    }

    /// Raise counter `name{labels}` to `total`, a count something else keeps for the life of this process. A total
    /// below what it holds changes nothing, so the counter never falls. A no-op on a name already used as another
    /// kind.
    pub(crate) fn count_to(&self, name: &'static str, labels: &[(&'static str, &str)], total: u64) {
        self.with_counter(name, labels, |c| c.raise_to(total));
    }

    /// Add `seconds` to `name{labels}`, as [`Metrics::incr`] adds a whole number. A no-op on a name already used as
    /// another kind.
    fn incr_seconds(&self, name: &'static str, labels: &[(&'static str, &str)], seconds: f64) {
        if seconds == 0.0 {
            return;
        }
        self.with_float_counter(name, labels, |c| c.add(seconds));
    }

    /// Start counter `name{labels}` at 0 if nothing has written it, so it reports 0 rather than nothing until it first
    /// moves. Once, where the series is known to exist: a thread's start, not its hot path.
    fn start(&self, name: &'static str, labels: &[(&'static str, &str)]) {
        self.with_counter(name, labels, |_| {});
    }

    /// Set `name{labels}` to `value`, overwriting whatever was there.
    pub(crate) fn gauge(&self, name: &'static str, labels: &[(&'static str, &str)], value: f64) {
        let key = MetricKey::new(name, labels);
        self.values.lock().insert(key, Series::Gauge(value));
    }

    /// Every current sample, cursors untouched.
    pub fn snapshot(&self) -> Vec<MetricSample> {
        self.values
            .lock()
            .iter()
            .map(|(key, series)| MetricSample {
                key: key.clone(),
                value: series.value(),
            })
            .collect()
    }

    /// Every counter's increase since `subscriber` last committed, plus every gauge's current value. The cursor moves
    /// only in [`Metrics::commit_delta`], once the samples have landed somewhere.
    pub fn peek_delta(&self, subscriber: &str) -> Vec<MetricSample> {
        let values = self.values.lock();
        let cursors = self.cursors.lock();
        delta(read(&values), cursors.get(subscriber))
    }

    /// Advance `subscriber`'s cursor past `delivered`. Anything not named stays owed.
    pub(crate) fn commit_delta(&self, subscriber: &str, delivered: &[MetricSample]) {
        let mut cursors = self.cursors.lock();
        advance(cursors.entry(subscriber.to_string()).or_default(), delivered);
    }

    /// Forget every key whose `thread` label names a thread not in `live`, and answer how many went.
    ///
    /// Values and the named cursors together. A thread id is positional -- `reader-0`, `transform-0`, `egress-0` --
    /// so a later deployment reuses it. Dropping a key's value while a cursor still remembered its old total would
    /// make the reused key report nothing until it climbed back past that total, since [`Metrics::peek_delta`]
    /// subtracts the cursor and saturates at zero. A cursor a metrics source holds is out of reach here: after a
    /// retirement, that source reads a reused key low until it climbs back past the total the cursor remembers.
    ///
    /// Orphans only, and never a running thread's. Every sample carries a `thread` label, so retiring a stopping
    /// deployment's own threads would empty the registry on each redeploy -- the reset that having one registry per
    /// process exists to stop. What is left behind is a thread the new deployment has no counterpart for: a reader
    /// for a source that was deleted, a pool thread past a lowered `thread_limit`. Their series would otherwise
    /// report on every heartbeat forever.
    #[cfg(test)]
    pub(crate) fn retire_threads_except(&self, live: &[&str]) -> usize {
        let live: std::collections::HashSet<&str> = live.iter().copied().collect();
        let orphan = |key: &MetricKey| {
            key.labels
                .iter()
                .any(|(k, v)| *k == THREAD_LABEL && !live.contains(v.as_str()))
        };

        // One lock order everywhere: values, then cursors.
        let mut values = self.values.lock();
        let mut cursors = self.cursors.lock();
        let before = values.len();
        values.retain(|key, _| !orphan(key));
        for seen in cursors.values_mut() {
            seen.retain(|key, _| !orphan(key));
        }
        before - values.len()
    }

    /// Fold in samples another process read out of its own registry: a counter's increase adds, a gauge replaces.
    pub(crate) fn mirror(&self, samples: impl IntoIterator<Item = MetricSample>) {
        let mut mirrored = self.mirrored.lock();
        for sample in samples {
            let held = mirrored.entry(sample.key).or_insert(MetricValue::Counter(0));
            match (held, sample.value) {
                (MetricValue::Counter(total), MetricValue::Counter(more)) => *total += more,
                (MetricValue::FloatCounter(total), MetricValue::FloatCounter(more)) => *total += more,
                (held, value) => *held = value,
            }
        }
    }

    /// [`Metrics::snapshot`] over what this process mirrors: each counter's total since this process started
    /// mirroring it.
    pub(crate) fn snapshot_mirrored(&self) -> Vec<MetricSample> {
        delta(read_mirrored(&self.mirrored.lock()), None)
    }

    /// Drop the mirrored gauges, once the process that sent them is gone, since nothing now says what they measured.
    /// Its counters stay, and the next process's counts add to them: a total this process reports, alone or summed
    /// with its own share, then never falls, which Prometheus would read as a reset and count again.
    pub(crate) fn forget_mirrored(&self) {
        self.mirrored.lock().retain(|_, value| value.is_counter());
    }

    /// [`Metrics::take_delta`] over what this process mirrors rather than what it recorded.
    #[cfg(test)]
    pub(crate) fn take_mirrored_delta(&self, cursor: &mut Cursor) -> Vec<MetricSample> {
        let out = delta(read_mirrored(&self.mirrored.lock()), Some(cursor));
        advance(cursor, &out);
        out
    }

    /// Read and move a cursor the caller holds, for a subscriber that never learns whether delivery succeeded
    /// (`MetricsSource`). The cursor is the caller's alone, so no other subscriber moves it between the read and the
    /// move.
    pub fn take_delta(&self, cursor: &mut Cursor) -> Vec<MetricSample> {
        let out = delta(read(&self.values.lock()), Some(cursor));
        advance(cursor, &out);
        out
    }
}

/// Every counter's increase past `seen`, 0 included, plus every gauge's current value. With no cursor, a counter's
/// increase is its whole total. An unmoved counter reports 0 so a reader can tell idle from silent: only a process
/// that stopped reporting leaves a gap.
fn delta<'a>(
    values: impl ExactSizeIterator<Item = (&'a MetricKey, MetricValue)>,
    seen: Option<&Cursor>,
) -> Vec<MetricSample> {
    let mut out = Vec::with_capacity(values.len());
    for (key, value) in values {
        let last = seen.and_then(|s| s.get(key));
        let sampled = match value {
            MetricValue::Gauge(g) => MetricValue::Gauge(g),
            MetricValue::Counter(total) => match last {
                Some(MetricValue::Counter(last)) => MetricValue::Counter(total.saturating_sub(*last)),
                _ => MetricValue::Counter(total),
            },
            MetricValue::FloatCounter(total) => match last {
                Some(MetricValue::FloatCounter(last)) => MetricValue::FloatCounter((total - last).max(0.0)),
                _ => MetricValue::FloatCounter(total),
            },
        };
        out.push(MetricSample {
            key: key.clone(),
            value: sampled,
        });
    }
    out
}

/// Each series' current value.
fn read(values: &HashMap<MetricKey, Series>) -> impl ExactSizeIterator<Item = (&MetricKey, MetricValue)> {
    values.iter().map(|(key, series)| (key, series.value()))
}

/// Each mirrored series' value, as [`read`] gives this process's own.
fn read_mirrored(values: &HashMap<MetricKey, MetricValue>) -> impl ExactSizeIterator<Item = (&MetricKey, MetricValue)> {
    values.iter().map(|(key, value)| (key, *value))
}

/// Move `seen` past every counter in `delivered`.
fn advance(seen: &mut Cursor, delivered: &[MetricSample]) {
    for sample in delivered {
        let held = seen.entry(sample.key.clone());
        match sample.value {
            MetricValue::Counter(reported) => match held.or_insert(MetricValue::Counter(0)) {
                MetricValue::Counter(total) => *total += reported,
                other => *other = MetricValue::Counter(reported),
            },
            MetricValue::FloatCounter(reported) => match held.or_insert(MetricValue::FloatCounter(0.0)) {
                MetricValue::FloatCounter(total) => *total += reported,
                other => *other = MetricValue::FloatCounter(reported),
            },
            MetricValue::Gauge(_) => {}
        }
    }
}

/// One thread's view of the registry. Every sample written through it carries a `thread` label.
#[derive(Clone)]
pub struct MetricsHandle {
    registry: Arc<Metrics>,
    thread: Arc<str>,
}

impl MetricsHandle {
    pub fn new(registry: Arc<Metrics>, thread: impl AsRef<str>) -> MetricsHandle {
        MetricsHandle {
            registry,
            thread: Arc::from(thread.as_ref()),
        }
    }

    pub fn registry(&self) -> &Arc<Metrics> {
        &self.registry
    }

    pub(crate) fn incr(&self, name: &'static str, labels: &[(&'static str, &str)], delta: u64) {
        self.registry.incr(name, &self.with_thread(labels), delta);
    }

    pub(crate) fn start(&self, name: &'static str, labels: &[(&'static str, &str)]) {
        self.registry.start(name, &self.with_thread(labels));
    }

    pub(crate) fn counter(&self, name: &'static str, labels: &[(&'static str, &str)]) -> Counter {
        self.registry.counter(name, &self.with_thread(labels))
    }

    pub(crate) fn float_counter(&self, name: &'static str, labels: &[(&'static str, &str)]) -> FloatCounter {
        self.registry.float_counter(name, &self.with_thread(labels))
    }

    pub(crate) fn incr_seconds(&self, name: &'static str, labels: &[(&'static str, &str)], seconds: f64) {
        self.registry.incr_seconds(name, &self.with_thread(labels), seconds);
    }

    pub(crate) fn gauge(&self, name: &'static str, labels: &[(&'static str, &str)], value: f64) {
        self.registry.gauge(name, &self.with_thread(labels), value);
    }

    fn with_thread<'a>(&'a self, labels: &[(&'static str, &'a str)]) -> Vec<(&'static str, &'a str)> {
        let mut out = Vec::with_capacity(labels.len() + 1);
        out.extend_from_slice(labels);
        out.push((THREAD_LABEL, &self.thread));
        out
    }
}

/// The label `MetricsHandle` stamps on everything it writes.
pub(crate) const THREAD_LABEL: &str = "thread";

/// The label that names a route beside its `route` label, its id (`Subjects::resolve`).
const ROUTE_NAME_LABEL: &str = "route_name";

/// Config for the smeltr metrics source (`io::settings::SourceKind::Metrics`).
#[derive(Clone, Copy, Debug)]
pub struct MetricsSourceConfig {
    /// How long to accumulate before draining a window of samples.
    pub bucket: Duration,
}

/// An ordinary `Source` whose "waiting for data" is a wall clock.
pub struct MetricsSource {
    metrics: std::sync::Arc<Metrics>,
    /// Where this source has read to. Its own: any number of metrics sources in one process, a capture's included,
    /// each read every count. Its first poll carries what the process has counted since it started.
    cursor: Cursor,
    /// The same, over what the registry mirrors from the worker's other process.
    mirrored: Cursor,
    bucket: Duration,
    /// `None` until the first poll, which is due immediately.
    last_drain: Option<Instant>,
    /// Its deployment is stopping: what it counted since its last poll is owed now, and dies with the runtime unless
    /// a poll carries it ([`Source::stop_taking`]).
    stopping: bool,
    next_offset: i64,
    /// A fixed synthetic `__source.topic`, so a route can select metrics rows like any other source's.
    topic: std::sync::Arc<str>,
    /// What a record's labels name its subjects by.
    subjects: Arc<Subjects>,
}

/// The author's own names for what a deployment numbers by position, indexed by that position: `SourceId`, `DestId`,
/// `PipelineConfig::id`, and within a pipeline the `FunctionId` (`PipelineConfig::step_ids`). Built from the same
/// compiled topology that produced every id the deployment labels a metric with.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Subjects {
    pub(crate) sources: Vec<String>,
    pub(crate) destinations: Vec<String>,
    pub(crate) pipelines: Vec<String>,
    pub(crate) steps: Vec<Vec<String>>,
    /// Each route's `RouteConfig::name` by its id.
    #[serde(default)]
    pub(crate) routes: std::collections::HashMap<String, String>,
}

impl Subjects {
    /// Rewrite every `source`/`destination`/`pipeline`/`function` label from its positional id to the author's
    /// name. A `function` resolves through its own pipeline's steps, so `pipeline` is read while still positional
    /// and rewritten last. A capture's thread labels by name already, since its source may be in no deployment.
    ///
    /// A `route` label keeps the route's id, which outlives a rename, and gains [`ROUTE_NAME_LABEL`] beside it.
    pub(crate) fn resolve<K: AsRef<str> + From<&'static str>>(&self, labels: &mut Vec<(K, String)>) {
        if labels
            .iter()
            .any(|(k, v)| k.as_ref() == THREAD_LABEL && v == crate::worker::capture::cold::CAPTURE_LABEL)
        {
            return;
        }
        let steps = labels
            .iter()
            .find(|(k, _)| k.as_ref() == "pipeline")
            .and_then(|(_, v)| v.parse::<usize>().ok())
            .and_then(|i| self.steps.get(i))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for (key, value) in labels.iter_mut() {
            let names = match key.as_ref() {
                "source" => &self.sources[..],
                "destination" => &self.destinations[..],
                "function" => steps,
                _ => continue,
            };
            *value = resolve_subject(names, value);
        }
        for (key, value) in labels.iter_mut() {
            if key.as_ref() == "pipeline" {
                *value = resolve_subject(&self.pipelines, value);
            }
        }
        let named = labels.iter().any(|(k, _)| k.as_ref() == ROUTE_NAME_LABEL);
        let route = labels.iter().find(|(k, _)| k.as_ref() == "route");
        if let Some(name) = route.and_then(|(_, id)| self.routes.get(id)).filter(|_| !named) {
            labels.push((ROUTE_NAME_LABEL.into(), name.clone()));
        }
    }
}

/// `value` as an index into `names`, or `value` unchanged if it is not one -- a config edit that deletes or reorders
/// an unrelated source or destination must not silently re-attribute another one's durable history to it
/// (`config_file::load::index_by_id` assigns ids positionally, by enumeration order).
///
/// The fallback covers a label already carrying a name rather than an id, so a subject this does not recognize
/// still reaches its reader rather than being dropped.
fn resolve_subject(names: &[String], value: &str) -> String {
    match value.parse::<usize>().ok().and_then(|i| names.get(i)) {
        Some(name) => name.clone(),
        None => value.to_string(),
    }
}

/// The `__source.topic` value every `MetricsSource` record carries.
const METRICS_TOPIC: &str = "__smeltr_metrics";

impl MetricsSource {
    pub fn new(metrics: std::sync::Arc<Metrics>, config: MetricsSourceConfig) -> MetricsSource {
        MetricsSource {
            metrics,
            cursor: Cursor::default(),
            mirrored: Cursor::default(),
            bucket: config.bucket,
            last_drain: None,
            stopping: false,
            next_offset: 0,
            topic: std::sync::Arc::from(METRICS_TOPIC),
            subjects: Arc::default(),
        }
    }

    /// `self`, labeling each record's subjects by the names in `subjects`.
    pub(crate) fn with_subjects(mut self, subjects: Arc<Subjects>) -> MetricsSource {
        self.subjects = subjects;
        self
    }
}

impl Source for MetricsSource {
    /// Empty until the bucket has elapsed: an ordinary empty poll.
    ///
    /// Waiting out the bucket is this source's "waiting for data", so it is spent inside the call like any other
    /// source's blocking poll. Returning empty the moment the bucket has not elapsed would hand the reader thread
    /// straight back a turn it has no wait of its own to take, and spin a core for the life of the deployment.
    fn poll_batch(
        &mut self,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        if let Some(last) = self.last_drain {
            let waited = last.elapsed();
            if waited < self.bucket {
                std::thread::sleep((self.bucket - waited).min(timeout));
                // The caller's budget was the shorter of the two: give it back the empty poll it asked for.
                if last.elapsed() < self.bucket {
                    return Ok(Vec::new());
                }
            }
        }
        self.last_drain = Some(Instant::now());

        let ts_millis = SystemTime::now().duration_since(UNIX_EPOCH).map(millis).unwrap_or(0);

        // Samples past `max_rows`/`max_bytes` stay owed: a cursor moves past only what a batch carries.
        let mut out = crate::io::RecordChunkBuilder::new();
        let mut bytes = 0usize;
        // What this process recorded, then what the worker's other process did: one worker, one stream.
        let own = delta(read(&self.metrics.values.lock()), Some(&self.cursor));
        let mirrored = delta(read_mirrored(&self.metrics.mirrored.lock()), Some(&self.mirrored));
        let mut samples: Vec<(bool, MetricSample)> = own
            .into_iter()
            .map(|s| (false, s))
            .chain(mirrored.into_iter().map(|s| (true, s)))
            .collect();
        // Idle counters go last, so a cutoff leaves out a 0 before it leaves out a count.
        samples.sort_by_key(|(_, s)| s.value.is_idle());
        let moved = |s: &MetricSample| s.value.is_counter() && !s.value.is_idle();
        let owed = samples.iter().filter(|(_, s)| moved(s)).count();
        let (mut sent, mut sent_mirrored) = (Vec::new(), Vec::new());
        for (is_mirrored, sample) in samples {
            if out.len() >= max_rows {
                break;
            }
            let mut labeled = sample.clone();
            self.subjects.resolve(&mut labeled.key.labels);
            let mut raw = Vec::new();
            labeled.write_json(ts_millis, &mut raw);
            if !out.is_empty() && bytes + raw.len() > max_bytes {
                break;
            }
            bytes += raw.len();
            out.push(&raw, self.next_offset, 0, self.topic.clone(), None);
            self.next_offset += 1;
            if is_mirrored {
                sent_mirrored.push(sample)
            } else {
                sent.push(sample)
            }
        }
        // A count the cutoff left out is polled again at once, not at the next bucket: the cut falls on the same keys
        // every time, and waiting would starve them. A gauge or an idle counter left out owes nothing.
        if sent.iter().chain(&sent_mirrored).filter(|s| moved(s)).count() < owed {
            self.last_drain = None;
        }
        advance(&mut self.cursor, &sent);
        advance(&mut self.mirrored, &sent_mirrored);
        Ok(out.finish())
    }

    /// Nothing upstream to acknowledge.
    fn commit(&mut self, _offsets: &CommitMap) -> Result<(), IoError> {
        Ok(())
    }

    /// It holds what was counted since its last poll until a poll carries it, so it is polled again at once. The
    /// deployment stops it after every other source, so that poll carries their last counts too.
    fn stop_taking(&mut self) -> bool {
        if !self.stopping {
            self.stopping = true;
            self.last_drain = None;
        }
        self.last_drain.is_none()
    }
}

pub(crate) mod exposition;

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;

    fn value_of(m: &Metrics, name: &'static str, labels: &[(&'static str, &str)]) -> Option<MetricValue> {
        let key = MetricKey::new(name, labels);
        m.snapshot().into_iter().find(|s| s.key == key).map(|s| s.value)
    }

    #[test]
    fn resolve_subject_returns_the_authors_name_for_an_id_in_range_and_the_raw_value_otherwise() {
        let names = vec!["orders-west".to_string(), "orders-east".to_string()];
        assert_eq!(resolve_subject(&names, "0"), "orders-west");
        assert_eq!(resolve_subject(&names, "1"), "orders-east");
        // Past what this deployment knows: kept, not dropped.
        assert_eq!(resolve_subject(&names, "5"), "5");
        // Not a positional id at all: passed through unchanged.
        assert_eq!(resolve_subject(&names, "orders-west"), "orders-west");
    }

    #[test]
    fn incr_creates_and_sums_a_counter() {
        let m = Metrics::new();
        m.incr("rows_in", &[("source", "a")], 3);
        m.incr("rows_in", &[("source", "a")], 4);
        assert!(matches!(
            value_of(&m, "rows_in", &[("source", "a")]),
            Some(MetricValue::Counter(7))
        ));
    }

    #[test]
    fn different_labels_are_different_series() {
        let m = Metrics::new();
        m.incr("rows_in", &[("source", "a")], 1);
        m.incr("rows_in", &[("source", "b")], 5);
        assert!(matches!(
            value_of(&m, "rows_in", &[("source", "a")]),
            Some(MetricValue::Counter(1))
        ));
        assert!(matches!(
            value_of(&m, "rows_in", &[("source", "b")]),
            Some(MetricValue::Counter(5))
        ));
    }

    #[test]
    fn gauge_is_last_write_wins() {
        let m = Metrics::new();
        m.gauge("queue_depth", &[], 3.0);
        m.gauge("queue_depth", &[], 1.0);
        assert!(matches!(
            value_of(&m, "queue_depth", &[]),
            Some(MetricValue::Gauge(v)) if v == 1.0
        ));
    }

    #[test]
    fn a_read_reports_a_delta_without_resetting_the_counter() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);
        m.gauge("queue_depth", &[], 2.0);

        let mut s = Cursor::default();
        let read = m.take_delta(&mut s);
        assert_eq!(read.len(), 2);

        // The stored counter still holds the running total, not zero.
        assert!(matches!(value_of(&m, "rows_in", &[]), Some(MetricValue::Counter(10))));
        assert!(matches!(
            value_of(&m, "queue_depth", &[]),
            Some(MetricValue::Gauge(v)) if v == 2.0
        ));
    }

    #[test]
    fn a_read_reflects_only_writes_since_that_subscribers_last_read() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);
        let mut s = Cursor::default();
        m.take_delta(&mut s);
        m.incr("rows_in", &[], 3);
        let second = m.take_delta(&mut s);
        let sample = second.iter().find(|s| s.key.name == "rows_in").unwrap();
        assert!(matches!(sample.value, MetricValue::Counter(3)));
    }

    #[test]
    fn subscribers_do_not_consume_each_others_increments() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);

        let (mut a, mut b) = (Cursor::default(), Cursor::default());
        let read_a = m.take_delta(&mut a);
        let read_b = m.take_delta(&mut b);
        assert!(matches!(read_a[0].value, MetricValue::Counter(10)));
        assert!(matches!(read_b[0].value, MetricValue::Counter(10)));

        // And each moves on independently from there.
        m.incr("rows_in", &[], 4);
        let a2 = m.take_delta(&mut a);
        assert!(matches!(a2[0].value, MetricValue::Counter(4)));
    }

    #[test]
    fn an_unchanged_counter_reports_zero_beside_the_gauge() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);
        m.gauge("queue_depth", &[], 2.0);
        let mut s = Cursor::default();
        m.take_delta(&mut s);

        let second = m.take_delta(&mut s);
        assert_eq!(second.len(), 2);
        let rows = second.iter().find(|s| s.key.name == "rows_in").unwrap();
        assert!(matches!(rows.value, MetricValue::Counter(0)));
    }

    /// A handle and `incr` write one series, and so do two handles to it.
    #[test]
    fn a_handle_writes_the_series_incr_writes() {
        let m = Metrics::new();
        let labels = [("pipeline", "0")];
        let (first, second) = (m.counter("rows_in", &labels), m.counter("rows_in", &labels));
        first.add(3);
        second.add(4);
        m.incr("rows_in", &labels, 5);
        assert!(matches!(
            value_of(&m, "rows_in", &labels),
            Some(MetricValue::Counter(12))
        ));

        let seconds = m.float_counter("seconds", &labels);
        seconds.add(0.25);
        m.incr_seconds("seconds", &labels, 0.5);
        assert!(matches!(value_of(&m, "seconds", &labels), Some(MetricValue::FloatCounter(s)) if s == 0.75));
    }

    /// Resolving a handle starts its series at 0, and an increase of 0 through it moves nothing.
    #[test]
    fn resolving_a_handle_starts_its_series_at_zero() {
        let m = Metrics::new();
        let (count, seconds) = (m.counter("rows_in", &[]), m.float_counter("seconds", &[]));
        count.add(0);
        seconds.add(0.0);
        assert!(matches!(value_of(&m, "rows_in", &[]), Some(MetricValue::Counter(0))));
        assert!(matches!(value_of(&m, "seconds", &[]), Some(MetricValue::FloatCounter(s)) if s == 0.0));
    }

    /// A handle to a name another kind holds writes no series, and the series it found is left as it is.
    #[test]
    fn a_handle_on_another_kinds_name_writes_nowhere() {
        let m = Metrics::new();
        m.gauge("depth", &[], 2.0);
        m.incr_seconds("seconds", &[], 1.0);
        m.counter("depth", &[]).add(5);
        m.float_counter("depth", &[]).add(5.0);
        m.counter("seconds", &[]).add(5);
        assert!(matches!(value_of(&m, "depth", &[]), Some(MetricValue::Gauge(g)) if g == 2.0));
        assert!(matches!(value_of(&m, "seconds", &[]), Some(MetricValue::FloatCounter(s)) if s == 1.0));
        assert_eq!(m.snapshot().len(), 2);
    }

    /// A thread's handle writes its series under the thread's label.
    #[test]
    fn a_threads_handle_carries_its_thread() {
        let registry = Arc::new(Metrics::new());
        MetricsHandle::new(registry.clone(), "transform-3")
            .counter("rows_in", &[("pipeline", "0")])
            .add(2);
        let labels = [("pipeline", "0"), (THREAD_LABEL, "transform-3")];
        assert!(matches!(
            value_of(&registry, "rows_in", &labels),
            Some(MetricValue::Counter(2))
        ));
    }

    /// A write through a handle takes no lock: it completes while another thread holds the registry's.
    #[test]
    fn a_handle_writes_while_the_registry_is_locked() {
        let m = Arc::new(Metrics::new());
        let counter = m.counter("rows_in", &[]);
        let held = m.values.lock();
        let (done, written) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            counter.add(1);
            done.send(()).unwrap();
        });
        written
            .recv_timeout(Duration::from_secs(10))
            .expect("the write waited on the registry's lock");
        drop(held);
        assert!(matches!(value_of(&m, "rows_in", &[]), Some(MetricValue::Counter(1))));
    }

    /// Reads taken while handles write report every increase once: their deltas add up to the total.
    #[test]
    fn reads_beside_handle_writes_report_each_increase_once() {
        const WRITERS: u64 = 4;
        const WRITES: u64 = 20_000;
        let m = Arc::new(Metrics::new());
        let writers: Vec<_> = (0..WRITERS)
            .map(|t| {
                let counter = MetricsHandle::new(m.clone(), format!("transform-{t}")).counter("rows_in", &[]);
                std::thread::spawn(move || (0..WRITES).for_each(|_| counter.add(1)))
            })
            .collect();
        let mut cursor = Cursor::default();
        let mut read = 0;
        let take = |cursor: &mut Cursor| -> u64 {
            (m.take_delta(cursor).iter())
                .map(|s| match s.value {
                    MetricValue::Counter(n) => n,
                    _ => 0,
                })
                .sum()
        };
        while !writers.iter().all(|w| w.is_finished()) {
            read += take(&mut cursor);
        }
        for writer in writers {
            writer.join().unwrap();
        }
        read += take(&mut cursor);
        assert_eq!(read, WRITERS * WRITES);
    }

    #[test]
    fn a_zero_delta_is_a_no_op_and_start_begins_a_series_at_zero() {
        let m = Metrics::new();
        m.incr("rows_in", &[("source", "a")], 0);
        assert!(value_of(&m, "rows_in", &[("source", "a")]).is_none());

        m.start("rows_in", &[("source", "a")]);
        let read = m.take_delta(&mut Cursor::default());
        assert!(matches!(
            read[..],
            [MetricSample {
                value: MetricValue::Counter(0),
                ..
            }]
        ));

        m.incr("rows_in", &[("source", "a")], 5);
        m.start("rows_in", &[("source", "a")]);
        assert!(matches!(
            value_of(&m, "rows_in", &[("source", "a")]),
            Some(MetricValue::Counter(5))
        ));
    }

    /// Past the row budget a drain drops samples, and an idle counter goes before one that moved.
    #[test]
    fn a_full_drain_drops_idle_counters_before_moving_ones() {
        let m = Arc::new(Metrics::new());
        for source in ["a", "b", "c"] {
            m.start("rows_in", &[("source", source)]);
        }
        m.incr("rows_in", &[("source", "moved")], 5);
        let mut source = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let rows = source.poll_batch(1, 1 << 20, Duration::ZERO).unwrap();
        let row: serde_json::Value = serde_json::from_slice(rows[0].bytes().unwrap()).unwrap();
        assert_eq!(
            (row["source"].as_str(), row["value"].as_u64()),
            (Some("moved"), Some(5))
        );
    }

    /// A count past the row budget stays owed, and the next poll carries it without waiting out the bucket.
    #[test]
    fn a_count_past_the_budget_goes_in_the_next_poll() {
        let m = Arc::new(Metrics::new());
        m.incr("rows_in", &[("source", "a")], 5);
        m.incr("rows_in", &[("source", "b")], 7);
        let mut source = MetricsSource::new(
            m,
            MetricsSourceConfig {
                bucket: Duration::from_secs(3600),
            },
        );
        let mut read = Vec::new();
        for _ in 0..2 {
            let rows = source.poll_batch(1, 1 << 20, Duration::ZERO).unwrap();
            assert_eq!(
                rows.len(),
                1,
                "each poll carries one row, and the second is due at once"
            );
            let row: serde_json::Value = serde_json::from_slice(rows[0].bytes().unwrap()).unwrap();
            read.push((
                row["source"].as_str().unwrap().to_string(),
                row["value"].as_u64().unwrap(),
            ));
        }
        read.sort();
        assert_eq!(read, [("a".to_string(), 5), ("b".to_string(), 7)]);
        assert!(
            source.poll_batch(1, 1 << 20, Duration::ZERO).unwrap().is_empty(),
            "nothing is owed, so the bucket paces the next poll again"
        );
    }

    /// A stopping source is polled at once for what it counted since its last poll, and holds nothing once a poll
    /// has carried it.
    #[test]
    fn a_stopping_source_hands_over_its_counts_without_waiting_out_the_bucket() {
        let m = Arc::new(Metrics::new());
        let mut source = MetricsSource::new(
            m.clone(),
            MetricsSourceConfig {
                bucket: Duration::from_secs(3600),
            },
        );
        source.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        m.incr("rows_in", &[("source", "a")], 5);
        assert!(
            source.poll_batch(100, 1 << 20, Duration::ZERO).unwrap().is_empty(),
            "inside its bucket"
        );

        assert!(source.stop_taking(), "it holds the count");
        let rows = source.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        let row: serde_json::Value = serde_json::from_slice(rows[0].bytes().unwrap()).unwrap();
        assert_eq!(row["value"].as_u64(), Some(5));
        assert!(!source.stop_taking(), "the poll carried it");
    }

    #[test]
    fn a_sample_encodes_as_a_tidy_json_row() {
        let sample = MetricSample {
            key: MetricKey::new(
                "smeltr_rows_dropped_total",
                &[("pipeline", "orders"), ("function", "2")],
            ),
            value: MetricValue::Counter(37),
        };
        let mut out = Vec::new();
        sample.write_json(1_699_999_999_000, &mut out);
        let text = std::str::from_utf8(&out).unwrap();
        assert_eq!(
            text,
            r#"{"metric":"smeltr_rows_dropped_total","pipeline":"orders","function":"2","value":37,"ts":1699999999000}"#
        );
    }

    #[test]
    fn a_label_value_needing_escaping_round_trips_through_the_shared_json_escaper() {
        let sample = MetricSample {
            key: MetricKey::new("smeltr_x", &[("pipeline", "quote\"here")]),
            value: MetricValue::Counter(1),
        };
        let mut out = Vec::new();
        sample.write_json(0, &mut out);
        let parsed: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(parsed["pipeline"], "quote\"here");
    }

    /// A metrics source reads what the worker's other process recorded beside this one's: a mirrored counter adds
    /// its increase and is read once, a mirrored gauge reads as its latest value.
    #[test]
    fn metrics_source_reads_the_mirror() {
        let m = std::sync::Arc::new(Metrics::new());
        let sample = |name: &'static str, value| MetricSample {
            key: MetricKey { name, labels: vec![] },
            value,
        };
        m.mirror([
            sample("c", MetricValue::Counter(2)),
            sample("g", MetricValue::Gauge(1.0)),
        ]);
        m.mirror([
            sample("c", MetricValue::Counter(3)),
            sample("g", MetricValue::Gauge(4.0)),
        ]);
        let mut src = MetricsSource::new(m.clone(), MetricsSourceConfig { bucket: Duration::ZERO });
        let read = |src: &mut MetricsSource| -> Vec<serde_json::Value> {
            let mut rows: Vec<serde_json::Value> = src
                .poll_batch(100, 1 << 20, Duration::ZERO)
                .unwrap()
                .iter()
                .map(|r| serde_json::from_slice(r.bytes().unwrap()).unwrap())
                .collect();
            rows.sort_by_key(|r| r["metric"].to_string());
            rows
        };

        let first = read(&mut src);
        assert_eq!((&first[0]["metric"], &first[0]["value"]), (&"c".into(), &5.into()));
        assert_eq!((&first[1]["metric"], &first[1]["value"]), (&"g".into(), &4.into()));

        m.mirror([sample("c", MetricValue::Counter(1))]);
        let second = read(&mut src);
        assert_eq!((&second[0]["metric"], &second[0]["value"]), (&"c".into(), &1.into()));
    }

    #[test]
    fn metrics_source_reports_nothing_before_its_bucket_elapses() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("rows_in", &[], 5);
        let mut src = MetricsSource::new(
            m,
            MetricsSourceConfig {
                bucket: Duration::from_secs(3600),
            },
        );
        let first = src.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        assert_eq!(first.len(), 1, "first poll always drains immediately");
        let second = src.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        assert!(second.is_empty(), "bucket hasn't elapsed yet");
    }

    #[test]
    fn metrics_source_emits_one_record_per_sample_as_json() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("smeltr_rows_polled_total", &[("source", "0")], 12);
        let mut src = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let records = src.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        assert_eq!(records.len(), 1);
        let parsed: serde_json::Value = serde_json::from_slice(records[0].bytes().unwrap()).unwrap();
        assert_eq!(parsed["metric"], "smeltr_rows_polled_total");
        assert_eq!(parsed["source"], "0");
        assert_eq!(parsed["value"], 12);
    }

    /// A record names its subjects as the author did. A `function` resolves through its own pipeline's steps, a route
    /// keeps its id and gains its name, and a capture's labels are names already.
    #[test]
    fn metrics_source_labels_its_subjects_by_name() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("smeltr_route_out_total", &[("route", "r-1")], 1);
        m.incr(
            "smeltr_function_calls_total",
            &[("pipeline", "1"), ("function", "0")],
            2,
        );
        m.incr("smeltr_rows_sent_total", &[("destination", "0")], 3);
        MetricsHandle::new(m.clone(), crate::worker::capture::cold::CAPTURE_LABEL).incr(
            "smeltr_capture_records_total",
            &[("source", "0")],
            1,
        );
        let subjects = Subjects {
            sources: vec!["orders".to_string()],
            destinations: vec!["search".to_string()],
            pipelines: vec!["audit".to_string(), "orders".to_string()],
            steps: vec![vec!["a".to_string()], vec!["parse".to_string()]],
            routes: [("r-1".to_string(), "orders \u{2192} audit".to_string())].into(),
        };
        let mut src = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO })
            .with_subjects(std::sync::Arc::new(subjects));
        let records = src.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        let rows: Vec<serde_json::Value> = records
            .iter()
            .map(|r| serde_json::from_slice(r.bytes().unwrap()).unwrap())
            .collect();
        let calls = rows
            .iter()
            .find(|r| r["metric"] == "smeltr_function_calls_total")
            .unwrap();
        assert_eq!(
            (&calls["pipeline"], &calls["function"]),
            (&"orders".into(), &"parse".into())
        );
        let out = rows.iter().find(|r| r["metric"] == "smeltr_route_out_total").unwrap();
        assert_eq!(
            (&out["route"], &out["route_name"]),
            (&"r-1".into(), &"orders \u{2192} audit".into())
        );
        let sent = rows.iter().find(|r| r["metric"] == "smeltr_rows_sent_total").unwrap();
        assert_eq!(sent["destination"], "search");
        // A capture's label is a name already, even one that reads as a position.
        let captured = rows
            .iter()
            .find(|r| r["metric"] == "smeltr_capture_records_total")
            .unwrap();
        assert_eq!(captured["source"], "0");
    }

    /// Any number of metrics sources read one registry, a capture's beside a deployment's, and none takes another's
    /// counts.
    #[test]
    fn two_metrics_sources_on_one_registry_each_read_every_count() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("rows_in", &[], 7);
        let mut sources = [
            MetricsSource::new(m.clone(), MetricsSourceConfig { bucket: Duration::ZERO }),
            MetricsSource::new(m.clone(), MetricsSourceConfig { bucket: Duration::ZERO }),
        ];
        let value_read = |source: &mut MetricsSource| {
            let records = source.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
            assert_eq!(records.len(), 1, "one counter moved: {records:?}");
            let parsed: serde_json::Value = serde_json::from_slice(records[0].bytes().unwrap()).unwrap();
            parsed["value"].clone()
        };

        for source in &mut sources {
            assert_eq!(value_read(source), 7);
        }
        m.incr("rows_in", &[], 4);
        for source in &mut sources {
            assert_eq!(value_read(source), 4);
        }
    }

    #[test]
    fn metrics_source_offsets_are_distinct_and_increasing() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("a", &[], 1);
        m.incr("b", &[], 1);
        let mut src = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let records = src.poll_batch(100, 1 << 20, Duration::ZERO).unwrap();
        assert_eq!(records.len(), 2);
        assert_ne!(records[0].offset, records[1].offset);
    }

    /// A thread the new deployment has no counterpart for goes; one it still runs stays. Without the second half
    /// this would empty the registry on every redeploy, since every sample carries a `thread` label.
    #[test]
    fn retiring_drops_only_the_threads_that_are_gone() {
        let m = Metrics::new();
        m.incr("smeltr_rows_polled_total", &[("thread", "reader-0")], 5);
        m.incr("smeltr_rows_polled_total", &[("thread", "reader-9")], 7);
        m.gauge("smeltr_worker_readers", &[("thread", "deploy")], 2.0);

        let retired = m.retire_threads_except(&["reader-0", "deploy"]);

        assert_eq!(retired, 1, "only reader-9 is an orphan");
        let names: Vec<String> = m
            .snapshot()
            .into_iter()
            .map(|s| {
                s.key
                    .labels
                    .iter()
                    .find(|(k, _)| *k == THREAD_LABEL)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            })
            .collect();
        assert!(names.contains(&"reader-0".to_string()));
        assert!(names.contains(&"deploy".to_string()));
        assert!(!names.contains(&"reader-9".to_string()));
    }

    /// The reason values and cursors are cleared together. A thread id is positional, so a later deployment reuses
    /// `reader-0`; a cursor left remembering the old total would swallow the new one, because `peek_delta`
    /// subtracts it and saturates.
    #[test]
    fn a_reused_thread_id_reports_its_own_total_after_a_retirement() {
        let m = Metrics::new();
        m.incr("smeltr_rows_polled_total", &[("thread", "reader-0")], 1_000);
        let first = m.peek_delta(SUBSCRIBER_HEARTBEAT);
        m.commit_delta(SUBSCRIBER_HEARTBEAT, &first);

        // The source is deleted, the deployment restarts without it, then a later one brings it back under the
        // same positional id.
        m.retire_threads_except(&[]);
        m.incr("smeltr_rows_polled_total", &[("thread", "reader-0")], 3);

        let again = m.peek_delta(SUBSCRIBER_HEARTBEAT);
        assert_eq!(again.len(), 1, "the reborn key reports: {again:?}");
        assert!(
            matches!(again[0].value, MetricValue::Counter(3)),
            "its own three, not three minus a thousand: {:?}",
            again[0].value
        );
    }

    /// A key carrying no `thread` label at all is nobody's orphan.
    #[test]
    fn retiring_leaves_a_key_with_no_thread_label_alone() {
        let m = Metrics::new();
        m.incr("smeltr_process_wide", &[], 1);
        assert_eq!(m.retire_threads_except(&[]), 0);
        assert_eq!(m.snapshot().len(), 1);
    }

    /// `Source::poll_batch` is blocking, and a bucket that has not elapsed is this source's "no data yet". Returning
    /// at once instead handed the reader thread a turn it had no wait of its own to take, and spun a core.
    #[test]
    fn an_idle_poll_waits_out_the_callers_timeout_rather_than_returning_at_once() {
        let registry = std::sync::Arc::new(Metrics::new());
        let mut source = MetricsSource::new(
            registry,
            MetricsSourceConfig {
                bucket: Duration::from_secs(60),
            },
        );

        // The first poll is due immediately: it drains and starts the bucket.
        source.poll_batch(1024, 1 << 20, Duration::from_millis(50)).unwrap();

        let timeout = Duration::from_millis(120);
        let began = Instant::now();
        let idle = source.poll_batch(1024, 1 << 20, timeout).unwrap();
        let spent = began.elapsed();

        assert!(idle.is_empty(), "the bucket has 60s left to run");
        assert!(
            spent >= timeout.mul_f64(0.8),
            "the wait was spent inside the call, not handed back: {spent:?}"
        );
    }

    /// The wait is the caller's budget or what is left of the bucket, whichever is shorter -- a bucket shorter than
    /// the tick must not hold the reader past the point it has rows to hand over.
    #[test]
    fn a_bucket_shorter_than_the_timeout_drains_as_soon_as_it_elapses() {
        let registry = std::sync::Arc::new(Metrics::new());
        let mut source = MetricsSource::new(
            registry.clone(),
            MetricsSourceConfig {
                bucket: Duration::from_millis(40),
            },
        );
        source.poll_batch(1024, 1 << 20, Duration::from_millis(10)).unwrap();
        registry.incr("smeltr_rows_in_total", &[("thread", "reader-0")], 5);

        let began = Instant::now();
        let out = source.poll_batch(1024, 1 << 20, Duration::from_secs(30)).unwrap();
        let spent = began.elapsed();

        assert_eq!(out.len(), 1, "the bucket elapsed and drained what had accumulated");
        assert!(
            spent < Duration::from_secs(5),
            "it did not wait out the caller's 30s: {spent:?}"
        );
    }
}
