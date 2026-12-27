//! The metrics registry (design doc, Observability): one `Arc<Metrics>` per process, written through a
//! per-thread [`MetricsHandle`], read through cursors, one per subscriber. Writes are per batch or per instruction,
//! never per row. [`MetricsSource`] reads it back as an ordinary `Source`.

use crate::core::time::now_millis;
use crate::sync::Mutex;
use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::format::json::write_json_string;
use crate::io::{BatchId, IoError, Source, SourceRecord};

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
#[derive(Clone, Copy, Debug, PartialEq)]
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

/// The heartbeat's cursor, kept in the registry by name because it moves only once the window it read is off the
/// process's hands: in a supervisor once the leader has answered the beat, in a runtime once the report frame is on
/// the supervisor's pipe. A metrics source holds its own ([`Cursor`]).
pub const SUBSCRIBER_HEARTBEAT: &str = "heartbeat";

/// The supervisor's cursor for what it has sent its runtime to mirror, moved once the frame is on the pipe.
pub(crate) const SUBSCRIBER_MIRROR: &str = "mirror";

/// Where one subscriber has read the registry to: each counter's total as of its last move. Gauges need none.
pub type Cursor = HashMap<MetricKey, MetricValue>;

/// The process-wide registry. Counters are monotonic and never reset by a read: each subscriber remembers what it
/// last took and gets the difference, so any number of subscribers coexist. A failed delivery leaves its counts owed: a
/// named cursor moves once its delivery has landed, and a metrics source's moves back when a batch is given up.
#[derive(Default)]
pub struct Metrics {
    /// What is written straight to the registry, under no thread.
    values: Values,
    /// What each thread writes through its [`MetricsHandle`], by thread name. A thread writes only its own values, so
    /// no writer waits on another thread's writes; a reader locks each in turn.
    threads: Mutex<HashMap<Arc<str>, Arc<Values>>>,
    /// The named cursors.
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

    /// Writes to the registry's own values, as [`Values::incr`] does.
    pub fn incr(&self, name: &'static str, labels: &[(&'static str, &str)], delta: u64) {
        self.values.incr(name, labels, delta);
    }

    pub(crate) fn count_to(&self, name: &'static str, labels: &[(&'static str, &str)], total: u64) {
        self.values.count_to(name, labels, total);
    }

    pub(crate) fn gauge(&self, name: &'static str, labels: &[(&'static str, &str)], value: f64) {
        self.values.gauge(name, labels, value);
    }

    pub(crate) fn incr_seconds(&self, name: &'static str, labels: &[(&'static str, &str)], seconds: f64) {
        self.values.incr_seconds(name, labels, seconds);
    }

    #[cfg(test)]
    fn start(&self, name: &'static str, labels: &[(&'static str, &str)]) {
        self.values.start(name, labels);
    }

    /// The values `thread` writes: its first handle makes them, empty.
    fn of_thread(&self, thread: &Arc<str>) -> Arc<Values> {
        self.threads.lock().entry(thread.clone()).or_default().clone()
    }

    /// The current value of every series: each thread's and the registry's own. A series is in one map only, since
    /// every series a thread writes carries its `thread` label.
    fn read(&self) -> HashMap<MetricKey, MetricValue> {
        let mut out = self.values.0.lock().clone();
        for values in self.threads.lock().values() {
            out.extend(values.0.lock().iter().map(|(key, value)| (key.clone(), *value)));
        }
        out
    }

    /// Every current sample, cursors untouched.
    pub fn snapshot(&self) -> Vec<MetricSample> {
        (self.read().into_iter())
            .map(|(key, value)| MetricSample { key, value })
            .collect()
    }

    /// Every counter's increase since `subscriber` last committed, plus every gauge's current value. The cursor moves
    /// only in [`Metrics::commit_delta`], once the samples have landed somewhere.
    pub fn peek_delta(&self, subscriber: &str) -> Vec<MetricSample> {
        let values = self.read();
        delta(&values, self.cursors.lock().get(subscriber))
    }

    /// Advance `subscriber`'s cursor past `delivered`. Anything not named stays owed.
    pub(crate) fn commit_delta(&self, subscriber: &str, delivered: &[MetricSample]) {
        let mut cursors = self.cursors.lock();
        fold(
            cursors.entry(subscriber.to_string()).or_default(),
            delivered.iter().cloned(),
        );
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
        let mut gone = 0;
        for values in std::iter::once(&self.values).chain(self.threads.lock().values().map(|v| &**v)) {
            let mut values = values.0.lock();
            let before = values.len();
            values.retain(|key, _| !orphan(key));
            gone += before - values.len();
        }
        for seen in self.cursors.lock().values_mut() {
            seen.retain(|key, _| !orphan(key));
        }
        gone
    }

    /// Fold in samples another process read out of its own registry: a counter's increase adds, a gauge replaces.
    pub(crate) fn mirror(&self, samples: impl IntoIterator<Item = MetricSample>) {
        fold(&mut self.mirrored.lock(), samples);
    }

    /// The current value of every series of the worker: what this process recorded, added to what it mirrors. Where
    /// both have a gauge, this process's value is used.
    fn read_worker(&self) -> HashMap<MetricKey, MetricValue> {
        let mut out = self.mirrored.lock().clone();
        fold(&mut out, self.snapshot());
        out
    }

    /// [`Metrics::snapshot`] over what this process mirrors: each counter's total since this process started
    /// mirroring it.
    pub(crate) fn snapshot_mirrored(&self) -> Vec<MetricSample> {
        delta(&self.mirrored.lock(), None)
    }

    /// Drop the mirrored gauges, once the process that sent them is gone, since nothing now says what they measured.
    /// Its counters stay, and the next process's counts add to them: a total this process reports, alone or summed
    /// with its own share, then never falls, which Prometheus would read as a reset and count again.
    pub(crate) fn forget_mirrored(&self) {
        self.mirrored.lock().retain(|_, value| value.is_counter());
    }
}

/// One map of series, behind its own lock: the registry's own, or one thread's.
#[derive(Default)]
struct Values(Mutex<HashMap<MetricKey, MetricValue>>);

impl Values {
    /// Add `delta` to `name{labels}`. A no-op on a name already used as a `Gauge`: mixing kinds is a caller bug, and it
    /// degrades rather than aborts. A `delta` of 0 returns before the lock, since hot paths make it per batch for every
    /// idle route; [`Values::start`] is what starts a series at 0.
    fn incr(&self, name: &'static str, labels: &[(&'static str, &str)], delta: u64) {
        if delta == 0 {
            return;
        }
        let key = MetricKey::new(name, labels);
        let mut values = self.0.lock();
        match values.entry(key).or_insert(MetricValue::Counter(0)) {
            MetricValue::Counter(v) => *v += delta,
            MetricValue::FloatCounter(_) | MetricValue::Gauge(_) => {}
        }
    }

    /// Raise counter `name{labels}` to `total`, a count something else keeps for the life of this process. A total
    /// below what it holds changes nothing, so the counter never falls. A no-op on a name already used as another
    /// kind.
    fn count_to(&self, name: &'static str, labels: &[(&'static str, &str)], total: u64) {
        let key = MetricKey::new(name, labels);
        let mut values = self.0.lock();
        if let MetricValue::Counter(held) = values.entry(key).or_insert(MetricValue::Counter(0)) {
            *held = (*held).max(total);
        }
    }

    /// Add `seconds` to `name{labels}`, as [`Values::incr`] adds a whole number. A no-op on a name already used as
    /// another kind.
    fn incr_seconds(&self, name: &'static str, labels: &[(&'static str, &str)], seconds: f64) {
        if seconds == 0.0 {
            return;
        }
        let key = MetricKey::new(name, labels);
        let mut values = self.0.lock();
        match values.entry(key).or_insert(MetricValue::FloatCounter(0.0)) {
            MetricValue::FloatCounter(v) => *v += seconds,
            MetricValue::Counter(_) | MetricValue::Gauge(_) => {}
        }
    }

    /// Start counter `name{labels}` at 0 if nothing has written it, so it reports 0 rather than nothing until it first
    /// moves.
    fn start(&self, name: &'static str, labels: &[(&'static str, &str)]) {
        let key = MetricKey::new(name, labels);
        self.0.lock().entry(key).or_insert(MetricValue::Counter(0));
    }

    /// Set `name{labels}` to `value`, overwriting whatever was there.
    fn gauge(&self, name: &'static str, labels: &[(&'static str, &str)], value: f64) {
        let key = MetricKey::new(name, labels);
        self.0.lock().insert(key, MetricValue::Gauge(value));
    }
}

/// Adds `samples` to `values`: a counter's increase adds, a gauge replaces.
fn fold(values: &mut HashMap<MetricKey, MetricValue>, samples: impl IntoIterator<Item = MetricSample>) {
    for sample in samples {
        let held = values.entry(sample.key).or_insert(MetricValue::Counter(0));
        match (held, sample.value) {
            (MetricValue::Counter(total), MetricValue::Counter(more)) => *total += more,
            (MetricValue::FloatCounter(total), MetricValue::FloatCounter(more)) => *total += more,
            (held, value) => *held = value,
        }
    }
}

/// Every counter's increase past `seen`, 0 included, plus every gauge's current value. With no cursor, a counter's
/// increase is its whole total. An unmoved counter reports 0 so a reader can tell idle from silent: only a process
/// that stopped reporting leaves a gap.
fn delta(values: &HashMap<MetricKey, MetricValue>, seen: Option<&Cursor>) -> Vec<MetricSample> {
    let mut out = Vec::with_capacity(values.len());
    for (key, value) in values.iter() {
        let last = seen.and_then(|s| s.get(key));
        let sampled = match *value {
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

/// Takes `counts`, which a cursor has moved past, back out of it, so they are owed again.
fn owe_again(cursor: &mut Cursor, counts: Vec<MetricSample>) {
    for sample in counts {
        match (cursor.get_mut(&sample.key), sample.value) {
            (Some(MetricValue::Counter(read)), MetricValue::Counter(count)) => *read = read.saturating_sub(count),
            (Some(MetricValue::FloatCounter(read)), MetricValue::FloatCounter(count)) => *read -= count,
            _ => {}
        }
    }
}

/// One thread's view of the registry. Every sample written through it carries a `thread` label.
#[derive(Clone)]
pub struct MetricsHandle {
    registry: Arc<Metrics>,
    thread: Arc<str>,
    /// What this thread writes, its own map in `registry`.
    values: Arc<Values>,
}

impl MetricsHandle {
    pub fn new(registry: Arc<Metrics>, thread: impl AsRef<str>) -> MetricsHandle {
        let thread: Arc<str> = Arc::from(thread.as_ref());
        MetricsHandle {
            values: registry.of_thread(&thread),
            registry,
            thread,
        }
    }

    pub fn registry(&self) -> &Arc<Metrics> {
        &self.registry
    }

    pub(crate) fn incr(&self, name: &'static str, labels: &[(&'static str, &str)], delta: u64) {
        self.values.incr(name, &self.with_thread(labels), delta);
    }

    pub(crate) fn start(&self, name: &'static str, labels: &[(&'static str, &str)]) {
        self.values.start(name, &self.with_thread(labels));
    }

    pub(crate) fn incr_seconds(&self, name: &'static str, labels: &[(&'static str, &str)], seconds: f64) {
        self.values.incr_seconds(name, &self.with_thread(labels), seconds);
    }

    pub(crate) fn gauge(&self, name: &'static str, labels: &[(&'static str, &str)], value: f64) {
        self.values.gauge(name, &self.with_thread(labels), value);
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

/// An ordinary `Source` whose "waiting for data" is a wall clock. Transform threads fill its batches.
pub struct MetricsSource(Arc<Drain>);

/// What a metrics source reads, shared with the transform threads that fill its batches.
struct Drain {
    metrics: std::sync::Arc<Metrics>,
    bucket: Duration,
    /// Held while a batch is taken, so no two batches carry the same counts.
    state: Mutex<Drained>,
    fillers: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
}

/// Where a metrics source has read to.
struct Drained {
    /// What this source's batches carried, but for those given up. Its own: any number of metrics sources in one
    /// process, a capture's included, each read every count. Its first batch carries what the worker has counted since
    /// it started.
    cursor: Cursor,
    /// The counts each batch not yet committed carries, which are owed again if the batch is given up.
    in_flight: HashMap<BatchId, Vec<MetricSample>>,
    /// `None` until the first batch, which is due immediately.
    last_drain: Option<Instant>,
    /// Its deployment is stopping: what it counted since its last poll is owed now, and dies with the runtime unless
    /// a poll carries it ([`Source::stop_taking`]).
    stopping: bool,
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
        MetricsSource(Arc::new(Drain {
            metrics,
            bucket: config.bucket,
            state: Mutex::new(Drained {
                cursor: Cursor::default(),
                in_flight: HashMap::new(),
                last_drain: None,
                stopping: false,
                subjects: Arc::default(),
            }),
            fillers: std::sync::OnceLock::new(),
        }))
    }

    /// `self`, labeling each record's subjects by the names in `subjects`.
    pub(crate) fn with_subjects(self, subjects: Arc<Subjects>) -> MetricsSource {
        self.0.state.lock().subjects = subjects;
        self
    }
}

impl Drain {
    /// How long until the bucket has elapsed: zero once a batch is due.
    fn due_in(&self) -> Duration {
        match self.state.lock().last_drain {
            Some(last) => self.bucket.saturating_sub(last.elapsed()),
            None => Duration::ZERO,
        }
    }

    /// What was counted since the last batch, up to `max_rows` samples and `max_bytes` of them, the first whatever its
    /// size, once the bucket has elapsed. Nothing before.
    fn take(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Vec<SourceRecord> {
        let mut state = self.state.lock();
        let state = &mut *state;
        if state.last_drain.is_some_and(|last| last.elapsed() < self.bucket) {
            return Vec::new();
        }
        state.last_drain = Some(Instant::now());
        let ts_millis = now_millis();

        // Samples past `max_rows`/`max_bytes` stay owed: a batch takes only the counts it carries.
        let mut out = crate::io::RecordChunkBuilder::new(&[], 0);
        let mut bytes = 0usize;
        let mut samples = delta(&self.metrics.read_worker(), Some(&state.cursor));
        // Idle counters go last, so a cutoff leaves out a 0 before it leaves out a count.
        samples.sort_by_key(|s| s.value.is_idle());
        let moved = |s: &MetricSample| s.value.is_counter() && !s.value.is_idle();
        let owed = samples.iter().filter(|s| moved(s)).count();
        let mut sent = Vec::new();
        for sample in samples {
            if out.len() >= max_rows {
                break;
            }
            let mut labeled = sample.clone();
            state.subjects.resolve(&mut labeled.key.labels);
            let mut raw = Vec::new();
            labeled.write_json(ts_millis, &mut raw);
            if !out.is_empty() && bytes + raw.len() > max_bytes {
                break;
            }
            bytes += raw.len();
            out.push(&[&raw], &[]);
            if moved(&sample) {
                sent.push(sample);
            }
        }
        // A count the cutoff left out is polled again at once, not at the next bucket: the cut falls on the same keys
        // every time, and waiting would starve them. A gauge or an idle counter left out owes nothing.
        if sent.len() < owed {
            state.last_drain = None;
        }
        // A batch with no records is never committed, so nothing would remove its entry.
        if !sent.is_empty() {
            fold(&mut state.cursor, sent.iter().cloned());
            // A capture's polls share one id.
            state.in_flight.entry(batch).or_default().extend(sent);
        }
        let topic = crate::io::Meta::Str(METRICS_TOPIC.as_bytes());
        out.into_chunk().with_constant("__source.topic", topic).into_records()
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
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        let wait = self.0.due_in();
        if !wait.is_zero() {
            std::thread::sleep(wait.min(timeout));
        }
        // The caller's budget may be shorter than the time left in the bucket: then it gets the empty poll it asked for.
        Ok(self.0.take(batch, max_rows, max_bytes))
    }

    /// Forgets what each batch carried: its counts are delivered. A capture commits none.
    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        let mut state = self.0.state.lock();
        for batch in done {
            state.in_flight.remove(batch);
        }
        Ok(())
    }

    /// It holds what was counted since its last poll until a poll carries it, so it is polled again at once. The
    /// deployment stops it after every other source, so that poll carries their last counts too.
    fn stop_taking(&mut self) -> bool {
        let mut state = self.0.state.lock();
        if !state.stopping {
            state.stopping = true;
            state.last_drain = None;
        }
        state.last_drain.is_none()
    }

    /// The registry still has the totals, so a later batch carries the counts. The gauges are read afresh then.
    fn read_again(&mut self, given_up: &[(BatchId, u64)]) -> Result<crate::io::GivenBack, IoError> {
        let mut state = self.0.state.lock();
        for (batch, _) in given_up {
            let counts = state.in_flight.remove(batch).unwrap_or_default();
            owe_again(&mut state.cursor, counts);
        }
        Ok(crate::io::GivenBack::Lost(0))
    }

    fn filler(&self) -> Option<Arc<dyn crate::io::Fill>> {
        Some(self.0.clone())
    }

    /// Nothing tells it when its bucket has elapsed, so each turn of its reader after its bucket has elapsed has the
    /// transform threads look.
    fn serve(&mut self) -> Result<(), IoError> {
        if let Some(wake) = self.0.fillers.get().filter(|_| self.0.due_in().is_zero()) {
            wake();
        }
        Ok(())
    }
}

impl crate::io::Fill for Drain {
    fn fill(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> crate::io::Filled {
        crate::io::Filled {
            records: self.take(batch, max_rows, max_bytes),
            serve: false,
        }
    }

    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>) {
        let _ = self.fillers.set(wake);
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

    /// A metrics source's fill takes nothing until its bucket has elapsed, and its reader wakes the transform threads
    /// that fill it only once its bucket has elapsed.
    #[test]
    fn a_metrics_source_is_filled_and_woken_only_once_its_bucket_has_elapsed() {
        let metrics = Arc::new(Metrics::new());
        metrics.incr("smeltr_fill_test_total", &[], 1);
        let bucket = Duration::from_millis(50);
        let mut source = MetricsSource::new(metrics.clone(), MetricsSourceConfig { bucket });
        let fill = source.filler().expect("a metrics source is filled");
        let woken = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        fill.wake_with(Box::new({
            let woken = woken.clone();
            move || {
                woken.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }));
        let woke = || woken.load(std::sync::atomic::Ordering::SeqCst);
        source.serve().unwrap();
        assert_eq!(woke(), 1, "its first batch is due at once");
        assert!(!fill.fill(crate::io::next_batch_id(), 100, 1 << 20).records.is_empty());
        metrics.incr("smeltr_fill_test_total", &[], 1);
        source.serve().unwrap();
        assert_eq!(woke(), 1, "not due until the bucket has elapsed");
        assert!(fill.fill(crate::io::next_batch_id(), 100, 1 << 20).records.is_empty());
        std::thread::sleep(bucket);
        source.serve().unwrap();
        assert_eq!(woke(), 2, "due once the bucket has elapsed");
        assert!(!fill.fill(crate::io::next_batch_id(), 100, 1 << 20).records.is_empty());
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

    /// What `subscriber` is owed, delivered.
    fn read_and_commit(m: &Metrics, subscriber: &str) -> Vec<MetricSample> {
        let read = m.peek_delta(subscriber);
        m.commit_delta(subscriber, &read);
        read
    }

    #[test]
    fn a_read_reports_a_delta_without_resetting_the_counter() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);
        m.gauge("queue_depth", &[], 2.0);

        assert_eq!(read_and_commit(&m, "a").len(), 2);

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
        read_and_commit(&m, "a");
        m.incr("rows_in", &[], 3);
        let second = read_and_commit(&m, "a");
        let sample = second.iter().find(|s| s.key.name == "rows_in").unwrap();
        assert!(matches!(sample.value, MetricValue::Counter(3)));
    }

    #[test]
    fn subscribers_do_not_consume_each_others_increments() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);

        let read_a = read_and_commit(&m, "a");
        let read_b = read_and_commit(&m, "b");
        assert!(matches!(read_a[0].value, MetricValue::Counter(10)));
        assert!(matches!(read_b[0].value, MetricValue::Counter(10)));

        // And each moves on independently from there.
        m.incr("rows_in", &[], 4);
        let a2 = read_and_commit(&m, "a");
        assert!(matches!(a2[0].value, MetricValue::Counter(4)));
    }

    #[test]
    fn an_unchanged_counter_reports_zero_beside_the_gauge() {
        let m = Metrics::new();
        m.incr("rows_in", &[], 10);
        m.gauge("queue_depth", &[], 2.0);
        read_and_commit(&m, "a");

        let second = read_and_commit(&m, "a");
        assert_eq!(second.len(), 2);
        let rows = second.iter().find(|s| s.key.name == "rows_in").unwrap();
        assert!(matches!(rows.value, MetricValue::Counter(0)));
    }

    #[test]
    fn a_thread_writes_while_another_threads_values_are_locked() {
        let m = Arc::new(Metrics::new());
        let other = MetricsHandle::new(m.clone(), "t0");
        let _held = other.values.0.lock();
        let (done, wrote) = std::sync::mpsc::channel();
        let handle = MetricsHandle::new(m.clone(), "t1");
        std::thread::spawn(move || {
            handle.incr("rows_in", &[], 5);
            done.send(()).unwrap();
        });
        wrote
            .recv_timeout(Duration::from_secs(10))
            .expect("t1 wrote while t0's values were locked");
    }

    #[test]
    fn handles_of_one_thread_write_one_series_and_a_read_sees_every_threads_and_the_registrys() {
        let m = Arc::new(Metrics::new());
        MetricsHandle::new(m.clone(), "t0").incr("rows_in", &[], 2);
        MetricsHandle::new(m.clone(), "t0").incr("rows_in", &[], 3);
        MetricsHandle::new(m.clone(), "t1").incr("rows_in", &[], 7);
        m.incr("rows_in", &[], 11);
        for (thread, total) in [(Some("t0"), 5), (Some("t1"), 7), (None, 11)] {
            let labels: Vec<_> = thread.map(|t| (THREAD_LABEL, t)).into_iter().collect();
            assert!(
                matches!(value_of(&m, "rows_in", &labels), Some(MetricValue::Counter(n)) if n == total),
                "{thread:?}"
            );
        }
        assert_eq!(m.snapshot().len(), 3);
    }

    #[test]
    fn a_zero_delta_is_a_no_op_and_start_begins_a_series_at_zero() {
        let m = Metrics::new();
        m.incr("rows_in", &[("source", "a")], 0);
        assert!(value_of(&m, "rows_in", &[("source", "a")]).is_none());

        m.start("rows_in", &[("source", "a")]);
        let read = m.snapshot();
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
        let rows = crate::fake::poll(&mut source, 1, 1 << 20, Duration::ZERO).unwrap();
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
            let rows = crate::fake::poll(&mut source, 1, 1 << 20, Duration::ZERO).unwrap();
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
            crate::fake::poll(&mut source, 1, 1 << 20, Duration::ZERO)
                .unwrap()
                .is_empty(),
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
        crate::fake::poll(&mut source, 100, 1 << 20, Duration::ZERO).unwrap();
        m.incr("rows_in", &[("source", "a")], 5);
        assert!(
            crate::fake::poll(&mut source, 100, 1 << 20, Duration::ZERO)
                .unwrap()
                .is_empty(),
            "inside its bucket"
        );

        assert!(source.stop_taking(), "it holds the count");
        let rows = crate::fake::poll(&mut source, 100, 1 << 20, Duration::ZERO).unwrap();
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
            let mut rows: Vec<serde_json::Value> = crate::fake::poll(src, 100, 1 << 20, Duration::ZERO)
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
        let first = crate::fake::poll(&mut src, 100, 1 << 20, Duration::ZERO).unwrap();
        assert_eq!(first.len(), 1, "first poll always drains immediately");
        let second = crate::fake::poll(&mut src, 100, 1 << 20, Duration::ZERO).unwrap();
        assert!(second.is_empty(), "bucket hasn't elapsed yet");
    }

    #[test]
    fn metrics_source_emits_one_record_per_sample_as_json() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("smeltr_rows_polled_total", &[("source", "0")], 12);
        let mut src = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let records = crate::fake::poll(&mut src, 100, 1 << 20, Duration::ZERO).unwrap();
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
        let records = crate::fake::poll(&mut src, 100, 1 << 20, Duration::ZERO).unwrap();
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
            let records = crate::fake::poll(source, 100, 1 << 20, Duration::ZERO).unwrap();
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

    /// The counts of a batch given up go in a later batch, with what was counted since. That batch has none of the
    /// counts of a batch still in flight, or of one committed out of order.
    #[test]
    fn a_batch_given_up_has_its_counts_sent_in_a_later_one() {
        let m = Arc::new(Metrics::new());
        let mirror = |more| {
            m.mirror([MetricSample {
                key: MetricKey::new("mirrored", &[]),
                value: MetricValue::Counter(more),
            }])
        };
        let mut source = MetricsSource::new(m.clone(), MetricsSourceConfig { bucket: Duration::ZERO });
        let read = |source: &mut MetricsSource| {
            let batch = crate::fake::poll(source, 100, 1 << 20, Duration::ZERO).unwrap();
            let value = |name: &str| {
                (batch.iter())
                    .map(|r| serde_json::from_slice::<serde_json::Value>(r.bytes().unwrap()).unwrap())
                    .find(|r| r["metric"] == name)
                    .and_then(|r| r["value"].as_u64())
                    .unwrap()
            };
            (batch.ids[0], value("own"), value("mirrored"))
        };

        m.incr("own", &[], 5);
        mirror(50);
        let (given_up, own, mirrored) = read(&mut source);
        assert_eq!((own, mirrored), (5, 50));
        m.incr("own", &[], 3);
        mirror(30);
        let (delivered, own, mirrored) = read(&mut source);
        assert_eq!((own, mirrored), (3, 30), "not what the first batch still carries");

        source.commit(&[delivered]).unwrap();
        assert_eq!(
            source.read_again(&[(given_up, 2)]).unwrap(),
            crate::io::GivenBack::Lost(0)
        );
        m.incr("own", &[], 1);
        mirror(10);
        let (again, own, mirrored) = read(&mut source);
        assert_eq!((own, mirrored), (6, 60), "the first batch's counts and those since");

        // The reader commits a batch given up too, once its source has let go of it.
        source.commit(&[given_up, again]).unwrap();
        let (_, own, mirrored) = read(&mut source);
        assert_eq!((own, mirrored), (0, 0));
    }

    /// A counter of seconds that did not grow gives exactly 0, however many batches in flight carry its counts and in
    /// whatever order they commit.
    #[test]
    fn an_idle_counter_of_seconds_reads_zero_with_batches_in_flight() {
        let m = Arc::new(Metrics::new());
        let mut source = MetricsSource::new(m.clone(), MetricsSourceConfig { bucket: Duration::ZERO });
        let read = |source: &mut MetricsSource| {
            let batch = crate::fake::poll(source, 100, 1 << 20, Duration::ZERO).unwrap();
            let row: serde_json::Value = serde_json::from_slice(batch[0].bytes().unwrap()).unwrap();
            (batch.ids[0], row["value"].as_f64().unwrap())
        };
        let mut in_flight = Vec::new();
        for i in 1..200 {
            m.incr_seconds("busy", &[], 0.001 / f64::from(i));
            in_flight.push(read(&mut source).0);
            assert_eq!(read(&mut source).1, 0.0, "after {i} batches");
            if i % 3 == 0 {
                source.commit(&[in_flight.remove(in_flight.len() / 2)]).unwrap();
            }
        }
    }

    /// Either process may run a capture, so a series both recorded is one record of what they counted together.
    #[test]
    fn a_series_both_processes_recorded_is_one_record() {
        let m = Arc::new(Metrics::new());
        let key = |name| MetricKey::new(name, &[(THREAD_LABEL, "capture")]);
        m.incr("records", &[(THREAD_LABEL, "capture")], 2);
        m.gauge("depth", &[(THREAD_LABEL, "capture")], 1.0);
        m.mirror([
            MetricSample {
                key: key("records"),
                value: MetricValue::Counter(3),
            },
            MetricSample {
                key: key("depth"),
                value: MetricValue::Gauge(9.0),
            },
        ]);
        let mut source = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let mut rows: Vec<serde_json::Value> = crate::fake::poll(&mut source, 100, 1 << 20, Duration::ZERO)
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(r.bytes().unwrap()).unwrap())
            .collect();
        rows.sort_by_key(|r| r["metric"].to_string());
        let read: Vec<_> = rows
            .iter()
            .map(|r| (r["metric"].as_str(), r["value"].as_f64()))
            .collect();
        assert_eq!(
            read,
            [(Some("depth"), Some(1.0)), (Some("records"), Some(5.0))],
            "this process's own gauge stands"
        );
    }

    #[test]
    fn a_metrics_record_is_read_from_its_topic() {
        let m = std::sync::Arc::new(Metrics::new());
        m.incr("a", &[], 1);
        m.incr("b", &[], 1);
        let mut src = MetricsSource::new(m, MetricsSourceConfig { bucket: Duration::ZERO });
        let records = crate::fake::poll(&mut src, 100, 1 << 20, Duration::ZERO).unwrap();
        assert_eq!(records.len(), 2);
        assert!(
            records
                .iter()
                .all(|r| r.text("__source.topic").as_deref() == Some(METRICS_TOPIC))
        );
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
        crate::fake::poll(&mut source, 1024, 1 << 20, Duration::from_millis(50)).unwrap();

        let timeout = Duration::from_millis(120);
        let began = Instant::now();
        let idle = crate::fake::poll(&mut source, 1024, 1 << 20, timeout).unwrap();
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
        crate::fake::poll(&mut source, 1024, 1 << 20, Duration::from_millis(10)).unwrap();
        registry.incr("smeltr_rows_in_total", &[("thread", "reader-0")], 5);

        let began = Instant::now();
        let out = crate::fake::poll(&mut source, 1024, 1 << 20, Duration::from_secs(30)).unwrap();
        let spent = began.elapsed();

        assert_eq!(out.len(), 1, "the bucket elapsed and drained what had accumulated");
        assert!(
            spent < Duration::from_secs(5),
            "it did not wait out the caller's 30s: {spent:?}"
        );
    }
}
