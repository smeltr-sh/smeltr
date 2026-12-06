//! The Prometheus destination, as a [`Protocol`] over the HTTP core (`io::http`): rows sent as remote_write 1.0, a
//! snappy-compressed protobuf `WriteRequest`, or as remote_write 2.0, an `io.prometheus.write.v2.Request`, to one URL.
//!
//! A row is one point of a series, in the record a Prometheus receiver gives and an OTLP metric point shares: `name`
//! is its series' `__name__`, `attributes` its other labels, `time` the point's. Its `type` says what the point is:
//!
//! | `type` | sent as |
//! |---|---|
//! | none, `gauge`, `sum` | a sample of `value` |
//! | `exponentialHistogram` | a native histogram of the schema `scale`, downscaled to 8 when finer |
//! | `histogram` | classic series: `<name>_bucket` for each of `explicitBounds` and `+Inf` as `le`, counting up to it; `<name>_sum`; `<name>_count` |
//!
//! remote_write 1.0 carries no custom buckets, so a `histogram` goes as Prometheus's classic series, each a sample.
//!
//! A row's `exemplars` are its series' exemplars, each its `traceId` as the label `trace_id`, its `spanId` as
//! `span_id` and its `filteredAttributes` as the rest, at its `time` or else the row's. A `histogram`'s go on the
//! `_bucket` series of the bucket that holds each one's value, as Prometheus exposes a classic histogram's. A row of no
//! `type`, `gauge` or `sum` with no `value` and some exemplars carries those alone, as a Prometheus receiver gives a
//! series that has exemplars and no sample. Prometheus drops an exemplar it cannot store and keeps its sample, so an
//! exemplar it would not store is left out and its row still sent.
//!
//! A family's metadata, its type, help and unit, goes as the request's `MetricMetadata` for `name`, once a request,
//! the first in the batch's order. A row of no `time`, no `value` and no exemplars is that metadata alone, as a
//! Prometheus receiver gives a family's: `description` its help and `unit` its unit. A point's row with a
//! `description` or `unit` carries its family's too, as an OTLP point does; a `histogram`'s is for `name`, not its
//! classic series. Its `type` gives the family's:
//!
//! | `type` | family's type |
//! |---|---|
//! | none | unknown |
//! | `gauge` | gauge |
//! | `sum` | counter where `isMonotonic` is true, else gauge |
//! | `histogram`, `exponentialHistogram` | histogram where `aggregationTemporality` is 2, else gauge histogram |
//! | `summary`, `info`, `stateset` | its own |
//!
//! remote_write 2.0 carries the same series, each label a string of the request's table, and a family's metadata on
//! each of its series rather than once a request. Metadata reaches this destination apart from points, a Prometheus
//! receiver giving it once a minute, so the destination remembers each family's latest, up to [`FAMILIES`] of them
//! and [`FAMILY_BYTES`] of their strings, and sends it on every series of the family: a series named the family, or a
//! classic histogram's or summary's series named it with its suffix. A row's `startTime` is each of its points' start
//! time. 1.0 has none, so drops it.
//!
//! A store refuses a point older than its series' newest, and Prometheus appends a `TimeSeries`' samples before its
//! histograms. So a series' points in a request go oldest first, one `TimeSeries` for each run of samples or of
//! histograms among them, a row's exemplars with its point's run and their own oldest first. Requests go side by side,
//! so nothing orders one request against another: a store takes points that arrive out of order only within its
//! out-of-order window.
//!
//! What an answer means, as Prometheus and every remote_write store answer:
//!
//! | status | meaning |
//! |---|---|
//! | 2xx | delivered |
//! | 202 to 2.0 naming nothing written | delivered: the store took it and has not counted it yet |
//! | other 2xx to 2.0 naming nothing written | the destination stalls: the store takes 1.0 alone, reading 2.0 as empty |
//! | 429, 5xx | retried, backing off |
//! | 400, 409, 413, 422 to 2.0 naming something written | delivered; what it did not write counts as unwritten |
//! | 400, 409, 413, 422 | split until the row at fault is alone, which is refused |
//! | 415 to 2.0 | the destination stalls: the store takes 1.0 alone |
//! | anything else | the destination stalls, naming the status |

use crate::sync::Mutex;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use prost::Message;

use super::IoError;
use super::http::{HttpTransport, Outcome, Protocol, Response, Sent, Unwritten};
use super::prometheus::{
    BucketSpan, Exemplar, ExemplarV2, Histogram, HistogramCount, HistogramZeroCount, Label, MetadataV2, MetricMetadata,
    MetricType, NAME_LABEL, ResetHint, Sample, TimeSeries, TimeSeriesV2,
};
use crate::format::row_value::{Read, RowValue};
use crate::io::settings::{PrometheusDestinationConfig, RemoteWriteVersion};

/// The `WriteRequest` this destination sends: its series, and each family's metadata once.
#[derive(Clone, PartialEq, prost::Message)]
struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<TimeSeries>,
    #[prost(message, repeated, tag = "3")]
    metadata: Vec<MetricMetadata>,
}

/// The `io.prometheus.write.v2.Request` this destination sends: its strings, and its series, each naming its strings
/// by their place in `symbols`.
#[derive(Clone, PartialEq, prost::Message)]
struct RequestV2 {
    #[prost(string, repeated, tag = "4")]
    symbols: Vec<String>,
    #[prost(message, repeated, tag = "5")]
    timeseries: Vec<TimeSeriesV2>,
}

/// The `Content-Type` of remote_write 2.0.
const V2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

/// The headers a 2.0 receiver answers with, saying how many of each it wrote.
const WRITTEN: [&str; 3] = [
    "x-prometheus-remote-write-samples-written",
    "x-prometheus-remote-write-histograms-written",
    "x-prometheus-remote-write-exemplars-written",
];

/// How many families' metadata a 2.0 destination remembers. Past it, a new family's takes the place of another's.
const FAMILIES: usize = 10_000;

/// How many bytes of names, help and units a 2.0 destination remembers. Past it, a new family's takes the place of
/// others', and one larger than all of it goes only with its own request.
const FAMILY_BYTES: usize = 16 << 20;

/// Each family's latest metadata, by its name, within [`FAMILIES`] and [`FAMILY_BYTES`].
#[derive(Debug, Default)]
struct Families {
    by_name: HashMap<String, MetricMetadata>,
    bytes: usize,
}

impl Families {
    fn remember(&mut self, metadata: &MetricMetadata) {
        let size = |m: &MetricMetadata| m.metric_family_name.len() + m.help.len() + m.unit.len();
        if let Some(old) = self.by_name.remove(&metadata.metric_family_name) {
            self.bytes -= size(&old);
        }
        if size(metadata) > FAMILY_BYTES {
            return;
        }
        while self.by_name.len() >= FAMILIES || self.bytes + size(metadata) > FAMILY_BYTES {
            let evicted = self.by_name.keys().next().cloned().expect("a full map has a key");
            let old = self.by_name.remove(&evicted).expect("the key is in the map");
            self.bytes -= size(&old);
        }
        self.bytes += size(metadata);
        self.by_name
            .insert(metadata.metric_family_name.clone(), metadata.clone());
    }
}
/// One record as the points it sends, each of its own series, all at the record's time, and its family's metadata:
/// the payload transform encodes for this destination. A record is sent or refused whole.
#[derive(Clone, PartialEq, prost::Message)]
struct Row {
    #[prost(message, repeated, tag = "1")]
    points: Vec<SeriesPoint>,
    /// Milliseconds since the epoch, or [`METADATA_TIME`] for metadata alone.
    #[prost(int64, tag = "2")]
    time: i64,
    /// When its points' series started counting, in milliseconds since the epoch; 0 for unknown.
    #[prost(int64, tag = "3")]
    start: i64,
    #[prost(message, optional, tag = "4")]
    metadata: Option<MetricMetadata>,
}

/// The time of a record that is metadata alone, which has none.
const METADATA_TIME: i64 = i64::MIN;

/// What a record sends of one series.
#[derive(Clone, PartialEq, prost::Message)]
struct SeriesPoint {
    /// Its series' labels, `__name__` among them, sorted by name, as a `TimeSeries` carries them: [`Labels`]
    /// encoded.
    #[prost(bytes = "bytes", tag = "1")]
    labels: Bytes,
    /// None for a record that carries its series' exemplars alone.
    #[prost(oneof = "Point", tags = "2, 3")]
    point: Option<Point>,
    /// As they are sent, their labels sorted by name.
    #[prost(message, repeated, tag = "4")]
    exemplars: Vec<Exemplar>,
}

/// What a record sends of a series at its time.
#[derive(Clone, PartialEq, prost::Oneof)]
enum Point {
    #[prost(double, tag = "2")]
    Sample(f64),
    /// As it is sent, its timestamp the record's time.
    #[prost(message, boxed, tag = "3")]
    Histogram(Box<Histogram>),
}

/// A series' labels, encoded as the field `labels` of a `TimeSeries` is, so a series' labels go into a request as
/// its payload holds them.
#[derive(Clone, PartialEq, prost::Message)]
struct Labels {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<Label>,
}

/// A record's payload as this destination holds it until a request carries it.
#[derive(Clone, Debug)]
pub struct Item {
    /// What the payload's labels are read from in place when a request carries it.
    payload: Bytes,
    /// What it adds to a request, as [`Protocol::size`] counts it.
    size: usize,
    /// How many samples, histograms and exemplars it sends, as [`WRITTEN`] names them.
    sent: [u32; 3],
}

/// The finest schema Prometheus takes.
const FINEST_SCHEMA: i64 = 8;

/// The coarsest schema Prometheus takes.
const COARSEST_SCHEMA: i64 = -4;

/// The least count a double cannot tell from the one after it, so an integer histogram carries only counts below it.
const INEXACT_FROM: f64 = 9_007_199_254_740_992.0;

/// The label of a classic histogram's `_bucket` series that names where its bucket ends.
const BUCKET_LABEL: &str = "le";

/// remote_write's framing and answers for one URL.
#[derive(Clone, Debug)]
pub struct RemoteWrite {
    /// The URL's trailing slashes, which the transport trims off its base address and this puts back.
    path: String,
    version: RemoteWriteVersion,
    /// The metadata 2.0 sends on the series of families a request carries none of.
    families: Arc<Mutex<Families>>,
    /// Counts what a 2.0 store says it did not write, where the destination reports on itself.
    unwritten: Option<Unwritten>,
}

impl RemoteWrite {
    pub fn new(config: &PrometheusDestinationConfig) -> RemoteWrite {
        let url = config.address.url.as_str();
        RemoteWrite {
            path: url[url.trim_end_matches('/').len()..].to_string(),
            version: config.version,
            families: Arc::default(),
            unwritten: None,
        }
    }

    pub fn with_unwritten(mut self, unwritten: Unwritten) -> Self {
        self.unwritten = Some(unwritten);
        self
    }
}

/// A transport to `config.url` that sends remote_write of its version, carrying its committed headers and
/// `credentials`, each a header's name and its value as this worker resolved it.
pub fn transport(
    config: &PrometheusDestinationConfig,
    credentials: &[(String, String)],
    agent: &ureq::config::Config,
) -> HttpTransport {
    let (content_type, version) = match config.version {
        RemoteWriteVersion::V1 => ("application/x-protobuf", "0.1.0"),
        RemoteWriteVersion::V2 => (V2_CONTENT_TYPE, "2.0.0"),
    };
    let mut headers: Vec<(String, String)> = config.headers.iter().chain(credentials).cloned().collect();
    headers.push(("Content-Encoding".to_string(), "snappy".to_string()));
    headers.push(("X-Prometheus-Remote-Write-Version".to_string(), version.to_string()));
    // A redirect would land nothing and carry the credential headers to wherever it points.
    HttpTransport::new(&config.address.url, content_type, headers, agent).without_redirects()
}

/// Opens destination `d` with its kind's settings `c`; it names itself `d` in its log lines and counts into `metrics`
/// as `d`.
pub(crate) fn open(
    c: &PrometheusDestinationConfig,
    d: &crate::io::settings::DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &crate::io::secrets::HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let credentials = super::http::credential_headers("prometheus destination", &c.credentials, secrets)?;
    let config = super::http::agent_config(d.tls.as_ref(), secrets)?;
    let protocol = RemoteWrite::new(c).with_unwritten(Unwritten::new(metrics.clone(), d.id, &d.name));
    let made = c.clone();
    let make = move || transport(&made, &credentials, &config);
    Ok(Box::new(
        super::http::HttpDestinationBuilder::new(protocol)
            .with_subject(&d.name)
            .with_metrics(metrics, d.id)
            .with_max_request_bytes(c.max_request_bytes)
            .with_stall_after(d.stall_after)
            .with_senders_from(make, c.in_flight, account),
    ))
}

/// A number: an int, a double, or a duration's microseconds. A NaN keeps its bits, so a staleness marker stays one.
fn number(v: RowValue) -> Option<f64> {
    match v.read() {
        Read::F64(f) => Some(f),
        Read::I64(i) | Read::Duration(i) => Some(i as f64),
        _ => None,
    }
}

/// A whole number, as the record's JSON shows one: an int, or a duration's microseconds.
fn whole(v: RowValue) -> Option<i64> {
    match v.read() {
        Read::I64(i) | Read::Duration(i) => Some(i),
        _ => None,
    }
}

/// Text, as the record's JSON shows it: a string, a datetime or bytes.
fn string(v: RowValue<'_>) -> Option<Cow<'_, str>> {
    v.read().text()
}

/// A datetime in milliseconds since the epoch: a time, or text in a form a datetime is written in.
fn datetime(v: RowValue) -> Option<i64> {
    let micros = match v.read() {
        Read::DateTime(micros) => micros,
        Read::Str(text) => crate::ops::timeparse::parse_auto(&text)?,
        _ => return None,
    };
    Some(micros.div_euclid(1000))
}

/// An object's members that have a value.
fn members(v: RowValue<'_>) -> Option<Vec<(Cow<'_, str>, RowValue<'_>)>> {
    match v.read() {
        Read::Object(members) => Some(members),
        _ => None,
    }
}

fn items(v: RowValue<'_>) -> Option<Vec<RowValue<'_>>> {
    match v.read() {
        Read::Array(items) => Some(items),
        _ => None,
    }
}

/// The member `name` of `members`.
fn member<'r>(members: &[(Cow<'r, str>, RowValue<'r>)], name: &str) -> Option<RowValue<'r>> {
    members.iter().find(|(given, _)| given == name).map(|(_, value)| *value)
}

/// The record's fields this destination reads, each none where it has no value.
#[derive(Default)]
struct Fields<'r> {
    name: Option<RowValue<'r>>,
    value: Option<RowValue<'r>>,
    time: Option<RowValue<'r>>,
    attributes: Option<RowValue<'r>>,
    kind: Option<RowValue<'r>>,
    aggregation_temporality: Option<RowValue<'r>>,
    count: Option<RowValue<'r>>,
    sum: Option<RowValue<'r>>,
    bucket_counts: Option<RowValue<'r>>,
    explicit_bounds: Option<RowValue<'r>>,
    reset_hint: Option<RowValue<'r>>,
    scale: Option<RowValue<'r>>,
    zero_count: Option<RowValue<'r>>,
    zero_threshold: Option<RowValue<'r>>,
    positive: Option<RowValue<'r>>,
    negative: Option<RowValue<'r>>,
    exemplars: Option<RowValue<'r>>,
    description: Option<RowValue<'r>>,
    unit: Option<RowValue<'r>>,
    is_monotonic: Option<RowValue<'r>>,
    start_time: Option<RowValue<'r>>,
}

impl<'r> Fields<'r> {
    fn read(record: RowValue<'r>) -> Fields<'r> {
        let mut fields = Fields::default();
        for (key, value) in members(record).unwrap_or_default() {
            let field = match &*key {
                "name" => &mut fields.name,
                "value" => &mut fields.value,
                "time" => &mut fields.time,
                "attributes" => &mut fields.attributes,
                "type" => &mut fields.kind,
                "aggregationTemporality" => &mut fields.aggregation_temporality,
                "count" => &mut fields.count,
                "sum" => &mut fields.sum,
                "bucketCounts" => &mut fields.bucket_counts,
                "explicitBounds" => &mut fields.explicit_bounds,
                "resetHint" => &mut fields.reset_hint,
                "scale" => &mut fields.scale,
                "zeroCount" => &mut fields.zero_count,
                "zeroThreshold" => &mut fields.zero_threshold,
                "positive" => &mut fields.positive,
                "negative" => &mut fields.negative,
                "exemplars" => &mut fields.exemplars,
                "description" => &mut fields.description,
                "unit" => &mut fields.unit,
                "isMonotonic" => &mut fields.is_monotonic,
                "startTime" => &mut fields.start_time,
                _ => continue,
            };
            *field = Some(value);
        }
        fields
    }
}

/// The type of the family of a record of `fields`, as the module's table gives it.
fn metric_type(fields: &Fields) -> Result<MetricType, String> {
    let kind = match fields.kind {
        None => return Ok(MetricType::Unknown),
        Some(kind) => string(kind).ok_or("a record's type is a string in the field type")?,
    };
    let cumulative = fields.aggregation_temporality.and_then(whole) == Some(2);
    Ok(match &*kind {
        "gauge" => MetricType::Gauge,
        "sum"
            if fields
                .is_monotonic
                .is_some_and(|v| matches!(v.read(), Read::Bool(true))) =>
        {
            MetricType::Counter
        }
        "sum" => MetricType::Gauge,
        "histogram" | "exponentialHistogram" if cumulative => MetricType::Histogram,
        "histogram" | "exponentialHistogram" => MetricType::GaugeHistogram,
        "summary" => MetricType::Summary,
        "info" => MetricType::Info,
        "stateset" => MetricType::Stateset,
        kind => {
            return Err(format!(
                "a family's type is gauge, sum, histogram, exponentialHistogram, summary, info or stateset, and \
                 {kind:?} is none of them"
            ));
        }
    })
}

/// The text of a string field, empty when it is none or no string.
fn text(value: Option<RowValue<'_>>) -> Cow<'_, str> {
    value.and_then(string).unwrap_or_default()
}

/// The metadata of `name`'s family, from the record of `fields`.
fn metadata(fields: &Fields, name: &str) -> Result<MetricMetadata, String> {
    Ok(MetricMetadata {
        r#type: metric_type(fields)? as i32,
        metric_family_name: name.to_string(),
        help: text(fields.description).into_owned(),
        unit: text(fields.unit).into_owned(),
    })
}

/// A sample's value.
fn sample(fields: &Fields) -> Result<f64, String> {
    (fields.value.and_then(number)).ok_or_else(|| "a sample's value is a number in the field value".into())
}

/// The label value of an attribute, none when it is null or the empty string, as Prometheus reads a label with no
/// value. A scalar is its text as the record's JSON shows it. `what` names the attribute in a refusal.
fn label_value(value: RowValue<'_>, what: impl FnOnce() -> String) -> Result<Option<String>, String> {
    let value = match value.read() {
        Read::Null => return Ok(None),
        Read::Bool(b) => b.to_string(),
        Read::I64(i) | Read::Duration(i) => i.to_string(),
        Read::F64(f) => format!("{f:?}"),
        Read::Array(_) | Read::Object(_) => return Err(format!("{} is no string, and a label's value is one", what())),
        text => text.text().expect("a string, a datetime or bytes").into_owned(),
    };
    Ok(Some(value).filter(|v| !v.is_empty()))
}

/// The most runes Prometheus stores in an exemplar's label names and values together.
const EXEMPLAR_LABEL_RUNES: usize = 128;

/// The exemplars of `items` Prometheus stores, each at its own time or else at `time`, the record's. Prometheus drops
/// an exemplar it cannot store and keeps its sample, so one that is not an exemplar is left out, not refused.
fn exemplars(items: Vec<RowValue<'_>>, time: i64) -> Vec<Exemplar> {
    items.into_iter().filter_map(|item| exemplar(item, time)).collect()
}

/// One exemplar, `{time, value, traceId, spanId, filteredAttributes}`, as a Prometheus receiver gives it and OTLP's
/// shares. None when it has no value or time Prometheus reads, or its trace and span alone pass
/// [`EXEMPLAR_LABEL_RUNES`]. An attribute that is no label, or names the trace or span label again, is left out, and
/// so are all of them where they would pass that limit: the trace and span are what an exemplar is for.
fn exemplar(item: RowValue<'_>, time: i64) -> Option<Exemplar> {
    let item = members(item)?;
    let timestamp = match member(&item, "time") {
        None => time,
        Some(at) => datetime(at)?,
    };
    let value = member(&item, "value").and_then(number)?;
    let mut ids = Vec::new();
    for (field, name) in [("traceId", "trace_id"), ("spanId", "span_id")] {
        if let Some(id) = member(&item, field).and_then(string)
            && !id.is_empty()
        {
            ids.push(Label {
                name: name.to_string(),
                value: id.into_owned(),
            });
        }
    }
    let mut attributes = Vec::new();
    if let Some(object) = member(&item, "filteredAttributes").and_then(members) {
        for (name, value) in object {
            if name.is_empty() || ids.iter().any(|id| id.name == name) {
                continue;
            }
            if let Ok(Some(value)) = label_value(value, String::new) {
                attributes.push(Label {
                    name: name.into_owned(),
                    value,
                });
            }
        }
    }
    let runes = |labels: &[Label]| -> usize {
        (labels.iter())
            .map(|l| l.name.chars().count() + l.value.chars().count())
            .sum()
    };
    if runes(&ids) > EXEMPLAR_LABEL_RUNES {
        return None;
    }
    if runes(&ids) + runes(&attributes) > EXEMPLAR_LABEL_RUNES {
        attributes.clear();
    }
    let mut labels = ids;
    labels.append(&mut attributes);
    labels.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Some(Exemplar {
        labels,
        value,
        timestamp,
    })
}

/// Prometheus's hash of `labels`, sorted by name: the xxhash64 of each name and value, each followed by `0xff`.
fn labels_hash(labels: &[Label]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = twox_hash::XxHash64::with_seed(0);
    for label in labels {
        for part in [&label.name, &label.value] {
            hasher.write(part.as_bytes());
            hasher.write(&[0xff]);
        }
    }
    hasher.finish()
}

/// A count in `field`: a number, not negative.
fn count(value: RowValue<'_>, field: &str) -> Result<f64, String> {
    match number(value) {
        Some(count) if count >= 0.0 && count.is_finite() => Ok(count),
        Some(count) => Err(format!(
            "a histogram's {field} is {count}, and a count is a number of zero or more"
        )),
        None => Err(format!("a histogram's {field} is a number")),
    }
}

/// The counts of the array in `field`, none when it is absent.
fn counts(value: Option<RowValue<'_>>, field: &str) -> Result<Vec<f64>, String> {
    match value {
        None => Ok(Vec::new()),
        Some(value) => (items(value))
            .ok_or_else(|| format!("a histogram's {field} is an array of counts"))?
            .into_iter()
            .map(|c| count(c, field))
            .collect(),
    }
}

/// Whether a sum or histogram is cumulative, as its `aggregationTemporality` says: it is when that is 2. A gauge
/// histogram, or a sum that does not say, has none, and is not cumulative.
fn cumulative(fields: &Fields) -> Result<bool, String> {
    match fields.aggregation_temporality.map(whole) {
        None => Ok(false),
        Some(Some(2)) => Ok(true),
        Some(Some(1)) => Err(
            "this point is a delta, and the destination sends no delta; a cumulative one has aggregationTemporality 2"
                .into(),
        ),
        Some(_) => Err("a point's aggregationTemporality is 2 (cumulative) or absent".into()),
    }
}

/// A histogram's `count` and `sum`.
fn count_and_sum(fields: &Fields) -> Result<(f64, f64), String> {
    let count = count(
        fields
            .count
            .ok_or("a histogram's count is a number in the field count")?,
        "count",
    )?;
    let sum = (fields.sum.and_then(number)).ok_or("a histogram's sum is a number in the field sum")?;
    Ok((count, sum))
}

/// The reset hint a histogram carries: its `resetHint`, `yes` or `no`, as Prometheus's receiver gives it; else
/// unknown for a cumulative one and gauge for a gauge histogram.
fn reset_hint(fields: &Fields) -> Result<ResetHint, String> {
    let cumulative = cumulative(fields)?;
    let Some(hint) = fields.reset_hint else {
        return Ok(if cumulative {
            ResetHint::Unknown
        } else {
            ResetHint::Gauge
        });
    };
    let given = match string(hint).as_deref() {
        Some("yes") => ResetHint::Yes,
        Some("no") => ResetHint::No,
        _ => return Err("a histogram's resetHint is \"yes\", \"no\" or none".into()),
    };
    if !cumulative {
        return Err(
            "this histogram has a resetHint, which says whether a cumulative histogram reset, and no \
             aggregationTemporality, which makes it a gauge histogram"
                .into(),
        );
    }
    Ok(given)
}

/// A histogram as sent but for its buckets and timestamp, with float counts: its `count`, `sum`, `zeroCount` and
/// `zeroThreshold`, and its reset hint.
fn histogram(fields: &Fields) -> Result<Histogram, String> {
    let reset_hint = reset_hint(fields)?;
    let (count, sum) = count_and_sum(fields)?;
    let zero_count = (fields.zero_count).map_or(Ok(0.0), |z| self::count(z, "zeroCount"))?;
    let zero_threshold = match fields.zero_threshold {
        None => 0.0,
        Some(threshold) => {
            (number(threshold).filter(|t| t.is_finite())).ok_or("a histogram's zeroThreshold is a number")?
        }
    };
    Ok(Histogram {
        count: Some(HistogramCount::Float(count)),
        sum,
        zero_threshold,
        zero_count: Some(HistogramZeroCount::Float(zero_count)),
        reset_hint: reset_hint as i32,
        ..Histogram::default()
    })
}

/// An exponential histogram, its schema `scale` downscaled to the finest Prometheus takes.
fn exponential(fields: &Fields) -> Result<Histogram, String> {
    let mut h = histogram(fields)?;
    let scale =
        (fields.scale.and_then(whole)).ok_or("an exponential histogram's scale is an integer in the field scale")?;
    if scale < COARSEST_SCHEMA {
        return Err(format!(
            "this histogram's scale is {scale}, and the destination sends none coarser than {COARSEST_SCHEMA}"
        ));
    }
    // Prometheus's own OTLP ingest downscales a finer histogram the same way, merging buckets.
    let by = u32::try_from(scale - FINEST_SCHEMA).unwrap_or(0);
    h.schema = scale.min(FINEST_SCHEMA) as i32;
    (h.positive_spans, h.positive_counts) = side(fields.positive, "positive", by)?;
    (h.negative_spans, h.negative_counts) = side(fields.negative, "negative", by)?;
    Ok(integral(h))
}

/// One side of an exponential histogram, `{offset, bucketCounts}` in OTLP's buckets, as Prometheus's spans and the
/// count of each bucket they cover, its buckets merged `by` schemas coarser.
fn side(value: Option<RowValue<'_>>, field: &str, by: u32) -> Result<(Vec<BucketSpan>, Vec<f64>), String> {
    let (offset, counts) = match value {
        None => return Ok((Vec::new(), Vec::new())),
        Some(side) => {
            let side = members(side)
                .ok_or_else(|| format!("a histogram's {field} is an object of offset and bucketCounts"))?;
            let offset = match member(&side, "offset") {
                None => 0,
                Some(offset) => whole(offset)
                    // OTLP's offset is 32 bits, which keeps each index within an i64.
                    .filter(|offset| i32::try_from(*offset).is_ok())
                    .ok_or_else(|| format!("a histogram's {field}.offset is a 32-bit integer"))?,
            };
            (
                offset,
                counts(member(&side, "bucketCounts"), &format!("{field}.bucketCounts"))?,
            )
        }
    };
    // A shift past 63 leaves each index's sign, as 63 does.
    let by = by.min(63);
    let first = offset >> by;
    let mut merged: Vec<f64> = Vec::new();
    for (i, count) in counts.into_iter().enumerate() {
        let at = (((offset + i as i64) >> by) - first) as usize;
        if merged.len() <= at {
            merged.resize(at + 1, 0.0);
        }
        merged[at] += count;
    }
    // OTLP's bucket i ends where Prometheus's bucket i + 1 does.
    spans(first + 1, &merged)
}

/// A sample of a classic histogram: its suffix to the record's name, its `le` label if a bucket's, and its value.
type ClassicSample = (&'static str, Option<String>, f64);

/// A histogram of explicit buckets as Prometheus's classic series, and its bounds.
fn classic(fields: &Fields) -> Result<(Vec<ClassicSample>, Vec<f64>), String> {
    cumulative(fields)?;
    let (count, sum) = count_and_sum(fields)?;
    let bounds = match fields.explicit_bounds.and_then(items) {
        Some(bounds) => bounds
            .into_iter()
            .map(number)
            .collect::<Option<Vec<f64>>>()
            .ok_or("a histogram's explicitBounds are numbers")?,
        _ => return Err("a histogram's bounds are an array in the field explicitBounds".into()),
    };
    if bounds.iter().any(|b| !b.is_finite()) || bounds.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err("a histogram's explicitBounds increase, each past the one before".into());
    }
    let counts = counts(fields.bucket_counts, "bucketCounts")?;
    if counts.len() != bounds.len() + 1 {
        return Err(format!(
            "a histogram's bucketCounts are one more than its explicitBounds, and this one has {} for {}",
            counts.len(),
            bounds.len()
        ));
    }
    // Each bound in the shortest form that reads back as itself.
    let ends = (bounds.iter().map(f64::to_string)).chain(std::iter::once("+Inf".to_string()));
    let mut below = 0.0;
    let mut samples: Vec<_> = (ends.zip(counts))
        .map(|(end, count)| {
            below += count;
            ("_bucket", Some(end), below)
        })
        .collect();
    samples.push(("_sum", None, sum));
    samples.push(("_count", None, count));
    Ok((samples, bounds))
}
/// The spans over `counts`, bucket `start` the first, and the count of each bucket they cover. Prometheus leaves
/// out empty buckets at either end, and starts a new span past more than two in a row.
fn spans(start: i64, counts: &[f64]) -> Result<(Vec<BucketSpan>, Vec<f64>), String> {
    let mut spans: Vec<BucketSpan> = Vec::new();
    let mut covered = Vec::new();
    // The bucket past the last one covered.
    let mut end: Option<i64> = None;
    for (i, &count) in counts.iter().enumerate() {
        if count == 0.0 {
            continue;
        }
        let at = start + i as i64;
        match (end, spans.last_mut()) {
            (Some(end), Some(span)) if at - end <= 2 => {
                covered.extend((end..at).map(|_| 0.0));
                span.length += (at - end) as u32 + 1;
            }
            _ => {
                let offset = at - end.unwrap_or(0);
                spans.push(BucketSpan {
                    offset: i32::try_from(offset)
                        .map_err(|_| "a histogram's bucket lies past the range remote_write carries")?,
                    length: 1,
                });
            }
        }
        covered.push(count);
        end = Some(at + 1);
    }
    Ok((spans, covered))
}

/// `h` with integer counts, the buckets' as deltas from the one before, when every count of it is whole and
/// exact in a double; else `h` as it is.
fn integral(mut h: Histogram) -> Histogram {
    let (Some(HistogramCount::Float(count)), Some(HistogramZeroCount::Float(zero))) = (&h.count, &h.zero_count) else {
        return h;
    };
    let (count, zero) = (*count, *zero);
    let whole = |c: &f64| c.fract() == 0.0 && *c < INEXACT_FROM;
    if !([count, zero].iter().chain(&h.positive_counts).chain(&h.negative_counts)).all(whole) {
        return h;
    }
    let deltas = |counts: Vec<f64>| {
        let mut before = 0;
        (counts.into_iter())
            .map(|c| {
                let c = c as i64;
                let delta = c - before;
                before = c;
                delta
            })
            .collect()
    };
    h.count = Some(HistogramCount::Int(count as u64));
    h.zero_count = Some(HistogramZeroCount::Int(zero as u64));
    h.positive_deltas = deltas(std::mem::take(&mut h.positive_counts));
    h.negative_deltas = deltas(std::mem::take(&mut h.negative_counts));
    h
}

/// The payload transform encodes of `record` for a Prometheus destination, or why the destination could never send
/// it.
///
/// `name` a non-empty string, `time` a datetime, and `attributes` absent, null, or an object whose values are
/// scalars. An attribute that is null or the empty string is no label, as Prometheus reads a label with no value. A
/// NaN or an infinity is sent as it is, and a NaN keeps its bits.
///
/// A sample has `value` a number. A histogram has `count` and `sum` numbers, and `aggregationTemporality` 2 for a
/// cumulative histogram or none for a gauge histogram.
///
/// An exponential histogram has `scale` an integer from -4 up, `positive` and `negative` each none or
/// `{offset, bucketCounts}`, `zeroCount` and `zeroThreshold` numbers or none for 0, and `resetHint` `"yes"` or
/// `"no"` on a cumulative one, or none. Its counts are sent as integers when every one is whole, else as floats.
///
/// A `histogram` has `explicitBounds` increasing and one more `bucketCounts`, and no `le` attribute, which its
/// `_bucket` series uses.
///
/// `exemplars` is absent, null, or an array of objects, each with `value` a number, `time` a datetime or none for
/// the record's, `traceId` and `spanId` strings, and `filteredAttributes` an object of labels whose values are
/// scalars. What is not is left out, as [`exemplars`] says, and never refuses the record. A record of no `type`,
/// `gauge` or `sum` with `value` none and some exemplars sends those alone.
///
/// A record of `time`, `value`, `count` and `exemplars` all none or empty is its family's metadata alone, and sends no
/// series. Its `type` is none or one the module's table names. A point's record whose `description` or `unit` is a
/// non-empty string carries its family's metadata too. Each of `description` and `unit` is none or a string; one
/// that is no string reads as none.
///
/// `startTime` is a datetime, or none; one that is no datetime reads as none.
///
/// Other fields are not read.
pub(crate) fn payload(record: RowValue) -> Result<Vec<u8>, String> {
    row(record).map(|row| row.encode_to_vec())
}

fn row(record: RowValue) -> Result<Row, String> {
    let fields = Fields::read(record);
    let name = match fields.name.and_then(string) {
        Some(name) if !name.is_empty() => name.into_owned(),
        _ => return Err("a record's name is a non-empty string in the field name".into()),
    };
    let exemplar_items = fields.exemplars.and_then(items).unwrap_or_default();
    // Only a record of no time and no data is metadata: one with a time and nothing at it is a point missing its value,
    // and a histogram with no time is a point missing its time.
    if fields.time.is_none() && fields.value.is_none() && fields.count.is_none() && exemplar_items.is_empty() {
        return Ok(Row {
            points: Vec::new(),
            time: METADATA_TIME,
            start: 0,
            metadata: Some(metadata(&fields, &name)?),
        });
    }
    enum Shape {
        Sample(f64),
        /// Exemplars and no sample.
        Alone,
        Histogram(Box<Histogram>),
        Classic(Vec<ClassicSample>, Vec<f64>),
    }
    let time = (fields.time.and_then(datetime))
        .ok_or("a record's time is a datetime from the year 0 to 9999 in the field time")?;
    let start = fields.start_time.and_then(datetime).unwrap_or(0);
    let exemplars = exemplars(exemplar_items, time);
    // A Prometheus receiver gives a series' exemplars with no sample as a record of no value.
    let exemplars_alone = fields.value.is_none() && !exemplars.is_empty();
    let sample_shape = |fields: &Fields| {
        if exemplars_alone {
            Ok(Shape::Alone)
        } else {
            sample(fields).map(Shape::Sample)
        }
    };
    let shape = match fields.kind.map(string) {
        None => sample_shape(&fields)?,
        Some(Some(kind)) => match &*kind {
            "gauge" => sample_shape(&fields)?,
            "sum" => {
                cumulative(&fields)?;
                sample_shape(&fields)?
            }
            "exponentialHistogram" => Shape::Histogram(Box::new(exponential(&fields)?)),
            "histogram" => {
                let (samples, bounds) = classic(&fields)?;
                Shape::Classic(samples, bounds)
            }
            "summary" => {
                return Err(
                    "a summary goes to Prometheus as its quantile, _sum and _count series, each a sample".into(),
                );
            }
            kind => {
                return Err(format!(
                    "a record's type is gauge, sum, histogram or exponentialHistogram, and {kind:?} is none of them"
                ));
            }
        },
        Some(None) => return Err("a record's type is a string in the field type".into()),
    };
    let metadata = if text(fields.description).is_empty() && text(fields.unit).is_empty() {
        None
    } else {
        Some(metadata(&fields, &name)?)
    };
    let mut labels = vec![Label {
        name: NAME_LABEL.to_string(),
        value: name.clone(),
    }];
    if let Some(attributes) = fields.attributes {
        let attributes = members(attributes).ok_or("a record's attributes are an object of its labels")?;
        for (key, value) in attributes {
            if key.is_empty() {
                return Err("an attribute's name is empty, and a label's name is not".into());
            }
            if key == NAME_LABEL {
                return Err("the attribute __name__ would name the series, which the field name does".into());
            }
            if let Some(value) = label_value(value, || format!("the attribute {key:?}"))? {
                labels.push(Label {
                    name: key.into_owned(),
                    value,
                });
            }
        }
    }
    let encoded = |mut labels: Vec<Label>| {
        labels.sort_unstable_by(|a, b| (&a.name, &a.value).cmp(&(&b.name, &b.value)));
        Bytes::from(Labels { labels }.encode_to_vec())
    };
    let points = match shape {
        Shape::Sample(value) => vec![SeriesPoint {
            labels: encoded(labels),
            point: Some(Point::Sample(value)),
            exemplars,
        }],
        Shape::Alone => vec![SeriesPoint {
            labels: encoded(labels),
            point: None,
            exemplars,
        }],
        Shape::Histogram(mut h) => {
            h.timestamp = time;
            vec![SeriesPoint {
                labels: encoded(labels),
                point: Some(Point::Histogram(h)),
                exemplars,
            }]
        }
        Shape::Classic(samples, bounds) => {
            if labels.iter().any(|l| l.name == BUCKET_LABEL) {
                return Err(
                    "a histogram's attribute le would clash with the label le its _bucket series ends each bucket \
                     with"
                        .into(),
                );
            }
            let mut points: Vec<SeriesPoint> = (samples.into_iter())
                .map(|(suffix, end, value)| {
                    let mut labels = labels.clone();
                    labels[0].value = format!("{name}{suffix}");
                    labels.extend(end.map(|end| Label {
                        name: BUCKET_LABEL.to_string(),
                        value: end,
                    }));
                    SeriesPoint {
                        labels: encoded(labels),
                        point: Some(Point::Sample(value)),
                        exemplars: Vec::new(),
                    }
                })
                .collect();
            // The buckets lead the samples, the first ending at the first bound and the last at +Inf.
            for exemplar in exemplars {
                let bucket = bounds.partition_point(|&bound| bound < exemplar.value);
                points[bucket].exemplars.push(exemplar);
            }
            points
        }
    };
    Ok(Row {
        points,
        time,
        start,
        metadata,
    })
}

/// What a point holds on its sender beside its bytes, while a request is built of it: its place among its series'
/// points, and its series' in the request. Without it, a sender of one-label samples would hold about 9
/// times its bytes, which the count would miss.
const POINT_HELD: usize = 128;

/// What `row` adds to a request: each point's labels with their framing, the point's, a sample's or a histogram's
/// fixed fields and each of its buckets and spans at most, and each exemplar's fixed fields and labels. Its
/// metadata's strings with their framing and its type's, though a request sends its family's once. Each point counts
/// [`POINT_HELD`] too, so a request of small points holds no more than its bytes say.
fn size(row: &Row) -> usize {
    let label = |name: &str, value: &str| name.len() + value.len() + 6;
    let metadata = (row.metadata.as_ref()).map_or(0, |m| m.metric_family_name.len() + m.help.len() + m.unit.len() + 10);
    let points: usize = (row.points.iter())
        .map(|p| {
            let point = match &p.point {
                None => 0,
                Some(Point::Sample(_)) => 24,
                Some(Point::Histogram(h)) => {
                    let buckets = h.positive_deltas.len()
                        + h.positive_counts.len()
                        + h.negative_deltas.len()
                        + h.negative_counts.len();
                    let spans = h.positive_spans.len() + h.negative_spans.len();
                    64 + 9 * (buckets + spans)
                }
            };
            let exemplars: usize = (p.exemplars.iter())
                .map(|e| 24 + e.labels.iter().map(|l| label(&l.name, &l.value)).sum::<usize>())
                .sum();
            // Each label's framing, at most 6 bytes of it, is in the labels' bytes.
            p.labels.len() + point + exemplars + POINT_HELD
        })
        .sum();
    metadata + points
}

/// The samples, histograms and exemplars `row` sends.
fn sent(row: &Row) -> [u32; 3] {
    let mut sent = [0u32; 3];
    for point in &row.points {
        match point.point {
            Some(Point::Sample(_)) => sent[0] += 1,
            Some(Point::Histogram(_)) => sent[1] += 1,
            None => {}
        }
        sent[2] += u32::try_from(point.exemplars.len()).expect("a record holds far fewer than 2^32 exemplars");
    }
    sent
}

/// A point of a series as a request sends it.
struct Entry {
    /// Milliseconds since the epoch.
    time: i64,
    /// 0 where the request carries none.
    start: i64,
    point: Option<Point>,
    exemplars: Vec<Exemplar>,
}

/// What a request carries, read from its items' payloads: each series' labels and points, the series in the order
/// they came, and the items' metadata in their order, each marked whether it is a record's of metadata alone.
#[derive(Default)]
struct Gathered {
    series: Vec<(Bytes, Vec<Entry>)>,
    metadata: Vec<(bool, MetricMetadata)>,
}

impl RemoteWrite {
    fn gather(&self, items: &[Item]) -> Gathered {
        let mut gathered = Gathered::default();
        let mut at: HashMap<Bytes, usize> = HashMap::new();
        for item in items {
            // Decoded from `Bytes`, its labels are slices of the payload, not copies.
            let row = Row::decode(item.payload.clone()).expect("a payload decoded when the destination took it");
            if let Some(metadata) = row.metadata {
                gathered.metadata.push((row.time == METADATA_TIME, metadata));
            }
            let start = match self.version {
                RemoteWriteVersion::V1 => 0,
                RemoteWriteVersion::V2 => row.start,
            };
            for point in row.points {
                let i = match at.get(&point.labels) {
                    Some(&i) => i,
                    None => {
                        at.insert(point.labels.clone(), gathered.series.len());
                        gathered.series.push((point.labels, Vec::new()));
                        gathered.series.len() - 1
                    }
                };
                gathered.series[i].1.push(Entry {
                    time: row.time,
                    start,
                    point: point.point,
                    exemplars: point.exemplars,
                });
            }
        }
        gathered
    }
}

/// A series' points as 1.0 sends them, but for its labels: oldest first, one `TimeSeries` for each run of samples or
/// of histograms among them, each run's exemplars in the order Prometheus keeps them.
fn runs(mut entries: Vec<Entry>) -> Vec<TimeSeries> {
    // Stable, so points at one time go in the order they came.
    entries.sort_by_key(|entry| entry.time);
    let is_sample = |point: &Point| matches!(point, Point::Sample(_));
    let mut runs: Vec<TimeSeries> = Vec::new();
    // Whether the last run holds samples, none while it holds exemplars alone. Exemplars alone join any run.
    let mut kind: Option<bool> = None;
    for entry in entries {
        let this = entry.point.as_ref().map(is_sample);
        let joins = !runs.is_empty()
            && match (kind, this) {
                (Some(last), Some(this)) => last == this,
                _ => true,
            };
        if !joins {
            kind = None;
            runs.push(TimeSeries::default());
        }
        kind = kind.or(this);
        let run = runs.last_mut().expect("a run was pushed for the first point");
        match entry.point {
            None => {}
            Some(Point::Sample(value)) => run.samples.push(Sample {
                value,
                timestamp: entry.time,
                start_timestamp: entry.start,
            }),
            Some(Point::Histogram(h)) => run.histograms.push(Histogram {
                start_timestamp: entry.start,
                ..*h
            }),
        }
        run.exemplars.extend(entry.exemplars);
    }
    for run in &mut runs {
        // Prometheus keeps an exemplar at its series' newest time only when it comes no earlier in this order.
        run.exemplars.sort_by(|a, b| {
            (a.timestamp.cmp(&b.timestamp))
                .then(a.value.total_cmp(&b.value))
                .then_with(|| labels_hash(&a.labels).cmp(&labels_hash(&b.labels)))
        });
    }
    runs
}

impl RemoteWrite {
    /// `gathered` as a 1.0 `WriteRequest`, written into `request`. Each run of a series is a `TimeSeries`, its labels
    /// as its payload holds them. Each family's metadata is written once, and a record of metadata alone supplies it
    /// before a point does.
    fn v1(&self, gathered: Gathered, mut request: Vec<u8>) -> Vec<u8> {
        for (labels, entries) in gathered.series {
            for run in runs(entries) {
                // A message's fields may come in any order and in parts, so its labels go ahead of the rest.
                prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, &mut request);
                prost::encoding::encode_varint((labels.len() + run.encoded_len()) as u64, &mut request);
                request.extend_from_slice(&labels);
                run.encode(&mut request).expect("a Vec grows to hold what is encoded");
            }
        }
        let mut families: HashSet<String> = HashSet::new();
        let (alone, points): (Vec<_>, Vec<_>) = gathered.metadata.into_iter().partition(|(alone, _)| *alone);
        let metadata = (alone.into_iter().chain(points))
            .map(|(_, metadata)| metadata)
            .filter(|m| families.insert(m.metric_family_name.clone()))
            .collect();
        (WriteRequest {
            timeseries: Vec::new(),
            metadata,
        })
        .encode(&mut request)
        .expect("a Vec grows to hold what is encoded");
        request
    }

    /// `gathered` as a 2.0 request, written into `request`, its strings each once in its table. Each series carries its
    /// family's metadata where this destination knows it, and metadata the request holds wins over what it remembers.
    fn v2(&self, gathered: Gathered, mut request: Vec<u8>) -> Vec<u8> {
        let mut families = self.families.lock();
        // The request's own metadata goes whatever the remembered families' bounds evict.
        let mut own: HashMap<&str, &MetricMetadata> = HashMap::new();
        for (_, metadata) in &gathered.metadata {
            families.remember(metadata);
            own.insert(&metadata.metric_family_name, metadata);
        }
        let known = |family: &str| own.get(family).copied().or_else(|| families.by_name.get(family));
        let mut symbols = Symbols::default();
        for (labels, entries) in gathered.series {
            let labels = Labels::decode(labels).expect("labels this destination encoded").labels;
            let metadata = (labels.iter())
                .find(|l| l.name == NAME_LABEL)
                .and_then(|name| family_of(known, &name.value))
                .map(|m| MetadataV2 {
                    r#type: m.r#type,
                    help_ref: symbols.of(&m.help),
                    unit_ref: symbols.of(&m.unit),
                });
            let labels_refs = symbols.labels(&labels);
            for run in runs(entries) {
                let series = TimeSeriesV2 {
                    labels_refs: labels_refs.clone(),
                    samples: run.samples,
                    histograms: run.histograms,
                    exemplars: (run.exemplars.into_iter())
                        .map(|e| ExemplarV2 {
                            labels_refs: symbols.labels(&e.labels),
                            value: e.value,
                            timestamp: e.timestamp,
                        })
                        .collect(),
                    metadata: metadata.clone(),
                };
                prost::encoding::message::encode(5, &series, &mut request);
            }
        }
        // The table goes after the series that name its strings: a message's fields may come in any order.
        (RequestV2 {
            symbols: symbols.table,
            timeseries: Vec::new(),
        })
        .encode(&mut request)
        .expect("a Vec grows to hold what is encoded");
        request
    }
}

/// Whether a 2.0 store's answer says it wrote any sample, histogram or exemplar of the request.
fn wrote_any(response: &Response) -> bool {
    WRITTEN
        .iter()
        .any(|h| response.header(h).and_then(|v| v.trim().parse::<u64>().ok()) > Some(0))
}

/// Counts what a 2.0 store's answer says it wrote short of what `items` sent, kind by kind. A store writes a request
/// in part when it refuses some of it without refusing the request, and does not say which, so the rest is not sent
/// again: that would write twice what it wrote.
///
/// `missing` stands for a count the store leaves out: `None` where that says nothing of the kind, as on a success, and
/// `Some(0)` on a refusal, which wrote none of a kind it does not count.
fn note_unwritten(unwritten: &Unwritten, response: &Response, items: &[Item], missing: Option<u64>) {
    for (i, (header, kind)) in WRITTEN.into_iter().zip(["sample", "histogram", "exemplar"]).enumerate() {
        let Some(written) = response
            .header(header)
            .and_then(|v| v.trim().parse::<u64>().ok())
            .or(missing)
        else {
            continue;
        };
        let sent: u64 = items.iter().map(|item| u64::from(item.sent[i])).sum();
        if written < sent {
            unwritten.note(kind, sent - written, || {
                format!("the store wrote {written} of {sent} {kind}(s) of a request")
            });
        }
    }
}

/// The metadata of the family a series named `name` is of: the family of that name, or a classic histogram's or
/// summary's whose series it is by its suffix.
fn family_of<'a>(known: impl Fn(&str) -> Option<&'a MetricMetadata>, name: &str) -> Option<&'a MetricMetadata> {
    if let Some(m) = known(name) {
        return Some(m);
    }
    let suffixed = |kinds: &[MetricType], suffixes: &[&str]| {
        (suffixes.iter())
            .filter_map(|suffix| name.strip_suffix(suffix))
            .filter_map(&known)
            .find(|m| kinds.iter().any(|k| *k as i32 == m.r#type))
    };
    // This destination sends a gauge histogram's classic series as `_sum` and `_count`, as OpenMetrics' `_gsum` and
    // `_gcount` come from a scrape.
    let histogram = [MetricType::Histogram, MetricType::GaugeHistogram];
    suffixed(
        &[MetricType::Histogram, MetricType::GaugeHistogram, MetricType::Summary],
        &["_sum", "_count"],
    )
    .or_else(|| suffixed(&histogram, &["_bucket"]))
    .or_else(|| suffixed(&[MetricType::GaugeHistogram], &["_gsum", "_gcount"]))
}

/// A 2.0 request's table of strings, the empty string first, as 2.0 has it.
struct Symbols {
    table: Vec<String>,
    at: HashMap<String, u32>,
}

impl Default for Symbols {
    fn default() -> Symbols {
        Symbols {
            table: vec![String::new()],
            at: HashMap::from([(String::new(), 0)]),
        }
    }
}

impl Symbols {
    /// Where `s` is in the table, added the first time.
    fn of(&mut self, s: &str) -> u32 {
        if let Some(&at) = self.at.get(s) {
            return at;
        }
        let at = u32::try_from(self.table.len()).expect("a request holds far fewer than 2^32 strings");
        self.table.push(s.to_string());
        self.at.insert(s.to_string(), at);
        at
    }

    /// `labels` as references, each its name's and its value's.
    fn labels(&mut self, labels: &[Label]) -> Vec<u32> {
        (labels.iter())
            .flat_map(|l| [self.of(&l.name), self.of(&l.value)])
            .collect()
    }
}

impl Protocol for RemoteWrite {
    type Item = Item;

    const COPIES: usize = 3;

    fn item_heap(&self, item: &Item) -> usize {
        crate::core::buffer::allocated(item.payload.len())
    }

    fn name(&self) -> &'static str {
        "prometheus"
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn item(&self, row: Sent<'_>) -> Result<Item, String> {
        let decoded =
            Row::decode(row.payload).map_err(|_| "a Prometheus destination's payload is no record it encoded")?;
        Ok(Item {
            payload: Bytes::copy_from_slice(row.payload),
            size: size(&decoded),
            sent: sent(&decoded),
        })
    }

    fn size(&self, item: &Item, _previous: Option<&Item>) -> usize {
        item.size
    }

    fn body(&self, items: &[Item]) -> Vec<u8> {
        let gathered = self.gather(items);
        // Sized once, not grown by doubling, which at each step holds the old buffer and one twice its size.
        let request = Vec::with_capacity(items.iter().map(|item| item.size).sum());
        let request = match self.version {
            RemoteWriteVersion::V1 => self.v1(gathered, request),
            RemoteWriteVersion::V2 => self.v2(gathered, request),
        };
        snap::raw::Encoder::new()
            .compress_vec(&request)
            .expect("a request is far under snappy's 4 GiB input limit")
    }

    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        let count = items.len();
        match response.status {
            // A 2.0 receiver names what it wrote, if only none, except in a 202, which says it has not counted yet. A
            // 1.0 one that reads the request as 1.0's finds nothing in it and says nothing, so the 2.0 spec says a sender
            // should take any other 2xx that names nothing as a 415, Unsupported Media Type.
            200..=299
                if self.version == RemoteWriteVersion::V2
                    && response.status != 202
                    && !WRITTEN.iter().any(|h| response.header(h).is_some()) =>
            {
                Err(IoError::rejected(format!(
                    "the store took a remote_write 2.0 request without saying what it wrote, as a store of only 1.0 \
                     does; set this destination's version to 1.0: {}",
                    response.describe()
                )))
            }
            200..=299 => {
                if let Some(unwritten) = &self.unwritten {
                    note_unwritten(unwritten, response, items, None);
                }
                Ok(Outcome::default())
            }
            // Prometheus sends these again itself, backing off.
            429 | 500..=599 => Ok(Outcome {
                retryable: (0..count).collect(),
                throttled: true,
                ..Outcome::default()
            }),
            // A 2.0 store that wrote part of a request holds each series' newest point of it, so any of it sent again is
            // older than that point, and a store without an out-of-order window refuses it.
            400 | 409 | 413 | 422 if self.version == RemoteWriteVersion::V2 && wrote_any(response) => {
                // Only this line carries the store's refusal: the rows it did not write are dropped, not sent again.
                tracing::error!(
                    name: "partly_written", target: "destinations",
                    subject = self.unwritten.as_ref().map_or("prometheus", |u| u.subject()),
                    status = response.status,
                    error = %response.describe(),
                    "the store wrote part of a request and refused the rest, which is dropped: sent again, it would be older than what the store now holds"
                );
                if let Some(unwritten) = &self.unwritten {
                    note_unwritten(unwritten, response, items, Some(0));
                }
                Ok(Outcome::default())
            }
            // A store refuses a request without naming the sample, out of order or malformed: the halves find it. Thanos
            // Receive says 409 for an out-of-order or duplicate sample, and some stores 422 for a malformed one.
            400 | 409 | 413 | 422 => Ok(Outcome {
                split: Some(response.describe()),
                ..Outcome::default()
            }),
            415 if self.version == RemoteWriteVersion::V2 => Err(IoError::rejected(format!(
                "the store does not take remote_write 2.0; set this destination's version to 1.0: {}",
                response.describe()
            ))),
            _ => Err(response.failure("the store")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id::DestId;
    use crate::format::row_value::variant_of;
    use crate::io::OwnedRecord;
    use crate::io::Payload;

    fn protocol() -> RemoteWrite {
        protocol_of(RemoteWriteVersion::V1)
    }

    fn protocol_of(version: RemoteWriteVersion) -> RemoteWrite {
        RemoteWrite {
            path: String::new(),
            version,
            families: Arc::default(),
            unwritten: None,
        }
    }

    /// The record `json` as this destination's payload holds it.
    fn read(json: &str) -> Result<Row, String> {
        super::row(RowValue::Variant(variant_of(json).get()))
    }

    fn item(json: &str) -> Result<Item, String> {
        read(json).map(|row| taken(&row))
    }

    /// `row` as the destination holds it, taken from its payload.
    fn taken(row: &Row) -> Item {
        let record = OwnedRecord {
            value: row.encode_to_vec(),
            payload: Payload::RemoteWrite,
            ..OwnedRecord::default()
        };
        protocol()
            .item(Sent::of(&record))
            .expect("a payload this destination encoded")
    }

    /// A point's labels, each its name and value.
    fn labels_of(point: &SeriesPoint) -> Vec<(String, String)> {
        (Labels::decode(point.labels.clone()).unwrap().labels.into_iter())
            .map(|l| (l.name, l.value))
            .collect()
    }

    /// `n` rows of one sample each.
    fn samples(n: usize) -> Vec<Item> {
        (0..n)
            .map(|i| item(&format!(r#"{{{T},"name":"s{i}","value":1}}"#)).unwrap())
            .collect()
    }

    fn sent(items: &[Item]) -> WriteRequest {
        let body = protocol().body(items);
        let raw = snap::raw::Decoder::new().decompress_vec(&body).unwrap();
        WriteRequest::decode(raw.as_slice()).unwrap()
    }

    fn labels(series: &TimeSeries) -> Vec<(&str, &str)> {
        series
            .labels
            .iter()
            .map(|l| (l.name.as_str(), l.value.as_str()))
            .collect()
    }

    #[test]
    fn a_row_is_a_sample_of_its_series_labels_sorted() {
        let row = read(
            r#"{"time":"2026-10-11T18:00:00.123000Z","name":"up","value":1,"attributes":{"job":"api","instance":"a:9100"}}"#,
        )
        .unwrap();
        let label = |name: &str, value: &str| (name.to_string(), value.to_string());
        assert_eq!(
            labels_of(&row.points[0]),
            [
                label("__name__", "up"),
                label("instance", "a:9100"),
                label("job", "api")
            ]
        );
        assert_eq!(row.points.len(), 1);
        assert_eq!(row.points[0].point, Some(Point::Sample(1.0)));
        assert!(row.points[0].exemplars.is_empty());
        assert_eq!((row.time, row.start, row.metadata), (1_791_741_600_123, 0, None));
    }

    #[test]
    fn rows_of_one_series_are_one_series_oldest_first() {
        let a = |t: &str, v: f64| {
            item(&format!(
                r#"{{"time":"{t}","name":"x","value":{v:?},"attributes":{{"a":"1"}}}}"#
            ))
            .unwrap()
        };
        let b = item(r#"{"time":"2026-10-11T18:00:00.000000Z","name":"y","value":2.5}"#).unwrap();
        let request = sent(&[
            a("2026-10-11T18:00:02.000000Z", 3.0),
            b,
            a("2026-10-11T18:00:01.000000Z", 2.0),
        ]);
        assert_eq!(request.timeseries.len(), 2);
        assert_eq!(labels(&request.timeseries[0]), [("__name__", "x"), ("a", "1")]);
        let times: Vec<i64> = request.timeseries[0].samples.iter().map(|s| s.timestamp).collect();
        assert_eq!(times, [1_791_741_601_000, 1_791_741_602_000]);
        assert_eq!(labels(&request.timeseries[1]), [("__name__", "y")]);
        assert_eq!(request.timeseries[1].samples[0].value, 2.5);
    }

    #[test]
    fn labels_sort_by_their_bytes_and_a_time_reads_without_a_fraction() {
        let item =
            read(r#"{"time":"2026-10-11T18:00:00Z","name":"x","value":1,"attributes":{"Job":"a","job":"b"}}"#).unwrap();
        let names: Vec<String> = labels_of(&item.points[0]).into_iter().map(|(n, _)| n).collect();
        assert_eq!(names, ["Job", "__name__", "job"]);
        assert_eq!(item.time, 1_791_741_600_000);
    }

    #[test]
    fn samples_of_one_series_at_one_time_go_in_the_order_they_came() {
        let at = |v: f64| {
            item(&format!(
                r#"{{"time":"2026-10-11T18:00:00Z","name":"x","value":{v:?}}}"#
            ))
            .unwrap()
        };
        let request = sent(&[at(1.0), at(2.0)]);
        let values: Vec<f64> = request.timeseries[0].samples.iter().map(|s| s.value).collect();
        assert_eq!(values, [1.0, 2.0]);
    }

    #[test]
    fn an_attribute_with_no_value_is_no_label_and_a_scalar_is_its_text() {
        let item = read(
            r#"{"time":"2026-10-11T18:00:00.000000Z","name":"x","value":1,"attributes":{"a":"","b":null,"c":2,"d":true}}"#,
        )
        .unwrap();
        let labels = labels_of(&item.points[0]);
        let names: Vec<(&str, &str)> = labels.iter().map(|(n, v)| (n.as_str(), v.as_str())).collect();
        assert_eq!(names, [("__name__", "x"), ("c", "2"), ("d", "true")]);
    }

    #[test]
    fn a_payload_this_destination_did_not_encode_is_refused() {
        let record = OwnedRecord {
            value: vec![0x0a, 0x05, 0x01],
            payload: Payload::RemoteWrite,
            ..OwnedRecord::default()
        };
        let refused = protocol().item(Sent::of(&record)).err().unwrap_or_default();
        assert!(refused.contains("no record it encoded"), "{refused}");
    }

    #[test]
    fn a_row_that_is_no_sample_is_refused_naming_why() {
        let t = r#""time":"2026-10-11T18:00:00.000000Z""#;
        for (json, why) in [
            (format!(r#"{{{t},"value":1}}"#), "name"),
            (format!(r#"{{{t},"name":"","value":1}}"#), "name"),
            (format!(r#"{{{t},"name":"x"}}"#), "value"),
            (
                format!(r#"{{{t},"name":"x","type":"sum","aggregationTemporality":1,"value":1}}"#),
                "delta",
            ),
            (
                r#"{"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":1,"sum":1,"scale":0}"#
                    .to_string(),
                "field time",
            ),
            (format!(r#"{{{t},"name":"x","value":"1"}}"#), "value"),
            (r#"{"name":"x","value":1,"time":17}"#.to_string(), "time"),
            (
                format!(r#"{{{t},"name":"x","value":1,"attributes":{{"a":[1]}}}}"#),
                "\"a\"",
            ),
            (
                format!(r#"{{{t},"name":"x","value":1,"attributes":{{"__name__":"y"}}}}"#),
                "__name__",
            ),
            (format!(r#"{{{t},"name":"x","value":1,"attributes":"a"}}"#), "object"),
            (
                format!(r#"{{{t},"name":"x","value":1,"attributes":{{"":"a"}}}}"#),
                "empty",
            ),
        ] {
            let refused = item(&json).unwrap_err();
            assert!(refused.contains(why), "{json}: {refused}");
        }
    }

    const T: &str = r#""time":"2026-10-11T18:00:00Z""#;

    /// A NaN or an infinity is sent as it is, and a staleness marker keeps its bits, as Prometheus reads it by them.
    #[test]
    fn a_staleness_marker_and_an_infinity_are_sent_as_they_are() {
        use crate::core::variant::{Encoded, begin_object, end, put_datetime, put_f64, put_key, put_str};
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        for value in [stale, f64::INFINITY] {
            let mut record = Vec::new();
            let open = begin_object(&mut record);
            put_key(&mut record, "name");
            put_str(&mut record, "up");
            put_key(&mut record, "time");
            put_datetime(&mut record, 1_000);
            put_key(&mut record, "value");
            put_f64(&mut record, value);
            end(&mut record, open, 3);
            let row = super::row(RowValue::Variant(Encoded::check(&record))).unwrap();
            let sent = match row.points[0].point {
                Some(Point::Sample(sent)) => sent,
                _ => panic!("{row:?} is no sample"),
            };
            assert_eq!(sent.to_bits(), value.to_bits());
        }
    }

    /// A NaN or infinite bound is refused, as bounds that do not increase are: the last bucket is +Inf's alone. An
    /// infinite count is refused too.
    #[test]
    fn a_bound_or_count_that_is_not_finite_is_refused() {
        use crate::core::variant::{Encoded, begin_array, begin_object, end, put_datetime, put_f64, put_key, put_str};
        let refused = |count: f64, bound: f64| {
            let mut record = Vec::new();
            let open = begin_object(&mut record);
            put_key(&mut record, "name");
            put_str(&mut record, "x");
            put_key(&mut record, "type");
            put_str(&mut record, "histogram");
            put_key(&mut record, "time");
            put_datetime(&mut record, 1_000);
            for (key, value) in [("count", count), ("sum", 1.0)] {
                put_key(&mut record, key);
                put_f64(&mut record, value);
            }
            put_key(&mut record, "explicitBounds");
            let bounds = begin_array(&mut record);
            for bound in [1.0, bound] {
                put_f64(&mut record, bound);
            }
            end(&mut record, bounds, 2);
            put_key(&mut record, "bucketCounts");
            let counts = begin_array(&mut record);
            for count in [0.0, 0.0, 1.0] {
                put_f64(&mut record, count);
            }
            end(&mut record, counts, 3);
            end(&mut record, open, 7);
            super::row(RowValue::Variant(Encoded::check(&record))).unwrap_err()
        };
        for bound in [f64::NAN, f64::INFINITY] {
            let why = refused(1.0, bound);
            assert!(why.contains("explicitBounds increase"), "{bound}: {why}");
        }
        let why = refused(f64::INFINITY, 2.0);
        assert!(why.contains("count"), "{why}");
    }

    /// A NaN or infinite zeroThreshold is refused, as one that is no number is.
    #[test]
    fn a_zero_threshold_that_is_not_finite_is_refused() {
        use crate::core::variant::{
            Encoded, begin_array, begin_object, end, put_datetime, put_f64, put_i64, put_key, put_str,
        };
        for threshold in [f64::NAN, f64::INFINITY] {
            let mut record = Vec::new();
            let open = begin_object(&mut record);
            put_key(&mut record, "name");
            put_str(&mut record, "x");
            put_key(&mut record, "type");
            put_str(&mut record, "exponentialHistogram");
            put_key(&mut record, "time");
            put_datetime(&mut record, 1_000);
            put_key(&mut record, "aggregationTemporality");
            put_i64(&mut record, 2);
            for (key, value) in [("count", 1.0), ("sum", 1.0), ("zeroThreshold", threshold)] {
                put_key(&mut record, key);
                put_f64(&mut record, value);
            }
            put_key(&mut record, "scale");
            put_i64(&mut record, 0);
            put_key(&mut record, "positive");
            let positive = begin_object(&mut record);
            put_key(&mut record, "offset");
            put_i64(&mut record, 0);
            put_key(&mut record, "bucketCounts");
            let counts = begin_array(&mut record);
            put_f64(&mut record, 1.0);
            end(&mut record, counts, 1);
            end(&mut record, positive, 2);
            end(&mut record, open, 9);
            let why = super::row(RowValue::Variant(Encoded::check(&record))).unwrap_err();
            assert!(why.contains("zeroThreshold"), "{threshold}: {why}");
        }
    }

    fn histogram(json: &str) -> Histogram {
        match read(json).unwrap().points.remove(0).point {
            Some(Point::Histogram(h)) => *h,
            _ => panic!("{json} is no histogram"),
        }
    }

    /// A series' labels and its samples' values and times.
    type Series<'a> = (Vec<(&'a str, &'a str)>, Vec<(f64, i64)>);

    /// Each entry's labels and samples, as sent.
    fn series(request: &WriteRequest) -> Vec<Series<'_>> {
        (request.timeseries.iter())
            .map(|s| (labels(s), s.samples.iter().map(|s| (s.value, s.timestamp)).collect()))
            .collect()
    }

    fn span(offset: i32, length: u32) -> BucketSpan {
        BucketSpan { offset, length }
    }

    #[test]
    fn an_exponential_histogram_with_whole_counts_is_sent_as_integers() {
        let h = histogram(&format!(
            r#"{{{T},"name":"latency","type":"exponentialHistogram","aggregationTemporality":2,"count":10,"sum":20.5,
            "scale":0,"zeroCount":1,"zeroThreshold":0.001,"positive":{{"offset":0,"bucketCounts":[2,0,0,0,3,1]}},
            "negative":{{"offset":-2,"bucketCounts":[0,3]}}}}"#
        ));
        assert_eq!(
            h,
            Histogram {
                count: Some(HistogramCount::Int(10)),
                sum: 20.5,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(HistogramZeroCount::Int(1)),
                // OTLP's buckets 0 and 4..=5 are Prometheus's 1 and 5..=6; three empty ones between start a span.
                positive_spans: vec![span(1, 1), span(3, 2)],
                positive_deltas: vec![2, 1, -2],
                negative_spans: vec![span(0, 1)],
                negative_deltas: vec![3],
                reset_hint: ResetHint::Unknown as i32,
                timestamp: 1_791_741_600_000,
                ..Histogram::default()
            }
        );
    }

    #[test]
    fn two_empty_buckets_inside_a_span_are_sent_as_zeros() {
        let h = histogram(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":2,"sum":1,"scale":3,
            "positive":{{"offset":4,"bucketCounts":[0,1,0,0,1,0]}}}}"#
        ));
        assert_eq!(h.positive_spans, [span(6, 4)]);
        assert_eq!(h.positive_deltas, [1, -1, 0, 1]);
        assert!(h.negative_spans.is_empty());
        assert_eq!(h.zero_count, Some(HistogramZeroCount::Int(0)));
    }

    #[test]
    fn a_histogram_with_a_fractional_count_is_sent_as_floats() {
        let h = histogram(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":3.5,"sum":1,"scale":1,
            "positive":{{"offset":0,"bucketCounts":[1.5,2]}}}}"#
        ));
        assert_eq!(h.count, Some(HistogramCount::Float(3.5)));
        assert_eq!(h.zero_count, Some(HistogramZeroCount::Float(0.0)));
        assert_eq!(h.positive_spans, [span(1, 2)]);
        assert_eq!(h.positive_counts, [1.5, 2.0]);
        assert!(h.positive_deltas.is_empty());
    }

    #[test]
    fn a_histogram_with_no_temporality_is_a_gauge_histogram() {
        let h = histogram(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","count":0,"sum":0,"scale":0}}"#
        ));
        assert_eq!(h.reset_hint, ResetHint::Gauge as i32);
    }

    #[test]
    fn a_finer_histogram_is_downscaled_to_schema_8() {
        let h = histogram(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":8,"sum":1,"scale":10,
            "positive":{{"offset":3,"bucketCounts":[1,1,1,1,1,1]}},"negative":{{"offset":-3,"bucketCounts":[1,1]}}}}"#
        ));
        assert_eq!(h.schema, 8);
        // OTLP's buckets 3..=8 at scale 10 are 0, 1 (four of them) and 2 at scale 8, Prometheus's 1..=3.
        assert_eq!(h.positive_spans, [span(1, 3)]);
        assert_eq!(h.positive_deltas, [1, 3, -3]);
        // -3 and -2 are both -1, Prometheus's 0.
        assert_eq!(h.negative_spans, [span(0, 1)]);
        assert_eq!(h.negative_deltas, [2]);
    }

    #[test]
    fn a_histogram_of_explicit_buckets_is_sent_as_classic_series() {
        let request = sent(&[item(&format!(
            r#"{{{T},"name":"x","type":"histogram","aggregationTemporality":2,"count":3,"sum":4.5,
            "attributes":{{"job":"a"}},"explicitBounds":[0.1,1,2.5],"bucketCounts":[0,2,0,1]}}"#
        ))
        .unwrap()]);
        let t = 1_791_741_600_000;
        assert_eq!(
            series(&request),
            [
                (
                    vec![("__name__", "x_bucket"), ("job", "a"), ("le", "0.1")],
                    vec![(0.0, t)]
                ),
                (
                    vec![("__name__", "x_bucket"), ("job", "a"), ("le", "1")],
                    vec![(2.0, t)]
                ),
                (
                    vec![("__name__", "x_bucket"), ("job", "a"), ("le", "2.5")],
                    vec![(2.0, t)]
                ),
                (
                    vec![("__name__", "x_bucket"), ("job", "a"), ("le", "+Inf")],
                    vec![(3.0, t)]
                ),
                (vec![("__name__", "x_sum"), ("job", "a")], vec![(4.5, t)]),
                (vec![("__name__", "x_count"), ("job", "a")], vec![(3.0, t)]),
            ]
        );
        assert!(request.timeseries.iter().all(|s| s.histograms.is_empty()));
    }

    #[test]
    fn an_otlp_explicit_histogram_point_is_sent_as_classic_series() {
        let item = item(&format!(
            r#"{{{T},"name":"x","description":"d","unit":"s","type":"histogram","metadata":null,
            "aggregationTemporality":null,"isMonotonic":null,"startTime":"2026-10-11T17:00:00Z","attributes":{{}},
            "flags":0,"value":null,"count":2.5,"sum":2,"min":0.5,"max":2,"bucketCounts":[1.5,1],
            "explicitBounds":[1],"scale":null,"zeroCount":null,"zeroThreshold":null,"positive":null,"negative":null,
            "quantileValues":null,"exemplars":[]}}"#
        ))
        .unwrap();
        let t = 1_791_741_600_000;
        assert_eq!(
            series(&sent(&[item])),
            [
                (vec![("__name__", "x_bucket"), ("le", "1")], vec![(1.5, t)]),
                (vec![("__name__", "x_bucket"), ("le", "+Inf")], vec![(2.5, t)]),
                (vec![("__name__", "x_sum")], vec![(2.0, t)]),
                (vec![("__name__", "x_count")], vec![(2.5, t)]),
            ]
        );
    }

    #[test]
    fn rows_of_one_classic_histogram_are_its_series_oldest_first() {
        let at = |t: &str, n: u32| {
            item(&format!(
                r#"{{"time":"{t}","name":"x","type":"histogram","aggregationTemporality":2,"count":{n},"sum":1,
                "explicitBounds":[],"bucketCounts":[{n}]}}"#
            ))
            .unwrap()
        };
        let request = sent(&[at("2026-10-11T18:00:01Z", 2), at("2026-10-11T18:00:00Z", 1)]);
        let (t0, t1) = (1_791_741_600_000, 1_791_741_601_000);
        assert_eq!(
            series(&request),
            [
                (
                    vec![("__name__", "x_bucket"), ("le", "+Inf")],
                    vec![(1.0, t0), (2.0, t1)]
                ),
                (vec![("__name__", "x_sum")], vec![(1.0, t0), (1.0, t1)]),
                (vec![("__name__", "x_count")], vec![(1.0, t0), (2.0, t1)]),
            ]
        );
    }

    #[test]
    fn a_reset_hint_is_restored_from_the_row() {
        let hint = |rest: &str| {
            histogram(&format!(
                r#"{{{T},"name":"x","type":"exponentialHistogram","count":0,"sum":0,"scale":0{rest}}}"#
            ))
            .reset_hint
        };
        assert_eq!(
            hint(r#","aggregationTemporality":2,"resetHint":"yes""#),
            ResetHint::Yes as i32
        );
        assert_eq!(
            hint(r#","aggregationTemporality":2,"resetHint":"no""#),
            ResetHint::No as i32
        );
        assert_eq!(
            hint(r#","aggregationTemporality":2,"resetHint":null"#),
            ResetHint::Unknown as i32
        );
        assert_eq!(hint(r#","resetHint":null"#), ResetHint::Gauge as i32);
    }

    #[test]
    fn an_otlp_point_with_fields_beyond_the_record_is_sent() {
        let item = read(&format!(
            r#"{{{T},"name":"x","description":"d","unit":"s","type":"exponentialHistogram","metadata":null,
            "aggregationTemporality":2,"isMonotonic":null,"startTime":"2026-10-11T17:00:00Z","attributes":{{"a":"1"}},
            "flags":0,"value":null,"count":1,"sum":2,"min":2,"max":2,"bucketCounts":null,"explicitBounds":null,
            "scale":2,"zeroCount":0,"zeroThreshold":0,"positive":{{"offset":1,"bucketCounts":[1]}},"negative":null,
            "quantileValues":null,"exemplars":[]}}"#
        ))
        .unwrap();
        let point = item.points.into_iter().next().unwrap();
        assert_eq!(
            labels_of(&point),
            [("__name__".into(), "x".into()), ("a".into(), "1".into())]
        );
        let Some(Point::Histogram(h)) = point.point else {
            panic!("no histogram")
        };
        assert_eq!((h.positive_spans, h.positive_deltas), (vec![span(2, 1)], vec![1]));
    }

    /// Each entry's samples' and histograms' times, as sent.
    fn entries(request: &WriteRequest) -> Vec<(Vec<i64>, Vec<i64>)> {
        (request.timeseries.iter())
            .map(|s| {
                (
                    s.samples.iter().map(|s| s.timestamp).collect(),
                    s.histograms.iter().map(|h| h.timestamp).collect(),
                )
            })
            .collect()
    }

    fn exponential_at(t: &str) -> Item {
        item(&format!(
            r#"{{"time":"{t}","name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":1,"sum":1,"scale":0,"zeroCount":1}}"#
        ))
        .unwrap()
    }

    fn gauge_at(t: &str) -> Item {
        item(&format!(r#"{{"time":"{t}","name":"x","type":"gauge","value":1}}"#)).unwrap()
    }

    #[test]
    fn an_older_histogram_goes_before_a_newer_sample_of_its_series() {
        let request = sent(&[gauge_at("2026-10-11T18:00:01Z"), exponential_at("2026-10-11T18:00:00Z")]);
        assert_eq!(
            entries(&request),
            [(vec![], vec![1_791_741_600_000]), (vec![1_791_741_601_000], vec![])]
        );
        assert!(request.timeseries.iter().all(|s| labels(s) == [("__name__", "x")]));
    }

    #[test]
    fn a_series_of_both_kinds_goes_as_an_entry_for_each_run_oldest_first() {
        let request = sent(&[
            exponential_at("2026-10-11T18:00:02Z"),
            gauge_at("2026-10-11T18:00:04Z"),
            exponential_at("2026-10-11T18:00:01Z"),
            gauge_at("2026-10-11T18:00:00Z"),
            gauge_at("2026-10-11T18:00:03Z"),
        ]);
        assert_eq!(
            entries(&request),
            [
                (vec![1_791_741_600_000], vec![]),
                (vec![], vec![1_791_741_601_000, 1_791_741_602_000]),
                (vec![1_791_741_603_000, 1_791_741_604_000], vec![]),
            ]
        );
    }

    #[test]
    fn a_histogram_is_sized_by_its_buckets() {
        let small = item(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","count":0,"sum":0,"scale":0}}"#
        ))
        .unwrap();
        let large = item(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","count":3,"sum":0,"scale":0,
            "positive":{{"offset":0,"bucketCounts":[1,0,0,0,1,0,0,0,1]}}}}"#
        ))
        .unwrap();
        assert_eq!(protocol().size(&large, None) - protocol().size(&small, None), 9 * 6);
    }

    #[test]
    fn a_row_that_is_no_histogram_is_refused_naming_why() {
        // The fields of `rest`, a list after a comma, over those of `base`.
        let with = |base: String, rest: &str| {
            let mut row: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&base).unwrap();
            let rest: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&format!("{{{}}}", &rest[1..])).unwrap();
            row.extend(rest);
            serde_json::Value::Object(row).to_string()
        };
        let e = |rest: &str| {
            let base = format!(
                r#"{{{T},"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":1,"sum":1,"scale":0}}"#
            );
            with(base, rest)
        };
        let c = |rest: &str| {
            with(
                format!(r#"{{{T},"name":"x","type":"histogram","count":1,"sum":1}}"#),
                rest,
            )
        };
        for (json, why) in [
            (
                format!(r#"{{{T},"name":"x","type":"summary","count":1,"sum":1}}"#),
                "quantile, _sum and _count",
            ),
            (format!(r#"{{{T},"name":"x","type":"set","value":1}}"#), "\"set\""),
            (format!(r#"{{{T},"name":"x","type":1,"value":1}}"#), "type"),
            (e(r#","aggregationTemporality":1"#), "delta"),
            (e(r#","aggregationTemporality":0"#), "aggregationTemporality"),
            (e(r#","sum":null"#), "field sum"),
            (e(r#","count":null"#), "count"),
            (e(r#","count":-1"#), "zero or more"),
            (e(r#","scale":-5"#), "-5"),
            (e(r#","scale":null"#), "scale"),
            (
                e(r#","positive":{"offset":0,"bucketCounts":[1,null]}"#),
                "positive.bucketCounts",
            ),
            (e(r#","negative":{"offset":0,"bucketCounts":[-1]}"#), "negative"),
            (e(r#","positive":[1]"#), "offset and bucketCounts"),
            (e(r#","positive":{"offset":4294967296,"bucketCounts":[1]}"#), "32-bit"),
            (e(r#","positive":{"offset":2147483647,"bucketCounts":[1]}"#), "range"),
            (c(r#","bucketCounts":[1]"#), "explicitBounds"),
            (
                c(r#","explicitBounds":[1],"bucketCounts":[0,1],"attributes":{"le":"1"}"#),
                "attribute le",
            ),
            (
                c(r#","aggregationTemporality":1,"explicitBounds":[1],"bucketCounts":[0,1]"#),
                "delta",
            ),
            (
                c(r#","explicitBounds":[1],"bucketCounts":[0,1],"sum":null"#),
                "field sum",
            ),
            (c(r#","explicitBounds":[1],"bucketCounts":[0,1],"count":null"#), "count"),
            (e(r#","resetHint":"maybe""#), "resetHint"),
            (e(r#","resetHint":true"#), "resetHint"),
            (
                e(r#","aggregationTemporality":null,"resetHint":"yes""#),
                "gauge histogram",
            ),
            (
                e(r#","aggregationTemporality":null,"resetHint":"no""#),
                "gauge histogram",
            ),
            (c(r#","explicitBounds":[1,1],"bucketCounts":[0,1,0]"#), "increase"),
            (c(r#","explicitBounds":[1,2],"bucketCounts":[0,1]"#), "one more"),
        ] {
            let refused = item(&json).unwrap_err();
            assert!(refused.contains(why), "{json}: {refused}");
        }
    }

    fn exemplar(labels: &[(&str, &str)], value: f64, timestamp: i64) -> Exemplar {
        Exemplar {
            labels: (labels.iter())
                .map(|(name, value)| Label {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            value,
            timestamp,
        }
    }

    #[test]
    fn a_sample_row_carries_its_exemplars_their_labels_sorted() {
        let item = read(&format!(
            r#"{{{T},"name":"x","value":1,"exemplars":[{{"time":"2026-10-11T17:59:59.5Z","value":0.25,
            "traceId":"t1","spanId":"s1","filteredAttributes":{{"user":"u","a":"b"}}}}]}}"#
        ))
        .unwrap();
        assert_eq!(item.points[0].point, Some(Point::Sample(1.0)));
        assert_eq!(
            item.points[0].exemplars,
            [exemplar(
                &[("a", "b"), ("span_id", "s1"), ("trace_id", "t1"), ("user", "u")],
                0.25,
                1_791_741_599_500
            )]
        );
    }

    /// An OTLP exemplar: an integer value, hex ids, attributes of every scalar type, and no time but the point's.
    #[test]
    fn an_otlp_exemplar_is_sent_at_its_point_s_time() {
        let item = read(&format!(
            r#"{{{T},"name":"x","type":"sum","value":3,"exemplars":[{{"value":7,
            "traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
            "filteredAttributes":{{"n":2,"ok":true,"none":null,"empty":""}}}}]}}"#
        ))
        .unwrap();
        assert_eq!(
            item.points[0].exemplars,
            [exemplar(
                &[
                    ("n", "2"),
                    ("ok", "true"),
                    ("span_id", "eee19b7ec3c1b174"),
                    ("trace_id", "5b8efff798038103d269b633813fc60c"),
                ],
                7.0,
                1_791_741_600_000
            )]
        );
    }

    #[test]
    fn a_native_histogram_row_carries_its_exemplars() {
        let item = item(&format!(
            r#"{{{T},"name":"x","type":"exponentialHistogram","aggregationTemporality":2,"count":1,"sum":3,"scale":0,
            "positive":{{"offset":1,"bucketCounts":[1]}},"exemplars":[{{"value":3,"traceId":"t"}}]}}"#
        ))
        .unwrap();
        let request = sent(&[item]);
        let series = &request.timeseries[0];
        assert_eq!(series.histograms.len(), 1);
        assert_eq!(
            series.exemplars,
            [exemplar(&[("trace_id", "t")], 3.0, 1_791_741_600_000)]
        );
    }

    /// As Prometheus exposes a classic histogram's exemplars: each on the bucket that holds its value.
    #[test]
    fn a_classic_histogram_s_exemplars_go_on_the_buckets_holding_them() {
        let item = read(&format!(
            r#"{{{T},"name":"x","type":"histogram","aggregationTemporality":2,"count":3,"sum":12,
            "explicitBounds":[1,5],"bucketCounts":[1,1,1],
            "exemplars":[{{"value":1}},{{"value":4}},{{"value":7}},{{"value":-2}}]}}"#
        ))
        .unwrap();
        // Each series' label values, and its exemplars' values.
        let labels: Vec<Vec<(String, String)>> = item.points.iter().map(labels_of).collect();
        let by_series: Vec<(Vec<&str>, Vec<f64>)> = (item.points.iter().zip(&labels))
            .map(|(p, labels)| {
                (
                    labels.iter().map(|(_, v)| v.as_str()).collect(),
                    p.exemplars.iter().map(|e| e.value).collect(),
                )
            })
            .collect();
        assert_eq!(
            by_series,
            [
                (vec!["x_bucket", "1"], vec![1.0, -2.0]),
                (vec!["x_bucket", "5"], vec![4.0]),
                (vec!["x_bucket", "+Inf"], vec![7.0]),
                (vec!["x_sum"], vec![]),
                (vec!["x_count"], vec![]),
            ]
        );
    }

    /// A Prometheus receiver gives a series with exemplars and no sample as a row of no value.
    #[test]
    fn a_row_of_exemplars_alone_sends_no_sample() {
        let alone = read(&format!(
            r#"{{{T},"name":"x","value":null,"exemplars":[{{"time":"2026-10-11T18:00:02Z","value":2}},
            {{"time":"2026-10-11T18:00:01Z","value":1}}]}}"#
        ))
        .unwrap();
        assert_eq!(alone.points[0].point, None);
        let gauge = read(&format!(
            r#"{{{T},"name":"x","type":"gauge","exemplars":[{{"value":1}}]}}"#
        ))
        .unwrap();
        assert_eq!(gauge.points[0].point, None);
        let request = sent(&[taken(&alone)]);
        let series = &request.timeseries[0];
        assert!(series.samples.is_empty() && series.histograms.is_empty());
        let times: Vec<i64> = series.exemplars.iter().map(|e| e.timestamp).collect();
        assert_eq!(times, [1_791_741_601_000, 1_791_741_602_000]);
    }

    /// Exemplars alone split no run: they ride in the entry beside them.
    #[test]
    fn exemplars_alone_join_the_entry_beside_them() {
        let at = |t: &str, body: &str| item(&format!(r#"{{"time":"{t}","name":"x",{body}}}"#)).unwrap();
        let exemplars = r#""exemplars":[{"value":1}]"#;
        let histogram = r#""type":"exponentialHistogram","aggregationTemporality":2,"count":0,"sum":0,"scale":0"#;
        let request = sent(&[
            at("2026-10-11T18:00:00Z", exemplars),
            at("2026-10-11T18:00:01Z", r#""value":1"#),
            at("2026-10-11T18:00:02Z", exemplars),
            at("2026-10-11T18:00:03Z", r#""value":2"#),
            at("2026-10-11T18:00:04Z", histogram),
            at("2026-10-11T18:00:05Z", exemplars),
        ]);
        let shape: Vec<(usize, usize, usize)> = (request.timeseries.iter())
            .map(|s| (s.samples.len(), s.exemplars.len(), s.histograms.len()))
            .collect();
        assert_eq!(shape, [(2, 2, 0), (0, 1, 1)]);
    }

    #[test]
    fn a_series_holds_the_exemplars_of_its_rows_oldest_first() {
        let at = |t: &str, e: &str| {
            item(&format!(
                r#"{{"time":"{t}","name":"x","value":1,"exemplars":[{{"time":"{e}","value":1}}]}}"#
            ))
            .unwrap()
        };
        let request = sent(&[
            at("2026-10-11T18:00:02Z", "2026-10-11T18:00:01.5Z"),
            at("2026-10-11T18:00:01Z", "2026-10-11T18:00:00.5Z"),
        ]);
        assert_eq!(request.timeseries.len(), 1);
        let times: Vec<i64> = request.timeseries[0].exemplars.iter().map(|e| e.timestamp).collect();
        assert_eq!(times, [1_791_741_600_500, 1_791_741_601_500]);
    }

    /// Prometheus drops an exemplar at its series' newest time whose value is lower than the newest one's.
    #[test]
    fn exemplars_at_one_time_go_lowest_value_first() {
        let item = item(&format!(
            r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":7}},{{"value":3}}]}}"#
        ))
        .unwrap();
        let values: Vec<f64> = sent(&[item]).timeseries[0].exemplars.iter().map(|e| e.value).collect();
        assert_eq!(values, [3.0, 7.0]);
    }

    /// Prometheus's `labels.Hash`: xxhash64, seed 0, of each name and value followed by `0xff`.
    #[test]
    fn labels_hash_as_prometheus_has_it() {
        assert_eq!(labels_hash(&[]), 0xEF46_DB37_51D8_E999);
        let labels = exemplar(&[("a", "b"), ("trace_id", "t")], 0.0, 0).labels;
        assert_eq!(
            labels_hash(&labels),
            twox_hash::XxHash64::oneshot(0, b"a\xffb\xfftrace_id\xfft\xff")
        );
    }

    #[test]
    fn exemplars_at_one_time_and_value_go_in_their_labels_hash_order() {
        let item = item(&format!(
            r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":1,"traceId":"a"}},{{"value":1,"traceId":"b"}},
            {{"value":1,"traceId":"c"}}]}}"#
        ))
        .unwrap();
        let hashes: Vec<u64> = (sent(&[item]).timeseries[0].exemplars.iter())
            .map(|e| labels_hash(&e.labels))
            .collect();
        assert!(hashes.is_sorted(), "{hashes:?}");
    }

    #[test]
    fn an_exemplar_is_sized_by_its_labels() {
        let bare = item(&format!(r#"{{{T},"name":"x","value":1}}"#)).unwrap();
        let with = item(&format!(
            r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":1,"traceId":"abcd"}}]}}"#
        ))
        .unwrap();
        assert_eq!(
            protocol().size(&with, None) - protocol().size(&bare, None),
            24 + "trace_id".len() + 4 + 6
        );
    }

    #[test]
    fn an_exemplar_prometheus_would_not_store_is_left_out_and_its_row_sent() {
        let e = |exemplars: &str| format!(r#"{{{T},"name":"x","value":1,"exemplars":{exemplars}}}"#);
        for json in [
            e(r#"{"value":1}"#),
            e("[1]"),
            e("[{}]"),
            e(r#"[{"value":null}]"#),
            e(r#"[{"value":"1"}]"#),
            e(r#"[{"value":1,"time":17}]"#),
            e(r#"[{"value":1,"time":"soon"}]"#),
            e(&format!(r#"[{{"value":1,"traceId":"{}"}}]"#, "a".repeat(121))),
        ] {
            let item = read(&json).unwrap();
            assert_eq!(item.points[0].point, Some(Point::Sample(1.0)), "{json}");
            assert!(item.points[0].exemplars.is_empty(), "{json}");
        }
    }

    #[test]
    fn an_attribute_that_is_no_label_is_left_out_of_its_exemplar() {
        let labels = |attributes: &str| {
            let item = read(&format!(
                r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":1,"traceId":"t","filteredAttributes":{attributes}}}]}}"#
            ))
            .unwrap();
            let e = &item.points[0].exemplars[0];
            e.labels
                .iter()
                .map(|l| format!("{}={}", l.name, l.value))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            labels(r#"{"a":[1],"b":{},"":"c","trace_id":"u","d":"e"}"#),
            ["d=e", "trace_id=t"]
        );
        assert_eq!(labels("[]"), ["trace_id=t"]);
        assert_eq!(labels("7"), ["trace_id=t"]);
    }

    /// Prometheus stores no exemplar whose labels pass 128 runes, so its attributes go first and its trace stays.
    #[test]
    fn an_exemplar_past_prometheus_s_label_limit_keeps_its_trace_and_span() {
        let trace = "5b8efff798038103d269b633813fc60c";
        let span = "eee19b7ec3c1b174";
        let at = |route: &str| {
            let item = read(&format!(
                r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":1,"traceId":"{trace}","spanId":"{span}",
                "filteredAttributes":{{"route":"{route}"}}}}]}}"#
            ))
            .unwrap();
            item.points[0].exemplars[0].labels.len()
        };
        // trace_id, span_id and route: 8 + 32 + 7 + 16 + 5 runes, and the rest of 128 for the route's value.
        assert_eq!(at(&"é".repeat(128 - 68)), 3);
        assert_eq!(at(&"é".repeat(128 - 67)), 2);
    }

    /// No value and no exemplars Prometheus would store is no point at all.
    #[test]
    fn a_row_of_no_value_and_no_exemplar_is_refused() {
        for exemplars in ["[]", "null", r#"[{"value":null}]"#] {
            let json = format!(r#"{{{T},"name":"x","exemplars":{exemplars}}}"#);
            assert!(item(&json).unwrap_err().contains("field value"), "{json}");
        }
    }

    /// The metadata a row carries, as it is sent.
    fn metadata_of(json: &str) -> MetricMetadata {
        read(json).unwrap().metadata.expect("the row carries metadata")
    }

    #[test]
    fn a_family_s_type_is_its_row_s() {
        for (fields, kind) in [
            ("", MetricType::Unknown),
            (r#","type":null"#, MetricType::Unknown),
            (r#","type":"gauge""#, MetricType::Gauge),
            (r#","type":"sum","isMonotonic":true"#, MetricType::Counter),
            (r#","type":"sum","isMonotonic":false"#, MetricType::Gauge),
            (r#","type":"sum""#, MetricType::Gauge),
            (
                r#","type":"histogram","aggregationTemporality":2"#,
                MetricType::Histogram,
            ),
            (r#","type":"histogram""#, MetricType::GaugeHistogram),
            (
                r#","type":"exponentialHistogram","aggregationTemporality":2"#,
                MetricType::Histogram,
            ),
            (
                r#","type":"exponentialHistogram","aggregationTemporality":1"#,
                MetricType::GaugeHistogram,
            ),
            (r#","type":"summary""#, MetricType::Summary),
            (r#","type":"info""#, MetricType::Info),
            (r#","type":"stateset""#, MetricType::Stateset),
        ] {
            let json = format!(r#"{{"name":"x","time":null,"value":null{fields}}}"#);
            assert_eq!(metadata_of(&json).r#type, kind as i32, "{json}");
        }
    }

    #[test]
    fn a_family_of_a_type_prometheus_has_none_of_is_refused_naming_why() {
        let refused = item(r#"{"name":"x","type":"set"}"#).unwrap_err();
        assert!(refused.contains("\"set\""), "{refused}");
        let refused = item(r#"{"name":"x","type":1}"#).unwrap_err();
        assert!(refused.contains("type"), "{refused}");
        let refused = item(r#"{"type":"gauge"}"#).unwrap_err();
        assert!(refused.contains("name"), "{refused}");
    }

    /// As a Prometheus receiver gives a family's metadata: its own record, of no time and no value.
    #[test]
    fn a_row_of_metadata_alone_sends_no_series() {
        let item = read(
            r#"{"time":null,"value":null,"name":"http_requests","description":"Requests served.","unit":"requests",
            "type":"sum","isMonotonic":true,"aggregationTemporality":2,"exemplars":[]}"#,
        )
        .unwrap();
        assert!(item.points.is_empty());
        assert_eq!(item.time, METADATA_TIME);
        let request = sent(&[taken(&item)]);
        assert!(request.timeseries.is_empty());
        assert_eq!(
            request.metadata,
            [MetricMetadata {
                r#type: MetricType::Counter as i32,
                metric_family_name: "http_requests".into(),
                help: "Requests served.".into(),
                unit: "requests".into(),
            }]
        );
        // With no description or unit, both go empty.
        let bare = metadata_of(r#"{"name":"x"}"#);
        assert_eq!((bare.help.as_str(), bare.unit.as_str()), ("", ""));
    }

    #[test]
    fn a_point_with_a_description_or_unit_carries_its_family_s_metadata() {
        let item = item(&format!(
            r#"{{{T},"name":"x","description":"d","type":"histogram","aggregationTemporality":2,"count":1,"sum":1,
            "explicitBounds":[],"bucketCounts":[1]}}"#
        ))
        .unwrap();
        let request = sent(&[item]);
        assert_eq!(request.timeseries.len(), 3);
        assert_eq!(
            request.metadata,
            [MetricMetadata {
                r#type: MetricType::Histogram as i32,
                metric_family_name: "x".into(),
                help: "d".into(),
                unit: String::new(),
            }]
        );
        let unit = metadata_of(&format!(r#"{{{T},"name":"y","unit":"s","value":1}}"#));
        assert_eq!((unit.unit.as_str(), unit.r#type), ("s", MetricType::Unknown as i32));
        for fields in ["", r#","description":"","unit":"""#, r#","description":7"#] {
            let json = format!(r#"{{{T},"name":"y","value":1{fields}}}"#);
            assert_eq!(read(&json).unwrap().metadata, None, "{json}");
        }
    }

    /// A row of a time and nothing at it is a point missing its value, not metadata.
    #[test]
    fn a_row_of_a_time_and_no_value_is_no_metadata() {
        let refused = item(&format!(r#"{{{T},"name":"x","description":"d"}}"#)).unwrap_err();
        assert!(refused.contains("field value"), "{refused}");
    }

    #[test]
    fn a_request_sends_each_family_s_metadata_once_the_first_in_its_order() {
        let first = item(r#"{"name":"x","description":"first","type":"gauge"}"#).unwrap();
        let second = item(&format!(r#"{{{T},"name":"x","description":"second","value":1}}"#)).unwrap();
        let other = item(r#"{"name":"y","unit":"s"}"#).unwrap();
        let request = sent(&[first, second, other]);
        let families: Vec<(&str, &str)> = (request.metadata.iter())
            .map(|m| (m.metric_family_name.as_str(), m.help.as_str()))
            .collect();
        assert_eq!(families, [("x", "first"), ("y", "")]);
        assert_eq!(request.timeseries.len(), 1);
    }

    /// A delivery unit takes its requests' copies with its rows: each point's item, and its place in each copy of the
    /// body.
    #[test]
    fn a_delivery_unit_takes_its_requests_copies_of_each_point() {
        let row = OwnedRecord {
            value: read(&format!(r#"{{{T},"name":"m","value":1,"attributes":{{"l":"v"}}}}"#))
                .unwrap()
                .encode_to_vec(),
            payload: Payload::RemoteWrite,
            ..OwnedRecord::default()
        };
        let held = protocol().held(Sent::of(&row));
        let item = protocol().item(Sent::of(&row)).unwrap();
        assert_eq!(
            held,
            2 * std::mem::size_of::<Item>()
                + crate::core::buffer::allocated(row.value.len())
                + RemoteWrite::COPIES * protocol().size(&item, None),
            "its item, and what it adds to each copy of the body"
        );
        let config = ureq::Agent::config_builder().proxy(None).build();
        let make = || HttpTransport::new("http://unused.invalid", "application/x-protobuf", Vec::new(), &config);
        let d = crate::io::http::HttpDestinationBuilder::new(protocol()).with_senders(vec![make()], 1);
        let cost = crate::io::Destination::sending_cost(&d).expect("a destination that sends requests");
        assert_eq!(cost(&[row.clone(), row]), 2 * held);
    }

    #[test]
    fn metadata_is_sized_by_its_strings() {
        let bare = item(&format!(r#"{{{T},"name":"x","value":1}}"#)).unwrap();
        let with = item(&format!(
            r#"{{{T},"name":"x","value":1,"description":"help","unit":"s"}}"#
        ))
        .unwrap();
        assert_eq!(
            protocol().size(&with, None) - protocol().size(&bare, None),
            "x".len() + 4 + 1 + 10
        );
        let alone = item(r#"{"name":"abc","description":"de"}"#).unwrap();
        assert_eq!(protocol().size(&alone, None), 3 + 2 + 10);
    }

    #[test]
    fn answers() {
        let read = |status| {
            protocol().read(
                &Response {
                    status,
                    headers: Vec::new(),
                    body: b"why".to_vec(),
                },
                &samples(2),
            )
        };
        assert!(read(204).unwrap().is_clean());
        for status in [429, 500, 503] {
            let outcome = read(status).unwrap();
            assert_eq!((outcome.retryable, outcome.throttled), (vec![0, 1], true), "{status}");
        }
        for status in [400, 409, 413, 422] {
            assert!(read(status).unwrap().split.is_some(), "{status}");
        }
        // Each holds until someone changes the credential or the destination, so the request is refused.
        for status in [401, 403, 404, 415] {
            assert!(read(status).unwrap_err().is_rejection(), "{status}");
        }
        for status in [0, 301, 600] {
            assert!(!read(status).unwrap_err().is_rejection(), "{status}");
        }
    }

    /// Sending again what a 2.0 store wrote part of repeats points older than the newest it now holds.
    #[test]
    fn a_2_0_refusal_that_wrote_some_of_the_request_landed() {
        let read = |written: &str| {
            protocol_of(RemoteWriteVersion::V2).read(
                &Response {
                    status: 400,
                    headers: vec![(WRITTEN[0].to_string(), written.to_string())],
                    body: b"out of order sample".to_vec(),
                },
                &samples(2),
            )
        };
        assert!(read("1").unwrap().is_clean());
        assert!(read("0").unwrap().split.is_some());
    }

    /// A 2.0 request's series as each one's labels, samples as (value, time, start), and metadata, resolved from its
    /// table.
    type SentV2 = (
        Vec<(String, String)>,
        Vec<(f64, i64, i64)>,
        Option<(i32, String, String)>,
    );

    fn sent_v2(protocol: &RemoteWrite, items: &[Item]) -> (RequestV2, Vec<SentV2>) {
        let body = protocol.body(items);
        let raw = snap::raw::Decoder::new().decompress_vec(&body).unwrap();
        let request = RequestV2::decode(raw.as_slice()).unwrap();
        assert_eq!(
            request.symbols.first().map(String::as_str),
            Some(""),
            "the table opens with the empty string"
        );
        let s = |at: u32| request.symbols[at as usize].clone();
        let series = (request.timeseries.iter())
            .map(|t| {
                let labels = t.labels_refs.chunks(2).map(|p| (s(p[0]), s(p[1]))).collect();
                let samples = (t.samples.iter())
                    .map(|x| (x.value, x.timestamp, x.start_timestamp))
                    .collect();
                let metadata = (t.metadata.as_ref()).map(|m| (m.r#type, s(m.help_ref), s(m.unit_ref)));
                (labels, samples, metadata)
            })
            .collect();
        (request, series)
    }

    #[test]
    fn a_2_0_request_names_each_string_once_and_carries_start_times() {
        let protocol = protocol_of(RemoteWriteVersion::V2);
        let items: Vec<Item> = [
            r#"{"time":"1970-01-01T00:00:02Z","startTime":"1970-01-01T00:00:01Z","name":"up","value":1,
            "attributes":{"job":"api"}}"#,
            r#"{"time":"1970-01-01T00:00:02Z","name":"temp","value":2,"attributes":{"job":"api"}}"#,
        ]
        .iter()
        .map(|json| item(json).unwrap())
        .collect();
        let (request, series) = sent_v2(&protocol, &items);
        assert_eq!(request.symbols, ["", "__name__", "up", "job", "api", "temp"]);
        let pairs = |p: &[(&str, &str)]| {
            p.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            series,
            [
                (
                    pairs(&[("__name__", "up"), ("job", "api")]),
                    vec![(1.0, 2_000, 1_000)],
                    None
                ),
                (
                    pairs(&[("__name__", "temp"), ("job", "api")]),
                    vec![(2.0, 2_000, 0)],
                    None
                ),
            ]
        );
        // 1.0 has no start time.
        assert_eq!(sent(&items).timeseries[0].samples[0].start_timestamp, 0);
    }

    #[test]
    fn a_2_0_series_carries_its_familys_latest_metadata_from_an_earlier_request() {
        let protocol = protocol_of(RemoteWriteVersion::V2);
        let item = |json: &str| self::item(json).unwrap();
        let metadata = [
            item(r#"{"name":"requests_total","type":"sum","isMonotonic":true,"description":"Old."}"#),
            item(r#"{"name":"requests_total","type":"sum","isMonotonic":true,"description":"Served."}"#),
            item(r#"{"name":"latency","type":"histogram","aggregationTemporality":2,"unit":"seconds"}"#),
        ];
        let (alone, series) = sent_v2(&protocol, &metadata);
        assert!(
            alone.timeseries.is_empty() && series.is_empty(),
            "metadata alone sends no series"
        );
        let points: Vec<Item> = [
            r#"{"time":"1970-01-01T00:00:01Z","name":"requests_total","value":1}"#,
            r#"{"time":"1970-01-01T00:00:01Z","name":"requests_count","value":1}"#,
            r#"{"time":"1970-01-01T00:00:01Z","name":"latency","type":"histogram","aggregationTemporality":2,
            "count":1,"sum":0.5,"explicitBounds":[1],"bucketCounts":[1,0]}"#,
        ]
        .iter()
        .map(|json| item(json))
        .collect();
        let (_, series) = sent_v2(&protocol, &points);
        let metadata: Vec<_> = (series.iter())
            .map(|(labels, _, m)| (labels[0].1.clone(), m.clone()))
            .collect();
        let counter = Some((MetricType::Counter as i32, "Served.".to_string(), String::new()));
        let histogram = Some((MetricType::Histogram as i32, String::new(), "seconds".to_string()));
        assert_eq!(
            metadata,
            [
                ("requests_total".to_string(), counter),
                ("requests_count".to_string(), None),
                ("latency_bucket".to_string(), histogram.clone()),
                ("latency_bucket".to_string(), histogram.clone()),
                ("latency_sum".to_string(), histogram.clone()),
                ("latency_count".to_string(), histogram),
            ],
            "a counter's family is not a _count series'; a classic histogram's series each carry its family's"
        );
    }

    #[test]
    fn a_2_0_destination_remembers_a_bounded_number_of_families() {
        let protocol = protocol_of(RemoteWriteVersion::V2);
        let items: Vec<Item> = (0..=FAMILIES)
            .map(|i| item(&format!(r#"{{"name":"f{i}","type":"gauge"}}"#)).unwrap())
            .collect();
        protocol.body(&items);
        let families = protocol.families.lock();
        assert_eq!(families.by_name.len(), FAMILIES);
        assert!(
            families.by_name.contains_key(&format!("f{FAMILIES}")),
            "the latest family is remembered"
        );
    }

    #[test]
    fn a_2_0_destination_remembers_a_bounded_number_of_bytes() {
        let protocol = protocol_of(RemoteWriteVersion::V2);
        let help = "h".repeat(1 << 20);
        let items: Vec<Item> = (0..20)
            .map(|i| {
                let json = format!(r#"{{"name":"f{i}","type":"gauge","description":"{help}"}}"#);
                item(&json).unwrap()
            })
            .collect();
        protocol.body(&items);
        let families = protocol.families.lock();
        assert!(families.bytes <= FAMILY_BYTES, "{}", families.bytes);
        assert!(families.by_name.len() < 20);
        assert!(families.by_name.contains_key("f19"), "the latest family is remembered");
        let held: usize = (families.by_name.values())
            .map(|m| m.metric_family_name.len() + m.help.len() + m.unit.len())
            .sum();
        assert_eq!(families.bytes, held);
    }

    #[test]
    fn a_2_0_request_s_own_metadata_goes_past_the_remembered_bounds() {
        let protocol = protocol_of(RemoteWriteVersion::V2);
        let help = "h".repeat(FAMILY_BYTES + 1);
        let json =
            format!(r#"{{"time":"1970-01-01T00:00:02Z","name":"up","value":1,"type":"gauge","description":"{help}"}}"#);
        let (_, series) = sent_v2(&protocol, &[item(&json).unwrap()]);
        assert_eq!(series[0].2.as_ref().map(|m| m.1.len()), Some(FAMILY_BYTES + 1));
        assert!(protocol.families.lock().by_name.is_empty(), "too large to remember");
    }

    #[test]
    fn a_2_0_answer_other_than_202_that_says_nothing_written_refuses_the_request_naming_1_0() {
        let answer = |headers: &[(&str, &str)]| Response {
            status: 204,
            headers: (headers.iter()).map(|(n, v)| (n.to_string(), v.to_string())).collect(),
            body: Vec::new(),
        };
        let v2 = protocol_of(RemoteWriteVersion::V2);
        let why = v2.read(&answer(&[]), &samples(1)).err().unwrap();
        assert!(why.is_rejection(), "{why}");
        assert!(
            why.to_string().contains("set this destination's version to 1.0"),
            "{why}"
        );
        for header in WRITTEN {
            assert!(
                v2.read(&answer(&[(header, "0")]), &samples(1)).unwrap().is_clean(),
                "{header}"
            );
        }
        assert!(
            protocol().read(&answer(&[]), &samples(1)).unwrap().is_clean(),
            "1.0 has no such headers"
        );
        let accepted = Response {
            status: 202,
            ..answer(&[])
        };
        assert!(
            v2.read(&accepted, &samples(1)).unwrap().is_clean(),
            "a 202 has not counted yet"
        );
    }

    #[test]
    fn a_2_0_store_writing_part_of_a_request_counts_the_rest_unwritten() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let unwritten = Unwritten::new(
            crate::metrics::MetricsHandle::new(registry.clone(), "egress-7"),
            DestId::new(7),
            "d",
        );
        let v2 = protocol_of(RemoteWriteVersion::V2).with_unwritten(unwritten);
        let mut items = samples(3);
        items.push(
            item(&format!(
                r#"{{{T},"name":"x","value":1,"exemplars":[{{"value":1,"time":"2026-10-11T17:59:59.5Z"}}]}}"#
            ))
            .unwrap(),
        );
        let answer = Response {
            status: 204,
            headers: [(WRITTEN[0], "3"), (WRITTEN[1], "0"), (WRITTEN[2], "1")]
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .to_vec(),
            body: Vec::new(),
        };
        assert!(
            v2.read(&answer, &items).unwrap().is_clean(),
            "the rest is not sent again"
        );
        let counts: Vec<(String, crate::metrics::MetricValue)> = (registry.snapshot().into_iter())
            .filter(|s| s.key.name == "smeltr_destination_unwritten_total")
            .map(|s| (format!("{:?}", s.key.labels), s.value))
            .collect();
        assert_eq!(counts.len(), 1, "{counts:?}");
        assert!(counts[0].0.contains("sample"), "{counts:?}");
        assert!(
            matches!(counts[0].1, crate::metrics::MetricValue::Counter(1)),
            "{counts:?}"
        );
    }

    #[test]
    fn a_store_refusing_2_0_refuses_the_request_naming_1_0() {
        let response = Response {
            status: 415,
            headers: Vec::new(),
            body: b"unsupported".to_vec(),
        };
        let why = protocol_of(RemoteWriteVersion::V2)
            .read(&response, &samples(1))
            .err()
            .unwrap();
        assert!(why.is_rejection(), "{why}");
        assert!(
            why.to_string().contains("set this destination's version to 1.0"),
            "{why}"
        );
        let why = protocol().read(&response, &samples(1)).err().unwrap().to_string();
        assert!(!why.contains("2.0"), "{why}");
    }
}
