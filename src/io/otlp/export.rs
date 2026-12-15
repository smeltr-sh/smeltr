//! The OTLP destination, as a [`Protocol`] over the HTTP core (`io::http`): rows sent as OTLP/HTTP protobuf exports
//! of one signal, to the signal's path under the destination's URL (`http_path`), as an OpenTelemetry exporter sends
//! them to an endpoint.
//!
//! A row is the record an OTLP receiver of the signal gives (`SourceMeta::otlp`): a log record, a span, or one data
//! point with its metric's fields. Two fields of its own say what it came under, as a receiver's `__source` fields do:
//!
//! | field | holds | a receiver's |
//! |---|---|---|
//! | `resource` | the resource's attributes | `__source.resource` |
//! | `scope` | `name`, `version` and `attributes` | `__source.scope.*` |
//!
//! A row without them goes under an empty resource or scope. Fields OTLP has no place for are left out. A value keeps
//! its row's type (`rows`), so an attribute that was bytes arrives as its base64 text.
//!
//! A request carries each resource once, each scope of it once, and for metrics each metric of a scope once, with
//! every point of the request's rows under it, in the order the rows came. A metric is its name, description, unit,
//! metadata, type, and for a sum or a histogram its temporality and whether it is monotonic.
//!
//! What an answer means is the HTTP destination's (`http_post::answered`). A 2xx whose `partialSuccess` names items
//! the service refused lands every row, and counts those as unwritten.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use prost::Message as _;
use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint};

use super::logs::LogRecord;
use super::metrics::{self, PointRow};
use super::traces::Span;
use super::{InstrumentationScope, Resource, http_path, rows};
use crate::format::row_value::RowValue;
use crate::io::IoError;
use crate::io::http::{Outcome, Protocol, Response, Sent, Unwritten};
use crate::io::http_post::answered;
use crate::io::settings::OtlpDestinationConfig;
use crate::plan::fields::Signal;

/// The payload of the record `v` to a destination of `signal`: the record encoded, with what it came under, or why
/// OTLP would refuse it. Transform encodes it; the destination frames payloads into a request.
pub(crate) fn payload(signal: Signal, v: RowValue) -> Result<Vec<u8>, String> {
    let (mut resource, mut scope) = (Resource::default(), InstrumentationScope::default());
    let mut reading = match signal {
        Signal::Logs => Reading::Log(LogRecord::default()),
        Signal::Traces => Reading::Span(Span::default()),
        Signal::Metrics => Reading::Point(Box::default()),
    };
    rows::fields(v, "a record", |key, v| match key {
        "resource" => rows::resource(v).map(|read| resource = read).map(|()| true),
        "scope" => rows::scope(v).map(|read| scope = read).map(|()| true),
        _ => match &mut reading {
            Reading::Log(log) => log.field(key, v),
            Reading::Span(span) => span.field(key, v),
            Reading::Point(point) => point.field(key, v),
        },
    })?;
    let mut part = Part {
        resource: resource.encode_to_vec(),
        scope: scope.encode_to_vec(),
        ..Part::default()
    };
    match reading {
        Reading::Log(log) => part.record = log.encode_to_vec(),
        Reading::Span(span) => match span.refused() {
            Some(why) => return Err(why.into()),
            None => part.record = span.encode_to_vec(),
        },
        Reading::Point(point) => {
            let (metric, point) = point.point()?;
            (part.metric, part.data, part.data_head) = metrics::encoded_apart(metric);
            part.record = point.encode_to_vec();
        }
    }
    Ok(part.encode_to_vec())
}

/// A row being read, before it is a record.
enum Reading {
    Log(LogRecord),
    Span(Span),
    Point(Box<PointRow>),
}

/// One record's payload: its encoding, and the encodings of what it came under, which a request carries once each.
#[derive(Clone, PartialEq, prost::Message)]
struct Part {
    /// A `Resource`.
    #[prost(bytes = "vec", tag = "1")]
    resource: Vec<u8>,
    /// An `InstrumentationScope`.
    #[prost(bytes = "vec", tag = "2")]
    scope: Vec<u8>,
    /// A point's `Metric`, without its data.
    #[prost(bytes = "vec", tag = "3")]
    metric: Vec<u8>,
    /// The `Metric` field that holds the point's data, by the point's type.
    #[prost(uint32, tag = "4")]
    data: u32,
    /// That data's message, without its points.
    #[prost(bytes = "vec", tag = "5")]
    data_head: Vec<u8>,
    /// A `LogRecord`, a `Span` or a data point.
    #[prost(bytes = "vec", tag = "6")]
    record: Vec<u8>,
}

/// The request and the answer.
#[derive(Clone, Debug)]
pub struct Otlp {
    signal: Signal,
    /// Counts what the service says it refused, where the destination reports on itself.
    unwritten: Option<Unwritten>,
}

thread_local! {
    /// The resource, scope and metric of the last item this thread made. The next item usually has the same, so it
    /// reuses them. Each thread keeps its own, because every transform thread makes items from the payloads it hands
    /// over, and a shared one would need a lock.
    static LAST: RefCell<Last> = RefCell::default();
}

#[derive(Debug, Default)]
struct Last {
    scoped: Option<Arc<Scoped>>,
    family: Option<Arc<Family>>,
}

/// A resource and a scope of it, as encoded.
#[derive(Debug, PartialEq)]
struct Scoped {
    resource: Vec<u8>,
    scope: Vec<u8>,
}

/// A metric holding no points, as encoded: its fields, which field of it holds its points, and that field's message
/// without them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Family {
    metric: Vec<u8>,
    data: u32,
    head: Vec<u8>,
}

/// One record as its request carries it.
#[derive(Clone, Debug)]
pub struct Item {
    scoped: Arc<Scoped>,
    /// A point's metric; `None` for a log record or a span.
    family: Option<Arc<Family>>,
    record: Vec<u8>,
}

impl Otlp {
    pub fn new(config: &OtlpDestinationConfig) -> Otlp {
        Otlp {
            signal: config.signal,
            unwritten: None,
        }
    }

    pub fn with_unwritten(mut self, unwritten: Unwritten) -> Self {
        self.unwritten = Some(unwritten);
        self
    }

    /// The last payload's `held` where `made` is the same, so the payloads of one resource and scope, or one metric,
    /// share it.
    fn shared<T: PartialEq>(held: &mut Option<Arc<T>>, made: T) -> Arc<T> {
        match held {
            Some(held) if **held == made => held.clone(),
            _ => held.insert(Arc::new(made)).clone(),
        }
    }
}

impl Protocol for Otlp {
    type Item = Item;

    const COPIES: usize = 3;

    /// A decoded part holds about what it adds to a request, and shares its resource, scope and family with the
    /// items before it.
    fn item_heap(&self, item: &Item) -> usize {
        self.size(item, None)
    }

    fn name(&self) -> &'static str {
        "otlp"
    }

    fn path(&self) -> &str {
        http_path(self.signal)
    }

    /// Splits the part transform wrote into what a request shares between its records and the record itself.
    fn item(&self, row: Sent<'_>) -> Result<Item, String> {
        let part = Part::decode(row.payload).map_err(|_| "an OTLP destination's payload is no record it encoded")?;
        LAST.with_borrow_mut(|last| {
            let scoped = Self::shared(
                &mut last.scoped,
                Scoped {
                    resource: part.resource,
                    scope: part.scope,
                },
            );
            let family = (self.signal == Signal::Metrics).then(|| {
                Self::shared(
                    &mut last.family,
                    Family {
                        metric: part.metric,
                        data: part.data,
                        head: part.data_head,
                    },
                )
            });
            Ok(Item {
                scoped,
                family,
                record: part.record,
            })
        })
    }

    /// The record as it is encoded, with its field's key and length, and each of the resource, scope and metric it
    /// came under that `previous` did not: a request carries each once, and its records sharing one come together. A
    /// resource, scope or metric a request already carried further back is counted again, which only overcounts.
    fn size(&self, item: &Item, previous: Option<&Item>) -> usize {
        // A key and a length for the message itself, and for the one that holds it.
        const FRAMED: usize = 12;
        let s = &item.scoped;
        let same_resource = previous.is_some_and(|p| Arc::ptr_eq(&p.scoped, s) || p.scoped.resource == s.resource);
        let same_scope = same_resource && previous.is_some_and(|p| Arc::ptr_eq(&p.scoped, s) || p.scoped == *s);
        let same_metric = same_scope
            && match (previous.and_then(|p| p.family.as_ref()), &item.family) {
                (Some(before), Some(family)) => Arc::ptr_eq(before, family) || before == family,
                _ => false,
            };
        let mut size = item.record.len() + 1 + prost::encoding::encoded_len_varint(item.record.len() as u64);
        if !same_resource {
            size += s.resource.len() + FRAMED;
        }
        if !same_scope {
            size += s.scope.len() + FRAMED;
        }
        if let Some(family) = item.family.as_ref().filter(|_| !same_metric) {
            size += family.metric.len() + family.head.len() + 2 * FRAMED;
        }
        size
    }

    fn body(&self, items: &[Item]) -> Vec<u8> {
        request(items)
    }

    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        if (200..300).contains(&response.status)
            && let Some(unwritten) = &self.unwritten
        {
            let partial = ExportResponse::decode(response.body.as_slice()).unwrap_or_default();
            if let Some(partial) = partial.partial_success.filter(|p| p.rejected > 0) {
                // The metric's label, and what a person reads.
                let (kind, items_of) = match self.signal {
                    Signal::Logs => ("logRecord", "log records"),
                    Signal::Metrics => ("dataPoint", "data points"),
                    Signal::Traces => ("span", "spans"),
                };
                // A request holds one item per record, and a service that reports more refused than it was sent is
                // counted as refusing no more than it was sent.
                let rejected = (partial.rejected as u64).min(items.len() as u64);
                unwritten.note(kind, rejected, || {
                    format!(
                        "the service refused {rejected} of {} {items_of} in a request: {}",
                        items.len(),
                        partial.error_message
                    )
                });
            }
        }
        answered(response, items.len())
    }
}

/// `Export*ServiceResponse`, whatever its signal: each names what it refused by field 1 and why by field 2.
#[derive(Clone, PartialEq, prost::Message)]
struct ExportResponse {
    #[prost(message, optional, tag = "1")]
    partial_success: Option<PartialSuccess>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PartialSuccess {
    #[prost(int64, tag = "1")]
    rejected: i64,
    #[prost(string, tag = "2")]
    error_message: String,
}

/// A group of a request: what its items came under, and its items, each by its place in the request's items, in the
/// order its first came.
struct Group<'i, K: ?Sized> {
    key: &'i K,
    items: Vec<usize>,
}

/// `indices` of `items` grouped by `key`, each group in the order its first came.
fn grouped<'i, K: ?Sized + Eq + std::hash::Hash>(
    items: &'i [Item],
    indices: impl IntoIterator<Item = usize>,
    key: impl Fn(&'i Item) -> &'i K,
) -> Vec<Group<'i, K>> {
    let mut at: HashMap<&K, usize> = HashMap::new();
    let mut groups: Vec<Group<K>> = Vec::new();
    for i in indices {
        let k = key(&items[i]);
        let g = *at.entry(k).or_insert_with(|| {
            groups.push(Group {
                key: k,
                items: Vec::new(),
            });
            groups.len() - 1
        });
        groups[g].items.push(i);
    }
    groups
}

/// The export request of `items`, whatever their signal. Every signal's request nests alike: resources (field 1),
/// each its resource (1) and its scopes (2), each its scope (1) and its records (2). A metrics request's records are
/// metrics, each a metric's fields and its data, which holds its points (1).
fn request(items: &[Item]) -> Vec<u8> {
    let resources = grouped(items, 0..items.len(), |i| i.scoped.resource.as_slice());
    let tree: Vec<(&[u8], Scopes)> = (resources.into_iter())
        .map(|r| {
            let scopes = (grouped(items, r.items, |i| i.scoped.scope.as_slice()).into_iter())
                .map(|s| (s.key, records(items, s.items)))
                .collect();
            (r.key, scopes)
        })
        .collect();
    let len = |bytes: usize| 1 + encoded_len_varint(bytes as u64) + bytes;
    let scope_len =
        |scope: &[u8], records: &[Record]| len(scope.len()) + records.iter().map(|r| len(r.len(items))).sum::<usize>();
    let resource_len = |resource: &[u8], scopes: &Scopes| {
        len(resource.len()) + scopes.iter().map(|(s, r)| len(scope_len(s, r))).sum::<usize>()
    };
    let total: usize = tree.iter().map(|(r, s)| len(resource_len(r, s))).sum();
    let mut out = Vec::with_capacity(total);
    for (resource, scopes) in &tree {
        field(1, resource_len(resource, scopes), &mut out);
        field(1, resource.len(), &mut out);
        out.extend_from_slice(resource);
        for (scope, records) in scopes {
            field(2, scope_len(scope, records), &mut out);
            field(1, scope.len(), &mut out);
            out.extend_from_slice(scope);
            for record in records {
                field(2, record.len(items), &mut out);
                record.write(items, &mut out);
            }
        }
    }
    out
}

/// A resource's scopes, each its encoded scope and its records.
type Scopes<'i> = Vec<(&'i [u8], Vec<Record>)>;

/// What a scope holds: a log record or a span, by its place in the request's items, or a metric with its points.
enum Record {
    One(usize),
    Metric(usize, Vec<usize>),
}

/// The records of a scope's `indices`: each item on its own, or for points, each metric holding its points.
fn records(items: &[Item], indices: Vec<usize>) -> Vec<Record> {
    if items[indices[0]].family.is_none() {
        return indices.into_iter().map(Record::One).collect();
    }
    fn family(i: &Item) -> &Family {
        i.family.as_deref().expect("a point has its metric")
    }
    (grouped(items, indices, family).into_iter())
        .map(|g| Record::Metric(g.items[0], g.items))
        .collect()
}

impl Record {
    fn data_len(points: &[usize], items: &[Item], head: &[u8]) -> usize {
        head.len()
            + (points.iter())
                .map(|&p| 1 + encoded_len_varint(items[p].record.len() as u64) + items[p].record.len())
                .sum::<usize>()
    }

    fn len(&self, items: &[Item]) -> usize {
        match self {
            Record::One(i) => items[*i].record.len(),
            Record::Metric(first, points) => {
                let family = items[*first].family.as_deref().expect("a point has its metric");
                let data = Self::data_len(points, items, &family.head);
                family.metric.len()
                    + encoded_len_varint(u64::from(family.data << 3 | 2))
                    + encoded_len_varint(data as u64)
                    + data
            }
        }
    }

    fn write(&self, items: &[Item], out: &mut Vec<u8>) {
        match self {
            Record::One(i) => out.extend_from_slice(&items[*i].record),
            Record::Metric(first, points) => {
                let family = items[*first].family.as_deref().expect("a point has its metric");
                out.extend_from_slice(&family.metric);
                field(family.data, Self::data_len(points, items, &family.head), out);
                out.extend_from_slice(&family.head);
                for &p in points {
                    field(1, items[p].record.len(), out);
                    out.extend_from_slice(&items[p].record);
                }
            }
        }
    }
}

/// The key and length of a message field `tag` of `len` bytes.
fn field(tag: u32, len: usize, out: &mut Vec<u8>) {
    encode_key(tag, WireType::LengthDelimited, out);
    encode_varint(len as u64, out);
}

/// Opens destination `d` with its kind's settings `c`; it names itself `d` in its log lines and counts into `metrics`
/// as `d`.
pub(crate) fn open(
    c: &OtlpDestinationConfig,
    d: &crate::io::settings::DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &crate::io::secrets::HeldSecrets,
) -> Result<Box<dyn crate::io::Destination>, IoError> {
    use crate::io::{http, http_post};
    let credentials = http::credential_headers("otlp destination", &c.http.credentials, secrets)?;
    let config = http::agent_config(d.tls.as_ref(), secrets)?;
    let made = c.http.clone();
    let make = move || http_post::transport_as(&made, super::Encoding::Protobuf.content_type(), &credentials, &config);
    let protocol = Otlp::new(c).with_unwritten(Unwritten::new(metrics.clone(), d.id, &d.name));
    Ok(Box::new(http_post::destination_of(
        protocol, &c.http, d, make, account, metrics,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id::DestId;
    use crate::format::row_value::variant_of;
    use crate::io::OwnedRecord;
    use crate::io::otlp::{Cell, Export};
    use crate::io::settings::HttpDestinationConfig;
    use crate::plan::config::Payload;

    fn protocol(signal: Signal) -> Otlp {
        Otlp::new(&OtlpDestinationConfig {
            http: HttpDestinationConfig {
                address: crate::io::settings::Address::new("http://collector:4318"),
                body: Default::default(),
                payload: Payload::Record,
                newlines: crate::io::settings::Newlines::Escape,
                gzip: None,
                headers: Vec::new(),
                credentials: Vec::new(),
                in_flight: 1,
                max_request_bytes: 1 << 20,
            },
            signal,
        })
    }

    /// A request's items, sized each after the one before it, add up to no less than its body, and to about its
    /// body where they share a resource, so a large resource does not fill a request early.
    #[test]
    fn a_request_counts_each_shared_resource_once() {
        let otlp = protocol(Signal::Metrics);
        let resource = format!(r#"{{"service.name":"{}"}}"#, "r".repeat(1000));
        let rows: Vec<String> = (0..100)
            .map(|i| {
                let (scope, name) = (i / 50, i / 10);
                format!(
                    r#"{{"resource":{resource},"scope":{{"name":"s{scope}"}},"name":"m{name}","type":"gauge","value":{i}}}"#
                )
            })
            .collect();
        let items = items_of(&otlp, &rows.iter().map(String::as_str).collect::<Vec<_>>());
        let sized: usize = (items.iter().enumerate())
            .map(|(i, item)| otlp.size(item, i.checked_sub(1).map(|p| &items[p])))
            .sum();
        let body = otlp.body(&items).len();
        assert!(sized >= body, "{sized} counted of a {body}-byte body");
        assert!(sized < body + body / 4, "{sized} counted of a {body}-byte body");
    }

    /// Threads that make items at once each share a resource and scope among their own rows, and produce the same
    /// bodies as one thread alone would.
    #[test]
    fn threads_making_items_at_once_each_share_among_their_own() {
        let otlp = protocol(Signal::Logs);
        let rows: Vec<String> = (0..50)
            .map(|i| format!(r#"{{"resource":{{"service.name":"r"}},"scope":{{"name":"s"}},"body":"{i}"}}"#))
            .collect();
        let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
        let alone = otlp.body(&items_of(&otlp, &rows));
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8).map(|_| scope.spawn(|| items_of(&otlp, &rows))).collect();
            for items in threads.into_iter().map(|t| t.join().unwrap()) {
                assert!(items.windows(2).all(|w| Arc::ptr_eq(&w[0].scoped, &w[1].scoped)));
                assert_eq!(otlp.body(&items), alone);
            }
        });
    }

    fn items_of(otlp: &Otlp, rows: &[&str]) -> Vec<Item> {
        (rows.iter())
            .map(|json| {
                let value = payload(otlp.signal, RowValue::Variant(variant_of(json).get()))
                    .unwrap_or_else(|e| panic!("{json}: {e}"));
                let row = OwnedRecord {
                    value,
                    payload: Payload::Otlp { signal: otlp.signal },
                    ..OwnedRecord::default()
                };
                otlp.item(Sent::of(&row)).unwrap()
            })
            .collect()
    }

    /// Each record of a body, as the receiver reads it: its fields, and what it came under.
    fn read_back(signal: Signal, body: &[u8]) -> Vec<(Row, Filed)> {
        let mut export = Export::protobuf(signal, body).unwrap();
        std::iter::from_fn(|| export.next_record())
            .map(|(row, filed)| (row, (*filed).clone()))
            .collect()
    }

    use crate::io::otlp::{Filed, Row};

    /// What every signal's request nests: resources, each holding scopes, each holding items, by their field numbers.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Nesting {
        #[prost(message, repeated, tag = "1")]
        resources: Vec<Resourced>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Resourced {
        #[prost(message, repeated, tag = "2")]
        scopes: Vec<Scoping>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Scoping {
        #[prost(bytes = "vec", repeated, tag = "2")]
        items: Vec<Vec<u8>>,
    }

    /// How many items each scope of each resource of `body` holds.
    fn shape(body: &[u8]) -> Vec<Vec<usize>> {
        (Nesting::decode(body).unwrap().resources.iter())
            .map(|r| r.scopes.iter().map(|s| s.items.len()).collect())
            .collect()
    }

    #[test]
    fn a_path_is_its_signal_s() {
        assert_eq!(protocol(Signal::Logs).path(), "/v1/logs");
        assert_eq!(protocol(Signal::Metrics).path(), "/v1/metrics");
        assert_eq!(protocol(Signal::Traces).path(), "/v1/traces");
    }

    /// Rows of one resource and scope share them, whatever lies between: a request carries each once.
    #[test]
    fn a_request_carries_each_resource_and_scope_once() {
        let otlp = protocol(Signal::Logs);
        let items = items_of(
            &otlp,
            &[
                r#"{"body":"a","resource":{"service.name":"x"},"scope":{"name":"s"}}"#,
                r#"{"body":"b","resource":{"service.name":"y"}}"#,
                r#"{"body":"c","resource":{"service.name":"x"},"scope":{"name":"s"}}"#,
                r#"{"body":"d","resource":{"service.name":"x"},"scope":{"name":"t"}}"#,
            ],
        );
        let body = otlp.body(&items);
        assert_eq!(
            shape(&body),
            vec![vec![2, 1], vec![1]],
            "x under scopes s and t, then y"
        );
        let bodies: Vec<Option<Cell>> = (read_back(Signal::Logs, &body).into_iter())
            .map(|(row, _)| row.0[4].clone())
            .collect();
        let text = |s: &str| {
            Some(Cell::Variant(super::super::variant_of(|out| {
                crate::core::variant::put_str(out, s)
            })))
        };
        assert_eq!(
            bodies,
            vec![text("a"), text("c"), text("d"), text("b")],
            "each group in the order it came"
        );
    }

    /// Points of one metric go under it once, and a point of another type or temporality is another metric.
    #[test]
    fn points_of_one_metric_go_under_it_once() {
        let otlp = protocol(Signal::Metrics);
        let items = items_of(
            &otlp,
            &[
                r#"{"name":"up","type":"gauge","value":1,"time":"2026-11-03T00:00:00Z"}"#,
                r#"{"name":"up","type":"gauge","value":1.5,"time":"2026-11-03T00:00:01Z"}"#,
                r#"{"name":"up","type":"sum","aggregationTemporality":2,"isMonotonic":true,"value":3}"#,
                r#"{"name":"up","type":"sum","aggregationTemporality":1,"value":4}"#,
            ],
        );
        assert_eq!(shape(&otlp.body(&items)), vec![vec![3]], "three metrics");
        let values: Vec<_> = (read_back(Signal::Metrics, &otlp.body(&items)).into_iter())
            .map(|(row, _)| row.0[11].clone())
            .collect();
        let int = |i| {
            Some(Cell::Variant(super::super::variant_of(|out| {
                crate::core::variant::put_i64(out, i)
            })))
        };
        let double = Some(Cell::Variant(super::super::variant_of(|out| {
            crate::core::variant::put_f64(out, 1.5)
        })));
        assert_eq!(
            values,
            vec![int(1), double, int(3), int(4)],
            "an int stays an int, a double a double"
        );
    }

    #[test]
    fn a_row_otlp_cannot_take_is_refused_naming_why() {
        let row = |signal, json: &str| payload(signal, RowValue::Variant(variant_of(json).get()));
        let refused = |signal, json: &str| row(signal, json).expect_err(json);
        assert!(refused(Signal::Metrics, r#"{"name":"up","value":1}"#).contains("type"));
        assert!(refused(Signal::Metrics, r#"{"name":"up","type":"stateset"}"#).contains("type"));
        assert!(refused(Signal::Metrics, r#"{"name":"h","type":"histogram","count":1.5}"#).contains("count"));
        assert!(refused(Signal::Traces, r#"{"name":"s"}"#).contains("traceId"));
        assert!(refused(Signal::Logs, r#"{"traceId":"abc"}"#).contains("traceId"));
        assert!(refused(Signal::Logs, r#"{"time":7}"#).contains("time"));
        assert!(refused(Signal::Logs, r#"{"resource":"x"}"#).contains("resource"));
        assert!(refused(Signal::Logs, "[1]").contains("record"));
        assert!(
            row(Signal::Logs, r#"{"anything":{"else":1},"body":null}"#).is_ok(),
            "a field OTLP has no place for is left out"
        );
    }

    /// A row carries bytes as base64 text, so an attribute that was bytes arrives as that text.
    #[test]
    fn bytes_arrive_as_their_base64_text() {
        let otlp = protocol(Signal::Logs);
        let items = items_of(&otlp, &[r#"{"attributes":{"raw":"AQI="}}"#]);
        let (row, _) = read_back(Signal::Logs, &otlp.body(&items)).remove(0);
        let text = super::super::variant_of(|out| {
            let open = crate::core::variant::begin_object(out);
            crate::core::variant::put_key(out, "raw");
            crate::core::variant::put_str(out, "AQI=");
            crate::core::variant::end(out, open, 1);
        });
        assert_eq!(row.0[5], Some(Cell::Variant(text)));
    }

    fn answer(status: u16, rejected: i64) -> Response {
        let body = ExportResponse {
            partial_success: Some(PartialSuccess {
                rejected,
                error_message: "too old".into(),
            }),
        };
        Response {
            status,
            headers: Vec::new(),
            body: body.encode_to_vec(),
        }
    }

    /// A partial success lands its request whole, counting what the service refused as unwritten.
    #[test]
    fn a_partial_success_lands_and_counts_what_was_refused() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let otlp = protocol(Signal::Traces).with_unwritten(Unwritten::new(
            crate::metrics::MetricsHandle::new(registry.clone(), "egress-7"),
            DestId::new(7),
            "otlp",
        ));
        let items = items_of(
            &otlp,
            &[r#"{"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174"}"#],
        );
        assert_eq!(otlp.read(&answer(200, 1), &items).unwrap(), Outcome::default());
        let counts: Vec<(String, crate::metrics::MetricValue)> = (registry.snapshot().into_iter())
            .filter(|s| s.key.name == "smeltr_destination_unwritten_total")
            .map(|s| (format!("{:?}", s.key.labels), s.value))
            .collect();
        assert_eq!(counts.len(), 1, "{counts:?}");
        assert!(counts[0].0.contains("span"), "{counts:?}");
        assert!(
            matches!(counts[0].1, crate::metrics::MetricValue::Counter(1)),
            "{counts:?}"
        );
        assert_eq!(otlp.read(&answer(503, 0), &items).unwrap().retryable, vec![0]);
        assert!(otlp.read(&answer(400, 0), &items).unwrap().split.is_some());
        assert!(otlp.read(&answer(401, 0), &items).is_err());
    }
}
