//! What a deployment reports of its streams (design doc, Observability: Streams): the fields a Parser produced from
//! the one batch an interval tallies, and the keys of the rows no route took, every batch.

use std::sync::Arc;
use std::time::Duration;

use crate::harness::fake::AsyncDestination;
use crate::harness::tick::Target;
use smeltr::core::buffer::MemoryBudget;
use smeltr::core::column::DataType;
use smeltr::core::id::{DestId, FunctionId, SourceId};
use smeltr::heartbeat::SenderFields;
use smeltr::io::{Meta, RecordChunkBuilder, SourceRecord};
use smeltr::metrics::{Metrics, MetricsHandle};
use smeltr::plan::config::{Answer, FunctionConfig, FunctionKind, OnException, PipelineConfig, Step};
use smeltr::runtime::handoff::{Handed, Ready};
use smeltr::runtime::streams::{SenderEdits, Streams};
use smeltr::runtime::{Lane, Transform};
use smeltr::topology::{DeliverRule, RouteConfig, compile_topology};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;

fn code(id: u32, body: &str) -> Step {
    let id = FunctionId::new(id);
    Step::Function(FunctionConfig::new(id, FunctionKind::Code { body: body.into() }))
}

/// One source, `orders`, with a route that takes only even offsets through a JSON Parser, drained by one transform
/// thread whose streams are accounted to `streams`.
fn transform(streams: &Arc<Streams>) -> (Transform, Arc<Lane>, Target) {
    transform_answering(streams, Answer::Drop)
}

/// `transform`, with every exception answered with `answer`.
fn transform_answering(streams: &Arc<Streams>, answer: Answer) -> (Transform, Arc<Lane>, Target) {
    let even = route("even", Some("__source.offset % 2 == 0"));
    transform_with(streams, answer, vec![even], "Object.assign($, json(_raw));")
}

/// A route of `orders` through the one pipeline to the one destination, taking the records `cond` holds for.
fn route(id: &str, cond: Option<&str>) -> RouteConfig {
    RouteConfig {
        id: id.to_string(),
        name: id.to_string(),
        source: SourceId::new(0),
        cond: cond.map(str::to_string),
        pipeline: 0,
        deliver: vec![DeliverRule {
            when: None,
            to: vec![DestId::new(0)],
        }],
        on_exception: Default::default(),
    }
}

/// One transform thread draining `orders`, whose `routes` run the pipeline `normalize`, one step `parse` of `body`.
fn transform_with(
    streams: &Arc<Streams>,
    answer: Answer,
    routes: Vec<RouteConfig>,
    body: &str,
) -> (Transform, Arc<Lane>, Target) {
    let pipelines = vec![PipelineConfig {
        id: 0,
        name: "normalize".into(),
        body: vec![code(0, body)],
        step_ids: vec!["parse".to_string()].into(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }];
    let mut topology = compile_topology(&routes, &pipelines).unwrap();
    topology.on_exception = OnException::every(answer);
    let topology = Arc::new(topology);
    let ready = Arc::new(Ready::new());
    let (lane, _acks) = crate::harness::tick::lane(&topology, SourceId::new(0), Some("orders"), ready.clone());
    let mut target = Target::named(DestId::new(0), "es", AsyncDestination::new()).answering(Answer::Drop);
    let transform = Transform::new(
        vec![lane.clone()],
        ready,
        topology,
        vec![target.handle()],
        MemoryBudget::unlimited(),
        MetricsHandle::new(Arc::new(Metrics::new()), "transform-0"),
    )
    .with_streams(streams.clone());
    (transform, lane, target)
}

fn record(offset: i64, value: &[u8]) -> SourceRecord {
    SourceRecord::of_topic(value, "orders", 0, offset)
}

fn push(lane: &Lane, batch: u64, records: Vec<SourceRecord>) {
    lane.batches
        .push(Handed { batch, records }, Duration::from_secs(1))
        .unwrap();
}

/// The first batch of an interval is tallied: its Parser's fields, with how many rows held each and as what, reach
/// the report under the source's, the route's, the pipeline's and the step's own ids. The second batch of the
/// interval is not.
#[test]
fn the_first_batch_of_an_interval_is_tallied_and_the_next_is_not() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let (mut transform, lane, _dest) = transform(&streams);
    push(
        &lane,
        1,
        vec![
            record(0, br#"{"total": 1, "note": "x"}"#),
            record(2, br#"{"total": 2.5}"#),
            record(4, br#"{"total": "three"}"#),
        ],
    );
    transform.step(Duration::from_millis(5)).unwrap();
    push(&lane, 2, vec![record(6, br#"{"total": 4, "later": true}"#)]);
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("the first batch was tallied");
    assert!(report.unmatched.is_empty(), "every record matched the route");
    let [shape] = report.parsers.as_slice() else {
        panic!("one Parser on one route: {report:?}")
    };
    assert_eq!(
        (
            shape.source.as_str(),
            shape.route.as_str(),
            shape.pipeline.as_str(),
            shape.step.as_str()
        ),
        ("orders", "even", "normalize", "parse")
    );
    assert_eq!(shape.rows, 3, "the first batch's rows, and not the second's");
    let total = shape
        .fields
        .iter()
        .find(|f| f.name == "total")
        .expect("seen in every row");
    assert_eq!((total.present, total.ints, total.floats, total.strings), (3, 1, 1, 1));
    assert!(!total.declared);
    let note = shape.fields.iter().find(|f| f.name == "note").expect("seen in one row");
    assert_eq!((note.present, note.strings), (1, 1));
    assert!(
        shape.fields.iter().all(|f| f.name != "later"),
        "the second batch was not tallied"
    );
    assert!(streams.drain().is_none(), "drained");
}

/// Every line logged under it, as its own fields and then those of each span it is in.
#[derive(Default)]
struct Lines(Arc<std::sync::Mutex<Vec<String>>>);

/// A line's or a span's fields, each as ` name=value`.
struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl<S: tracing::Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Lines {
    fn on_new_span(&self, attrs: &tracing::span::Attributes<'_>, id: &tracing::span::Id, ctx: Context<'_, S>) {
        let mut fields = Fields(String::new());
        attrs.record(&mut fields);
        ctx.span(id).unwrap().extensions_mut().insert(fields);
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let mut line = Fields(String::new());
        event.record(&mut line);
        for span in ctx.event_scope(event).into_iter().flatten() {
            line.0.push_str(&span.extensions().get::<Fields>().unwrap().0);
        }
        self.0.lock().unwrap().push(line.0);
    }
}

/// A line logged while a pipeline runs carries its name and its id, each in a field of its own, and the route's too.
#[test]
fn a_running_pipelines_lines_carry_its_name_and_its_id() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["pipeline-2tj1hrww".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let named = RouteConfig {
        name: "orders to normalize".to_string(),
        ..route("route-1", None)
    };
    let (mut transform, lane, _dest) = transform_with(&streams, Answer::Drop, vec![named], "$.a = 1;");
    push(&lane, 1, vec![record(0, b"{}")]);
    let lines = Lines::default();
    let written = lines.0.clone();
    let subscriber = tracing_subscriber::registry().with(lines);
    tracing::subscriber::with_default(subscriber, || transform.step(Duration::from_millis(5)).unwrap());

    let written = written.lock().unwrap();
    let ran = written.iter().find(|line| line.contains("a route ran its pipeline"));
    let ran = ran.unwrap_or_else(|| panic!("no route ran: {written:?}"));
    for field in [
        r#"pipeline="normalize""#,
        r#"pipeline_id="pipeline-2tj1hrww""#,
        "route=orders to normalize",
        "route_id=route-1",
    ] {
        assert!(ran.contains(field), "{field}: {ran}");
    }
}

/// Every batch keys the rows no route took, so a stream that arrived while nothing selected it is reported from its
/// first row.
#[test]
fn rows_no_route_takes_are_keyed_on_every_batch() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let (mut transform, lane, _dest) = transform(&streams);
    push(&lane, 1, vec![record(0, b"{}"), record(1, b"{}")]);
    transform.step(Duration::from_millis(5)).unwrap();
    push(&lane, 2, vec![record(3, b"{}")]);
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("rows went unmatched");
    let [unmatched] = report.unmatched.as_slice() else {
        panic!("one source: {report:?}")
    };
    assert_eq!(unmatched.source, "orders");
    assert_eq!(unmatched.rows, 2, "one odd offset in each batch");
    assert_eq!(unmatched.keys.len(), 1, "a Kafka record's stream is its topic");
    assert_eq!((unmatched.keys[0].key.as_str(), unmatched.keys[0].rows), ("orders", 2));
}

/// A batch `Unmatched` blocks keys its rows no route took, once: it is held until a new config, and the turns that
/// meet it held key nothing more.
#[test]
fn a_blocked_batch_keys_its_unmatched_rows_once() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let (mut transform, lane, _dest) = transform_answering(&streams, Answer::Block);
    push(&lane, 1, vec![record(0, b"{}"), record(1, b"{}")]);
    transform
        .step(Duration::from_millis(5))
        .expect_err("an odd offset matches no route, and Unmatched blocks");
    transform.step(Duration::from_millis(5)).ok();

    let report = streams.drain().expect("the blocked row was keyed");
    let [unmatched] = report.unmatched.as_slice() else {
        panic!("one source: {report:?}")
    };
    assert_eq!((unmatched.keys[0].key.as_str(), unmatched.keys[0].rows), ("orders", 1));
}

/// A batch the route took no row of is not the batch the interval tallies: the next one the route takes rows of is.
#[test]
fn a_batch_the_route_takes_nothing_of_does_not_spend_the_interval() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let (mut transform, lane, _dest) = transform(&streams);
    push(&lane, 1, vec![record(1, b"{}"), record(3, b"{}")]);
    transform.step(Duration::from_millis(5)).unwrap();
    push(&lane, 2, vec![record(4, br#"{"later": true}"#)]);
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("the second batch was tallied");
    let [shape] = report.parsers.as_slice() else {
        panic!("one Parser on one route: {report:?}")
    };
    assert_eq!(shape.rows, 1, "the second batch's one row");
    assert!(shape.fields.iter().any(|f| f.name == "later"));
    assert_eq!(report.unmatched.len(), 1, "the first batch's rows were keyed");
}

/// Each record counts once for each sender field, however many routes deliver it: each string field the pipeline
/// declares, by its value, and the record's stream key, which for a Kafka record is its topic.
#[test]
fn each_record_counts_once_for_each_sender_field() {
    let streams = Arc::new(Streams::new(
        2,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let routes = vec![route("even", Some("__source.offset % 2 == 0")), route("all", None)];
    let (mut transform, lane, _dest) = transform_with(
        &streams,
        Answer::Drop,
        routes,
        "host: str; Object.assign($, json(_raw));",
    );
    push(
        &lane,
        1,
        vec![
            record(0, br#"{"host": "fw-01", "action": "deny"}"#),
            record(1, br#"{"host": "fw-01"}"#),
            record(2, br#"{"host": "fw-07"}"#),
            record(3, br#"{}"#),
        ],
    );
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("senders were counted");
    let counted = |field: &str| {
        let counts = report.senders.iter().find(|s| s.field == field).expect(field);
        assert_eq!(counts.source, "orders");
        let mut rows: Vec<(&str, u64)> = counts.values.iter().map(|v| (v.value.as_str(), v.rows)).collect();
        rows.sort();
        rows
    };
    assert_eq!(
        counted("host"),
        [("fw-01", 2), ("fw-07", 1)],
        "once a record, on two routes"
    );
    assert_eq!(counted("__source.topic"), [("orders", 4)]);
    assert!(
        report.senders.iter().all(|s| s.field != "action"),
        "an undeclared field names no sender: {report:?}"
    );
}

/// A poll's records, all of one batch, count each topic from the batch's column: a topic's count is the rows that
/// hold it.
#[test]
fn a_polls_records_count_each_topic_by_its_rows() {
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        Default::default(),
    ));
    let (mut transform, lane, _dest) = transform(&streams);
    let fields = [("__source.topic", DataType::Str), ("__source.offset", DataType::I64)];
    let mut poll = RecordChunkBuilder::new(&fields, 0);
    for (topic, offset) in [("orders", 0), ("orders", 1), ("refunds", 2), ("orders", 3)] {
        poll.push(&[b"{}"], &[Meta::Str(topic.as_bytes()), Meta::I64(offset)]);
    }
    push(&lane, 1, poll.finish());
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("senders were counted");
    let topics = report
        .senders
        .iter()
        .find(|s| s.field == "__source.topic")
        .expect("topics");
    let mut rows: Vec<(&str, u64)> = topics.values.iter().map(|v| (v.value.as_str(), v.rows)).collect();
    rows.sort();
    assert_eq!(rows, [("orders", 3), ("refunds", 1)]);
}

/// An editor's edits reach the count: a field unchecked is counted no more, and a field added is read by its name,
/// though the pipeline does not declare it.
#[test]
fn an_editors_sender_fields_are_counted_as_edited() {
    let edits = SenderEdits::default();
    edits.set(vec![SenderFields {
        source: "orders".to_string(),
        unchecked: vec!["host".to_string()],
        added: vec!["action".to_string()],
    }]);
    let streams = Arc::new(Streams::new(
        1,
        vec!["normalize".to_string()],
        Duration::from_secs(3600),
        edits,
    ));
    let (mut transform, lane, _dest) = transform_with(
        &streams,
        Answer::Drop,
        vec![route("all", None)],
        "host: str; Object.assign($, json(_raw));",
    );
    push(
        &lane,
        1,
        vec![
            record(0, br#"{"host": "fw-01", "action": "deny"}"#),
            record(1, br#"{"host": "fw-07", "action": "allow"}"#),
        ],
    );
    transform.step(Duration::from_millis(5)).unwrap();

    let report = streams.drain().expect("senders were counted");
    let fields: Vec<&str> = report.senders.iter().map(|s| s.field.as_str()).collect();
    assert!(!fields.contains(&"host"), "unchecked: {fields:?}");
    let action = report.senders.iter().find(|s| s.field == "action").expect("added");
    assert_eq!(action.values.len(), 2, "{action:?}");
}
