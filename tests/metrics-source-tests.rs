//! A `metrics::MetricsSource` is an ordinary `Source`: a worker built
//! around one runs through the same routes, pipelines and destinations.

use std::sync::Arc;
use std::time::Duration;

use crate::harness::fake::FakeDestination;
use crate::harness::tick::{Target, TickDriver};
use smeltr::core::buffer::MemoryBudget;
use smeltr::core::id::{DestId, FunctionId, SourceId};

use smeltr::io::settings::SourceMetas;
use smeltr::metrics::{Metrics, MetricsHandle, MetricsSource, MetricsSourceConfig};
use smeltr::plan::config::{FunctionConfig, FunctionKind, PipelineConfig, Step};
use smeltr::plan::fields::SourceMeta;
use smeltr::topology::{DeliverRule, RouteConfig, compile_topology_with};

/// The least bucket a metrics source is configured with. Waiting it out is what paces the source: with none, each read
/// would find the counters of the read before it.
const BUCKET: Duration = Duration::from_secs(1);

fn code(id: u32, body: &str) -> Step {
    let id = FunctionId::new(id);
    Step::Function(FunctionConfig::new(id, FunctionKind::Code { body: body.into() }))
}

#[test]
fn a_worker_around_a_metrics_source_ships_real_counters_as_ordinary_json_rows() {
    // Some other thread's activity, in the process-wide registry.
    let metrics = Arc::new(Metrics::new());
    metrics.incr("smeltr_rows_polled_total", &[("source", "0")], 42);

    let routes = vec![RouteConfig {
        id: "r".to_string(),
        name: "r".to_string(),
        source: SourceId::new(9),
        cond: None,
        pipeline: 0,
        deliver: vec![DeliverRule {
            when: None,
            to: vec![DestId::new(0)],
        }],
        on_exception: Default::default(),
    }];
    let pipelines = vec![PipelineConfig {
        id: 0,
        name: "metrics-out".into(),
        body: vec![code(0, "metric: str; value: i64; Object.assign($, json(_raw));")],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }];
    // A metrics row carries the topic the source stamps it with, and no
    // partition or offset a pipeline could mean anything by.
    let metas = SourceMetas::from([(SourceId::new(9), SourceMeta::METRICS)]);
    let topology = compile_topology_with(&routes, &pipelines, Default::default(), &metas).unwrap();

    let mut w = TickDriver::new(
        SourceId::new(9),
        Box::new(MetricsSource::new(
            metrics.clone(),
            MetricsSourceConfig { bucket: BUCKET },
        )),
        topology,
        Vec::new(),
        MemoryBudget::unlimited(),
        MetricsHandle::new(metrics.clone(), "t0"),
    );
    let dest = FakeDestination::new();
    w.add_destination(Target::named(DestId::new(0), "0", dest.clone()));
    // Every counter in one batch: a batch of one row would carry one of the worker's own, which count each turn.
    w.set_fill_bytes(1 << 20);

    // Beside source 0's counter ride the worker's own counters for source 9, started at 0.
    w.tick(100, 1 << 20, Duration::from_millis(1)).unwrap();
    w.settle().unwrap();
    let rows: Vec<serde_json::Value> = dest
        .sent()
        .iter()
        .map(|m| serde_json::from_slice::<serde_json::Value>(&m.value).unwrap())
        .collect();
    let parsed = rows
        .iter()
        .find(|row| row["source"] == "0")
        .unwrap_or_else(|| panic!("no row for source 0: {rows:?}"));
    assert_eq!(parsed["metric"], "smeltr_rows_polled_total");
    assert_eq!(parsed["source"], "0");
    assert_eq!(parsed["value"], 42);
    assert!(parsed["ts"].is_number());

    // The source has its own cursor: it does not report the same increment
    // twice, and neither another source nor the heartbeat loses it. The
    // worker counts its own polls under source 9, so only the first row is
    // source 0.
    crate::harness::wait_until("the next bucket", BUCKET + Duration::from_secs(10), || {
        w.tick(100, 1 << 20, Duration::from_millis(1)).unwrap() > 0
    });
    w.settle().unwrap();
    let source_0: Vec<serde_json::Value> = dest
        .sent()
        .iter()
        .map(|m| serde_json::from_slice::<serde_json::Value>(&m.value).unwrap())
        .filter(|row| row["metric"] == "smeltr_rows_polled_total" && row["source"] == "0")
        .collect();
    let total: i64 = source_0.iter().map(|row| row["value"].as_i64().unwrap()).sum();
    assert_eq!(total, 42, "the same increment was reported twice: {source_0:?}");

    let mut second = MetricsSource::new(metrics.clone(), MetricsSourceConfig { bucket: Duration::ZERO });
    let read: Vec<serde_json::Value> = crate::harness::fake::poll(&mut second, 100, 1 << 20, Duration::ZERO)
        .unwrap()
        .iter()
        .map(|r| serde_json::from_slice::<serde_json::Value>(r.bytes().unwrap()).unwrap())
        .collect();
    assert!(
        read.iter()
            .any(|row| row["metric"] == "smeltr_rows_polled_total" && row["source"] == "0" && row["value"] == 42),
        "a second source reads the increment too: {read:?}"
    );

    let heartbeat = metrics.peek_delta(smeltr::metrics::SUBSCRIBER_HEARTBEAT);
    assert!(
        heartbeat.iter().any(|s| s.key.name == "smeltr_rows_polled_total"
            && s.key.labels.contains(&("source", "0".to_string()))
            && matches!(s.value, smeltr::metrics::MetricValue::Counter(42))),
        "the heartbeat still holds the increment: {heartbeat:?}"
    );
}

/// `MetricsSource` stamps every record with `metrics::METRICS_TOPIC` so a
/// route can pick metrics rows out like any other source's. Declaring the
/// field is what keeps that expressible.
#[test]
fn a_route_can_select_metrics_rows_by_their_topic() {
    use smeltr::plan::compile::compile;
    use smeltr::plan::fields::SourceMeta;

    let p = PipelineConfig {
        id: 0,
        name: "select".into(),
        body: vec![code(0, "from_metrics = __source.topic;")],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    };
    compile(&p, &SourceMeta::METRICS).expect("a metrics row carries __source.topic");
}
