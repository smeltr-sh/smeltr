//! A `io::logs::LogsSource` is an ordinary `Source`: a worker built around one runs through the same routes,
//! pipelines and destinations.
//!
//! A binary of its own: the buffer is the process's, and this test starts it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::harness::fake::FakeDestination;
use crate::harness::tick::TickDriver;
use smeltr::core::buffer::MemoryBudget;
use smeltr::core::id::{DestId, FunctionId, SourceId};
use smeltr::io::logs::{LogsSource, LogsSourceConfig};
use smeltr::io::settings::SourceMetas;
use smeltr::metrics::{Metrics, MetricsHandle};
use smeltr::plan::config::{Answer, FunctionConfig, FunctionKind, PipelineConfig, Step};
use smeltr::plan::fields::SourceMeta;
use smeltr::runtime::DestinationTarget;
use smeltr::topology::{DeliverRule, RouteConfig, compile_topology_with};

fn code(id: u32, body: &str) -> Step {
    let id = FunctionId::new(id);
    Step::Function(FunctionConfig::new(id, FunctionKind::Code { body: body.into() }))
}

#[test]
fn a_worker_around_a_logs_source_ships_this_process_s_own_logs_as_json_rows() {
    smeltr::logs::start();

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
        name: "logs-out".into(),
        body: vec![code(
            0,
            "level: str; class: str; type: str; message: str; Object.assign($, json(_raw));",
        )],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }];
    let metas = SourceMetas::from([(SourceId::new(9), SourceMeta::LOGS)]);
    let topology = compile_topology_with(&routes, &pipelines, Default::default(), &metas).unwrap();

    // Built first: nothing is kept for a reader that is not there yet, which is what stops an unread queue
    // accumulating for the life of a process that declares no logs source.
    let source = LogsSource::new(LogsSourceConfig {
        min_level: tracing::Level::INFO,
    });
    tracing::error!(
        name: "logs_source_test", target: "logs",
        subject = "d1",
        rows = 5u64,
        "a destination refused a batch"
    );

    let registry = Arc::new(Metrics::new());
    let mut w = TickDriver::new(
        SourceId::new(9),
        Box::new(source),
        topology,
        Vec::new(),
        MemoryBudget::unlimited(),
        MetricsHandle::new(registry.clone(), "t0"),
    );
    let dest = FakeDestination::new();
    w.add_destination(DestinationTarget {
        id: DestId::new(0),
        name: "0".to_string(),
        destination: Box::new(dest.clone()),
        on_reject: Answer::Block,
        placement: Some(smeltr::plan::fields::Placement::Topic),
    });

    // The drain thread is what fills the queue, so poll for it rather than race it.
    let began = Instant::now();
    let sent = loop {
        w.tick(100, 1 << 20, Duration::from_millis(20)).unwrap();
        let sent = dest.sent();
        if sent.iter().any(|r| {
            serde_json::from_slice::<serde_json::Value>(&r.value)
                .map(|v| v["type"] == "logs_source_test")
                .unwrap_or(false)
        }) {
            break sent;
        }
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "the drain thread put it in the queue and the worker shipped it; got {} rows",
            sent.len()
        );
    };

    let mine: Vec<serde_json::Value> = sent
        .iter()
        .map(|r| serde_json::from_slice(&r.value).unwrap())
        .filter(|v: &serde_json::Value| v["type"] == "logs_source_test")
        .collect();
    assert_eq!(mine.len(), 1, "one call, one record: {mine:?}");
    let row = &mine[0];
    assert_eq!(row["level"], "error");
    assert_eq!(row["message"], "a destination refused a batch");
    assert!(row["timestamp"].is_number(), "{row}");
    // The whole point of shipping data rather than a sentence: what the call site passed is searchable without
    // anyone parsing the message.
    assert_eq!(row["fields"]["subject"], "d1");
    assert_eq!(row["fields"]["rows"], 5);
}

/// `LogsSource` stamps every record with `io::logs::LOGS_TOPIC` so a route can pick logs out like any
/// other source's. Declaring the field is what keeps that expressible.
#[test]
fn a_route_can_select_logs_rows_by_their_topic() {
    use smeltr::plan::compile::compile;

    let p = PipelineConfig {
        id: 0,
        name: "select".into(),
        body: vec![code(0, "from_logs = __source.topic;")],
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    };
    compile(&p, &SourceMeta::LOGS).expect("a logs row carries __source.topic");
}
