//! The data streams an Elasticsearch destination creates (`io::elastic_templates`), against the part of a cluster that
//! keeps them (`harness::elastic`). `tests/elastic-live-tests.rs` does the same against a real one.

use std::net::TcpListener;
use std::sync::Arc;

use serde_json::{Value, json};
use smeltr::io::settings::RecordOf;
use smeltr::io::{OwnedRecord, Rejection};
use smeltr::sync::Mutex;

use crate::harness::destination::deliver;
use crate::harness::elastic::{Catalog, Stream, component, creating};
use crate::harness::http::{Answer, Answers, Seen, Service};

const FIRST: RecordOf = RecordOf::Route(0);
const SECOND: RecordOf = RecordOf::Route(1);

/// A cluster that keeps what is asked of it, and how many documents each index took.
#[derive(Default)]
struct Cluster {
    catalog: Catalog,
    took: Vec<String>,
    /// Answers every request for a template or a stream with this status.
    failing: Option<u16>,
}

impl Answers for Cluster {
    fn answer(&mut self, seen: &Seen, _conn: usize) -> Answer {
        let (status, body) = if seen.target.starts_with("/_bulk?") {
            let lines: Vec<&[u8]> = seen.body.split(|b| *b == b'\n').collect();
            let items: Vec<Value> = (lines.as_chunks::<2>().0.iter())
                .map(|pair| {
                    let action: Value = serde_json::from_slice(pair[0]).unwrap();
                    self.took.push(action["create"]["_index"].as_str().unwrap().to_string());
                    json!({"create": {"status": 201}})
                })
                .collect();
            (200, json!({"errors": false, "items": items}))
        } else if let Some(status) = self.failing {
            (status, json!({"error": {"reason": "no such luck"}}))
        } else {
            (self.catalog)
                .answer(&seen.method, &seen.target, &seen.body)
                .unwrap_or_else(|| panic!("{} {}", seen.method, seen.target))
        };
        Answer {
            status,
            headers: Vec::new(),
            body: body.to_string(),
        }
    }
}

struct Running {
    cluster: Arc<Mutex<Cluster>>,
    url: String,
    _service: Service,
}

fn run(catalog: Catalog) -> Running {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let cluster = Arc::new(Mutex::new(Cluster {
        catalog,
        ..Cluster::default()
    }));
    let _service = Service::start(listener, None, cluster.clone());
    Running { cluster, url, _service }
}

/// A record of `of` for `index`, or for the default index.
fn record(of: RecordOf, index: Option<&str>) -> OwnedRecord {
    OwnedRecord {
        value: br#"{"@timestamp":"2026-01-01T00:00:00Z"}"#.to_vec(),
        placement: index.map(str::to_string),
        record_of: Some(of),
        ..OwnedRecord::default()
    }
}

fn reasons(refused: &[Rejection]) -> Vec<(usize, &str)> {
    refused.iter().map(|r| (r.doc, r.reason.as_str())).collect()
}

fn timed(mut fields: Value) -> Value {
    fields["@timestamp"] = json!({"type": "date"});
    fields
}

/// The template names smeltr's component template first and the admin's after it, whose types win.
#[test]
fn a_data_stream_is_created_from_a_template_of_its_own_and_once() {
    let mut catalog = Catalog::default();
    catalog
        .components
        .insert("ilm".into(), component(json!({"message": {"type": "text"}})));
    let at = run(catalog);
    let mut d = creating(
        &at.url,
        "logs",
        &["ilm"],
        &[(
            FIRST,
            timed(json!({"message": {"type": "keyword"}, "status": {"type": "long"}})),
        )],
    );
    for _ in 0..2 {
        assert_eq!(reasons(&deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap()), []);
    }
    let cluster = at.cluster.lock();
    assert_eq!(cluster.took, ["logs", "logs"]);
    assert_eq!(
        cluster.catalog.templates["smeltr-logs"],
        json!({
            "index_patterns": ["logs"],
            "priority": 1000,
            "data_stream": {},
            "composed_of": ["smeltr-logs", "ilm"],
        })
    );
    let stream = &cluster.catalog.streams["logs"];
    assert_eq!(
        stream.properties,
        json!({"@timestamp": {"type": "date"}, "message": {"type": "text"}, "status": {"type": "long"}})
    );
    let created = cluster
        .catalog
        .writes
        .iter()
        .filter(|w| *w == "PUT _data_stream/logs")
        .count();
    assert_eq!(created, 1, "{:?}", cluster.catalog.writes);
}

/// A plain index, an alias, whatever their names, and a data stream of another template, get the records and nothing
/// else.
#[test]
fn what_smeltr_did_not_create_is_left_alone() {
    let mut catalog = Catalog::default();
    catalog.indexes.insert("logs".into(), json!({}));
    catalog.indexes.insert(".audit".into(), json!({}));
    catalog.aliases.push("Current".into());
    catalog.streams.insert(
        "audit".into(),
        Stream {
            template: "theirs".into(),
            properties: json!({}),
        },
    );
    let at = run(catalog);
    let mut d = creating(
        &at.url,
        "logs",
        &[],
        &[(FIRST, timed(json!({"status": {"type": "long"}})))],
    );
    let there = ["audit", ".audit", "Current"].map(|name| record(FIRST, Some(name)));
    let rows = [record(FIRST, None)].into_iter().chain(there).collect();
    let refused = deliver(d.as_mut(), rows).unwrap();
    assert_eq!(reasons(&refused), []);
    let cluster = at.cluster.lock();
    assert_eq!(cluster.took, ["logs", "audit", ".audit", "Current"]);
    assert!(cluster.catalog.writes.is_empty(), "{:?}", cluster.catalog.writes);
}

/// Elasticsearch accepts a template it will never apply. No record goes to that name, the others of the batch land,
/// and the error names the template that applies.
#[test]
fn a_name_another_template_takes_gets_no_records_and_the_error_names_the_template() {
    let mut catalog = Catalog::default();
    let theirs =
        |priority: u32, pattern: &str| json!({"index_patterns": [pattern], "priority": priority, "data_stream": {}});
    catalog.templates.insert("builtin".into(), theirs(100, "logs*"));
    catalog.templates.insert("corporate".into(), theirs(5000, "*-corp"));
    catalog.templates.insert("equal".into(), theirs(1000, "same-*"));
    let at = run(catalog);
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, timed(json!({})))]);
    let rows = vec![
        record(FIRST, Some("logs-corp")),
        record(FIRST, None),
        record(FIRST, Some("same-one")),
    ];
    let refused = deliver(d.as_mut(), rows).unwrap();
    let [(0, outranked), (2, equal)] = reasons(&refused)[..] else {
        panic!("{refused:?}")
    };
    assert!(
        outranked.contains("logs-corp")
            && outranked.contains("corporate of priority 5000")
            && outranked.contains("raise"),
        "{outranked}"
    );
    assert!(
        equal.contains("[equal]") && equal.contains("different priority"),
        "{equal}"
    );
    let cluster = at.cluster.lock();
    assert_eq!(cluster.took, ["logs"]);
    assert_eq!(cluster.catalog.streams.keys().collect::<Vec<_>>(), ["logs"]);
    assert!(
        !cluster.catalog.templates.contains_key("smeltr-logs-corp")
            && !cluster.catalog.components.contains_key("smeltr-logs-corp"),
        "nothing is written for a name another template takes"
    );
}

/// The template smeltr wrote before is the admin's, so one that no longer applies stays, and no data stream is created
/// from the template that does apply.
#[test]
fn an_admins_change_of_a_template_stays_when_another_outranks_it() {
    let mut catalog = Catalog::default();
    let own = json!({"index_patterns": ["logs"], "priority": 10, "data_stream": {}, "_meta": {"mine": true}});
    catalog.templates.insert("smeltr-logs".into(), own.clone());
    catalog.templates.insert(
        "corporate".into(),
        json!({"index_patterns": ["logs*"], "priority": 100, "data_stream": {}}),
    );
    let at = run(catalog);
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, timed(json!({})))]);
    let refused = deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap();
    assert!(
        refused[0].reason.contains("corporate of priority 100")
            && refused[0].reason.contains("index template smeltr-logs, now 10"),
        "{refused:?}"
    );
    let cluster = at.cluster.lock();
    assert_eq!(cluster.catalog.templates["smeltr-logs"], own);
    assert!(cluster.took.is_empty() && cluster.catalog.writes.is_empty());
}

/// Elasticsearch refuses a field past the index's limit, and the records go on without it.
#[test]
fn records_are_sent_where_a_new_field_is_refused() {
    let at = run(Catalog::default());
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, timed(json!({})))]);
    deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap();
    at.cluster.lock().catalog.field_limit = Some(1);
    let next = timed(json!({"status": {"type": "long"}}));
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, next)]);
    assert_eq!(reasons(&deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap()), []);
    let cluster = at.cluster.lock();
    assert_eq!(cluster.took, ["logs", "logs"]);
    let held = component(timed(json!({})));
    assert_eq!(
        cluster.catalog.components["smeltr-logs"], held,
        "a field the index lacks is not told of the next one"
    );
}

#[test]
fn a_component_template_that_does_not_exist_refuses_the_name() {
    let at = run(Catalog::default());
    let mut d = creating(&at.url, "logs", &["ilm"], &[(FIRST, timed(json!({})))]);
    let refused = deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap();
    assert!(
        refused[0].reason.contains("ilm") && refused[0].reason.contains("do not exist"),
        "{refused:?}"
    );
    assert!(at.cluster.lock().took.is_empty());
}

/// A record's own index name is put in a pattern and a path, where `*` would reach every index.
#[test]
fn a_name_no_data_stream_can_have_is_refused_and_nothing_is_written() {
    let at = run(Catalog::default());
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, timed(json!({})))]);
    let long = "x".repeat(234);
    for (name, says) in [
        ("*", "an index"),
        ("a,b", "an index"),
        ("-a", "an index"),
        ("_all", "an index"),
        ("..", "an index"),
        ("a/_mapping", "an index"),
        ("Upper", "a data stream"),
        (".ds-a", "a data stream"),
        (long.as_str(), "a data stream"),
    ] {
        let refused = deliver(d.as_mut(), vec![record(FIRST, Some(name))]).unwrap();
        assert!(
            refused.len() == 1 && refused[0].reason.contains(&format!("not a name {says} can have")),
            "{name}: {refused:?}"
        );
    }
    let cluster = at.cluster.lock();
    assert!(cluster.took.is_empty() && cluster.catalog.writes.is_empty());
}

/// A later deployment adds its new fields to the component template and the write index. A field that has a type
/// keeps it, the records are still sent, what the admin set in the component template stays, and the index template,
/// which may be the admin's by then, is not written.
#[test]
fn a_deployment_adds_fields_and_leaves_the_index_template() {
    let at = run(Catalog::default());
    let mut d = creating(
        &at.url,
        "logs",
        &[],
        &[(FIRST, timed(json!({"status": {"type": "long"}})))],
    );
    deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap();
    drop(d);
    at.cluster.lock().catalog.templates.get_mut("smeltr-logs").unwrap()["composed_of"] =
        json!(["smeltr-logs", "theirs"]);
    let theirs = json!({
        "template": {
            "settings": {"index": {"refresh_interval": "7s"}},
            "mappings": {"dynamic": "false", "properties": {
                "@timestamp": {"type": "date"},
                "status": {"type": "long"},
            }},
        },
        "_meta": {"changed": "by the admin"},
    });
    (at.cluster.lock().catalog.components).insert("smeltr-logs".into(), theirs.clone());
    at.cluster.lock().catalog.writes.clear();

    let next = timed(json!({"status": {"type": "keyword"}, "host": {"properties": {"name": {"type": "keyword"}}}}));
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, next)]);
    assert_eq!(reasons(&deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap()), []);
    let cluster = at.cluster.lock();
    let want = json!({
        "@timestamp": {"type": "date"},
        "status": {"type": "long"},
        "host": {"properties": {"name": {"type": "keyword"}}},
    });
    assert_eq!(cluster.catalog.streams["logs"].properties, want);
    let mut kept = theirs;
    kept["template"]["mappings"]["properties"] = want;
    assert_eq!(cluster.catalog.components["smeltr-logs"], kept);
    assert_eq!(
        cluster.catalog.writes,
        ["PUT logs/_mapping", "PUT _component_template/smeltr-logs"]
    );
    assert_eq!(cluster.took, ["logs", "logs"]);
}

/// The template of the default index has the fields of every pipeline that writes there, from the first record on. One
/// of another name has those of the pipelines whose records went there.
#[test]
fn pipelines_that_share_a_data_stream_each_add_their_fields() {
    let at = run(Catalog::default());
    let types = [
        (
            FIRST,
            timed(json!({"a": {"type": "keyword"}, "both": {"type": "long"}})),
        ),
        (
            SECOND,
            timed(json!({"b": {"type": "keyword"}, "both": {"type": "keyword"}})),
        ),
    ];
    let mut d = creating(&at.url, "logs", &[], &types);
    deliver(d.as_mut(), vec![record(FIRST, None), record(SECOND, Some("shared"))]).unwrap();
    let fields = |stream: &str| {
        let cluster = at.cluster.lock();
        let properties = cluster.catalog.streams[stream].properties.as_object().unwrap().clone();
        assert_eq!(
            cluster.catalog.components[&format!("smeltr-{stream}")],
            component(json!(properties))
        );
        properties
    };
    assert_eq!(
        fields("logs").keys().collect::<Vec<_>>(),
        ["@timestamp", "a", "b", "both"]
    );
    assert_eq!(fields("shared").keys().collect::<Vec<_>>(), ["@timestamp", "b", "both"]);
    deliver(d.as_mut(), vec![record(FIRST, Some("shared"))]).unwrap();
    assert_eq!(
        fields("shared").keys().collect::<Vec<_>>(),
        ["@timestamp", "a", "b", "both"]
    );
    assert_eq!(fields("shared")["both"]["type"], "keyword", "the first type stays");
}

#[test]
fn workers_that_create_one_data_stream_at_once_all_deliver() {
    const WORKERS: usize = 6;
    let at = run(Catalog::default());
    let refused = crate::harness::at_once(0..WORKERS, |i| {
        let mut fields = timed(json!({}));
        fields[format!("f{i}")] = json!({"type": "keyword"});
        let mut d = creating(&at.url, "logs", &[], &[(FIRST, fields)]);
        deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap().len()
    });
    assert_eq!(refused, [0; WORKERS]);
    let cluster = at.cluster.lock();
    assert_eq!(cluster.took.len(), WORKERS);
    let index = cluster.catalog.streams["logs"].properties.as_object().unwrap();
    assert_eq!(
        index.len(),
        WORKERS + 1,
        "the index has every worker's field: {index:?}"
    );
}

/// A cluster that cannot answer now fails the batch, to go again. A key that may not create refuses the records, and
/// egress names the credentials.
#[test]
fn a_cluster_that_is_down_fails_the_batch_and_a_refused_key_refuses_it() {
    let at = run(Catalog::default());
    let mut d = creating(&at.url, "logs", &[], &[(FIRST, timed(json!({})))]);
    at.cluster.lock().failing = Some(503);
    let down = deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap_err();
    assert!(!down.is_rejection() && down.message.contains("no such luck"), "{down}");
    at.cluster.lock().failing = Some(403);
    let refused = deliver(d.as_mut(), vec![record(FIRST, None)]).unwrap();
    assert_eq!(refused[0].kind, smeltr::io::RejectionKind::SignInRefused);
    assert!(at.cluster.lock().took.is_empty());
}
