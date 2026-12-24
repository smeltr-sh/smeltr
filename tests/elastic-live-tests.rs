//! The Elasticsearch destination against a *real* cluster.
//!
//! `tests/elastic-tests.rs` covers response handling exhaustively against
//! canned bodies, and says why that needs no live cluster. This file is
//! the other direction, and only the part a stub cannot reach: whether a
//! real Elasticsearch **accepts what we send** and whether its **own**
//! error shapes classify the way the canned ones do.
//!
//! A stub answers whatever it was told to answer, so it agrees with our
//! request format by construction. Every assertion here is about the
//! contract with the server: the bulk body is well-formed, `create`
//! really refuses a duplicate, `index` really replaces one, an index
//! override really routes, and a mapping conflict really comes back as a
//! rejection rather than as a transient failure that would retry forever.
//!
//! Point it at `ES_TEST_URL`. Under `SMELTR_LIVE_TESTS=required` a
//! missing one fails rather than skips -- see `tests/live/mod.rs`.

use crate::harness::destination;
use crate::harness::elastic::creating;
use crate::live;

use std::time::Duration;

use serde_json::json;
use smeltr::io::elastic::{self, Elastic};
use smeltr::io::http::{HttpDestination, HttpDestinationBuilder, HttpTransport};
use smeltr::io::{Destination, IoError, OutgoingRecord, OwnedRecord, Rejection};

/// Hands `rows` over as one batch and waits for its outcome.
fn deliver(d: &mut dyn Destination, rows: &[OutgoingRecord<'_>]) -> Result<Vec<Rejection>, IoError> {
    destination::deliver(d, rows.iter().map(OwnedRecord::from).collect())
}
use smeltr::io::settings::{BulkAction, RecordOf};

fn unique(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

fn dest(url: &str, index: &str, action: BulkAction) -> HttpDestination<Elastic, HttpTransport> {
    // No identity: this Elastic cluster is plain http, and what a transport presents is nothing.
    let config = smeltr::io::http::agent_config(None, &Default::default()).expect("an agent with no identity");
    HttpDestinationBuilder::new(Elastic::new(index).with_action(action))
        .with_stall_after(Duration::from_secs(30))
        .with_senders(vec![elastic::transport(url, None, &config)], 1)
}

/// Make everything indexed so far searchable. Elasticsearch refreshes on
/// its own schedule, so reading back without this races the refresh
/// rather than testing delivery.
fn refresh(url: &str, index: &str) {
    let _ = ureq::post(format!("{url}/{index}/_refresh"))
        .send_empty()
        .map(|mut r| r.body_mut().read_to_string());
}

/// How many documents `index` holds.
fn count(url: &str, index: &str) -> u64 {
    refresh(url, index);
    let body: serde_json::Value = ureq::get(format!("{url}/{index}/_count"))
        .call()
        .expect("counting documents")
        .body_mut()
        .read_json()
        .expect("a count response");
    body["count"].as_u64().unwrap_or_default()
}

/// The `_source` of one document by id.
fn source(url: &str, index: &str, id: &str) -> serde_json::Value {
    refresh(url, index);
    let body: serde_json::Value = ureq::get(format!("{url}/{index}/_doc/{id}"))
        .call()
        .expect("fetching a document")
        .body_mut()
        .read_json()
        .expect("a get response");
    body["_source"].clone()
}

/// The bulk body reaches a real cluster and the documents are really
/// there afterward. A canned response cannot fail this: it agrees with
/// whatever we sent.
#[test]
fn documents_sent_to_a_real_cluster_are_really_indexed() {
    let Some(url) = live::elastic("documents_sent_to_a_real_cluster_are_really_indexed") else {
        return;
    };
    let index = unique("smeltr-live");
    let mut d = dest(&url, &index, BulkAction::Create);

    let bodies: Vec<String> = (0..3).map(|i| format!(r#"{{"n":{i},"kind":"live"}}"#)).collect();
    let rows: Vec<OutgoingRecord<'_>> = bodies.iter().map(|b| OutgoingRecord::new(b.as_bytes())).collect();
    deliver(&mut d, &rows).expect("a real cluster accepts the bulk body");

    assert_eq!(count(&url, &index), 3, "every document landed");
}

/// Under `create` a re-send of the same identity is refused by the
/// cluster and the first copy is kept. This is the guarantee that
/// makes an at-least-once redelivery survivable, and it depends entirely
/// on Elasticsearch's own behavior rather than on ours.
#[test]
fn create_keeps_the_first_copy_when_a_batch_is_redelivered() {
    let Some(url) = live::elastic("create_keeps_the_first_copy_when_a_batch_is_redelivered") else {
        return;
    };
    let index = unique("smeltr-create");
    let id = "stable-identity";

    let mut d = dest(&url, &index, BulkAction::Create);
    deliver(
        &mut d,
        &[OutgoingRecord::new(br#"{"attempt":"first"}"#).with_doc_id(Some(id))],
    )
    .unwrap();

    // The same batch again, exactly as a redelivery after a crash between
    // flush and commit would send it.
    let mut again = dest(&url, &index, BulkAction::Create);
    deliver(
        &mut again,
        &[OutgoingRecord::new(br#"{"attempt":"second"}"#).with_doc_id(Some(id))],
    )
    .expect("a version conflict counts as delivered under create");

    assert_eq!(count(&url, &index), 1, "one document, not two");
    assert_eq!(
        source(&url, &index, id)["attempt"],
        serde_json::json!("first"),
        "the first copy is the one kept"
    );
}

/// Under `index` the same identity replaces what was there. The opposite
/// of the above.
#[test]
fn index_replaces_the_document_with_the_same_identity() {
    let Some(url) = live::elastic("index_replaces_the_document_with_the_same_identity") else {
        return;
    };
    let index = unique("smeltr-index");
    let id = "stable-identity";

    for attempt in ["first", "second"] {
        let mut d = dest(&url, &index, BulkAction::Index);
        let body = format!(r#"{{"attempt":"{attempt}"}}"#);
        deliver(&mut d, &[OutgoingRecord::new(body.as_bytes()).with_doc_id(Some(id))]).unwrap();
    }

    assert_eq!(count(&url, &index), 1, "still one document");
    assert_eq!(
        source(&url, &index, id)["attempt"],
        serde_json::json!("second"),
        "the later copy wins"
    );
}

/// A row's `__destination.index` names the index for this destination, and the
/// cluster really routes it there rather than to the configured default.
#[test]
fn an_index_override_routes_to_a_different_real_index() {
    let Some(url) = live::elastic("an_index_override_routes_to_a_different_real_index") else {
        return;
    };
    let default_index = unique("smeltr-default");
    let other_index = unique("smeltr-override");

    let mut d = dest(&url, &default_index, BulkAction::Create);
    deliver(
        &mut d,
        &[
            OutgoingRecord::new(br#"{"where":"default"}"#),
            OutgoingRecord::new(br#"{"where":"override"}"#).with_placement(Some(&other_index)),
        ],
    )
    .unwrap();

    assert_eq!(count(&url, &default_index), 1);
    assert_eq!(count(&url, &other_index), 1);
}

/// The one that matters most, and the one a canned response can only
/// assume: a document a real cluster refuses on its own terms.
///
/// The index is created with a strict mapping, so a document carrying an
/// undeclared field is refused with a real `strict_dynamic_mapping_
/// exception`. That has to classify as a *rejection* --- retrying it is a
/// wedged partition, since the cluster will refuse it identically every
/// time --- and the rest of the batch has to land regardless.
#[test]
fn a_document_a_real_cluster_refuses_is_a_rejection_and_the_batch_survives() {
    let name = "a_document_a_real_cluster_refuses_is_a_rejection_and_the_batch_survives";
    let Some(url) = live::elastic(name) else {
        return;
    };
    let index = unique("smeltr-strict");

    ureq::put(format!("{url}/{index}"))
        .send_json(serde_json::json!({
            "mappings": { "dynamic": "strict", "properties": { "known": { "type": "keyword" } } }
        }))
        .expect("creating a strictly-mapped index")
        .body_mut()
        .read_to_string()
        .ok();

    let mut d = dest(&url, &index, BulkAction::Create);
    // Not an error: one refused document must not fail the hand-over, or
    // the whole batch stays uncommitted behind a document that will never
    // be accepted.
    let rejections = deliver(
        &mut d,
        &[
            OutgoingRecord::new(br#"{"known":"fine"}"#),
            OutgoingRecord::new(br#"{"unmapped":"refused"}"#),
            OutgoingRecord::new(br#"{"known":"also-fine"}"#),
        ],
    )
    .expect("a refused document is not a delivery failure");

    assert_eq!(rejections.len(), 1, "exactly one refusal: {rejections:?}");
    assert_eq!(rejections[0].doc, 1, "attributed to the row that caused it");
    assert!(
        rejections[0].reason.contains("strict_dynamic_mapping_exception") || rejections[0].reason.contains("mapping"),
        "the cluster's own reason is carried through: {}",
        rejections[0].reason
    );

    assert_eq!(count(&url, &index), 2, "the two good documents landed anyway");
}

/// Documents hitting a range query on `field`, from `from` to `to` inclusive, its bounds read in the field's own
/// format.
fn in_range(url: &str, index: &str, field: &str, from: &str, to: &str) -> u64 {
    refresh(url, index);
    let body: serde_json::Value = ureq::post(format!("{url}/{index}/_count"))
        .send_json(serde_json::json!({ "query": { "range": { field: { "gte": from, "lte": to } } } }))
        .expect("counting a range")
        .body_mut()
        .read_json()
        .expect("a count response");
    body["count"].as_u64().unwrap_or_default()
}

/// assume: Elasticsearch reads a number in a `date` field as epoch milliseconds, `epoch_second` as seconds, and a
/// string in the format its mapping names.
///
/// A schema offers an integer's date in milliseconds or seconds, and keeps a date's own format, and the GUI says
/// so; this is the cluster agreeing. An integer of seconds mapped as milliseconds lands in January 1970 without a
/// word, which is why the unit is part of the choice.
#[test]
fn an_integer_or_a_string_mapped_as_a_date_reads_as_its_mapping_says() {
    use smeltr::core::column::DataType;
    use smeltr::io::elastic_mapping::{Mapped, mapping};
    let name = "an_integer_or_a_string_mapped_as_a_date_reads_as_its_mapping_says";
    let Some(url) = live::elastic(name) else {
        return;
    };
    let index = unique("smeltr-dates");
    let record = DataType::Struct(
        ["millis", "seconds", "seconds_as_millis"]
            .map(|f| (f.to_string(), DataType::I64))
            .into_iter()
            .chain([("text".to_string(), DataType::Str)])
            .collect(),
        false,
    );
    let date = |format: Option<&str>| {
        let mut m = serde_json::Map::new();
        m.insert("type".into(), "date".into());
        if let Some(f) = format {
            m.insert("format".into(), f.into());
        }
        m
    };
    let (millis, seconds, text) = (
        date(None),
        date(Some("epoch_second||strict_date_optional_time")),
        date(Some("yyyy-MM-dd HH:mm:ss")),
    );
    let mapped: Mapped = [
        (vec!["millis".to_string()], &millis),
        (vec!["seconds".to_string()], &seconds),
        (vec!["seconds_as_millis".to_string()], &millis),
        (vec!["text".to_string()], &text),
    ]
    .into_iter()
    .collect();
    ureq::put(format!("{url}/{index}"))
        .send_json(mapping(&record, &mapped))
        .expect("creating the index with the schema's mapping")
        .body_mut()
        .read_to_string()
        .ok();

    let mut d = dest(&url, &index, BulkAction::Create);
    let rejections = deliver(
        &mut d,
        &[OutgoingRecord::new(
            br#"{"millis":1730311573000,"seconds":1730311573,"seconds_as_millis":1730311573,"text":"2024-10-30 18:06:13"}"#,
        )],
    )
    .expect("delivered");
    assert!(rejections.is_empty(), "{rejections:?}");

    // Seconds take an ISO bound too, as a query writes one; the text, in its own format.
    let at = "2024-10-30T18:06:13Z";
    for field in ["millis", "seconds"] {
        assert_eq!(in_range(&url, &index, field, at, at), 1, "`{field}` reads as {at}");
    }
    let at = "2024-10-30 18:06:13";
    assert_eq!(in_range(&url, &index, "text", at, at), 1, "`text` reads as {at}");
    // Seconds read as milliseconds: the 21st of January 1970.
    assert_eq!(
        in_range(
            &url,
            &index,
            "seconds_as_millis",
            "1970-01-21T00:00:00Z",
            "1970-01-21T23:59:59Z"
        ),
        1
    );
}

/// How many bulk requests each node has taken, by the address it publishes.
fn bulks_by_node(url: &str) -> std::collections::BTreeMap<String, u64> {
    let body: serde_json::Value = ureq::get(format!("{url}/_nodes/stats/http"))
        .call()
        .expect("reading the nodes' stats")
        .body_mut()
        .read_json()
        .expect("a stats response");
    let addresses: serde_json::Value = ureq::get(format!("{url}/_nodes/http"))
        .call()
        .expect("reading the nodes")
        .body_mut()
        .read_json()
        .expect("a nodes response");
    (body["nodes"].as_object().into_iter().flatten())
        .map(|(id, node)| {
            let published = addresses["nodes"][id]["http"]["publish_address"]
                .as_str()
                .unwrap_or_default();
            let port = published.rsplit_once(':').map(|(_, p)| p).unwrap_or_default();
            let taken = node["http"]["routes"]["/_bulk"]["requests"]["count"]
                .as_u64()
                .unwrap_or_default();
            (format!("http://localhost:{port}"), taken)
        })
        .collect()
}

/// A destination that sniffs learns the real cluster's two nodes from `_nodes/http`, spreads its bulk requests
/// across them, and keeps to its own zone's node when it names a zone. `tests/live/compose.live.yaml` puts its two nodes in
/// zones `z1` and `z2`, at ports 9200 and 9201.
#[test]
fn sniffing_spreads_requests_across_a_real_clusters_nodes() {
    use smeltr::io::elastic_nodes::{Nodes, Sniffing};
    use smeltr::io::http::{Protocol, Transport};
    use smeltr::io::settings::Sniff;

    let Some(url) = live::elastic("sniffing_spreads_requests_across_a_real_clusters_nodes") else {
        return;
    };
    let url = url.trim_end_matches('/').to_string();
    let index = unique("smeltr-live-sniff");
    let (first, second) = ("http://localhost:9200".to_string(), "http://localhost:9201".to_string());
    let send = |zone: Option<&str>, requests: usize| {
        let config = smeltr::io::http::agent_config(None, &Default::default()).expect("an agent with no identity");
        let sniff = Sniff {
            zone_attribute: Sniff::DEFAULT_ZONE_ATTRIBUTE.to_string(),
            zone: zone.map(str::to_string),
        };
        let nodes = Nodes::new(&url, &sniff, None, &config, "es".to_string());
        let mut transport = Sniffing::new(nodes.clone(), elastic::transport(&url, None, &config));
        let before = bulks_by_node(&url);
        let body = format!("{{\"index\":{{\"_index\":\"{index}\"}}}}\n{{\"n\":1}}\n");
        for _ in 0..requests {
            let sent = transport.post(Elastic::new(&index).path(), body.as_bytes(), Duration::from_secs(30));
            assert_eq!(sent.map(|r| r.status).map_err(|e| e.to_string()), Ok(200));
        }
        let known: Vec<(String, bool)> = nodes.known().into_iter().map(|n| (n.url, n.in_zone)).collect();
        let after = bulks_by_node(&url);
        let taken = |node: &String| {
            after.get(node).copied().unwrap_or_default() - before.get(node).copied().unwrap_or_default()
        };
        (known, taken(&first), taken(&second))
    };

    // No zone: both nodes, in turn. Other tests send to 9200 too, so only 9201's count is exact.
    let (known, at_first, at_second) = send(None, 6);
    assert_eq!(known, vec![(first.clone(), false), (second.clone(), false)]);
    assert!(at_first >= 3, "9200 took {at_first}");
    assert_eq!(at_second, 3);

    // A worker in z1 sends only to the node in z1.
    let (known, at_first, at_second) = send(Some("z1"), 4);
    assert_eq!(known, vec![(first.clone(), true), (second.clone(), false)]);
    assert!(at_first >= 4, "9200 took {at_first}");
    assert_eq!(at_second, 0);

    assert_eq!(count(&url, &index), 10, "every document landed");
}

/// The answer to `method` of `path`, whatever its status.
fn ask(url: &str, method: &str, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
    let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).build().into();
    let at = format!("{url}/{path}");
    let mut answer = match method {
        "GET" => agent.get(at).call(),
        "DELETE" => agent.delete(at).call(),
        "POST" => agent.post(at).send_json(body),
        "PUT" => agent.put(at).send_json(body),
        _ => unreachable!("{method}"),
    }
    .expect("the cluster answers");
    (answer.status().as_u16(), answer.body_mut().read_json().expect("JSON"))
}

/// A row a pipeline made on `day`, for the default index.
fn row(day: u32, fields: &str) -> OwnedRecord {
    OwnedRecord {
        value: format!(r#"{{"@timestamp":"2026-01-{day:02}T00:00:00Z",{fields}}}"#).into_bytes(),
        record_of: Some(RecordOf::Route(0)),
        ..OwnedRecord::default()
    }
}

/// The mapping of each backing index of `stream`, in order.
fn backing(url: &str, stream: &str) -> Vec<serde_json::Value> {
    let (_, streams) = ask(url, "GET", &format!("_data_stream/{stream}"), json!(null));
    let (_, mappings) = ask(url, "GET", &format!("{stream}/_mapping"), json!(null));
    (streams["data_streams"][0]["indices"]
        .as_array()
        .expect("a data stream")
        .iter())
    .map(|index| mappings[index["index_name"].as_str().unwrap()]["mappings"]["properties"].clone())
    .collect()
}

/// A destination creates its data stream with what an admin's component template sets, and a later deployment's fields
/// reach the index being written and, past a rollover, the next. The admin's change of the index template stays.
#[test]
fn a_real_cluster_creates_the_data_stream_and_a_later_deployment_adds_fields() {
    let Some(url) = live::elastic("a_real_cluster_creates_the_data_stream_and_a_later_deployment_adds_fields") else {
        return;
    };
    let (name, admins) = (unique("smeltr-live-stream"), unique("smeltr-live-admins"));
    let settings = json!({"template": {
        "settings": {"index.refresh_interval": "7s"},
        "mappings": {"properties": {"note": {"type": "text"}}},
    }});
    assert_eq!(
        ask(&url, "PUT", &format!("_component_template/{admins}"), settings).0,
        200
    );

    let first = json!({
        "@timestamp": {"type": "date"},
        "note": {"type": "keyword"},
        "status": {"type": "long"},
    });
    let mut d = creating(&url, &name, &[&admins], &[(RecordOf::Route(0), first)]);
    let refused = destination::deliver(d.as_mut(), vec![row(1, r#""note":"a","status":200"#)]).unwrap();
    assert!(refused.is_empty(), "{refused:?}");
    assert_eq!(count(&url, &name), 1);
    let (_, set) = ask(
        &url,
        "GET",
        &format!("{name}/_settings/index.refresh_interval"),
        json!(null),
    );
    assert!(set.to_string().contains("7s"), "{set}");
    let types = |properties: &serde_json::Value| {
        ["note", "status", "host"].map(|field| properties[field]["type"].as_str().map(str::to_string))
    };
    let text = |s: &str| Some(s.to_string());
    assert_eq!(
        types(&backing(&url, &name)[0]),
        [text("text"), text("long"), None],
        "the admin's type wins"
    );

    let template = format!("_index_template/smeltr-{name}");
    let (_, made) = ask(&url, "GET", &template, json!(null));
    let mut theirs = made["index_templates"][0]["index_template"].clone();
    theirs["_meta"] = json!({"changed": "by the admin"});
    assert_eq!(ask(&url, "PUT", &template, theirs).0, 200);
    let component = format!("_component_template/smeltr-{name}");
    let (_, made) = ask(&url, "GET", &component, json!(null));
    let mut theirs = made["component_templates"][0]["component_template"].clone();
    theirs["template"]["settings"] = json!({"index": {"max_result_window": "77"}});
    assert_eq!(ask(&url, "PUT", &component, theirs).0, 200);

    let next = json!({
        "@timestamp": {"type": "date"},
        "status": {"type": "keyword"},
        "host": {"type": "keyword"},
    });
    let mut d = creating(&url, &name, &[&admins], &[(RecordOf::Route(0), next)]);
    let rows = vec![
        row(2, r#""host":"a","status":"404""#),
        row(3, r#""status":"not found""#),
    ];
    let refused = destination::deliver(d.as_mut(), rows).unwrap();
    assert_eq!(
        refused.iter().map(|r| r.doc).collect::<Vec<_>>(),
        [1],
        "only what the held type cannot take: {refused:?}"
    );
    assert_eq!(ask(&url, "POST", &format!("{name}/_rollover"), json!({})).0, 200);
    let mappings = backing(&url, &name);
    assert_eq!(mappings.len(), 2);
    for properties in &mappings {
        assert_eq!(types(properties), [text("text"), text("long"), text("keyword")]);
    }
    let (_, kept) = ask(&url, "GET", &template, json!(null));
    assert_eq!(
        kept["index_templates"][0]["index_template"]["_meta"]["changed"],
        "by the admin"
    );
    let (_, kept) = ask(&url, "GET", &component, json!(null));
    assert_eq!(
        kept["component_templates"][0]["component_template"]["template"]["settings"]["index"]["max_result_window"],
        "77",
        "what the admin set in smeltr's component template stays when fields are added"
    );

    for path in [
        format!("_data_stream/{name}"),
        template,
        component,
        format!("_component_template/{admins}"),
    ] {
        assert_eq!(ask(&url, "DELETE", &path, json!(null)).0, 200, "{path}");
    }
}

/// An index and an alias that were there first take their records, and get no template.
#[test]
fn a_real_clusters_index_and_alias_are_left_alone() {
    let Some(url) = live::elastic("a_real_clusters_index_and_alias_are_left_alone") else {
        return;
    };
    let index = unique("smeltr-live-plain");
    let alias = format!("Alias-{index}");
    let body = json!({"aliases": {&alias: {}}});
    assert_eq!(ask(&url, "PUT", &index, body).0, 200);
    let types = json!({"@timestamp": {"type": "date"}});
    for name in [&index, &alias] {
        let mut d = creating(&url, name, &[], &[(RecordOf::Route(0), types.clone())]);
        let refused = destination::deliver(d.as_mut(), vec![row(1, r#""a":1"#)]).unwrap();
        assert!(refused.is_empty(), "{name}: {refused:?}");
        let template = format!("_index_template/smeltr-{name}");
        assert_eq!(ask(&url, "GET", &template, json!(null)).0, 404);
    }
    assert_eq!(count(&url, &index), 2);
    assert_eq!(ask(&url, "DELETE", &index, json!(null)).0, 200);
}

/// Elasticsearch takes an outranked template without a word, so the destination asks which template applies.
#[test]
fn a_name_a_real_clusters_other_template_takes_is_refused_by_that_templates_name() {
    let Some(url) = live::elastic("a_name_a_real_clusters_other_template_takes_is_refused_by_that_templates_name")
    else {
        return;
    };
    let name = unique("smeltr-live-taken");
    for (priority, says) in [(5000, "priority 5000"), (1000, "different priority")] {
        let theirs = json!({"index_patterns": [format!("{name}*")], "priority": priority, "data_stream": {}});
        assert_eq!(ask(&url, "PUT", &format!("_index_template/{name}"), theirs).0, 200);
        let mut d = creating(
            &url,
            &name,
            &[],
            &[(RecordOf::Route(0), json!({"@timestamp": {"type": "date"}}))],
        );
        let refused = destination::deliver(d.as_mut(), vec![row(1, r#""a":1"#)]).unwrap();
        assert!(
            refused.len() == 1 && refused[0].reason.contains(&name) && refused[0].reason.contains(says),
            "{refused:?}"
        );
        assert_eq!(ask(&url, "GET", &format!("_data_stream/{name}"), json!(null)).0, 404);
        assert_eq!(
            ask(&url, "GET", &format!("_index_template/smeltr-{name}"), json!(null)).0,
            404
        );
    }
    ask(&url, "DELETE", &format!("_index_template/{name}"), json!(null));
    ask(
        &url,
        "DELETE",
        &format!("_component_template/smeltr-{name}"),
        json!(null),
    );
}
