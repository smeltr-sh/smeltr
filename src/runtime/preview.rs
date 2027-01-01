use std::sync::Arc;

use crate::core::bits;
use crate::core::buffer::{self, BufferPool, MemoryBudget};
use crate::core::ctx::Ctx;
use crate::core::error::{ErrorSink, ExceptionKind};
use crate::core::id::DestId;
use crate::core::time::DateTime;
use crate::expr::eval::truthy_rows;
use crate::io::SourceRecord;
use crate::metrics::MetricsHandle;
use crate::plan::config::{Answer, Payload};
use crate::plan::fields::{ColumnList, Placement};
use crate::topology::{CompiledTopology, route_masks};

use super::encode::{Cause, Egress, Ingest, run_and_encode};

// -- route preview ------------------------------------------------------
//
// The leader answers "where would these records go" by running the same three steps a transform thread runs --
// seed the batch, mask the routes, run and encode each matched route -- and stopping where it would dispatch.
// `EncodedRecord` already carries the payload, the destinations the delivery rules chose and the identity each
// would file it under, so nothing stands in for a destination: there is no preview destination to keep in step
// with a real one, and none of this can reach a broker.

/// One document a route produced, and where it would go.
pub struct PreviewedDocument {
    /// The document as it would leave, the pipeline's exception tag included.
    pub document: String,
    /// Every destination this route's `deliver` rules chose. Empty is a row every rule declined.
    pub destinations: Vec<DestId>,
    /// Every `__destination` value that steers this row, by its name under `__destination`. The identity is the one
    /// a destination asking for one would file it under.
    pub destination: std::collections::BTreeMap<&'static str, String>,
}

/// One route a record went through, and everything that came out of it.
pub struct PreviewedRoute {
    /// Index into `CompiledTopology::routes`.
    pub(crate) route: usize,
    /// What this route made of the record. More than one document when the pipeline unrolls an array; none when it
    /// or its answer dropped the record, or its answer blocks.
    pub documents: Vec<PreviewedDocument>,
    /// Each exception this route's pipeline raised on the record, as its kind's label and its message, deduplicated.
    /// One on a row the pipeline then filtered stays listed, though nothing answered it.
    pub exceptions: Vec<(&'static str, String)>,
    /// The record's answer on this route: its rows' answers joined, with the route's `Unmatched` answer for a row no
    /// delivery rule took. `Ignore` when nothing answered it.
    pub answer: Answer,
}

/// One record's whole trip.
pub struct PreviewedRow {
    pub(crate) row: usize,
    /// Every route whose condition selected this record, in topology order.
    pub matched: Vec<usize>,
    /// What each matched route made of it. Empty when another record of the sample blocks: a block sends nothing
    /// from any route, for any record polled with it. The record that blocks keeps only the route that blocked.
    pub through: Vec<PreviewedRoute>,
    /// Why this record stopped short, where it did: it asked for more memory than a preview may hold, it blocks its
    /// source, or another record of the sample does. `through` carries whatever completed before a memory refusal.
    pub refused: Option<String>,
}

/// The ceiling on columnar memory one previewed record may hold, unless `SMELTR_PREVIEW_BUDGET_BYTES` says
/// otherwise.
///
/// A preview runs in the leader, which is also what serves the GUI, the config API and every worker's heartbeat.
/// `Op::Unroll` gathers `_raw` into each row it produces, so a record holding a large array asks for orders of
/// magnitude more than it weighs; unbudgeted, that allocation ends the process the fleet reports to.
pub(crate) const PREVIEW_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// The one ceiling every preview in this process shares. What is protected is the leader's memory, which is one
/// number however many people are previewing.
pub fn preview_memory_budget() -> MemoryBudget {
    static BUDGET: std::sync::OnceLock<MemoryBudget> = std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| MemoryBudget::new(crate::startup_config::preview_budget_bytes()))
        .clone()
}

/// [`preview_routes_at`], with `now()` read from the clock rather than pinned, and each record's text its bytes read
/// as UTF-8.
pub fn preview_routes(
    topology: &CompiledTopology,
    source: &crate::io::settings::SourceConfig,
    records: &[SourceRecord],
    budget: MemoryBudget,
) -> Vec<PreviewedRow> {
    let meta = topology.meta_for(source.id);
    let texts: Vec<String> = records
        .iter()
        .map(|r| String::from_utf8_lossy(meta.read_bytes(r).unwrap_or_default()).into_owned())
        .collect();
    let sample = Sample {
        source,
        records,
        texts: &texts,
    };
    preview_routes_at(topology, &sample, budget, DateTime::now())
}

/// Records as if they had arrived through `source`, and each one's `_raw`, one per record, as a sample holds it
/// (`config_file::sample`): a paste arrives as text and a capture decodes with its source's encoding, so a preview
/// decodes nothing and no row can pick up a decode exception the real ingest would not have given it. A record's
/// bytes are its payload as read.
pub(crate) struct Sample<'a> {
    pub(crate) source: &'a crate::io::settings::SourceConfig,
    pub(crate) records: &'a [SourceRecord],
    pub(crate) texts: &'a [String],
}

/// Route `sample`'s records as if they had arrived through its source, and say where each would go.
///
/// **One record at a time.** A pipeline does not preserve row identity -- `Op::Unroll` replaces the batch with one
/// row per array element -- so a batch's output rows cannot be attributed back to the records that produced them.
/// Running each record alone makes that attribution true by construction rather than by an assumption the compiler
/// is free to break. Routing is unaffected: eligibility is per row, so a record's masks do not depend on what it
/// shares a batch with.
///
/// `now` is read once for the whole call and given to every record and every route, as a live worker gives each
/// record one: `now()` and a reference-less `parseTime` put the clock into the output, so a run can be
/// repeated to the same answer only against the instant it was given, and a condition on time cannot answer
/// differently part way down a sample.
///
/// Each record is budgeted ([`preview_memory_budget`]) and gets a pool of its own, so one record asking for more
/// than a preview may hold is reported on that record and the rest of the sample still previews. A live batch
/// splits on a refusal and retries; a preview cannot, because halving a record's output would answer a question
/// nobody asked.
pub(crate) fn preview_routes_at(
    topology: &CompiledTopology,
    sample: &Sample,
    budget: MemoryBudget,
    now: DateTime,
) -> Vec<PreviewedRow> {
    let Sample { source, records, texts } = *sample;
    let (source_name, source) = (source.name.as_str(), source.id);
    let meta = topology.meta_for(source);

    // Counters this run produces are thrown away with it: a preview is not traffic, and adding it to the process
    // registry would put it in the leader's own metrics and in anything reading them.
    let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "preview");

    // The first record that blocks its source, and why. A live block holds the whole poll, so once the sample is
    // run every other record is shown held with it: the preview cannot know which records a poll would put together,
    // and showing the others delivered would promise deliveries a block may stop.
    let mut blocker: Option<usize> = None;
    let mut rows: Vec<PreviewedRow> = (0..records.len())
        .map(|row| {
            let slice = &records[row..row + 1];
            let mut entry = PreviewedRow {
                row,
                matched: Vec::new(),
                through: Vec::new(),
                refused: None,
            };

            // Per record, as a live attempt does per attempt: a refusal unwinds past every buffer it was holding,
            // and the pool it allocated from is discarded with it.
            let mut pool = BufferPool::with_budget(budget.clone());
            let mut errors = ErrorSink::new();

            let masks = buffer::catch_over_budget(|| {
                let mut decoded = meta.decode(slice, Some(&texts[row..row + 1]), None, Some(source_name), &mut pool);
                let masks = {
                    let mut ctx = Ctx::at(&mut pool, &mut errors, now);
                    route_masks(&topology.routes, source, &mut decoded.batch, &mut ctx)
                };
                (decoded, masks)
            });
            let (decoded, masks) = match masks {
                Ok(routed) => routed,
                Err(over) => {
                    entry.refused = Some(over.to_string());
                    return entry;
                }
            };

            // Every mask reaches `reclaim`, the ones a refusal leaves behind included: `Column`'s `Drop` asserts
            // against a column dropped still holding buffers.
            let mut masks = masks.into_iter();
            while let Some((route_idx, mask)) = masks.next() {
                // Read the mask before it is handed on: it is what says a route *matched*, which a route whose
                // pipeline then dropped the record would otherwise have no way to report.
                let matched = bits::any_set(&truthy_rows(&mask, decoded.rows()), decoded.rows());
                if matched {
                    entry.matched.push(route_idx);
                }

                let route = &topology.routes[route_idx];
                let Some(plan) = topology.plan_for(source, route.pipeline).filter(|_| matched) else {
                    mask.reclaim(&mut pool);
                    continue;
                };
                let docs = buffer::catch_over_budget(|| {
                    run_and_encode(
                        plan,
                        Ingest {
                            meta: &meta,
                            decoded: &decoded,
                            now,
                            tally: None,
                            senders: None,
                        },
                        mask,
                        &mut pool,
                        &mut errors,
                        &metrics,
                        Egress {
                            route,
                            id_fields: &topology.id_fields,
                            dlq_of: &topology.dlq_of,
                            columns: None,
                            taps: &[],
                        },
                    )
                });
                let docs = match docs {
                    Ok(docs) => docs,
                    Err(over) => {
                        entry.refused = Some(over.to_string());
                        for (_, unrun) in masks {
                            unrun.reclaim(&mut pool);
                        }
                        decoded.batch.reclaim(&mut pool);
                        return entry;
                    }
                };
                let slot_names = plan.slot_names();
                let mut exceptions: Vec<(&'static str, String)> = Vec::new();
                for a in &errors.entries()[docs.raised.clone()] {
                    let exception = (a.kind.label(), a.message(&slot_names));
                    if !exceptions.contains(&exception) {
                        exceptions.push(exception);
                    }
                }
                let mut answer = Answer::Ignore;
                for a in &docs.answers {
                    answer.join(a);
                }
                // A row no rule took was answered too, as its route answers `Unmatched`.
                let declined = docs.no_rule > 0
                    || docs
                        .blocking
                        .as_ref()
                        .is_some_and(|b| matches!(b.cause, Cause::Declined { .. }));
                if declined {
                    answer.join(
                        topology.routes[route_idx]
                            .on_exception
                            .answer(&ExceptionKind::Unmatched),
                    );
                }
                if let Some(blocked) = &docs.blocking {
                    // A block stops the whole batch, so no route's documents leave: not this one's, nor an earlier
                    // one's.
                    blocker.get_or_insert(row);
                    entry.through = vec![PreviewedRoute {
                        route: route_idx,
                        documents: Vec::new(),
                        exceptions,
                        answer,
                    }];
                    entry.refused = Some(match &blocked.cause {
                        Cause::Marked { pipeline, first } => format!(
                            "pipeline {pipeline} marked it with a kind its route's exceptions block. The first {first}"
                        ),
                        Cause::Declined { .. } => {
                            "no condition of its route took it, and Unmatched is answered with block".to_string()
                        }
                    });
                    for (_, unrun) in masks {
                        unrun.reclaim(&mut pool);
                    }
                    decoded.batch.reclaim(&mut pool);
                    return entry;
                }
                let sets = docs.sets;
                entry.through.push(PreviewedRoute {
                    route: route_idx,
                    exceptions,
                    answer,
                    documents: docs
                        .rows
                        .into_iter()
                        .map(|mut doc| PreviewedDocument {
                            // With no destination's columns to write, every row is read as its JSON.
                            document: (doc.form(&Payload::Record))
                                .and_then(|form| form.as_ref().ok())
                                .map(|form| String::from_utf8_lossy(form).into_owned())
                                .unwrap_or_default(),
                            destinations: sets[doc.set as usize].clone(),
                            destination: Placement::ALL
                                .map(Placement::name)
                                .into_iter()
                                .zip(doc.placements)
                                .chain([("id", doc.doc_id_by_dest.into_iter().find_map(|(_, v)| v).or(doc.doc_id))])
                                .chain([("tableDescription", doc.table_description)])
                                .chain(ColumnList::ALL.map(|list| {
                                    let names = doc.listed.as_ref().and_then(|listed| match list {
                                        ColumnList::BloomFilters => Some(&listed.bloom_filters),
                                        ColumnList::SortOrder => listed.sort_order.as_ref(),
                                    });
                                    (
                                        list.name(),
                                        names.filter(|names| !names.is_empty()).map(|names| names.join(", ")),
                                    )
                                }))
                                .filter_map(|(name, value)| Some((name, value?)))
                                .collect(),
                        })
                        .collect(),
                });
            }
            let unmatched = topology.on_exception.answer(&ExceptionKind::Unmatched);
            if entry.matched.is_empty() && entry.refused.is_none() && *unmatched == Answer::Block {
                blocker.get_or_insert(row);
                entry.refused = Some("no route matched it, and Unmatched is answered with block".into());
            }
            decoded.batch.reclaim(&mut pool);
            entry
        })
        .collect();
    if let Some(b) = blocker {
        for entry in rows.iter_mut().filter(|e| e.row != b) {
            entry.through.clear();
            entry.refused.get_or_insert_with(|| {
                format!("held: record {b} blocks the source, and a block holds every record polled with it")
            });
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::core::column::DataType;

    use crate::core::id::DestId;
    use crate::core::time::DateTime;

    use crate::io::SourceRecord;

    use crate::io::forms::Forms;
    use crate::plan::config::{Answer, Payload};

    use crate::plan::fields::{Signal, SourceMeta};

    use crate::config_file;
    use crate::runtime::encode::Arrived;

    use crate::heartbeat::pasted_from;

    /// `now()` puts the clock into a pipeline's output, so two runs agree only if both are given the same instant.
    /// `preview_routes_at` takes it as an argument rather than reading the clock, so pinning it makes a run
    /// repeatable.
    #[test]
    fn preview_routes_at_pinned_to_one_instant_repeats_the_same_answer() {
        let json = r#"{
          "version": 1,
          "sources": [
            { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
          ],
          "destinations": [
            { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
          ],
          "pipelines": [
            { "id": "stamp", "name": "stamp", "steps": [
              { "id": "ts", "type": "eval", "assignments": [ { "target": "seenAt", "expr": "now()" } ] }
            ] }
          ],
          "routes": [
            { "id": "all", "source": "orders", "condition": null, "pipeline": "stamp",
              "deliver": [ { "to": ["es-prod"] } ] }
          ]
        }"#;
        let system = config_file::load_str(json).unwrap_or_else(|e| panic!("load: {e}"));
        let compiled = system.compile_topology().unwrap_or_else(|e| panic!("compile: {e:?}"));
        let records = [SourceRecord::of_topic(b"{}", "orders", 0, 0)];

        let texts = ["{}".to_string()];
        let sample = Sample {
            source: &system.topology.sources[0],
            records: &records,
            texts: &texts,
        };

        let pinned = DateTime::from_micros(1_700_000_000_000_000);
        let run = || preview_routes_at(&compiled, &sample, preview_memory_budget(), pinned);
        let doc = |rows: Vec<PreviewedRow>| -> String {
            let row = rows.into_iter().next().expect("one record in, one row out");
            let route = row.through.into_iter().next().expect("the route kept the record");
            route
                .documents
                .into_iter()
                .next()
                .expect("one document, no unroll")
                .document
        };
        let first = doc(run());
        let second = doc(run());

        assert!(first.contains("seenAt"), "{first}");
        assert_eq!(first, second, "one instant, given twice, produces the same document");
    }

    /// A block stops the whole batch, so a preview whose later route blocks lists no route's documents, the earlier
    /// route's included, and says why.
    #[test]
    fn a_preview_that_blocks_lists_no_documents() {
        let json = r#"{
          "version": 1,
          "sources": [
            { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
          ],
          "destinations": [
            { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
          ],
          "pipelines": [
            { "id": "pass", "name": "pass", "steps": [] },
            { "id": "ratio", "name": "ratio", "steps": [
              { "id": "parse", "type": "parser", "input": "_raw", "kind": { "type": "json" },
                "declared": [ { "name": "status", "type": "i64" } ] },
              { "id": "div", "type": "eval", "assignments": [ { "target": "ratio", "expr": "100 / status" } ] }
            ] }
          ],
          "routes": [
            { "id": "first", "source": "orders", "condition": null, "pipeline": "pass",
              "deliver": [ { "to": ["es-prod"] } ] },
            { "id": "second", "source": "orders", "condition": null, "pipeline": "ratio",
              "deliver": [ { "to": ["es-prod"] } ], "exceptions": { "categories": { "math": "block" } } }
          ]
        }"#;
        let system = config_file::load_str(json).unwrap_or_else(|e| panic!("load: {e}"));
        let compiled = system.compile_topology().unwrap_or_else(|e| panic!("compile: {e:?}"));
        let source = &system.topology.sources[0];
        let record = |raw: &[u8], offset: i64| SourceRecord::of_topic(raw, "orders", 0, offset);
        let records = [record(br#"{"status":0}"#, 0), record(br#"{"status":2}"#, 1)];

        let rows = preview_routes(&compiled, source, &records, preview_memory_budget());

        let row = &rows[0];
        assert_eq!(row.matched.len(), 2, "both routes took it");
        assert_eq!(row.through.len(), 1, "only the route that blocked");
        assert!(row.through[0].documents.is_empty(), "nothing leaves a blocked batch");
        assert_eq!(row.through[0].answer, Answer::Block);
        assert_eq!(row.through[0].exceptions[0].0, "DivideByZero");
        let why = row.refused.as_deref().expect("a blocked record says why");
        assert!(why.contains("exceptions block"), "{why}");
        assert!(why.contains("pipeline ratio"), "names the pipeline: {why}");
        assert!(why.contains("at step div"), "names the step: {why}");

        let healthy = &rows[1];
        assert!(healthy.through.is_empty(), "held with the record that blocks");
        let why = healthy.refused.as_deref().expect("a held record says why");
        assert!(why.contains("record 0 blocks the source"), "{why}");
    }

    /// A record no condition takes shows its route's `Unmatched` answer: drop sends nothing, deliver sends the
    /// pipeline's output to the answer's targets, and block holds it and says why.
    #[test]
    fn a_record_no_rule_takes_shows_its_routes_unmatched_answer() {
        for (answer, unmatched) in [
            (Answer::Drop, r#""drop""#),
            (Answer::Deliver(vec![DestId::new(1)]), r#"{ "deliver": ["dlq"] }"#),
            (Answer::Block, r#""block""#),
        ] {
            let json = format!(
                r#"{{
                  "version": 1,
                  "sources": [
                    {{ "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }}
                  ],
                  "destinations": [
                    {{ "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }},
                    {{ "id": "dlq", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "dlq" }}
                  ],
                  "pipelines": [ {{ "id": "pass", "name": "pass", "steps": [] }} ],
                  "routes": [
                    {{ "id": "errors", "source": "orders", "condition": null, "pipeline": "pass",
                      "deliver": [ {{ "when": "_raw == \"x\"", "to": ["es-prod"] }} ],
                      "exceptions": {{ "kinds": {{ "Unmatched": {unmatched} }} }} }}
                  ]
                }}"#
            );
            let system = config_file::load_str(&json).unwrap_or_else(|e| panic!("load: {e}"));
            let compiled = system.compile_topology().unwrap_or_else(|e| panic!("compile: {e:?}"));
            let source = &system.topology.sources[0];
            let records = [SourceRecord::of_topic(b"y", "orders", 0, 0)];
            let rows = preview_routes(&compiled, source, &records, preview_memory_budget());
            let route = &rows[0].through[0];
            assert_eq!(route.answer, answer, "{unmatched}");
            match answer {
                Answer::Drop => assert!(route.documents.is_empty() && rows[0].refused.is_none()),
                Answer::Deliver(_) => assert_eq!(route.documents[0].destinations, vec![DestId::new(1)]),
                _ => {
                    let why = rows[0].refused.as_deref().expect("a blocked record says why");
                    assert!(why.contains("no condition"), "{why}");
                }
            }
        }
    }

    /// A source that declares its record's fields hands typed rows: the pipeline reads them by name, at their types,
    /// with no `_raw` and nothing parsed, and a value that was not its field's type is null and names the field.
    #[test]
    fn a_typed_record_runs_by_its_declared_fields() {
        let json = r#"{
          "version": 1,
          "sources": [
            { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
          ],
          "destinations": [
            { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
          ],
          "pipelines": [
            { "id": "next", "name": "next", "steps": [
              { "id": "add", "type": "eval", "assignments": [ { "target": "next", "expr": "id + 1" } ] }
            ] }
          ],
          "routes": [
            { "id": "all", "source": "orders", "condition": "name != \"skip\"", "pipeline": "next",
              "deliver": [ { "to": ["es-prod"] } ] },
            { "id": "skipped", "source": "orders", "condition": "name == \"skip\"", "pipeline": "next",
              "deliver": [ { "to": ["es-prod"] } ] }
          ]
        }"#;
        let system = config_file::load_str(json).unwrap_or_else(|e| panic!("load: {e}"));
        let source = &system.topology.sources[0];
        let declared = vec![("id".into(), DataType::I64), ("name".into(), DataType::Str)];
        let meta = SourceMeta::KAFKA.declaring(declared.clone()).unwrap();
        let metas = crate::io::settings::SourceMetas::from([(source.id, meta.clone())]);
        let compiled = crate::topology::compile_topology_with(
            &system.topology.routes,
            &system.pipelines,
            system.topology.on_exception.clone(),
            &metas,
        )
        .unwrap_or_else(|e| panic!("compile: {e:?}"));
        let objects = [
            serde_json::json!({"id": 41, "name": "a"}),
            serde_json::json!({"id": "forty", "name": "b"}),
            serde_json::json!({"id": 1, "name": "skip"}),
        ];
        let objects: Vec<crate::io::RecordObject> = objects.iter().map(|o| o.as_object().unwrap().clone()).collect();
        let fields = crate::io::SourceFields::new();
        let stored: Vec<_> = objects.iter().map(|o| (o, &fields)).collect();
        let records = meta.read_table(&pasted_from(&stored)).unwrap();

        let rows = preview_routes(&compiled, source, &records, preview_memory_budget());

        let doc = |row: &PreviewedRow| -> serde_json::Value {
            serde_json::from_str(&row.through[0].documents[0].document).unwrap()
        };
        assert_eq!(doc(&rows[0]), serde_json::json!({"id": 41, "name": "a", "next": 42}));
        assert_eq!(
            doc(&rows[1]),
            serde_json::json!({"name": "b", "smeltr": {"exception": {
                "route": "all",
                "routeName": "orders → next (1)",
                "pipeline": "next",
                "exceptions": [{"kind": "CoercionRefused", "message": "id is \"forty\", which could not convert to i64"}],
            }}}),
            "a value not its type is null and names the field"
        );
        assert_eq!(rows[2].matched, [1], "a route condition reads a declared field");

        // A value its source read as another type is named as the value is, whatever its type.
        use crate::io::values::Value;
        for (read, named) in [
            (Value::Str("forty".into()), r#"id is "forty""#),
            (Value::Bool(true), "id is true"),
            (
                Value::Array(vec![Value::Int(1), Value::Str("x".into())]),
                r#"id is [1,"x"]"#,
            ),
        ] {
            let held = vec![vec![read], vec![Value::Str("b".into())]];
            let live = crate::io::values::chunk(&declared, held).into_records();
            let rows = preview_routes(&compiled, source, &live, preview_memory_budget());
            let message = &doc(&rows[0])["smeltr"]["exception"]["exceptions"][0]["message"];
            assert_eq!(message, &format!("{named}, which could not convert to i64"));
        }
    }

    /// A row no pipeline made goes to a destination as its record object, and one field's text is that field's. A
    /// typed record has no `__source.bytes`, so it has no form to write as bytes.
    #[test]
    fn a_typed_record_no_pipeline_made_is_its_record_object() {
        let meta = SourceMeta::KAFKA
            .declaring(vec![("id".into(), DataType::I64), ("name".into(), DataType::Str)])
            .unwrap();
        let object = serde_json::json!({"id": 7, "name": "a"}).as_object().unwrap().clone();
        let fields = crate::io::SourceFields::new();
        let records = meta.read_table(&pasted_from(&[(&object, &fields)])).unwrap();
        let mut pool = BufferPool::new();
        let typed = meta.decode(&records, None::<&[&str]>, None, None, &mut pool);
        let arrived = Arrived {
            meta: &meta,
            records: &records,
            first: 0,
            decoded: Some(&typed),
        };
        let view = arrived.view().unwrap();
        let mut forms = Forms::new(&view, 1, None, 0);
        let mut form = |payload: Payload| {
            (arrived.form(Some(&mut forms), &payload, 0).ok()).map(|v| String::from_utf8(v).unwrap())
        };

        assert_eq!(form(Payload::Record).as_deref(), Some(r#"{"id":7,"name":"a"}"#));
        assert_eq!(form(Payload::source_bytes()), None);
        assert_eq!(form(Payload::text("name")).as_deref(), Some("a"));
        assert_eq!(form(Payload::text("_raw")), None, "a typed record has no `_raw`");

        let bytes = [crate::io::SourceRecord::of_topic(b"line", "t", 0, 0)];
        let line = SourceMeta::KAFKA.decode(&bytes, None::<&[&str]>, None, None, &mut pool);
        let arrived = Arrived {
            meta: &SourceMeta::KAFKA,
            records: &bytes,
            first: 0,
            decoded: Some(&line),
        };
        let view = arrived.view().unwrap();
        let mut forms = Forms::new(&view, 1, None, 0);
        let mut encoded = |payload: Payload| arrived.form(Some(&mut forms), &payload, 0);
        let mut raw = |payload: Payload| encoded(payload).ok().map(|v| String::from_utf8(v).unwrap());
        assert_eq!(raw(Payload::Record).as_deref(), Some(r#"{"_raw":"line"}"#));
        assert_eq!(raw(Payload::source_bytes()).as_deref(), Some("line"));
        assert_eq!(raw(Payload::text("_raw")).as_deref(), Some("line"));
        // Encoded from its fields, it is what the format makes of `{_raw}`, or why it cannot.
        assert!(encoded(Payload::Otlp { signal: Signal::Logs }).is_ok());
        let refused = encoded(Payload::RemoteWrite).unwrap_err();
        assert!(refused.contains("name"), "{refused}");
        typed.batch.reclaim(&mut pool);
        line.batch.reclaim(&mut pool);
    }

    /// An unmatched record under block holds the rest of the sample as a pipeline block does.
    #[test]
    fn a_preview_with_an_unmatched_record_under_block_holds_every_record() {
        let json = r#"{
          "version": 1,
          "sources": [
            { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
          ],
          "destinations": [
            { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
          ],
          "pipelines": [ { "id": "pass", "name": "pass", "steps": [] } ],
          "routes": [
            { "id": "first", "source": "orders", "condition": "__source.offset == 0", "pipeline": "pass",
              "deliver": [ { "to": ["es-prod"] } ] }
          ]
        }"#;
        let system = config_file::load_str(json).unwrap_or_else(|e| panic!("load: {e}"));
        let compiled = system.compile_topology().unwrap_or_else(|e| panic!("compile: {e:?}"));
        let source = &system.topology.sources[0];
        let record = |offset: i64| SourceRecord::of_topic(b"{}", "orders", 0, offset);

        let rows = preview_routes(&compiled, source, &[record(0), record(1)], preview_memory_budget());

        assert_eq!(rows[0].matched.len(), 1);
        assert!(rows[0].through.is_empty(), "held with the unmatched record");
        assert!(
            rows[0]
                .refused
                .as_deref()
                .unwrap()
                .contains("record 1 blocks the source")
        );
        assert!(rows[1].matched.is_empty());
        assert!(
            rows[1]
                .refused
                .as_deref()
                .unwrap()
                .contains("Unmatched is answered with block")
        );
    }
}
