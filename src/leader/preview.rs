//! Previews: one pipeline over a sample (`run_preview`), a sample routed through a whole bundle
//! (`run_route_preview`), and a locked test run as the preview it locked and compared (`run_test`). Each takes
//! everything it reads as arguments -- the config, the sample and where its lookup tables resolve -- so the leader's
//! routes, its test runner and the demo's preview service give one answer.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::config_file::{self, Verdict};
use crate::core::batch::Batch;
use crate::core::buffer::{self, BufferPool};
use crate::core::column::DataType;
use crate::core::ctx::Ctx;
use crate::core::error::{ErrorSink, ExceptionKind};
use crate::core::id::{DestId, FunctionId, SlotId};
use crate::core::time::DateTime;
use crate::format::record::RecordView;
use crate::io::delta::schema;
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::ops::arrayops::{Elem, elem_at, elem_cmp};
use crate::plan;
use crate::plan::compile::{Plan, column_misfit, column_type};
use crate::plan::config::CompileError;
use crate::plan::fields::{ColumnList, SourceMeta};
use crate::plan::output::{RowFilter, run_to_json_marked};
use crate::plan::tree::{self, Place};
use crate::schema::Schema;
use axum::http::StatusCode;

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
pub struct PreviewRequest {
    /// A single-file `config_file` JSON document.
    pub config: String,
    /// By `PipelineDto::id`, which a rename keeps; defaults to the first pipeline.
    pub pipeline: Option<String>,
    /// The saved sample to run, by id. `None` is an editor with none chosen yet, or a caller handing the records
    /// over directly.
    #[serde(default)]
    pub sample: Option<String>,
    /// Show `__`-prefixed control variables in the output.
    #[serde(default)]
    pub show_internal: bool,
    /// A Bool over the pipeline's output, typed as a filter on a destination capture is: only the rows it is true
    /// for are returned. One that does not compile fails the preview at the `filter` stage.
    #[serde(default)]
    pub filter: Option<String>,
    /// Say, on each row, which steps changed each of its fields and which step dropped it (`touched`). It keeps every
    /// field's every value for the whole run and compares them, which costs about one more run.
    #[serde(default)]
    pub attribution: bool,
    /// The pipeline has more steps than `config` includes. The fields that `__destination.bloomFilters` and
    /// `__destination.sortOrder` name are then not checked, because a later step can make them.
    #[serde(default)]
    pub stops_early: bool,
    /// Also return these rows and fields of the output as a sample holds them (`Preview::as_sample`), to be saved as
    /// one.
    #[serde(default)]
    pub as_sample: Option<ShownCut>,
    /// Also return the dictionary of what the pipeline writes (`Preview::dictionary`): its fields and an Elasticsearch
    /// mapping.
    #[serde(default)]
    pub dictionary: bool,
    /// A test of this pipeline over this sample, by id: the preview compares its rows against what the test locked
    /// (`Preview::verdict`).
    #[serde(default)]
    pub test: Option<String>,
    /// The test `test` names, as the handler read it. Absent when the preview runs over another sample than the
    /// test's.
    #[serde(skip)]
    pub locked: Option<config_file::TestDto>,
}

/// The fields and rows on screen: what a saved sample keeps of the output.
#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ShownCut {
    /// Leaf names, as the records grid names its columns. `None` keeps every field the rows hold.
    #[serde(default)]
    fields: Option<Vec<String>>,
    /// By `RowOut::row`.
    rows: Vec<u32>,
}

/// A capture filter's text, and the id of the destination in `config` where it would run.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CaptureFilterRequest {
    pub config: String,
    pub text: String,
    pub destination: String,
}

/// The routes delivering to a destination a capture filter there passes over, each with why: it does not compile
/// against that route's output (`runtime`). `reads` is how many it runs on.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub struct CaptureFilterCheck {
    reads: usize,
    skips: Vec<RouteSkip>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct RouteSkip {
    /// The route's name (`LoadedSystem::route_names`).
    route: String,
    error: String,
}

/// A `.` an author has just typed: the expression's text, the dot's byte offset in it, and where the expression sits,
/// which decides what its names read.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CompletionsRequest {
    pub config: String,
    /// The id of the pipeline that has the step `at` names.
    #[serde(default)]
    pub pipeline: Option<String>,
    /// The id of the saved sample that pipeline runs over. The names in a step read its columns.
    #[serde(default)]
    pub sample: Option<String>,
    pub text: String,
    pub dot: usize,
    pub at: DotAt,
}

/// Where an expression sits: its names read the record as it is there.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DotAt {
    /// At the start of a step of the request's pipeline, by the step's id.
    Step(String),
    /// A source's record as it arrives, by the source's id: a route's condition, or a capture filter at the source.
    Source(String),
    /// A `when` of a route's `deliver` rules, by the route's id: its pipeline's output.
    When(String),
    /// A capture filter at a destination, by its id: the output of every route that delivers there.
    Destination(String),
}

/// What may follow a `.`: the type of what it follows where it sits, as the engine spells it, an object's fields, and
/// each function a call there may name. `ty` is absent where it does not resolve.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub struct Completions {
    /// False where the dot follows no value: it is in a string, a comment or a number.
    value: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    ty: Option<String>,
    fields: Vec<(String, String)>,
    pub(crate) methods: Vec<plan::dot::Method>,
}

/// A field a schema the pipeline produces types otherwise than the rows hold it: what its warning says, the field's
/// path, and the type the schemas agree on, which a declaration of it can take.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
struct SchemaFix {
    message: String,
    path: String,
    #[serde(rename = "type")]
    pub(crate) ty: config_file::DataTypeDto,
}

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub struct Preview {
    pub stage: Option<&'static str>,
    /// Every pipeline name in the config, even on a compile failure.
    pipeline_names: Vec<String>,
    pub rows: Vec<RowOut>,
    /// How many rows there were before the request's filter. Absent with no filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unfiltered: Option<u32>,
    /// What each parser step produced, in the order they ran, for an editor proposing a declaration. Recorded as
    /// the parse decided, so it is what the parser did rather than a second reading of the records.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    parsers: Vec<ParserOut>,
    /// Each grok step's fields, as the pipeline types them, by step id. Empty when the pipeline did not compile.
    pub(crate) parsed_fields: BTreeMap<String, Vec<config_file::FieldDto>>,
    /// The dictionary of what the pipeline writes (`plan::dictionary`), when asked. Absent when it did not compile.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dictionary: Option<DictionaryOut>,
    /// What compiles but is likely a mistake (`Plan::warnings`), each placed at its step as an error is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<ApiError>,
    /// Each column that a step names in `__destination.sortOrder`: the step's id, the column, and its type where a
    /// Delta table's files have no lowest or highest value for it. The request's config need not have the pipeline's
    /// destinations, so the caller decides which columns to warn of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort_columns: Vec<(String, String, Option<String>)>,
    /// Each description the pipeline gives a field in `__destination.columnDescriptions`: the id of the step that gives
    /// it, the field's path and the text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_descriptions: Vec<(String, String, String)>,
    /// How many of `warnings` are where the rows break the schemas the pipeline produces.
    #[serde(skip_serializing_if = "is_zero")]
    pub schema_findings: u32,
    /// The warnings a field's declared type answers, each with that type.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fixes: Vec<SchemaFix>,
    /// The fields the schemas the pipeline produces require or recommend and its rows lack, which the editor shows
    /// as columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<crate::schema::Missing>,
    /// The fields the rows show to be worth a bloom filter (`suggested_columns`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bloom_filters: Vec<String>,
    /// The fields the rows show to be worth sorting a table by (`suggested_columns`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort_fields: Vec<String>,
    /// The fields with a value in the rows that is too long to search in Elasticsearch (`find_long_text`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub long_text: Vec<String>,
    /// Answers `PreviewRequest::as_sample`.
    #[serde(skip_serializing_if = "Option::is_none")]
    as_sample: Option<crate::heartbeat::CaptureBatch>,
    /// What these rows make of `PreviewRequest::test`: the run on screen is the test's run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verdict: Option<config_file::Verdict>,
}

/// The record by its compiled types alone, and with the sample's output filling what only a row knows. `sampled` is
/// absent with no sample.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct DictionaryOut {
    compiled: Dictionary,
    pub sampled: Option<Dictionary>,
}

/// One record type, as its fields with their types spelled, and as an Elasticsearch mapping.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct Dictionary {
    pub fields: Vec<(String, String)>,
    elasticsearch: serde_json::Value,
}

impl Dictionary {
    /// `mapped` holds the mappings the schemas the pipeline produces give its fields (`schema::mapped`).
    fn of(record: &crate::core::column::DataType, mapped: &crate::io::elastic_mapping::Mapped) -> Self {
        Dictionary {
            fields: plan::dictionary::fields(record),
            elasticsearch: crate::io::elastic_mapping::mapping(record, mapped),
        }
    }
}

/// One parser step's fields, in the order they were bound: declared first, then discovered in the order the rows
/// introduced them.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ParserOut {
    fields: Vec<FieldOut>,
}

/// One field the parse produced. `present` of `rows` is coverage; `kinds` is what the rows disagreed about, and is
/// why `suggested` is what it is.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FieldOut {
    name: String,
    /// Whether a declaration already named it.
    declared: bool,
    /// A declared field's type, or the declaration an undeclared field's values suggest, spelled as a declaration
    /// spells it.
    suggested: String,
    rows: u32,
    present: u32,
    /// Every kind the rows held, largest first, as (type, rows). One entry is a field they agreed on.
    kinds: Vec<(String, u32)>,
    /// Rows that would not coerce to a declared type. Zero unless `declared`.
    #[serde(skip_serializing_if = "is_zero")]
    failed: u32,
    /// Rows whose value read as a time (`TagCounts::times`): every present row is a field to declare a `datetime`.
    #[serde(skip_serializing_if = "is_zero")]
    times: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// A line breaker as it is typed into a sourcetype's row.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LineBreakerRequest {
    pub pattern: String,
}

/// Pipeline code as it is typed into a step's field.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FormatRequest {
    pub code: String,
    pub kind: crate::expr::pretty::Kind,
}

/// The code laid out in the style (`expr::pretty`), or null where it does not parse yet.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct Formatted {
    pub code: Option<String>,
}

/// How a declaration spells a type, which is what the editor's own type list offers.
fn kinds_of(counts: &crate::core::tally::TagCounts) -> Vec<(String, u32)> {
    let mut kinds: Vec<(String, u32)> = [
        ("bool", counts.bools),
        ("i64", counts.ints),
        ("f64", counts.floats),
        ("str", counts.strings),
        ("array", counts.arrays),
        ("struct", counts.objects),
    ]
    .into_iter()
    .filter(|(_, n)| *n > 0)
    .map(|(name, n)| (name.to_string(), n))
    .collect();
    kinds.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    kinds
}

impl Preview {
    /// Which stage stopped the preview, and why, at 422: what was sent to preview is what is refused. A compile
    /// failure still names every pipeline, so the editor's list stands.
    pub fn failed(stage: &'static str, errors: Vec<ApiError>, pipeline_names: Vec<String>) -> Envelope<Preview> {
        let body = Preview {
            stage: Some(stage),
            pipeline_names,
            ..Default::default()
        };
        Envelope::with(body, StatusCode::UNPROCESSABLE_ENTITY, errors)
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct RowOut {
    pub row: u32,
    /// `None` when the row did not survive the pipeline.
    pub json: Option<serde_json::Value>,
    pub exceptions: Vec<ExceptionOut>,
    /// With `attribution`: each field a step changed or added, by its name as the editor writes it, and those steps by
    /// id in the order they ran. Absent on a row no step changed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steps: Option<BTreeMap<String, Vec<String>>>,
    /// With `attribution`: the step after which the row was gone.
    #[serde(rename = "droppedBy", skip_serializing_if = "Option::is_none")]
    pub dropped_by: Option<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct ExceptionOut {
    /// The answer the exception's kind takes: `ignore`, `tag`, `drop`, `deliver` or `block`.
    pub(crate) answer: &'static str,
    pub(crate) message: String,
    /// The step that raised it, by id. Absent for one raised reading the record, before any step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
}

// -- route preview ------------------------------------------------------
//
// Where a sample's records would go: which routes match, what each matched pipeline produces, and which
// destinations the delivery rules choose. `runtime::preview::preview_routes` runs the transform's own routing and
// serialization and stops where it would dispatch, so nothing here opens a connection or stands in for a
// destination.
//
// Separate from the pipeline preview above, which answers a different question -- one pipeline's rows in and rows
// out, with no source identity and no delivery. Routing selects on a source, so this one needs the source the
// records stand for, named by the sample or else by the request, and that one must not have it.

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct RoutePreviewRequest {
    /// A whole-bundle `config_file` JSON document: sources, destinations, routes and pipelines.
    pub config: String,
    /// The saved sample to route, by id. None where the caller hands it a held capture instead.
    #[serde(default)]
    pub sample: Option<String>,
    /// The source the records stand for where the sample or capture names none, such as a paste with none or a
    /// capture at a destination. A sample that names one keeps its own.
    #[serde(default)]
    pub source: Option<String>,
    /// An end-to-end test over this sample, by id: the preview compares what it routed against what the test locked
    /// (`RoutePreview::verdict`).
    #[serde(default)]
    pub test: Option<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct RoutePreview {
    /// The pipeline each route dispatches to, by route index. A `RouteConfig` has no name of its own, and what a
    /// reader needs of a matched route is where it sent the row.
    pub route_pipelines: Vec<String>,
    /// The id of the pipeline each route dispatches to, by route index -- position-parallel to `route_pipelines`. A
    /// locked test records this, so a rename keeps it and a change to the pipeline finds it.
    pub route_pipeline_ids: Vec<String>,
    /// `RouteConfig::id`, by route index -- position-parallel to `route_pipelines`. Resolves an index in `matched`
    /// or `through` to the id the config gave that route, which an edit keeps and a delete-and-insert does not.
    pub route_ids: Vec<String>,
    /// Each route's name (`LoadedSystem::route_names`), by route index -- position-parallel to
    /// `route_pipelines`.
    pub route_names: Vec<String>,
    /// Destination names by id.
    destination_names: HashMap<DestId, String>,
    /// The answer to `Unmatched`, with each destination by its author's id. Absent only on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    unmatched: Option<config_file::AnswerDto>,
    pub rows: Vec<RoutePreviewRow>,
    /// What this run made of the test the request names (`RoutePreviewRequest::test`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verdict: Option<config_file::Verdict>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct RoutePreviewRow {
    row: usize,
    /// Every route whose condition selected this record.
    matched: Vec<usize>,
    /// What each matched route made of it.
    pub through: Vec<RoutePreviewThrough>,
    /// Why this record stopped short, where it did: `PreviewedRow::refused`.
    #[serde(skip_serializing_if = "Option::is_none")]
    refused: Option<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct RoutePreviewThrough {
    route: usize,
    /// What this route made of the record. More than one when the pipeline unrolls an array; none when it was
    /// dropped or blocked.
    pub documents: Vec<RoutePreviewDocument>,
    exceptions: Vec<RoutePreviewException>,
    /// The joined answer to them: `ignore`, `tag`, `drop`, `deliver` or `block`.
    answer: &'static str,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct RoutePreviewException {
    kind: &'static str,
    message: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct RoutePreviewDocument {
    pub document: String,
    destinations: Vec<DestId>,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    destination: std::collections::BTreeMap<&'static str, String>,
}

/// A sample's records as a source's meta reads them.
pub struct SampleRead {
    pub records: Vec<crate::io::SourceRecord>,
    /// Each record's `_raw` as the sample holds it, already decoded; a record with none, its bytes read as UTF-8.
    pub texts: Vec<String>,
}

/// `table`, a sample's, as `meta` reads it (`SourceMeta::read_table`): each field `meta` declares is read from the
/// row under `meta`'s type for it, whatever the sample was captured under.
pub fn read_sample(meta: &SourceMeta, table: &crate::heartbeat::CaptureBatch) -> Result<SampleRead, String> {
    let read = meta.read_table(table)?;
    let raw = plan::fields::Entry::Field("_raw".into());
    let texts = (table.rows.iter().zip(&read))
        .map(|(row, read)| {
            let cells = crate::io::Cells {
                columns: &table.columns,
                row,
            };
            match cells.of(&raw, &[]) {
                Ok(Some(text)) if text.is_string() => text.as_str().unwrap_or_default().to_string(),
                _ => String::from_utf8_lossy(meta.read_bytes(read).unwrap_or_default()).into_owned(),
            }
        })
        .collect();
    Ok(SampleRead { records: read, texts })
}

/// Every lookup table `config` declares, mapped to `at` -- the ordinary case, a bundle read from one place with no
/// merge behind it. A caller previewing a merge of two bundles (a group's test run, with `shared/` merged in) builds its own
/// `DeclaredAt` instead, one origin per table, rather than pointing every table at the same place.
pub fn single_origin_declared_at(config: &str, at: &config_file::BundleAt) -> config_file::DeclaredAt {
    serde_json::from_str::<config_file::FileConfig>(config)
        .map(|file| file.lookup_tables.iter().map(|t| (t.id.clone(), at.clone())).collect())
        .unwrap_or_default()
}

/// What `now()` reads in a run over `table`: the instant its rows were taken, so a preview and a test of them read one
/// instant. Rows that say none, saved before samples carried it, read the clock.
fn taken_at(table: &crate::heartbeat::CaptureBatch) -> DateTime {
    table.instant().unwrap_or_else(DateTime::now)
}

pub fn run_route_preview(
    config: &str,
    sample: config_file::SampleDto,
    declared_at: config_file::DeclaredAt,
) -> Result<Envelope<RoutePreview>, Refusal> {
    let Some(source_name) = sample.source.clone() else {
        return Err(Refusal::invalid(
            "these records do not say which source they stand for, and routing selects on a source -- \
             send the source they stand for in `source` to route them",
        ));
    };

    let system = match config_file::load_str_at(config, &declared_at) {
        Ok(system) => system,
        Err(e) => return Err(Refusal::invalid(e.to_string())),
    };
    let Some(source) = system.topology.sources.iter().find(|s| s.name == source_name) else {
        return Err(Refusal::invalid(format!(
            "this sample stands for source {source_name:?}, which this config does not declare"
        )));
    };

    let compiled = match system.compile_topology() {
        Ok(compiled) => compiled,
        Err(errs) => {
            return Err(Refusal::all(
                StatusCode::UNPROCESSABLE_ENTITY,
                errs.into_iter()
                    .map(|e| ApiError::from_validation(&system.to_validation_error(e)))
                    .collect(),
            ));
        }
    };
    let route_ids: Vec<String> = compiled.routes.iter().map(|r| r.id.clone()).collect();

    // A sample's byte records hold their text already decoded, so nothing decodes. A record with no coordinates gets
    // the empty ones a pasted record has; the source's own `SourceMeta` decides whether a route may read them at all.
    let SampleRead { records, texts } =
        read_sample(&compiled.meta_for(source.id), &sample.table).map_err(Refusal::invalid)?;

    let previewed = crate::runtime::preview::preview_routes_at(
        &compiled,
        &crate::runtime::preview::Sample {
            source,
            records: &records,
            texts: &texts,
        },
        crate::runtime::preview::preview_memory_budget(),
        taken_at(&sample.table),
    );

    // By id, not by position: `load` assigns pipeline ids from its own map, and reading the list positionally
    // would name the wrong pipeline the day those stop agreeing.
    let pipeline_name = |id: usize| {
        system
            .pipelines
            .iter()
            .find(|p| p.id == id)
            .map(|p| p.name.clone())
            .unwrap_or_else(|| format!("pipeline {id}"))
    };
    Ok(Envelope::ok(RoutePreview {
        route_pipelines: compiled.routes.iter().map(|r| pipeline_name(r.pipeline)).collect(),
        route_pipeline_ids: compiled
            .routes
            .iter()
            .map(|r| system.pipeline_ids.get(r.pipeline).cloned().unwrap_or_default())
            .collect(),
        route_ids,
        route_names: system.route_names(),
        destination_names: system
            .topology
            .destinations
            .iter()
            .map(|d| (d.id, d.name.clone()))
            .collect(),
        unmatched: Some(system.answer_by_name(system.topology.on_exception.answer(&ExceptionKind::Unmatched))),
        rows: previewed
            .into_iter()
            .map(|row| RoutePreviewRow {
                row: row.row,
                matched: row.matched,
                through: row
                    .through
                    .into_iter()
                    .map(|t| RoutePreviewThrough {
                        route: t.route,
                        exceptions: t
                            .exceptions
                            .into_iter()
                            .map(|(kind, message)| RoutePreviewException { kind, message })
                            .collect(),
                        answer: t.answer.label(),
                        documents: t
                            .documents
                            .into_iter()
                            .map(|d| RoutePreviewDocument {
                                document: d.document,
                                destinations: d.destinations,
                                destination: d.destination,
                            })
                            .collect(),
                    })
                    .collect(),
                refused: row.refused,
            })
            .collect(),
        verdict: None,
    }))
}

/// Not `ok` when a save would refuse the pattern, with why, word for word as the save says it.
pub fn line_breaker_verdict(req: LineBreakerRequest) -> Result<Envelope, Refusal> {
    let refusal = config_file::line_breaker_refusal("this line breaker", &req.pattern);
    match refusal {
        Some(refusal) => Err(Refusal::invalid(refusal)),
        None => Ok(Envelope::done()),
    }
}

pub fn format_code(req: FormatRequest) -> Envelope<Formatted> {
    Envelope::ok(Formatted {
        code: crate::expr::pretty::format(&req.code, req.kind),
    })
}

/// `system` compiled, and the id of its destination `name`: what a capture filter there is compiled over, as a worker
/// compiles it (`runtime`). Every route compiles, so an error in a route, or in a pipeline that a route names, leaves a
/// destination no answer.
fn at_destination(
    system: &config_file::LoadedSystem,
    name: &str,
) -> Result<(crate::topology::CompiledTopology, crate::core::id::DestId), String> {
    let dest = (system.topology.destinations.iter())
        .find(|d| d.name == *name)
        .ok_or_else(|| format!("this config has no destination {name:?}"))?
        .id;
    let compiled = system.compile_topology().map_err(|errors| {
        (errors.into_iter())
            .map(|e| system.describe(e))
            .collect::<Vec<_>>()
            .join("; ")
    })?;
    Ok((compiled, dest))
}

/// Route `r`'s pipeline, compiled over what its source gives, and that metadata.
fn route_plan(
    system: &config_file::LoadedSystem,
    r: &crate::topology::RouteConfig,
) -> Result<(plan::compile::Plan, SourceMeta), String> {
    let meta = (system.topology.sources.iter())
        .find(|s| s.id == r.source)
        .map(|s| s.meta())
        .unwrap_or(SourceMeta::NONE);
    let p = (system.pipelines.iter())
        .find(|p| p.id == r.pipeline)
        .ok_or_else(|| format!("this config has no pipeline {:?}", r.pipeline))?;
    let plan = plan::compile::compile(p, &meta).map_err(|e| e.to_string())?;
    Ok((plan, meta))
}

/// What a capture filter at a destination makes of each route delivering there, as a worker compiles it.
pub fn check_capture_filter(
    asked: &CaptureFilterRequest,
    declared_at: &config_file::DeclaredAt,
) -> Result<CaptureFilterCheck, Refusal> {
    let system = load(&asked.config, declared_at)?;
    let (compiled, dest) = at_destination(&system, &asked.destination).map_err(Refusal::invalid)?;
    let mut check = CaptureFilterCheck::default();
    let names = system.route_names();
    for (idx, filter) in compiled.capture_filters(dest, &asked.text) {
        match filter {
            Ok(_) => check.reads += 1,
            Err(e) => check.skips.push(RouteSkip {
                route: names[idx].clone(),
                error: e.to_string(),
            }),
        }
    }
    Ok(check)
}

/// The answer to `asked`. `tables` are the ones its pipeline is checked over.
pub fn completions(
    asked: &CompletionsRequest,
    declared_at: &config_file::DeclaredAt,
    tables: &[crate::heartbeat::CaptureBatch],
) -> Result<Completions, Refusal> {
    completions_in(asked, &load(&asked.config, declared_at)?, tables).map_err(Refusal::invalid)
}

/// The answer to `asked` against `system`. A step's names read the columns of `tables`, and a name in several tables has
/// the type that covers them all; a source's, the record the source gives; a `when`'s, the route's pipeline's output
/// for that source. `Err` names an id `system` does not hold.
fn completions_in(
    asked: &CompletionsRequest,
    system: &config_file::LoadedSystem,
    tables: &[crate::heartbeat::CaptureBatch],
) -> Result<Completions, String> {
    use plan::dot::{Before, before_dot, fields_of, methods_for, type_in};
    use plan::resolve::SymbolTable;
    let expr = match before_dot(&asked.text, asked.dot) {
        Before::Nothing => return Ok(Completions::default()),
        Before::Unread => None,
        Before::Value(e) => Some(e),
    };
    // What `e` is over a route's pipeline's output. The pipeline compiles on its own: a half-typed expression after it
    // is not in it.
    let over_output = |r: &crate::topology::RouteConfig, e: &crate::expr::ast::Expr| {
        let (plan, meta) = route_plan(system, r).ok()?;
        type_in(
            e,
            &crate::topology::output_symbols(&plan, &r.on_exception.tag_field, &meta),
        )
    };
    let ty = match &asked.at {
        DotAt::Step(step) => {
            let p = (asked.pipeline.as_deref())
                .and_then(|id| system.pipeline(id))
                .ok_or("this config has no such pipeline")?;
            let step = p
                .function_id(step)
                .ok_or_else(|| format!("this pipeline has no step {step:?}"))?;
            let metas: Result<Vec<_>, _> = tables.iter().map(|t| SourceMeta::of_columns(&t.columns)).collect();
            (metas?.iter())
                .filter_map(|meta| {
                    plan::compile::type_at(p, meta, step, expr.as_ref()?, plan::dot::cut_at(&asked.text, asked.dot))
                })
                .reduce(|a, b| plan::dictionary::meet(a, &b))
        }
        DotAt::Source(id) => {
            let source = (system.topology.sources.iter())
                .find(|s| s.name == *id)
                .ok_or_else(|| format!("this config has no source {id:?}"))?;
            let syms = SymbolTable::new(&plan::compile::ingest_fields(&source.meta()));
            expr.and_then(|e| type_in(&e, &syms))
        }
        DotAt::When(route) => {
            let r = (system.topology.routes.iter())
                .find(|r| r.id == *route)
                .ok_or_else(|| format!("this config has no route {route:?}"))?;
            expr.and_then(|e| over_output(r, &e))
        }
        DotAt::Destination(id) => {
            // A filter there runs on each route delivering to it that it compiles on (`runtime`), so a name has
            // what any of them gives it.
            let (compiled, dest) = at_destination(system, id)?;
            (compiled.delivering(dest))
                .filter_map(|(_, r)| type_in(expr.as_ref()?, &compiled.output_of(r)))
                .reduce(|a, b| plan::dictionary::meet(a, &b))
        }
    };
    Ok(Completions {
        value: true,
        fields: (ty.iter().flat_map(fields_of))
            .map(|(k, t)| (k.clone(), t.spell()))
            .collect(),
        methods: ty.as_ref().map(methods_for).unwrap_or_default(),
        ty: ty.map(|ty| ty.spell()),
    })
}

/// `config` loaded, or every problem that stops it.
fn load(config: &str, declared_at: &config_file::DeclaredAt) -> Result<config_file::LoadedSystem, Refusal> {
    config_file::load_str_at(config, declared_at).map_err(|e| match e {
        // One error per problem found, some of them attributed to a step; folding them into one joined string here
        // would lose both the attribution and the count.
        config_file::LoadError::Validation(errs) => Refusal::all(
            StatusCode::UNPROCESSABLE_ENTITY,
            errs.iter().map(ApiError::from_validation).collect(),
        ),
        e => Refusal::invalid(e.to_string()),
    })
}

pub fn run_preview(
    req: PreviewRequest,
    declared_at: config_file::DeclaredAt,
    table: &crate::heartbeat::CaptureBatch,
) -> Envelope<Preview> {
    let system = match load(&req.config, &declared_at) {
        Ok(system) => system,
        Err(refusal) => return Preview::failed("load", refusal.errors, vec![]),
    };

    let pipeline_names: Vec<String> = system.pipelines.iter().map(|p| p.name.clone()).collect();

    let Some(pipeline_id) = req.pipeline.clone().or(system.pipeline_ids.first().cloned()) else {
        let error = ApiError::new("this config has no pipelines to run");
        return Preview::failed("config", vec![error], pipeline_names);
    };
    let Some(pipeline_cfg) = system.pipeline(&pipeline_id) else {
        let error = ApiError::new(format!("this config has no pipeline {pipeline_id:?}"));
        return Preview::failed("config", vec![error], pipeline_names);
    };

    // A pipeline preview is of the pipeline alone, over the columns its sample was captured under, each read from the
    // record as it was stored, `__source` fields included. Not the metadata of a source that routes to this pipeline,
    // which would make `__source.topic` compile here and read null against records that never carried one. A preview
    // with no sample has no such records, so its caller passes the columns of a source that routes here.
    let meta = match SourceMeta::of_columns(&table.columns) {
        Ok(meta) => meta,
        Err(e) => return Preview::failed("sample", vec![ApiError::new(e)], pipeline_names),
    };
    let SampleRead {
        records: sourced,
        texts,
    } = match read_sample(&meta, table) {
        Ok(read) => read,
        Err(e) => return Preview::failed("sample", vec![ApiError::new(e)], pipeline_names),
    };
    let mut plan = match plan::compile::compile_steps(pipeline_cfg, &meta, req.stops_early, plan::optimize::optimize) {
        Ok(plan) => plan,
        Err(e) => {
            // `compile` runs one pipeline in isolation and so never sets `CompileError::pipeline`; the pipeline
            // being compiled is `pipeline_cfg` regardless, so it is named directly here rather than through `e`.
            let error = ApiError::from_compile(&e, system.step_id_for(Some(pipeline_cfg.id), e.function));
            return Preview::failed("compile", vec![error], pipeline_names);
        }
    };
    if req.attribution {
        keep_bindings(&mut plan);
    }

    let warn = |e: &CompileError| ApiError::from_compile(e, system.step_id_for(Some(pipeline_cfg.id), e.function));
    let mut warnings: Vec<ApiError> = plan.warnings.iter().map(warn).collect();
    // A field the source gave is warned of at the first step, which the record enters through.
    let first = pipeline_cfg.body.first().map(|step| match step {
        plan::config::Step::Function(f) => f.id,
        plan::config::Step::If { id, .. } => *id,
    });

    // A pipeline has no answers of its own: it is previewed under the group's.
    let on_exception = &system.topology.on_exception;
    let record = plan::dictionary::record_type(&plan, &on_exception.tag_field);
    let produces = system.produced_by(pipeline_cfg.id);
    let mapped = crate::schema::mapped(produces.iter().map(Arc::as_ref));
    let filter = match &req.filter {
        None => None,
        Some(src) => {
            match crate::topology::output_condition(src, "a preview filter", &plan, &on_exception.tag_field, &meta) {
                Ok((ir, patterns)) => Some(RowFilter { ir, patterns }),
                Err(e) => {
                    // Text that does not parse is no expression, so the find box searches for it as written.
                    let stage = if plan::compile::parse(src, None).is_ok() {
                        "filter"
                    } else {
                        "filterParse"
                    };
                    return Preview::failed(stage, vec![ApiError::new(e.to_string())], pipeline_names);
                }
            }
        }
    };
    if table.rows.is_empty() {
        let (found, fixes, missing) = schema_warnings(produces, &plan, &record, first);
        warnings.extend(found.iter().map(warn));
        return Envelope::ok(Preview {
            stage: None,
            pipeline_names,
            as_sample: None,
            verdict: None,
            rows: vec![],
            unfiltered: filter.as_ref().map(|_| 0),
            parsers: vec![],
            parsed_fields: parsed_fields(&plan),
            dictionary: req.dictionary.then(|| DictionaryOut {
                compiled: Dictionary::of(&record, &mapped),
                sampled: None,
            }),
            warnings,
            sort_columns: sort_columns(&plan),
            column_descriptions: column_descriptions(&plan),
            schema_findings: found.len() as u32,
            fixes,
            missing,
            bloom_filters: vec![],
            sort_fields: vec![],
            long_text: vec![],
        });
    }

    let mut pool = BufferPool::with_budget(crate::runtime::preview::preview_memory_budget());
    let mut errors = ErrorSink::new();
    // Outside the budget guard, like the errors: a refusal still leaves whatever the parse got to say.
    let mut tally = crate::core::tally::FieldTally::new();
    let at = taken_at(table);

    // Budgeted: the leader is also what serves the GUI, the config API and every worker's heartbeat, and a pipeline
    // that unrolls an array asks for far more than the sample weighs.
    let previewed = buffer::catch_over_budget(|| {
        let mut batch = Batch::new(&plan.delivery_layout(), table.rows.len(), 0);

        // A byte record's `_raw` is text (`core::batch`), and a sample's records are text by the time they are
        // stored -- a paste arrives as text and a capture decodes with its source's encoding, so nothing decodes here.
        let raw = meta
            .raw_record()
            .then(|| crate::io::str_column(&mut pool, texts.iter().map(|t| Some(t.as_bytes()))));
        // Each record's `__source` fields are its own columns, so no source names the batch.
        meta.ingest(&mut batch, &sourced, raw, None, None, &mut pool);

        let mut dropped_by = vec![None; table.rows.len()];
        let mut ctx = Ctx::at(&mut pool, &mut errors, at).tallying(&mut tally);
        if req.attribution {
            ctx = ctx.noting_drops(&mut dropped_by);
        }
        let rows = run_to_json_marked(
            &plan,
            on_exception,
            &mut batch,
            &mut ctx,
            req.show_internal || req.locked.is_some(),
            filter.as_ref(),
        );
        // An unroll makes rows of its own, which no longer line up with the sample's, so it stops the noting.
        let lined_up = ctx.dropped_by.is_some();
        let touched = lined_up.then(|| touched(&plan, &batch, dropped_by));
        let sample = req.as_sample.as_ref().map(|cut| {
            let made = crate::leader::capture::output_fields(at, &pipeline_id, req.sample.as_deref());
            as_sample(&plan, &on_exception.tag_field, &batch, &rows, cut, &made)
        });
        batch.reclaim(&mut pool);
        (rows, touched, sample)
    });
    let (preview_rows, touched, as_sample) = match previewed {
        Ok(previewed) => previewed,
        Err(over) => {
            let mut refused = Preview::failed(
                "memory",
                vec![ApiError::new(format!(
                    "this sample asked for more memory than a preview may hold: {over}"
                ))],
                pipeline_names,
            );
            refused.status = StatusCode::PAYLOAD_TOO_LARGE;
            return refused;
        }
    };

    // A called pipeline's steps are the call's: the call is the step this pipeline's author sees.
    let calls = serde_json::from_str::<serde_json::Value>(&req.config)
        .ok()
        .and_then(|config| calls_of(&config, req.pipeline.as_deref()))
        .unwrap_or_default();
    let mut rows: Vec<(RowOut, bool)> = preview_rows
        .into_iter()
        .map(|r| {
            let row = RowOut {
                row: r.row,
                json: r
                    .json
                    .map(|bytes| serde_json::from_slice(&bytes).expect("serializer produced valid JSON")),
                exceptions: r
                    .exceptions
                    .into_iter()
                    .map(|(answer, message, step)| ExceptionOut {
                        answer,
                        message,
                        step: step.map(|id| calls.get(&id).cloned().unwrap_or(id)),
                    })
                    .collect(),
                steps: None,
                dropped_by: None,
            };
            (row, r.matched)
        })
        .collect();
    if let Some(touched) = touched {
        attribute(&calls, &plan, touched, &mut rows);
    }

    let parsers = tally
        .parses()
        .iter()
        .map(|parse| ParserOut {
            fields: parse
                .fields
                .iter()
                .map(|f| FieldOut {
                    name: f.name.clone(),
                    declared: f.declared,
                    suggested: f.suggested.to_string(),
                    rows: f.rows,
                    present: f.counts.present,
                    kinds: kinds_of(&f.counts),
                    failed: f.failed,
                    times: f.counts.times,
                })
                .collect(),
        })
        .collect();

    // The dictionary is of every row: a filter chooses what is shown, not what the pipeline writes.
    let sampled = plan::dictionary::with_sample(&record, rows.iter().filter_map(|(r, _)| r.json.as_ref()));
    // Every row, as a test runs, whatever the filter keeps on screen.
    let verdict = req.locked.as_ref().map(|test| {
        let run = config_file::Run {
            made: (rows.iter())
                .map(|(r, _)| config_file::Made {
                    row: r.row as usize,
                    document: r.json.clone(),
                    sent: None,
                })
                .collect(),
            types: plan::dictionary::fields(&sampled).into_iter().collect(),
        };
        config_file::compare(test, table.rows.len(), &run)
    });
    if req.locked.is_some() && !req.show_internal {
        for object in rows.iter_mut().filter_map(|(r, _)| r.json.as_mut()?.as_object_mut()) {
            object.retain(|key, _| !crate::plan::tree::is_internal(key));
        }
    }
    let (found, fixes, missing) = schema_warnings(produces, &plan, &sampled, first);
    warnings.extend(found.iter().map(warn));
    let suggested = |list| suggested_columns(&plan, list, rows.iter().filter_map(|(r, _)| r.json.as_ref()));
    let bloom_filters = suggested(ColumnList::BloomFilters);
    let sort_fields = suggested(ColumnList::SortOrder);
    let compiled = Dictionary::of(&record, &mapped);
    let mut long_text = BTreeSet::new();
    for row in rows.iter().filter_map(|(r, _)| r.json.as_ref()) {
        let mapping = &compiled.elasticsearch["mappings"];
        find_long_text(row, mapping, &mut Vec::new(), &mapped, &mut long_text);
    }
    let unfiltered = filter.as_ref().map(|_| rows.len() as u32);
    let rows = rows
        .into_iter()
        .filter_map(|(r, matched)| matched.then_some(r))
        .collect();
    Envelope::ok(Preview {
        stage: None,
        pipeline_names,
        dictionary: req.dictionary.then(|| DictionaryOut {
            compiled,
            sampled: Some(Dictionary::of(&sampled, &mapped)),
        }),
        rows,
        unfiltered,
        parsers,
        parsed_fields: parsed_fields(&plan),
        warnings,
        sort_columns: sort_columns(&plan),
        column_descriptions: column_descriptions(&plan),
        schema_findings: found.len() as u32,
        fixes,
        missing,
        bloom_filters,
        sort_fields,
        long_text: long_text.into_iter().collect(),
        as_sample,
        verdict,
    })
}

/// Each grok step's fields in `plan`, by step id, spelled as a declaration spells them.
fn parsed_fields(plan: &Plan) -> BTreeMap<String, Vec<config_file::FieldDto>> {
    let mut out = BTreeMap::new();
    for i in &plan.instrs {
        if let plan::compile::Op::Call {
            outputs,
            call: plan::compile::Call::Parse { kind, .. },
            ..
        } = &i.op
            && matches!(kind, plan::config::ParserKind::Grok(_))
            && let Some(step) = plan.step_ids.get(i.function)
        {
            let field = |o: &plan::compile::Output| config_file::FieldDto {
                name: o.name.clone(),
                ty: type_dto(&o.ty, o.time_source.as_ref()),
            };
            out.insert(step.clone(), outputs.iter().map(field).collect());
        }
    }
    out
}

/// `ty` spelled as a declaration spells it, a `datetime` with the format it is read by.
fn type_dto(ty: &DataType, time_source: Option<&plan::config::TimeSource>) -> config_file::DataTypeDto {
    match time_source {
        Some(plan::config::TimeSource::Format(format)) => {
            config_file::DataTypeDto::Compound(config_file::CompoundTypeDto::DateTime { format: format.clone() })
        }
        _ => config_file::DataTypeDto::Scalar(ty.to_string()),
    }
}

/// The rows and fields of `batch` that `cut` names, as a sample holds them: each row as a capture takes it, typed as
/// `plan` finished it. In row order.
fn as_sample(
    plan: &Plan,
    tag_field: &str,
    batch: &Batch,
    rows: &[plan::output::PreviewRow],
    cut: &ShownCut,
    made: &[(crate::heartbeat::CaptureColumn, serde_json::Value)],
) -> crate::heartbeat::CaptureBatch {
    let finished = crate::worker::capture::rows::Finished::of(plan, tag_field);
    let mut taken = Vec::new();
    for shown in rows.iter().filter(|r| cut.rows.contains(&r.row)) {
        let Some(doc) = &shown.json else {
            continue;
        };
        let document: serde_json::Value = serde_json::from_slice(doc).expect("serializer produced valid JSON");
        let mut object = match &cut.fields {
            Some(fields) => config_file::kept(&document, fields),
            None => document.as_object().cloned().unwrap_or_default(),
        };
        // A `__` field is the plan's, which `finished` reads from the batch.
        object.retain(|key, _| !tree::is_internal(key));
        let (columns, row) = finished.row(batch, shown.row as usize, object);
        taken.push(crate::heartbeat::CaptureBatch {
            columns,
            rows: vec![row],
        });
    }
    let mut table = config_file::sample_table(&taken);
    // The fields on screen, and no others: a field the pipeline writes but no row shown holds is not one. How the
    // output was made stands in for how its input was captured.
    let holds = |i: usize| table.rows.iter().any(|row| !row.values[i].is_null());
    let keep: Vec<bool> = (table.columns.iter().enumerate())
        .map(|(i, c)| {
            !c.name.starts_with("__capture.")
                && (cut.fields.as_ref().is_none_or(|f| f.iter().any(|f| under(f, &c.name)))
                    || (!tree::is_internal(&c.name) && holds(i)))
        })
        .collect();
    table.keep_columns(&keep);
    // A `__` column can hold an object, as `__source.headers` does, whose leaves show as fields of their own.
    if let Some(fields) = &cut.fields {
        for (i, column) in table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| tree::is_internal(&c.name))
        {
            for row in &mut table.rows {
                row.values[i] = config_file::kept_under(&row.values[i], &column.name, fields).unwrap_or_default();
            }
        }
    }
    for (column, value) in made {
        table.columns.push(column.clone());
        table.rows.iter_mut().for_each(|row| row.values.push(value.clone()));
    }
    table
}

/// The schemas the pipeline produces (`schema::check`) as `record`, the fields `plan` writes, breaks them, in three
/// lists. The first warns of each field the record holds at a type a schema gives otherwise, at the step that wrote
/// it, or at `first` where the source gave it, and of each field a schema requires and the record lacks, at no step.
/// The second holds the fix for each of those warnings that a declaration of its field answers. The third holds every
/// field the schemas require or recommend and the record lacks; a field only recommended is in this list and has no
/// warning in the first.
fn schema_warnings(
    produces: &[Arc<Schema>],
    plan: &Plan,
    record: &DataType,
    first: Option<FunctionId>,
) -> (Vec<CompileError>, Vec<SchemaFix>, Vec<crate::schema::Missing>) {
    let findings = crate::schema::check(produces, record);
    let mut fixes = Vec::new();
    let warned = crate::schema::told(produces, &findings)
        .into_iter()
        .filter(|t| t.breaks)
        .map(|t| {
            let at = (t.keys.as_ref()).and_then(|keys| plan::dictionary::writer(plan, keys).or(first));
            let warning = CompileError::new(at, t.message);
            if let Some(path) = t.keys.map(|keys| keys.join("."))
                && let Some(ty) = crate::schema::read_as(produces, &path)
            {
                fixes.push(SchemaFix {
                    message: warning.message.clone(),
                    path,
                    ty: type_dto(&ty, None),
                });
            }
            warning
        })
        .collect();
    (warned, fixes, crate::schema::missing(produces, &findings))
}

/// Each description `plan` gives a field: the step's id, the field's path and the text.
fn column_descriptions(plan: &Plan) -> Vec<(String, String, String)> {
    (plan.column_descriptions.iter())
        .filter_map(|(path, (step, text))| Some((plan.step_ids.get(*step)?.clone(), path.clone(), text.clone())))
        .collect()
}

/// Each column that a step of `plan` names in `__destination.sortOrder`: the step's id, the column, and its type where
/// a Delta table's files have no lowest or highest value for it.
fn sort_columns(plan: &Plan) -> Vec<(String, String, Option<String>)> {
    (plan.listed_columns.iter())
        .filter(|(_, list, _)| *list == ColumnList::SortOrder)
        .filter_map(|(step, list, name)| {
            // `primitive` takes only the type of a column that a sort order can name.
            let unbounded = (column_type(plan, name).flatten())
                .filter(|_| column_misfit(plan, *list, name).is_none())
                .filter(|ty| !schema::has_bounds(schema::primitive(ty)));
            Some((
                plan.step_ids.get(*step)?.clone(),
                name.clone(),
                unbounded.map(|ty| ty.spell().to_string()),
            ))
        })
        .collect()
}

/// The fewest records that must have a field before `suggested_columns` judges it by its values.
const SUGGESTION_SAMPLE: usize = 20;

/// The text and whole-number fields of `plan`'s record that are worth naming in `list`, by the values in `rows`: for
/// bloom filters, those that people are likely to search by one exact value, and for a sort order, those that a table
/// can be sorted by to let a filter skip files. Empty where the pipeline sets the list itself.
fn suggested_columns<'a>(
    plan: &Plan,
    list: ColumnList,
    rows: impl Iterator<Item = &'a serde_json::Value> + Clone,
) -> Vec<String> {
    if plan.column_list_slots[list as usize].is_some() {
        return Vec::new();
    }
    let worth_one = |name: &str| {
        let value = |row: &'a serde_json::Value| {
            let held = plan::tree::segments(name).try_fold(row, |at, key| at.get(key.as_ref()))?;
            let text = match held {
                serde_json::Value::String(text) => text.clone(),
                serde_json::Value::Number(number) => number.to_string(),
                _ => return None,
            };
            Some(text).filter(|text| !text.is_empty())
        };
        let values: Vec<String> = rows.clone().filter_map(value).collect();
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for value in &values {
            *counts.entry(value).or_default() += 1;
        }
        // This leaves out sentences and JSON, such as a raw record.
        let one_word = values
            .iter()
            .all(|v| !v.contains(|c: char| c.is_whitespace() || c == '"'));
        values.len() >= SUGGESTION_SAMPLE
            && match list {
                // A filter lets a reader skip nothing for a value that most of a file's row groups contain, so the
                // values must vary. An address qualifies even when the sample has few different ones.
                ColumnList::BloomFilters => {
                    values.iter().all(|v| v.parse::<std::net::IpAddr>().is_ok())
                        || (counts.len() * 2 >= values.len() && one_word)
                }
                // Sorted rows with one value fill as many of the files as their share of the table, and a filter on
                // that value reads all of those.
                ColumnList::SortOrder => counts.values().all(|n| n * 2 <= values.len()) && one_word,
            }
    };
    (plan.tree.without_internal().leaves().into_iter())
        .filter(|(_, slot)| matches!(plan.slot_layout[*slot], DataType::Str | DataType::I64))
        .map(|(place, _)| place.to_string())
        .filter(|name| plan::compile::column_misfit(plan, list, name).is_none() && worth_one(name))
        .collect()
}

/// Adds to `found` the name of each field in `value` whose text is longer than its Elasticsearch mapping indexes.
/// `mapping` is that mapping, and `keys` is where `value` is in the record. A field that `mapped` names is left out,
/// because its author chose its mapping.
fn find_long_text(
    value: &serde_json::Value,
    mapping: &serde_json::Value,
    keys: &mut Vec<String>,
    mapped: &crate::io::elastic_mapping::Mapped,
    found: &mut BTreeSet<String>,
) {
    use serde_json::Value;
    match value {
        Value::Array(items) => {
            for item in items {
                find_long_text(item, mapping, keys, mapped, found);
            }
        }
        Value::Object(fields) => {
            for (key, value) in fields {
                if let Some(mapping) = mapping["properties"].get(key) {
                    keys.push(key.clone());
                    find_long_text(value, mapping, keys, mapped, found);
                    keys.pop();
                }
            }
        }
        Value::String(text) => {
            // Elasticsearch counts the length in UTF-16 units, not characters.
            let long = |limit| text.encode_utf16().count() as u64 > limit;
            let path = keys.join(".");
            if mapping["ignore_above"].as_u64().is_some_and(long) && !mapped.contains_key(path.as_str()) {
                found.insert(path);
            }
        }
        _ => {}
    }
}

/// Clear every `reuse` that would hand away what `touched` reads after the run: a binding of a name, and the rows that
/// reach a step. Other temporaries are still reused.
fn keep_bindings(plan: &mut Plan) {
    let named = (plan.provenance.iter()).filter(|o| o.place.is_some()).map(|o| o.slot);
    let reached = plan.steps.iter().filter_map(|(_, before, _)| before.rows);
    let kept: HashSet<SlotId> = named.chain(reached).collect();
    for instr in &mut plan.instrs {
        if instr.reuse.is_some_and(|s| kept.contains(&s)) {
            instr.reuse = None;
        }
    }
}

/// What each step did to each row, read from a run of a plan `keep_bindings` kept: a step changed a name on a row that
/// reached it where the value after the step differs from the one before. A value is compared whole, so a step that
/// changes one field of an object changed the object. Which step dropped each row, the run noted (`Ctx::noting_drops`).
struct Touched {
    /// Per row, each name a step changed, with the step, in the order they ran.
    changed: Vec<Vec<(Place, FunctionId)>>,
    dropped_by: Vec<Option<FunctionId>>,
}

fn touched(plan: &Plan, batch: &Batch, dropped_by: Vec<Option<FunctionId>>) -> Touched {
    let rows = batch.rows();
    let mut changed = vec![Vec::new(); rows];
    let written = plan.steps.iter().flat_map(|(step, before, after)| {
        let was: HashMap<Place, SlotId> = before.tree.leaves().into_iter().collect();
        let now = after.leaves().into_iter();
        now.filter_map(move |(place, slot)| {
            let was = was.get(&place).copied();
            (was != Some(slot)).then_some((*step, before.rows, place, was, slot))
        })
    });
    for (step, reached, place, before, slot) in written {
        let now = batch.peek(slot);
        let differs = match before.map(|s| batch.peek(s)) {
            // A first binding changed the rows it gives a value. An object's every row is one.
            None if !matches!(now.data_type(), DataType::Struct(..)) => {
                (0..rows).map(|row| now.is_valid(row)).collect()
            }
            None => vec![true; rows],
            Some(was)
                if was.data_type() == now.data_type()
                    && !matches!(
                        now.data_type(),
                        DataType::Null | DataType::Array(_) | DataType::Struct(..) | DataType::Variant
                    ) =>
            {
                (0..rows)
                    .map(|row| match (elem_at(was, row), elem_at(now, row)) {
                        (Some(was), Some(now)) => elem_cmp(&was, &now).is_ne(),
                        (was, now) => was.is_some() != now.is_some(),
                    })
                    .collect()
            }
            Some(was) => {
                // Unclaimed fields serialize as an object's own keys, under no name.
                let at = match place {
                    Place::Unclaimed(_) => Place::Unclaimed(String::new()),
                    Place::Leaf(_) => "v".into(),
                };
                let (was, now) = (
                    RecordView::from_places([(at.clone(), was)]),
                    RecordView::from_places([(at, now)]),
                );
                (0..rows).map(|row| was.row(row) != now.row(row)).collect()
            }
        };
        let ran = |row| reached.is_none_or(|rows| matches!(elem_at(batch.peek(rows), row), Some(Elem::Bool(true))));
        for (row, _) in differs.into_iter().enumerate().filter(|(_, differs)| *differs) {
            if ran(row) {
                changed[row].push((place.clone(), step));
            }
        }
    }
    Touched { changed, dropped_by }
}

/// `touched` written onto `rows`, each name spread over the leaves of the row at it as the editor names them, and each
/// step named by the step of the pipeline it is in: a called pipeline's steps by the call (`calls_of`).
fn attribute(calls: &HashMap<String, String>, plan: &Plan, touched: Touched, rows: &mut [(RowOut, bool)]) {
    let step = |f: FunctionId| {
        let id = plan.step_ids.get(f)?;
        Some(calls.get(id).unwrap_or(id).clone())
    };
    let claimed: HashSet<Place> = plan.tree.leaves().into_iter().map(|(place, _)| place).collect();
    for ((row, _), (changed, dropped)) in rows.iter_mut().zip(touched.changed.into_iter().zip(touched.dropped_by)) {
        row.dropped_by = dropped.and_then(step);
        let Some(json) = &row.json else {
            continue;
        };
        let leaves = leaves(json);
        let mut steps: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (place, f) in changed {
            let Some(id) = step(f) else {
                continue;
            };
            let (prefix, unclaimed) = (place.name(), matches!(place, Place::Unclaimed(_)));
            let at = leaves
                .range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
                .take_while(|leaf| leaf.starts_with(prefix))
                .filter(|leaf| under(leaf, prefix) && !(unclaimed && claimed.contains(&Place::from(leaf))));
            for leaf in at {
                let ids = steps.entry(leaf.clone()).or_default();
                if ids.last() != Some(&id) {
                    ids.push(id.clone());
                }
            }
        }
        row.steps = (!steps.is_empty()).then_some(steps);
    }
}

/// Whether `leaf` is `name` or a leaf of the object at it. `""` is the record.
fn under(leaf: &str, name: &str) -> bool {
    name.is_empty()
        || leaf
            .strip_prefix(name)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('.') || rest.starts_with('['))
}

/// Each step a `call` of the pipeline with id `pipeline` (or of the first) brought in, by the call's id.
fn calls_of(config: &serde_json::Value, pipeline: Option<&str>) -> Option<HashMap<String, String>> {
    let pipelines = config["pipelines"].as_array()?;
    let own = match pipeline {
        Some(id) => pipelines.iter().find(|p| p["id"] == id)?,
        None => pipelines.first()?,
    };
    let mut calls = HashMap::new();
    let mut walk = vec![(own["steps"].as_array()?.clone(), None::<String>)];
    while let Some((steps, call)) = walk.pop() {
        for step in steps {
            let id = step["id"].as_str().unwrap_or_default().to_string();
            if let Some(call) = &call {
                calls.insert(id.clone(), call.clone());
            }
            let by = call.clone().unwrap_or(id);
            if step["type"] == CALL {
                let callee = pipelines.iter().find(|p| p["id"] == step["pipeline"]);
                if let Some(steps) = callee.and_then(|p| p["steps"].as_array()) {
                    walk.push((steps.clone(), Some(by)));
                }
            } else {
                for branch in ["then", "else"] {
                    if let Some(steps) = step[branch].as_array() {
                        walk.push((steps.clone(), call.clone()));
                    }
                }
            }
        }
    }
    Some(calls)
}

const CALL: &str = "call";

/// A record's leaves by name, as the editor names them. An empty object or an array is one leaf, as the editor draws
/// it.
fn leaves(record: &serde_json::Value) -> BTreeSet<String> {
    fn walk(value: &serde_json::Value, path: &mut String, into: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(object) if !object.is_empty() => {
                for (key, value) in object {
                    let len = path.len();
                    plan::tree::push_key(path, key);
                    walk(value, path, into);
                    path.truncate(len);
                }
            }
            _ if !path.is_empty() => {
                into.insert(path.clone());
            }
            _ => {}
        }
    }
    let mut into = BTreeSet::new();
    walk(record, &mut String::new(), &mut into);
    into
}

/// What one test made of the config on a branch.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TestResult {
    pub id: String,
    pub name: String,
    /// `None` for an end-to-end test, which names no pipeline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
    /// The sample it runs over; `None` when the test itself could not be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample: Option<String>,
    /// Which area this ran in -- ids are unique only within an area, the same collision
    /// `AreaTestSummary`'s doc names.
    pub area: String,
    /// Absent when the run could not happen at all -- a sample that is gone, a pipeline that does not compile.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Verdict>,
    /// Why there is no verdict. A test that could not run is not a test that failed, and is not reported as one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Run `test` and compare it against what it locked. `pipeline` is the discriminant: `Some` runs the pipeline
/// preview over the sample, `None` routes the sample by its source (the route preview) instead.
/// `sample` is the test's sample as the branch holds it, `None` when the branch has none by that id.
pub fn run_test(
    test: &config_file::TestDto,
    scope: &str,
    config: &str,
    sample: Result<Option<config_file::SampleDto>, String>,
    declared_at: &config_file::DeclaredAt,
) -> TestResult {
    let mut result = TestResult {
        id: test.id.clone(),
        name: test.name.clone(),
        pipeline: test.pipeline.clone(),
        sample: Some(test.sample.clone()),
        area: scope.to_string(),
        verdict: None,
        error: None,
    };
    match run_made(test.pipeline.as_deref(), &test.sample, config, sample, declared_at) {
        Ok((rows_in, run)) => result.verdict = Some(config_file::compare(test, rows_in, &run)),
        Err(message) => result.error = Some(message),
    }
    result
}

/// What locking `lock` holds: the same run [`run_test`] compares, so a test passes the moment it is locked. `sample`
/// is as [`run_test`] takes it.
pub fn lock_test(
    lock: &config_file::Lock,
    config: &str,
    sample: Result<Option<config_file::SampleDto>, String>,
    declared_at: &config_file::DeclaredAt,
) -> Result<config_file::Locked, String> {
    let (rows_in, run) = run_made(lock.pipeline.as_deref(), &lock.sample, config, sample, declared_at)?;
    Ok(lock.locked(rows_in, &run))
}

/// How many records the sample `sample_id` holds, and what a test's run over it makes: `pipeline`'s preview, or with
/// none the route preview.
fn run_made(
    pipeline: Option<&str>,
    sample_id: &str,
    config: &str,
    sample: Result<Option<config_file::SampleDto>, String>,
    declared_at: &config_file::DeclaredAt,
) -> Result<(usize, config_file::Run), String> {
    let sample =
        sample?.ok_or_else(|| format!("this test runs over the sample {sample_id:?}, which is not on this branch"))?;
    let rows_in = sample.table.rows.len();
    let run = match pipeline {
        Some(pipeline) => run_pipeline_actual(pipeline, config, declared_at.clone(), &sample.table),
        None => run_route_actual(config, declared_at.clone(), sample),
    }?;
    Ok((rows_in, run))
}

/// A pipeline test's run: the pipeline preview over the sample's records, as the editor shows it, its `__` fields too,
/// each field typed as its dictionary types it.
pub fn run_pipeline_actual(
    pipeline: &str,
    config: &str,
    declared_at: config_file::DeclaredAt,
    table: &crate::heartbeat::CaptureBatch,
) -> Result<config_file::Run, String> {
    let previewed = run_preview(
        PreviewRequest {
            config: config.to_string(),
            pipeline: Some(pipeline.to_string()),
            sample: None,
            show_internal: true,
            filter: None,
            attribution: false,
            stops_early: false,
            as_sample: None,
            dictionary: true,
            test: None,
            locked: None,
        },
        declared_at,
        table,
    );
    if let Some(why) = previewed.why_failed() {
        return Err(why);
    }
    let types = (previewed.body.dictionary.and_then(|d| d.sampled))
        .map(|d| d.fields.into_iter().collect())
        .unwrap_or_default();
    let made = (previewed.body.rows.into_iter())
        .map(|r| config_file::Made {
            row: r.row as usize,
            document: r.json,
            sent: None,
        })
        .collect();
    Ok(config_file::Run { made, types })
}

/// An end-to-end test's run: the route preview over the sample, as [`route_run`] holds it.
pub fn run_route_actual(
    config: &str,
    declared_at: config_file::DeclaredAt,
    sample: config_file::SampleDto,
) -> Result<config_file::Run, String> {
    let previewed = run_route_preview(config, sample, declared_at).map_err(|refusal| refusal.message())?;
    route_run(&previewed)
}

/// What a route preview made, as an end-to-end test compares it: per record, per route that carried it, per document,
/// each document with where it went, and each field typed as its JSON spells it. A record that made no document is one entry
/// making none, so a test can check that too.
pub fn route_run(resp: &RoutePreview) -> Result<config_file::Run, String> {
    if let Some(row) = resp.rows.iter().find(|r| r.refused.is_some()) {
        return Err(format!(
            "record {}: {}",
            row.row,
            row.refused
                .as_deref()
                .unwrap_or("asked for more memory than a preview may hold")
        ));
    }

    let mut made = Vec::new();
    for row in &resp.rows {
        let before = made.len();
        for through in &row.through {
            let name = |names: &[String]| names.get(through.route).cloned().unwrap_or_default();
            for doc in &through.documents {
                let destinations: Vec<String> = doc
                    .destinations
                    .iter()
                    .map(|d| resp.destination_names.get(d).cloned().unwrap_or_else(|| d.to_string()))
                    .collect();
                made.push(config_file::Made {
                    row: row.row,
                    document: Some(serde_json::from_str(&doc.document).expect("route preview produced valid JSON")),
                    sent: Some(config_file::Sent {
                        pipeline: name(&resp.route_pipeline_ids),
                        route: name(&resp.route_ids),
                        destinations,
                    }),
                });
            }
        }
        if made.len() == before {
            made.push(config_file::Made {
                row: row.row,
                document: None,
                sent: None,
            });
        }
    }
    // A document is sent as JSON, so its types are what its JSON says, as a destination reads it.
    let open = DataType::Struct(Default::default(), true);
    let sent = plan::dictionary::with_sample(&open, made.iter().filter_map(|m| m.document.as_ref()));
    let types = plan::dictionary::fields(&sent).into_iter().collect();
    Ok(config_file::Run { made, types })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bundle whose pipeline sets `u` and `n` and then has a step `s`, routed from a Kafka source with a condition and
    /// a `when` being typed. A second pipeline sets `u` and `n` of other types, and both routes deliver to `both`.
    const BUNDLE: &str = r#"{"version":1,
        "sources":[{"id":"in","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"}],
        "destinations":[{"id":"out","type":"kafka","brokers":"b:9092","defaultTopic":"t"},
            {"id":"both","type":"kafka","brokers":"b:9092","defaultTopic":"t"}],
        "pipelines":[{"id":"p","name":"P","steps":[
            {"id":"u","type":"code","body":"u = parseUrl(_raw); n = 1;"},
            {"id":"s","type":"code","body":"x = 1;"}]},
            {"id":"q","name":"Q","steps":[{"id":"v","type":"code","body":"u = {path: \"/\", seen: true}; n = 1.5;"}]}],
        "routes":[{"id":"r","source":"in","pipeline":"p","condition":"_raw.","deliver":[{"when":"n.","to":["out","both"]}]},
            {"id":"r2","source":"in","pipeline":"q","deliver":[{"to":["both"]}]}]}"#;

    /// `BUNDLE` without the condition and the `when` being typed: a destination's filter compiles over the whole
    /// topology, which compiles only once they are written.
    fn compiling() -> String {
        BUNDLE
            .replace(r#""condition":"_raw.","#, "")
            .replace(r#""when":"n.","#, "")
    }

    /// The schemas `producing` declares: `stamped`, of a `@timestamp`, and `login`, which requires `time` and `user`.
    const SCHEMAS: &str = r#""schemas":[
        {"id":"stamped","title":"Stamped","fields":[{"field":"@timestamp","type":"datetime"}]},
        {"id":"login","title":"Login","fields":[
            {"field":"time","type":"i64","requirement":"required"},
            {"field":"user","type":"{...}","requirement":"required"},
            {"field":"user.name","type":"str"}]}],"#;

    /// `compiling`, declaring `SCHEMAS`, its pipeline producing `schemas`.
    fn producing(schemas: &str) -> String {
        compiling()
            .replacen(r#"{"version":1,"#, &format!(r#"{{"version":1,{SCHEMAS}"#), 1)
            .replace(
                r#""id":"p","name":"P","#,
                &format!(r#""id":"p","name":"P","produces":{schemas},"#),
            )
    }

    fn cells(table: &crate::heartbeat::CaptureBatch, row: usize) -> crate::io::Cells<'_> {
        crate::io::Cells {
            columns: &table.columns,
            row: &table.rows[row],
        }
    }

    /// What row `row` of `table` holds at `path`, null where it holds nothing.
    fn cell(table: &crate::heartbeat::CaptureBatch, row: usize, path: &str) -> serde_json::Value {
        let held = cells(table, row).of(&plan::fields::Entry::Field(path.to_string().into()), &[]);
        held.unwrap().map(|v| v.into_owned()).unwrap_or_default()
    }

    fn warnings_of(config: String, columns: &[crate::heartbeat::CaptureColumn]) -> Vec<(Option<String>, String)> {
        (previewed(config, columns).warnings.iter())
            .map(|w| (w.step.clone(), w.message.clone()))
            .collect()
    }

    fn previewed(config: String, columns: &[crate::heartbeat::CaptureColumn]) -> Preview {
        let table = crate::heartbeat::CaptureBatch {
            columns: columns.to_vec(),
            rows: Vec::new(),
        };
        previewed_over(config, &table)
    }

    fn previewed_over(config: String, table: &crate::heartbeat::CaptureBatch) -> Preview {
        run_preview(
            PreviewRequest {
                config,
                pipeline: Some("p".into()),
                sample: None,
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: true,
                test: None,
                locked: None,
            },
            Default::default(),
            table,
        )
        .body
    }

    #[test]
    fn a_pipeline_the_config_lacks_is_named_in_the_refusal() {
        let refused = |pipelines: serde_json::Value, pipeline: Option<&str>| {
            let config = serde_json::json!({"version": 1, "pipelines": pipelines}).to_string();
            let asked = serde_json::json!({"config": config, "pipeline": pipeline});
            let table = crate::heartbeat::CaptureBatch::pasted(Vec::new());
            let answer = run_preview(serde_json::from_value(asked).unwrap(), Default::default(), &table);
            assert_eq!(answer.body.stage, Some("config"));
            answer.errors[0].message.clone()
        };
        let one = serde_json::json!([{"id": "p", "name": "P", "steps": []}]);
        assert_eq!(refused(one, Some("nope")), r#"this config has no pipeline "nope""#);
        assert_eq!(
            refused(serde_json::json!([]), None),
            "this config has no pipelines to run"
        );
    }

    /// The fields `code` makes of `n` that a preview over `records` numbered records suggests bloom filters for.
    fn filters_suggested(records: usize, code: &str) -> Vec<String> {
        previewed_numbers(records, code).bloom_filters
    }

    /// The fields, made by `code` from `n`, that a preview over `records` records numbered from 0 suggests sorting a table
    /// by.
    fn sort_suggested(records: usize, code: &str) -> Vec<String> {
        previewed_numbers(records, code).sort_fields
    }

    /// A preview over `records` records numbered from 0 in `n`, which `code` runs on.
    fn previewed_numbers(records: usize, code: &str) -> Preview {
        let config = serde_json::json!({"version": 1, "pipelines": [{"id": "p", "name": "P", "steps": [
            {"id": "read", "type": "parser", "input": "_raw", "kind": {"type": "json"},
             "declared": [{"name": "n", "type": "i64"}]},
            {"id": "write", "type": "code", "body": code},
        ]}]});
        let raw = |n: usize| serde_json::from_value(serde_json::json!({"_raw": format!(r#"{{"n":{n}}}"#)})).unwrap();
        let table = crate::heartbeat::CaptureBatch::pasted((0..records).map(raw).collect());
        let preview = previewed_over(config.to_string(), &table);
        assert_eq!(preview.stage, None);
        assert_eq!(preview.rows.len(), records);
        preview
    }

    #[test]
    fn a_sort_order_is_suggested_of_words_and_whole_numbers_that_no_one_value_fills() {
        let suggested = |value: &str| sort_suggested(20, &format!("x = {value};")).contains(&"x".to_string());
        assert!(
            suggested(r#"`host${n % 3}`"#),
            "few values, each in about a third of the records"
        );
        assert!(
            suggested(r#"n < 10 ? "a" : `b${n}`"#),
            "one value in half of the records"
        );
        assert!(!suggested(r#"n < 11 ? "a" : `b${n}`"#), "one value in more than half");
        assert!(!suggested(r#""10.0.0.1""#), "one address");
        assert!(suggested("n % 3"), "a whole number");
        assert!(!suggested("n + 0.5"), "a number with a fraction");
        assert!(!suggested(r#"`user ${n}`"#), "more than one word");
        assert!(!suggested("n % 3 == 0"), "true or false");
    }

    #[test]
    fn a_sort_order_is_suggested_by_the_records_that_hold_a_field_once_there_are_enough() {
        let code = r#"if (n < 20) { host = `h${n % 4}`; } if (n < 19) { rare = `r${n}`; }
            host: str = host; rare: str = rare;"#;
        assert_eq!(sort_suggested(40, code), ["host", "n"]);
    }

    #[test]
    fn a_pipeline_that_sets_its_own_sort_order_is_suggested_none() {
        for own in [r#" = ["n"]"#, " = [] as array<str>"] {
            let preview = previewed_numbers(20, &format!("__destination.sortOrder{own};"));
            assert_eq!(preview.sort_fields, Vec::<String>::new(), "{own}");
            assert_eq!(preview.bloom_filters, ["n"], "{own}");
        }
    }

    #[test]
    fn bloom_filters_are_suggested_for_addresses_and_for_words_that_vary() {
        let suggested = |value: &str| filters_suggested(20, &format!("x = {value};")).contains(&"x".to_string());
        assert!(suggested(r#"`user${n}`"#), "one word that differs in each record");
        assert!(suggested(r#"`user${n % 10}`"#), "half of the values differ");
        assert!(!suggested(r#"`user${n % 9}`"#), "fewer than half differ");
        assert!(suggested(r#"`10.0.0.${n % 2}`"#), "an address, however few there are");
        assert!(suggested(r#""2001:db8::1""#), "an IPv6 address");
        assert!(!suggested(r#"`user ${n}`"#), "more than one word");
        assert!(!suggested(r#"`{"n":${n}}`"#), "JSON");
        assert!(suggested(r#"`${n}`"#), "text that holds numbers");
        assert!(suggested("n"), "a whole number that differs in each record");
        assert!(
            suggested("n + 9007199254740993"),
            "a whole number too large for JavaScript"
        );
        assert!(!suggested("n % 9"), "a whole number of which fewer than half differ");
        assert!(!suggested("n + 0.5"), "a number with a fraction");
        assert!(!suggested("[`user${n}`]"), "an array");
        assert!(!suggested(r#""""#), "no text");
    }

    #[test]
    fn bloom_filters_are_suggested_by_the_records_that_hold_a_field_once_there_are_enough() {
        let code = r#"source.ip = `10.0.0.${n}`; if (n < 20) { user = `u${n}`; } if (n < 19) { rare = `r${n}`; }
            user: str = user; rare: str = rare;"#;
        assert_eq!(filters_suggested(40, code), ["n", "source.ip", "user"]);
    }

    #[test]
    fn each_column_description_comes_back_with_the_step_that_gives_it() {
        let config = serde_json::json!({"version": 1, "pipelines": [{"id": "p", "name": "P", "steps": [
            {"id": "first", "type": "code",
             "body": r#"n = 1; user.name = "u"; __destination.columnDescriptions = { n: "old", user: { name: "Who" } };"#},
            {"id": "last", "type": "eval",
             "assignments": [{"target": "__destination.columnDescriptions.n", "expr": "\"new\""}]},
        ]}]});
        let preview = previewed_over(config.to_string(), &crate::heartbeat::CaptureBatch::pasted(vec![]));
        assert_eq!(preview.stage, None);
        assert_eq!(
            serde_json::json!(preview.column_descriptions),
            serde_json::json!([["last", "n", "new"], ["first", "user.name", "Who"]])
        );
    }

    /// The columns come back whether or not there are records, and bloom filter columns are left out. Only a `bool` or
    /// `bytes` column comes with its type.
    #[test]
    fn each_sort_column_comes_back_with_its_step() {
        let config = serde_json::json!({"version": 1, "pipelines": [{"id": "p", "name": "P", "steps": [
            {"id": "write", "type": "code",
             "body": r#"seen = { ok: true, hash: "x" as bytes }; n = 1; user = "u";"#},
            {"id": "sort", "type": "code",
             "body": r#"__destination.sortOrder = ["n", "seen.ok", "seen.hash"]; __destination.bloomFilters = ["user"];"#},
        ]}]});
        let record = serde_json::from_value(serde_json::json!({"_raw": "x"})).unwrap();
        for rows in [vec![], vec![record]] {
            let preview = previewed_over(config.to_string(), &crate::heartbeat::CaptureBatch::pasted(rows));
            assert_eq!(preview.stage, None);
            assert_eq!(
                serde_json::json!(preview.sort_columns),
                serde_json::json!([
                    ["sort", "n", null],
                    ["sort", "seen.hash", "bytes"],
                    ["sort", "seen.ok", "bool"]
                ])
            );
        }
    }

    #[test]
    fn a_pipeline_that_sets_its_own_bloom_filters_is_suggested_none() {
        let written = "a = `u${n}`; b = `v${n}`;";
        assert_eq!(filters_suggested(20, written), ["a", "b", "n"]);
        for own in [r#" = ["a"]"#, " = [] as array<str>"] {
            let code = format!("{written} __destination.bloomFilters{own};");
            assert_eq!(filters_suggested(20, &code), Vec::<String>::new(), "{own}");
        }
    }

    #[test]
    fn text_past_what_a_keyword_indexes_is_told_where_no_schema_maps_it() {
        let config = producing(r#"["stamped"]"#)
            .replace(
                r#"{"field":"@timestamp","type":"datetime"}"#,
                r#"{"field":"chosen.text","type":"str","elasticsearch":{"type":"wildcard"}}"#,
            )
            .replace(
                r#""body":"x = 1;""#,
                r#""body":"let long = \"é\".repeat(1025); event.original = long; tags = [\"a\", long]; emoji = \"😀\".repeat(513); $[\"chosen.text\"] = long; $[\"host.name\"] = long; fits = \"é\".repeat(1024); events = [{message: \"a\"}, {message: long}];""#,
            );
        let row = serde_json::from_value(serde_json::json!({"_raw": "x"})).unwrap();
        let table = crate::heartbeat::CaptureBatch::pasted(vec![row]);
        assert_eq!(
            previewed_over(config, &table).long_text,
            ["emoji", "event.original", "events.message", "host.name", "tags"]
        );
    }

    #[test]
    fn the_fields_a_schema_requires_and_the_rows_lack_are_listed_with_their_types() {
        let missing = previewed(producing(r#"["login"]"#), &[]).missing;
        let time = missing.iter().find(|m| m.path == "time").unwrap();
        assert_eq!((time.written_as.as_str(), time.schema.as_str()), ("i64", "Login"));
        assert_eq!(missing.iter().find(|m| m.path == "user").unwrap().written_as, "{}");
        assert_eq!(missing.len(), 2, "{missing:?}");
    }

    #[test]
    fn the_fields_a_schema_recommends_and_the_rows_lack_are_told_apart_from_its_warnings() {
        let config = producing(r#"["login"]"#).replace(
            r#"{"field":"user.name","type":"str"}"#,
            r#"{"field":"user.name","type":"str"},{"field":"message","type":"str","requirement":"recommended"}"#,
        );
        let preview = previewed(config, &[]);
        assert_eq!(preview.schema_findings, 1, "{:?}", preview.warnings);
        let message = preview.missing.iter().find(|m| m.path == "message").unwrap();
        assert_eq!(message.requirement, crate::config_file::Requirement::Recommended);
    }

    /// Exports each field's mapping from the schemas the pipeline produces, over its type's own, when the type the
    /// pipeline writes can be indexed as it.
    #[test]
    fn the_exported_mapping_is_the_produced_schemas_where_the_written_type_fits() {
        let config = producing(r#"["stamped"]"#)
            .replace(
                r#"{"field":"@timestamp","type":"datetime"}"#,
                r#"{"field":"message","type":"str","elasticsearch":{"type":"match_only_text"}},
                   {"field":"n","type":"str","elasticsearch":{"type":"ip"}}"#,
            )
            .replace(r#""body":"x = 1;""#, r#""body":"message = \"hi\"; n = 1;""#);
        let preview = previewed(config, &[]);
        let properties = &preview.dictionary.unwrap().compiled.elasticsearch["mappings"]["properties"];
        assert_eq!(properties["message"], serde_json::json!({ "type": "match_only_text" }));
        // An i64 cannot be indexed as an ip, so `n` maps as its type does, and the schema check warns of it.
        assert_eq!(properties["n"], serde_json::json!({ "type": "long" }));
        assert_eq!(preview.schema_findings, 1, "{:?}", preview.warnings);
    }

    #[test]
    fn a_field_a_schema_types_otherwise_is_warned_at_the_step_that_wrote_it() {
        let body = r#""body":"$[\"@timestamp\"] = \"now\"; source = {ip: \"::1\"};""#;
        let config = producing(r#"["stamped"]"#).replace(r#""body":"x = 1;""#, body);
        assert_eq!(
            warnings_of(config, &[]),
            [(
                Some("s".to_string()),
                "`@timestamp` is str, but Stamped has it as datetime.".to_string()
            )]
        );
        // A pipeline that produces no schema is held to none.
        let config = compiling().replace(r#""body":"x = 1;""#, body);
        assert_eq!(warnings_of(config, &[]), []);
    }

    /// A grok step's fields come typed as the pipeline types them: a chosen type, else a produced schema's, else the
    /// pattern's.
    #[test]
    fn a_grok_steps_fields_come_as_the_pipeline_types_them() {
        let step = r#"{"id":"s","type":"parser","input":"_raw","kind":{"type":"grok",
            "patterns":["%{WORD:time} %{INT:n2} %{HTTPDATE:at} %{INT:took}"]},"declared":[{"name":"took","type":"f64"}]}"#;
        let config = producing(r#"["login"]"#).replace(r#"{"id":"s","type":"code","body":"x = 1;"}"#, step);
        let fields = &previewed(config, &[]).parsed_fields["s"];
        let at = serde_json::json!({"type": "datetime", "format": "%d/%b/%Y:%H:%M:%S %z"});
        assert_eq!(
            serde_json::to_value(fields).unwrap(),
            serde_json::json!([
                {"name": "time", "type": "i64"},
                {"name": "n2", "type": "i64"},
                {"name": "at", "type": at},
                {"name": "took", "type": "f64"}
            ])
        );
    }

    /// A field declared otherwise than a produced schema types it is warned of with the schema's type, which the
    /// declaration can take.
    #[test]
    fn a_warning_a_declared_type_answers_comes_with_that_type() {
        let step = r#"{"id":"s","type":"parser","input":"_raw","kind":{"type":"csv","delimiter":","},
            "declared":[{"name":"time","type":"str"},{"name":"host","type":"str"}]}"#;
        let config = producing(r#"["login"]"#).replace(r#"{"id":"s","type":"code","body":"x = 1;"}"#, step);
        let preview = previewed(config, &[]);
        let fixes: Vec<[String; 3]> = (preview.fixes.iter())
            .map(|f| [&f.message, &f.path, &serde_json::to_string(&f.ty).unwrap()].map(String::clone))
            .collect();
        assert_eq!(
            fixes,
            [["`time` is str, but Login has it as i64.", "time", r#""i64""#].map(String::from)]
        );
        assert!(
            preview.warnings.iter().any(|w| w.message == fixes[0][0]),
            "{:?}",
            preview.warnings
        );
    }

    #[test]
    fn a_field_the_source_gave_is_warned_at_the_first_step() {
        let column = |name: &str| crate::heartbeat::CaptureColumn {
            name: name.into(),
            ty: "str".into(),
        };
        let columns = [column("_raw"), column("@timestamp")];
        assert_eq!(
            warnings_of(producing(r#"["stamped"]"#), &columns),
            [(
                Some("u".to_string()),
                "`@timestamp` is str, but Stamped has it as datetime.".to_string()
            )]
        );
    }

    #[test]
    fn a_field_the_schema_requires_and_no_step_writes_is_warned_at_no_step() {
        let warned = warnings_of(producing(r#"["login"]"#), &[]);
        assert_eq!(
            warned,
            [(
                None,
                "Login requires `time` and `user`; the rows lack them.".to_string()
            )]
        );
    }

    /// What a sample keeps of the output: `fields` on `rows`.
    fn shown(fields: &[&str], rows: &[u32]) -> Option<ShownCut> {
        Some(ShownCut {
            fields: Some(fields.iter().map(|f| f.to_string()).collect()),
            rows: rows.to_vec(),
        })
    }

    /// The rows and fields on screen save as a sample, each typed as the pipeline writes it: a `__` field shown is
    /// kept, and a field not shown is not. Another pipeline's preview reads it under those types.
    #[test]
    fn the_rows_a_preview_shows_save_as_a_sample_typed_as_the_pipeline_writes_them() {
        let records = ["http://a/x", "http://b/y"]
            .map(|raw| serde_json::json!({ "_raw": raw }).as_object().unwrap().clone())
            .to_vec();
        let previewed = run_preview(
            PreviewRequest {
                config: compiling(),
                pipeline: Some("p".into()),
                sample: None,
                show_internal: true,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: shown(&["x", "u.path", "__source.bytes"], &[0]),
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &crate::heartbeat::CaptureBatch::pasted(records),
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        let sample = previewed.body.as_sample.unwrap();
        assert_eq!(sample.rows.len(), 1, "only the row shown");
        assert_eq!(cell(&sample, 0, "x"), serde_json::json!(1));
        assert_eq!(cell(&sample, 0, "u.path"), serde_json::json!("/x"));
        let x = sample.columns.iter().find(|c| c.name == "x").unwrap();
        assert_eq!(x.ty, "i64", "typed as the pipeline writes it");
        let named: Vec<_> = (sample.columns.iter())
            .map(|c| c.name.as_str())
            .filter(|name| !name.starts_with("__capture."))
            .collect();
        assert_eq!(named, ["u.path", "x", "__source.bytes"], "the fields shown");

        let meta = SourceMeta::of_columns(&sample.columns).unwrap();
        read_sample(&meta, &sample).expect("the sample reads back by its own columns");
    }

    /// The preview of pipeline `p`, its steps `steps`, over records whose `_raw` is each of `raws`, with attribution
    /// and the `__` fields shown.
    fn attributed(steps: &str, raws: &[&str]) -> Preview {
        let config = compiling().replace(
            r#"{"id":"u","type":"code","body":"u = parseUrl(_raw); n = 1;"},
            {"id":"s","type":"code","body":"x = 1;"}"#,
            steps,
        );
        let batch = crate::heartbeat::CaptureBatch {
            columns: vec![crate::heartbeat::CaptureColumn {
                name: "_raw".into(),
                ty: crate::core::column::DataType::Str.spell(),
            }],
            rows: (raws.iter())
                .map(|text| crate::heartbeat::CapturedRow {
                    values: vec![serde_json::json!(text)],
                    ..Default::default()
                })
                .collect(),
        };
        let previewed = run_preview(
            PreviewRequest {
                config,
                pipeline: Some("p".into()),
                sample: None,
                show_internal: true,
                filter: None,
                attribution: true,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &batch,
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        previewed.body
    }

    /// Attribution names the step each row left the pipeline by, a `drop()` inside a `try` included. A pipeline's own
    /// `__live` is a field like any other, and drops nothing.
    #[test]
    fn a_dropped_row_names_the_step_that_dropped_it() {
        let steps = r#"{"id":"a","type":"code","body":"if (_raw == \"a\") drop();"},
            {"id":"b","type":"code","body":"try { if (_raw == \"b\") { drop(); } x = 1; } catch { x = 2; }"},
            {"id":"c","type":"code","body":"__live = false;"}"#;
        let rows = attributed(steps, &["a", "b", "c"]).rows;
        let dropped: Vec<Option<&str>> = rows.iter().map(|r| r.dropped_by.as_deref()).collect();
        assert_eq!(dropped, [Some("a"), Some("b"), None]);
        let json = rows[2].json.as_ref().unwrap();
        assert_eq!(
            (&json["x"], &json["__live"]),
            (&serde_json::json!(1), &serde_json::json!(false))
        );
    }

    #[test]
    fn a_step_marks_a_field_of_any_type_only_on_the_rows_it_changed() {
        let fields = [
            ("flag", "_raw == \"a\"", "!flag"),
            ("count", "length(_raw)", "count + 1"),
            ("ratio", "length(_raw) * 1.5", "ratio + 1.0"),
            ("sign", "length(_raw) * 0.0", "-sign"),
            ("text", "_raw + \"x\"", "text + \"y\""),
            (
                "time",
                "parseTime(\"2026-01-0\" + toString(length(_raw)) + \"T00:00:00Z\")",
                "time + duration(1, \"d\")",
            ),
            ("span", "duration(length(_raw), \"s\")", "span + duration(1, \"s\")"),
            ("list", "[_raw]", "list.push(\"z\")"),
        ];
        for (name, first, other) in fields {
            let step = |id: &str, body: String| serde_json::json!({"id": id, "type": "code", "body": body}).to_string();
            let steps = [
                step("made", format!("{name} = {first};")),
                step("same", format!("{name} = _raw == \"b\" ? {name} : {name};")),
                step("other", format!("{name} = _raw == \"b\" ? {other} : {name};")),
                serde_json::json!({"id": "gate", "type": "if", "condition": "_raw == \"b\"", "then": [
                    {"id": "in_if", "type": "code", "body": format!("{name} = {other};")},
                ]})
                .to_string(),
                step("in_code", format!("if (_raw == \"b\") {{ {name} = {other}; }}")),
                step("dropped", format!("if (_raw == \"c\") {{ {name} = {other}; drop(); }}")),
            ];
            let rows = attributed(&steps.join(","), &["a", "b", "c"]).rows;
            let marked = |row: usize| {
                rows[row]
                    .steps
                    .as_ref()
                    .and_then(|s| s.get(name))
                    .cloned()
                    .unwrap_or_default()
            };
            assert_eq!(
                (marked(0), marked(1)),
                (
                    vec!["made".into()],
                    ["made", "other", "in_if", "in_code"].map(String::from).to_vec()
                ),
                "{name}"
            );
        }
    }

    /// The step that changed a field is named on a row still in the pipeline after a later step drops another.
    #[test]
    fn a_later_drop_leaves_the_steps_of_the_rows_it_keeps() {
        let steps = r#"{"id":"a","type":"code","body":"x = 1;"},
            {"id":"b","type":"code","body":"if (_raw == \"b\") { x = 2; }"},
            {"id":"c","type":"code","body":"if (_raw == \"a\") drop();"},
            {"id":"d","type":"code","body":"y = x;"},
            {"id":"e","type":"code","body":"if (_raw == \"c\") drop();"}"#;
        let rows = attributed(steps, &["a", "b", "c"]).rows;
        assert_eq!(rows[0].dropped_by.as_deref(), Some("c"));
        assert_eq!(rows[2].dropped_by.as_deref(), Some("e"));
        let steps = rows[1].steps.as_ref().expect("row 1 changed");
        assert_eq!(
            (&steps["x"], &steps["y"]),
            (&vec!["a".into(), "b".into()], &vec!["d".into()])
        );
    }

    /// A pipeline's own `__live` is compared with what it held before, as any field is, and never with the pipeline's
    /// mask, which is true on a row still in the pipeline: writing `true` still counts as a change.
    #[test]
    fn a_pipelines_own_live_is_attributed_like_any_field() {
        let steps = r#"{"id":"a","type":"code","body":"if (_raw == \"a\") drop();"},
            {"id":"b","type":"code","body":"__live = true;"}"#;
        let rows = attributed(steps, &["a", "b"]).rows;
        assert_eq!(rows[0].dropped_by.as_deref(), Some("a"));
        let steps = rows[1].steps.as_ref().expect("row 1 changed");
        assert_eq!(steps.get("__live").map(Vec::as_slice), Some(&["b".to_string()][..]));
    }

    /// An unroll numbers the rows afresh, so a drop after it is not attributed, and the preview still runs.
    #[test]
    fn a_drop_after_an_unroll_is_not_attributed() {
        let steps = r#"{"id":"a","type":"code","body":"a = [1, 2, 3]; unroll(a, true); if (a > 1) drop();"}"#;
        let rows = attributed(steps, &["x"]).rows;
        assert_eq!(rows.len(), 3, "{:?}", rows.iter().map(|r| &r.json).collect::<Vec<_>>());
        assert!(rows.iter().all(|r| r.dropped_by.is_none() && r.steps.is_none()));
    }

    /// A header shown saves as a sample, and a header not shown does not: `__source.headers` is one column whose
    /// leaves show as fields of their own.
    #[test]
    fn a_shown_header_saves_as_a_sample_and_a_hidden_one_does_not() {
        let column = |name: &str, ty: crate::core::column::DataType| crate::heartbeat::CaptureColumn {
            name: name.into(),
            ty: ty.spell(),
        };
        let batch = crate::heartbeat::CaptureBatch {
            columns: vec![
                column("_raw", crate::core::column::DataType::Str),
                column("__source.headers", crate::core::column::DataType::Variant),
            ],
            rows: vec![crate::heartbeat::CapturedRow {
                values: vec![
                    serde_json::json!("http://a/x"),
                    serde_json::json!({ "trace": "t1", "hidden": "h" }),
                ],
                ..Default::default()
            }],
        };
        let previewed = run_preview(
            PreviewRequest {
                config: compiling(),
                pipeline: Some("p".into()),
                sample: None,
                show_internal: true,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: shown(&["x", "__source.headers.trace"], &[0]),
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &batch,
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        let sample = previewed.body.as_sample.unwrap();
        assert_eq!(
            cell(&sample, 0, "__source.headers"),
            serde_json::json!({ "trace": "t1" })
        );
    }

    /// A Parser step's JSON or key-value parse converts a key a produced schema types as it lays it: a value that does not
    /// fit is null, and its row carries an exception. A key no schema types keeps what it arrived as, and so does every key of
    /// a parse in code.
    #[test]
    fn a_dynamic_parse_converts_the_keys_a_produced_schema_types() {
        let json = [r#"{"time":"42","user":{"name":7},"other":"5"}"#, r#"{"time":"soon"}"#];
        for (body, raws) in [
            (r#""kind":{"type":"json"}"#, json),
            (
                r#""kind":{"type":"keyValue","pairSep":" ","kvSep":"="}"#,
                ["time=42 user.name=7 other=5", "time=soon"],
            ),
            (r#""kind":{"type":"json"},"filter":"length(_raw) > 1""#, json),
            (r#""body":"$ := json(_raw);""#, json),
        ] {
            let parser = body.contains("kind");
            let step = match parser {
                true => format!(r#"{{"id":"s","type":"parser","input":"_raw",{body}}}"#),
                false => format!(r#"{{"id":"s","type":"code",{body}}}"#),
            };
            let config = producing(r#"["login"]"#).replace(r#"{"id":"s","type":"code","body":"x = 1;"}"#, &step);
            let records = raws
                .map(|raw| serde_json::json!({ "_raw": raw }).as_object().unwrap().clone())
                .to_vec();
            let previewed = run_preview(
                PreviewRequest {
                    config,
                    pipeline: Some("p".into()),
                    sample: None,
                    show_internal: false,
                    filter: None,
                    attribution: false,
                    stops_early: false,
                    as_sample: shown(&["time", "user.name", "other"], &[0, 1]),
                    dictionary: false,
                    test: None,
                    locked: None,
                },
                Default::default(),
                &crate::heartbeat::CaptureBatch::pasted(records),
            );
            let errors: Vec<_> = previewed.errors.iter().map(|e| &e.message).collect();
            assert!(previewed.succeeded(), "{body}: {errors:?}");
            let rows = serde_json::to_value(&previewed.body.rows).unwrap();
            let refused = rows[1]["exceptions"].as_array().unwrap().iter().any(|e| {
                e["message"]
                    .as_str()
                    .unwrap()
                    .contains(r#"time is "soon", which could not convert to i64"#)
            });
            assert_eq!(refused, parser, "{body}: {}", rows[1]["exceptions"]);
            let sample = previewed.body.as_sample.unwrap();
            let first = |path: &str| cell(&sample, 0, path);
            // Only the schemas make `time` an i64 and `user.name` a string.
            let (time, name) = match parser {
                true => (serde_json::json!(42), serde_json::json!("7")),
                false => (serde_json::json!("42"), serde_json::json!(7)),
            };
            assert_eq!(first("time"), time, "{body}");
            assert_eq!(first("user.name"), name, "{body}");
            assert_eq!(first("other"), serde_json::json!("5"), "{body}: no schema types it");
            assert_eq!(cell(&sample, 1, "time").is_null(), parser, "{body}");
        }
    }

    /// A parse that replaces the record is credited with the keys it found, and not with a field a later step writes.
    #[test]
    fn a_parse_that_replaces_the_record_is_not_credited_with_later_fields() {
        let steps = r#"{"id":"a","type":"code","body":"$ := json(_raw);"},
            {"id":"b","type":"code","body":"x = 1;"}"#;
        let rows = attributed(steps, &[r#"{"k":2}"#]).rows;
        let by = rows[0].steps.as_ref().expect("steps changed the row");
        assert_eq!(by["k"], ["a"]);
        assert_eq!(by["x"], ["b"]);
    }

    /// A sample of a captured sample's output says how the output was made, in place of how its input was captured:
    /// it was taken from no source.
    #[test]
    fn a_sample_of_the_output_says_how_it_was_made_not_how_its_input_was_captured() {
        let column = |name: &str, ty: &str| crate::heartbeat::CaptureColumn {
            name: name.into(),
            ty: ty.into(),
        };
        let captured = crate::heartbeat::CaptureBatch {
            columns: vec![
                column("_raw", "str"),
                column("__capture.timestamp", "datetime"),
                column("__capture.source", "str"),
            ],
            rows: vec![crate::heartbeat::CapturedRow {
                values: vec![
                    "http://a/x".into(),
                    "2026-10-25T13:57:12.000000Z".into(),
                    "orders-west".into(),
                ],
                ..Default::default()
            }],
        };
        let previewed = run_preview(
            PreviewRequest {
                config: compiling(),
                pipeline: Some("p".into()),
                sample: Some("orders".into()),
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: shown(&["x"], &[0]),
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &captured,
        );
        let sample = previewed.body.as_sample.unwrap();
        assert_eq!(
            serde_json::Value::Object(cells(&sample, 0).under("__capture")),
            serde_json::json!({"timestamp": "2026-10-25T13:57:12.000000Z", "pipeline": "p", "sample": "orders"}),
            "the output was made at the instant its input was taken",
        );
        let named: Vec<_> = sample.columns.iter().map(|c| c.name.as_str()).collect();
        assert!(!named.contains(&"__capture.source"), "{named:?}");
        assert!(named.contains(&"__capture.pipeline"), "{named:?}");

        let meta = SourceMeta::of_columns(&sample.columns).unwrap();
        read_sample(&meta, &sample).expect("the sample reads back by its own columns");
    }

    /// A pipeline over a saved sample of another pipeline's output writes under an object that output holds: a
    /// lookup adds `destination.geo.country_iso_code`, a write changes one field, a delete removes one, and the
    /// object's other fields stay.
    #[test]
    fn a_pipeline_on_a_saved_output_sample_writes_under_its_objects() {
        let config = r#"{"version":1,
            "lookupTables":[{"id":"countries","type":"inline","headers":["ip","country_iso_code"],"rows":[["8.8.8.8","US"]]}],
            "pipelines":[
                {"id":"ecs","name":"ECS","steps":[{"id":"e","type":"code","body":
                    "destination = {ip: _raw, port: 443, geo: {city_name: \"Ashburn\"}}; event = {kind: \"event\"};"}]},
                {"id":"geo","name":"Geo","steps":[
                    {"id":"l","type":"lookup","input":"destination.ip","table":"countries","matchKind":"exact",
                     "keyColumn":"ip","into":"destination.geo","outputs":["country_iso_code"]},
                    {"id":"w","type":"code","body":"destination.port = 8443; event.kind = null; event.category = \"network\";"}]}]}"#;
        let request = |pipeline: &str, as_sample: Option<ShownCut>| PreviewRequest {
            config: config.into(),
            pipeline: Some(pipeline.into()),
            sample: None,
            show_internal: false,
            filter: None,
            attribution: false,
            stops_early: false,
            as_sample,
            dictionary: false,
            test: None,
            locked: None,
        };
        let messages = |p: &Envelope<Preview>| p.errors.iter().map(|e| e.message.clone()).collect::<Vec<_>>();
        let raw = serde_json::json!({ "_raw": "8.8.8.8" }).as_object().unwrap().clone();
        let saved = run_preview(
            request(
                "ecs",
                shown(
                    &[
                        "destination.ip",
                        "destination.port",
                        "destination.geo.city_name",
                        "event.kind",
                    ],
                    &[0],
                ),
            ),
            Default::default(),
            &crate::heartbeat::CaptureBatch::pasted(vec![raw]),
        );
        assert!(saved.succeeded(), "{:?}", messages(&saved));
        let sample = saved.body.as_sample.unwrap();
        let meta = SourceMeta::of_columns(&sample.columns).unwrap();
        let declared: Vec<_> = meta.fields().map(|(name, _)| name).collect();
        for leaf in [
            "destination.ip",
            "destination.port",
            "destination.geo.city_name",
            "event.kind",
        ] {
            assert!(declared.contains(&leaf), "{leaf}: {declared:?}");
        }
        assert!(
            !declared.contains(&"destination"),
            "an object is its leaves: {declared:?}"
        );

        let previewed = run_preview(request("geo", None), Default::default(), &sample);
        assert!(previewed.succeeded(), "{:?}", messages(&previewed));
        assert!(previewed.body.warnings.is_empty(), "{:?}", messages(&previewed));
        let row = previewed.body.rows[0].json.as_ref().unwrap();
        assert_eq!(
            row["destination"],
            serde_json::json!({
                "ip": "8.8.8.8",
                "port": 8443,
                "geo": {"city_name": "Ashburn", "country_iso_code": "US"},
            })
        );
        assert_eq!(row["event"], serde_json::json!({"category": "network"}));
    }

    /// A key of the data replaces a source's column of its name, converted to the column's type. One that does not
    /// convert keeps the column's value and raises an exception. The parse counts as declared only what its step
    /// declares, including a field that no record had.
    #[test]
    fn a_parse_over_a_sources_columns_replaces_them_and_counts_what_its_step_declares() {
        let docs = [r#"{"id": 7}"#, r#"{"id": "a-17"}"#, r#"{"q": 1}"#];
        let captured = crate::heartbeat::CaptureBatch {
            columns: [("id", "i64"), ("doc", "str"), (r#"["k8s.namespace"]"#, "str")]
                .map(|(name, ty)| crate::heartbeat::CaptureColumn {
                    name: name.into(),
                    ty: ty.into(),
                })
                .to_vec(),
            rows: docs
                .map(|doc| crate::heartbeat::CapturedRow {
                    values: vec![1.into(), doc.into(), "web".into()],
                    ..Default::default()
                })
                .to_vec(),
        };
        let config = r#"{"version":1,"pipelines":[{"id":"p","name":"P","steps":[
            {"id":"j","type":"parser","input":"doc","kind":{"type":"json"},
             "declared":[{"name":"missing","type":"str"}]}]}]}"#;
        let previewed = run_preview(
            PreviewRequest {
                config: config.into(),
                pipeline: Some("p".into()),
                sample: None,
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &captured,
        );
        let read: Vec<_> = (previewed.body.rows.iter())
            .map(|r| (r.json.as_ref().unwrap()["id"].clone(), r.exceptions.len()))
            .collect();
        assert_eq!(read, [(7.into(), 0), (1.into(), 1), (1.into(), 0)]);
        let declared: Vec<_> = (previewed.body.parsers[0].fields.iter())
            .filter(|f| f.declared)
            .map(|f| (f.name.as_str(), f.present, f.rows))
            .collect();
        assert_eq!(declared, [("missing", 0, 3)]);
    }

    fn after(text: &str, at: DotAt) -> Completions {
        let config = match at {
            DotAt::Destination(_) => compiling(),
            _ => BUNDLE.into(),
        };
        let asked = CompletionsRequest {
            config,
            pipeline: Some("p".into()),
            sample: None,
            dot: text.len() - 1,
            text: text.into(),
            at,
        };
        completions(&asked, &Default::default(), &[Default::default()]).unwrap_or_else(|e| panic!("{:?}", e.errors))
    }

    fn method<'a>(answer: &'a Completions, name: &str) -> &'a plan::dot::Method {
        answer.methods.iter().find(|m| m.name == name).unwrap()
    }

    /// A step reads what the steps before it wrote, though the step itself does not compile yet.
    #[test]
    fn a_step_reads_the_record_the_steps_before_it_wrote() {
        let answer = after("x = u.", DotAt::Step("s".into()));
        assert!(
            answer.ty.as_deref().is_some_and(|t| t.starts_with('{')),
            "{:?}",
            answer.ty
        );
        assert!(
            answer.fields.contains(&("path".into(), "str".into())),
            "{:?}",
            answer.fields
        );
        assert!(method(&answer, "keys").fits);
        assert!(!method(&answer, "sign").fits);
    }

    /// A code step reads the names its own statements before the dot bind, `let`s among them.
    #[test]
    fn a_step_reads_what_its_own_statements_before_the_dot_bind() {
        let local = after("let v = parseUrl(_raw); w = v.path.", DotAt::Step("s".into()));
        assert_eq!(local.ty.as_deref(), Some("str"));
        let inner = after("if (n == 1) { let v = [1]; x = v.", DotAt::Step("s".into()));
        assert_eq!(inner.ty.as_deref(), Some("array<i64>"));
    }

    /// A source's record is what it gives as it arrives; a `when`, and a destination's filter, the pipeline's output.
    #[test]
    fn a_source_and_a_when_read_their_own_record() {
        let raw = after("_raw.", DotAt::Source("in".into()));
        assert_eq!(raw.ty.as_deref(), Some("str"));
        assert!(method(&raw, "toLowerCase").fits);
        assert_eq!(method(&raw, "sign").takes, "i64/f64");
        assert!(!method(&raw, "sign").fits);

        let n = after("n.", DotAt::When("r".into()));
        assert_eq!(n.ty.as_deref(), Some("i64"));
        // A capture filter at a destination reads what the routes delivering there give it.
        assert_eq!(after("n.", DotAt::Destination("out".into())).ty.as_deref(), Some("i64"));
        let unread = after("n.", DotAt::Source("in".into()));
        assert!(unread.value && unread.ty.is_none());
    }

    /// A destination fed by routes of different types reads what any of them gives.
    #[test]
    fn a_destination_reads_what_any_route_delivering_there_gives() {
        let at = || DotAt::Destination("both".into());
        assert_eq!(after("n.", at()).ty.as_deref(), Some("f64"));
        let u = after("u.", at());
        assert!(u.fields.contains(&("path".into(), "str".into())), "{:?}", u.fields);
        assert!(u.fields.contains(&("domain".into(), "str".into())), "{:?}", u.fields);
        assert!(u.fields.contains(&("seen".into(), "bool".into())), "{:?}", u.fields);
        assert_eq!(after("x.", at()).ty.as_deref(), Some("i64"));
        assert_eq!(after("nope.", at()).ty, None);
    }

    /// A capture filter at a destination runs on the routes it compiles on and names each it passes over.
    #[test]
    fn a_capture_filter_at_a_destination_names_the_routes_it_skips() {
        let check = |text: &str| {
            let asked = CaptureFilterRequest {
                config: compiling(),
                text: text.into(),
                destination: "both".into(),
            };
            check_capture_filter(&asked, &Default::default()).unwrap_or_else(|e| panic!("{:?}", e.errors))
        };
        let both = check("n > 1");
        assert_eq!((both.reads, both.skips.len()), (2, 0));
        let one = check("x > 1");
        assert_eq!(one.reads, 1);
        assert_eq!(
            one.skips.iter().map(|s| s.route.as_str()).collect::<Vec<_>>(),
            ["in \u{2192} Q"]
        );
        assert!(one.skips[0].error.contains('x'), "{}", one.skips[0].error);
        assert_eq!(check("nope > 1").reads, 0);
    }

    /// A dot in a string follows no value; an id the bundle does not hold fails.
    #[test]
    fn a_dot_that_follows_no_value_has_no_answer() {
        assert!(!after(r#"x == "a."#, DotAt::Source("in".into())).value);
        let asked = CompletionsRequest {
            config: BUNDLE.into(),
            pipeline: None,
            sample: None,
            text: "_raw.".into(),
            dot: 4,
            at: DotAt::Source("nope".into()),
        };
        assert!(completions(&asked, &Default::default(), &[Default::default()]).is_err());
    }

    /// An unroll copies none of a record's payload into the rows it makes: a large record, its bulk deleted, unrolls
    /// into many rows within the budget, and they show no `__source.bytes`.
    #[test]
    fn an_unroll_of_a_large_record_stays_within_the_budget() {
        let items: Vec<serde_json::Value> = (0..40).map(|i| serde_json::json!({"i": i})).collect();
        let raw = serde_json::json!({"pad": "x".repeat(4_000_000), "items": items}).to_string();
        let mut record = crate::io::RecordObject::new();
        record.insert("_raw".into(), serde_json::Value::String(raw));
        let body =
            "let s = json(_raw); items: array<{i: i64}> = s.items; delete(_raw); unroll(items, false); $ := items;";
        let config = serde_json::json!({"version": 1,
            "sources": [{"id": "in", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
            "destinations": [{"id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t"}],
            "pipelines": [{"id": "p", "name": "P", "steps": [{"id": "u", "type": "code", "body": body}]}],
            "routes": [{"id": "r", "source": "in", "pipeline": "p", "deliver": [{"to": ["out"]}]}]})
        .to_string();
        let previewed = run_preview(
            PreviewRequest {
                config,
                pipeline: Some("p".into()),
                sample: None,
                show_internal: true,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &crate::heartbeat::CaptureBatch::pasted(vec![record]),
        );
        assert!(previewed.succeeded(), "{:?}", previewed.errors);
        assert_eq!(previewed.body.rows.len(), 40);
        for row in &previewed.body.rows {
            let json = row.json.as_ref().unwrap();
            assert_eq!(json.pointer("/__source/bytes"), None, "{json}");
        }
    }
}
