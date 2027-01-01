//! What a pipeline, or the routes of an area, make of a sample, and what the editor asks for as a person types: code
//! laid out, a line breaker's verdict, a pipeline to start from, and a schema read from a file.

use axum::extract::Json;

use crate::config_file::{self, NoUnknownKeys};
use crate::heartbeat::CaptureBatch;
use crate::leader::access::Access;
use crate::leader::api::capture::STILL_RUNNING;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::api::samples::{NO_SAMPLE, read_sample};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::preview::{
    self as engine, CaptureFilterCheck, CaptureFilterRequest, Completions, CompletionsRequest, FormatRequest,
    Formatted, LineBreakerRequest, Preview, PreviewRequest, RoutePreview, RoutePreviewRequest, check_capture_filter,
    format_code, line_breaker_verdict, route_run, run_preview, run_route_preview, single_origin_declared_at,
};
use crate::leader::{AppState, api, blocking};

const NOT_HELD: &str = "The leader no longer has this capture, or another account started it. Capture or paste the \
                        records again.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/preview/pipeline",
            Methods::new().post(
                "Run a pipeline over a sample, without saving",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as a \
                 JSON string. `pipeline` is the pipeline's ID. `sample` is the ID of a sample on \
                 the branch in `branch`, or on main if you leave `branch` out. To use records you \
                 captured instead, send the capture's session ID in `capture`. Each entry of \
                 `rows` is one output of the pipeline. `row` says which record it came from, \
                 counted from 0, and `json` is null if the pipeline dropped the record. If the \
                 pipeline cannot run, the answer is 422, and `stage` says where it stopped. A \
                 record can fail a step even when the request succeeds, so check `exceptions`. To \
                 check a test, set `test` to the ID of one of the pipeline's tests over this \
                 sample. `verdict.passed` then says whether it passes. To get only some rows, set \
                 `filter` to a condition on the output, such as `status >= 500`. To see which \
                 steps changed each field, set `attribution` to true and read `steps` in each \
                 row. `droppedBy` then names the step that dropped the record. To include the \
                 internal fields, whose names start with `__`, set `show_internal` to true. To \
                 list every field the pipeline can write, with its type, set `dictionary` to \
                 true. That answer is large. If `config` has only the pipeline's first steps, set \
                 `stops_early` to true. `__destination.bloomFilters` and \
                 `__destination.sortOrder` can then name fields that a later step makes. To get \
                 rows of the output as a sample, send `as_sample`. Its `rows` has the `row` \
                 number of each record to keep, and its `fields` has the names of the fields to \
                 keep. Leave out `fields` to keep every field. To save the sample, add an `id` \
                 and a `name` to the answer's `as_sample` and send it to `PUT \
                 /api/areas/{area}/samples/{id}`.",
                preview,
            ),
        )
        .route(
            "/api/areas/{area}/preview/capture-filter",
            Methods::new().post(
                "Check a capture filter at a destination",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as a \
                 JSON string. `text` is the filter, and `destination` is the destination's ID. \
                 `reads` is how many of the routes to that destination the filter works on, and \
                 `skips` says why it fails on the others.",
                capture_filter,
            ),
        )
        .route(
            "/api/areas/{area}/preview/completions",
            Methods::new().post(
                "List what can follow a dot in an expression",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as a \
                 JSON string. `text` is the expression, and `dot` is the position of the `.`, in \
                 bytes counted from 0. `at` says where the expression is: `{\"step\": ID}`, \
                 `{\"source\": ID}` for a route's condition or a capture filter at a source, \
                 `{\"when\": route ID}` for a delivery condition, or `{\"destination\": ID}` for \
                 a capture filter at a destination. For a step, send the pipeline's ID in \
                 `pipeline`. To include the fields of a sample in a step, send the sample's ID in \
                 `sample`, or send a capture's session ID in `capture`. `ty` is the type of the \
                 value before the `.`, and is left out if it is not known. `fields` lists the \
                 value's fields, each with its type. `methods` lists functions, and `fits` says \
                 whether each one takes that type. `methods` is empty if the type is a variant, \
                 null or not known, because which functions fit is then unknown. `value` is false \
                 if the `.` does not follow a value, such as a `.` in a string.",
                refusing!(completions, 404 => NO_SAMPLE, 409 => STILL_RUNNING, 409 => NOT_HELD),
            ),
        )
        .route(
            "/api/areas/{area}/preview/routes",
            Methods::new().post(
                "Run a sample through an area's routes, without saving",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as \
                 a JSON string. `sample` is the ID of a sample on the branch in `branch`, or on \
                 main if you leave `branch` out. To use records you captured instead, send the \
                 capture's session ID in `capture`. If the sample does not say which source it \
                 is from, set `source` to a source's ID. In each entry of `rows`, `matched` \
                 lists the routes that take the record. `through` says what each route's \
                 pipeline wrote, and which destinations it goes to. Look up a route's number in \
                 `route_ids`, counted from 0, and a destination's in `destination_names`. \
                 `unmatched` says what happens to a record that no route takes. To check a test, \
                 set `test` to the ID of a test over this sample that has no `pipeline`. \
                 `verdict.passed` then says whether it passes.",
                refusing!(route_preview, 404 => NO_SAMPLE, 409 => STILL_RUNNING, 409 => NOT_HELD),
            ),
        )
        .route(
            "/api/areas/{area}/preview/schema-import",
            Methods::new().post(
                "Make a schema from a file with a pipeline, without saving",
                "Send the file's text in `text`. Take `config` from `GET /api/areas/{area}` and \
                 send it as a JSON string. `pipeline` is the ID of the pipeline that reads the \
                 file. It gets each line as a record. If a record can span lines, set \
                 `lineBreaker` to a regular expression whose first group matches what separates \
                 two records. For each field of the schema, the pipeline must write a record \
                 with `field` and `type`, and can add `requirement` and `description`. The \
                 answer has the schema, with the `id` and `title` you sent. To save it, add it \
                 to the list you send to `PUT /api/areas/{area}/schemas`.",
                import_schema,
            ),
        )
        .route(
            "/api/preview/onboard",
            Methods::new().post(
                "Suggest the first steps of a pipeline",
                "Send captured records in `records`, with each record's text in `_raw`. \
                 Only the first 200 records are used. Add the steps in `steps` to the \
                 start of a new pipeline. `format` is the format that the steps parse, \
                 and `read` is how many of the `of` records the steps could read. If no \
                 format fits, `steps` and `format` are left out. If `structured` is \
                 true, the records have fields but no text, so they need no parsing. If \
                 every record has the same `sourcetype` or `index` in `__source`, \
                 `condition` is a route condition that takes only records with that \
                 value. If you captured more than 200 records, or send only some of \
                 them, send the `__source` of every captured record in `filed`, so that \
                 `condition` is checked against all of them.",
                onboard_propose,
            ),
        )
        .route(
            "/api/preview/line-breaker",
            Methods::new().post(
                "Check a line breaker, without saving",
                "Send the regular expression in `pattern`. Its first capture group must \
                 match what separates two records, as in `([\\r\\n]+)`. If a save would \
                 refuse the line breaker, the answer is 422 and says why.",
                line_breaker,
            ),
        )
        .route(
            "/api/preview/format",
            Methods::new().post(
                "Format pipeline code",
                "Send the code in `code`. Set `kind` to `expr` for a single expression, \
                 such as a step's filter, or to `block` for the statements of a Code \
                 step. The answer has the formatted code in `code`. If the code has a \
                 syntax error, `code` is null.",
                format,
            ),
        )
}

async fn route_preview(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::extract::Extension(actor): axum::extract::Extension<crate::leader::store::Actor>,
    axum::extract::Extension(access): axum::extract::Extension<Access>,
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
    Json(body): Json<OverCapture<RoutePreviewRequest>>,
) -> Result<Envelope<RoutePreview>, Refusal> {
    let (req, given) = body.opened(&state, &access, &actor).map_err(Refusal::conflict)?;
    let branch = q.name().to_string();
    blocking(move || route_preview_on(&crate::startup_config::leader_data_dir(), &branch, &area, req, given)).await
}

/// The route preview of `req.config` on `branch`, over `given` or else its sample read from that branch. A group's
/// routes run with `shared/` merged in, as the group runs once deployed: shared's routes route the sample too, and a
/// group route may read a shared source, call a shared pipeline or read a shared lookup table. `data_dir` explicit, as
/// for `Reading::open_in`.
fn route_preview_on(
    data_dir: &std::path::Path,
    branch: &str,
    scope: &str,
    mut req: RoutePreviewRequest,
    given: Option<config_file::SampleDto>,
) -> Result<Envelope<RoutePreview>, Refusal> {
    let reading = api::config::Reading::open_in(data_dir, branch, scope)?;
    // A test is compared only over its own sample: over another, its rows are other rows.
    let locked = (req.test.as_deref())
        .filter(|_| given.is_none())
        .and_then(|id| config_file::read_test(&mut reading.files(), id).ok().flatten())
        .filter(|test| Some(&test.sample) == req.sample.as_ref() && test.pipeline.is_none());
    match sample_to_run(&reading, given, req.sample.as_deref())? {
        Some(mut sample) => {
            sample.source = sample.source.or(req.source.clone());
            let rows_in = sample.table.rows.len();
            let declared_at = as_it_runs(&mut req.config, &reading);
            let mut answer = run_route_preview(&req.config, sample, declared_at)?;
            if let Some(test) = locked {
                answer.body.verdict = route_run(&answer)
                    .ok()
                    .map(|run| config_file::compare(&test, rows_in, &run));
            }
            Ok(answer)
        }
        None => Err(Refusal::invalid("name a sample or a held capture to route")),
    }
}

/// Turns `config`, a scope's own bundle, into the bundle as it runs ([`api::config::Reading::runnable`]), and returns
/// where each table in it resolves. A config that does not parse, or one whose `shared/` cannot be read, stays as it was.
fn as_it_runs(config: &mut String, reading: &api::config::Reading) -> config_file::DeclaredAt {
    match own_bundle(config).and_then(|own| reading.runnable(own).ok()) {
        Some(run) => {
            *config = run.config;
            run.declared_at
        }
        None => single_origin_declared_at(config, &reading.at()),
    }
}

async fn capture_filter(
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
    Json(mut req): Json<CaptureFilterRequest>,
) -> Result<Envelope<CaptureFilterCheck>, Refusal> {
    let branch = q.name().to_string();
    blocking(move || {
        as_it_runs_on(
            &crate::startup_config::leader_data_dir(),
            &branch,
            &area,
            &mut req.config,
        )
        .and_then(|(_, declared_at)| check_capture_filter(&req, &declared_at))
        .map(Envelope::ok)
    })
    .await
}

/// Returns the branch that a request about the unsaved `config` reads, and where each table in `config` resolves.
/// `config` becomes the bundle as it runs there. `data_dir` explicit, as for `Reading::open_in`.
fn as_it_runs_on(
    data_dir: &std::path::Path,
    branch: &str,
    scope: &str,
    config: &mut String,
) -> Result<(api::config::Reading, config_file::DeclaredAt), Refusal> {
    let reading = api::config::Reading::open_in(data_dir, branch, scope)?;
    with_branch_schemas(config, &reading);
    let declared_at = as_it_runs(config, &reading);
    Ok((reading, declared_at))
}

async fn completions(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::extract::Extension(actor): axum::extract::Extension<crate::leader::store::Actor>,
    axum::extract::Extension(access): axum::extract::Extension<Access>,
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
    Json(body): Json<OverCapture<CompletionsRequest>>,
) -> Result<Envelope<Completions>, Refusal> {
    let (req, given) = body.opened(&state, &access, &actor).map_err(Refusal::conflict)?;
    let branch = q.name().to_string();
    let data_dir = crate::startup_config::leader_data_dir();
    blocking(move || completions_on(&data_dir, &branch, &area, &access, req, given).map(Envelope::ok)).await
}

/// The completions `req` asks for, over its config on `branch` and the columns of `given`, or of its sample if there is
/// no `given`.
/// `data_dir` explicit, as for `Reading::open_in`.
fn completions_on(
    data_dir: &std::path::Path,
    branch: &str,
    scope: &str,
    access: &Access,
    mut req: CompletionsRequest,
    given: Option<config_file::SampleDto>,
) -> Result<Completions, Refusal> {
    let (reading, declared_at) = as_it_runs_on(data_dir, branch, scope, &mut req.config)?;
    let tables = tables_to_run(&reading, access, given, req.sample.as_deref(), req.pipeline.as_deref())?;
    engine::completions(&req, &declared_at, &tables)
}

/// The sample a preview runs: `given` if there is one, else the sample `id` names on the branch `reading` reads, else
/// `None`.
fn sample_to_run(
    reading: &api::config::Reading,
    given: Option<config_file::SampleDto>,
    id: Option<&str>,
) -> Result<Option<config_file::SampleDto>, Refusal> {
    match (given, id) {
        (Some(given), _) => Ok(Some(given)),
        (None, Some(id)) => match read_sample(&mut reading.files(), id)? {
            Some(sample) => Ok(Some(sample)),
            None => Err(Refusal::not_found(format!("there is no sample {id:?} on this branch"))),
        },
        (None, None) => Ok(None),
    }
}

/// The tables `pipeline` is checked over, at least one. With a sample ([`sample_to_run`]), there is one table, the
/// sample's. With none, there is an empty capture of each of its sources, with the source's columns and no records. A
/// pipeline that no route runs has no source, so it is checked over one capture with no columns, which reads as `_raw`
/// and `__source.bytes`.
fn tables_to_run(
    reading: &api::config::Reading,
    access: &Access,
    given: Option<config_file::SampleDto>,
    sample: Option<&str>,
    pipeline: Option<&str>,
) -> Result<Vec<CaptureBatch>, Refusal> {
    if let Some(sample) = sample_to_run(reading, given, sample)? {
        return Ok(vec![sample.table]);
    }
    let object = config_file::Object::new(config_file::Kind::Pipeline, pipeline.unwrap_or_default());
    let mut sources = api::connections::connections_of(reading, access, &object)?.source_columns;
    if sources.is_empty() {
        sources.push(Vec::new());
    }
    Ok((sources.into_iter())
        .map(|columns| CaptureBatch {
            columns,
            rows: Vec::new(),
        })
        .collect())
}

/// The records of a captured sample, for `/api/preview/onboard`.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OnboardRequest {
    records: Vec<crate::io::RecordObject>,
    /// Every captured record's `__source`, in order, when the caller sends fewer records than it captured: the
    /// route condition must hold for all of them.
    #[serde(default)]
    filed: Option<Vec<serde_json::Value>>,
}

/// What a captured sample reads as, and the first steps and route condition a pipeline for it would start from
/// (`leader::onboard`). The records are the caller's own, so nothing here reads a branch.
async fn onboard_propose(Json(req): Json<OnboardRequest>) -> Envelope<crate::leader::onboard::Proposal> {
    Envelope::ok(crate::leader::onboard::propose(&req.records, req.filed.as_deref()))
}

/// Pipeline code laid out in the style, asked when the editor leaves a code field.
async fn format(Json(req): Json<FormatRequest>) -> Envelope<Formatted> {
    format_code(req)
}

/// Whether a save would take a line breaker, asked as it is typed: the save's own check, with no bundle around it.
async fn line_breaker(Json(req): Json<LineBreakerRequest>) -> Result<Envelope, Refusal> {
    line_breaker_verdict(req)
}

/// A preview's request. It may name a capture the leader holds in place of a saved sample.
#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct OverCapture<T> {
    #[serde(flatten)]
    req: T,
    /// A finished capture the caller opened, by its session id.
    #[serde(default)]
    capture: Option<String>,
    #[serde(flatten)]
    unknown: NoUnknownKeys,
}

impl<T> OverCapture<T> {
    /// The request, and the records of the capture it names. `Err` says why they cannot be read.
    fn opened(
        self,
        state: &crate::leader::AppState,
        access: &Access,
        actor: &crate::leader::store::Actor,
    ) -> Result<(T, Option<config_file::SampleDto>), String> {
        let Self {
            req,
            capture,
            unknown: NoUnknownKeys {},
        } = self;
        let held = |session: String| api::capture::held_for_preview(&state.captures, access, actor, &session);
        Ok((req, capture.map(held).transpose()?))
    }
}

async fn preview(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::extract::Extension(actor): axum::extract::Extension<crate::leader::store::Actor>,
    axum::extract::Extension(access): axum::extract::Extension<Access>,
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
    Json(body): Json<OverCapture<PreviewRequest>>,
) -> Result<Envelope<Preview>, Refusal> {
    let (req, given) = match body.opened(&state, &access, &actor) {
        Ok(opened) => opened,
        Err(message) => return Ok(Preview::failed("sample", vec![ApiError::new(message)], vec![])),
    };
    // Reading the branch reads the repository from disk, so it goes off the async executor.
    let branch = q.name().to_string();
    let data_dir = crate::startup_config::leader_data_dir();
    blocking(move || preview_on(&data_dir, &branch, &area, &access, req, given)).await
}

/// A preview of what the editor is looking at on `branch`: its sample and any lookup path in it resolve the same way
/// a save would, against the bundle on that branch. A group's preview runs with `shared/` merged in, as the group
/// runs once deployed, so a pipeline calling a shared pipeline or reading a shared lookup table previews rather than
/// naming it unknown. `data_dir` explicit, as for `Reading::open_in`. `given` runs in place of the request's sample:
/// what an import hands over, or a capture.
fn preview_on(
    data_dir: &std::path::Path,
    branch: &str,
    scope: &str,
    access: &Access,
    mut req: PreviewRequest,
    given: Option<config_file::SampleDto>,
) -> Result<Envelope<Preview>, Refusal> {
    let reading = api::config::Reading::open_in(data_dir, branch, scope)?;
    // A test is compared only over its own sample: over another, its rows are other rows.
    req.locked = (req.test.as_deref())
        .filter(|_| given.is_none())
        .and_then(|id| config_file::read_test(&mut reading.files(), id).ok().flatten())
        .filter(|test| Some(&test.sample) == req.sample.as_ref() && test.pipeline == req.pipeline);
    let tables = match tables_to_run(&reading, access, given, req.sample.as_deref(), req.pipeline.as_deref()) {
        Ok(tables) => tables,
        Err(refusal) => {
            let errors = vec![ApiError::new(refusal.message())];
            return Ok(Preview::failed("sample", errors, vec![]));
        }
    };
    with_branch_schemas(&mut req.config, &reading);
    let declared_at = merge_shared_into(&mut req, &reading);
    let previews = (tables.iter()).map(|table| run_preview(req.clone(), declared_at.clone(), table));
    // An error shows only if the pipeline fits none of its sources.
    Ok(previews
        .min_by_key(|preview| preview.errors.len())
        .expect("`tables_to_run` returns a table"))
}

/// A schema imported by a pipeline: `pipeline` of `config` run over the records of `text`, an uploaded file, on
/// `branch` as a preview runs, and each row it writes a field of the schema `id` (`schema_catalog::from_rows`).
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ImportRequest {
    /// A single-file `config_file` JSON document: the bundle the importer is in.
    config: String,
    /// The importer, by `PipelineDto::id`.
    pipeline: String,
    id: String,
    #[serde(default)]
    title: String,
    /// The uploaded file, cut into records by `line_breaker` (`schema_catalog::records_of`).
    text: String,
    #[serde(default)]
    line_breaker: Option<String>,
}

async fn import_schema(
    axum::extract::Extension(access): axum::extract::Extension<Access>,
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
    Json(req): Json<ImportRequest>,
) -> Result<Envelope<crate::leader::schema_catalog::ReadSchema>, Refusal> {
    let branch = q.name().to_string();
    blocking(move || {
        let records = crate::leader::schema_catalog::records_of(&req.text, req.line_breaker.as_deref())
            .map_err(Refusal::invalid)?;
        let preview = preview_on(
            &crate::startup_config::leader_data_dir(),
            &branch,
            &area,
            &access,
            PreviewRequest {
                config: req.config,
                pipeline: Some(req.pipeline),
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
            Some(config_file::SampleDto {
                id: req.id.clone(),
                name: req.title.clone(),
                source: None,
                table: crate::heartbeat::CaptureBatch::pasted(records),
                unknown: NoUnknownKeys {},
            }),
        )?;
        if !preview.succeeded() {
            return Err(Refusal::all(preview.status, preview.errors));
        }
        crate::leader::schema_catalog::from_rows(&req.id, &req.title, &preview.body.rows)
            .map(Envelope::ok)
            .map_err(Refusal::invalid)
    })
    .await
}

/// `config` with each schema it names but does not declare taken from `reading`, the area as the branch holds
/// it. The pipeline editor sends none: a standard's runs to megabytes, and sending it with every preview stalls the
/// page that builds the request. A schema the config declares wins over the branch's.
fn with_branch_schemas(config: &mut String, reading: &api::config::Reading) {
    let Ok(mut file) = serde_json::from_str::<config_file::FileConfig>(config) else {
        return;
    };
    let declared: std::collections::HashSet<&str> = file.schemas.iter().map(|s| s.id.as_str()).collect();
    let missing: std::collections::HashSet<String> = (file.pipelines.iter().flat_map(|p| &p.produces))
        .filter(|id| !declared.contains(id.as_str()))
        .cloned()
        .collect();
    if missing.is_empty() {
        return;
    }
    let branch = reading.raw().file.schemas;
    file.schemas
        .extend(branch.into_iter().filter(|s| missing.contains(&s.id)));
    if let Ok(whole) = serde_json::to_string(&file) {
        *config = whole;
    }
}

/// Runs `as_it_runs` over `req.config`. A request may name no pipeline. It then gets the group's own first pipeline,
/// chosen before the merge, because the merge puts shared's pipelines first. A group with no pipelines of its own
/// previews unmerged, and the answer says so.
fn merge_shared_into(req: &mut PreviewRequest, reading: &api::config::Reading) -> config_file::DeclaredAt {
    if req.pipeline.is_none() {
        req.pipeline = own_bundle(&req.config).and_then(|own| Some(own.file.pipelines.first()?.id.clone()));
        if req.pipeline.is_none() {
            return single_origin_declared_at(&req.config, &reading.at());
        }
    }
    as_it_runs(&mut req.config, reading)
}

/// `config`, a scope's own bundle as the editor sent it. `None` when it does not parse.
fn own_bundle(config: &str) -> Option<config_file::RawBundle> {
    Some(config_file::RawBundle::current(serde_json::from_str(config).ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::pretty::Kind;

    fn column(name: &str, ty: &str) -> crate::heartbeat::CaptureColumn {
        crate::heartbeat::CaptureColumn {
            name: name.to_string(),
            ty: ty.to_string(),
        }
    }

    /// The table a capture under `columns` holds of `records`, each cell its record's value at the column's name. With
    /// no columns it is the table of a paste.
    fn table(
        columns: &[crate::heartbeat::CaptureColumn],
        records: Vec<crate::io::RecordObject>,
    ) -> crate::heartbeat::CaptureBatch {
        if columns.is_empty() {
            return crate::heartbeat::CaptureBatch::pasted(records);
        }
        let cell = |record, name| crate::io::value_at(record, name).cloned().unwrap_or_default();
        let rows = (records.iter())
            .map(|record| crate::heartbeat::CapturedRow {
                values: columns.iter().map(|c| cell(record, &c.name)).collect(),
                ..Default::default()
            })
            .collect();
        crate::heartbeat::CaptureBatch {
            columns: columns.to_vec(),
            rows,
        }
    }

    /// Two captured rows: `id` and `user.name` with their offsets, the second's `id` and `user.name` failed.
    fn captured() -> crate::heartbeat::CaptureBatch {
        let columns = [
            column("id", "i64"),
            column("user.name", "str"),
            column("__source.offset", "i64"),
        ];
        let mut held = table(
            &columns,
            serde_json::from_value(serde_json::json!([
                {"id": 1, "user": {"name": "ann"}, "__source": {"offset": 7}},
                {"id": "1", "user": {"name": "bo"}, "__source": {"offset": 8}},
            ]))
            .unwrap(),
        );
        held.rows[1].failed = vec![0, 1];
        held
    }

    /// A captured sample reads by the columns it was captured under: each value typed, and a value its row lists as
    /// failed fails again, as the source spelled it, though its type would take that text.
    #[test]
    fn a_captured_sample_reads_by_its_own_columns() {
        let held = captured();
        let meta = crate::plan::fields::SourceMeta::of_columns(&held.columns).unwrap();
        let read = crate::leader::preview::read_sample(&meta, &held).unwrap().records;
        let chunk = &read[1].chunk;
        assert_eq!(
            chunk.failed(),
            &[(1, 0, r#""1""#.to_string()), (1, 1, r#""bo""#.to_string())]
        );
        assert_eq!(
            meta.record_object(&read[0]),
            *serde_json::json!({"id": 1, "user": {"name": "ann"}, "__source": {"offset": 7}})
                .as_object()
                .unwrap()
        );
    }

    /// A sample's internal fields -- where a record was read from, why a block held it, how it was captured -- are its
    /// fields like any other: a pipeline previewed over the sample reads them. A route preview reads the record as its
    /// live source sets it, the record's own fields alone.
    #[test]
    fn a_sample_s_internal_fields_are_read_as_any_field() {
        let mut held = captured();
        held.columns
            .push(column(crate::worker::capture::rows::EXCEPTION_MESSAGE, "str"));
        held.columns.push(column("__capture.group", "str"));
        for row in &mut held.rows {
            row.values.extend(["matched no route".into(), "west".into()]);
        }
        let own = crate::plan::fields::SourceMeta::of_columns(&held.columns).unwrap();
        let read = crate::leader::preview::read_sample(&own, &held).unwrap();
        let object = own.record_object(&read.records[0]);
        assert_eq!(
            object["__exception"],
            serde_json::json!({"message": "matched no route"})
        );
        assert_eq!(object["__capture"], serde_json::json!({"group": "west"}));

        let live = crate::plan::fields::SourceMeta::KAFKA
            .declaring(vec![
                ("id".into(), crate::core::column::DataType::I64),
                ("user.name".into(), crate::core::column::DataType::Str),
            ])
            .unwrap();
        let read = crate::leader::preview::read_sample(&live, &held).unwrap();
        assert_eq!(
            live.record_object(&read.records[0]),
            *serde_json::json!({"id": 1, "user": {"name": "ann"}})
                .as_object()
                .unwrap()
        );
    }

    /// A sample read under a source takes each field the source declares from the column that holds it: a value
    /// under the type declared now, a failed cell still failed, a field no column holds read as null, and a column
    /// the source declares no field for left out.
    #[test]
    fn a_sample_reads_as_its_source_declares_now() {
        let held = captured();
        let read_as = |declared: Vec<(String, crate::core::column::DataType)>| {
            let now = crate::plan::fields::SourceMeta::KAFKA.declaring(declared).unwrap();
            let read = crate::leader::preview::read_sample(&now, &held).unwrap().records;
            let failed = read[0].chunk.failed().to_vec();
            let rows: Vec<_> = (read.iter())
                .map(|r| serde_json::Value::Object(now.record_object(r)))
                .collect();
            (rows, failed)
        };
        use crate::core::column::DataType;
        let (rows, failed) = read_as(vec![("id".into(), DataType::Str), ("region".into(), DataType::Str)]);
        assert_eq!(
            rows[0],
            serde_json::json!({"id": "1"}),
            "a number reads as its text under str"
        );
        assert_eq!(failed, [(1, 0, r#""1""#.to_string())]);

        // A sample captured with an object's leaves as columns reads as one value where the source now declares the
        // object as one value.
        let (rows, failed) = read_as(vec![("user".into(), DataType::Variant)]);
        assert_eq!(rows[0], serde_json::json!({"user": {"name": "ann"}}));
        assert_eq!(failed, []);

        // A field under a column's value reads from inside it, and fails with that value where it is no object.
        let (rows, failed) = read_as(vec![
            ("id.high".into(), DataType::I64),
            ("user.name".into(), DataType::Str),
        ]);
        assert_eq!(rows[0], serde_json::json!({"user": {"name": "ann"}}));
        assert_eq!(
            failed,
            [
                (0, 0, "1".to_string()),
                (1, 0, r#""1""#.to_string()),
                (1, 1, r#""bo""#.to_string())
            ]
        );
    }

    /// A capture keeps the payload as read and the text its source decoded: a Latin-1 `café` previews as `café`, its
    /// `__source.bytes` still `caf\xe9`.
    #[test]
    fn a_captured_byte_record_previews_with_the_text_its_source_decoded() {
        let held = table(
            &[column("_raw", "str"), column("__source.bytes", "bytes")],
            serde_json::from_value(serde_json::json!([{"_raw": "caf\u{e9}", "__source": {"bytes": "Y2Fm6Q=="}}]))
                .unwrap(),
        );
        let meta = crate::plan::fields::SourceMeta::of_columns(&held.columns).unwrap();
        let read = crate::leader::preview::read_sample(&meta, &held).unwrap();
        assert_eq!(read.texts, ["caf\u{e9}"]);
        assert_eq!(bytes_of(&read.records[0]), b"caf\xe9");
    }

    /// A capture from a source that decodes none has `__source` columns alone; it previews with no `_raw`, and its
    /// `__source.bytes` is a column like any other.
    #[test]
    fn a_sample_captured_with_no_raw_reads_its_bytes() {
        let held = table(
            &[column("__source.offset", "i64"), column("__source.bytes", "bytes")],
            serde_json::from_value(serde_json::json!([{"__source": {"offset": 7, "bytes": "Y2Fm6Q=="}}])).unwrap(),
        );
        let meta = crate::plan::fields::SourceMeta::of_columns(&held.columns).unwrap();
        assert_eq!(meta.field_type("_raw"), None);
        let read = crate::leader::preview::read_sample(&meta, &held).unwrap();
        assert_eq!(bytes_of(&read.records[0]), b"caf\xe9");
    }

    /// The `__source.bytes` a sample's record holds, read back from its column, the second.
    fn bytes_of(record: &crate::io::SourceRecord) -> Vec<u8> {
        record.chunk.column(1).var().unwrap().get(record.row as usize).to_vec()
    }

    /// A sample captured at a destination previews as its source's records, each starting with the `__destination`
    /// it was sent with: a pipeline that sets none keeps it, and one that sets it replaces it.
    #[test]
    fn a_sample_captured_at_a_destination_previews_under_its_source() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],
            "pipelines":[{"id":"p","name":"p","steps":[{"id":"c","type":"code",
                "body":"doubled = n * 2; seen = __destination.route; __destination.id = \"d2\"; id = __destination.id;"}]}]}"#;
        let records: Vec<crate::io::RecordObject> = serde_json::from_value(serde_json::json!([{
            "n": 2, "__source": {"topic": "t"},
            "__destination": {"route": "orders", "id": "d1"},
        }]))
        .unwrap();
        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config.to_string(),
                pipeline: None,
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
            &table(
                &[
                    column("n", "i64"),
                    column("__source.topic", "str"),
                    column("__destination.route", "str"),
                    column("__destination.id", "str"),
                ],
                records,
            ),
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(
            previewed.rows[0].json,
            Some(serde_json::json!({"n": 2, "doubled": 4, "seen": "orders", "id": "d2"}))
        );
    }

    /// With attribution, each row says which steps changed each of its fields, in the order they ran, and which step
    /// dropped it: a step in an `if` branch the row did not take changed nothing on it, and a dropped row has no fields.
    #[test]
    fn attribution_names_the_steps_that_changed_each_field_and_dropped_each_row() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],
            "pipelines":[{"id":"p","name":"p","steps":[
                {"id":"set","type":"code","body":"a = n * 2; b = 1;"},
                {"id":"big","type":"if","condition":"n > 1",
                    "then":[{"id":"bump","type":"code","body":"a = a + 1;"}],
                    "else":[{"id":"gone","type":"drop","condition":"true"}]},
                {"id":"trim","type":"code","body":"delete(b);"}]}]}"#;
        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config.to_string(),
                pipeline: None,
                sample: None,
                show_internal: false,
                filter: None,
                attribution: true,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &table(
                &[column("n", "i64")],
                serde_json::from_value(serde_json::json!([{"n": 2}, {"n": 1}])).unwrap(),
            ),
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        let steps = |row: usize| serde_json::to_value(&previewed.rows[row].steps).unwrap();
        assert_eq!(steps(0), serde_json::json!({"a": ["set", "bump"]}));
        assert_eq!(previewed.rows[0].dropped_by, None);
        assert_eq!(steps(1), serde_json::Value::Null);
        assert_eq!(previewed.rows[1].dropped_by.as_deref(), Some("gone"));
    }

    /// A called pipeline's steps are the call's doing, its exceptions included, and a write to an object's field is a
    /// change to that field.
    #[test]
    fn attribution_names_a_call_for_what_its_pipeline_changed() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],
            "pipelines":[
                {"id":"p","name":"p","steps":[
                    {"id":"use_q","type":"call","pipeline":"q"},
                    {"id":"nest","type":"code","body":"o.x = n; o.y = 2;"},
                    {"id":"again","type":"code","body":"o.x = n + 1;"}]},
                {"id":"q","name":"q","steps":[{"id":"inner","type":"code","body":"c = 1; z = 1 / 0;"}]}]}"#;
        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config.to_string(),
                pipeline: Some("p".to_string()),
                sample: None,
                show_internal: false,
                filter: None,
                attribution: true,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            Default::default(),
            &table(
                &[column("n", "i64")],
                serde_json::from_value(serde_json::json!([{"n": 2}])).unwrap(),
            ),
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(
            serde_json::to_value(&previewed.rows[0].steps).unwrap(),
            serde_json::json!({"c": ["use_q"], "o.x": ["nest", "again"], "o.y": ["nest"]})
        );
        assert_eq!(previewed.rows[0].exceptions[0].step.as_deref(), Some("use_q"));
    }

    /// An exception names the step that raised it.
    #[test]
    fn an_exception_names_its_step() {
        let previewed = preview_of(r#"[{"_raw": "x"}]"#, "y = 1 / 0;");
        assert_eq!(previewed.rows[0].exceptions[0].step.as_deref(), Some("c"));
    }

    /// A pasted sample reads as `_raw` text.
    #[test]
    fn a_pasted_sample_reads_as_raw_text() {
        let held = table(&[], vec![crate::io::raw_object("a line")]);
        let meta = crate::plan::fields::SourceMeta::of_columns(&held.columns).unwrap();
        let read = crate::leader::preview::read_sample(&meta, &held).unwrap().records;
        assert_eq!(read[0].bytes(), Some(&b"a line"[..]));
    }

    fn preview_of(records: &str, code: &str) -> super::Envelope<super::Preview> {
        preview_over(&[], records, code)
    }

    fn preview_over(
        columns: &[crate::heartbeat::CaptureColumn],
        records: &str,
        code: &str,
    ) -> super::Envelope<super::Preview> {
        let config = format!(
            r#"{{"version":1,"sources":[],"destinations":[],"routes":[],
                "pipelines":[{{"id":"p","name":"p","steps":[{{"id":"c","type":"code","body":{code:?}}}]}}]}}"#
        );
        super::run_preview(
            super::PreviewRequest {
                config,
                pipeline: None,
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
            &table(columns, serde_json::from_str(records).unwrap()),
        )
    }

    fn filtered(code: &str, records: &str, filter: &str) -> super::Envelope<super::Preview> {
        let config = format!(
            r#"{{"version":1,"sources":[],"destinations":[],"routes":[],
                "pipelines":[{{"id":"p","name":"p","steps":[{{"id":"c","type":"code","body":{code:?}}}]}}]}}"#
        );
        super::run_preview(
            super::PreviewRequest {
                config,
                pipeline: None,
                sample: None,
                show_internal: false,
                filter: Some(filter.to_string()),
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: true,
                test: None,
                locked: None,
            },
            Default::default(),
            &table(&[], serde_json::from_str(records).unwrap()),
        )
    }

    /// A filter keeps the rows it is true for, and says how many there were. The dictionary is still of every row.
    #[test]
    fn a_preview_filter_keeps_the_rows_it_is_true_for() {
        let records = r#"[{"_raw":"a"},{"_raw":"b"},{"_raw":"c"}]"#;
        let previewed = filtered(r#"x = _raw; if (_raw == "a") { y = 1; }"#, records, r#"x != "b""#);
        assert!(previewed.succeeded(), "{:?}", previewed.errors);
        let kept: Vec<u32> = previewed.rows.iter().map(|r| r.row).collect();
        assert_eq!(kept, [0, 2]);
        assert_eq!(previewed.unfiltered, Some(3));
        let sampled = &previewed.dictionary.as_ref().unwrap().sampled.as_ref().unwrap().fields;
        assert!(sampled.iter().any(|(name, _)| name == "y"), "{sampled:?}");
    }

    /// A preview asked for a test compares every row against it, the rows its filter hides and the `__` fields it does
    /// not show too, and marks each row that differs.
    #[test]
    fn a_preview_compares_every_row_with_its_test() {
        use crate::config_file;
        let config = |code: &str| {
            format!(
                r#"{{"version":1,"sources":[],"destinations":[],"routes":[],
                "pipelines":[{{"id":"p","name":"p","steps":[{{"id":"c","type":"code","body":{code:?}}}]}}]}}"#
            )
        };
        let records = table(
            &[],
            serde_json::from_str(r#"[{"_raw":"a"},{"_raw":"b"},{"_raw":"c"}]"#).unwrap(),
        );
        let run = crate::leader::preview::run_pipeline_actual(
            "p",
            &config("x = _raw; __k = 1;"),
            Default::default(),
            &records,
        )
        .unwrap();
        let lock = config_file::Lock {
            name: "t".to_string(),
            pipeline: Some("p".to_string()),
            sample: "s".to_string(),
            fields: Some(vec!["x".to_string(), "__k".to_string()]),
            rows: None,
        };
        let locked = lock.locked(3, &run);
        let test = lock.test("t".to_string(), locked);

        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config(r#"x = _raw; if (_raw != "a") { __k = 2; } else { __k = 1; }"#),
                pipeline: Some("p".to_string()),
                sample: Some("s".to_string()),
                show_internal: false,
                filter: Some(r#"x != "c""#.to_string()),
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: Some("t".to_string()),
                locked: Some(test),
            },
            Default::default(),
            &records,
        );
        assert!(previewed.succeeded(), "{:?}", previewed.errors);
        let verdict = previewed.verdict.as_ref().expect("a verdict");
        let rows: Vec<usize> = verdict.differences.iter().map(|d| d.row).collect();
        assert_eq!(rows, [1, 2]);
        let shown: Vec<u32> = previewed.rows.iter().map(|r| r.row).collect();
        assert_eq!(shown, [0, 1]);
        let row = previewed.rows[0].json.as_ref().unwrap();
        assert!(row.get("__k").is_none(), "{row}");
    }

    /// The dictionary comes only when asked: it is the largest part of an answer.
    #[test]
    fn a_preview_returns_the_dictionary_only_when_asked() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],
            "pipelines":[{"id":"p","name":"p","steps":[{"id":"c","type":"code","body":"x = _raw;"}]}]}"#;
        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config.to_string(),
                pipeline: None,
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
            &table(&[], serde_json::from_str(r#"[{"_raw":"a"}]"#).unwrap()),
        );
        assert!(previewed.succeeded(), "{:?}", previewed.errors);
        assert_eq!(previewed.rows.len(), 1);
        assert!(previewed.dictionary.is_none());
    }

    /// A filter reads the exception tag, as a delivery rule does.
    #[test]
    fn a_preview_filter_reads_the_exception_tag() {
        let records = r#"[{"_raw":"1"},{"_raw":"x"}]"#;
        let previewed = filtered("n: i64 = _raw as i64;", records, "smeltr.exception != null");
        assert!(previewed.succeeded(), "{:?}", previewed.errors);
        let kept: Vec<u32> = previewed.rows.iter().map(|r| r.row).collect();
        assert_eq!(kept, [1]);
    }

    /// A filter that does not compile to a Bool fails at its own stage, so the editor can tell it from the pipeline's,
    /// and one that does not parse at another, so the find box can tell an expression from text that only looks like one.
    #[test]
    fn a_preview_filter_that_does_not_compile_fails_at_its_own_stage() {
        for (filter, stage) in [
            ("x", "filter"),
            ("x == 1", "filter"),
            ("x ==", "filterParse"),
            (r#"subtype="virus""#, "filterParse"),
            ("srcip=1.2.3.4", "filterParse"),
        ] {
            let previewed = filtered("x = _raw;", r#"[{"_raw":"a"}]"#, filter);
            assert!(!previewed.succeeded(), "{filter}");
            assert_eq!(previewed.stage, Some(stage), "{filter}: {:?}", previewed.errors);
        }
    }

    /// A step can list a field that a later step makes, or one whose type a later step changes. Such a field can be
    /// checked only against the whole pipeline's record.
    #[test]
    fn a_preview_that_stops_early_takes_a_listed_field_that_is_not_made_yet() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],"pipelines":[{"id":"p","name":"p",
            "steps":[{"id":"c","type":"code","body":"list = [1]; __destination.bloomFilters = [\"later\"]; __destination.sortOrder = [\"list\"];"}]}]}"#;
        let sorted = vec![("c".to_string(), "list".to_string(), None)];
        for (stops_early, stage, sort_columns) in [(false, Some("compile"), vec![]), (true, None, sorted)] {
            let previewed = super::run_preview(
                super::PreviewRequest {
                    config: config.to_string(),
                    pipeline: None,
                    sample: None,
                    show_internal: false,
                    filter: None,
                    attribution: false,
                    stops_early,
                    as_sample: None,
                    dictionary: false,
                    test: None,
                    locked: None,
                },
                Default::default(),
                &Default::default(),
            );
            assert_eq!(previewed.stage, stage, "{:?}", previewed.errors);
            assert_eq!(previewed.sort_columns, sort_columns);
        }
    }

    /// A preview names its pipeline by id: a renamed pipeline's name no longer matches it.
    #[test]
    fn a_preview_finds_its_pipeline_by_id() {
        let config = r#"{"version":1,"sources":[],"destinations":[],"routes":[],"pipelines":[
            {"id":"pipeline-a","name":"Same","steps":[{"id":"c","type":"code","body":"a = 1;"}]},
            {"id":"pipeline-b","name":"Same","steps":[{"id":"c","type":"code","body":"a = 2;"}]}]}"#;
        let previewed = super::run_preview(
            super::PreviewRequest {
                config: config.to_string(),
                pipeline: Some("pipeline-b".to_string()),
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
            &table(&[], serde_json::from_str(r#"[{"_raw":"{}"}]"#).unwrap()),
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(previewed.rows[0].json.as_ref().unwrap()["a"], 2);
    }

    /// A captured record's `__source` is what a pipeline preview reads, each field a column of its own record: two
    /// records from two sources keep their own names.
    #[test]
    fn a_previewed_pipeline_reads_what_the_records_source_set() {
        let records = r#"[{"_raw":"{}","__source":{"name":"orders","type":"kafka","topic":"t","partition":1,
            "offset":7,"headers":{"trace":"t1"}}},
            {"_raw":"{}","__source":{"name":"returns","type":"kafka","topic":"t","partition":1,
            "offset":8,"headers":{"trace":"t2"}}}]"#;
        let columns = [
            column("_raw", "str"),
            column("__source.name", "str"),
            column("__source.type", "str"),
            column("__source.topic", "str"),
            column("__source.partition", "i64"),
            column("__source.offset", "i64"),
            column("__source.headers", "variant"),
        ];
        let previewed = preview_over(
            &columns,
            records,
            "a = __source.name + \"/\" + (__source.headers.trace as str) + \"/\" + toString(__source.offset);",
        );
        assert!(
            previewed.succeeded(),
            "{:?}",
            previewed.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(previewed.rows[0].json.as_ref().unwrap()["a"], "orders/t1/7");
        assert_eq!(previewed.rows[1].json.as_ref().unwrap()["a"], "returns/t2/8");
    }

    /// A pasted record names no source, so its pipeline may not read one.
    #[test]
    fn a_pasted_record_declares_no_source_fields() {
        let previewed = preview_of(r#"[{"_raw":"{}"}]"#, "a = __source.topic;");
        assert!(!previewed.succeeded());
        assert!(
            previewed.errors[0].message.contains("__source.topic"),
            "{}",
            previewed.errors[0].message
        );
    }

    /// A line breaker as it is typed gets the save's verdict, in the save's words.
    #[test]
    fn a_typed_line_breaker_gets_the_saves_verdict() {
        let verdict = |pattern: &str| {
            line_breaker_verdict(LineBreakerRequest {
                pattern: pattern.to_string(),
            })
            .err()
            .map(|refused| refused.message())
        };
        assert_eq!(verdict(r"([\r\n]+)\d{4}-"), None);
        assert!(
            verdict(r"\n")
                .unwrap()
                .contains("which has no capture group to mark the break")
        );
        assert!(verdict("(").unwrap().contains("which is not a pattern"));
        assert!(verdict(r"(\n*)").unwrap().contains("can match no bytes at all"));
    }

    /// Code is laid out as the leader's formatter lays it out, and code that does not parse yet is not touched.
    #[test]
    fn typed_code_is_formatted() {
        let format = |code: &str, kind| {
            format_code(FormatRequest {
                code: code.into(),
                kind,
            })
            .body
            .code
        };
        assert_eq!(format("a&&b", Kind::Expr).as_deref(), Some("a && b"));
        assert_eq!(format("x=1", Kind::Block).as_deref(), Some("x = 1;"));
        assert_eq!(format("x = (", Kind::Block), None);
    }

    fn empty_file() -> crate::config_file::FileConfig {
        crate::config_file::FileConfig {
            version: crate::config_file::CURRENT_VERSION,
            sources: vec![],
            destinations: vec![],
            pipelines: vec![],
            routes: vec![],
            lookup_tables: vec![],
            grok_patterns: vec![],
            on_exception: None,
            name: None,
            schemas: vec![],
        }
    }

    /// A group pipeline, `audit`, that calls `enrich` and reads table `geo`, both of which only `shared/` declares.
    fn audit_calling_shared() -> crate::config_file::FileConfig {
        use crate::config_file::{self, PipelineDto, StepDto};
        crate::config_file::FileConfig {
            pipelines: vec![PipelineDto {
                folder: None,
                id: "audit".to_string(),
                name: "audit".to_string(),
                steps: vec![
                    StepDto::Call {
                        id: "call-enrich".to_string(),
                        filter: None,
                        disabled: false,
                        pipeline: "enrich".to_string(),
                    },
                    eval_step("bind-city-id", "city_id", "\"1\""),
                    StepDto::Lookup {
                        id: "lookup-geo".to_string(),
                        filter: None,
                        disabled: false,
                        input: "city_id".to_string(),
                        table: "geo".to_string(),
                        match_kind: config_file::MatchKindDto::Exact,
                        multiplicity: Default::default(),
                        key_column: "city_id".to_string(),
                        into: "$".to_string(),
                        outputs: vec!["country".to_string()],
                    },
                ],
                produces: vec![],
            }],
            ..empty_file()
        }
    }

    fn eval_step(id: &str, target: &str, expr: &str) -> crate::config_file::StepDto {
        crate::config_file::StepDto::Eval {
            id: id.to_string(),
            filter: None,
            disabled: false,
            assignments: vec![crate::config_file::AssignmentDto {
                target: target.to_string(),
                expr: expr.to_string(),
            }],
        }
    }

    /// Commits to branch `work` under `data` a `shared/` bundle -- source `orders`, pipeline `enrich` (sets
    /// `enriched`), pipeline `staff` that no route names (reads a field `orders` does not give), table `geo` (`city_id`
    /// 1 is `US`) with its file -- and `group` with `sample` as `groups/west`.
    fn seed_west_over_shared(
        data: &std::path::Path,
        group: &crate::config_file::FileConfig,
        sample: &crate::config_file::SampleDto,
    ) {
        use crate::config_file::{self, FileConfig, LookupSourceDto, LookupTableDto, PipelineDto};
        use crate::leader::git;
        use crate::leader::store::Actor;

        let _ = std::fs::remove_dir_all(data);
        let repo = git::repo_path(data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();

        let shared = FileConfig {
            sources: serde_json::from_value(serde_json::json!([
                { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
            ]))
            .unwrap(),
            lookup_tables: vec![LookupTableDto {
                id: "geo".to_string(),
                fields: Vec::new(),
                source: LookupSourceDto::Csv {
                    path: Some("lookups/geo.csv".to_string().try_into().unwrap()),
                    delimiter: ",".to_string(),
                },
            }],
            pipelines: vec![
                PipelineDto {
                    folder: None,
                    id: "enrich".to_string(),
                    name: "enrich".to_string(),
                    steps: vec![eval_step("mark", "enriched", "true")],
                    produces: vec![],
                },
                PipelineDto {
                    folder: None,
                    id: "staff".to_string(),
                    name: "staff".to_string(),
                    steps: vec![eval_step("next", "next", "action_id + 1")],
                    produces: vec![],
                },
            ],
            ..empty_file()
        };

        let mut csv = crate::lookup::store::Incoming::new(&repo).unwrap();
        std::io::Write::write_all(&mut csv, b"city_id,country\n1,US\n").unwrap();
        let pointer = csv.finish(None).unwrap().text().into_bytes();
        let bundle = |prefix: &str, file: &FileConfig| {
            config_file::bundle_files(file)
                .unwrap()
                .into_iter()
                .map(move |(path, content)| git::FileEdit {
                    path: format!("{prefix}/{path}"),
                    content: Some(content),
                })
                .collect::<Vec<_>>()
        };
        let mut edits = bundle(config_file::SHARED_DIR, &shared);
        edits.extend(bundle("groups/west", group));
        edits.push(git::FileEdit {
            path: format!("{}/lookups/geo.csv", config_file::SHARED_DIR),
            content: Some(pointer),
        });
        edits.push(git::FileEdit {
            path: format!("groups/west/{}", config_file::sample_path(&sample.id).unwrap()),
            content: Some(config_file::sample_bytes(sample)),
        });
        let parent = git::main_head(&repo).unwrap();
        git::commit_edits(&repo, "work", &parent, None, &edits, "seed", &Actor::system()).unwrap();
    }

    /// A group's pipeline previews against `shared/` merged in, as it runs once deployed: it calls a pipeline and
    /// reads a lookup table that only `shared/` declares, and the table's file resolves under `shared/` rather than
    /// the group's own subtree.
    #[test]
    fn a_group_preview_calls_a_shared_pipeline_and_reads_a_shared_table() {
        use crate::config_file;

        let data = std::env::temp_dir().join(format!("smeltr-preview-shared-{}", std::process::id()));
        let group = audit_calling_shared();
        let sample = config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: None,
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        seed_west_over_shared(&data, &group, &sample);

        // The editor sends only the group's own bundle.
        let response = super::preview_on(
            &data,
            "work",
            "west",
            &Access::Administrator,
            super::PreviewRequest {
                config: serde_json::to_string(&group).unwrap(),
                pipeline: None,
                sample: Some(sample.id.clone()),
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            None,
        )
        .unwrap();

        assert!(
            response.succeeded(),
            "{:?}",
            response.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        let row = response.rows[0].json.as_ref().expect("the row survives");
        assert_eq!(
            row["enriched"],
            serde_json::json!(true),
            "the shared pipeline ran: {row}"
        );
        assert_eq!(
            row["country"],
            serde_json::json!("US"),
            "the shared table's file resolved: {row}"
        );

        // A group with no pipeline of its own does not preview one of shared's.
        assert!(
            !super::preview_on(
                &data,
                "work",
                "west",
                &Access::Administrator,
                super::PreviewRequest {
                    config: serde_json::to_string(&empty_file()).unwrap(),
                    pipeline: None,
                    sample: Some(sample.id.clone()),
                    show_internal: false,
                    filter: None,
                    attribution: false,
                    stops_early: false,
                    as_sample: None,
                    dictionary: false,
                    test: None,
                    locked: None,
                },
                None,
            )
            .unwrap()
            .succeeded()
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// With no sample chosen, a pipeline is checked against the fields its sources give: `_raw` and `__source` fields
    /// for Kafka, columns for PostgreSQL. A shared pipeline's sources are those of every group that routes to it.
    #[test]
    fn with_no_sample_a_pipeline_is_checked_against_its_sources_fields() {
        let data = std::env::temp_dir().join(format!("smeltr-preview-sources-{}", std::process::id()));
        let sample = config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: None,
            table: CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        let errors = |sources: &[&str], expr: &str, sample_id: Option<&str>, access: &Access| -> Vec<String> {
            let routes: Vec<_> = (sources.iter())
                .map(|id| serde_json::json!({"id": id, "source": id, "pipeline": "staff", "deliver": []}))
                .collect();
            let group = serde_json::from_value(serde_json::json!({
                "version": 1,
                "sources": [
                    {"id": "kafka", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"},
                    {"id": "audits", "type": "postgres", "host": "db", "database": "d", "user": "u",
                     "query": "SELECT action_id FROM audits", "mode": {"type": "everyPoll"},
                     "fields": [{"name": "action_id", "type": "i64"}]},
                ],
                "routes": routes,
            }));
            seed_west_over_shared(&data, &group.unwrap(), &sample);
            // The shared pipeline as it is being edited, with `expr` not saved yet.
            let edited = config_file::FileConfig {
                pipelines: vec![config_file::PipelineDto {
                    folder: None,
                    id: "staff".to_string(),
                    name: "staff".to_string(),
                    steps: vec![eval_step("next", "next", expr)],
                    produces: vec![],
                }],
                ..empty_file()
            };
            let request = PreviewRequest {
                config: serde_json::to_string(&edited).unwrap(),
                pipeline: Some("staff".to_string()),
                sample: sample_id.map(str::to_string),
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            };
            let given = sample_id.map(|_| sample.clone());
            let answer = preview_on(&data, "work", "shared", access, request, given).unwrap();
            answer.errors.into_iter().map(|e| e.message).collect()
        };
        let all = &Access::Administrator;
        let none: Vec<String> = Vec::new();

        assert_eq!(errors(&["kafka"], "__source.topic", None, all), none);
        assert_eq!(errors(&["audits"], "action_id + 1", None, all), none);
        assert_ne!(
            errors(&["kafka"], "action_id + 1", None, all),
            none,
            "Kafka gives no such field"
        );
        assert_ne!(
            errors(&["audits"], "_raw", None, all),
            none,
            "PostgreSQL gives no `_raw`"
        );

        let both = &["kafka", "audits"];
        assert_eq!(
            errors(both, "__source.topic", None, all),
            none,
            "it fits the first source"
        );
        assert_eq!(
            errors(both, "action_id + 1", None, all),
            none,
            "it fits the second source"
        );
        assert_ne!(
            errors(both, "[__source.topic, action_id.str()]", None, all),
            none,
            "it fits neither"
        );
        assert_eq!(
            errors(both, "missing", None, all).len(),
            1,
            "one source's errors show, not each one's"
        );

        assert_eq!(errors(&[], "_raw", None, all), none, "no route runs it");
        assert_ne!(errors(&[], "__source.topic", None, all), none, "no route runs it");
        assert_ne!(
            errors(&["kafka"], "__source.topic", Some("s"), all),
            none,
            "the sample decides"
        );
        let outsider = &Access::of(&[], &[]);
        assert_ne!(
            errors(&["kafka"], "__source.topic", None, outsider),
            none,
            "a source its reader may not see"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A step's completions read the sample's columns and what `shared/`'s pipelines and tables write, as a preview of
    /// the group's pipeline does.
    #[test]
    fn a_group_s_completions_read_its_sample_and_shared() {
        use crate::config_file;

        let data = std::env::temp_dir().join(format!("smeltr-completions-shared-{}", std::process::id()));
        let mut group = audit_calling_shared();
        (group.pipelines[0].steps).push(eval_step("last", "copied", "country"));
        group.routes = serde_json::from_value(serde_json::json!([
            {"id": "r", "source": "orders", "pipeline": "audit", "deliver": []},
            {"id": "s", "source": "audits", "pipeline": "audit", "deliver": []}
        ]))
        .unwrap();
        group.sources = serde_json::from_value(serde_json::json!([
            {"id": "audits", "type": "postgres", "host": "db", "database": "d", "user": "u",
             "query": "SELECT action_id FROM audits", "mode": {"type": "everyPoll"},
             "fields": [{"name": "action_id", "type": "i64"}]}
        ]))
        .unwrap();
        let config = serde_json::to_string(&group).unwrap();
        let mut sample = config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: None,
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        seed_west_over_shared(&data, &group, &sample);
        let ask = |text: &str, sample: Option<&str>, given| {
            let asked = CompletionsRequest {
                config: config.clone(),
                pipeline: Some("audit".to_string()),
                sample: sample.map(str::to_string),
                text: text.to_string(),
                dot: text.len() - 1,
                at: engine::DotAt::Step("last".to_string()),
            };
            let answer = super::completions_on(&data, "work", "west", &Access::Administrator, asked, given)
                .map(|c| serde_json::json!(c)["ty"].clone());
            answer.map_err(|refusal| refusal.message())
        };
        assert_eq!(
            ask("enriched.", None, None),
            Ok("bool".into()),
            "a shared pipeline wrote it"
        );
        assert_eq!(
            ask("country.", None, None),
            Ok("variant".into()),
            "a shared table holds it"
        );
        assert_eq!(
            ask("__source.topic.", None, None),
            Ok("str".into()),
            "with no sample, its first source gives it"
        );
        assert_eq!(
            ask("action_id.", None, None),
            Ok("i64".into()),
            "its second source gives it"
        );
        assert_eq!(ask("__source.name.", None, None), Ok("str".into()), "both give it");
        let source = ask("__source.", None, None).unwrap().to_string();
        assert!(
            source.contains("topic: str") && source.contains("database: str"),
            "{source}"
        );
        assert_eq!(ask("__source.topic.", Some("s"), None), Ok(serde_json::Value::Null));
        assert_eq!(ask("attempt.", Some("s"), None), Ok(serde_json::Value::Null));

        // The records of a capture stand in for the branch's sample.
        sample.table = table(
            &[column("_raw", "str"), column("attempt", "i64")],
            vec![serde_json::from_value(serde_json::json!({ "_raw": "{}", "attempt": 1 })).unwrap()],
        );
        assert_eq!(ask("attempt.", Some("s"), Some(sample)), Ok("i64".into()));
        let missing = ask("attempt.", Some("gone"), None).unwrap_err();
        assert!(missing.contains("gone"), "{missing}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A capture filter's check reads the route's pipeline through `shared/`, which the group's config calls.
    #[test]
    fn a_group_s_capture_filter_check_reads_shared() {
        let data = std::env::temp_dir().join(format!("smeltr-filter-shared-{}", std::process::id()));
        let mut group = audit_calling_shared();
        let bundle = serde_json::json!({
            "version": crate::config_file::CURRENT_VERSION,
            "destinations": [{ "id": "out", "type": "kafka", "brokers": "b1:9092", "defaultTopic": "out" }],
            "routes": [{ "id": "r", "source": "orders", "pipeline": "audit", "deliver": [{ "to": ["out"] }] }],
        });
        let routed: crate::config_file::FileConfig = serde_json::from_value(bundle).unwrap();
        (group.destinations, group.routes) = (routed.destinations, routed.routes);
        let sample = crate::config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: None,
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        seed_west_over_shared(&data, &group, &sample);
        let check = |group: &crate::config_file::FileConfig, text: &str| {
            let mut config = serde_json::to_string(group).unwrap();
            let (_, declared_at) = super::as_it_runs_on(&data, "work", "west", &mut config).unwrap();
            let asked = CaptureFilterRequest {
                config,
                text: text.to_string(),
                destination: "out".to_string(),
            };
            let answer = check_capture_filter(&asked, &declared_at).unwrap_or_else(|e| panic!("{}", e.message()));
            serde_json::json!(answer)
        };
        assert_eq!(check(&group, "enriched")["reads"], 1);
        let skipped = check(&group, "enriched + 1 > 1");
        assert_eq!(
            (&skipped["reads"], skipped["skips"].as_array().unwrap().len()),
            (&0.into(), 1)
        );

        // A group with no pipeline of its own can still route to one of shared's.
        group.pipelines.clear();
        group.routes[0].pipeline = "enrich".to_string();
        assert_eq!(check(&group, "enriched")["reads"], 1);
        std::fs::remove_dir_all(&data).ok();
    }

    /// A preview's config may leave out the schemas its pipeline produces, and the preview holds the rows to the
    /// branch's: the editor does not send a standard's megabytes with every edit.
    #[test]
    fn a_preview_takes_the_schemas_its_config_leaves_out_from_the_branch() {
        use crate::config_file;

        let data = std::env::temp_dir().join(format!("smeltr-preview-schemas-{}", std::process::id()));
        let mut group = audit_calling_shared();
        group.pipelines[0].produces = vec!["audit-out".to_string()];
        group.schemas = vec![
            serde_json::from_value(serde_json::json!({
                "id": "audit-out",
                "fields": [{ "field": "reviewer", "type": "str", "requirement": "recommended" }]
            }))
            .unwrap(),
        ];
        let sample = config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: None,
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        seed_west_over_shared(&data, &group, &sample);

        let sent = config_file::FileConfig {
            schemas: vec![],
            ..group
        };
        let response = super::preview_on(
            &data,
            "work",
            "west",
            &Access::Administrator,
            super::PreviewRequest {
                config: serde_json::to_string(&sent).unwrap(),
                pipeline: None,
                sample: Some(sample.id.clone()),
                show_internal: false,
                filter: None,
                attribution: false,
                stops_early: false,
                as_sample: None,
                dictionary: false,
                test: None,
                locked: None,
            },
            None,
        )
        .unwrap();

        assert!(
            response.succeeded(),
            "{:?}",
            response.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        let missing: Vec<_> = response.missing.iter().map(|m| m.path.as_str()).collect();
        assert_eq!(missing, ["reviewer"], "the branch's schema held the rows");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A group's routes preview against `shared/` merged in, as they run once deployed: a group route reads a source
    /// only `shared/` declares into a pipeline that calls a shared pipeline and reads a shared lookup table.
    #[test]
    fn a_group_route_preview_calls_a_shared_pipeline_and_reads_a_shared_table() {
        use crate::config_file;

        let data = std::env::temp_dir().join(format!("smeltr-route-preview-shared-{}", std::process::id()));
        let group = config_file::FileConfig {
            destinations: serde_json::from_value(serde_json::json!([
                { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
            ]))
            .unwrap(),
            routes: serde_json::from_value(serde_json::json!([
                { "id": "audit-orders", "source": "orders", "condition": null, "pipeline": "audit",
                  "deliver": [ { "to": ["es-prod"] } ] }
            ]))
            .unwrap(),
            ..audit_calling_shared()
        };
        let sample = config_file::SampleDto {
            id: "s".to_string(),
            name: "s".to_string(),
            source: Some("orders".to_string()),
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        seed_west_over_shared(&data, &group, &sample);

        // The editor sends only the group's own bundle.
        let response = super::route_preview_on(
            &data,
            "work",
            "west",
            super::RoutePreviewRequest {
                config: serde_json::to_string(&group).unwrap(),
                sample: Some(sample.id.clone()),
                source: None,
                test: None,
            },
            None,
        )
        .unwrap();

        assert!(
            response.succeeded(),
            "{:?}",
            response.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(response.route_ids, vec!["audit-orders"]);
        assert_eq!(response.route_names, vec!["orders \u{2192} audit"]);
        let through = &response.rows[0].through;
        assert_eq!(through.len(), 1, "the group's route took the record");
        let document: serde_json::Value = serde_json::from_str(&through[0].documents[0].document).unwrap();
        assert_eq!(
            document["enriched"],
            serde_json::json!(true),
            "the shared pipeline ran: {document}"
        );
        assert_eq!(
            document["country"],
            serde_json::json!("US"),
            "the shared table's file resolved: {document}"
        );

        // A held capture routes in place of a saved sample, and a request naming neither is refused.
        let request = |source: Option<&str>| super::RoutePreviewRequest {
            config: serde_json::to_string(&group).unwrap(),
            sample: None,
            source: source.map(str::to_string),
            test: None,
        };
        let held = config_file::SampleDto {
            id: "c1".to_string(),
            ..sample.clone()
        };
        let captured = super::route_preview_on(&data, "work", "west", request(None), Some(held.clone())).unwrap();
        assert_eq!(captured.route_ids, vec!["audit-orders"]);
        assert_eq!(captured.rows[0].through.len(), 1, "the held capture was routed");
        assert!(super::route_preview_on(&data, "work", "west", request(None), None).is_err());
        // Records that name no source, as a capture at a destination holds, route from the source the request names;
        // records that name one keep it.
        let sourceless = config_file::SampleDto {
            source: None,
            ..held.clone()
        };
        assert!(
            super::route_preview_on(&data, "work", "west", request(None), Some(sourceless.clone())).is_err(),
            "with no source anywhere, routing has nothing to select on"
        );
        let named = super::route_preview_on(&data, "work", "west", request(Some("orders")), Some(sourceless)).unwrap();
        assert_eq!(
            named.rows[0].through.len(),
            1,
            "routed from the source the request names"
        );
        let kept = super::route_preview_on(&data, "work", "west", request(Some("elsewhere")), Some(held)).unwrap();
        assert_eq!(kept.rows[0].through.len(), 1, "the sample's own source wins");
        std::fs::remove_dir_all(&data).ok();
    }

    /// `RoutePreviewThrough::route` and `RoutePreviewRow::matched` are indices into the compiled topology, which
    /// has no id of its own; `route_ids` is what resolves one of those indices back to the id the config gave that
    /// route, stable across an edit that reindexes the routes above it.
    #[test]
    fn route_ids_resolves_an_index_to_the_id_the_config_gave_that_route() {
        use crate::config_file;

        let config = r#"{
          "version": 1,
          "sources": [
            { "id": "orders", "type": "kafka", "brokers": "b1:9092", "topics": ["orders"], "groupId": "smeltr" }
          ],
          "destinations": [
            { "id": "es-prod", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "orders" }
          ],
          "pipelines": [
            { "id": "audit", "name": "Audit", "steps": [
              { "id": "mark", "type": "eval", "assignments": [ { "target": "seen", "expr": "true" } ] }
            ] }
          ],
          "routes": [
            { "id": "first-route", "source": "orders", "condition": null, "pipeline": "audit",
              "deliver": [ { "to": ["es-prod"] } ] },
            { "id": "second-route", "source": "orders", "condition": null, "pipeline": "audit",
              "deliver": [ { "to": ["es-prod"] } ] }
          ]
        }"#;
        let sample = config_file::SampleDto {
            id: "s1".to_string(),
            name: "s1".to_string(),
            source: Some("orders".to_string()),
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object("{}".to_string())]),
            unknown: Default::default(),
        };
        let at = config_file::BundleAt::Dir(std::path::PathBuf::from("."));
        let declared_at = super::single_origin_declared_at(config, &at);

        let response = super::run_route_preview(config, sample, declared_at).unwrap();

        assert!(
            response.succeeded(),
            "{:?}",
            response.errors.iter().map(|e| &e.message).collect::<Vec<_>>()
        );
        assert_eq!(response.route_ids, vec!["first-route", "second-route"]);
        // A locked test records the pipeline's id, which a rename keeps; a reader is shown its name.
        assert_eq!(response.route_pipeline_ids, vec!["audit", "audit"]);
        assert_eq!(response.route_pipelines, vec!["Audit", "Audit"]);
    }
}
