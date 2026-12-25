//! `smeltr-demo`, the website demo's preview service, built only into the demo's image.
//!
//! The demo runs the real GUI in a visitor's browser over a leader the page itself plays: it holds the visitor's
//! bundle, samples and fleet. What only the engine can answer comes here -- a preview, a route preview, a save's
//! validation, a line breaker's verdict, which records a capture filter keeps, a scope's
//! tests and what they make of it, a branch's map, what a captured sample reads as, the schema catalog, what breaks
//! a schema in a group and what a branch changed. Each request carries the bundle and the sample it is about, so
//! nothing is stored and one visitor never sees another. Every answer comes from the functions the leader's own
//! routes call (`smeltr::leader::preview`, `smeltr::leader::map`, `smeltr::leader::onboard`,
//! `smeltr::leader::schema_catalog`, `smeltr::leader::git`).
//!
//! It is public and unauthenticated, so it reads nothing a request names but the lookup tables under
//! `SMELTR_DEMO_BUNDLE`'s `lookups/`, takes a bounded body, bounded samples and bounded routes, and runs as many
//! requests at once as there are cores. Rate limits, cross-origin headers and the network it may not reach are the
//! container's.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Json, State};
use axum::routing::{get, post};
use smeltr::config_file::{self, BundleAt, DeclaredAt, FileConfig, RawBundle, SampleDto, TestDto, TestSummary};
use smeltr::leader::api::docs;
use smeltr::leader::envelope::{ApiError, Empty, Envelope, Refusal};
use smeltr::leader::git;
use smeltr::leader::preview::{
    self, CaptureFilterCheck, CaptureFilterRequest, Completions, CompletionsRequest, DotAt, FormatRequest, Formatted,
    LineBreakerRequest, Preview, PreviewRequest, RoutePreview, TestResult, format_code, line_breaker_verdict,
    lock_test, run_preview, run_route_preview, run_test,
};
use smeltr::leader::schema_catalog as catalog;
use tokio::sync::Semaphore;

/// `work`, holding `_core` until it ends.
fn work_on<T>(_core: tokio::sync::OwnedSemaphorePermit, work: impl FnOnce() -> T) -> T {
    work()
}

/// A demo's bundle and samples are a few hundred records; anything far past that is not a visitor's.
const BODY_LIMIT_BYTES: usize = 4 * 1024 * 1024;

/// How long a request may wait for a core and run. A preview cannot be stopped part way, so one that runs past this
/// is answered as failed and finishes on its own, holding its core: the semaphore keeps such runs from piling up.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// The most routes a request's bundles may declare between them. A route preview runs every record through every
/// route, so routes and records together bound what one request costs.
const MAX_ROUTES: usize = 200;

/// `Err` with what to tell the visitor when a request is bigger than the demo runs: a sample past what a sample may
/// hold (`config_file::MAX_SAMPLE_RECORDS`), or more than [`MAX_ROUTES`] routes. Refused before it takes a core.
fn refuse_oversized<'a>(
    bundles: impl IntoIterator<Item = &'a FileConfig>,
    samples: impl IntoIterator<Item = &'a SampleDto>,
) -> Result<(), Refusal> {
    let too_large = |message: String| Refusal::new(axum::http::StatusCode::PAYLOAD_TOO_LARGE, message);
    let routes: usize = bundles.into_iter().map(|b| b.routes.len()).sum();
    if routes > MAX_ROUTES {
        return Err(too_large(format!(
            "the demo runs at most {MAX_ROUTES} routes and this request has {routes}"
        )));
    }
    samples
        .into_iter()
        .try_for_each(|s| config_file::refuse_sample_size(s.table.rows.len()))
        .map_err(too_large)
}

/// What [`Service::run`] answers when the run did not finish.
fn unavailable<T: Default>(message: String) -> Envelope<T> {
    Envelope::refused(Refusal::unavailable(message))
}

#[derive(Clone)]
struct Service {
    /// Where every lookup table a request declares resolves: its file must sit under this directory's `lookups/`.
    bundle: PathBuf,
    cores: Arc<Semaphore>,
}

/// The bundle a request is about: a worker group's own, merged with `shared/` as the group runs once deployed. With
/// no group, `shared` is the bundle.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Bundle {
    #[serde(default)]
    shared: Option<FileConfig>,
    #[serde(default)]
    group: Option<FileConfig>,
    #[serde(default)]
    group_id: Option<String>,
}

impl Bundle {
    fn files(&self) -> impl Iterator<Item = &FileConfig> {
        self.shared.iter().chain(self.group.iter())
    }

    /// What a preview of `pipeline` runs, as the leader's does: the merged bundle with `pipeline`, or, naming none,
    /// the group's own first. A group with none of its own previews unmerged, and says so.
    fn previewed(self, pipeline: Option<String>) -> Result<(FileConfig, Option<String>), String> {
        match (self.group, pipeline) {
            (Some(group), None) if group.pipelines.is_empty() => Ok((group, None)),
            (group, pipeline) => {
                let bundle = Bundle { group, ..self };
                let (file, first) = bundle.merged()?;
                Ok((file, pipeline.or(first)))
            }
        }
    }

    /// The merged bundle, and the first pipeline that is the group's own.
    fn merged(self) -> Result<(FileConfig, Option<String>), String> {
        let raw = |file: FileConfig| RawBundle::current(file);
        match (self.shared, self.group, self.group_id) {
            (Some(shared), Some(group), Some(id)) => {
                let first = group.pipelines.first().map(|p| p.id.clone());
                Ok((smeltr::leader::map::merged_file(&raw(shared), &raw(group), &id), first))
            }
            (shared, None, _) => {
                let file = shared.ok_or("a request names no bundle")?;
                Ok((file, None))
            }
            (_, Some(_), _) => Err("a group's bundle needs the shared bundle and the group's id beside it".into()),
        }
    }
}

impl Service {
    fn declared_at(&self, file: &FileConfig) -> DeclaredAt {
        let at = BundleAt::Dir(self.bundle.clone());
        file.lookup_tables.iter().map(|t| (t.id.clone(), at.clone())).collect()
    }

    /// `bundle` merged with `shared/`, as `config_file` JSON, and where each table in it resolves: what a run takes.
    fn runnable(&self, bundle: Bundle) -> Result<(String, DeclaredAt), Refusal> {
        let (file, _) = bundle.merged().map_err(Refusal::invalid)?;
        let declared_at = self.declared_at(&file);
        let config = serde_json::to_string(&file).map_err(|e| Refusal::internal(e.to_string()))?;
        Ok((config, declared_at))
    }

    /// Runs `run` on a core, giving it `bundle` as it runs, and `samples`.
    async fn over<T, S>(
        &self,
        bundle: Bundle,
        samples: S,
        run: impl FnOnce(String, DeclaredAt, S) -> Envelope<T> + Send + 'static,
    ) -> Envelope<T>
    where
        T: Default + Send + 'static,
        S: Send + 'static,
        for<'a> &'a S: IntoIterator<Item = &'a SampleDto>,
    {
        if let Err(e) = refuse_oversized(bundle.files(), &samples) {
            return Envelope::refused(e);
        }
        let s = self.clone();
        self.run(unavailable, move || match s.runnable(bundle) {
            Ok((config, declared_at)) => run(config, declared_at, samples),
            Err(e) => Envelope::refused(e),
        })
        .await
    }

    /// `work` on a core, or a failure once [`REQUEST_TIMEOUT`] passes.
    async fn run<T: Send + 'static>(
        &self,
        failed: impl FnOnce(String) -> T,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        let cores = self.cores.clone();
        let ran = tokio::time::timeout(REQUEST_TIMEOUT, async move {
            let core = cores.acquire_owned().await.map_err(|e| e.to_string())?;
            // Held by the run itself, not by this wait: a run past the timeout keeps its core until it ends.
            tokio::task::spawn_blocking(move || work_on(core, work))
                .await
                .map_err(|e| e.to_string())
        })
        .await;
        match ran {
            Ok(Ok(answer)) => answer,
            Ok(Err(e)) => failed(format!("internal error: {e}")),
            Err(_) => failed("this took too long for the demo to run".into()),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreviewBody {
    #[serde(flatten)]
    bundle: Bundle,
    #[serde(default)]
    pipeline: Option<String>,
    #[serde(default)]
    sample: Option<SampleDto>,
    #[serde(default)]
    show_internal: bool,
    #[serde(default)]
    filter: Option<String>,
    #[serde(default)]
    attribution: bool,
    #[serde(default)]
    stops_early: bool,
    #[serde(default)]
    as_sample: Option<smeltr::leader::preview::ShownCut>,
    #[serde(default)]
    dictionary: bool,
}

async fn preview(State(service): State<Service>, Json(body): Json<PreviewBody>) -> Envelope<Preview> {
    let failed = |e: String| Preview::failed("load", vec![ApiError::new(e)], vec![]);
    if let Err(e) = refuse_oversized(body.bundle.files(), body.sample.iter()) {
        return Envelope::refused(e);
    }
    let s = service.clone();
    service
        .run(unavailable, move || {
            let (file, pipeline) = match body.bundle.previewed(body.pipeline) {
                Ok(previewed) => previewed,
                Err(e) => return failed(e),
            };
            let declared_at = s.declared_at(&file);
            let config = match serde_json::to_string(&file) {
                Ok(config) => config,
                Err(e) => return Envelope::refused(Refusal::internal(e.to_string())),
            };
            let table = body.sample.map(|s| s.table).unwrap_or_default();
            let req = PreviewRequest {
                config,
                pipeline,
                sample: None,
                show_internal: body.show_internal,
                filter: body.filter,
                attribution: body.attribution,
                stops_early: body.stops_early,
                as_sample: body.as_sample,
                dictionary: body.dictionary,
                test: None,
                locked: None,
            };
            run_preview(req, declared_at, &table)
        })
        .await
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoutePreviewBody {
    #[serde(flatten)]
    bundle: Bundle,
    sample: SampleDto,
}

async fn route_preview(State(service): State<Service>, Json(body): Json<RoutePreviewBody>) -> Envelope<RoutePreview> {
    let run = |config: String, declared_at, [sample]: [_; 1]| run_route_preview(&config, sample, declared_at);
    service.over(body.bundle, [body.sample], run).await
}

#[derive(serde::Deserialize)]
struct CaptureFilterCheckBody {
    #[serde(flatten)]
    bundle: Bundle,
    text: String,
    destination: String,
}

/// How a capture filter at a destination reads each route delivering there.
async fn check_capture_filter(
    State(service): State<Service>,
    Json(body): Json<CaptureFilterCheckBody>,
) -> Envelope<CaptureFilterCheck> {
    let (text, destination) = (body.text, body.destination);
    let check = move |config, declared_at, _| {
        let asked = CaptureFilterRequest {
            config,
            text,
            destination,
        };
        preview::check_capture_filter(&asked, &declared_at).into()
    };
    service.over(body.bundle, None, check).await
}

#[derive(serde::Deserialize)]
struct CompletionsBody {
    #[serde(flatten)]
    bundle: Bundle,
    #[serde(default)]
    pipeline: Option<String>,
    #[serde(default)]
    sample: Option<SampleDto>,
    text: String,
    dot: usize,
    at: DotAt,
}

async fn completions(State(service): State<Service>, Json(body): Json<CompletionsBody>) -> Envelope<Completions> {
    let (pipeline, text, dot, at) = (body.pipeline, body.text, body.dot, body.at);
    let complete = move |config, declared_at, sample: Option<SampleDto>| {
        let asked = CompletionsRequest {
            config,
            pipeline,
            sample: None,
            text,
            dot,
            at,
        };
        let columns = sample.map(|s| s.table.columns).unwrap_or_default();
        preview::completions(&asked, &declared_at, &columns).into()
    };
    service.over(body.bundle, body.sample, complete).await
}

/// What a save of this bundle would refuse it for, each error where the editor puts it. `ok` when a save would take
/// it.
async fn validate(State(service): State<Service>, Json(bundle): Json<Bundle>) -> Envelope {
    if let Err(e) = refuse_oversized(bundle.files(), []) {
        return Envelope::refused(e);
    }
    let s = service.clone();
    service
        .run(unavailable, move || {
            let (file, _) = match bundle.merged() {
                Ok(merged) => merged,
                Err(e) => return Envelope::refused(Refusal::invalid(e)),
            };
            let declared_at = s.declared_at(&file);
            let errors = config_file::validation_errors_at(file, &declared_at);
            let status = match errors.is_empty() {
                true => axum::http::StatusCode::OK,
                false => axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            };
            Envelope::with(Empty, status, errors.iter().map(ApiError::from_validation).collect())
        })
        .await
}

async fn line_breaker(State(service): State<Service>, Json(req): Json<LineBreakerRequest>) -> Envelope {
    service.run(unavailable, move || line_breaker_verdict(req)).await
}

async fn format(State(service): State<Service>, Json(req): Json<FormatRequest>) -> Envelope<Formatted> {
    service.run(unavailable, move || format_code(req)).await
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestsBody {
    #[serde(flatten)]
    bundle: Bundle,
    /// Every test the scope holds.
    #[serde(default)]
    tests: Vec<TestDto>,
    /// Every sample the scope holds, which the tests run over.
    #[serde(default)]
    samples: Vec<SampleDto>,
    /// The tests to run, by id. None runs none: the summaries alone are a listing.
    #[serde(default)]
    run: Vec<String>,
}

#[derive(Default, serde::Serialize)]
struct Tests {
    tests: Vec<TestSummary>,
    results: Vec<TestResult>,
}

/// A scope's tests as the leader lists them, and what each named in `run` makes of the bundle, as the leader runs
/// them (`smeltr::leader::preview::run_test`).
async fn tests(State(service): State<Service>, Json(body): Json<TestsBody>) -> Envelope<Tests> {
    if let Err(e) = refuse_oversized(body.bundle.files(), &body.samples) {
        return Envelope::refused(e);
    }
    let s = service.clone();
    service
        .run(unavailable, move || {
            let scope = body
                .bundle
                .group_id
                .clone()
                .unwrap_or_else(|| config_file::SHARED_DIR.to_string());
            let (config, declared_at) = match s.runnable(body.bundle) {
                Ok(runnable) => runnable,
                Err(e) => return Envelope::refused(e),
            };
            let results = body
                .run
                .iter()
                .filter_map(|id| body.tests.iter().find(|t| &t.id == id))
                .map(|test| {
                    let sample = body.samples.iter().find(|s| s.id == test.sample).cloned();
                    run_test(test, &scope, &config, Ok(sample), &declared_at)
                })
                .collect();
            Envelope::ok(Tests {
                tests: body.tests.iter().map(TestDto::summary).collect(),
                results,
            })
        })
        .await
}

#[derive(serde::Deserialize)]
struct TestLockBody {
    #[serde(flatten)]
    bundle: Bundle,
    /// Every sample the scope holds, one of which the test runs over.
    #[serde(default)]
    samples: Vec<SampleDto>,
    lock: config_file::Lock,
}

/// What locking `lock` holds of the bundle, as the leader locks it (`smeltr::leader::preview::lock_test`).
async fn test_lock(State(service): State<Service>, Json(body): Json<TestLockBody>) -> Envelope<config_file::Locked> {
    if let Err(e) = refuse_oversized(body.bundle.files(), &body.samples) {
        return Envelope::refused(e);
    }
    let s = service.clone();
    service
        .run(unavailable, move || {
            let (config, declared_at) = match s.runnable(body.bundle) {
                Ok(runnable) => runnable,
                Err(e) => return Envelope::refused(e),
            };
            let sample = body.samples.into_iter().find(|s| s.id == body.lock.sample);
            match lock_test(&body.lock, &config, Ok(sample), &declared_at) {
                Ok(locked) => Envelope::ok(locked),
                Err(message) => Envelope::refused(Refusal::invalid(message)),
            }
        })
        .await
}

/// A whole branch: `shared/` and every worker group's own bundle.
#[derive(serde::Deserialize)]
struct Fleet {
    shared: FileConfig,
    #[serde(default)]
    groups: Vec<FleetGroup>,
}

#[derive(serde::Deserialize)]
struct FleetGroup {
    id: String,
    config: FileConfig,
}

/// The fleet's map of a branch, as the leader's `/api/map` draws it. The demo's fleet raises no warnings and keeps no
/// series; its measurements are the page's.
async fn map(State(service): State<Service>, Json(fleet): Json<Fleet>) -> Envelope<smeltr::leader::map::Map> {
    let bundles = std::iter::once(&fleet.shared).chain(fleet.groups.iter().map(|g| &g.config));
    if let Err(e) = refuse_oversized(bundles, []) {
        return Envelope::refused(e);
    }
    let at = BundleAt::Dir(service.bundle.clone());
    let raw = |file: FileConfig| RawBundle::current(file);
    service
        .run(unavailable, move || {
            let groups = fleet
                .groups
                .into_iter()
                .map(|g| smeltr::leader::map::GroupBundle {
                    id: g.id,
                    raw: raw(g.config),
                    at: at.clone(),
                })
                .collect();
            Envelope::ok(smeltr::leader::map::build(raw(fleet.shared), &at, groups, &[], None))
        })
        .await
}

/// One object of a branch: the leader's `/api/areas/{area}/{section}/{id}/connections` question, over the groups that
/// run it.
#[derive(serde::Deserialize)]
struct ConnectionsBody {
    #[serde(flatten)]
    fleet: Fleet,
    kind: config_file::Kind,
    id: String,
}

/// What a change to one object reaches, as the leader's `/api/areas/{area}/{section}/{id}/connections` answers it.
async fn connections(
    State(service): State<Service>,
    Json(body): Json<ConnectionsBody>,
) -> Envelope<smeltr::leader::connections::ObjectConnections> {
    let bundles = std::iter::once(&body.fleet.shared).chain(body.fleet.groups.iter().map(|g| &g.config));
    if let Err(e) = refuse_oversized(bundles, []) {
        return Envelope::refused(e);
    }
    let at = BundleAt::Dir(service.bundle.clone());
    let raw = |file: FileConfig| RawBundle::current(file);
    service
        .run(unavailable, move || {
            let groups: Vec<_> = body
                .fleet
                .groups
                .into_iter()
                .map(|g| smeltr::leader::map::GroupBundle {
                    id: g.id,
                    raw: raw(g.config),
                    at: at.clone(),
                })
                .collect();
            let object = config_file::Object::new(body.kind, &body.id);
            Envelope::ok(smeltr::leader::connections::of(
                &raw(body.fleet.shared),
                &groups,
                &object,
            ))
        })
        .await
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct CaptureFilterBody {
    #[serde(flatten)]
    bundle: Bundle,
    /// The source captured, by id.
    source: String,
    #[serde(default)]
    filter: Option<String>,
    /// What the source's workers read: the records the filter is asked about.
    sample: SampleDto,
}

#[derive(Default, serde::Serialize)]
struct Kept {
    /// By index into the sample's records.
    kept: Vec<usize>,
}

/// Which records a capture at a source keeps, by the filter a worker would compile for it
/// (`worker::capture::session::Filter`).
async fn capture_filter(State(service): State<Service>, Json(body): Json<CaptureFilterBody>) -> Envelope<Kept> {
    if let Err(e) = refuse_oversized(body.bundle.files(), [&body.sample]) {
        return Envelope::refused(e);
    }
    service
        .run(unavailable, move || {
            let (file, _) = match body.bundle.merged() {
                Ok(merged) => merged,
                Err(e) => return Envelope::refused(Refusal::invalid(e)),
            };
            let Some(source) = file.sources.iter().find(|s| s.id == body.source) else {
                let message = format!("this bundle declares no source {:?}", body.source);
                return Envelope::refused(Refusal::invalid(message));
            };
            let meta = source.kind.meta();
            let filter = match smeltr::worker::capture::session::Filter::compile(
                body.filter.as_deref(),
                meta.clone(),
                &source.id,
            ) {
                Ok(filter) => filter,
                Err(e) => return Envelope::refused(Refusal::invalid(e)),
            };
            let read = match smeltr::leader::preview::read_sample(&meta, &body.sample.table) {
                Ok(read) => read,
                Err(e) => return Envelope::refused(Refusal::invalid(e)),
            };
            let mut pool = smeltr::core::buffer::BufferPool::new();
            let decoded = meta.decode(&read.records, Some(&read.texts), None, Some(&source.id), &mut pool);
            let kept = filter.keeps(&decoded);
            decoded.batch.reclaim(&mut pool);
            Envelope::ok(Kept {
                kept: kept.iter().enumerate().filter(|(_, k)| **k).map(|(i, _)| i).collect(),
            })
        })
        .await
}

#[derive(serde::Deserialize)]
struct OnboardBody {
    records: Vec<smeltr::io::RecordObject>,
    /// Every captured record's `__source`, in order, when the page sends fewer records than it captured.
    #[serde(default)]
    filed: Option<Vec<serde_json::Value>>,
}

/// What a captured sample reads as, answered as the leader's `/api/preview/onboard` answers it. A sample past what one
/// may hold is refused with 413.
async fn onboard_propose(State(service): State<Service>, Json(body): Json<OnboardBody>) -> axum::response::Response {
    use axum::response::IntoResponse;
    if let Err(e) = config_file::refuse_sample_size(body.records.len()) {
        return Envelope::<Empty>::refused(Refusal::new(axum::http::StatusCode::PAYLOAD_TOO_LARGE, e)).into_response();
    }
    let proposed = service
        .run(Err, move || {
            Ok(smeltr::leader::onboard::propose(&body.records, body.filed.as_deref()))
        })
        .await;
    match proposed {
        Ok(proposal) => Json(proposal).into_response(),
        Err(e) => Envelope::<Empty>::refused(Refusal::unavailable(e)).into_response(),
    }
}

async fn schemas_read(
    State(service): State<Service>,
    Json(req): Json<catalog::ReadRequest>,
) -> Envelope<catalog::ReadSchema> {
    service
        .run(unavailable, move || {
            catalog::read(&req).map_err(Refusal::invalid).into()
        })
        .await
}

async fn schemas_standards(State(service): State<Service>) -> Envelope<catalog::Standards> {
    service.run(unavailable, || Envelope::ok(catalog::standards())).await
}

async fn schemas_export(
    State(service): State<Service>,
    Json(req): Json<catalog::ExportRequest>,
) -> Envelope<catalog::ExportedSchema> {
    service
        .run(unavailable, move || {
            catalog::export(&req).map_err(Refusal::invalid).into()
        })
        .await
}

#[derive(Default, serde::Serialize)]
struct SchemaFindings {
    findings: Vec<SchemaFindingOut>,
}

/// One finding, as the leader's `/api/branches/{name}/schema-findings` writes it but for its group, which the demo's
/// leader adds.
#[derive(serde::Serialize)]
struct SchemaFindingOut {
    pipeline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<String>,
    message: String,
    breaks: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    recommended: Option<smeltr::schema::Recommended>,
}

#[derive(serde::Deserialize)]
struct FindingsBody {
    #[serde(flatten)]
    bundle: Bundle,
    /// The bundle as main had it where the branch left it, whose findings are not the branch's.
    #[serde(default)]
    base: Option<Bundle>,
}

/// What breaks a schema in a group's bundle, beyond what already broke in `base`.
async fn schema_findings(State(service): State<Service>, Json(body): Json<FindingsBody>) -> Envelope<SchemaFindings> {
    let FindingsBody { bundle, base } = body;
    if let Err(e) = refuse_oversized(bundle.files().chain(base.iter().flat_map(Bundle::files)), []) {
        return Envelope::refused(e);
    }
    let s = service.clone();
    service
        .run(unavailable, move || {
            let base = base.and_then(|b| b.merged().ok()).map(|(file, _)| {
                let declared_at = s.declared_at(&file);
                (file, declared_at)
            });
            let found = bundle.merged().and_then(|(file, _)| {
                let declared_at = s.declared_at(&file);
                catalog::findings(file, &declared_at, base)
            });
            found
                .map(|found| SchemaFindings {
                    findings: (found.into_iter())
                        .map(|f| SchemaFindingOut {
                            pipeline: f.pipeline,
                            step: f.step,
                            message: f.message,
                            breaks: f.breaks,
                            recommended: f.recommended,
                        })
                        .collect(),
                })
                .map_err(Refusal::invalid)
                .into()
        })
        .await
}

/// One scope of a revision, as the demo's leader holds it: `shared` or a group's bundle, with the samples and the
/// tests beside it.
#[derive(serde::Deserialize)]
struct ScopeFiles {
    config: FileConfig,
    #[serde(default)]
    samples: Vec<SampleDto>,
    #[serde(default)]
    tests: Vec<TestDto>,
}

impl ScopeFiles {
    /// Every file this scope is stored as, under `scope`'s directory, by the writers the leader's saves use.
    fn files(&self, scope: &str, into: &mut BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        let dir = match scope {
            config_file::SHARED_DIR => config_file::SHARED_DIR.to_string(),
            group => config_file::group_subtree(group)?,
        };
        let mut put = |path: String, bytes: Vec<u8>| into.insert(format!("{dir}/{path}"), bytes);
        for (path, bytes) in config_file::bundle_files(&self.config).map_err(|e| e.to_string())? {
            put(path, bytes);
        }
        for sample in &self.samples {
            put(
                config_file::sample_path(&sample.id).map_err(|e| e.to_string())?,
                config_file::sample_bytes(sample),
            );
        }
        for test in &self.tests {
            put(
                config_file::test_path(&test.id).map_err(|e| e.to_string())?,
                config_file::test_bytes(test),
            );
        }
        Ok(())
    }
}

#[derive(serde::Deserialize)]
struct DiffBody {
    /// By scope: where the branch left `main`, and the branch.
    base: BTreeMap<String, ScopeFiles>,
    branch: BTreeMap<String, ScopeFiles>,
    #[serde(default)]
    path: Option<String>,
}

/// What a branch changed since it left `main`, as the leader's `/api/branches/{name}/diff` answers it.
async fn diff(State(service): State<Service>, Json(body): Json<DiffBody>) -> Envelope<git::Diff> {
    let configs = body.base.values().chain(body.branch.values()).map(|s| &s.config);
    let samples = body.base.values().chain(body.branch.values()).flat_map(|s| &s.samples);
    if let Err(e) = refuse_oversized(configs, samples) {
        return Envelope::refused(e);
    }
    service
        .run(unavailable, move || {
            let files = |scopes: &BTreeMap<String, ScopeFiles>| {
                let mut files = BTreeMap::new();
                for (scope, held) in scopes {
                    held.files(scope, &mut files)?;
                }
                Ok::<_, String>(files)
            };
            let (before, after) = match (files(&body.base), files(&body.branch)) {
                (Ok(before), Ok(after)) => (before, after),
                (Err(e), _) | (_, Err(e)) => return Envelope::refused(Refusal::invalid(e)),
            };
            git::diff_of_files(&before, &after, body.path.as_deref())
                .map_err(|e| Refusal::internal(e.to_string()))
                .into()
        })
        .await
}

fn app(service: Service) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/preview", post(preview))
        .route("/preview/capture-filter", post(check_capture_filter))
        .route("/preview/completions", post(completions))
        .route("/route-preview", post(route_preview))
        .route("/validate", post(validate))
        .route("/line-breaker", post(line_breaker))
        .route("/format", post(format))
        .route("/capture-filter", post(capture_filter))
        .route("/map", post(map))
        .route("/connections", post(connections))
        .route("/tests", post(tests))
        .route("/test-lock", post(test_lock))
        .route("/onboard/propose", post(onboard_propose))
        .route("/schemas/read", post(schemas_read))
        .route("/schemas/export", post(schemas_export))
        .route("/schemas/standards", post(schemas_standards))
        .route("/schema-findings", post(schema_findings))
        .route("/diff", post(diff))
        // The leader's own reads, whose question is in the query. The site passes on a POST alone.
        .route("/docs/page", post(docs::page))
        .layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES))
        .with_state(service)
}

fn main() {
    // The container runs this as PID 1, which the kernel lets ignore a SIGTERM it has no handler for, so the stop an
    // idle container is sent would never take. A preview holds nothing to drain.
    ctrlc::set_handler(|| std::process::exit(0)).expect("install the signal handler (called exactly once, at startup)");
    // The budgets a preview reads, refused now rather than part way through a request.
    smeltr::startup_config::check_lazy_settings();
    let bind = std::env::var("SMELTR_DEMO_BIND").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let bundle = PathBuf::from(std::env::var("SMELTR_DEMO_BUNDLE").unwrap_or_else(|_| "/demo".into()));
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let service = Service {
        bundle,
        cores: Arc::new(Semaphore::new(cores)),
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start the async runtime")
        .block_on(async move {
            let listener = tokio::net::TcpListener::bind(&bind)
                .await
                .unwrap_or_else(|e| panic!("bind {bind}: {e}"));
            eprintln!("smeltr-demo: serving previews on {bind}");
            axum::serve(listener, app(service)).await.expect("serve");
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A service over a bundle directory holding `lookups/users.csv`, with `secret.csv` beside `lookups/` where no
    /// table may reach it.
    fn service(name: &str) -> Service {
        let dir = std::env::temp_dir().join(format!("smeltr-demo-{name}-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("lookups")).unwrap();
        std::fs::write(dir.join("lookups/users.csv"), "user,dept\nann,netsec\n").unwrap();
        std::fs::write(dir.join("secret.csv"), "user,dept\nann,leaked\n").unwrap();
        Service {
            bundle: dir,
            cores: Arc::new(Semaphore::new(1)),
        }
    }

    /// A bundle with one pipeline looking each record's text up in a CSV table at `path`.
    fn looking_up(path: &str) -> serde_json::Value {
        serde_json::json!({
            "shared": {
                "version": 1,
                "lookupTables": [{"id": "users", "type": "csv", "path": path, "delimiter": ","}],
                "pipelines": [{"id": "p", "name": "p", "steps": [{
                    "id": "l", "type": "lookup", "input": "_raw", "table": "users", "matchKind": "exact",
                    "keyColumn": "user", "outputs": ["dept"]
                }]}]
            }
        })
    }

    fn sample(records: serde_json::Value) -> serde_json::Value {
        let table = smeltr::heartbeat::CaptureBatch::pasted(serde_json::from_value(records).unwrap());
        let mut sample = serde_json::to_value(table).unwrap();
        sample["id"] = "s".into();
        sample["name"] = "s".into();
        sample
    }

    async fn previewed(service: &Service, mut body: serde_json::Value) -> serde_json::Value {
        body["sample"] = sample(serde_json::json!([{"_raw": "ann"}]));
        let answer = preview(State(service.clone()), Json(serde_json::from_value(body).unwrap())).await;
        answer.to_json()
    }

    #[tokio::test]
    async fn a_preview_reads_a_table_under_the_bundle_s_lookups() {
        let answer = previewed(&service("reads"), looking_up("lookups/users.csv")).await;
        assert_eq!(answer["ok"], true, "{answer}");
        assert!(answer.to_string().contains("netsec"), "{answer}");
    }

    #[tokio::test]
    async fn a_table_outside_the_bundle_s_lookups_is_refused() {
        let service = service("refused");
        for path in ["secret.csv", "lookups/../secret.csv", "/etc/passwd"] {
            let answer = previewed(&service, looking_up(path)).await;
            assert_eq!(answer["ok"], false, "{path}: {answer}");
            assert!(!answer.to_string().contains("leaked"), "{path}: {answer}");
        }
    }

    #[tokio::test]
    async fn completions_read_the_sample_s_columns_and_refuse_too_many_records() {
        let complete = |text: &str, records: serde_json::Value| {
            let mut body = looking_up("lookups/users.csv");
            body["pipeline"] = "p".into();
            body["sample"] = sample(records);
            body["text"] = text.into();
            body["dot"] = (text.len() - 1).into();
            body["at"] = serde_json::json!({"step": "l"});
            let body = Json(serde_json::from_value(body).unwrap());
            async { completions(State(service("completions")), body).await.to_json() }
        };
        let raw = complete("_raw.", serde_json::json!([{"_raw": "ann"}])).await;
        assert_eq!((&raw["ok"], &raw["ty"]), (&true.into(), &"str".into()), "{raw}");
        let in_string = complete("\"a.", serde_json::json!([{"_raw": "ann"}])).await;
        assert_eq!((&in_string["ok"], &in_string["value"]), (&true.into(), &false.into()));

        let many = vec![serde_json::json!({"_raw": "x"}); config_file::MAX_SAMPLE_RECORDS + 1];
        let refused = complete("_raw.", many.into()).await;
        assert_eq!(refused["ok"], false, "{refused}");
    }

    #[tokio::test]
    async fn a_capture_filter_is_checked_against_the_routes_delivering_there() {
        let mut body = looking_up("lookups/users.csv");
        let shared = body["shared"].as_object_mut().unwrap();
        let bundle = serde_json::json!({
            "sources": [{"id": "in", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
            "destinations": [{"id": "out", "type": "kafka", "brokers": "b:9092", "defaultTopic": "t"}],
            "routes": [{"id": "r", "source": "in", "pipeline": "p", "deliver": [{"to": ["out"]}]}],
        });
        shared.extend(bundle.as_object().unwrap().clone());
        body["destination"] = "out".into();
        body["text"] = "_raw == \"ann\"".into();
        let body = Json(serde_json::from_value(body).unwrap());
        let answer = check_capture_filter(State(service("capture-filter")), body)
            .await
            .to_json();
        assert_eq!(
            (&answer["reads"], &answer["skips"]),
            (&1.into(), &serde_json::json!([])),
            "{answer}"
        );
    }

    #[tokio::test]
    async fn a_diff_is_what_the_branch_s_files_changed_from_main_s() {
        let scope = |sources: serde_json::Value| serde_json::json!({"config": {"version": 1, "sources": sources}, "samples": [], "tests": []});
        let source = serde_json::json!({"id": "fw", "type": "socketReceiver", "framing": "syslog", "port": 5514});
        let body = |path: Option<&str>| {
            serde_json::from_value(serde_json::json!({
                "base": {"shared": scope(serde_json::json!([])), "network": scope(serde_json::json!([]))},
                "branch": {"shared": scope(serde_json::json!([])), "network": scope(serde_json::json!([source]))},
                "path": path,
            }))
            .unwrap()
        };
        let answer = diff(State(service("diff")), Json(body(None))).await.to_json();
        assert_eq!(answer["ok"], true, "{answer}");
        assert_eq!(answer["files"].as_array().unwrap().len(), 1, "{answer}");
        assert_eq!(answer["files"][0]["path"], "groups/network/sources.json", "{answer}");
        assert_eq!(answer["files"][0]["status"], "M", "{answer}");
        assert!(
            answer["diff"].as_str().unwrap().contains("+    \"id\": \"fw\""),
            "{answer}"
        );

        let elsewhere = diff(State(service("diff-path")), Json(body(Some("shared/sources.json"))))
            .await
            .to_json();
        assert_eq!(elsewhere["files"], serde_json::json!([]), "{elsewhere}");
    }

    #[tokio::test]
    async fn validation_reports_what_a_save_would_refuse() {
        let service = service("validate");
        let good = serde_json::from_value(looking_up("lookups/users.csv")).unwrap();
        let answer = validate(State(service.clone()), Json(good)).await;
        assert!(answer.succeeded(), "{:?}", answer.errors);

        let bad = serde_json::from_value(looking_up("lookups/missing.csv")).unwrap();
        let answer = validate(State(service), Json(bad)).await;
        assert!(!answer.succeeded());
    }

    #[tokio::test]
    async fn onboarding_proposes_from_the_records_sent_and_refuses_too_many() {
        let propose = |records: serde_json::Value| async move {
            let body = serde_json::from_value(serde_json::json!({ "records": records })).unwrap();
            let answer = onboard_propose(State(service("onboard")), Json(body)).await;
            let status = answer.status();
            let bytes = axum::body::to_bytes(answer.into_body(), usize::MAX).await.unwrap();
            (status, serde_json::from_slice::<serde_json::Value>(&bytes).unwrap())
        };
        let (status, proposal) = propose(serde_json::json!([{"_raw": "{\"a\": 1}"}])).await;
        assert_eq!(status, 200);
        assert_eq!(proposal["format"], "json", "{proposal}");

        let many = vec![serde_json::json!({"_raw": "x"}); config_file::MAX_SAMPLE_RECORDS + 1];
        let (status, refused) = propose(serde_json::json!(many)).await;
        assert_eq!(status, 413);
        assert_eq!(refused["ok"], false);
    }

    #[test]
    fn a_request_past_a_sample_s_records_or_the_demo_s_routes_is_refused() {
        let routed = |n: usize| -> FileConfig {
            let routes: Vec<_> = (0..n)
                .map(|i| serde_json::json!({"id": format!("r{i}"), "source": "s", "pipeline": "p", "deliver": []}))
                .collect();
            serde_json::from_value(serde_json::json!({"version": 1, "routes": routes})).unwrap()
        };
        let holding = |n: usize| -> SampleDto {
            serde_json::from_value(sample(serde_json::json!(vec![serde_json::json!({"_raw": "x"}); n]))).unwrap()
        };
        let (most, too_many) = (routed(MAX_ROUTES), routed(MAX_ROUTES + 1));
        let (full, over) = (
            holding(config_file::MAX_SAMPLE_RECORDS),
            holding(config_file::MAX_SAMPLE_RECORDS + 1),
        );

        assert!(refuse_oversized([&most], [&full]).is_ok());
        assert!(refuse_oversized([&too_many], []).is_err());
        assert!(
            refuse_oversized([&most, &routed(1)], []).is_err(),
            "routes count across a request's bundles"
        );
        assert!(refuse_oversized([&most], [&full, &over]).is_err());
    }

    #[tokio::test]
    async fn a_capture_filter_keeps_what_it_selects() {
        let body = serde_json::json!({
            "shared": {"version": 1, "sources": [{"id": "fw", "type": "socketReceiver", "framing": "syslog", "port": 1514}]},
            "source": "fw",
            "filter": "_raw != \"allow tcp\"",
            "sample": sample(serde_json::json!([{"_raw": "allow tcp"}, {"_raw": "deny udp"}, {"_raw": "deny tcp"}])),
        });
        let answer = capture_filter(State(service("filter")), Json(serde_json::from_value(body).unwrap())).await;
        assert!(answer.succeeded(), "{:?}", answer.errors);
        assert_eq!(answer.body.kept, vec![1, 2]);
    }

    #[tokio::test]
    async fn a_group_with_no_pipeline_of_its_own_previews_unmerged() {
        let body = serde_json::json!({
            "shared": {"version": 1, "pipelines": [{"id": "s", "name": "s", "steps": [
                {"id": "c", "type": "code", "body": "from = \"shared\";"}]}]},
            "group": {"version": 1},
            "groupId": "network",
        });
        let answer = previewed(&service("unmerged"), body).await;
        assert_eq!(answer["ok"], false, "{answer}");
        assert!(!answer.to_string().contains("\"shared\""), "{answer}");
    }

    #[tokio::test]
    async fn a_group_previews_merged_with_shared() {
        let body = serde_json::json!({
            "shared": {"version": 1, "pipelines": [{"id": "s", "name": "s", "steps": [
                {"id": "c", "type": "code", "body": "from = \"shared\";"}]}]},
            "group": {"version": 1, "pipelines": [{"id": "g", "name": "g", "steps": [
                {"id": "c", "type": "code", "body": "from = \"group\";"}]}]},
            "groupId": "network",
        });
        let answer = previewed(&service("merged"), body).await;
        assert_eq!(answer["ok"], true, "{answer}");
        assert!(answer.to_string().contains("\"group\""), "{answer}");
    }

    #[tokio::test]
    async fn a_map_draws_each_group_s_sources() {
        let body = serde_json::json!({
            "shared": {"version": 1},
            "groups": [{"id": "network", "config": {"version": 1, "sources": [
                {"id": "firewalls", "type": "socketReceiver", "framing": "syslog", "port": 5514}]}}],
        });
        let answer = map(State(service("map")), Json(serde_json::from_value(body).unwrap())).await;
        let answer = answer.to_json();
        assert_eq!(answer["ok"], true, "{answer}");
        assert!(answer.to_string().contains("firewalls"), "{answer}");
    }

    #[tokio::test]
    async fn a_shared_pipeline_connects_to_each_group_that_routes_it() {
        let body = serde_json::json!({
            "shared": {"version": 1, "pipelines": [{"id": "normalize", "name": "n", "steps": []}]},
            "groups": [
                {"id": "edge", "config": {"version": 1,
                    "sources": [{"id": "fw", "type": "socketReceiver", "framing": "syslog", "port": 5514}],
                    "routes": [{"id": "r", "source": "fw", "pipeline": "normalize", "deliver": []}]}},
                {"id": "core", "config": {"version": 1}},
            ],
            "kind": "pipeline",
            "id": "normalize",
        });
        let answer = connections(
            State(service("connections")),
            Json(serde_json::from_value(body).unwrap()),
        )
        .await;
        assert!(answer.succeeded(), "{:?}", answer.errors);
        assert_eq!(answer.body.groups, vec!["edge", "core"]);
        assert_eq!(answer.body.drawn_in, vec!["edge"]);
    }

    #[tokio::test]
    async fn a_locked_test_passes_until_its_pipeline_changes() {
        let bundle = |body: &str| {
            serde_json::json!({"version": 1, "pipelines": [{"id": "p", "name": "p", "steps": [
                {"id": "c", "type": "code", "body": body}]}]})
        };
        let service = service("tests");
        let locked = previewed(&service, serde_json::json!({"shared": bundle("from = \"a\";")})).await;
        let rows = locked["rows"].as_array().unwrap();
        let table = serde_json::json!({"columns": [{"name": "from", "type": "str"}],
            "rows": rows.iter().map(|r| serde_json::json!({"values": [r["json"]["from"]]})).collect::<Vec<_>>()});
        let shown: Vec<_> = rows.iter().map(|r| serde_json::json!({"row": r["row"]})).collect();
        let test = serde_json::json!({"id": "t", "name": "t", "pipeline": "p", "sample": "s",
            "rowsIn": 1, "table": table, "shown": shown});
        let run = |body: &str| {
            let request = serde_json::json!({"shared": bundle(body), "tests": [test.clone()],
                "samples": [sample(serde_json::json!([{"_raw": "ann"}]))], "run": ["t"]});
            let service = service.clone();
            async move {
                let answer = tests(State(service), Json(serde_json::from_value(request).unwrap())).await;
                answer.to_json()
            }
        };

        let passing = run("from = \"a\";").await;
        assert_eq!(passing["tests"][0]["rowsIn"], 1, "{passing}");
        assert_eq!(passing["results"][0]["verdict"]["passed"], true, "{passing}");
        let failing = run("from = \"b\";").await;
        assert_eq!(failing["results"][0]["verdict"]["passed"], false, "{failing}");
    }
}
