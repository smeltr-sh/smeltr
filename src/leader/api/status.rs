//! The leader's health, its warnings and the fleet's flow, streams and workers, as the Status page reads them.

use crate::core::time::{millis, now_millis};
use crate::leader::api::gate::{self, store_unavailable_because};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::registry::ThreadHealth;
use crate::leader::store::StoreError;
use crate::leader::{AppState, MAX_WINDOW_MINUTES, access, blocking, deployed_configs};
use crate::leader::{heartbeat_window, registry};
use crate::leader::{run_store, series, store};
use crate::leader::{stream_conditions, throughput, updates, warnings};
use crate::metrics::exposition::CONTENT_TYPE;
use axum::extract::{Extension, Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/system",
            Methods::new().get(
                "Read the running Smeltr version and release information",
                "`newerRelease` is there only when a newer release is published. `saslMechanisms` lists \
                 the Kafka SASL mechanisms that this leader's build offers.",
                system_info,
            ),
        )
        .route(
            "/api/warnings",
            Methods::new().get(
                "List current warnings",
                "Set `info=true` to add informational entries, which need no action. The answer includes \
                 only the warnings you can view.",
                list_warnings,
            ),
        )
        .route(
            "/api/metrics",
            Methods::new().get(
                "Scrape current warnings as Prometheus metrics",
                "The answer is text, not JSON. To read the same warnings as JSON, send `GET \
                 /api/warnings?info=true`.",
                warning_metrics,
            ),
        )
        .route(
            "/api/flow",
            Methods::new().get(
                "Read each source's rate against its normal range",
                "`now`, `low` and `high` are in rows per second. The answer includes only the worker \
                 groups you can view.",
                get_flow,
            ),
        )
        .route(
            "/api/streams",
            Methods::new().get(
                "Read the fields each parser produced and the keys of unmatched rows",
                "`windowMinutes` sets how far back the parser counts reach. The answer includes only the \
                 worker groups you can view.",
                get_streams,
            ),
        )
        .route(
            "/api/workers",
            Methods::new().get(
                "List workers, their status and what each can be asked to do",
                "Check `accepts` before you ask a worker to restart or shut down. A worker is silent \
                 after `silentAfterMs` without a heartbeat. An administrator sees every worker. Anyone \
                 else sees only the workers running in a worker group they can view.",
                list_workers,
            ),
        )
}

/// The listed routes that need no session.
pub(crate) fn public_routes() -> Routes<gate::Auth> {
    Routes::new().route(
        "/api/health",
        Methods::new().get(
            "Check that the leader is up and read its version",
            "503 means that the leader cannot read its database.",
            health,
        ),
    )
}

/// What `GET /api/health` serves.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Health {
    /// The release, such as 1.5.1, or this build's version when it is not a release.
    version: &'static str,
}

/// `GET /api/health`: whether this leader is up and reads its store, for a load balancer or a Kubernetes probe. Anyone
/// may ask.
pub(crate) async fn health(State(auth): State<gate::Auth>) -> Result<Envelope<Health>, Response> {
    match run_store(auth.store, |s| s.any_user_exists()).await {
        Ok(_) => Ok(Envelope::ok(Health {
            version: crate::version::RELEASE.unwrap_or(crate::version::VERSION),
        })),
        Err(e) => Err(store_unavailable_because("a health check could not read the store", &e)),
    }
}

/// What `GET /api/system` serves: this leader process's own build, for Admin -> System -> General, and what
/// that build can do that another build of the same version might not.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SystemInfo {
    smeltr_version: &'static str,
    /// The release this build is (`version::RELEASE`); absent on any other build.
    #[serde(skip_serializing_if = "Option::is_none")]
    release: Option<&'static str>,
    /// The newest published release, when it is newer than this one (`updates`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) newer_release: Option<updates::Newer>,
    /// The last look for one: when, and why it failed if it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) release_check: Option<updates::Checked>,
    /// The SASL mechanisms a Kafka client here can select. GSSAPI is in it only where a provider was linked, and a
    /// form that offered one this build does not carry would be offering a save that is refused.
    sasl_mechanisms: Vec<&'static str>,
    /// The librdkafka properties a save refuses, each with why smeltr owns it, so a form refuses the same ones.
    kafka_reserved: std::collections::BTreeMap<&'static str, &'static str>,
    /// The librdkafka properties a save refuses beside a connector's own TLS settings, which answer the same question.
    kafka_tls_props: &'static [&'static str],
}

pub(crate) async fn system_info(State(state): State<AppState>) -> Envelope<SystemInfo> {
    Envelope::ok(SystemInfo {
        smeltr_version: crate::version::VERSION,
        release: crate::version::RELEASE,
        newer_release: state.updates.newer(),
        release_check: state.updates.last_check(),
        sasl_mechanisms: crate::io::kafka::available_sasl_mechanisms(),
        kafka_reserved: crate::config_file::RESERVED_KAFKA_PROPS.iter().copied().collect(),
        kafka_tls_props: crate::config_file::TLS_KAFKA_PROPS,
    })
}

/// `GET /api/warnings`'s query: whether the catalog's info entries come too.
#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct WarningsQuery {
    #[serde(default)]
    info: bool,
}

/// The catalog narrowed to what the caller may see ([`warnings::Warning::visible_to`]): the gate let in anyone
/// viewing somewhere, and the catalog is the whole fleet's.
pub(crate) async fn list_warnings(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<WarningsQuery>,
) -> Result<Envelope<WarningList>, Refusal> {
    let all = match query.info {
        true => warnings::catalog(&state).await,
        false => warnings::warnings_snapshot(&state).await,
    };
    let all = all.map_err(|e| Refusal::internal(e.to_string()))?;
    Ok(Envelope::ok(WarningList {
        warnings: all.into_iter().filter(|w| w.visible_to(&access)).collect(),
    }))
}

/// `GET /api/metrics`: the warnings `access` may see, as Prometheus scrapes them (`warnings::as_metrics`), so an
/// alert manager pages on what the Issues page shows. A scraper comes in as a key account, with its key.
pub(crate) async fn warning_metrics(
    State(state): State<AppState>,
    Extension(access): Extension<access::Access>,
) -> Result<Exposition, Refusal> {
    let all = warnings::catalog(&state).await;
    let all = all.map_err(|e| Refusal::internal(e.to_string()))?;
    let visible: Vec<_> = all.into_iter().filter(|w| w.visible_to(&access)).collect();
    Ok(Exposition(warnings::as_metrics(&visible)))
}

/// Metrics in the text Prometheus scrapes.
pub(crate) struct Exposition(String);

impl IntoResponse for Exposition {
    fn into_response(self) -> Response {
        ([(header::CONTENT_TYPE, CONTENT_TYPE)], self.0).into_response()
    }
}

impl Shaped for Exposition {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.content_type = Some(CONTENT_TYPE);
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct WarningList {
    warnings: Vec<warnings::Warning>,
}

/// What `GET /api/flow` serves (design doc E2 "Flow over time"): every source's reading against its normal. The
/// Status page reads its flow chart and table from `GET /api/series`.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FlowResponse {
    normals: Vec<FlowNormal>,
}

/// One source's reading against its normal, as rows per second: what the Status page ranks by
/// how far each source is from its normal.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct FlowNormal {
    group: String,
    subject_id: String,
    now: f64,
    low: f64,
    high: f64,
}

impl FlowNormal {
    /// The source `r` reads at the width a reader is shown (`throughput::Reading::shown`), if one judges it.
    fn of(r: &throughput::Reading) -> Option<FlowNormal> {
        if r.sender.is_some() {
            return None;
        }
        let (now, band) = r.shown()?.per_second();
        Some(FlowNormal {
            group: r.group.clone(),
            subject_id: r.source.clone(),
            now,
            low: band.low,
            high: band.high,
        })
    }
}

impl FlowResponse {
    /// Only the groups `access` holds viewer in.
    fn visible_to(mut self, access: &access::Access) -> Self {
        self.normals.retain(|n| access.allows(&n.group, access::Level::Viewer));
        self
    }
}

/// The gate let in anyone viewing somewhere, so the fleet's normals are narrowed to the caller's groups here.
pub(crate) async fn get_flow(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
) -> Envelope<FlowResponse> {
    let heartbeat_interval = crate::startup_config::leader_heartbeat_interval();
    let readings = throughput::readings(&state, now_millis(), heartbeat_interval, false).await;
    let normals = readings.iter().filter_map(FlowNormal::of).collect();
    Envelope::ok(FlowResponse { normals }.visible_to(&access))
}

/// What `GET /api/streams` serves (design doc, Observability: Streams): what the fleet has seen of each source's
/// streams, summed from every heartbeat of every worker -- the fields each Parser produced on each route, and the
/// keys of the rows each source received that no route took, each with when it was first and last seen.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamsResponse {
    pub(crate) parsers: Vec<series::StoredParserShape>,
    pub(crate) unmatched: Vec<series::StoredUnmatched>,
}

impl StreamsResponse {
    /// Only the groups `access` holds viewer in (design doc, user stories P6).
    fn visible_to(mut self, access: &access::Access) -> Self {
        self.parsers
            .retain(|p| access.allows(&p.group_id, access::Level::Viewer));
        self.unmatched
            .retain(|u| access.allows(&u.group_id, access::Level::Viewer));
        self
    }
}

/// `GET /api/streams`'s query: how far back a Parser's counts reach, in minutes; by default, every bucket kept.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StreamsQuery {
    #[serde(default = "max_window_minutes")]
    window_minutes: i64,
}

fn max_window_minutes() -> i64 {
    MAX_WINDOW_MINUTES
}

pub(crate) async fn get_streams(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<StreamsQuery>,
) -> Result<Envelope<StreamsResponse>, Refusal> {
    let since_ms = now_millis() - query.window_minutes.clamp(1, MAX_WINDOW_MINUTES) * 60_000;
    let registry = state.registry.clone();
    let data_dir = state.data_dir.clone();
    let checks = state.deploy_checks.clone();
    // Off the runtime's threads: a blocking read behind the lock every heartbeat's write takes, and the bundles read
    // from the tree.
    let stored = blocking(move || {
        let Some(store) = registry.series() else {
            return Ok(series::StoredStreams::default());
        };
        let mut stored = store.streams(since_ms)?;
        stream_conditions(&data_dir, &mut stored.unmatched);
        // `recent` is what the `StreamUnrouted` warning names: the same rows, read by the same rule.
        let at = checks.findings(&data_dir);
        let deployed = deployed_configs(&data_dir, &at.commit, &at.groups);
        let since = now_millis() - millis(series::DRIFT_WINDOW);
        let unrouted = store.unrouted_since(since, |group| deployed.get(group).cloned())?;
        for u in &mut stored.unmatched {
            let named = unrouted
                .iter()
                .find(|s| s.group_id == u.group_id && s.source == u.source);
            for key in &mut u.keys {
                key.recent = named.is_some_and(|s| s.keys.contains(&key.key));
            }
        }
        Ok::<_, StoreError>(stored)
    })
    .await?;
    Ok(Envelope::ok(
        StreamsResponse {
            parsers: stored.parsers,
            unmatched: stored.unmatched,
        }
        .visible_to(&access),
    ))
}

/// A roster row: the worker, where it stands, and its threads. Never carries the token hash.
#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkerOut {
    pub worker_id: String,
    pub revoked: bool,
    /// `permanent` or `ephemeral`: what its being gone means, from the enrollment code that brought it in. Absent for
    /// a worker heartbeating with no roster entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub(crate) status: registry::WorkerStatus,
    /// Its threads in the groups the caller views, by thread id.
    pub(crate) threads: Vec<ThreadHealth>,
    /// What it can be asked now: empty unless it is online.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    accepts: Vec<crate::heartbeat::DirectiveAction>,
    /// What it has been asked and has not yet taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    asked: Option<crate::heartbeat::DirectiveAction>,
}

/// What `GET /api/workers` serves: every worker that has ever enrolled, heartbeating or not, less the ephemeral
/// workers silent past `workers.ephemeral_forget_after_seconds` and so forgotten, and every worker heartbeating
/// without a roster entry. A worker is the
/// caller's when one of its threads heartbeats in a group they view; one that has never heartbeated has named no
/// group, and only an administrator sees it. A store error is returned, not an empty list.
async fn worker_list(state: &AppState, access: &access::Access) -> Result<WorkerList, StoreError> {
    let creds = run_store(state.store.clone(), |s| s.list_worker_credentials()).await?;
    let mut heartbeating = state.registry.snapshot();
    heartbeating.retain(|t| access.allows(&t.report.group_id, access::Level::Viewer));
    let mut roster: std::collections::BTreeMap<String, Option<store::WorkerCredentialRecord>> =
        creds.into_iter().map(|c| (c.worker_id.clone(), Some(c))).collect();
    let mut threads_of: std::collections::HashMap<String, Vec<ThreadHealth>> = std::collections::HashMap::new();
    for t in heartbeating {
        roster.entry(t.worker_id.clone()).or_default();
        threads_of.entry(t.worker_id.clone()).or_default().push(t);
    }
    let workers = roster
        .into_iter()
        .filter_map(|(worker_id, credential)| {
            let mut threads = threads_of.remove(&worker_id).unwrap_or_default();
            if threads.is_empty() && !access.is_administrator() {
                return None;
            }
            threads.sort_by(|a, b| a.report.thread_id.cmp(&b.report.thread_id));
            let revoked = credential.as_ref().is_some_and(|c| c.revoked);
            let freshest = threads.iter().min_by_key(|t| t.last_seen_millis_ago);
            let status = registry::WorkerStatus::of(revoked, freshest, heartbeat_window());
            Some(WorkerOut {
                accepts: if status == registry::WorkerStatus::Online {
                    state.directives.accepts(&worker_id)
                } else {
                    Vec::new()
                },
                asked: state.directives.pending(&worker_id),
                kind: credential.map(|c| c.kind.as_str().to_string()),
                revoked,
                status,
                threads,
                worker_id,
            })
        })
        .collect();
    Ok(WorkerList {
        workers,
        silent_after_ms: heartbeat_window().as_millis() as u64,
    })
}

pub(crate) async fn list_workers(
    State(state): State<AppState>,
    Extension(access): Extension<access::Access>,
) -> Result<Envelope<WorkerList>, Refusal> {
    worker_list(&state, &access)
        .await
        .map(Envelope::ok)
        .map_err(|e| Refusal::internal(e.to_string()))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WorkerList {
    workers: Vec<WorkerOut>,
    /// How long a worker may go without a heartbeat before it is silent: the window `workerSilent` is raised on.
    silent_after_ms: u64,
}

#[cfg(test)]
mod warnings_endpoint_tests {
    use crate::leader::{AppState, Entitlements, Registry, VerifyLimiter, WorkerFacts, capture};

    use crate::leader::{forget, git, housekeeping, registry, run_store};

    use crate::leader::{test_secret_key, warnings};
    use std::sync::Arc;

    use crate::heartbeat::{MetricSampleDto, MetricValueDto, ThreadHeartbeat, ThreadKind};
    use crate::leader::store::Store;

    use super::*;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-leader-mod-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// `main` deployed with group `id`'s subtree -- every test here heartbeats that group, and without this it
    /// would also raise `GroupNotDeployed`, which is not what any of them are about.
    fn deploy_group(data_dir: &std::path::Path, id: &str) {
        let repo = git::repo_path(data_dir);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let parent = git::main_head(&repo).unwrap();
        let edit = git::FileEdit {
            path: format!("groups/{id}/system.json"),
            content: Some(br#"{"version":1}"#.to_vec()),
        };
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &parent,
            Some(&parent),
            &[edit],
            "deploy",
            &store::Actor::system(),
        )
        .unwrap();
        git::deploy_commit(data_dir, &git::main_head(&repo).unwrap(), &store::Actor::system()).unwrap();
    }

    fn state(label: &str) -> AppState {
        let data_dir = temp_dir(label);
        deploy_group(&data_dir, "g");
        AppState {
            store: Arc::new(Store::open(std::path::Path::new(":memory:"), &test_secret_key(label)).unwrap()),
            registry: Arc::new(Registry::default()),
            captures: Arc::new(capture::Captures::default()),
            entitlements: Arc::new(Entitlements::default()),
            verify_limiter: Arc::new(VerifyLimiter::default()),
            expiries: Default::default(),
            throughput: Default::default(),
            deploy_checks: Default::default(),
            origin_hosts: Vec::new(),
            remote: Default::default(),
            updates: Default::default(),
            alerts: Default::default(),
            directives: Default::default(),
            log_levels: Default::default(),
            data_dir,
        }
    }

    /// A roster the store cannot read is an error, never a fleet with nobody in it: that would show an operator
    /// a rotation with nothing left to wait for.
    #[tokio::test]
    async fn an_unreadable_roster_is_an_error_not_an_empty_fleet() {
        let dir = temp_dir("roster-unreadable");
        let db = dir.join("leader.db");
        let store = Store::open(&db, &dir.join("sealing.key")).unwrap();
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch("DROP TABLE worker_credentials")
            .unwrap();
        let state = AppState {
            store: Arc::new(store),
            ..state("roster-unreadable")
        };
        let read = registry::rotation_workers(&state, "incoming", 0).await;
        assert!(
            read.as_ref()
                .is_err_and(|e| e.starts_with("could not read which workers are enrolled: ")),
            "{read:?}"
        );
    }

    /// `worker`'s one thread, heartbeating in `group`.
    fn heard_from(state: &AppState, worker: &str, group: &str) {
        state
            .registry
            .record_heartbeat(
                worker,
                vec![ThreadHeartbeat {
                    thread_id: "reader-1".to_string(),
                    group_id: group.to_string(),
                    kind: Some(ThreadKind::Reader),
                    partitions_owned: vec![],
                    metrics: vec![],
                }],
                WorkerFacts::default(),
                series::Window::default(),
                0,
            )
            .unwrap();
    }

    /// Two groups' workers, and one that has never heartbeated: a viewer of one group sees its worker alone, and an
    /// administrator sees all three.
    #[tokio::test]
    async fn a_viewer_sees_only_the_workers_of_the_groups_they_view() {
        let state = state("workers-by-group");
        for worker in ["w-pay", "w-search", "w-new"] {
            run_store(state.store.clone(), move |s| {
                s.store_worker_credential(worker, &format!("hash-{worker}"))
            })
            .await
            .unwrap();
        }
        heard_from(&state, "w-pay", "payments");
        heard_from(&state, "w-search", "search");
        let payments = access::Access::Areas([("payments".to_string(), access::Level::Viewer)].into());

        let ids = |access| {
            let state = state.clone();
            async move {
                let mut ids: Vec<String> = list_workers(State(state), Extension(access))
                    .await
                    .unwrap()
                    .body
                    .workers
                    .into_iter()
                    .map(|w| w.worker_id)
                    .collect();
                ids.sort();
                ids
            }
        };
        assert_eq!(ids(payments).await, ["w-pay"]);
        assert_eq!(ids(access::Access::Administrator).await, ["w-new", "w-pay", "w-search"]);
    }

    /// Each worker comes with its own threads and where it stands, and a worker heartbeating with no roster entry is
    /// listed too.
    #[tokio::test]
    async fn the_roster_says_where_each_worker_stands_with_its_threads() {
        let state = state("roster-status");
        for worker in ["w-on", "w-new", "w-gone"] {
            run_store(state.store.clone(), move |s| {
                s.store_worker_credential(worker, &format!("hash-{worker}"))
            })
            .await
            .unwrap();
        }
        run_store(state.store.clone(), |s| s.revoke_worker_credential("w-gone", None))
            .await
            .unwrap();
        heard_from(&state, "w-on", "g");
        heard_from(&state, "w-gone", "g");
        heard_from(&state, "w-unlisted", "g");

        let workers = worker_list(&state, &access::Access::Administrator)
            .await
            .unwrap()
            .workers;
        let seen: Vec<_> = workers
            .iter()
            .map(|w| (w.worker_id.as_str(), w.status, w.kind.as_deref(), w.threads.len()))
            .collect();
        use registry::WorkerStatus::*;
        assert_eq!(
            seen,
            [
                ("w-gone", Revoked, Some("permanent"), 1),
                ("w-new", NeverHeartbeated, Some("permanent"), 0),
                ("w-on", Online, Some("permanent"), 1),
                ("w-unlisted", Online, None, 1),
            ]
        );
    }

    #[tokio::test]
    async fn a_healthy_registry_and_roster_serve_no_warnings() {
        let state = state("healthy");
        state
            .registry
            .record_heartbeat(
                "w1",
                vec![ThreadHeartbeat {
                    thread_id: "reader-1".to_string(),
                    group_id: "g".to_string(),
                    kind: Some(ThreadKind::Reader),
                    partitions_owned: vec![],
                    metrics: vec![],
                }],
                WorkerFacts {
                    smeltr_version: crate::version::VERSION.to_string(),
                    ..Default::default()
                },
                series::Window::default(),
                0,
            )
            .unwrap();
        assert!(warnings::warnings_snapshot(&state).await.unwrap().is_empty());
    }

    /// The catalog's warnings come in one order whatever raised them: the catalog's order of conditions, then group,
    /// then subject.
    #[tokio::test]
    async fn the_catalogs_warnings_come_in_catalog_order_then_group_then_subject() {
        let state = state("catalog-order");
        for worker in ["w2", "w1", "w3"] {
            run_store(state.store.clone(), move |s| {
                s.store_worker_credential(worker, &format!("hash-{worker}"))
            })
            .await
            .unwrap();
        }
        heard_from(&state, "w3", "undeployed");
        let warnings = warnings::catalog(&state).await.unwrap();
        let keys: Vec<_> = warnings.iter().map(warnings::order).collect();
        let conditions: std::collections::HashSet<_> = keys.iter().map(|k| k.0).collect();
        assert!(conditions.len() >= 2, "{keys:?}");
        assert!(keys.is_sorted(), "{keys:?}");
    }

    /// The endpoint reads the worker roster from `Store`, not only the registry -- which has no worker without a
    /// thread.
    #[tokio::test]
    async fn an_enrolled_worker_with_no_thread_is_reported_by_the_endpoint() {
        let state = state("enrolled-no-thread");
        run_store(state.store.clone(), |s| s.store_worker_credential("w1", "hash"))
            .await
            .unwrap();

        let warnings = warnings::warnings_snapshot(&state).await.unwrap();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].subject_id, "w1");
        assert_eq!(warnings[0].severity, warnings::Severity::Warning);
    }

    /// A key that expired is an issue only an administrator sees, until it is revoked.
    #[tokio::test]
    async fn an_expired_key_is_reported_to_administrators_until_it_is_revoked() {
        let state = state("expired-key");
        let event = || crate::leader::accounts::event_for(&store::Actor::system(), "key", "k1", "ok");
        run_store(state.store.clone(), move |s| {
            let account = store::NewKeyAccount {
                id: "u1",
                display_name: "CI",
            };
            s.create_key_account(account, &[], &event())?;
            for (id, label, expires_at) in [("k1", "deploys", Some(1)), ("k2", "forever", None)] {
                let key = store::NewApiKey {
                    id,
                    label,
                    token_hash: id,
                    created_at: 0,
                    expires_at,
                };
                s.create_api_key("u1", key, &event())?.unwrap();
            }
            Ok(())
        })
        .await
        .unwrap();

        let warnings = warnings::warnings_snapshot(&state).await.unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0].subject_id, "k1");
        assert_eq!(warnings[0].severity, warnings::Severity::Failed);
        assert!(warnings[0].visible_to(&access::Access::of(&["administrator".to_string()], &[])));
        assert!(!warnings[0].visible_to(&access::Access::of(&[], &[])));

        run_store(state.store.clone(), move |s| s.revoke_api_key("u1", "k1", 2, &event()))
            .await
            .unwrap();
        assert!(warnings::warnings_snapshot(&state).await.unwrap().is_empty());
    }

    /// A fleet scaled to nothing sends no heartbeat, and its gone ephemeral workers are still forgotten.
    #[tokio::test]
    async fn housekeeping_forgets_a_gone_ephemeral_worker() {
        let mut state = state("roster-forgets");
        // A leader up long enough to have heard the silence: one just started forgets nobody for it.
        state.registry =
            Arc::new(Registry::default().started_at(std::time::Instant::now() - 2 * forget::DEFAULT_FORGET_AFTER));
        let long_ago = now_millis() - 2 * millis(forget::DEFAULT_FORGET_AFTER);
        run_store(state.store.clone(), move |s| {
            s.create_enrollment_code(&store::NewEnrollmentCode {
                id: "j1".to_string(),
                code_hash: "h1".to_string(),
                fingerprint: "fp".to_string(),
                group_id: "g".to_string(),
                minted_by: "admin".to_string(),
                minted_at: long_ago,
                expires_at: None,
                max_uses: None,
                kind: store::WorkerKind::Ephemeral,
            })?;
            s.spend_enrollment_code("h1", "pod-1", "t-1", long_ago, "fp", &["fp"])
                .map(|_| ())
        })
        .await
        .unwrap();

        housekeeping::tick(&state, now_millis()).await;
        let roster = worker_list(&state, &access::Access::Administrator)
            .await
            .unwrap()
            .workers;
        assert!(
            roster.is_empty(),
            "{:?}",
            roster.iter().map(|w| &w.worker_id).collect::<Vec<_>>()
        );
    }

    /// A viewer is served the warnings of the groups they hold. A worker that has never heartbeated has named no
    /// group, so only an administrator is told of it.
    #[tokio::test]
    async fn a_viewer_is_served_only_the_warnings_of_their_groups() {
        let state = state("visible-to");
        state
            .registry
            .record_heartbeat(
                "w1",
                vec![ThreadHeartbeat {
                    thread_id: "reader-1".to_string(),
                    group_id: "g".to_string(),
                    kind: Some(ThreadKind::Reader),
                    partitions_owned: vec![],
                    metrics: vec![MetricSampleDto {
                        metric: "smeltr_source_blocked_reason".to_string(),
                        labels: vec![("source".to_string(), "7".to_string())],
                        value: MetricValueDto::Text("held".to_string()),
                    }],
                }],
                WorkerFacts {
                    smeltr_version: crate::version::VERSION.to_string(),
                    ..Default::default()
                },
                series::Window::default(),
                0,
            )
            .unwrap();
        run_store(state.store.clone(), |s| s.store_worker_credential("w2", "hash"))
            .await
            .unwrap();
        let viewer = |group: &str| {
            access::Access::Areas(std::collections::BTreeMap::from([(
                group.to_string(),
                access::Level::Viewer,
            )]))
        };
        let served = |access: access::Access| {
            let state = state.clone();
            async move {
                list_warnings(
                    State(state),
                    axum::Extension(access),
                    Query(WarningsQuery { info: false }),
                )
                .await
                .unwrap()
                .body
                .warnings
                .into_iter()
                .map(|w| w.subject_id)
                .collect::<Vec<_>>()
            }
        };

        assert_eq!(served(viewer("g")).await, vec!["7"]);
        assert!(served(viewer("search")).await.is_empty());
        let mut everything = served(access::Access::Administrator).await;
        everything.sort();
        assert_eq!(everything, vec!["7", "w2"]);
    }

    /// The fact clock lives on the registry, not this function's own stack, so a source blocked across two calls keeps
    /// the start time from the first -- the endpoint can be polled without resetting what it reports.
    #[tokio::test]
    async fn a_sources_start_time_survives_across_polls() {
        let state = state("source-start-time");
        let held = ThreadHeartbeat {
            thread_id: "reader-1".to_string(),
            group_id: "g".to_string(),
            kind: Some(ThreadKind::Reader),
            partitions_owned: vec![],
            metrics: vec![MetricSampleDto {
                metric: "smeltr_source_blocked_reason".to_string(),
                labels: vec![("source".to_string(), "7".to_string())],
                value: MetricValueDto::Text("held".to_string()),
            }],
        };
        state
            .registry
            .record_heartbeat(
                "w1",
                vec![held.clone()],
                WorkerFacts {
                    smeltr_version: crate::version::VERSION.to_string(),
                    ..Default::default()
                },
                series::Window::default(),
                0,
            )
            .unwrap();

        let first = warnings::warnings_snapshot(&state).await.unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        state
            .registry
            .record_heartbeat("w1", vec![held], WorkerFacts::default(), series::Window::default(), 0)
            .unwrap();
        let second = warnings::warnings_snapshot(&state).await.unwrap();

        assert_eq!(first.len(), 1);
        assert!(
            first[0].since_millis.is_some(),
            "the warning was not dated by the clock"
        );
        assert_eq!(
            first[0].since_millis, second[0].since_millis,
            "the same occurrence, not a new one"
        );
    }
}
