//! The routes a worker calls: its heartbeat, its fetch of the repository, lookup files and ledgers, and enrolling.

use crate::core::time::now_millis;
use crate::heartbeat::{HeartbeatRequest, HeartbeatResponse};
use crate::leader::AppState;
use crate::leader::BUILD_HEADER;
use crate::leader::LEDGER_PAGE;
use crate::leader::LEDGER_UNREADABLE;
use crate::leader::RELEASE_HEADER;
use crate::leader::api::enrollment_codes;
use crate::leader::auth;
use crate::leader::blocking;
use crate::leader::build_name;
use crate::leader::capture;
use crate::leader::entitled_now;
use crate::leader::forget;
use crate::leader::git;
use crate::leader::registry::authority_to_hand;
use crate::leader::relog;
use crate::leader::run_store;
use crate::leader::settle_holds;
use crate::leader::store;
use crate::leader::streamed;
use crate::leader::tls;
use crate::leader::to_run;
use crate::leader::upload_pack;
use crate::leader::{Refused, record};
use axum::Router;
use axum::extract::{Extension, Json, Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

/// Records what each thread reported, and the worker process's own `stop_after_unreachable_secs` and running
/// commit. What to run is `git::DEPLOYED_REF`, which the worker fetches for itself; what a worker *is* running is
/// the worker's own answer, since one that refused a commit keeps running the one before it and says so here.
///
/// The body's `worker_id` has to be the one the token was issued to. A token identifies exactly one worker, so a
/// heartbeat claiming another is refused rather than recorded: the registry is keyed by `(worker_id, thread_id)` and
/// never evicts, so accepting a claim would let one credential invent unbounded workers, and report freshness for a
/// worker that is revoked or gone.
pub(crate) async fn heartbeat(
    State(state): State<AppState>,
    Extension(AuthenticatedWorker(worker_id)): Extension<AuthenticatedWorker>,
    Extension(kind): Extension<store::WorkerKind>,
    Json(mut req): Json<HeartbeatRequest>,
) -> Result<Json<HeartbeatResponse>, Refused> {
    if req.worker_id != worker_id {
        return Err((
            axum::http::StatusCode::FORBIDDEN,
            format!(
                "this token belongs to worker {worker_id:?}, but the heartbeat reports {:?}; a worker keeps the id it \
                 enrolled with",
                req.worker_id
            ),
        ));
    }
    // One "now" for the whole request: what buckets every subject-scoped sample lands in (`Registry::record_heartbeat`,
    // when durable), and, below, the warning catalog's other periodic tick (design doc, Control plane: "recomputed
    // ... on
    // every heartbeat") -- reconciling the fact clock while the timing is exact, rather than waiting for someone to
    // ask for `/api/warnings`, since nothing else has a source of "now" if a fact starts and clears between two reads.
    let now_ms = now_millis();
    tracing::trace!(
        name: "received", target: "heartbeats",
        worker = %worker_id,
        group = %req.group_id,
        threads = req.threads.len(),
        logs = req.logs.len(),
        commit = req.commit.as_deref(),
        stopping = req.stopping,
        "a worker's heartbeat arrived"
    );
    let threads = std::mem::take(&mut req.threads);
    let group_id = threads.first().map(|t| t.group_id.clone()).unwrap_or_default();
    let stopping = req.stopping;
    let directive = state.directives.heard(
        &worker_id,
        std::mem::take(&mut req.accepts),
        req.took.as_deref(),
        stopping,
    );
    record(&state, &mut req, threads, now_ms).await?;
    // Before the worker is forgotten below, so a stopping ephemeral worker's last progress lands, and settling its
    // holds does not bring back a worker already forgotten.
    let holds = settle_holds(&state, &mut req).await?;
    let (pointer, entitled, sender_fields) = entitled_now(&state, &group_id).await;
    // The one moment a replaced authority can reach a worker: it asks, over a connection its own token
    // authenticates and its current authority verified.
    let authority = authority_to_hand(&state.data_dir, &req.authority_fingerprints, req.takes_authority);

    // An ephemeral worker that says it is stopping is gone, and does not come back as itself. Before anything
    // below reads the roster, so a rotation does not wait on it.
    if stopping && kind == store::WorkerKind::Ephemeral {
        forget::forget(&state, &worker_id).await;
    }
    let (captures_for, secrets) = to_run(&state, &worker_id, group_id, entitled, &mut req).await;

    tracing::trace!(
        name: "answered", target: "heartbeats",
        worker = %worker_id,
        holds = holds.len(),
        deployed = pointer.as_deref(),
        directive = directive.as_ref().map(|d| format!("{:?} {}", d.action, d.id)),
        captures = captures_for.len(),
        secrets = secrets.len(),
        "the leader answered a worker's heartbeat"
    );
    Ok(Json(HeartbeatResponse {
        holds,
        deployed: pointer,
        authority,
        directive,
        captures: captures_for
            .into_iter()
            .map(|invitation| crate::heartbeat::Invited::Readable(Box::new(invitation)))
            .collect(),
        secrets,
        // Whole on every answer, so a worker that missed a change has it on its next beat.
        log_levels: state.log_levels.get(),
        sender_fields,
        heartbeat_interval_ms: Some(crate::startup_config::leader_heartbeat_interval().as_millis() as u64),
    }))
}

/// A worker handing back what it captured. Gated by the same worker token the heartbeat is, and the body's
/// `worker_id` has to be the one that token was issued to -- otherwise one credential could answer for every worker
/// in a session and fill a sample with records nobody can attribute.
///
/// Read under a grant of the leader's capture memory ([`capture::Captures::read_report`]): a report that finds no
/// room is answered busy, and the worker offers it again.
async fn capture_report(
    State(state): State<AppState>,
    Extension(AuthenticatedWorker(worker_id)): Extension<AuthenticatedWorker>,
    body: axum::body::Body,
) -> Result<axum::http::StatusCode, (axum::http::StatusCode, String)> {
    let (report, _reading) = state.captures.read_report(body).await.map_err(|refused| {
        use axum::http::StatusCode;
        match refused {
            capture::ReportRefused::Busy => (
                StatusCode::SERVICE_UNAVAILABLE,
                "the leader is reading other capture reports, so this one has to be sent again".to_string(),
            ),
            capture::ReportRefused::TooLarge(why) => (StatusCode::PAYLOAD_TOO_LARGE, why),
            capture::ReportRefused::Unreadable(why) => (StatusCode::BAD_REQUEST, why),
        }
    })?;
    if report.worker_id != worker_id {
        return Err((
            axum::http::StatusCode::FORBIDDEN,
            format!(
                "this credential is worker {worker_id:?}; it cannot report a capture as {:?}",
                report.worker_id
            ),
        ));
    }
    state.captures.record(report);
    Ok(axum::http::StatusCode::NO_CONTENT)
}

/// One file of the lookup store, streamed. A worker checks what arrives against the pointer it asked by, so this
/// serves a name and vouches for nothing.
async fn lookup_file(State(state): State<AppState>, Path(oid): Path<String>) -> Response {
    if !crate::lookup::store::is_oid(&oid) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let path = crate::lookup::store::path_of(&git::repo_path(&state.data_dir), &oid);
    match tokio::fs::File::open(path).await {
        Ok(file) => axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(file)).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The ledger of a single-worker source this worker holds, as NDJSON: one [`crate::heartbeat::LedgerEntry`] per
/// line, in item order. What a worker taking a hold reads before it opens the source. 404 unless the worker holds
/// it now, in its own group.
///
/// Streamed a page at a time. A store error partway ends the body broken rather than short, so the worker sees a
/// failed fetch and never a smaller ledger.
pub(crate) async fn ledger(
    State(state): State<AppState>,
    Extension(AuthenticatedWorker(worker_id)): Extension<AuthenticatedWorker>,
    Query(key): Query<crate::heartbeat::SourceKey>,
) -> Response {
    let registry = state.registry.clone();
    let lookup = key.clone();
    let group = run_store(state.store.clone(), move |store| {
        let Some(group) = registry.holds.held_in(&worker_id, &lookup) else {
            return Ok(None);
        };
        let holder = store.source_hold(&group, &lookup)?.map(|hold| hold.holder);
        Ok((holder.as_deref() == Some(worker_id.as_str())).then_some(group))
    })
    .await;
    let group = match group {
        Ok(Some(group)) => group,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(e) => return (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
    };

    let store = state.store.clone();
    let body = streamed(move |out| {
        let mut after: Option<String> = None;
        loop {
            let page = store.ledger_page(&group, &key, after.as_deref(), LEDGER_PAGE).map_err(|e| {
                if let Some(error) = relog(&LEDGER_UNREADABLE, e.to_string()) {
                    tracing::warn!(name: "ledger_unreadable", target: "store", %group, source = %key.source, place = %key.place, error, "what a source has already read could not be listed in full, so the worker may read some of it again");
                }
                std::io::Error::other(e.to_string())
            })?;
            for entry in &page {
                serde_json::to_writer(&mut *out, entry)?;
                out.write_all(b"\n")?;
            }
            if page.len() < LEDGER_PAGE {
                return Ok(());
            }
            after = page.last().map(|entry| entry.item.clone());
        }
    });
    ([(header::CONTENT_TYPE, "application/x-ndjson")], body).into_response()
}

/// Every git HTTP request, answered by `upload_pack`, which decides what each path is.
async fn git_http(
    State(state): State<AppState>,
    method: axum::http::Method,
    Path(path): Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    // A worker takes a deployment only from a leader of a compatible build, so no other build is handed one: what
    // one writes, the other may read differently. The worker keeps running what it has, and the leader reports it
    // from the worker's heartbeat (`warnings`).
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let asked = header(BUILD_HEADER).unwrap_or("");
    let asked_release = header(RELEASE_HEADER);
    if !crate::version::compatible(crate::version::commit(), crate::version::RELEASE, asked, asked_release) {
        return (
            axum::http::StatusCode::CONFLICT,
            format!(
                "this leader is {}, and deploys to no worker on {}",
                build_name(crate::version::commit(), crate::version::RELEASE),
                build_name(asked, asked_release),
            ),
        )
            .into_response();
    }
    let repo_path = git::repo_path(&state.data_dir);
    let protocol = header("git-protocol").map(str::to_string);
    let query = query.unwrap_or_default();
    let method = method.to_string();
    let served =
        blocking(move || upload_pack::serve(&repo_path, &path, &method, &query, protocol.as_deref(), &body)).await;
    match served {
        Ok(answer) => axum::response::Response::builder()
            .status(axum::http::StatusCode::from_u16(answer.status).unwrap_or(axum::http::StatusCode::OK))
            .header(axum::http::header::CONTENT_TYPE, answer.content_type)
            .header(axum::http::header::CACHE_CONTROL, "no-cache")
            .body(axum::body::Body::from(answer.body))
            .unwrap_or_else(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        Err(error) => {
            // The worker sees only a 500, so this is the one place the cause is said.
            tracing::error!(name: "serve_failed", target: "git", error = %error, "a worker's fetch could not be served");
            axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// The worker a presented token was issued to, put on the request by [`require_worker_auth`].
///
/// Enrollment binds one token to one `worker_id`, so the token *is* the identity. A handler that records or serves
/// per-worker state reads it here rather than from the request body, which any holder of any valid token can write.
#[derive(Clone)]
pub(crate) struct AuthenticatedWorker(pub(crate) String);

/// `401` unless the request carries a valid, unrevoked worker token; the credential's `worker_id` rides on as
/// [`AuthenticatedWorker`].
async fn require_worker_auth(
    State(state): State<AppState>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<axum::response::Response, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let token = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_string);
    let Some(token) = token else {
        return Err((
            StatusCode::UNAUTHORIZED,
            "no worker token was sent; send the credential the worker enrolled with".to_string(),
        ));
    };

    let token_hash = auth::hash_secret(&token);
    // Three answers, because a worker acts on each differently. Unknown -- never issued, or its worker forgotten -- is
    // 401, and a worker holding an enrollment code enrolls again. Revoked is 403, and it stays out. A store that could
    // not say is neither, and must not read as either.
    let credential = match run_store(state.store.clone(), move |s| {
        s.get_worker_credential_by_hash(&token_hash)
    })
    .await
    {
        Ok(credential) => credential,
        Err(e) => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("could not read the worker's credential: {e}"),
            ));
        }
    };
    let Some(credential) = credential else {
        return Err((
            StatusCode::UNAUTHORIZED,
            "this worker token is not known; enroll the worker again".to_string(),
        ));
    };
    if credential.revoked {
        return Err((StatusCode::FORBIDDEN, "this worker is revoked".to_string()));
    }
    // The first request a credential authenticates closes the window in which a retried enrollment may replace
    // it. Refused rather than let through when that cannot be written down: a credential in use that a retry can
    // still replace is one a replayed enrollment code could take over.
    if !credential.used {
        let token_hash = credential.token_hash.clone();
        if let Err(e) = run_store(state.store.clone(), move |s| s.mark_credential_used(&token_hash)).await {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("could not record the worker's credential as used: {e}"),
            ));
        }
    }
    req.extensions_mut().insert(AuthenticatedWorker(credential.worker_id));
    req.extensions_mut().insert(credential.kind);
    Ok(next.run(req).await)
}

/// Heartbeat, git fetch, lookup files and ledgers, gated by [`require_worker_auth`].
pub(crate) fn worker_router(state: AppState) -> Router<AppState> {
    Router::new()
        .route(
            "/api/worker/heartbeat",
            // Stated rather than inherited from axum's default; [`crate::heartbeat::HEARTBEAT_BODY_LIMIT`] says
            // what it is measured against.
            post(heartbeat).layer(axum::extract::DefaultBodyLimit::max(
                crate::heartbeat::HEARTBEAT_BODY_LIMIT,
            )),
        )
        .route("/api/worker/capture-report", post(capture_report))
        .route("/api/worker/repo/*path", get(git_http).post(git_http))
        .route("/api/worker/lookup-store/:oid", get(lookup_file))
        .route("/api/worker/ledger", get(ledger))
        .route_layer(axum::middleware::from_fn_with_state(state, require_worker_auth))
}

/// What a worker can reach before it holds anything: the authority it will pin to, and the exchange that buys it
/// a credential. Neither carries a worker token nor an operator credential.
///
/// The authority is given to anybody who asks. A certificate authority is public by construction -- it is what
/// every client is meant to hold -- and it authorizes nothing on its own. What makes the copy a worker fetches
/// worth having is the fingerprint in its enrollment code, checked against these bytes, not the secrecy of this route.
pub(crate) fn enroll_router() -> Router<AppState> {
    Router::new()
        .route("/api/worker/enroll", post(enrollment_codes::enroll))
        .route("/api/worker/authority", get(authority))
}

/// `GET /api/worker/authority`: `ca.pem`, for a worker to pin against and an operator to hand around.
async fn authority(State(state): State<AppState>) -> Response {
    // This file's whole purpose is to be pinned. While the socket is still presenting the certificate before the
    // last one, the disk describes a leader no handshake reaches: a worker that fetched this would pin a root its
    // very next request refuses, and treat that as permanent.
    // Asked as one answer: a check that the socket agrees, followed by a separate read, can be told yes and then
    // hand back a set an upload swapped in underneath -- which is the pinning failure above by another route.
    let materials = match tls::current_if_agreed(&tls::dir_of(&state.data_dir)) {
        Ok(materials) => materials,
        Err(e) => {
            return (StatusCode::SERVICE_UNAVAILABLE, e.message().to_string()).into_response();
        }
    };
    (
        [
            (header::CONTENT_TYPE, "application/x-pem-file"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"smeltr-leader-ca.pem\"",
            ),
        ],
        materials.ca_pem,
    )
        .into_response()
}
