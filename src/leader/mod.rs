//! The leader: worker groups, the heartbeat registry, git-backed bundle distribution (`git`), and worker enrollment
//! (`auth`).
//!
//! Authentication runs in two directions. A worker's Bearer token (`api::worker::require_worker_auth`) keeps a spoofed
//! worker from talking to the leader; the certificate the leader serves, signed by the authority every worker trusts
//! (`tls`), keeps a worker from talking to a spoofed leader. Neither needs external PKI. A revoked credential blocks future
//! heartbeats and fetches; it never reaches into a running process.
//!
//! Every route the leader serves is in [`api`]: each handler, the gate in front of the operator routes, and the router
//! that joins them. A module here holds what a handler reads and changes.
//!
//! Durable state (worker credentials, enrollment codes, a group's color) is behind `Store`. A worker group exists
//! exactly when `main` holds a file under `groups/<id>/`; its identity, name and configuration are all in the one git
//! repository (`git`) -- only its color is the store's. Heartbeat state is `Registry`: in-memory always, and
//! durable when opened against its own database (`registry::Registry::open`, `series`).
//!
//! Deploying moves the pointer workers fetch (`git::DEPLOYED_REF`) to a commit of `main`'s history. Every group
//! fetches it and decides for itself whether its own subtree moved (`git::content_id`).

pub mod access;
pub mod accounts;
pub mod acme;
pub mod acme_dns;
pub mod agent;
pub mod alerts;
pub mod api;
pub mod assignments;
pub mod auth;
pub mod capture;
pub mod certificates;
pub mod connections;
pub mod deploy_checks;
mod directives;
pub mod docs;
pub mod enrollment_codes;
pub mod envelope;
mod forget;
pub mod git;
pub mod housekeeping;
pub(crate) mod ledgers;
pub mod listen;
pub mod lock;
pub mod log_levels;
pub mod lookups;
pub mod map;
pub mod marks;
pub mod measurements;
pub mod model;
pub mod oidc;
pub mod onboard;
mod outbound;
mod pkt_line;
pub mod preview;
mod query;
pub mod registry;
pub mod remote;
pub mod resolver;
pub mod schema_catalog;
pub mod secrets;
mod senders;
pub mod series;
pub mod sessions;
pub(crate) mod sqlite_store;
pub mod stats;
pub mod steps;
pub mod store;
pub mod throttle;
pub use throttle::VerifyLimiter;
pub mod throughput;
pub mod tls;
pub mod tree;
pub mod updates;
mod upload_pack;
pub mod warnings;
mod web;

use crate::sync::Mutex;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::heartbeat::{CaptureInvitation, HeartbeatRequest, SecretDelivery, SenderFields, ThreadHeartbeat};
use envelope::{Envelope, Refusal};
use registry::{Registry, WorkerFacts};
use store::{Store, StoreError};

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub registry: Arc<Registry>,
    /// Capture sessions in flight. Empty whenever nobody is debugging.
    pub captures: Arc<capture::Captures>,
    /// Holds `repos/config.git`, the one repository every group's bundle is a subtree of.
    pub data_dir: PathBuf,
    /// Which secrets each group's bundle names, by the commit it was read at.
    pub entitlements: Arc<Entitlements>,
    /// What bounds the rate a secret may be asked about.
    pub verify_limiter: Arc<VerifyLimiter>,
    /// The TLS each deployed group's connectors speak, by the commit it was read at.
    pub expiries: Arc<warnings::Expiries>,
    /// Each source's last window against its normal, recomputed once per five-minute bucket (`throughput`).
    pub throughput: Arc<throughput::Readings>,
    /// What is wrong with the deployed commit: groups that do not load there, and tests that fail there.
    pub deploy_checks: Arc<deploy_checks::DeployChecks>,
    /// Every host a browser reaches this leader at, resolved once at startup. Fed into every certificate this
    /// leader signs for itself alongside `startup_config::leader_certificate_names`'s other names, so a rotation
    /// reissues under the same list a restart would -- never a certificate judged against a different one than
    /// the one it was issued for.
    pub origin_hosts: Vec<String>,
    /// Syncs with the git remote this leader follows, when one is set.
    pub remote: Arc<remote::Syncing>,
    /// The look for a newer release (`updates`), and what the last one found.
    pub updates: Arc<updates::Updates>,
    /// What the leader holds about its alert channels between looks (`alerts`).
    pub alerts: Arc<alerts::Alerts>,
    /// What operators have asked of workers and the workers have not yet taken.
    pub directives: Arc<directives::Directives>,
    /// The levels the fleet keeps its lines at, as stored (`log_levels`).
    pub log_levels: Arc<log_levels::Held>,
}

/// What each group's bundle quotes, remembered per commit. The answer changes only when the bundle does, so it is
/// computed when a deploy moves the fleet rather than on every heartbeat.
#[derive(Default)]
pub struct Entitlements(crate::sync::Mutex<std::collections::HashMap<String, (String, Quoted)>>);

/// One credential a bundle quotes: its name, and the version that bundle runs.
type SecretAt = (String, i64);

/// What a bundle quotes: each leader-stored secret at the version it runs, and each certificate by name. A
/// certificate runs at the list's newest version, which [`at_newest`] resolves when it is asked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Quoted {
    pub secrets: Vec<SecretAt>,
    pub certificates: Vec<String>,
}

/// The newest version of every certificate in the list, by name.
pub fn certificate_versions(store: &Store) -> Result<std::collections::HashMap<String, i64>, String> {
    Ok((store.list_secrets().map_err(|e| e.to_string())?.into_iter())
        .filter(|r| r.certificate)
        .filter_map(|r| r.current().map(|v| v.version).map(|v| (r.name, v)))
        .collect())
}

/// Every version `quoted` runs: its secrets as quoted, and its certificates at `newest`. A name the list does not
/// hold is left out, and the source or destination that names it says so when it does not open.
pub fn at_newest(quoted: &Quoted, newest: &std::collections::HashMap<String, i64>) -> Vec<SecretAt> {
    let certificates = (quoted.certificates.iter()).filter_map(|name| Some((name.clone(), *newest.get(name)?)));
    quoted.secrets.iter().cloned().chain(certificates).collect()
}

/// Returns what each of `groups` is at `commit`, the deployed commit, as [`git::ContentId::key`] names it. A group
/// whose content cannot be read there is left out.
///
/// Blocking; the caller is inside `spawn_blocking`.
fn deployed_configs(
    data_dir: &std::path::Path,
    commit: &str,
    groups: &std::collections::HashSet<String>,
) -> std::collections::HashMap<String, String> {
    let repo = git::repo_path(data_dir);
    groups
        .iter()
        .filter_map(|group| Some((group.clone(), git::content_id(&repo, commit, group).ok()?.key())))
        .collect()
}
/// Every `(group, version)` a deployed bundle quotes, by secret name: the deployed commit's, and the one each of `running`'s
/// `(group, commit)` runs.
///
/// The catalog reads it to show an admin which value each group is actually on rather than only what was stored
/// last. A worker still on an older commit, mid-rollout or refusing the deployed one, runs what that commit quotes.
/// Retention keeps more than this ([`kept_versions`]).
///
/// An error when a running bundle cannot be read: what it quotes is unknown, and reading it as quoting nothing
/// would let retention forget a value that worker cannot get back.
///
/// Blocking; the caller is inside `spawn_blocking`.
fn deployed_versions(
    data_dir: &std::path::Path,
    cache: &Entitlements,
    running: &std::collections::HashSet<(String, String)>,
    newest: &std::collections::HashMap<String, i64>,
) -> Result<std::collections::HashMap<String, Vec<SecretAt>>, String> {
    let mut groups: Vec<String> = deployed_groups(data_dir).into_iter().collect();
    groups.sort();
    let mut out: std::collections::HashMap<String, Vec<SecretAt>> = std::collections::HashMap::new();
    for group in groups {
        for (name, version) in at_newest(&entitled(data_dir, cache, &group), newest) {
            out.entry(name).or_default().push((group.clone(), version));
        }
    }
    let repo = git::repo_path(data_dir);
    for (group, commit) in running {
        let quoted = secrets_at(&repo, commit, group)
            .map_err(|e| format!("the bundle {group} is running at {commit} cannot be read: {e}"))?;
        for (name, version) in at_newest(&quoted, newest) {
            out.entry(name).or_default().push((group.clone(), version));
        }
    }
    for users in out.values_mut() {
        users.sort();
        users.dedup();
    }
    Ok(out)
}

/// What `group_id`'s bundle quotes in the commit the fleet runs.
///
/// Entitlement is what the bundle asks for: a worker is sent the credentials its own deployment needs and no
/// others, and there is nothing for an admin to keep in step with the configuration. A group whose bundle does not
/// load is entitled to nothing, and its workers do not run that bundle.
///
/// Blocking; the caller is inside `spawn_blocking`.
fn entitled(data_dir: &std::path::Path, cache: &Entitlements, group_id: &str) -> Quoted {
    let repo = git::repo_path(data_dir);
    if !git::repo_ready(&repo) {
        return Quoted::default();
    }
    let Some(head) = git::deployed(&repo) else {
        return Quoted::default();
    };
    if let Some((at, names)) = cache.0.lock().get(group_id)
        && at == &head
    {
        return names.clone();
    }
    let names = secrets_at(&repo, &head, group_id).unwrap_or_else(|e| {
        tracing::debug!(name: "bundle_unentitled", target: "deploy", group = %group_id, commit = %head, error = %e, "a group's bundle does not load at the deployed commit, so it is entitled to no secret");
        Default::default()
    });
    cache.0.lock().insert(group_id.to_string(), (head, names.clone()));
    names
}

/// What `group_id`'s bundle quotes at `rev`, each once.
fn secrets_at(repo: &std::path::Path, rev: &str, group_id: &str) -> Result<Quoted, crate::config_file::BundleError> {
    use crate::io::settings::SecretRef;

    let topology = tree::resolve_group_at(repo, rev, group_id)?.topology;
    // `named_secrets` and `named_certificates` name one per connector: one that several share is sent once.
    let mut secrets: Vec<SecretAt> = (topology.named_secrets.into_iter())
        .filter_map(|s| match s.reference {
            SecretRef::LeaderStored { name, version } => Some((name, version)),
            SecretRef::WorkerLocal(_) => None,
        })
        .collect();
    secrets.sort();
    secrets.dedup();
    let mut certificates: Vec<String> = topology.named_certificates.into_iter().map(|c| c.name).collect();
    certificates.sort();
    certificates.dedup();
    Ok(Quoted { secrets, certificates })
}

/// Every version [`deployed_versions`] names, and those `main`'s head names: what retention and deletion keep. A
/// rollback holds the fleet on the deployed commit while releasing deploys `main`, so either may be what runs next.
/// A group that does not load at `main`'s head names nothing there: its workers do not run that bundle, and
/// `running` keeps what they run instead.
///
/// Blocking; the caller is inside `spawn_blocking`.
fn kept_versions(
    data_dir: &std::path::Path,
    cache: &Entitlements,
    running: &std::collections::HashSet<(String, String)>,
    newest: &std::collections::HashMap<String, i64>,
) -> Result<std::collections::HashMap<String, Vec<SecretAt>>, String> {
    let mut out = deployed_versions(data_dir, cache, running, newest)?;
    let repo = git::repo_path(data_dir);
    if let Some(head) = git::repo_ready(&repo).then(|| git::main_head(&repo)).flatten() {
        for group in tree::groups_at(&repo, &head).unwrap_or_default() {
            for (name, version) in at_newest(&secrets_at(&repo, &head, &group).unwrap_or_default(), newest) {
                out.entry(name).or_default().push((group.clone(), version));
            }
        }
    }
    for users in out.values_mut() {
        users.sort();
        users.dedup();
    }
    Ok(out)
}

// -- heartbeat ----------------------------------------------------------

/// Why a heartbeat is refused: the status, and a sentence the worker logs.
type Refused = (axum::http::StatusCode, String);

/// Records what the beat reports: its logs, then its state and its window's points and streams. Refused when the
/// state did not land, so the worker sends the window again.
async fn record(
    state: &AppState,
    req: &mut HeartbeatRequest,
    threads: Vec<ThreadHeartbeat>,
    now_ms: i64,
) -> Result<(), Refused> {
    let worker_id = req.worker_id.clone();
    // One blocking hop for both, and off the runtime's threads: each is a write transaction behind the registry's
    // one connection lock, and a fleet all beating at once would otherwise park every async thread the leader has.
    // Logs first and separately committed -- what a worker had to say about a deployment it is about to describe is
    // worth having even if describing it fails. The rest of the beat -- its state, and its window's points and
    // streams -- is one transaction.
    let registry = state.registry.clone();
    let worker = worker_id.clone();
    let events = std::mem::take(&mut req.logs);
    let streams = req.streams.take();
    let seq = req.streams_window;
    let boot_id = req.boot_id;
    // Empty from a worker too old to state one, which is stored as no group rather than as a group named "".
    let group = Some(req.group_id.clone()).filter(|g| !g.is_empty());
    let facts = WorkerFacts::of(req, now_ms);
    let data_dir = state.data_dir.clone();
    // Kept by worker rather than by thread, so a worker running nothing still counts toward a rotation. Set
    // before the hop to the blocking pool below, because the answer is built from it.
    state
        .registry
        .record_authority(&worker_id, req.authority_fingerprints.clone(), req.takes_authority);
    let recorded = tokio::task::spawn_blocking(move || {
        registry.record_logs(&worker, boot_id, group.as_deref(), &events);
        let repo = git::repo_path(&data_dir);
        let deployed = git::deployed(&repo);
        let config = |group_id: &str, commit: &str| Some(git::content_id(&repo, commit, group_id).ok()?.key());
        let held = group
            .as_deref()
            .zip(deployed.as_deref())
            .and_then(|(group_id, deployed)| config(group_id, deployed));
        // A worker too old to state its group reports under none, and its streams go unrecorded.
        let streams = streams
            .as_ref()
            .zip(group.as_deref())
            .map(|(report, group_id)| series::Streams {
                group_id,
                report,
                // A worker that names no commit, or a leader with nothing deployed, cannot tell a rollout apart,
                // so the report counts as the deployed one.
                deployed: match (&facts.commit, &deployed) {
                    (Some(running), Some(deployed)) => {
                        held.is_some() && (running == deployed || config(group_id, running) == held)
                    }
                    _ => true,
                },
                config: held.as_deref(),
            });
        let window = series::Window { boot_id, seq, streams };
        registry.record_heartbeat(&worker, threads, facts, window, now_ms)
    })
    .await;
    // Said rather than swallowed: this is what updates the live view as well as the durable one, so a worker
    // whose report never landed reads as silent on `/api/workers` while still being answered here.
    match recorded {
        Err(e) => tracing::warn!(
            name: "not_recorded", target: "heartbeats",
            subject = %worker_id,
            error = %e,
            "a heartbeat could not be recorded, so this worker's threads stay as they were until the next one"
        ),
        // Refused, so the worker sends the window again rather than count it as recorded.
        Ok(Err(e)) => {
            return Err((
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                format!("could not record this heartbeat: {e}"),
            ));
        }
        Ok(Ok(())) => {}
    }
    Ok(())
}

/// Settles which single-worker sources and tables are assigned to this worker, and saves its progress for the sources.
/// Refused when the progress may not have been saved, so the worker sends it again rather than count it as recorded.
async fn settle_assignments(state: &AppState, req: &mut HeartbeatRequest) -> Result<assignments::Answered, Refused> {
    let registry = state.registry.clone();
    let (worker, group, stopping) = (req.worker_id.clone(), req.group_id.clone(), req.stopping);
    let runs = std::mem::take(&mut req.single_worker);
    let tables = std::mem::take(&mut req.tables);
    let progress = std::mem::take(&mut req.progress);
    let clock = assignments::Clock::at(state.registry.up_for());
    let settled = run_store(state.store.clone(), move |store| {
        let beat = assignments::Beat {
            worker: &worker,
            group: &group,
            runs,
            tables,
            progress,
            stopping,
        };
        registry.assignments.beat(store, beat, clock)
    })
    .await;
    settled.map_err(|e| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            format!("could not record which single-worker sources and tables are assigned to this worker: {e}"),
        )
    })
}

/// What is deployed, the secrets and certificates `group_id` is entitled to, and its senders' fields. A certificate
/// is entitled at its newest version, resolved on every beat so that a new version reaches the fleet on the next one.
async fn entitled_now(state: &AppState, group_id: &str) -> (Option<String>, Vec<SecretAt>, Vec<SenderFields>) {
    let data_dir = state.data_dir.clone();
    let entitlements = state.entitlements.clone();
    let for_group = group_id.to_string();
    let store = state.store.clone();
    // One blocking hop for all: each reads the repository or the store, and none belongs on the async runtime's
    // threads.
    tokio::task::spawn_blocking(move || {
        (
            deployed_pointer(&data_dir),
            at_newest(
                &entitled(&data_dir, &entitlements, &for_group),
                // Unreadable, a beat entitles no certificate and the next one tries again.
                &certificate_versions(&store).unwrap_or_else(|e| {
                    if let Some(error) = relog(&CERTIFICATES_UNREADABLE, e) {
                        tracing::warn!(name: "unreadable", target: "certificates", subject = %for_group, error, "the certificate versions could not be read, so this heartbeat is answered with none");
                    }
                    Default::default()
                }),
            ),
            marks::Marks::read(&store).sender_fields(&for_group),
        )
    })
    .await
    .unwrap_or_default()
}

/// Every capture this worker should run, and the secrets it is `entitled` to and does not hold. The worker lets go of
/// a session still filling that these invitations leave out (`Captures::invitations_for`).
async fn to_run(
    state: &AppState,
    worker_id: &str,
    group_id: String,
    entitled: Vec<SecretAt>,
    req: &mut HeartbeatRequest,
) -> (Vec<CaptureInvitation>, Vec<SecretDelivery>) {
    let (captures, registry, store) = (state.captures.clone(), state.registry.clone(), state.store.clone());
    let worker_id = worker_id.to_string();
    let held = std::mem::take(&mut req.secret_versions);
    // On the blocking pool, because `worker` waits on any beat in progress, which holds the assignments lock across its
    // store writes; an async thread parked on that would stall every handler.
    tokio::task::spawn_blocking(move || {
        let captures_for = captures.invitations_for(&worker_id, &group_id, |source| registry.assignments.worker(&group_id, source));
        let secrets = store.secrets_for_delivery(&entitled, &held).unwrap_or_else(|e| {
            if let Some(error) = relog(&SECRETS_NOT_DELIVERED, e.to_string()) {
                tracing::warn!(name: "not_delivered", target: "secrets", subject = %worker_id, group = %group_id, error, "the secrets a worker is entitled to could not be read, so this heartbeat delivers none");
            }
            Default::default()
        });
        (captures_for, secrets)
    })
    .await
    .unwrap_or_default()
}

// -- capture --------------------------------------------------------------

/// `f` on the blocking pool: where a handler reads git or the store, or compiles, none of which belongs on the
/// async executor. A panic in `f` is the error it answers with, never a request left hanging.
pub async fn blocking<T, E>(f: impl FnOnce() -> Result<T, E> + Send + 'static) -> Result<T, E>
where
    T: Send + 'static,
    E: From<Panicked> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(E::from(Panicked(format!("internal error: {e}")))))
}

/// A response body that `write` fills on a blocking thread as the body is sent, so it is never held whole: `write`
/// waits while the reader is behind. An error from `write` breaks the body off rather than ending it.
pub fn streamed(
    write: impl FnOnce(&mut dyn std::io::Write) -> std::io::Result<()> + Send + 'static,
) -> axum::body::Body {
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let mut out = std::io::BufWriter::with_capacity(64 * 1024, Sending(tx.clone()));
        if let Err(e) = write(&mut out).and_then(|()| out.flush()) {
            // Taken apart, so its buffer is dropped unflushed: dropping the writer whole would flush those bytes
            // after the error.
            let _ = out.into_parts();
            let _ = tx.blocking_send(Err(e));
        }
    });
    // A fused stream: it answers 'ended' again when asked after its end, because the compression layer asks once more.
    let body = futures_util::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|chunk| (chunk, rx)) });
    axum::body::Body::from_stream(futures_util::StreamExt::fuse(body))
}

/// A writer that hands what it is given to a [`streamed`] body, waiting while the body is behind.
struct Sending(tokio::sync::mpsc::Sender<std::io::Result<bytes::Bytes>>);

impl std::io::Write for Sending {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .blocking_send(Ok(bytes::Bytes::copy_from_slice(buf)))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "the reader went away"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// [`blocking`] for work that answers for itself.
pub async fn blocking_answer<T: Default + Send + 'static>(
    f: impl FnOnce() -> Envelope<T> + Send + 'static,
) -> Envelope<T> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Envelope::refused(Panicked(format!("internal error: {e}"))))
}

/// Work on the blocking pool that never finished, which is the leader's fault.
pub struct Panicked(String);

impl From<Panicked> for String {
    fn from(panicked: Panicked) -> String {
        panicked.0
    }
}

impl From<Panicked> for StoreError {
    fn from(panicked: Panicked) -> StoreError {
        StoreError::failed(panicked.0)
    }
}

impl From<Panicked> for Refusal {
    fn from(panicked: Panicked) -> Refusal {
        Refusal::internal(panicked.0)
    }
}

/// A `Store` call on the pool.
async fn run_store<T: Send + 'static>(
    store: Arc<Store>,
    f: impl FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    blocking(move || f(store.as_ref())).await
}

// -- lookup files ------------------------------------------------------------

// -- single-worker sources ---------------------------------------------------

/// How many ledger entries one store read takes: small enough that a heartbeat waiting on the store is not held up
/// for long by a fetch of millions.
const LEDGER_PAGE: usize = 1000;

/// Every `(group, commit)` a live worker reports running. Without the roster no worker counts as revoked, so a
/// failed read keeps more rather than less.
async fn running_deployments(state: &AppState) -> std::collections::HashSet<(String, String)> {
    let credentials = run_store(state.store.clone(), |s| s.list_worker_credentials())
        .await
        .unwrap_or_default();
    let interval = crate::startup_config::leader_heartbeat_interval();
    warnings::running_deployments(&state.registry.snapshot(), &credentials, interval)
}

/// Forget the stored lookup files retention no longer keeps (`lookups::prune`), keeping what the fleet runs now.
pub async fn prune_lookups(state: &AppState) {
    let running = running_deployments(state).await;
    let repo = git::repo_path(&state.data_dir);
    let keep = crate::startup_config::leader_lookup_versions();
    let _ = tokio::task::spawn_blocking(move || lookups::prune(&repo, keep, &running)).await;
}

/// Pack what the leader's repository holds loose (`git::pack`). Every save and every follow adds objects, and
/// unpacked they cost a file each.
async fn pack_repo(state: &AppState) {
    let repo = git::repo_path(&state.data_dir);
    if let Err(e) = blocking(move || git::pack(&repo).map_err(|e| e.message)).await {
        tracing::warn!(
            name: "repo_not_packed", target: "git",
            error = %e,
            "the configuration repository could not be packed, so it is tried again later"
        );
    }
}

/// How often the leader looks for the progress of sources no bundle reads, and packs its repository.
const PRUNE_PROGRESS_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

/// Forgets the stream shapes of every source, and the assignment and progress of every single-worker source, that no
/// bundle the fleet runs, or may run next, reads at that place ([`read_sources`]) and no live worker lists
/// ([`assignments::Assignments::forget_unread`]), so `leader.db` keeps what is deployed rather than all that ever was.
/// A source that comes back afterwards starts afresh. Nothing is forgotten when a running bundle cannot be read, or
/// while a source's settings are refused.
async fn prune_source_progress(state: &AppState) {
    let running = running_deployments(state).await;
    let data_dir = state.data_dir.clone();
    let read = match blocking(move || read_sources(&data_dir, &running)).await {
        Ok(read) => read,
        Err(e) => {
            tracing::warn!(
                name: "progress_not_pruned", target: "heartbeats",
                error = %e,
                "could not read which sources the fleet reads, so no source's progress is forgotten this time"
            );
            return;
        }
    };
    // What a removed source showed of its streams goes with it, as its progress does.
    if let Some(all) = read.all {
        let registry = state.registry.clone();
        let forgotten = blocking(move || match registry.series() {
            Some(series) => series.forget_streams_except(&all).map_err(|e| e.to_string()),
            None => Ok(()),
        });
        if let Err(e) = forgotten.await {
            tracing::warn!(
                name: "streams_not_pruned", target: "heartbeats",
                error = %e,
                "the streams of sources no bundle reads could not be forgotten, so they are looked for again"
            );
        }
    }
    let read = read.single;
    let (registry, store) = (state.registry.clone(), state.store.clone());
    let clock = assignments::Clock::at(registry.up_for());
    let forgotten = blocking(move || registry.assignments.forget_unread(store.as_ref(), &read, clock))
        .await
        .map(|assigned| {
            assigned
                .into_iter()
                .map(|(group, key)| format!("{group} {} {} at {}", key.kind.as_str(), key.name, key.place))
                .collect::<Vec<_>>()
        });
    match forgotten {
        Ok(forgotten) if forgotten.is_empty() => {}
        Ok(forgotten) => tracing::info!(
            name: "progress_forgotten", target: "heartbeats",
            assignments = %forgotten.join(", "),
            "the assignments of sources no deployed bundle reads, and of tables no worker writes, were forgotten"
        ),
        Err(e) => tracing::warn!(
            name: "progress_not_pruned", target: "heartbeats",
            error = %e,
            "the progress of sources no bundle reads could not be forgotten, so it is looked for again"
        ),
    }
}

/// What the bundles retention keeps ([`kept_versions`]) read: each deployed group's at the deployed commit, each of
/// `running`'s `(group, commit)`, and each group's at `main`'s head.
#[derive(Default)]
struct ReadSources {
    /// Every `(group, source)` a single-worker source is read as.
    single: std::collections::HashSet<(String, crate::heartbeat::SourceKey)>,
    /// Every `(group, source id)` of any kind. `None` where the leader has no repository yet, which says nothing of
    /// what the fleet reads.
    all: Option<std::collections::HashSet<(String, String)>>,
}

/// What the bundles retention keeps read ([`ReadSources`]). An error when a running bundle cannot be read or a
/// source's settings are refused, since what is read is then unknown.
///
/// Blocking; the caller is inside `spawn_blocking`.
fn read_sources(
    data_dir: &std::path::Path,
    running: &std::collections::HashSet<(String, String)>,
) -> Result<ReadSources, String> {
    let repo = git::repo_path(data_dir);
    let mut out = std::collections::HashSet::new();
    let mut all = std::collections::HashSet::new();
    let mut refused = None;
    if !git::repo_ready(&repo) {
        return Ok(ReadSources::default());
    }
    let mut add = |rev: &str, group: &str| {
        tree::resolve_group_at(&repo, rev, group).map(|system| {
            for source in system.topology.sources {
                // Its settings do not say where it reads, so any progress may be its own.
                if matches!(source.kind, crate::io::settings::SourceKind::Refused) {
                    refused = Some(format!(
                        "source {} of worker group {group} has an error in its settings at {rev}",
                        source.name
                    ));
                }
                all.insert((group.to_string(), source.name.clone()));
                if let Some(place) = source.kind.single_worker() {
                    let key = crate::heartbeat::SourceKey {
                        source: source.name,
                        place,
                    };
                    out.insert((group.to_string(), key));
                }
            }
        })
    };
    for (group, commit) in running {
        let unreadable =
            |e: &dyn std::fmt::Display| format!("the bundle {group} is running at {commit} cannot be read: {e}");
        if !git::has_commit(&repo, commit).map_err(|e| unreadable(&e))? {
            return Err(unreadable(&"this leader does not have that commit"));
        }
        // A worker of a group its commit has no bundle for runs an empty deployment, which reads nothing.
        if tree::groups_at(&repo, commit)
            .map_err(|e| unreadable(&e))?
            .contains(group)
        {
            add(commit, group).map_err(|e| unreadable(&e))?;
        }
    }
    // A group whose bundle does not load at a commit reads nothing there: its workers refuse it, and `running` keeps
    // what they read instead.
    let mut unread = 0;
    for rev in [git::deployed(&repo), git::main_head(&repo)].into_iter().flatten() {
        for group in tree::groups_at(&repo, &rev).unwrap_or_default() {
            if add(&rev, &group).is_err() {
                unread += 1;
            }
        }
    }
    if unread > 0 {
        tracing::trace!(name: "sources_unread", target: "heartbeats", bundles = unread, "bundles that do not load were left out of what the fleet reads");
    }
    if let Some(why) = refused {
        return Err(why);
    }
    Ok(ReadSources {
        single: out,
        all: Some(all),
    })
}

// -- git smart-HTTP, read-only ----------------------------------------------

/// The header a worker names its build's commit in on every request for the repository (`version::commit`).
pub(crate) const BUILD_HEADER: &str = "smeltr-commit";

/// The header a worker names its release in beside [`BUILD_HEADER`] (`version::RELEASE`), on a build that is one.
pub(crate) const RELEASE_HEADER: &str = "smeltr-release";

/// A build as people tell it apart: its release when it is one, else its commit.
fn build_name(commit: &str, release: Option<&str>) -> String {
    match (release.filter(|r| !r.is_empty()), commit) {
        (Some(release), _) => format!("release {release}"),
        (None, "") => "an unnamed build".to_string(),
        (None, commit) => format!("commit {commit}"),
    }
}

// -- worker health status --------------------------------------------------

// -- warnings ---------------------------------------------------------------

fn deployed_groups(data_dir: &std::path::Path) -> std::collections::HashSet<String> {
    groups_in(data_dir, deployed_pointer(data_dir).as_deref())
}

/// The commit the deployed pointer names. `None` before anything is deployed.
fn deployed_pointer(data_dir: &std::path::Path) -> Option<String> {
    let repo = git::repo_path(data_dir);
    git::repo_ready(&repo).then(|| git::deployed(&repo)).flatten()
}

/// The groups `commit` holds; none for no commit.
fn groups_in(data_dir: &std::path::Path, commit: Option<&str>) -> std::collections::HashSet<String> {
    commit
        .and_then(|commit| tree::groups_at(&git::repo_path(data_dir), commit).ok())
        .unwrap_or_default()
        .into_iter()
        .collect()
}

// -- flow (E2) ----------------------------------------------------------------

/// The longest window any read serves: the longest tier's retention, past which there is nothing left to serve
/// from.
pub const MAX_WINDOW_MINUTES: i64 = 30 * 24 * 60;

/// The group label `registry::subject_key` stamps on every series subject.
const GROUP_LABEL: &str = "group";
/// `Reader::step`'s count of records read from the source (`runtime/reader.rs`), the "in" of E2.
const ROWS_IN_METRIC: &str = "smeltr_rows_polled_total";
/// `Transform::count_outcomes`' count of rows handed to a destination's queue (`runtime/transform.rs`). The destination
/// page calls these received: they are not yet acknowledged.
const ROWS_SENT_METRIC: &str = "smeltr_rows_sent_total";
/// `runtime::egress::run`'s count of rows a destination has acknowledged (`runtime/egress.rs`), the "out" of E2 -- a
/// real delivery, not a hand-over.
const ROWS_DELIVERED_METRIC: &str = "smeltr_rows_delivered_total";
/// The wire name `Reader::lag` gauges, per source, topic and partition (E6). Only a source kind that overrides
/// `Source::lag` ever reports it, so a source that cannot is simply absent from this metric rather than reporting
/// zero.
const SOURCE_LAG_METRIC: &str = "smeltr_source_lag";
/// `Reader::step`'s payload bytes read, beside its row count (`runtime/reader.rs`).
const BYTES_POLLED_METRIC: &str = "smeltr_bytes_polled_total";
/// `Transform::count_outcomes`' count of rows each route's own condition matched (`runtime/transform.rs`), labeled with
/// the route's id.
const ROUTE_MATCHED_METRIC: &str = "smeltr_route_matched_total";
/// `runtime::egress::note_delivered`'s bytes acknowledged, beside its row count: the weight of what a destination took.
const BYTES_DELIVERED_METRIC: &str = "smeltr_bytes_delivered_total";
/// `Transform::place_unmatched`'s count of rows no route on their source matched (`runtime/transform.rs`), counted
/// whether the deployment delivers them or drops them.
const ROWS_UNMATCHED_METRIC: &str = "smeltr_rows_unmatched_total";
/// `Transform::divert_unprocessable`'s count of batches sent to each of the deployment's unprocessable destinations
/// (`runtime/transform.rs`) -- batches, not rows: nothing processed one, so it has no rows to count.
const BATCHES_DLQ_METRIC: &str = "smeltr_batches_dlq_total";

/// One label's value out of a series subject key (`registry::subject_key`'s output, opaque to `series` itself).
fn subject_label(subject_key: &str, name: &str) -> Option<String> {
    let labels: Vec<(String, String)> = serde_json::from_str(subject_key).ok()?;
    labels.into_iter().find(|(k, _)| k == name).map(|(_, v)| v)
}

// -- streams ------------------------------------------------------------------

/// Each key's route condition, from its source's kind in the bundle its group is deployed at. A group whose bundle
/// does not load, and a source it no longer declares, get none: what selects their streams is not known here.
fn stream_conditions(data_dir: &std::path::Path, unmatched: &mut [series::StoredUnmatched]) {
    let repo = git::repo_path(data_dir);
    let Some(commit) = git::deployed(&repo) else { return };
    let mut bundles = std::collections::HashMap::new();
    for streams in unmatched {
        let bundle = bundles
            .entry(streams.group_id.clone())
            .or_insert_with(|| tree::resolve_group_at(&repo, &commit, &streams.group_id).ok());
        let Some(source) = bundle
            .as_ref()
            .and_then(|b| b.topology.sources.iter().find(|s| s.name == streams.source))
        else {
            continue;
        };
        let meta = source.meta();
        for key in &mut streams.keys {
            key.condition = meta.stream_condition(&key.key);
        }
    }
}

#[cfg(test)]
mod streamed_tests {

    use super::*;

    /// A body holds every byte `write` wrote, its last ones too, and an error breaks it off.
    #[tokio::test]
    async fn a_streamed_body_holds_what_was_written_and_breaks_off_on_an_error() {
        let whole = streamed(|out| out.write_all(b"under one buffer"));
        let got = axum::body::to_bytes(whole, usize::MAX).await.unwrap();
        assert_eq!(&got[..], b"under one buffer");
        let broken = streamed(|out| {
            out.write_all(b"partial")?;
            Err(std::io::Error::other("the store failed"))
        });
        axum::body::to_bytes(broken, usize::MAX)
            .await
            .expect_err("a broken body");
    }
}

#[cfg(test)]
mod blocking_tests {

    use super::*;
    use axum::http::StatusCode;

    #[tokio::test]
    async fn a_panic_on_the_pool_is_the_callers_error() {
        let failed = blocking::<(), String>(|| panic!("the work broke")).await;
        assert!(
            failed.as_ref().is_err_and(|e| e.starts_with("internal error: ")),
            "{failed:?}"
        );
        let refused = blocking_answer::<envelope::Empty>(|| panic!("the work broke")).await;
        assert_eq!(refused.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(refused.errors[0].message.starts_with("internal error: "), "{refused:?}");
    }
}

// -- shared by the leader's modules -----------------------------------------

/// A fault a request path meets on every request while it lasts, said once per change and on the interval
/// (`logs::Relog`): what is due its log now, with the fault under way as `why`.
fn relog(failing: &'static Mutex<crate::logs::Relog>, why: String) -> Option<String> {
    failing.lock().fail_due(why).map(str::to_string)
}

const fn relogged() -> Mutex<crate::logs::Relog> {
    Mutex::new(crate::logs::Relog::new())
}

static CERTIFICATES_UNREADABLE: Mutex<crate::logs::Relog> = relogged();
static SECRETS_NOT_DELIVERED: Mutex<crate::logs::Relog> = relogged();
static LEDGER_UNREADABLE: Mutex<crate::logs::Relog> = relogged();

/// How recently a worker must have beaten to count as heartbeating: the window past which what it said stops
/// counting as current.
fn heartbeat_window() -> Duration {
    Duration::from_millis(warnings::stale_after_ms(crate::startup_config::leader_heartbeat_interval()).max(0) as u64)
}

/// Who the gate let in, or the leader itself where a router is composed without the gate.
fn asked_by(actor: Option<axum::Extension<store::Actor>>) -> store::Actor {
    actor.map_or_else(store::Actor::system, |a| a.0)
}

// -- wiring -----------------------------------------------------------------

#[cfg(test)]
mod deployed_bundle_tests {

    use super::*;
    use warnings::deployed_certificate_tests::{certificate, commit_group, temp_dir};

    /// A key's condition comes from its source's kind where the group's deployed bundle declares that source, and is
    /// left out where the group or the source is not deployed.
    #[test]
    fn a_streams_condition_is_its_deployed_sources() {
        let data = temp_dir("stream-conditions");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();
        let commit = commit_group(&repo, &root, "g", &certificate(30), "add a kafka source");
        git::deploy_commit(&data, &commit, &store::Actor::system()).unwrap();

        let unmatched = |group: &str, source: &str| series::StoredUnmatched {
            group_id: group.into(),
            source: source.into(),
            rows: 1,
            keys_dropped: 0,
            first_seen_ms: 0,
            last_seen_ms: 0,
            keys: vec![series::StoredStreamKey {
                key: "orders".into(),
                rows: 1,
                first_seen_ms: 0,
                last_seen_ms: 0,
                condition: None,
                recent: false,
            }],
        };
        let mut streams = [unmatched("g", "s"), unmatched("g", "gone"), unmatched("other", "s")];
        stream_conditions(&data, &mut streams);
        let conditions: Vec<_> = streams.iter().map(|s| s.keys[0].condition.as_deref()).collect();
        assert_eq!(conditions, [Some(r#"__source.topic == "orders""#), None, None]);
    }

    /// Two sources sharing one certificate name it twice, once each. The leader seals and sends it once, at the list's
    /// newest version, and does so whatever a pipeline of the group contains: its workers run the rest of the group.
    #[test]
    fn a_certificate_two_sources_share_is_entitled_once_at_the_newest_version() {
        let data = temp_dir("shared-certificate");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();

        let edits = [
            (
                "groups/g/system.json".to_string(),
                br#"{"version":1}"#.to_vec(),
            ),
            (
                "groups/g/sources.json".to_string(),
                br#"[
                    {"id":"s1","type":"kafka","brokers":"b:9092","topics":["t1"],"groupId":"g1","properties":{"security.protocol":"SSL"},"certificate":"acme"},
                    {"id":"s2","type":"kafka","brokers":"b:9092","topics":["t2"],"groupId":"g2","properties":{"security.protocol":"SSL"},"certificate":"acme"}
                ]"#
                .to_vec(),
            ),
            (
                "groups/g/pipelines/p.json".to_string(),
                br#"{"id":"p","name":"p","steps":[{"id":"s","type":"code","body":"x = nope;"}]}"#.to_vec(),
            ),
        ]
        .map(|(path, content)| git::FileEdit {
            path,
            content: Some(content),
        });
        match git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &root,
            Some(&root),
            &edits,
            "two sources share one certificate",
            &store::Actor::system(),
        )
        .unwrap()
        {
            git::Committed::At(commit) => {
                git::deploy_commit(&data, &commit, &store::Actor::system()).unwrap();
            }
            _ => panic!("the bundle did not land"),
        }

        let quoted = entitled(&data, &Entitlements::default(), "g");
        assert_eq!(
            quoted,
            Quoted {
                secrets: Vec::new(),
                certificates: vec!["acme".to_string()],
            },
            "the same certificate named by two connectors is quoted once, not once per connector"
        );
        let newest = std::collections::HashMap::from([("acme".to_string(), 3)]);
        assert_eq!(at_newest(&quoted, &newest), vec![("acme".to_string(), 3)]);
        assert!(
            at_newest(&quoted, &std::collections::HashMap::new()).is_empty(),
            "a certificate the list does not hold is entitled at no version"
        );
    }

    /// A worker still on an older commit runs the version that commit quotes, so retention and the catalog both see
    /// it beside the deployed commit's.
    #[test]
    fn a_version_an_older_running_commit_quotes_is_deployed() {
        let data = temp_dir("older-commit-secret");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let quote = |version: i64| {
            let head = git::main_head(&repo).unwrap();
            let edits = [
                ("groups/g/system.json".to_string(), br#"{"version":1}"#.to_vec()),
                (
                    "groups/g/sources.json".to_string(),
                    format!(r#"[{{"id":"s1","type":"kafka","brokers":"b:9092","topics":["t1"],"groupId":"g1","properties":{{"security.protocol":"SASL_SSL"}},"credentials":{{"sasl.password":{{"secret":"acme","version":{version}}}}}}}]"#).into_bytes(),
                ),
            ]
            .map(|(path, content)| git::FileEdit {
                path,
                content: Some(content),
            });
            match git::commit_edits(
                &repo,
                git::MAIN_BRANCH,
                &head,
                Some(&head),
                &edits,
                "quote",
                &store::Actor::system(),
            )
            .unwrap()
            {
                git::Committed::At(commit) => commit,
                _ => panic!("the bundle did not land"),
            }
        };
        let older = quote(1);
        let newer = quote(2);
        git::deploy_commit(&data, &newer, &store::Actor::system()).unwrap();

        let cache = Entitlements::default();
        let newest = std::collections::HashMap::new();
        let deployed = deployed_versions(&data, &cache, &Default::default(), &newest).unwrap();
        assert_eq!(deployed["acme"], vec![("g".to_string(), 2)]);
        let running = [("g".to_string(), older)].into();
        let with_older = deployed_versions(&data, &cache, &running, &newest).unwrap();
        assert_eq!(with_older["acme"], vec![("g".to_string(), 1), ("g".to_string(), 2)]);

        let unreadable = [("g".to_string(), "0".repeat(40))].into();
        assert!(
            deployed_versions(&data, &cache, &unreadable, &newest).is_err(),
            "a running bundle that cannot be read pins nothing it might quote, so nothing may be forgotten"
        );
    }
}

/// Where a store would write its secrets encryption key. No fixture below stores a secret, so nothing is written --
/// but two must not name one file between them if one ever does.
#[cfg(test)]
fn test_secret_key(label: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("smeltr-leader-mod-{label}-{}.key", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[cfg(test)]
mod secrets_delivery_tests {
    use axum::extract::{Extension, Json, State};

    use crate::leader::api::worker::{AuthenticatedWorker, heartbeat};
    use std::sync::Arc;

    use crate::heartbeat::{HeartbeatRequest, ThreadHeartbeat, ThreadKind};
    use crate::leader::store::Custody;
    use store::Store;

    use super::*;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-secrets-delivery-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// One group's bundle, naming one credential of each custody. `version` is what a commit moves to deploy a
    /// rotated value, so the fixture takes it rather than fixing it.
    pub(super) fn destinations(version: i64) -> String {
        format!(
            r#"[
        {{"id":"es","type":"elasticsearch","url":"https://es:9200","defaultIndex":"i",
         "auth":{{"secret":"es-auth","version":{version}}}}},
        {{"id":"es2","type":"elasticsearch","url":"https://es2:9200","defaultIndex":"i",
         "auth":"ES2_AUTH"}}]"#
        )
    }

    /// `main` moved to a bundle quoting `version` -- the commit an admin reviews and merges to deploy a rotation.
    pub(super) fn deploy_bundle(data_dir: &std::path::Path, version: i64) {
        let repo = git::repo_path(data_dir);
        let parent = git::main_head(&repo).unwrap();
        let edits = [git::FileEdit {
            path: "groups/g/destinations.json".to_string(),
            content: Some(destinations(version).into_bytes()),
        }];
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &parent,
            Some(&parent),
            &edits,
            "rotate",
            &store::Actor::system(),
        )
        .unwrap();
        git::deploy_commit(data_dir, &git::main_head(&repo).unwrap(), &store::Actor::system()).unwrap();
    }

    pub(super) fn state(label: &str) -> AppState {
        let data_dir = temp_dir(label);
        let repo = git::repo_path(&data_dir);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let parent = git::main_head(&repo).unwrap();
        let edits = [
            git::FileEdit {
                path: "groups/g/system.json".to_string(),
                content: Some(br#"{"version":1}"#.to_vec()),
            },
            git::FileEdit {
                path: "groups/g/destinations.json".to_string(),
                content: Some(destinations(1).into_bytes()),
            },
        ];
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &parent,
            Some(&parent),
            &edits,
            "deploy",
            &store::Actor::system(),
        )
        .unwrap();
        git::deploy_commit(&data_dir, &git::main_head(&repo).unwrap(), &store::Actor::system()).unwrap();

        let store = Store::open(std::path::Path::new(":memory:"), &data_dir.with_extension("key")).unwrap();
        store
            .create_secret("es-auth", Custody::LeaderStored, "", Some("ApiKey abc"), None)
            .unwrap();
        store
            .create_secret("unrelated", Custody::LeaderStored, "", Some("swordfish"), None)
            .unwrap();
        // Deliberately the same name the bundle names worker-locally. Custody is the bundle's word, not the
        // catalog's: naming a variable must not reach for a stored value that happens to share its spelling.
        store
            .create_secret("ES2_AUTH", Custody::LeaderStored, "", Some("not this one"), None)
            .unwrap();
        AppState {
            store: Arc::new(store),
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

    pub(super) fn beat(group: &str, held: Vec<(String, i64)>) -> HeartbeatRequest {
        HeartbeatRequest {
            single_worker: Vec::new(),
            tables: Vec::new(),
            progress: Vec::new(),
            streams: None,
            streams_window: None,
            stopping: false,
            authority_fingerprints: Vec::new(),
            takes_authority: true,
            logs: Vec::new(),
            boot_id: 0,
            group_id: group.to_string(),
            worker_id: "w1".to_string(),
            stop_after_unreachable_secs: None,
            commit: None,
            smeltr_version: String::new(),
            release: None,
            authority_expires_millis: None,
            secret_versions: held,
            supervising: None,
            resources: None,
            threads: vec![ThreadHeartbeat {
                thread_id: "w1-bootstrap".to_string(),
                group_id: group.to_string(),
                kind: Some(ThreadKind::Worker),
                partitions_owned: vec![],
                metrics: vec![],
            }],
            accepts: Vec::new(),
            took: None,
        }
    }

    pub(super) async fn answer(state: &AppState, req: HeartbeatRequest) -> crate::heartbeat::HeartbeatResponse {
        heartbeat(
            State(state.clone()),
            Extension(AuthenticatedWorker("w1".to_string())),
            Extension(store::WorkerKind::Permanent),
            Json(req),
        )
        .await
        .expect("the heartbeat is answered")
        .0
    }

    /// The leader lists every capture it still wants from a worker on every beat, and stops once it is over or
    /// gone: that absence is what tells the worker to let go.
    #[tokio::test]
    async fn a_capture_is_listed_on_every_beat_until_it_is_over() {
        let state = state("capture-listed");
        let request = || {
            serde_json::from_value::<capture::CaptureRequest>(serde_json::json!({
                "group": "g",
                "source": {"id": "m", "type": "metrics", "bucketSeconds": 10}
            }))
            .unwrap()
        };
        let listed = |resp: crate::heartbeat::HeartbeatResponse| -> Vec<String> {
            resp.captures.iter().map(|c| c.session().to_string()).collect()
        };

        state.captures.open(
            "c1".into(),
            request(),
            ["w1".to_string()].into(),
            Default::default(),
            Vec::new(),
            capture::Opened {
                owner: store::Actor::account("c1", "c1"),
                config: None,
            },
        );
        assert_eq!(listed(answer(&state, beat("g", vec![])).await), vec!["c1".to_string()]);
        assert_eq!(
            listed(answer(&state, beat("g", vec![])).await),
            vec!["c1".to_string()],
            "listed again on the next beat"
        );
        state.captures.stop("c1");
        assert!(
            listed(answer(&state, beat("g", vec![])).await).is_empty(),
            "a stopped capture is left off"
        );

        state.captures.open(
            "c2".into(),
            request(),
            ["w1".to_string()].into(),
            Default::default(),
            Vec::new(),
            capture::Opened {
                owner: store::Actor::account("c2", "c2"),
                config: None,
            },
        );
        assert_eq!(listed(answer(&state, beat("g", vec![])).await), vec!["c2".to_string()]);
        state.captures.close("c2");
        assert!(
            listed(answer(&state, beat("g", vec![])).await).is_empty(),
            "a closed capture is left off"
        );
    }

    /// What a worker gets is what its own group's bundle names, and only the leader-stored half of that: a
    /// worker-local reference has no value here to send, and a secret no bundle names reaches nobody.
    #[tokio::test]
    async fn a_worker_is_sent_the_stored_credentials_its_group_names() {
        let state = state("entitled");
        let resp = answer(&state, beat("g", Vec::new())).await;

        let sent: Vec<(String, i64, String)> = resp.secrets.into_iter().map(|s| (s.name, s.version, s.value)).collect();
        assert_eq!(sent, vec![("es-auth".to_string(), 1, "ApiKey abc".to_string())]);
    }

    /// A worker already holding it is told nothing, which is every heartbeat but the few after a rotation.
    #[tokio::test]
    async fn a_worker_that_holds_it_is_sent_nothing() {
        let state = state("held");
        let resp = answer(&state, beat("g", vec![("es-auth".to_string(), 1)])).await;
        assert!(resp.secrets.is_empty());
    }

    /// Entitlement is the group's own bundle, so a worker reporting another group is sent nothing -- one group's
    /// broker credentials are not another's to receive.
    #[tokio::test]
    async fn a_worker_in_another_group_is_sent_nothing() {
        let state = state("other-group");
        let resp = answer(&state, beat("somewhere-else", Vec::new())).await;
        assert!(resp.secrets.is_empty());
    }

    /// Storing a value stages it and nothing more: until a commit quotes the new number, the fleet is not told it
    /// exists, and any redeploy in the meantime still runs the version its bundle names.
    #[tokio::test]
    async fn storing_a_value_reaches_no_worker_until_a_commit_quotes_it() {
        let state = state("rotate");
        let held = vec![("es-auth".to_string(), 1)];
        assert!(answer(&state, beat("g", held.clone())).await.secrets.is_empty());

        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        assert!(
            answer(&state, beat("g", held.clone())).await.secrets.is_empty(),
            "v2 is stored, and the bundle still runs v1"
        );

        deploy_bundle(&state.data_dir, 2);
        let resp = answer(&state, beat("g", held)).await;
        assert_eq!(resp.secrets.len(), 1, "{:?}", resp.secrets);
        assert_eq!(resp.secrets[0].version, 2);
        assert_eq!(resp.secrets[0].value, "ApiKey def");
    }

    /// A rollback is the same path run backward: the commit quotes the earlier version and the worker is sent it.
    #[tokio::test]
    async fn a_bundle_rolled_back_is_sent_the_version_it_names() {
        let state = state("rollback");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        deploy_bundle(&state.data_dir, 2);

        let on_v2 = vec![("es-auth".to_string(), 2)];
        assert!(answer(&state, beat("g", on_v2.clone())).await.secrets.is_empty());

        deploy_bundle(&state.data_dir, 1);
        let resp = answer(&state, beat("g", on_v2)).await;
        assert_eq!(resp.secrets.len(), 1, "{:?}", resp.secrets);
        assert_eq!(resp.secrets[0].version, 1);
        assert_eq!(resp.secrets[0].value, "ApiKey abc");
    }
}

#[cfg(test)]
mod authority_delivery_tests {

    use crate::core::time::now_millis;
    use crate::leader::registry::authority_to_hand;

    use super::*;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-authority-delivery-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // A stand-in socket that takes every replacement the moment it is made, so what is on disk is what this
        // leader is presenting -- which is the condition the bundle is withheld under.
        tls::on_reload(|dir| tls::socket_took(dir, tls::disk_generation(dir)));
        dir
    }

    fn published(data_dir: &std::path::Path) -> Vec<String> {
        let materials = tls::current(&tls::dir_of(data_dir)).expect("an authority");
        tls::describe_each(&materials.ca_pem, tls::CA_CERT)
            .expect("readable")
            .into_iter()
            .map(|root| root.fingerprint)
            .collect()
    }

    fn a_leader_with_an_authority(label: &str) -> std::path::PathBuf {
        let data_dir = temp_dir(label);
        tls::tests::listing(&tls::dir_of(&data_dir));
        tls::ensure(
            &tls::dir_of(&data_dir),
            vec!["localhost".to_string()],
            std::time::Duration::from_secs(365 * 24 * 60 * 60),
            &[],
        )
        .expect("an authority");
        data_dir
    }

    /// The bundle goes out whenever a worker's trust store is not this leader's, rotation or no rotation. A
    /// retirement is only ever this: a root the worker holds and the bundle no longer names.
    #[test]
    fn a_worker_holding_something_else_is_handed_the_whole_bundle() {
        let data_dir = a_leader_with_an_authority("differs");
        let published = published(&data_dir);

        assert_eq!(
            authority_to_hand(&data_dir, &published, true),
            None,
            "a worker already holding what is published was sent a kilobyte it had"
        );
        let retired = vec![published[0].clone(), "a root this leader has dropped".to_string()];
        assert!(
            authority_to_hand(&data_dir, &retired, true).is_some(),
            "a worker still holding a retired root was left holding it"
        );
        assert!(
            authority_to_hand(&data_dir, &[], true).is_some(),
            "a worker holding nothing this leader published was left with nothing"
        );
    }

    /// The root behind a certificate an operator supplied is handed out like the leader's own: a switch of
    /// source is a rotation, and the worker that follows it is the one given the incoming root on its beat.
    #[test]
    fn the_roots_behind_a_certificate_an_operator_supplied_are_handed_out_too() {
        let data_dir = a_leader_with_an_authority("supplied");
        let dir = tls::dir_of(&data_dir);
        let materials = tls::current(&dir).expect("an authority");
        let (_, chain, key) = tls::to_serve(&dir).unwrap();
        tls::tests::listing(&dir);
        tls::tests::install(&dir, &chain, &key, &materials.ca_pem, &["localhost".to_string()], &[])
            .expect("a supplied set");

        assert_eq!(
            authority_to_hand(&data_dir, &[], true).map(|pem| pem.into_bytes()),
            Some(materials.ca_pem)
        );
    }

    /// Trust an operator manages is not this leader's to replace, and a worker holding it never comes into line --
    /// so asking whether it has would send it the bundle on every beat for the life of the fleet.
    #[test]
    fn a_worker_given_its_authority_by_its_operator_is_handed_nothing() {
        let data_dir = a_leader_with_an_authority("theirs");
        assert_eq!(authority_to_hand(&data_dir, &[], false), None);
    }

    /// A cutover nobody pressed for, made on its deadline, is logged as the system's doing.
    #[tokio::test]
    async fn a_cutover_on_the_deadline_is_recorded_as_the_systems() {
        crate::logs::start();
        let tap = crate::logs::tap();
        let data_dir = a_leader_with_an_authority("cut-over-recorded");
        let dir = tls::dir_of(&data_dir);
        let now_ms = now_millis();
        let rotation = tls::begin_rotation(
            &dir,
            Duration::from_secs(365 * 24 * 60 * 60),
            tls::KeyType::default(),
            now_ms - 1000,
            now_ms,
        )
        .expect("a rotation past its deadline");
        let state = AppState {
            store: Arc::new(
                store::Store::open(std::path::Path::new(":memory:"), &test_secret_key("cut-over")).unwrap(),
            ),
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
        };
        registry::cut_over_if_due(&state, now_ms).await;
        assert!(
            tls::rotation(&dir).unwrap().is_none(),
            "the deadline did not end the rotation"
        );
        let wanted = [
            ("action", "authority-cut-over"),
            ("outcome", rotation.incoming.as_str()),
            ("actor", store::Actor::SYSTEM_ID),
        ];
        let is_it = |event: &crate::logs::Event| {
            (event.class.as_deref(), event.r#type.as_ref()) == (Some("api"), "recorded")
                && wanted.iter().all(|(name, want)| {
                    event
                        .fields
                        .iter()
                        .any(|(n, v)| n == name && matches!(v, crate::logs::Value::Str(s) if s == want))
                })
        };
        // The logs reach a tap on a thread of their own.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut said = Vec::new();
        while !said.iter().any(is_it) && std::time::Instant::now() < deadline {
            said.extend(tap.drain(1024));
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(said.iter().any(is_it), "{said:?}");
    }
}

#[cfg(test)]
mod worker_lifecycle_tests {
    use axum::extract::{Path, State};

    use super::secrets_delivery_tests::{answer, beat, state};
    use super::*;
    use crate::heartbeat::DirectiveAction;
    use crate::leader::api::directives::{restart_worker, shutdown_worker};
    use crate::leader::api::forget::{remove_worker, revoke_worker};

    fn heard(state: &AppState) {
        state.store.store_worker_credential("w1", "hash-w1").unwrap();
    }

    fn accepting(took: Option<&str>) -> HeartbeatRequest {
        HeartbeatRequest {
            accepts: vec![DirectiveAction::Restart, DirectiveAction::Shutdown],
            took: took.map(str::to_string),
            ..beat("g", Vec::new())
        }
    }

    #[tokio::test]
    async fn a_restart_rides_every_answer_until_the_worker_takes_it() {
        let state = state("lifecycle-restart");
        heard(&state);
        assert!(answer(&state, accepting(None)).await.directive.is_none());
        assert!(
            restart_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
        let sent = answer(&state, accepting(None)).await.directive.expect("asked");
        assert_eq!(sent.action, DirectiveAction::Restart);
        assert_eq!(answer(&state, accepting(None)).await.directive, Some(sent.clone()));
        assert!(answer(&state, accepting(Some(&sent.id))).await.directive.is_none());
    }

    #[tokio::test]
    async fn a_worker_that_has_not_said_it_shuts_down_is_not_asked_to() {
        let state = state("lifecycle-older");
        heard(&state);
        answer(&state, beat("g", Vec::new())).await;
        assert!(
            !shutdown_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
    }

    #[tokio::test]
    async fn a_revoked_worker_is_removed_without_waiting_out_its_last_heartbeat() {
        let state = state("lifecycle-remove-revoked");
        heard(&state);
        answer(&state, accepting(None)).await;
        assert!(
            revoke_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
        assert!(
            state.registry.heartbeating("w1", heartbeat_window()),
            "its last beat is still recent"
        );
        assert!(
            remove_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
        assert!(state.store.list_worker_credentials().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_worker_is_removed_only_once_it_stops_heartbeating_and_its_id_stays_refused() {
        let state = state("lifecycle-remove");
        heard(&state);
        answer(&state, accepting(None)).await;
        assert!(
            !remove_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded(),
            "a heartbeating worker is not removed"
        );
        answer(
            &state,
            HeartbeatRequest {
                stopping: true,
                ..accepting(None)
            },
        )
        .await;
        assert!(
            remove_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
        assert!(state.store.list_worker_credentials().unwrap().is_empty());
        assert!(state.registry.snapshot().is_empty());
        assert!(
            state.store.store_worker_credential("w1", "hash-again").is_err(),
            "a removed worker's id is never enrolled again"
        );
        assert!(
            state
                .store
                .get_worker_credential_by_hash("hash-w1")
                .unwrap()
                .unwrap()
                .revoked,
            "its credential is refused"
        );
    }
}

#[cfg(test)]
mod single_worker_tests {
    use crate::leader::api::worker::{AuthenticatedWorker, heartbeat, ledger};
    use axum::extract::{Extension, Json, Path, Query, State};
    use axum::http::{StatusCode, header};
    use std::sync::Arc;

    use super::secrets_delivery_tests::{beat, state};
    use super::*;
    use crate::heartbeat::{LedgerEntry, SourceKey, SourceProgress};
    use crate::leader::api::forget::revoke_worker;

    fn key() -> SourceKey {
        SourceKey {
            source: "logs".to_string(),
            place: "bucket/prefix".to_string(),
        }
    }

    /// A source is read where the deployed commit, `main`'s head, or a commit a worker still runs reads it, and no
    /// other place's progress is kept for it.
    #[test]
    fn a_source_is_read_where_a_kept_bundle_reads_it() {
        let data = std::env::temp_dir().join(format!("smeltr-read-sources-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data);
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let read_at = |prefix: &str| {
            let head = git::main_head(&repo).unwrap();
            let edits = [
                ("groups/g/system.json".to_string(), br#"{"version":1}"#.to_vec()),
                (
                    "groups/g/sources.json".to_string(),
                    format!(r#"[{{"id":"s1","type":"s3List","bucket":"logs","prefix":"{prefix}"}}]"#).into_bytes(),
                ),
            ]
            .map(|(path, content)| git::FileEdit {
                path,
                content: Some(content),
            });
            match git::commit_edits(
                &repo,
                git::MAIN_BRANCH,
                &head,
                Some(&head),
                &edits,
                "read",
                &store::Actor::system(),
            )
            .unwrap()
            {
                git::Committed::At(commit) => commit,
                _ => panic!("the bundle did not land"),
            }
        };
        let older = read_at("a/");
        let newer = read_at("b/");
        git::deploy_commit(&data, &newer, &store::Actor::system()).unwrap();
        let at = |prefix: &str| {
            (
                "g".to_string(),
                SourceKey {
                    source: "s1".to_string(),
                    place: format!("s3://logs/{prefix}"),
                },
            )
        };

        let read = read_sources(&data, &Default::default()).unwrap();
        assert_eq!(read.single, [at("b/")].into());
        assert_eq!(read.all, Some([("g".to_string(), "s1".to_string())].into()));
        // A worker of a group no commit has a bundle for runs an empty deployment.
        let running = [("g".to_string(), older), ("unauthored".to_string(), newer)].into();
        assert_eq!(
            read_sources(&data, &running).unwrap().single,
            [at("a/"), at("b/")].into()
        );
        // A source whose settings have an error does not say where it reads.
        let refused = [("g".to_string(), read_at(r#"c/","framing":"fixed"#))].into();
        assert!(
            (read_sources(&data, &refused).err())
                .is_some_and(|why| why.starts_with("source ") && why.contains("group g ")),
            "its progress is kept until it is fixed"
        );
        let unreadable = [("g".to_string(), "0".repeat(40))].into();
        assert!(
            read_sources(&data, &unreadable).is_err(),
            "a running bundle that cannot be read may read anything, so no progress may be forgotten"
        );
    }

    async fn answer_as(state: &AppState, worker: &str, req: HeartbeatRequest) -> crate::heartbeat::HeartbeatResponse {
        heartbeat(
            State(state.clone()),
            Extension(AuthenticatedWorker(worker.to_string())),
            Extension(store::WorkerKind::Permanent),
            Json(HeartbeatRequest {
                worker_id: worker.to_string(),
                ..req
            }),
        )
        .await
        .expect("the heartbeat is answered")
        .0
    }

    async fn fetch(state: &AppState, worker: &str) -> (StatusCode, Option<String>, String) {
        let response = ledger(
            State(state.clone()),
            Extension(AuthenticatedWorker(worker.to_string())),
            Query(key()),
        )
        .await;
        let status = response.status();
        let kind = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap().to_string());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, kind, String::from_utf8(body.to_vec()).unwrap())
    }

    /// The assigned worker alone can fetch its source's ledger.
    #[tokio::test]
    async fn the_assigned_worker_fetches_its_ledger_and_nobody_else_does() {
        let state = state("ledger-route");
        let entries: Vec<LedgerEntry> = (0..LEDGER_PAGE + 2)
            .map(|i| LedgerEntry {
                item: format!("obj-{i:05}"),
                entry: format!("etag-{i}"),
            })
            .collect();
        let first = answer_as(
            &state,
            "w1",
            HeartbeatRequest {
                single_worker: vec![key()],
                ..beat("g", vec![])
            },
        )
        .await;
        assert_eq!(first.assignments.len(), 1);
        assert_eq!(first.assignments[0].cursor, None);

        answer_as(
            &state,
            "w1",
            HeartbeatRequest {
                single_worker: vec![key()],
                progress: vec![SourceProgress {
                    key: key(),
                    progress: crate::io::Progress {
                        cursor: None,
                        added: entries.clone(),
                        removed: Vec::new(),
                    },
                }],
                ..beat("g", vec![])
            },
        )
        .await;

        let (status, kind, body) = fetch(&state, "w1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(kind.as_deref(), Some("application/x-ndjson"));
        let fetched: Vec<LedgerEntry> = body.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(fetched, entries, "every page, in item order");

        let other = answer_as(
            &state,
            "w2",
            HeartbeatRequest {
                single_worker: vec![key()],
                ..beat("g", vec![])
            },
        )
        .await;
        assert!(
            other.assignments.is_empty(),
            "the source stays with its live assigned worker"
        );
        assert_eq!(fetch(&state, "w2").await.0, StatusCode::NOT_FOUND);
    }

    /// A beat whose progress cannot be recorded is refused, so the worker keeps it and sends it again.
    #[tokio::test]
    async fn a_beat_the_store_cannot_settle_is_refused() {
        let state = AppState {
            store: Arc::new(assignments::store_without_assignments("refused")),
            ..state("holds-refused")
        };
        let refused = heartbeat(
            State(state),
            Extension(AuthenticatedWorker("w1".to_string())),
            Extension(store::WorkerKind::Permanent),
            Json(HeartbeatRequest {
                single_worker: vec![key()],
                ..beat("g", vec![])
            }),
        )
        .await;
        assert_eq!(
            refused.err().map(|(status, _)| status),
            Some(StatusCode::SERVICE_UNAVAILABLE)
        );
    }

    /// A revoked assigned worker frees its sources at once: it will never report their progress again.
    #[tokio::test]
    async fn revoking_the_assigned_worker_frees_its_sources() {
        let state = state("ledger-revoked");
        state.store.store_worker_credential("w1", "hash-w1").unwrap();
        let runs = || HeartbeatRequest {
            single_worker: vec![key()],
            ..beat("g", vec![])
        };
        assert_eq!(answer_as(&state, "w1", runs()).await.assignments.len(), 1);
        assert!(answer_as(&state, "w2", runs()).await.assignments.is_empty());
        assert!(
            revoke_worker(State(state.clone()), None, Path("w1".to_string()))
                .await
                .succeeded()
        );
        assert_eq!(answer_as(&state, "w2", runs()).await.assignments.len(), 1);
        assert_eq!(fetch(&state, "w1").await.0, StatusCode::NOT_FOUND);
    }
}
