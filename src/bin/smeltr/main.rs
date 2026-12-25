//! `smeltr`, the product's only binary (`smeltr-demo` is the website demo's, and ships in no release). Both roles
//! are compiled into it and each is enabled by its own flag: `[leader] enabled` and `[worker] enabled`. A process
//! with neither refuses to start; one with both runs a leader and a worker that reports to it.
//!
//! The leader serves everything on one port: the admin and worker API (`smeltr::leader`), the GUI and its config API,
//! and the preview and capture endpoints.

mod service;

use smeltr::config_file;
use smeltr::core::time::now_millis;
use smeltr::leader::api::{self, gate};
use smeltr::leader::sessions;

// -- leader tier -------------------------------------------------------

/// The name the worker inside this process calls its leader by, where this process runs one.
///
/// A certificate that does not serve this name is one that leaves that worker unable to reach the leader hosting
/// it, however well it serves every browser. `None` when no worker runs here, or when the operator pointed it at
/// a leader elsewhere -- this leader's certificate says nothing about how a worker reaches that one.
///
/// An address written out is read rather than taken as elsewhere: a `leader_url` naming this leader's own port, on
/// loopback or by a name of `origin_hosts`, is the same leader, spelled out, and a certificate that does not serve the
/// name in it cuts this worker off exactly as one that does not serve `127.0.0.1` would.
fn embedded_worker_reaches_us_at(origin_hosts: &[String]) -> Option<String> {
    if !smeltr::startup_config::worker_enabled() {
        return None;
    }
    match smeltr::startup_config::leader_url() {
        Some(url) => smeltr::startup_config::names_this_leader(
            &url,
            smeltr::startup_config::gui_port(),
            &smeltr::startup_config::leader_certificate_names(origin_hosts),
        )
        .then(|| smeltr::startup_config::leader_url_host(&url))
        .flatten(),
        None => Some(reached_at(&smeltr::startup_config::gui_bind()).to_string()),
    }
}

/// The address the worker inside this process reaches its leader at when no `leader_url` names one: the one `bind`
/// listens on, or loopback of the same family when it listens on every address. A bind that does not parse never
/// gets this far, since `run_leader` refuses it first.
fn reached_at(bind: &str) -> std::net::IpAddr {
    match bind.parse() {
        Ok(std::net::IpAddr::V6(v6)) if v6.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
        Ok(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
        Ok(ip) => ip,
        Err(_) => std::net::Ipv4Addr::LOCALHOST.into(),
    }
}

/// The certificate the leader serves, and the authority a worker verifies it against (`leader::tls`). TLS off
/// serves plain HTTP for a deployment that terminates TLS in front of this process.
async fn leader_tls_config(
    data_dir: &std::path::Path,
    origin_hosts: &[String],
) -> Option<(std::sync::Arc<smeltr::leader::resolver::Resolver>, Vec<u8>)> {
    if !smeltr::startup_config::leader_tls_enabled() {
        return None;
    }

    let tls_dir = data_dir.join("tls");
    let materials = smeltr::leader::tls::ensure(
        &tls_dir,
        smeltr::startup_config::leader_certificate_names(origin_hosts),
        smeltr::startup_config::leader_ca_validity(),
        &embedded_worker_reaches_us_at(origin_hosts)
            .into_iter()
            .collect::<Vec<_>>(),
    )
    .unwrap_or_else(|e| {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    });

    if materials.authority_created {
        tracing::info!(
            name: "authority_created", target: "certificates",
            path = %tls_dir.join(smeltr::leader::tls::CA_CERT).display(),
            "created this leader's certificate authority: copy this file into every worker's bootstrap config, \
             and trust it in any browser that opens this leader. It is what says a leader really is this one; \
             the certificate issued under it is the entry \"leader\" in the certificate list"
        );
    }

    // The state of the disk this socket is built from, read before it is built and handed over after. `ensure`
    // above replaced what is served, so until this says so the two have parted -- which at a start is exactly
    // true, there being no socket at all until the line between these two.
    let generation = smeltr::leader::tls::disk_generation(&tls_dir);
    let resolver = smeltr::leader::tls::to_serve(&tls_dir)
        .and_then(|(_, chain, key)| smeltr::leader::resolver::Resolver::load(&chain, &key))
        .unwrap_or_else(|e| {
            eprintln!("smeltr: refusing to start -- {e}");
            std::process::exit(1);
        });
    // Where the entry named could not be served under its own root, the two stay parted.
    if smeltr::leader::tls::start_agrees(&tls_dir) {
        smeltr::leader::tls::socket_took(&tls_dir, generation);
    }
    Some((resolver, materials.ca_pem))
}

/// The leader's authority certificate, where a worker was given one out of band. `None` leaves the platform's own
/// roots in place, which is what a leader on plain HTTP or behind a proxy needs.
fn read_leader_ca() -> Option<Vec<u8>> {
    smeltr::startup_config::leader_ca_path()
        .map(|path| std::fs::read(&path).unwrap_or_else(|e| panic!("reading SMELTR_LEADER_CA ({path}): {e}")))
}

/// Runs this leader's own worker on its own thread, talking to a leader over the same API an external worker uses.
/// Only the enrollment code is minted directly.
fn spawn_embedded_worker(
    store: std::sync::Arc<smeltr::leader::store::Store>,
    data_dir: &std::path::Path,
    leader_url: String,
    leader_ca_pem: Option<Vec<u8>>,
    leader_authority_dir: Option<std::path::PathBuf>,
) {
    let group_id = smeltr::startup_config::worker_group();

    // A group id no worker could use is one this worker could never run: refused before it ever tries to enroll.
    if let Err(e) = smeltr::leader::git::group_subtree(&group_id) {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }

    // Under the leader's own data directory: this worker's id and credential are the leader's to keep.
    let state_dir = data_dir.join("worker");

    // Only when there is nothing to enroll with. Minting on every start would leave a live enrollment code behind at
    // each one, outstanding on the Workers page and never spendable by anybody.
    let code = smeltr::worker::enroll::needs_an_enrollment_code(&state_dir)
        .then(|| mint_embedded_enrollment_code(&store, &group_id, &smeltr::leader::tls::dir_of(data_dir)));

    smeltr::sync::spawn("smeltr-worker", move || {
        start_worker(
            leader_url,
            leader_ca_pem,
            leader_authority_dir,
            group_id,
            state_dir,
            code,
            true,
        )
    })
    .expect("start the worker's thread");
}

/// An enrollment code for the worker inside this process.
///
/// Names the authority this leader signs under, like every other enrollment code. The worker inside this process is
/// handed that authority out of band and never reads the field -- but the leader does, everywhere it decides whether an
/// enrollment code still brings a worker in, and an enrollment code naming nothing is one it would have to make an
/// exception for.
fn mint_embedded_enrollment_code(
    store: &std::sync::Arc<smeltr::leader::store::Store>,
    group_id: &str,
    tls_dir: &std::path::Path,
) -> String {
    let fingerprint = smeltr::leader::enrollment_codes::Presenting::read(tls_dir)
        .mints_against()
        .to_string();
    let secret = smeltr::leader::auth::generate_secret();
    let now_ms = now_millis();
    store
        .create_enrollment_code(&smeltr::leader::store::NewEnrollmentCode {
            id: format!("ec_embedded_{now_ms}"),
            code_hash: smeltr::leader::auth::hash_secret(&secret),
            fingerprint: fingerprint.clone(),
            group_id: group_id.to_string(),
            minted_by: smeltr::leader::store::Actor::SYSTEM_ID.to_string(),
            minted_at: now_ms,
            // It is spent within the second, on this thread. A window is what an operator needs to walk to a
            // machine, and there is no walk.
            expires_at: Some(now_ms + 60 * 60 * 1000),
            max_uses: Some(1),
            // It lives in the leader's own data directory, so a restart brings it back as itself.
            kind: smeltr::leader::store::WorkerKind::Permanent,
        })
        .expect("mint an enrollment code for this leader's own worker");
    smeltr::enrollment_code::EnrollmentCode {
        authority: match fingerprint.as_str() {
            "" => smeltr::enrollment_code::Authority::System,
            fingerprint => smeltr::enrollment_code::Authority::Pinned(fingerprint.to_string()),
        },
        secret: smeltr::leader::secrets::Secret::from(secret),
    }
    .to_string()
}

/// Runs this process's worker and never returns. Both ways in end here; what differs is only where the group, the
/// state directory and the first credential come from.
///
/// Every refusal is made before the line that says a worker is starting, so a rejected setting never reads as a crash
/// -- which is what lets the embedded caller run this on a thread of its own.
fn start_worker(
    leader_url: String,
    leader_ca_pem: Option<Vec<u8>>,
    leader_authority_dir: Option<std::path::PathBuf>,
    group_id: String,
    state_dir: std::path::PathBuf,
    enrollment_code: Option<String>,
    in_leader: bool,
) -> ! {
    use smeltr::startup_config as cfg;

    // The check `content_id` and `load_group_dir` make of every commit, made once here instead: an id they refuse
    // leaves this worker with nothing it could ever run.
    if let Err(e) = smeltr::config_file::group_subtree(&group_id) {
        // Printed rather than recorded, here and at every other `refusing to start`: a path about to exit has
        // nothing to gain from a buffer it will not outlive (design doc, Observability).
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }
    // After the first run the credential under `state_dir` is what authenticates this worker, and a value left
    // behind in a unit file -- redacted, rotated, or minted by a leader of a newer age -- is not a reason to refuse
    // to start something already enrolled. It is kept, unread, for the worker to enroll again with if its leader
    // ever forgets it.
    let needs_an_enrollment_code = smeltr::worker::enroll::needs_an_enrollment_code(&state_dir);
    if enrollment_code.is_none() && needs_an_enrollment_code {
        eprintln!(
            "smeltr: refusing to start -- this worker has never enrolled ({} holds no \
             credential) and no enrollment code is configured. Mint one on the leader's Workers page \
             and set SMELTR_WORKER_ENROLLMENT_CODE, or `[worker] enrollment_code` in smeltr.toml. It is needed \
             only on this worker's first run.",
            state_dir.display()
        );
        std::process::exit(1);
    }
    // An enrollment code that cannot be read is refused here rather than at the moment it would be spent, so a worker
    // never starts on a value that was never going to work.
    if let Some(Err(e)) = enrollment_code
        .as_ref()
        .filter(|_| needs_an_enrollment_code)
        .map(|value| value.parse::<smeltr::enrollment_code::EnrollmentCode>())
    {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }
    // Every setting here can refuse, so all are read before anything says a worker is starting.
    cfg::worker_listen_address();
    let thread_limit = cfg::worker_thread_limit();
    let memory = smeltr::worker::deploy::memory_to_fit().unwrap_or_else(|| {
        eprintln!(
            "smeltr: refusing to start -- this worker cannot read its container's memory limit or its host's \
             memory; set worker.runtime.memory"
        );
        std::process::exit(1);
    });
    let memory_weights = cfg::worker_memory_weights();
    let stop_after_unreachable_secs = cfg::worker_stop_after_unreachable_secs();
    let exit_after_blocked_secs = cfg::worker_exit_after_blocked_secs();
    let leader_trust_public = cfg::leader_trust_public();
    let metrics_endpoint = smeltr::worker::metrics_endpoint::open().unwrap_or_else(|e| {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    });

    let describe = if in_leader { "an embedded worker" } else { "worker" };
    tracing::info!(name: "starting", target: "processes", role = %describe, group = %group_id, "starting a worker");
    smeltr::worker::run_worker(smeltr::worker::WorkerConfig {
        leader_url,
        leader_ca_pem,
        leader_trust_public,
        leader_authority_dir,
        group_id,
        thread_limit,
        memory,
        memory_weights,
        state_dir,
        enrollment_code,
        stop_after_unreachable_secs,
        exit_after_blocked_secs,
        in_leader,
        metrics_endpoint,
    });
    smeltr::logs::stop();
    std::process::exit(0);
}

/// The leader's routes and TLS config.
struct LeaderSetup {
    tls: Option<(std::sync::Arc<smeltr::leader::resolver::Resolver>, Vec<u8>)>,
    /// What the certificates page needs to finish a rotation while somebody watches it. The heartbeat is where
    /// the evidence arrives; this is where a leader with nothing beating still has a reason to look.
    leader: smeltr::leader::AppState,
}

async fn setup_leader(
    port: u16,
    auth: gate::Auth,
    store: std::sync::Arc<smeltr::leader::store::Store>,
    registry: smeltr::leader::registry::Registry,
) -> LeaderSetup {
    use std::sync::Arc;

    let data_dir = smeltr::startup_config::leader_data_dir();
    std::fs::create_dir_all(&data_dir).expect("create leader data directory");
    // Absolute: `leader::git` runs from a different cwd. Portable: git refuses a Windows verbatim path.
    let data_dir =
        smeltr::paths::canonicalize_portable(&data_dir).expect("resolve leader data directory to an absolute path");

    // Before the first sync: gix's curl reads the roots its fetch from the remote trusts only from this file.
    smeltr::io::trust::write_pem_file(
        smeltr::io::trust::public(),
        &smeltr::leader::remote::roots_path(&data_dir),
    )
    .expect("write the roots the remote's fetch trusts");

    // Before TLS: a certificate the leader serves from the list is read from it.
    smeltr::leader::tls::read_list(&smeltr::leader::tls::dir_of(&data_dir), store.clone());
    let hosts = origin_hosts(&auth.origin);
    let tls = leader_tls_config(&data_dir, &hosts).await;
    let state = smeltr::leader::AppState {
        store: store.clone(),
        registry: Arc::new(registry),
        captures: Arc::new(smeltr::leader::capture::Captures::default()),
        data_dir: data_dir.clone(),
        entitlements: Arc::new(smeltr::leader::Entitlements::default()),
        verify_limiter: Arc::new(smeltr::leader::VerifyLimiter::default()),
        expiries: Default::default(),
        throughput: Default::default(),
        deploy_checks: Default::default(),
        origin_hosts: hosts,
        remote: Default::default(),
        updates: Default::default(),
        alerts: Default::default(),
        directives: Default::default(),
        log_levels: Default::default(),
    };
    state.deploy_checks.set_runner(Arc::new(api::test::failing_at));
    smeltr::leader::log_levels::keep_stored(&state).await;
    smeltr::sync::keep_running("git-sync", {
        let state = state.clone();
        move || smeltr::leader::remote::poll(state.clone())
    });
    smeltr::sync::keep_running("update-check", {
        let state = state.clone();
        move || smeltr::leader::updates::poll(state.clone())
    });
    smeltr::sync::keep_running("alerts", {
        let state = state.clone();
        move || smeltr::leader::alerts::run(state.clone())
    });
    smeltr::sync::keep_running("housekeeping", {
        let state = state.clone();
        move || smeltr::leader::housekeeping::run(state.clone())
    });
    smeltr::sync::keep_running("git-push", {
        let state = state.clone();
        move || smeltr::leader::remote::push_saves(state.clone())
    });
    // Without a worker in this process, what the leader's threads did not raise is the leader's too.
    if !smeltr::startup_config::worker_enabled() {
        smeltr::logs::runs_no_worker();
    }
    smeltr::sync::keep_running("leader-logs", {
        let state = state.clone();
        move || smeltr::leader::series::keep_own_logs(state.clone())
    });

    // A cutover changes the files and then withdraws the enrollment codes that named the root it retired. A process
    // that stopped between the two came back to a finished cutover with no rotation left to notice it, so the same
    // withdrawal runs here -- where it is the whole answer rather than the second half of one.
    if tls.is_some() {
        smeltr::leader::enrollment_codes::withdraw_off_authority(&state, &smeltr::leader::store::Actor::system()).await;
    }

    if smeltr::startup_config::worker_enabled() {
        // Its own address unless the operator named another leader -- and the authority has to follow the address,
        // since this leader's own authority says nothing about somebody else's. An address written out that names
        // this leader's own port, on loopback or by a name its certificate serves, is this leader, and gets the trust
        // of leaving it unset rather than the trust of somewhere else.
        let configured = smeltr::startup_config::leader_url();
        let names = smeltr::startup_config::leader_certificate_names(&state.origin_hosts);
        let here = configured
            .as_deref()
            .is_none_or(|url| smeltr::startup_config::names_this_leader(url, port, &names));
        let scheme = if tls.is_some() { "https" } else { "http" };
        let leader_url = configured.unwrap_or_else(|| {
            let at = std::net::SocketAddr::new(reached_at(&smeltr::startup_config::gui_bind()), port);
            format!("{scheme}://{at}")
        });
        // An operator who named an authority file manages it themselves and it is never quietly replaced, so
        // following this leader's own replacements is for the worker that was given nothing.
        let (leader_ca_pem, authority_dir) = match (here, read_leader_ca()) {
            (_, Some(named)) => (Some(named), None),
            // This worker's leader is this process, so the certificate it verifies against can be replaced under
            // it. Where that leader keeps it is what lets the worker read the new one for itself.
            (true, None) => (
                tls.as_ref().map(|(_, ca_pem)| ca_pem.clone()),
                tls.is_some().then(|| smeltr::leader::tls::dir_of(&data_dir)),
            ),
            (false, None) => (None, None),
        };
        spawn_embedded_worker(store, &data_dir, leader_url, leader_ca_pem, authority_dir);
    }

    LeaderSetup { tls, leader: state }
}

// -- startup config file ---------------------------------------------------
//
// `smeltr.toml` (or `SMELTR_CONFIG_FILE`), optional. It backfills env
// vars that are not already set (`startup_config`). Every section is
// applied; the role decides which does anything. `smeltr.example.toml`
// documents the fields.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    log_level: Option<String>,
    #[serde(default)]
    leader: LeaderFileConfig,
    #[serde(default)]
    worker: WorkerFileConfig,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerFileConfig {
    /// Whether this process runs a worker at all. Everything below is read only when it does.
    enabled: Option<bool>,
    /// The group this worker serves. Required whenever it is enabled.
    group: Option<String>,
    /// The availability zone this worker runs in.
    zone: Option<String>,
    /// The address every receiver this worker runs listens on.
    listen_address: Option<String>,
    /// The enrollment code a worker spends for a credential on its first run.
    enrollment_code: Option<String>,
    #[serde(default)]
    leader: WorkerLeaderFileConfig,
    #[serde(default)]
    storage: WorkerStorageFileConfig,
    #[serde(default)]
    runtime: WorkerRuntimeFileConfig,
    #[serde(default)]
    heartbeat: WorkerHeartbeatFileConfig,
    #[serde(default)]
    metrics_endpoint: WorkerMetricsEndpointFileConfig,
    /// Read and ignored, so an upgrade does not stop a worker over a line it no longer needs.
    enroll_code: Option<String>,
}

/// The leader this worker reports to. Required unless `[leader] enabled`, whose address a worker takes by default.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerLeaderFileConfig {
    url: Option<String>,
    ca: Option<String>,
    trust_public: Option<bool>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerStorageFileConfig {
    state_dir: Option<String>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerRuntimeFileConfig {
    thread_limit: Option<usize>,
    memory: Option<String>,
    sources_weight: Option<f64>,
    destinations_weight: Option<f64>,
    maintenance_weight: Option<f64>,
    // -1 is never, as for `stop_after_unreachable_secs`.
    exit_after_blocked_secs: Option<i64>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerHeartbeatFileConfig {
    /// Read and ignored, so an upgrade does not stop a worker over a line it no longer needs: the leader sets the
    /// pace.
    interval_ms: Option<u64>,
    // -1 is never, as the example file shows; `startup_config` refuses other negatives.
    stop_after_unreachable_secs: Option<i64>,
}

/// The port a worker serves its metrics on for Prometheus. See `startup_config::worker_metrics_endpoint_enabled`.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerMetricsEndpointFileConfig {
    enabled: Option<bool>,
    port: Option<u16>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    client_ca: Option<String>,
    user: Option<String>,
    password: Option<String>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderFileConfig {
    /// Whether this process runs a leader at all. Everything below is read only when it does.
    enabled: Option<bool>,
    /// Whether this start regenerates the built-in administrator's password. See `startup_config::recover_admin`.
    recover_admin: Option<bool>,
    #[serde(default)]
    http: LeaderHttpFileConfig,
    #[serde(default)]
    tls: LeaderTlsFileConfig,
    #[serde(default)]
    storage: LeaderStorageFileConfig,
    #[serde(default)]
    secrets: LeaderSecretsFileConfig,
    #[serde(default)]
    lookups: LeaderLookupsFileConfig,
    #[serde(default)]
    heartbeat: LeaderHeartbeatFileConfig,
}

/// How often every worker reports to this leader. See `startup_config::leader_heartbeat_interval`.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderHeartbeatFileConfig {
    interval_ms: Option<u64>,
}

/// The port the leader's GUI and both APIs listen on, and the address a browser reaches it under.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderHttpFileConfig {
    port: Option<u16>,
    bind: Option<String>,
    public_origin: Option<String>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderTlsFileConfig {
    enabled: Option<bool>,
    #[serde(default)]
    extra_san: Vec<String>,
    /// How long the certificate authority created on this leader's first start lives, written the way an operator
    /// writes a duration. See `leader::tls`.
    ca_validity: Option<String>,
    acme_http_port: Option<u16>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderStorageFileConfig {
    data_dir: Option<String>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderSecretsFileConfig {
    key: Option<String>,
    versions: Option<i64>,
}

#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaderLookupsFileConfig {
    versions: Option<i64>,
}

/// The listen address. Pure, so the decision is testable without a socket.
///
/// Every bind is allowed: every operator route requires a session, whatever this binds.
fn resolve_listen_addr(bind: &str, port: u16) -> Result<std::net::SocketAddr, String> {
    let ip: std::net::IpAddr = bind
        .parse()
        .map_err(|_| format!("SMELTR_GUI_BIND: {bind:?} is not a valid IP address"))?;
    Ok(std::net::SocketAddr::new(ip, port))
}

/// The session deadlines this leader starts with: whatever the store holds, or the built-in defaults for a
/// leader that has never had them set. Admin -> System -> Sessions (or `PUT /api/settings/sessions`) is the only
/// way to change them.
fn resolve_lifetimes(store: &smeltr::leader::store::Store) -> sessions::Lifetimes {
    match sessions::Lifetimes::read(store) {
        Ok(lifetimes) => lifetimes,
        Err(e) => {
            // Carrying on with the defaults beats refusing to start, which would be a leader nobody can reach in
            // order to fix it.
            eprintln!("smeltr: {e}. Using the defaults until it is corrected.");
            sessions::Lifetimes::default()
        }
    }
}

/// The origin a browser reaches this leader at.
///
/// Configured, or derived from the TLS setting and the bind address. The derivation is right for a laptop and for
/// a leader serving its own certificate, and cannot be right for one behind a proxy: the proxy's name is not
/// something this process can observe. So a deployment that terminates TLS elsewhere has to say, and one that
/// would otherwise be told to send cookies over plain HTTP across a network is refused rather than guessed at.
///
/// A leader whose bind reaches loopback is also reached at `localhost` and `127.0.0.1`, the names its certificate
/// always carries for the worker inside the process; a browser on its machine is as likely to be pointed at one
/// as the other. It is reached there on its bind port, and on the port of each configured origin, which is the
/// port a container publishes the bind port as. Both names are accepted on those ports as aliases when the origin
/// is derived, because nothing says which name to expect, and when it is configured and the leader serves its own
/// TLS, because a browser reaching it directly is on the leader's own page under either name. Every configured
/// origin must be https then, as a browser reaching it directly has no other scheme to use. A configured origin
/// with TLS off accepts exactly what it lists: its cookie is Secure when the origins are https, so a plain
/// loopback alias would carry nothing. A bind that does not reach loopback gets no alias, because no browser
/// reaches it there.
///
/// Pure, for the same reason as above.
fn resolve_origin(configured: Option<&str>, bind: &str, port: u16, tls: bool) -> Result<gate::Origin, String> {
    let ip: std::net::IpAddr = bind
        .parse()
        .map_err(|_| format!("SMELTR_GUI_BIND: {bind:?} is not a valid IP address"))?;
    let mut origin = match configured {
        Some(configured) => configured_origin(configured, tls)?,
        None => derived_origin(ip, port, tls)?,
    };
    let reaches_loopback = ip.is_loopback() || ip.is_unspecified();
    if reaches_loopback && (configured.is_none() || tls) {
        let scheme = if origin.secure { "https" } else { "http" };
        // A bind of `::` is reached at `[::1]` too, which is where the worker inside this process calls it
        // (`reached_at`), so its certificate has to carry that name as well.
        let v6_loopback = (ip.is_ipv6() && ip.is_unspecified()).then(|| format!("[{}]", reached_at(bind)));
        let ports: Vec<u16> = std::iter::once(port)
            .chain(
                std::iter::once(&origin.value)
                    .chain(&origin.aliases)
                    .map(|o| origin_port(o, if origin.secure { 443 } else { 80 })),
            )
            .collect();
        let loopback = smeltr::startup_config::LOOPBACK_NAMES.into_iter().map(str::to_string);
        for host in loopback.chain(v6_loopback) {
            for &port in &ports {
                let alias = origin_url(scheme, &host, port);
                if !origin.accepts(&alias) {
                    origin.aliases.push(alias);
                }
            }
        }
    }
    Ok(origin)
}

/// The origins `SMELTR_PUBLIC_ORIGIN` lists: the first is the value, the rest its aliases, all one scheme.
fn configured_origin(configured: &str, tls: bool) -> Result<gate::Origin, String> {
    let mut origins = configured.split(',').map(str::trim);
    let Some(first) = origins.next().filter(|s| !s.is_empty()) else {
        return Err("SMELTR_PUBLIC_ORIGIN is set but names no origin.".to_string());
    };
    let (value, secure) = parse_configured_origin(first)?;
    let mut aliases = Vec::new();
    for entry in origins {
        if entry.is_empty() {
            continue;
        }
        let (alias, alias_secure) = parse_configured_origin(entry)?;
        if alias_secure != secure {
            return Err(format!(
                "SMELTR_PUBLIC_ORIGIN: {first:?} and {entry:?} disagree on http vs https. Every origin listed \
                 for one leader shares one answer to whether its cookie is encrypted in transit."
            ));
        }
        aliases.push(alias);
    }
    // This leader's own socket speaks TLS or it does not; a browser reaching it directly has no third
    // option. A plain-HTTP origin here is not the proxy case -- that leader runs with SMELTR_LEADER_TLS off
    // -- it is a configuration that named the wrong scheme for what this process actually serves.
    if tls && !secure {
        return Err(format!(
            "SMELTR_PUBLIC_ORIGIN: {first:?} is plain HTTP, but this leader serves its own HTTPS \
             (SMELTR_LEADER_TLS is on). A browser reaches it at https, not http -- turn SMELTR_LEADER_TLS off \
             if a proxy in front terminates it instead."
        ));
    }
    // A configured https origin on a leader serving plain HTTP is one a proxy terminates TLS for.
    let proxied = secure && !tls;
    Ok(gate::Origin {
        value,
        aliases,
        secure,
        proxied,
    })
}

/// The origin the bind address and TLS setting imply, with no `SMELTR_PUBLIC_ORIGIN` to say otherwise.
fn derived_origin(ip: std::net::IpAddr, port: u16, tls: bool) -> Result<gate::Origin, String> {
    if !tls && !ip.is_loopback() {
        return Err(format!(
            "SMELTR_LEADER_TLS is off and this leader binds {ip}, so it cannot know what origin a browser \
             reaches it at and cannot promise a session cookie is encrypted in transit. Set \
             SMELTR_PUBLIC_ORIGIN to the https origin your proxy serves, or leave TLS on."
        ));
    }
    let scheme = if tls { "https" } else { "http" };
    // A wildcard bind is an address to listen on, never one to be reached at.
    let host = match ip {
        _ if ip.is_unspecified() => "127.0.0.1".to_string(),
        std::net::IpAddr::V6(v6) => format!("[{v6}]"),
        v4 => v4.to_string(),
    };
    Ok(gate::Origin {
        value: origin_url(scheme, &host, port),
        aliases: Vec::new(),
        secure: tls,
        proxied: false,
    })
}

/// `scheme://host:port`, except a port a browser's own `Origin` header omits because it is the scheme's default
/// -- 80 for `http`, 443 for `https`. Serialized any other way, this origin would never match one a browser
/// actually sends.
fn origin_url(scheme: &str, host: &str, port: u16) -> String {
    match (scheme, port) {
        ("http", 80) | ("https", 443) => format!("{scheme}://{host}"),
        _ => format!("{scheme}://{host}:{port}"),
    }
}

/// The port in a canonical `scheme://host[:port]` origin. The origin names it only when it is not the scheme's
/// `default`.
fn origin_port(origin: &str, default: u16) -> u16 {
    port_of(origin.split_once("://").map_or(origin, |(_, authority)| authority)).unwrap_or(default)
}

/// The bare host in a `scheme://host[:port]` origin, discarding both -- what a certificate's SAN list needs,
/// which cares about neither.
fn origin_host(origin: &str) -> &str {
    host_of(origin.split_once("://").map_or(origin, |(_, rest)| rest))
}

/// Every host `origin` reaches this leader at. The same hosts a browser's `Origin` header is checked against, so
/// also every host this leader's own certificate has to carry, when it signs one for itself.
fn origin_hosts(origin: &gate::Origin) -> Vec<String> {
    std::iter::once(origin_host(&origin.value))
        .chain(origin.aliases.iter().map(|alias| origin_host(alias)))
        .map(str::to_string)
        .collect()
}

/// One origin out of a (possibly comma-separated) `SMELTR_PUBLIC_ORIGIN`: canonicalized the way a browser would
/// serialize it, and whether it is secure. Refuses anything that is not a bare scheme, host and port, and any
/// plain-HTTP origin that does not name this machine -- a session cookie sent under it would cross a network
/// unencrypted.
fn parse_configured_origin(origin: &str) -> Result<(String, bool), String> {
    // One trailing slash is how people write an origin and means nothing; anything further is a path, and a
    // browser would never send it, so the value could never match what it is compared against.
    let origin = origin.trim_end_matches('/');
    // An origin is a scheme, a host and optionally a port, and nothing else. A browser sends exactly that, so a
    // configured value carrying a path or a query would never equal the header and would leave every login
    // refused -- which is worse than refusing the configuration that caused it.
    let secure = match origin.split_once("://") {
        Some(("https", rest)) if is_authority(rest) => true,
        Some(("http", rest)) if is_authority(rest) => false,
        _ => {
            return Err(format!(
                "SMELTR_PUBLIC_ORIGIN: {origin:?} is not an origin. It is a scheme, a host and optionally a \
                 port, with no path, query or fragment -- \"https://leader.example.com\"."
            ));
        }
    };
    let authority = origin.split_once("://").expect("split above").1;
    // A plain-HTTP origin sends the session cookie in the clear, so it is allowed only where "the network" is one
    // machine. Anything else is a deployment that has not been told about its proxy.
    if !secure && !is_local_host(host_of(authority)) {
        return Err(format!(
            "SMELTR_PUBLIC_ORIGIN: {origin:?} is plain HTTP on a host that is not this one, so a session cookie \
             would cross a network unencrypted. Serve HTTPS, or terminate TLS in front and name that https \
             origin here."
        ));
    }
    let scheme = if secure { "https" } else { "http" };
    let default_port = if secure { 443 } else { 80 };
    // A configured origin naming the scheme's own default port is written out in full, but a browser's `Origin`
    // never carries one -- so it is canonicalized the same way a derived origin already is, or it would never
    // match what is compared against it.
    let (host, port) = match port_of(authority) {
        Some(port) => (authority.strip_suffix(&format!(":{port}")).unwrap_or(authority), port),
        None => (authority, default_port),
    };
    Ok((origin_url(scheme, host, port), secure))
}

/// The explicit port in an authority, if it names one. An IPv6 literal is bracketed, so the port is whatever
/// follows the closing bracket rather than the authority's first colon.
fn port_of(authority: &str) -> Option<u16> {
    let tail = match authority.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map(|(_, tail)| tail)?,
        None => return authority.split_once(':').and_then(|(_, port)| port.parse().ok()),
    };
    tail.strip_prefix(':').and_then(|p| p.parse().ok())
}

/// Whether `rest` is a bare authority: a host, optionally a port, and nothing after it.
fn is_authority(rest: &str) -> bool {
    !rest.is_empty() && !rest.contains(['/', '?', '#', '@', ' ']) && !host_of(rest).is_empty()
}

/// The host in an authority, without its port.
///
/// An IPv6 literal is bracketed and full of colons, so splitting on the first one answers `"["`. The brackets are
/// what say where the address ends.
fn host_of(authority: &str) -> &str {
    match authority.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map(|(host, _)| host).unwrap_or(rest),
        None => authority.split(':').next().unwrap_or(authority),
    }
}

/// Whether a host names this machine. What decides if a plain-HTTP origin is a development convenience or a
/// session cookie crossing a network in the clear.
fn is_local_host(host: &str) -> bool {
    host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn load_and_apply_config_file() {
    use smeltr::startup_config::{backfill_env, find_config_file, parse_config_file};

    let file: FileConfig = match find_config_file("smeltr.toml") {
        Some(path) => {
            tracing::info!(name: "config_loaded", target: "processes", path = %path.display(), "settings were read from a config file");
            parse_config_file(&path)
        }
        None => FileConfig::default(),
    };

    backfill_env("SMELTR_LOG_LEVEL", file.log_level);

    backfill_env("SMELTR_LEADER_ENABLED", file.leader.enabled);
    backfill_env("SMELTR_GUI_PORT", file.leader.http.port);
    backfill_env("SMELTR_GUI_BIND", file.leader.http.bind);
    backfill_env("SMELTR_PUBLIC_ORIGIN", file.leader.http.public_origin);
    backfill_env("SMELTR_LEADER_DATA_DIR", file.leader.storage.data_dir);
    backfill_env("SMELTR_LEADER_SECRET_KEY", file.leader.secrets.key);
    backfill_env("SMELTR_LEADER_SECRET_VERSIONS", file.leader.secrets.versions);
    backfill_env("SMELTR_LEADER_LOOKUP_VERSIONS", file.leader.lookups.versions);
    backfill_env("SMELTR_LEADER_TLS", file.leader.tls.enabled);
    backfill_env("SMELTR_LEADER_CA_VALIDITY", file.leader.tls.ca_validity);
    backfill_env("SMELTR_ACME_HTTP_PORT", file.leader.tls.acme_http_port);
    if !file.leader.tls.extra_san.is_empty() {
        backfill_env("SMELTR_LEADER_TLS_EXTRA_SAN", Some(file.leader.tls.extra_san.join(",")));
    }
    backfill_env("SMELTR_RECOVER_ADMIN", file.leader.recover_admin);
    backfill_env("SMELTR_LEADER_HEARTBEAT_INTERVAL_MS", file.leader.heartbeat.interval_ms);

    backfill_env("SMELTR_WORKER_ENABLED", file.worker.enabled);
    backfill_env("SMELTR_WORKER_GROUP", file.worker.group);
    backfill_env("SMELTR_WORKER_ZONE", file.worker.zone);
    backfill_env("SMELTR_WORKER_LISTEN_ADDRESS", file.worker.listen_address);
    backfill_env("SMELTR_LEADER_URL", file.worker.leader.url);
    backfill_env("SMELTR_LEADER_CA", file.worker.leader.ca);
    backfill_env("SMELTR_LEADER_TRUST_PUBLIC", file.worker.leader.trust_public);
    backfill_env("SMELTR_WORKER_STATE_DIR", file.worker.storage.state_dir);
    backfill_env("SMELTR_WORKER_THREAD_LIMIT", file.worker.runtime.thread_limit);
    backfill_env("SMELTR_WORKER_MEMORY", file.worker.runtime.memory);
    backfill_env("SMELTR_WORKER_SOURCES_WEIGHT", file.worker.runtime.sources_weight);
    backfill_env(
        "SMELTR_WORKER_DESTINATIONS_WEIGHT",
        file.worker.runtime.destinations_weight,
    );
    backfill_env(
        "SMELTR_WORKER_MAINTENANCE_WEIGHT",
        file.worker.runtime.maintenance_weight,
    );
    backfill_env(
        "SMELTR_WORKER_EXIT_AFTER_BLOCKED_SECS",
        file.worker.runtime.exit_after_blocked_secs,
    );
    backfill_env(
        "SMELTR_WORKER_STOP_AFTER_UNREACHABLE_SECS",
        file.worker.heartbeat.stop_after_unreachable_secs,
    );
    backfill_env("SMELTR_WORKER_ENROLLMENT_CODE", file.worker.enrollment_code);
    backfill_env(
        "SMELTR_WORKER_METRICS_ENDPOINT_ENABLED",
        file.worker.metrics_endpoint.enabled,
    );
    backfill_env("SMELTR_WORKER_METRICS_ENDPOINT_PORT", file.worker.metrics_endpoint.port);
    backfill_env(
        "SMELTR_WORKER_METRICS_ENDPOINT_TLS_CERT",
        file.worker.metrics_endpoint.tls_cert,
    );
    backfill_env(
        "SMELTR_WORKER_METRICS_ENDPOINT_TLS_KEY",
        file.worker.metrics_endpoint.tls_key,
    );
    backfill_env(
        "SMELTR_WORKER_METRICS_ENDPOINT_CLIENT_CA",
        file.worker.metrics_endpoint.client_ca,
    );
    backfill_env("SMELTR_WORKER_METRICS_ENDPOINT_USER", file.worker.metrics_endpoint.user);
    backfill_env(
        "SMELTR_WORKER_METRICS_ENDPOINT_PASSWORD",
        file.worker.metrics_endpoint.password,
    );
    if file.worker.enroll_code.is_some() {
        eprintln!(
            "smeltr: `[worker] enroll_code` does nothing and can be removed. A worker that has not enrolled yet \
             takes `[worker] enrollment_code`, minted on the leader's Workers page."
        );
    }
    if file.worker.heartbeat.interval_ms.is_some() {
        eprintln!(
            "smeltr: `[worker.heartbeat] interval_ms` does nothing and can be removed. The leader sets the \
             heartbeat interval, with `[leader.heartbeat] interval_ms`."
        );
    }
}

/// Runs the data-plane worker and never returns. Only for a worker with no leader of its own; a process that runs both
/// spawns its worker from the leader, against its own address.
fn run_as_worker() -> ! {
    use smeltr::startup_config as cfg;

    let leader_url = cfg::leader_url().unwrap_or_else(|| {
        eprintln!(
            "smeltr: refusing to start -- a worker that does not run a leader needs one to \
             report to. Set `[worker.leader] url` in smeltr.toml, or SMELTR_LEADER_URL."
        );
        std::process::exit(1);
    });

    let group_id = cfg::worker_group();

    // No warning about a missing authority here: an enrollment code carries one, and where it does not, the platform's
    // own roots are the answer rather than an omission.
    start_worker(
        leader_url,
        read_leader_ca(),
        // A worker with a leader elsewhere reads its authority from a file an operator manages, or takes what its
        // enrollment code pinned; nothing here replaces either under them.
        None,
        group_id,
        cfg::worker_state_dir(),
        cfg::worker_enrollment_code(),
        false,
    )
}

/// SIGTERM or SIGINT, in any process but a runtime. What the process runs ends first -- a worker's runtime drains,
/// commits and leaves its consumer groups -- then the log buffer empties and the process goes.
///
/// The stop runs on a thread of its own: ctrlc calls this again for the next signal only once it returns, and a
/// second signal is somebody who will not wait for the drain.
fn stop_on_signal() {
    static SIGNALED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if SIGNALED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        smeltr::logs::stop();
        std::process::exit(1);
    }
    let started = std::thread::Builder::new()
        .name("smeltr-exit".to_string())
        .spawn(exit_after_stopping);
    // A host that will not start one more thread gets the stop on this one, and a second signal waits behind it.
    if started.is_err() {
        exit_after_stopping();
    }
}

/// Never returns. Typed `()` rather than `!` so a thread can be spawned on it.
fn exit_after_stopping() {
    tracing::info!(name: "stopping", target: "processes", "Smeltr is stopping: a stop was requested");
    smeltr::worker::stop_before_exit();
    smeltr::logs::stop();
    service::stopped();
    std::process::exit(0)
}

/// Runs the leader, GUI included, and never returns.
fn run_as_leader() -> ! {
    // Every thread the leader runs on, so its logs are stored as the leader's beside a worker in this process.
    smeltr::logs::mark_leader_thread();
    tokio::runtime::Builder::new_multi_thread()
        .on_thread_start(smeltr::logs::mark_leader_thread)
        .enable_all()
        .build()
        .expect("build tokio runtime")
        .block_on(run_leader());
    smeltr::logs::stop();
    std::process::exit(0);
}

fn main() {
    service::run(start, stop_on_signal)
}

fn start() {
    // AWS-LC is the only backend this build carries, and installing it is still what makes it the one in use:
    // `ureq` and `axum-server` are both given rustls without a provider of their own, and curl's own rustls takes
    // an installed default over the one its features name, so each reaches for this when it opens its first
    // connection. Nothing configures it, so it precedes every role and every setting.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install rustls crypto provider (called exactly once, at startup)");

    // Kerberos keeps a Kafka client's ticket in memory rather than in `/tmp/krb5cc_<uid>`: the image's root is
    // read-only, a ticket on disk is a credential anyone who reads the file can use, and a file is shared by every
    // process of the account, which would trade principals with each other through it. It sets the environment, so
    // it comes before any thread; a runtime inherits the name and has a cache of its own, so it runs for one too.
    smeltr::io::kafka::cache_in_memory();

    // A runtime is neither role: it is one deployment, started by the worker that supervises it and ended when
    // that worker says so. A role is configuration here rather than an argument, so this is one more setting and
    // not a subcommand.
    //
    // Read before the service configuration, and the only thing that is: a runtime is configured by its start
    // frame and by the environment it inherited, which its supervisor resolved from that file already. Reading it
    // again would put a file an operator is part-way through editing between a worker and the deployment it was
    // told to run -- and the supervisor has stopped the previous one by then.
    let runtime_child = std::env::var(smeltr::worker::child::RUNTIME_ENV).is_ok_and(|v| !v.is_empty());

    // The only orderly stop an operator performs. A runtime drains as its supervisor's `Stop` would have it; every
    // other process ends its worker's deployment first and empties the log buffer last.
    let on_signal: fn() = if runtime_child {
        smeltr::worker::child::stop_on_signal
    } else {
        stop_on_signal
    };

    // Before any thread exists: `backfill_env` mutates the environment.
    if !runtime_child {
        load_and_apply_config_file();
        smeltr::startup_config::check_lazy_settings();
    }
    // Before any thread, as setting the environment needs; every HTTP client reads it when it builds a request.
    let own = smeltr::startup_config::leader_enabled().then(|| reached_at(&smeltr::startup_config::gui_bind()));
    smeltr::startup_config::never_proxy_this_host(own);
    // After the environment is set: `ctrlc` starts a thread, and `set_var` must run before any thread exists.
    ctrlc::set_handler(on_signal).expect("install the signal handler (called exactly once, at startup)");

    // Before either role starts, so nothing this process has to say about itself predates somewhere to say it.
    smeltr::logs::start();

    // Before any receiver opens: the soft limit is what bounds the connections they hold. The worker's runtime
    // process inherits the raised limit from its supervisor.
    if !runtime_child {
        match smeltr::io::connections::raise_open_file_limit() {
            Ok(files) => tracing::info!(
                name: "open_files", target: "processes",
                limit = ?files.limit,
                connections = files.budget,
                "the worker may hold this many files open, and its receivers this many connections"
            ),
            Err(e) => tracing::warn!(
                name: "open_files_not_raised", target: "processes",
                error = %e,
                connections = smeltr::io::connections::open_files().budget,
                "the worker could not raise its open-file limit to its hard limit, so its receivers hold fewer connections"
            ),
        }
    }

    if runtime_child {
        smeltr::worker::child::run_runtime_child();
    }

    // After `logs::start`, so it reaches the deployed logs source like everything else this process says. The
    // offer is recorded per start because that is what ties it to a time and a version, which is what is asked
    // for afterward, when the binary is no longer in front of anyone.
    //
    // A runtime records its own, under its own target: it is a separate process, and a bundle's `smeltr logs`
    // carries that process's buffer alone. This one would not reach such a pipeline at all.
    let (suites, groups) = smeltr::crypto::offered();
    tracing::info!(
        name: "offered", target: "certificates",
        suites = suites.join(", "),
        groups = groups.join(", "),
        "TLS algorithms offered"
    );

    match (
        smeltr::startup_config::leader_enabled(),
        smeltr::startup_config::worker_enabled(),
    ) {
        (false, false) => {
            eprintln!(
                "smeltr: refusing to start -- this process has no role. Set `[leader] enabled` \
                 (SMELTR_LEADER_ENABLED), `[worker] enabled` (SMELTR_WORKER_ENABLED), or both."
            );
            smeltr::logs::stop();
            std::process::exit(1);
        }
        // The leader hosts the worker when both are on, so it owns the process either way.
        (true, _) => run_as_leader(),
        (false, true) => run_as_worker(),
    }
}

/// Stop on a config repository that does not read back whole. A leader that went on would deploy from whatever of it
/// still reads; what to restore it from is the operator's call, since a git host holds `main` and pushed branches
/// but not unpushed saves, changes or the deploy log.
fn refuse_damaged_repo(
    repo: &std::path::Path,
    damage: &smeltr::leader::git::GitError,
    store: &smeltr::leader::store::Store,
) -> ! {
    let repair = match smeltr::leader::remote::configured(store) {
        Ok(Some(remote)) => format!(
            "To take {url}'s instead, move {repo} aside and start the leader again: it makes a new one, and its first \
             sync, on its poll or Sync now, deploys {url}'s main. Saves not pushed, changes and the deploy log stay only in the one moved \
             aside. Or repair it, or put a copy you know is sound in its place",
            url = remote.url,
            repo = repo.display()
        ),
        _ => format!(
            "Repair it, or put a copy you know is sound in its place, and start the leader again. {} is the only \
             copy this leader has; a git host to follow keeps another. With neither, move it aside and start the \
             leader again to begin from an empty configuration: the fleet then runs nothing until it is written \
             again",
            repo.display()
        ),
    };
    eprintln!("smeltr: refusing to start -- {damage}. {repair}.");
    std::process::exit(1);
}

/// Writes the secrets encryption key on a leader that has sealed nothing yet, so the first secret stored is sealed
/// under a key that has already been announced. A leader holding values its key cannot open says so as loudly as it
/// can, and goes on: everything but the secrets still works, and the fix is on the Secrets page.
fn check_secrets_key(store: &smeltr::leader::store::Store, path: &std::path::Path) {
    use smeltr::leader::store::KeyState;
    let standing = match store.key_standing() {
        Ok(standing) => standing,
        Err(e) => {
            eprintln!("smeltr: refusing to start -- {e}");
            std::process::exit(1);
        }
    };
    if standing.key == KeyState::Absent
        && let Err(e) = smeltr::leader::secrets::load_or_create(path)
    {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }
    if let Some(problem) = standing.problem() {
        tracing::error!(name: "key_unusable", target: "secrets", path = %path.display(), %problem, "the secrets encryption key is not usable, so secrets cannot be read or stored until it is");
    }
}

/// Make sure somebody can sign in, and say so on the console when a password was written.
///
/// Two cases, both of them the operator's first minute with this leader. A store with no account at all gets one,
/// so a fresh install is usable without a separate step. `SMELTR_RECOVER_ADMIN` regenerates the built-in
/// administrator's password, which is the way back in when nobody can sign in at all.
///
/// A generated password is printed with `eprintln!` and never through `tracing`. One log buffer serves the whole
/// process, and a deployed logs source reads it (`logs`), so on a standalone install an event raised here would
/// travel to whatever destination the fleet's pipelines deliver to and stay in an index. The console is where a
/// one-time password belongs, and it is the only place it goes.
fn admit_an_administrator(store: &smeltr::leader::store::Store) {
    use smeltr::leader::accounts;

    let announce = |what: &str, password: accounts::OneTimePassword| {
        eprintln!();
        eprintln!("smeltr: {what}");
        eprintln!("           username: {}", password.username);
        eprintln!("  one-time password: {}", password.password);
        eprintln!("It is shown once and is not recoverable. Signing in with it requires choosing a new one.");
        eprintln!();
    };

    if smeltr::startup_config::recover_admin() {
        match accounts::recover_administrator(store) {
            Ok(Ok(password)) => announce("SMELTR_RECOVER_ADMIN reset the administrator account.", password),
            Ok(Err(e)) => {
                eprintln!("smeltr: refusing to start -- SMELTR_RECOVER_ADMIN could not reset an account: {e}");
                std::process::exit(1);
            }
            Err(e) => {
                eprintln!("smeltr: refusing to start -- SMELTR_RECOVER_ADMIN could not reach the store: {e}");
                std::process::exit(1);
            }
        }
        // Set in a unit file or a compose file, it fires on every restart -- a new password each time and every
        // session signed out. Worth saying every time, because the symptom otherwise looks like the leader
        // forgetting the password that was just set.
        eprintln!("smeltr: unset SMELTR_RECOVER_ADMIN before the next restart, or it will reset the account again.");
        return;
    }

    match accounts::bootstrap_if_empty(store) {
        Ok(Some(password)) => announce("this leader had no accounts, so one was created.", password),
        Ok(None) => {}
        Err(e) => {
            eprintln!("smeltr: refusing to start -- the first administrator could not be created: {e}");
            std::process::exit(1);
        }
    }
}

async fn run_leader() {
    tracing::info!(
        name: "starting", target: "processes",
        version = smeltr::version::VERSION,
        release = smeltr::version::RELEASE,
        data_dir = %smeltr::startup_config::leader_data_dir().display(),
        "the leader is starting"
    );
    if api::assets::is_placeholder_only() {
        tracing::warn!(
            name: "gui_missing", target: "api",
            "this binary has no GUI baked in: the API works, but `/` will explain itself rather than render. \
             Build gui-frontend and rebuild."
        );
    }

    // Read before the bind, which a refusal must not hide behind.
    smeltr::startup_config::leader_heartbeat_interval();

    // Before anything below persists state -- the data directory, the account store, the bootstrap administrator
    // it may create and print a one-time password for. A bind failure (an unprivileged port 443, or the port
    // already taken) is meant to be retried after fixing the cause, and a retry that finds an administrator
    // already created, its one-time password already gone from a console nobody kept, is a leader nobody can
    // sign into short of SMELTR_RECOVER_ADMIN. Binding first means that never happens: nothing is created until
    // the socket this leader is actually going to serve is already held.
    let port = smeltr::startup_config::gui_port();
    let bind = smeltr::startup_config::gui_bind();
    let addr = resolve_listen_addr(&bind, port).unwrap_or_else(|e| {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    });
    // Before the bind: a bad origin is a refusal whatever the port, and must not hide behind a port in use.
    let origin = resolve_origin(
        smeltr::startup_config::public_origin().as_deref(),
        &bind,
        port,
        smeltr::startup_config::leader_tls_enabled(),
    )
    .unwrap_or_else(|e| {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    });
    let listener = bind_listener(addr);
    tracing::info!(
        name: "origin_set", target: "api",
        origin = %origin.value,
        aliases = ?origin.aliases,
        secure_cookies = origin.secure,
        "the origin a browser reaches this leader at"
    );

    // Before `main` is read for the first time, because reading it is what gives it its first commit: a fresh
    // install has a group before it has a worker in one. Without this the first thing a leader shows is a warning
    // about itself -- its own worker heartbeats for a group and `main` holds configuration for none.
    let data_dir = smeltr::startup_config::leader_data_dir();
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::warn!(
            name: "data_dir_not_created", target: "processes",
            path = %data_dir.display(),
            error = %e,
            "could not create the leader data directory"
        );
    }

    // Before the database is opened, which is the first thing a second leader would corrupt. Held for the life of
    // the process: dropping it is what releases the directory.
    let _data_dir_lock = match smeltr::leader::lock::acquire(&data_dir) {
        Ok(lock) => lock,
        Err(e) => {
            eprintln!("smeltr: refusing to start -- {e}");
            std::process::exit(1);
        }
    };

    // Built here rather than in `setup_leader`, because seeding the default group needs it too, and seeding has to
    // happen before `main` is read for the first time (above). The store reads the secrets encryption key per
    // operation rather than holding one, but a key file anyone can read is a startup problem: finding out when an
    // admin first stores a secret is finding out too late.
    let secret_key = smeltr::startup_config::leader_secret_key_path();
    if let Err(e) = smeltr::leader::secrets::load(&secret_key) {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }
    let store: std::sync::Arc<smeltr::leader::store::Store> = std::sync::Arc::new(
        smeltr::leader::store::Store::open(&data_dir.join("leader.db"), &secret_key).unwrap_or_else(|e| {
            eprintln!("smeltr: refusing to start -- {e}");
            std::process::exit(1);
        }),
    );

    // `open` rather than `default`: the durable registry is what makes a warning's start time survive a restart, and
    // what gives `/api/series` anything to serve. Its own file, since the series is written per heartbeat and
    // `leader.db` is for operator actions.
    let registry = smeltr::leader::registry::Registry::open(&data_dir.join("registry.db")).unwrap_or_else(|e| {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    });
    check_secrets_key(store.as_ref(), &secret_key);
    let repo = smeltr::leader::git::repo_path(&data_dir);
    if let Err(damage) = smeltr::leader::git::check_repo(&repo) {
        refuse_damaged_repo(&repo, &damage, store.as_ref());
    }
    // Removed rather than served: a worker would refuse its bytes anyway. With a git host the next sync fetches it
    // again from the host's LFS server; without one it is uploaded again.
    for (oid, removed) in smeltr::lookup::store::remove_damaged(&repo) {
        match removed {
            Ok(()) => tracing::warn!(
                name: "lookup_file_damaged", target: "deploy",
                subject = %oid,
                "a stored lookup file did not hash to its name and was removed"
            ),
            Err(e) => tracing::warn!(
                name: "lookup_file_damaged", target: "deploy",
                subject = %oid,
                error = %e,
                "a stored lookup file did not hash to its name and could not be removed"
            ),
        }
    }
    if let Err(e) = smeltr::leader::steps::upgrade_repo(&repo) {
        eprintln!("smeltr: refusing to start -- {e}");
        std::process::exit(1);
    }

    // After every store has been opened: one that refuses to start after this would take the one-time password with
    // it.
    admit_an_administrator(store.as_ref());

    let seed_group = smeltr::startup_config::worker_group();
    // A leader following a git host takes `main` from it. One seeded here would be deployed before the first sync
    // replaced it, and would run the fleet on a group with no pipelines meanwhile.
    let seeded = match smeltr::leader::remote::configured(store.as_ref()) {
        Ok(Some(_)) => smeltr::leader::git::init_bare_repo(&repo)
            .map(|()| false)
            .map_err(|e| e.to_string()),
        _ => api::worker_groups::seed_default_group(&data_dir, &seed_group, store.as_ref()),
    };
    match seeded {
        Ok(true) => {
            tracing::info!(name: "group_seeded", target: "deploy", subject = %seed_group, "seeded the default worker group")
        }
        Ok(false) => {}
        Err(e) => tracing::warn!(
            name: "group_not_seeded", target: "deploy",
            subject = %seed_group,
            error = %e,
            "the default worker group was not seeded"
        ),
    }

    match api::worker_groups::seed_shared_hue(store.as_ref()) {
        Ok(true) => tracing::info!(name: "shared_hue_seeded", target: "deploy", "seeded shared's color"),
        Ok(false) => {}
        Err(e) => tracing::warn!(
            name: "shared_hue_not_seeded", target: "deploy",
            error = %e,
            "shared's color was not seeded"
        ),
    }

    // `main` is what every deploy moves the fleet to, so it is what a startup check reports on.
    match api::config::Reading::open(smeltr::leader::git::MAIN_BRANCH, config_file::SHARED_DIR) {
        Ok(reading) => api::config::startup_validate(&reading),
        Err(e) => tracing::warn!(
            name: "main_unreadable", target: "deploy",
            subject = smeltr::leader::git::MAIN_BRANCH,
            error = %e.message(),
            "could not read the branch the fleet runs, so nothing was validated at startup"
        ),
    }

    let lifetimes = resolve_lifetimes(store.as_ref());
    let auth = gate::Auth::new(store.clone(), origin, lifetimes);

    let LeaderSetup { tls, leader } = setup_leader(port, auth.clone(), store, registry).await;
    // Before `leader` goes into the certificate state, which a leader serving plain HTTP has none of.
    let list = leader.clone();
    let certificates = tls.as_ref().map(|(resolver, _)| {
        std::sync::Arc::new(api::certificates::Tls {
            // Spelled as the leader spells it, from the one absolute data directory. The certificate layer keeps
            // what the socket loaded per directory by its path as written, so a second spelling of this one is a
            // second directory to it: a cutover the heartbeat runs would bump one and the reload here settle the
            // other, leaving every authority read refusing until a restart.
            dir: smeltr::leader::tls::dir_of(&leader.data_dir),
            resolver: resolver.clone(),
            proving: std::sync::Arc::new(smeltr::leader::acme::Proving::new(
                resolver.clone(),
                std::net::SocketAddr::new(addr.ip(), smeltr::startup_config::acme_http_port()),
            )),
            names: smeltr::startup_config::leader_certificate_names(&origin_hosts(&auth.origin)),
            from_inside: embedded_worker_reaches_us_at(&origin_hosts(&auth.origin)),
            validity: smeltr::startup_config::leader_ca_validity(),
            ordering: api::acme::Ordering::default(),
            leader,
        })
    });
    // How the paths outside this layer make the socket serve what they wrote -- a cutover, which the heartbeat
    // decides and this process's certificate layer holds the socket for.
    if let Some(serving) = certificates.clone() {
        let handle = tokio::runtime::Handle::current();
        let ordering = auth.clone();
        // The directory it is told about is this leader's only one, and `serving` already holds it.
        smeltr::leader::tls::on_reload(move |_dir| {
            let serving = serving.clone();
            let ordering = ordering.clone();
            handle.spawn(async move {
                // The same lock every certificate write takes. Without it this can read the paths it is about to
                // serve, have an upload install and reload a supplied set underneath, and then put the leader's
                // own certificate back on the socket -- with both reloads reporting success, so nothing says the
                // socket and the disk have parted.
                let _ordered = ordering.settings_writes.lock().await;
                // The state of the disk this reload is for, taken with the files. Recorded only if the socket
                // took them, and never as "the disk as it is now": another replacement during the await leaves
                // the socket on this one, which is the two having parted and is what every read then says.
                if let Err(e) = api::certificates::reload_socket(&serving) {
                    tracing::warn!(
                        name: "not_reloaded", target: "certificates",
                        error = %e,
                        "the certificate on disk changed and this leader is still serving the previous one"
                    );
                }
            });
        });
    }

    let app = api::router(auth.clone(), list.clone(), certificates.clone());
    // What an agent's calls go through: this router, gate and all.
    auth.chats.serve(app.clone());

    smeltr::sync::keep_running("chat-sweep", {
        let auth = auth.clone();
        move || api::chat::sweep(auth.clone())
    });
    smeltr::sync::keep_running("oidc-refresh", {
        let auth = auth.clone();
        move || api::oidc::refresh_oidc_sessions(auth.clone())
    });
    if let Some(serving) = certificates {
        let auth = auth.clone();
        smeltr::sync::keep_running("certificate-renewal", move || {
            api::certificates::keep_renewed(auth.clone(), serving.clone(), list.clone())
        });
    }
    smeltr::sync::keep_running("session-sweep", move || api::auth::sweep_sessions(auth.clone()));

    match tls {
        Some((resolver, _ca_pem)) => {
            tracing::info!(name: "listening", target: "api", %addr, tls = true, "smeltr is listening");
            let config = axum_server::tls_rustls::RustlsConfig::from_config(
                resolver
                    .server_config()
                    .expect("the socket's TLS over the installed provider"),
            );
            let server =
                axum_server::tls_rustls::from_tcp_rustls(listener, config).expect("wrap smeltr listener with TLS");
            smeltr::leader::listen::bound(server, smeltr::io::receiver::HEADER_READ)
                .serve(app.into_make_service_with_connect_info::<std::net::SocketAddr>())
                .await
                .expect("smeltr server error");
        }
        None => {
            tracing::info!(name: "listening", target: "api", %addr, tls = false, "smeltr is listening, with TLS disabled by SMELTR_LEADER_TLS");
            let server = axum_server::from_tcp(listener).expect("hand smeltr listener to the server");
            // `into_make_service_with_connect_info` rather than the plain one: the login throttle keys on the
            // socket's own peer, and nothing else may stand in for it.
            smeltr::leader::listen::bound(server, smeltr::io::receiver::HEADER_READ)
                .serve(app.into_make_service_with_connect_info::<std::net::SocketAddr>())
                .await
                .expect("smeltr server error");
        }
    }
}

/// `addr`, bound and ready to accept -- or a clear explanation on the console instead of the OS's raw
/// `os error 13`/`os error 98`.
///
/// A privileged port (below 1024) needs a capability this process may not have: root, or, on Linux,
/// `CAP_NET_BIND_SERVICE` on the binary (`setcap 'cap_net_bind_service=+ep' /path/to/smeltr`) -- Windows has no
/// such restriction at all. The other common cause, the port already being
/// in use by something else, gets its own message rather than being folded into this one.
///
/// Built through `socket2` rather than `std::net::TcpListener::bind` so `SO_REUSEADDR` is set on Unix, matching
/// what `tokio::net::TcpListener::bind` already did: without it, a restart lands in the previous listener's
/// `TIME_WAIT` and this leader refuses to start for a port nothing is actually listening on.
///
/// The phrase "bind smeltr listen address" is load-bearing: it is what `tests/gate-tests.rs` greps a leader's
/// stderr for to tell a lost race for an ephemeral port -- rare, and cured by trying another port -- from a
/// leader that failed to start for its own reasons. It stays in every branch below, including the ones this
/// function's own callers never trigger in that test.
fn bind_listener(addr: std::net::SocketAddr) -> std::net::TcpListener {
    let bound = (|| -> std::io::Result<std::net::TcpListener> {
        let listen = smeltr::io::settings::Listen {
            transport: smeltr::io::settings::Transport::Tcp,
            address: addr,
        };
        let socket = smeltr::io::receiver::bind(listen)?;
        socket.set_nonblocking(true)?;
        Ok(socket.into())
    })();
    match bound {
        Ok(listener) => listener,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            eprintln!(
                "smeltr: refusing to start -- could not bind smeltr listen address {addr}: already in use by another process."
            );
            std::process::exit(1);
        }
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!(
                "smeltr: refusing to start -- could not bind smeltr listen address {addr}: not permitted. Ports \
                 below 1024 need root, or, on Linux, the CAP_NET_BIND_SERVICE capability (setcap \
                 'cap_net_bind_service=+ep' <path to smeltr>). Set \
                 SMELTR_GUI_PORT to an unprivileged port instead if this leader runs behind a proxy."
            );
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("smeltr: refusing to start -- could not bind smeltr listen address {addr}: {e}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {

    /// A leader on every address takes IPv4 on every OS, Windows too. A host without IPv6 has nothing to test.
    #[test]
    fn a_leader_on_every_address_takes_ipv4() {
        if std::net::TcpListener::bind("[::1]:0").is_err() {
            return;
        }
        let listener = super::bind_listener("[::]:0".parse().unwrap());
        let port = listener.local_addr().unwrap().port();
        std::net::TcpStream::connect(("127.0.0.1", port)).expect("IPv4 reaches a leader on [::]");
    }

    /// Every file config denies unknown fields, so a key left behind by an upgrade stops the process before it
    /// reaches the credential that made the key unnecessary.
    #[test]
    fn a_worker_config_still_naming_an_enroll_code_starts() {
        let file: super::FileConfig = toml::from_str(
            "[worker]\nenabled = true\ngroup = \"edge\"\nenroll_code = \"whatever the leader minted\"\n",
        )
        .expect("a file left as an upgrade found it");
        assert_eq!(file.worker.group.as_deref(), Some("edge"));
    }

    #[test]
    fn a_worker_config_still_naming_its_heartbeat_interval_starts() {
        let file: super::FileConfig =
            toml::from_str("[worker]\nenabled = true\ngroup = \"edge\"\n\n[worker.heartbeat]\ninterval_ms = 500\n")
                .expect("a file left as an upgrade found it");
        assert_eq!(file.worker.group.as_deref(), Some("edge"));
    }

    /// What the example file shows is what an admin uncomments, so every value in it must load.
    #[test]
    fn the_example_file_loads_with_every_setting_uncommented() {
        let example = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/smeltr.example.toml"))
            .expect("read smeltr.example.toml");
        let uncommented: String = example
            .lines()
            .map(|line| match line.strip_prefix("# ") {
                Some(setting) if setting.split_once(" = ").is_some_and(|(key, _)| !key.contains(' ')) => setting,
                _ => line,
            })
            .map(|line| format!("{line}\n"))
            .collect();
        let file: super::FileConfig = toml::from_str(&uncommented).expect("every value the example shows loads");
        assert_eq!(file.worker.heartbeat.stop_after_unreachable_secs, Some(-1));
    }

    use super::{gate, origin_hosts, reached_at, resolve_listen_addr, resolve_origin};

    /// Every bind is allowed: every operator route needs a session, whatever this binds.
    #[test]
    fn any_address_may_be_bound() {
        let addr = resolve_listen_addr("127.0.0.1", 4000).unwrap();
        assert!(addr.ip().is_loopback());
        assert_eq!(addr.port(), 4000);
        for bind in ["::1", "0.0.0.0", "10.0.0.5", "::"] {
            assert!(resolve_listen_addr(bind, 4000).is_ok(), "{bind}");
        }
    }

    #[test]
    fn a_malformed_bind_is_an_error() {
        assert!(resolve_listen_addr("not-an-ip", 4000).is_err());
    }

    /// The worker inside this process calls its leader where the leader listens, so a bind that does not take
    /// `127.0.0.1` still leaves it a way in.
    #[test]
    fn the_worker_inside_reaches_its_leader_where_it_listens() {
        for (bind, at) in [
            ("127.0.0.1", "127.0.0.1"),
            ("127.0.0.2", "127.0.0.2"),
            ("10.0.0.5", "10.0.0.5"),
            ("0.0.0.0", "127.0.0.1"),
            ("::1", "::1"),
            ("::", "::1"),
            ("fd00::5", "fd00::5"),
        ] {
            assert_eq!(reached_at(bind).to_string(), at, "{bind}");
        }
    }

    /// A leader serving its own certificate is reached at its own address, and the cookie is `Secure` because the
    /// browser really is speaking HTTPS.
    #[test]
    fn a_tls_leader_derives_its_own_https_origin() {
        let origin = resolve_origin(None, "127.0.0.1", 4000, true).unwrap();
        assert_eq!(origin.value, "https://127.0.0.1:4000");
        assert!(origin.secure);
    }

    /// TLS off on loopback is a laptop. The cookie cannot be `Secure` -- a browser would drop it over plain HTTP
    /// -- and it never leaves the machine.
    #[test]
    fn a_plain_http_leader_on_loopback_derives_an_insecure_origin() {
        let origin = resolve_origin(None, "127.0.0.1", 4000, false).unwrap();
        assert_eq!(origin.value, "http://127.0.0.1:4000");
        assert!(!origin.secure);
    }

    /// TLS off and a public bind is a proxy this process cannot see. Guessing would mean promising a cookie is
    /// encrypted in transit without knowing whether it is.
    #[test]
    fn plain_http_on_a_public_bind_must_name_its_origin() {
        for bind in ["0.0.0.0", "10.0.0.5", "::"] {
            let refused = resolve_origin(None, bind, 4000, false).unwrap_err();
            assert!(refused.contains("SMELTR_PUBLIC_ORIGIN"), "{bind}: {refused}");
        }
    }

    /// The proxy case: this process serves plain HTTP and the browser speaks HTTPS to something in front of it,
    /// so the cookie follows the origin rather than the socket.
    #[test]
    fn a_configured_https_origin_makes_the_cookie_secure_however_this_process_listens() {
        let origin = resolve_origin(Some("https://leader.example.com"), "0.0.0.0", 4000, false).unwrap();
        assert_eq!(origin.value, "https://leader.example.com");
        assert!(origin.secure);
    }

    /// A wildcard is an address to listen on, never one to be reached at.
    #[test]
    fn a_wildcard_bind_is_not_an_origin_host() {
        assert_eq!(
            resolve_origin(None, "0.0.0.0", 4000, true).unwrap().value,
            "https://127.0.0.1:4000"
        );
    }

    /// `localhost` and the loopback address are the same machine, and a browser may be pointed at either --
    /// unlike the configured case, nothing here says which one to expect.
    #[test]
    fn a_derived_loopback_origin_accepts_localhost_as_an_alias() {
        let origin = resolve_origin(None, "127.0.0.1", 4000, false).unwrap();
        assert!(origin.accepts("http://127.0.0.1:4000"));
        assert!(origin.accepts("http://localhost:4000"));
        assert!(
            !origin.accepts("http://localhost:4001"),
            "a different port is a different origin"
        );
        assert!(
            !origin.accepts("https://localhost:4000"),
            "a different scheme is a different origin"
        );
    }

    /// A container publishes the bind port under another port, so a browser on the host reaches loopback at the
    /// configured origin's port. A loopback port this leader is not reached at must still be refused: a page from
    /// another local server there would otherwise be taken for the leader's own.
    #[test]
    fn a_configured_tls_origin_accepts_loopback_at_its_own_port() {
        let origin = resolve_origin(
            Some("https://smeltr.example.com,https://smeltr.internal:9443"),
            "0.0.0.0",
            8443,
            true,
        )
        .unwrap();
        for accepted in [
            "https://localhost",
            "https://127.0.0.1",
            "https://localhost:8443",
            "https://127.0.0.1:9443",
        ] {
            assert!(origin.accepts(accepted), "{accepted}");
        }
        for refused in ["https://localhost:3000", "http://localhost", "https://192.168.1.5"] {
            assert!(!origin.accepts(refused), "{refused}");
        }
    }

    /// A browser never puts a scheme's default port in the `Origin` it sends -- `http://localhost`, not
    /// `http://localhost:80`. A leader listening on that port must accept the header exactly as a browser
    /// serializes it, in both the derived value and its loopback alias.
    #[test]
    fn a_derived_origin_on_a_default_port_carries_no_port() {
        let http = resolve_origin(None, "127.0.0.1", 80, false).unwrap();
        assert_eq!(http.value, "http://127.0.0.1");
        assert!(http.accepts("http://127.0.0.1"));
        assert!(http.accepts("http://localhost"));

        let https = resolve_origin(None, "127.0.0.1", 443, true).unwrap();
        assert_eq!(https.value, "https://127.0.0.1");
        assert!(https.accepts("https://127.0.0.1"));
        assert!(https.accepts("https://localhost"));
    }

    /// A configured origin is canonicalized the same way a derived one is -- naming the scheme's default port
    /// explicitly would otherwise never match the `Origin` a browser actually sends.
    #[test]
    fn a_configured_origin_on_a_default_port_carries_no_port() {
        let origin = resolve_origin(Some("https://leader.example.com:443"), "0.0.0.0", 4000, false).unwrap();
        assert_eq!(origin.value, "https://leader.example.com");
        assert!(origin.accepts("https://leader.example.com"));

        let ipv6 = resolve_origin(Some("http://[::1]:80"), "0.0.0.0", 4000, false).unwrap();
        assert_eq!(ipv6.value, "http://[::1]");
        assert!(ipv6.accepts("http://[::1]"));
    }

    /// What a certificate's SAN list needs from an origin: the host alone, scheme and port both discarded, an
    /// IPv6 literal's brackets included in the count of nothing extra.
    #[test]
    fn origin_hosts_strips_scheme_and_port_from_every_entry() {
        let origin = gate::Origin {
            value: "https://leader.example.com".to_string(),
            aliases: vec![
                "https://leader.internal:8443".to_string(),
                "https://[::1]:4000".to_string(),
            ],
            secure: true,
            proxied: false,
        };
        assert_eq!(
            origin_hosts(&origin),
            vec![
                "leader.example.com".to_string(),
                "leader.internal".to_string(),
                "::1".to_string(),
            ]
        );
    }

    /// Naming one origin accepts that one. With TLS off, nothing about it says a browser could just as well reach
    /// this leader at `localhost` instead, and a Secure cookie would not travel there anyway, so an origin not
    /// listed is refused.
    #[test]
    fn a_configured_origin_accepts_no_unlisted_alias() {
        let origin = resolve_origin(Some("http://127.0.0.1:4000"), "0.0.0.0", 4000, false).unwrap();
        assert!(origin.accepts("http://127.0.0.1:4000"));
        assert!(!origin.accepts("http://localhost:4000"));
    }

    /// A leader serving its own TLS is reached directly, and its certificate carries the loopback names for the
    /// worker inside it. A browser on its machine using either name is the leader's own page, so the origin
    /// check accepts every name the certificate carries, on the leader's port -- and nothing on another port,
    /// another scheme, or a name the certificate does not carry.
    #[test]
    fn a_tls_leader_accepts_its_loopback_names_beside_a_configured_origin() {
        let origin = resolve_origin(Some("https://192.168.1.97"), "0.0.0.0", 443, true).unwrap();
        assert_eq!(origin.value, "https://192.168.1.97");
        for name in smeltr::startup_config::LOOPBACK_NAMES {
            assert!(origin.accepts(&format!("https://{name}")), "{name}");
        }
        assert!(
            !origin.accepts("https://localhost:4000"),
            "a different port is a different origin"
        );
        assert!(
            !origin.accepts("http://localhost"),
            "a different scheme is a different origin"
        );
        assert!(!origin.accepts("https://[::1]"), "the certificate does not carry it");

        let listed = resolve_origin(
            Some("https://leader.example.com,https://localhost"),
            "0.0.0.0",
            443,
            true,
        )
        .unwrap();
        assert_eq!(
            listed.aliases,
            vec!["https://localhost".to_string(), "https://127.0.0.1".to_string()],
            "a loopback name already listed is not added twice"
        );
    }

    /// The same rule on a derived origin: a TLS leader bound to one loopback address answers to the other name too.
    #[test]
    fn a_derived_tls_origin_accepts_both_loopback_names() {
        let origin = resolve_origin(None, "::1", 4000, true).unwrap();
        assert_eq!(origin.value, "https://[::1]:4000");
        assert!(origin.accepts("https://localhost:4000"));
        assert!(origin.accepts("https://127.0.0.1:4000"));

        let v4 = resolve_origin(None, "127.0.0.1", 4000, true).unwrap();
        assert_eq!(
            v4.aliases,
            vec!["https://localhost:4000".to_string()],
            "its own value is not an alias"
        );
    }

    /// A leader bound to `::` is reached at `[::1]` as well as at `127.0.0.1`, and its certificate carries both.
    #[test]
    fn a_bind_of_every_ipv6_address_answers_to_ipv6_loopback() {
        let origin = resolve_origin(None, "::", 4000, true).unwrap();
        assert!(origin.accepts("https://[::1]:4000"));
        assert!(origin.accepts("https://127.0.0.1:4000"));
        let names = smeltr::startup_config::leader_certificate_names(&origin_hosts(&origin));
        assert!(names.contains(&"::1".to_string()), "{names:?}");
        assert!(names.contains(&reached_at("::").to_string()), "{names:?}");

        let v4 = resolve_origin(None, "0.0.0.0", 4000, true).unwrap();
        assert!(
            !v4.accepts("https://[::1]:4000"),
            "a bind of every IPv4 address is not reached over IPv6"
        );
    }

    /// No browser reaches a leader bound to one non-loopback address at `localhost`, so that leader answers to no
    /// loopback name: the alias would let nothing legitimate in and would still stand in for a login's CSRF token.
    #[test]
    fn a_bind_that_does_not_reach_loopback_gets_no_loopback_alias() {
        let configured = resolve_origin(Some("https://192.168.1.97"), "192.168.1.97", 443, true).unwrap();
        assert!(configured.aliases.is_empty(), "{:?}", configured.aliases);
        assert!(!configured.accepts("https://localhost"));

        let derived = resolve_origin(None, "10.0.0.5", 4000, true).unwrap();
        assert_eq!(derived.value, "https://10.0.0.5:4000");
        assert!(derived.aliases.is_empty(), "{:?}", derived.aliases);
    }

    /// A leader reached under more than one name lists them all, separated by commas.
    #[test]
    fn a_configured_origin_list_accepts_every_name_listed() {
        let origin = resolve_origin(
            Some("https://leader.example.com, https://leader.internal:8443"),
            "0.0.0.0",
            4000,
            false,
        )
        .unwrap();
        assert!(origin.accepts("https://leader.example.com"));
        assert!(origin.accepts("https://leader.internal:8443"));
        assert!(!origin.accepts("https://someone-else.example.com"));
    }

    /// One cookie, one answer to whether it is encrypted in transit -- a list mixing http and https names two
    /// leaders that disagree on that, which is not a configuration this leader can serve.
    #[test]
    fn a_configured_origin_list_may_not_mix_http_and_https() {
        let refused = resolve_origin(
            Some("https://leader.example.com,http://127.0.0.1:8443"),
            "0.0.0.0",
            4000,
            false,
        )
        .unwrap_err();
        assert!(refused.contains("disagree"), "{refused}");
    }

    /// This leader's socket speaks TLS or it does not; a plain-HTTP origin while it does is not the proxy case
    /// (that leader runs with TLS off), it is a configuration that named the wrong scheme.
    #[test]
    fn a_configured_plain_origin_is_refused_while_this_leader_serves_its_own_tls() {
        let refused = resolve_origin(Some("http://127.0.0.1"), "0.0.0.0", 4000, true).unwrap_err();
        assert!(refused.contains("SMELTR_LEADER_TLS"), "{refused}");

        // Off, the very same origin is exactly the proxy case and is accepted.
        assert!(resolve_origin(Some("http://127.0.0.1"), "0.0.0.0", 4000, false).is_ok());
    }

    #[test]
    fn a_configured_origin_keeps_no_trailing_slash() {
        assert_eq!(
            resolve_origin(Some("https://leader.example.com/"), "0.0.0.0", 4000, false)
                .unwrap()
                .value,
            "https://leader.example.com"
        );
    }

    /// A plain-HTTP origin sends the session cookie in the clear. Allowed where the network is one machine, and
    /// refused where it is not.
    #[test]
    fn a_plain_http_origin_is_refused_unless_it_names_this_machine() {
        for local in ["http://localhost:4000", "http://127.0.0.1:4000", "http://[::1]:4000"] {
            assert!(resolve_origin(Some(local), "0.0.0.0", 4000, false).is_ok(), "{local}");
        }
        for remote in ["http://leader.example.com", "http://10.0.0.5:4000"] {
            let refused = resolve_origin(Some(remote), "0.0.0.0", 4000, false).unwrap_err();
            assert!(refused.contains("unencrypted"), "{remote}: {refused}");
        }
    }

    /// An IPv6 literal is bracketed and full of colons, so the port separator is not simply the first one.
    #[test]
    fn a_host_is_read_out_of_an_authority_whatever_shape_it_is() {
        use super::host_of;
        assert_eq!(host_of("leader.example.com"), "leader.example.com");
        assert_eq!(host_of("leader.example.com:4000"), "leader.example.com");
        assert_eq!(host_of("[::1]:4000"), "::1");
        assert_eq!(host_of("[2001:db8::1]"), "2001:db8::1");
        assert_eq!(host_of("127.0.0.1:4000"), "127.0.0.1");
    }

    #[test]
    fn something_that_is_not_an_origin_is_refused() {
        for bad in ["leader.example.com", "https://", "ftp://leader", "", "://x"] {
            assert!(resolve_origin(Some(bad), "127.0.0.1", 4000, true).is_err(), "{bad:?}");
        }
    }
}
