//! A worker's identity and its enrollment with the leader.

use crate::heartbeat;
use std::path::{Path, PathBuf};

use super::WorkerConfig;
use super::deploy::{ENROLL_RETRY_MAX, ENROLL_RETRY_MIN};

fn credential_path(state_dir: &Path) -> PathBuf {
    state_dir.join("credential.token")
}
pub(crate) fn repo_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("repo")
}

/// Stable across restarts and distinct across a fleet; not a secret.
pub(crate) fn generate_worker_id() -> String {
    let hostname = host_name().unwrap_or_else(|| "worker".to_string());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{hostname}-{}-{nanos:x}", std::process::id())
}

/// The name this host goes by, which a sender reaches a receiver under when it listens on every address. `None` where
/// the host will not say.
pub(crate) fn host_name() -> Option<String> {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `buf` is valid for its whole length, which is what `gethostname` is told it may write.
        if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
            return None;
        }
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        let name = String::from_utf8_lossy(&buf[..end]).into_owned();
        (!name.is_empty()).then_some(name)
    }
    #[cfg(not(unix))]
    {
        std::env::var("COMPUTERNAME").ok().filter(|name| !name.is_empty())
    }
}

pub(crate) fn load_or_create_worker_id(state_dir: &Path) -> String {
    let path = state_dir.join("worker_id");
    match std::fs::read_to_string(&path) {
        Ok(existing) if !existing.trim().is_empty() => return existing.trim().to_string(),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::warn!(name: "id_unreadable", target: "enrollment", path = %path.display(), error = %e, "this worker's id could not be read, so it mints a new one")
        }
    }
    let id = generate_worker_id();
    if let Err(e) = crate::leader::private_file::replace(&path, id.as_bytes()) {
        tracing::warn!(
            name: "id_not_written", target: "enrollment",
            path = %path.display(),
            error = %e,
            "could not write this worker's id, so it will mint a new one next start and enroll again"
        );
    }
    id
}

/// Whether this worker still needs an enrollment code: true only before its first successful enrollment. The binary
/// refuses to start with a message naming the setting rather than reaching the `expect` in [`run`].
pub fn needs_an_enrollment_code(state_dir: &Path) -> bool {
    load_credential(state_dir).is_none()
}

pub(crate) fn load_credential(state_dir: &Path) -> Option<String> {
    let path = credential_path(state_dir);
    match std::fs::read_to_string(&path) {
        Ok(s) => Some(s.trim().to_string()).filter(|s| !s.is_empty()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        // Read as never enrolled, which is wrong: a worker that enrolls again under a new id is the worst of it.
        Err(e) => {
            tracing::error!(name: "credential_unreadable", target: "enrollment", path = %path.display(), error = %e, "this worker's credential could not be read, so it reads as never enrolled");
            None
        }
    }
}

/// The id a worker enrolled again under, in place of the one its leader forgot.
pub(crate) fn save_worker_id(state_dir: &Path, worker_id: &str) -> Result<(), String> {
    let path = state_dir.join("worker_id");
    crate::leader::private_file::replace(&path, worker_id.as_bytes()).map_err(|e| format!("{}: {e}", path.display()))
}

/// The other half of what a spent enrollment code bought. Durable, and loud when it is not: the enrollment code is gone
/// either way, so a token that did not reach the disk is a worker that can never enroll and never says why.
pub(crate) fn save_credential(state_dir: &Path, token: &str) -> Result<(), String> {
    let path = credential_path(state_dir);
    crate::leader::private_file::replace(&path, token.as_bytes()).map_err(|e| format!("{}: {e}", path.display()))
}

#[derive(serde::Deserialize)]
pub(crate) struct EnrollResponse {
    ok: bool,
    error: Option<String>,
    /// Whether sending the same enrollment code again could ever succeed. A leader too old to say defaults to yes,
    /// which is how this worker behaved before it was asked.
    #[serde(default = "yes")]
    retry: bool,
    token: Option<String>,
}

fn yes() -> bool {
    true
}

/// Where a worker keeps what an enrollment code pinned. Durable, because an enrollment code is spent once and the trust
/// it established has to outlive it.
///
/// Separate from the copy written for git: that one is whatever authority is in force, including one an operator
/// set with `SMELTR_LEADER_CA`. Writing both to one path would make unsetting that setting keep its bytes forever
/// as though an enrollment code had pinned them.
pub(crate) fn pinned_path(state_dir: &Path) -> PathBuf {
    state_dir.join("pinned-ca.pem")
}

/// Where what git's fetch trusts of the leader is written ([`write_git_roots`]), since git wants a path rather than
/// bytes.
pub(crate) fn git_roots_path(state_dir: &Path) -> PathBuf {
    state_dir.join("leader-ca.pem")
}

/// Write to `path` what git's fetch trusts of the leader: [`heartbeat::leader_roots`], as the heartbeat trusts.
pub(crate) fn write_git_roots(path: &Path, leader_ca_pem: Option<&[u8]>, trust_public: bool) -> Result<(), String> {
    crate::io::trust::write_pem_file(&heartbeat::leader_roots(leader_ca_pem, trust_public)?, path)
}

/// Why a worker got no answer it could use, from the two exchanges it makes before it holds anything: fetching the
/// authority its enrollment code names, and spending the enrollment code.
pub(crate) enum Unresolved {
    /// Nothing reached the leader, or the leader said it could not answer yet. At a first boot that is a startup
    /// race rather than a misconfiguration, and waiting is what resolves it.
    Unreachable(String),
    /// The leader answered, and will answer the same way for as long as it is asked. Somebody has to change
    /// something: the address, the enrollment code, or the worker id.
    Refused(String),
}

/// Which side of [`Unresolved`] a failed request falls on.
///
/// A status code is an answer, so the address reaches something that is running. Only the handful that mean "not
/// yet" are worth waiting on; the rest name the address or the route, which waiting does not fix.
fn unresolved(e: &ureq::Error, leader_url: &str) -> Unresolved {
    if let Some(refused) = heartbeat::certificate_refused(e) {
        return Unresolved::Unreachable(format!(
            "enrolling failed: {}",
            heartbeat::untrusted_certificate(leader_url, refused)
        ));
    }
    match e {
        ureq::Error::StatusCode(408 | 429 | 500 | 502 | 503 | 504) => {
            Unresolved::Unreachable(format!("{leader_url} is not answering yet: {e}"))
        }
        ureq::Error::StatusCode(code) => Unresolved::Refused(format!(
            "{leader_url} answered {code}. A leader answers a worker at /api/worker/authority and /api/worker/enroll, neither \
             of them gated -- check the address, and anything routing to it."
        )),
        // The connection was made and the certificate was not accepted, which is a different thing from a leader
        // that is not there: an operator told "could not reach" goes looking at the network rather than at the
        // authority this worker holds. Waited out rather than fatal, because a leader mid-certificate-replacement
        // answers this way for a moment.
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) | ureq::Error::Pem(_) | ureq::Error::TlsRequired => {
            Unresolved::Unreachable(format!(
                "{leader_url} presented a certificate this worker will not accept: {e}. Check that the authority it \
             holds is the one that leader serves under, and that the address names a name the certificate carries."
            ))
        }
        _ => Unresolved::Unreachable(format!("could not reach {leader_url}: {e}")),
    }
}

impl Unresolved {
    pub(crate) fn message(&self) -> &str {
        match self {
            Unresolved::Unreachable(e) | Unresolved::Refused(e) => e,
        }
    }
}

/// What this worker will verify its leader with, in the order the answers are authoritative.
///
/// An operator who manages the file themselves outranks everything: `SMELTR_LEADER_CA` is how an existing PKI is
/// pointed at, and it is never quietly replaced. Failing that, what an enrollment code pinned on the first run is kept
/// and reused, so the unverified fetch happens once in a worker's life rather than at every start. A worker with
/// neither verifies with the platform's own roots, which is what a leader behind a proxy holding a publicly issued
/// certificate needs.
fn resolve_authority(config: &WorkerConfig) -> Result<Option<Vec<u8>>, Unresolved> {
    let resolved = resolve_authority_from(config)?;
    // An authority is only ever used against a certificate, and only `https` presents one. Holding one and addressing
    // the leader over plain HTTP is a worker that verifies nothing while its operator believes it does, and sends the
    // enrollment code secret it is about to spend, and every heartbeat after it, where anyone can read them.
    if resolved.is_some() && !verifiable(&config.leader_url) {
        return Err(unverifiable(&config.leader_url));
    }
    Ok(resolved)
}

/// Whether a leader at `leader_url` presents a certificate for this worker to verify.
fn verifiable(leader_url: &str) -> bool {
    leader_url.trim_start().to_ascii_lowercase().starts_with("https://")
}

fn unverifiable(leader_url: &str) -> Unresolved {
    Unresolved::Refused(format!(
        "this worker has a certificate authority to verify its leader with, and {leader_url} presents no certificate \
         to verify: the enrollment code secret and this worker's credential would go out in clear text, and the \
         authority would never be used. Address that leader over https, or, if it really does serve plain HTTP, start \
         this worker with neither an authority nor an enrollment code that pins one."
    ))
}

fn resolve_authority_from(config: &WorkerConfig) -> Result<Option<Vec<u8>>, Unresolved> {
    if let Some(configured) = &config.leader_ca_pem {
        return Ok(Some(configured.clone()));
    }

    // Only an enrollment code about to be spent says anything here. One an enrolled worker still carries may name a
    // root its leader has since rotated away from, and what the worker holds is the later word.
    let named = config
        .enrollment_code
        .as_deref()
        .filter(|_| needs_an_enrollment_code(&config.state_dir))
        .map(str::parse::<crate::enrollment_code::EnrollmentCode>)
        .transpose()
        .map_err(Unresolved::Refused)?
        .map(|code| code.authority);

    let path = pinned_path(&config.state_dir);
    if path.exists() {
        let kept = std::fs::read(&path).map_err(|e| Unresolved::Refused(format!("{}: {e}", path.display())))?;
        // An enrollment code names the leader this worker is meant to enroll with, so where the two disagree the
        // enrollment code is the later intent: a worker pointed at a different leader, keeping its state directory,
        // would otherwise pin an authority nobody meant it to keep and fail the handshake rather than say why. An
        // enrollment code naming the platform's own roots disagrees with any kept file, which is a private authority by
        // construction.
        let still_meant = match &named {
            None => true,
            Some(crate::enrollment_code::Authority::Pinned(fingerprint)) => holds(&kept, fingerprint),
            Some(crate::enrollment_code::Authority::System) => false,
        };
        if still_meant {
            return Ok(Some(kept));
        }
        // Removed, not merely passed over. The enrollment code is spent on this run and gone from the next one, so a
        // file left here would be accepted again at the next start -- by which time nothing remains to say it was
        // superseded, and every heartbeat would go out under the authority of a leader this worker has left.
        std::fs::remove_file(&path).map_err(|e| Unresolved::Refused(format!("{}: {e}", path.display())))?;
        tracing::info!(
            name: "authority_replaced", target: "enrollment",
            path = %path.display(),
            "this enrollment code names a different certificate authority than the one kept here, and is the newer word"
        );
    }

    let Some(crate::enrollment_code::Authority::Pinned(fingerprint)) = named else {
        return Ok(None);
    };
    // Before the fetch rather than after it: that request is the unverified one, and over plain HTTP it is the
    // whole of what an attacker in the way needs to be asked for an authority.
    if !verifiable(&config.leader_url) {
        return Err(unverifiable(&config.leader_url));
    }
    let pem = fetch_pinned_authority(&config.leader_url, &fingerprint)?;
    // Kept before it is used, so the unverified fetch happens once in this worker's life however the rest of this start
    // goes -- and durably, because the enrollment code about to be spent is spent for good. A credential surviving a
    // power loss that this file did not is a worker that comes back holding a token, discards the enrollment code it no
    // longer needs, and falls back to the platform's roots against a leader they will never verify.
    crate::leader::private_file::replace(&pinned_path(&config.state_dir), &pem)
        .map_err(|e| Unresolved::Refused(format!("keep the authority this enrollment code names: {e}")))?;
    tracing::info!(
        name: "authority_pinned", target: "enrollment",
        fingerprint = %fingerprint,
        "took the certificate authority this enrollment code names, and will accept no other"
    );
    Ok(Some(pem))
}

/// [`resolve_authority`], waiting out a leader that is not up yet.
///
/// A first-boot worker races its leader, which is what the enrollment loop below already allows for; fetching the
/// authority is now the first request and needs the same patience. A refusal that waiting cannot change is still fatal,
/// so an enrollment code naming an authority this leader does not serve stops the worker rather than retrying forever.
pub(crate) fn resolve_authority_waiting(config: &WorkerConfig) -> Option<Vec<u8>> {
    let mut backoff = ENROLL_RETRY_MIN;
    loop {
        match resolve_authority(config) {
            Ok(pem) => return pem,
            Err(refused @ Unresolved::Refused(_)) => {
                tracing::error!(
                    name: "authority_refused", target: "enrollment",
                    error = %refused.message(),
                    "this worker cannot verify its leader"
                );
                crate::logs::stop();
                std::process::exit(1);
            }
            Err(unreachable) => {
                tracing::warn!(
                    name: "authority_unreachable", target: "enrollment",
                    error = %unreachable.message(),
                    retry_in = ?backoff,
                    "could not fetch the authority this enrollment code names, and will try again"
                );
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(ENROLL_RETRY_MAX);
            }
        }
    }
}

/// Whether `pem` holds the certificate `fingerprint` names.
pub(crate) fn holds(pem: &[u8], fingerprint: &str) -> bool {
    crate::leader::tls::describe_each(pem, "the authority kept here")
        .is_ok_and(|certs| certs.iter().any(|cert| cert.fingerprint == fingerprint))
}

/// The one certificate an enrollment code pins to, fetched from the leader that minted it.
///
/// The fetch itself is unverified, and has to be: a worker holding only a fingerprint has nothing yet to verify
/// with. What the fingerprint buys is that the answer is checked before anything is done with it -- an attacker in
/// the way can serve whatever they like and the worker will refuse all of it.
///
/// Exactly the matching certificate is kept, never the file it arrived in. A response carrying the real authority
/// followed by one of the attacker's own would otherwise match on the first and leave the worker trusting both.
fn fetch_pinned_authority(leader_url: &str, fingerprint: &str) -> Result<Vec<u8>, Unresolved> {
    let agent = heartbeat::agent_without_verification(crate::heartbeat::REQUEST_BUDGET);
    let mut response = agent
        .get(format!("{}/api/worker/authority", leader_url.trim_end_matches('/')))
        .call()
        .map_err(|e| unresolved(&e, leader_url))?;
    let pem = response
        .body_mut()
        .read_to_vec()
        .map_err(|e| Unresolved::Unreachable(format!("the connection to {leader_url} did not last the answer: {e}")))?;

    let text = String::from_utf8(pem)
        .map_err(|_| Unresolved::Refused(format!("{leader_url} served an authority that is not text")))?;
    match pinned_block(&text, fingerprint) {
        Some(block) => Ok(block.into_bytes()),
        None => Err(Unresolved::Refused(format!(
            "{leader_url} did not offer the certificate authority this enrollment code names. Either it is not the \
             leader the enrollment code was minted on, or its authority has been replaced since -- mint an enrollment \
             code on the leader you mean."
        ))),
    }
}

/// The one certificate in `text` whose fingerprint is `fingerprint`, alone and as it was served.
fn pinned_block(text: &str, fingerprint: &str) -> Option<String> {
    // Block by block over the text, so what is kept is the certificate as it was served rather than one
    // re-encoded from what was parsed out of it.
    certificate_blocks(text).into_iter().find(|block| {
        ureq::tls::parse_pem(block.as_bytes()).any(|item| {
            matches!(item, Ok(ureq::tls::PemItem::Certificate(ref cert))
                if crate::leader::tls::fingerprint(cert.der()) == fingerprint)
        })
    })
}

const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const END: &str = "-----END CERTIFICATE-----";

/// Each certificate in a PEM file, as its own text.
///
/// The line ending after `END` is whatever the source used -- `rcgen` writes CRLF, per RFC 7468 -- and is kept
/// rather than replaced, since a re-encoded ending is a byte a caller comparing this against the file it came
/// from should never see move. A block with nothing after `END` at all (a file truncated mid-write) still ends
/// in a newline, since what is returned is parsed as its own PEM file next.
fn certificate_blocks(pem: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut rest = pem;
    while let Some(start) = rest.find(BEGIN) {
        let after = &rest[start..];
        let Some(end) = after.find(END) else { break };
        let after_end = end + END.len();
        let line_ending_len = match &after.as_bytes()[after_end..] {
            [b'\r', b'\n', ..] => 2,
            [b'\n', ..] => 1,
            _ => 0,
        };
        let block_end = after_end + line_ending_len;
        let block = if line_ending_len == 0 {
            format!("{}\n", &after[..block_end])
        } else {
            after[..block_end].to_string()
        };
        blocks.push(block);
        rest = &after[block_end..];
    }
    blocks
}

/// `POST /api/worker/enroll`: an enrollment code for a persistent Bearer token. Enrollment happens before a `HeartbeatClient`
/// exists, so it builds its own agent over the same trust and the same budget.
pub(crate) fn enroll(
    leader_url: &str,
    code: &str,
    worker_id: &str,
    leader_ca_pem: Option<&[u8]>,
    trust_public: bool,
) -> Result<String, Unresolved> {
    let agent = heartbeat::agent_trusting(leader_ca_pem, trust_public, crate::heartbeat::REQUEST_BUDGET)
        .map_err(Unresolved::Refused)?;
    let mut response = agent
        .post(format!("{}/api/worker/enroll", leader_url.trim_end_matches('/')))
        .send_json(serde_json::json!({ "code": code, "workerId": worker_id }))
        .map_err(|e| unresolved(&e, leader_url))?;
    let parsed: EnrollResponse = response.body_mut().read_json().map_err(|e| {
        Unresolved::Unreachable(format!(
            "{leader_url} answered something this worker could not read as an enrollment: {e}. A leader answers \
                 /api/worker/enroll with JSON, so anything else is something else at that address."
        ))
    })?;
    if parsed.ok {
        return parsed
            .token
            .ok_or_else(|| Unresolved::Refused("leader returned ok without a token".to_string()));
    }
    let said = parsed.error.unwrap_or_else(|| "enrollment failed".to_string());
    // The leader says which of its refusals a worker can wait out. An expired or spent enrollment code, or an id that
    // has enrolled before, is refused the same way however long it waits: only somebody changing something moves it.
    if parsed.retry {
        Err(Unresolved::Unreachable(said))
    } else {
        Err(Unresolved::Refused(said))
    }
}

#[cfg(test)]
mod tests {
    use crate::worker::fetch::fetch_deployed;
    use crate::worker::tests::capture_invitation;

    use crate::worker::tests::dead_pipe_runtime;

    use crate::worker::tests::hold_of;
    use crate::worker::tests::install_crypto_provider;
    use crate::worker::tests::public_roots;
    use crate::worker::tests::recording_runtime;
    use crate::worker::tests::routed_until;
    use crate::worker::tests::supervisor_for;
    use crate::worker::tests::temp_dir;
    use crate::worker::tests::worker_config;

    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use std::time::{Duration, Instant};

    use crate::heartbeat::{self, HeartbeatClient};

    use super::*;
    use crate::worker::*;

    use std::sync::atomic::AtomicUsize;
    /// A pinned fetch keeps one certificate, not the file it arrived in. An answer carrying the real authority
    /// beside an attacker's own would otherwise leave the worker trusting both -- after which the attacker is a
    /// leader this worker accepts.
    #[test]
    fn a_pin_keeps_only_the_pinned_certificate_of_what_was_served() {
        let dir = std::env::temp_dir().join(format!("smeltr-pin-blocks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let authority = |name: &str| {
            crate::leader::tls::tests::listing(&dir.join(name));
            let materials = crate::leader::tls::ensure(
                &dir.join(name),
                vec!["localhost".to_string()],
                Duration::from_secs(3600),
                &[],
            )
            .unwrap();
            String::from_utf8(materials.ca_pem).unwrap()
        };
        let real = authority("real");
        let attacker = authority("attacker");
        let wanted = crate::leader::tls::describe(real.as_bytes(), "real")
            .unwrap()
            .fingerprint;

        for served in [format!("{real}{attacker}"), format!("{attacker}{real}")] {
            let kept = pinned_block(&served, &wanted).expect("the pinned certificate was served");
            let described = crate::leader::tls::describe_each(kept.as_bytes(), "kept").unwrap();
            assert_eq!(described.len(), 1, "the attacker's certificate came with it");
            assert_eq!(described[0].fingerprint, wanted);
        }
        assert_eq!(
            pinned_block(&attacker, &wanted),
            None,
            "an answer without the pin kept something"
        );
    }

    /// The whole reason a worker's fetch runs on curl rather than `gix-transport`'s own `reqwest` backend
    /// (`Cargo.toml`): a leader signs its own certificate, so a worker verifies it against a specific authority
    /// rather than the public web's. `ssl_ca_info` is what carries that authority into the fetch, the same as
    /// `-c http.sslCAInfo` did for the git binary -- given, the leader's self-signed certificate is accepted;
    /// withheld, it is refused rather than silently trusted.
    #[test]
    fn a_fetch_verifies_the_leader_s_certificate_against_the_pinned_authority() {
        install_crypto_provider();

        let data_dir = temp_dir("fetch-tls-e2e");
        std::fs::create_dir_all(&data_dir).unwrap();
        let tls_dir = data_dir.join("tls");
        // `ensure` twice, the way a real leader's own startup does across a restart, so `socket_took` below can say the
        // certificate this process is about to serve is the one now on disk -- minting an enrollment code checks that.
        let names = vec!["127.0.0.1".to_string()];
        let validity = Duration::from_secs(3600);
        crate::leader::tls::tests::listing(&tls_dir);
        let first = crate::leader::tls::ensure(&tls_dir, names.clone(), validity, &[]).expect("an authority, created");
        let ca_pem = first.ca_pem.clone();
        crate::leader::tls::ensure(&tls_dir, names, validity, &[]).expect("a certificate, reissued");
        crate::leader::tls::socket_took(&tls_dir, crate::leader::tls::disk_generation(&tls_dir));
        let (_, cert_pem, key_pem) = crate::leader::tls::to_serve(&tls_dir).unwrap();

        let sealing_dir = temp_dir("fetch-tls-e2e-sealing");
        std::fs::create_dir_all(&sealing_dir).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let data_dir_for_leader = data_dir.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = crate::leader::store::Store::open(
                    std::path::Path::new(":memory:"),
                    &sealing_dir.join("sealing.key"),
                )
                .unwrap();
                let state = crate::leader::AppState {
                    store: Arc::new(store),
                    registry: Arc::new(crate::leader::registry::Registry::default()),
                    captures: Arc::new(crate::leader::capture::Captures::default()),
                    entitlements: Arc::new(crate::leader::Entitlements::default()),
                    verify_limiter: Arc::new(crate::leader::VerifyLimiter::default()),
                    expiries: Default::default(),
                    throughput: Default::default(),
                    deploy_checks: Default::default(),
                    origin_hosts: Vec::new(),
                    remote: Default::default(),
                    updates: Default::default(),
                    alerts: Default::default(),
                    directives: Default::default(),
                    log_levels: Default::default(),
                    data_dir: data_dir_for_leader,
                };
                let tls = axum_server::tls_rustls::RustlsConfig::from_pem(cert_pem, key_pem)
                    .await
                    .unwrap();
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                listener.set_nonblocking(true).unwrap();
                let addr = listener.local_addr().unwrap();
                tx.send(addr.port()).unwrap();
                axum_server::tls_rustls::from_tcp_rustls(listener, tls)
                    .unwrap()
                    .serve(crate::leader::router(state).into_make_service())
                    .await
                    .unwrap();
            });
        });
        let port = rx.recv().expect("leader thread reports its bound port");
        let base = format!("https://127.0.0.1:{port}");

        let agent = crate::heartbeat::agent_trusting(Some(&ca_pem), true, crate::heartbeat::REQUEST_BUDGET).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if agent.get(format!("{base}/api/health")).call().is_ok() {
                break;
            }
            assert!(Instant::now() < deadline, "{base} never answered");
            std::thread::sleep(Duration::from_millis(20));
        }

        let code: serde_json::Value = agent
            .post(format!("{base}/api/enrollment-codes"))
            .send_json(serde_json::json!({}))
            .expect("minting an enrollment code succeeds")
            .body_mut()
            .read_json()
            .expect("valid JSON");
        assert!(code["ok"].as_bool().unwrap_or(false), "{code}");
        let code = code["code"]["value"].as_str().expect("ok implies an enrollment code");

        let enrolled: serde_json::Value = agent
            .post(format!("{base}/api/worker/enroll"))
            .send_json(serde_json::json!({ "code": code, "workerId": "w1" }))
            .expect("enroll request succeeds")
            .body_mut()
            .read_json()
            .expect("valid JSON");
        assert!(enrolled["ok"].as_bool().unwrap_or(false), "{enrolled}");
        let token = enrolled["token"].as_str().expect("ok implies a token");

        let repo = crate::leader::git::repo_path(&data_dir);
        crate::leader::git::init_bare_repo(&repo).unwrap();
        crate::leader::git::ensure_main_commit(&repo).unwrap();

        let ca_path = temp_dir("fetch-tls-e2e-ca").join("ca.pem");
        std::fs::create_dir_all(ca_path.parent().unwrap()).unwrap();
        std::fs::write(&ca_path, &ca_pem).unwrap();

        let clone_dir = temp_dir("fetch-tls-e2e-clone");
        fetch_deployed(&clone_dir, &base, token, &ca_path).expect("the fetch succeeds with the right authority");

        // Without the authority the leader's certificate is verified against, the same self-signed leader is
        // refused rather than trusted anyway: `ssl_verify` is not silently off.
        let untrusted = temp_dir("fetch-tls-e2e-clone-untrusted");
        let refused = fetch_deployed(&untrusted, &base, token, public_roots())
            .expect_err("a self-signed leader is refused without its authority");
        assert!(
            refused.starts_with(&format!(
                "fetching what the fleet runs failed: {base} presented a certificate this worker does not trust ([60] "
            )),
            "the fetch should fail on the TLS handshake and say so: {refused}"
        );

        // Enrolling against the same leader without its authority says the same, not that the leader is not there.
        let refused = match enroll(&base, code, "w2", None, true) {
            Err(e) => e.message().to_string(),
            Ok(_) => panic!("enrolled with a leader it does not trust"),
        };
        assert_eq!(
            refused,
            format!(
                "enrolling failed: {}",
                heartbeat::untrusted_certificate(&base, &"invalid peer certificate: UnknownIssuer")
            )
        );
    }

    /// A session this process began before the runtime started stays here, still filling or finished and waiting
    /// for its report to be sent. Forwarded, it would get a second driver under this worker's id.
    #[test]
    fn a_session_this_process_holds_is_not_forwarded_to_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let supervisor = supervisor_for(temp_dir("capture-served-here"));
        let admitted = supervisor.captures.admit(&[
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 60,
                ..capture_invitation("s1")
            },
            // Already past its deadline, so it is finished the first time it is asked whether it is open.
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 0,
                ..capture_invitation("s2")
            },
        ]);
        assert!(
            !supervisor.captures.open(&admitted[1]) && supervisor.captures.holds("s2"),
            "s2 is finished and still held"
        );
        *supervisor.invitations.lock() = Invitations {
            listed: ["s1".to_string(), "s2".to_string()].into(),
            queued: vec![capture_invitation("s1"), capture_invitation("s2")],
            ..Default::default()
        };

        assert!(
            !supervisor.route_invitations(Some(&mut handle)),
            "a session this process holds, filling or finished, was forwarded to the runtime"
        );
        assert!(
            supervisor.invitations.lock().queued.is_empty(),
            "a session this process holds was queued again"
        );
    }

    /// A runtime that starts again is granted each source with its ledger fetched afresh, whatever the leader's
    /// answer said when the source was first granted: the last runtime's reports have grown the ledger since.
    #[test]
    fn a_regrant_after_a_runtime_restart_fetches_the_ledger() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = listener.local_addr().expect("an address").port();
        let fetches = Arc::new(AtomicUsize::new(0));
        std::thread::spawn({
            let fetches = fetches.clone();
            move || {
                while let Ok((mut stream, _)) = listener.accept() {
                    use std::io::{Read, Write};
                    let mut buf = vec![0u8; 1 << 16];
                    let n = stream.read(&mut buf).unwrap_or(0);
                    if String::from_utf8_lossy(&buf[..n]).contains("/api/worker/ledger") {
                        fetches.fetch_add(1, Ordering::SeqCst);
                    }
                    let body = "{\"item\":\"a.log\",\"entry\":\"v1\"}\n";
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                }
            }
        });
        let dir = temp_dir("runtime-restart-holds");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-restart-holds-supervisor"));
        *supervisor.client.lock() =
            Arc::new(HeartbeatClient::new(format!("http://127.0.0.1:{port}"), "t", None, true).unwrap());

        supervisor.follow_holds(vec![hold_of("a", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 1);
        assert!(
            frames[0].contains(".ndjson"),
            "a grant went without its ledger: {}",
            frames[0]
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // The same answer, heard again by a runtime that has just started.
        supervisor.holds.lock().restarted();
        supervisor.follow_holds(vec![hold_of("a", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 2);
        assert!(
            frames[1].contains(".ndjson"),
            "a regrant after a restart went without its ledger: {}",
            frames[1]
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "the regrant fetched no ledger");
    }

    /// A pinned enrollment code says "this leader, verified". Spent over an address that presents no certificate, the
    /// secret and every heartbeat after it go out in clear text, and the authority is never used at all.
    #[test]
    fn an_authority_is_not_spent_against_an_address_that_presents_none() {
        let dir = temp_dir("authority-over-http");
        let refused = resolve_authority(&WorkerConfig {
            leader_ca_pem: Some(b"-----BEGIN CERTIFICATE-----".to_vec()),
            ..worker_config(&dir, "west")
        })
        .expect_err("an authority over plain HTTP");
        assert!(matches!(refused, Unresolved::Refused(_)), "{}", refused.message());
        assert!(refused.message().contains("clear text"), "{}", refused.message());
    }

    /// A leader that really does serve plain HTTP is a supported deployment, and a worker with nothing to verify
    /// with is not claiming otherwise.
    #[test]
    fn a_worker_with_nothing_to_verify_with_reaches_a_plain_http_leader() {
        let dir = temp_dir("nothing-over-http");
        match resolve_authority(&worker_config(&dir, "west")) {
            Ok(resolved) => assert_eq!(resolved, None),
            Err(e) => panic!("{}", e.message()),
        }
    }
}
