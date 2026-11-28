//! The worker process (design doc, Control plane): enrolls with a leader, heartbeats, and runs the bundle the leader
//! deploys.
//!
//! A deployment is one reader thread per source, [`WorkerConfig::thread_limit`] transform threads draining every
//! reader's lane, and one egress thread per destination. Each stage's size comes from its own limit: a source's shards
//! are divided across workers by the source's own protocol, transform is sized by cores, egress by what a destination
//! accepts.
//!
//! A worker runs nothing until the leader has answered it, after every start: the local git clone is a cache that
//! buys speed, not independence. Once running, it keeps running whether the leader is unreachable or rejects its
//! credential, unless `stop_after_unreachable_secs` says otherwise or an operator asks it to shut down through its
//! leader (`Supervisor::follow_directive`). The exception is a credential the leader no longer knows: a worker holding an enrollment code
//! enrolls again and restarts (`Supervisor::enroll_again`).
//!
//! Every thread in one process belongs to the one group named in `WorkerConfig::group_id`, which is why the
//! leader's answer is one policy for the process rather than one directive per thread.

use crate::sync::{Condvar, Mutex};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::Duration;

pub mod capture;
pub mod child;
pub mod held;
mod memory;
mod slot;
// What the sizing guide states of how a deployment is sized (`website/src/lib/worker-sizing.json`).
pub use memory::{BASELINE_BYTES, COLUMNAR_BYTES_PER_THREAD, LEAST_BATCH_BYTES, LEAST_COLUMNAR_BYTES, SENDER_BYTES};
pub mod deploy;
pub mod enroll;
pub mod fetch;
pub mod metrics_endpoint;
mod report;
mod supervisor;
use deploy::{ENROLL_RETRY_MAX, ENROLL_RETRY_MIN};
use enroll::{
    Unresolved, enroll, git_roots_path, host_name, load_credential, load_or_create_worker_id, repo_dir,
    resolve_authority_waiting, save_credential, write_git_roots,
};
use report::Owed;
use supervisor::{Exit, Holds, Invitations, Supervisor};

use crate::heartbeat::{self, HeartbeatClient};
use crate::metrics::Metrics;

/// Everything a worker needs before it can talk to a leader. Plain fields; the binary reads them from the environment.
pub struct WorkerConfig {
    pub leader_url: String,
    /// The certificate authority the leader's own certificate must chain to, copied from the leader's `ca.pem`.
    /// `None` for a leader running plain HTTP (`SMELTR_LEADER_TLS` false) or one behind a proxy holding a
    /// publicly issued certificate.
    pub leader_ca_pem: Option<Vec<u8>>,
    /// Whether the public roots verify the leader too, beside `leader_ca_pem` (`heartbeat::leader_roots`).
    pub leader_trust_public: bool,
    /// Where the leader keeps what it serves TLS with, for a worker running inside that leader's own process.
    ///
    /// Such a leader can replace its certificate without restarting, and a client built once from bytes handed
    /// over at startup would go on verifying against an authority nothing presents any more. Set only when this
    /// worker's leader is this process: anywhere else the directory is not ours to read.
    pub leader_authority_dir: Option<PathBuf>,
    pub group_id: String,
    pub thread_limit: usize,
    /// The bytes this worker sizes each deployment to (`memory::fit`). `None` gives every unset part its default.
    pub memory: Option<usize>,
    /// Identity, credential and git clone. Must survive a restart.
    pub state_dir: PathBuf,
    /// The enrollment code the operator gave this worker, as they pasted it. Spent for a credential on the first run,
    /// and again for a new identity where the leader no longer knows this worker's credential. Read for nothing else
    /// once `state_dir` holds one: an enrollment code left in a unit file after it was spent is no instruction.
    pub enrollment_code: Option<String>,
    /// How long this worker may go without a successful heartbeat before it stops its deployment. `None` means
    /// never. Known at startup, unlike a directive from the leader -- which is what lets this worker enforce it
    /// before its first successful heartbeat, the exact situation the setting exists for.
    pub stop_after_unreachable_secs: Option<u64>,
    /// How long this worker may hold a runtime it cannot confirm dead before it exits. `None` means never.
    pub exit_after_blocked_secs: Option<u64>,
    /// Whether this worker runs inside its leader's own process, where exiting would end the leader too. Such a
    /// worker restarts when asked and is never asked to shut down.
    pub in_leader: bool,
    /// Where this worker serves its metrics for Prometheus, bound already, or `None` to serve them nowhere.
    pub metrics_endpoint: Option<metrics_endpoint::MetricsEndpoint>,
}

/// When a worker holding `pem` can verify no leader at all: the last of its roots to expire.
///
/// A rotation leaves a worker holding the outgoing root beside the incoming one, and reporting the outgoing date
/// would warn about the very step that resolves it.
/// The roots in `pem`, by fingerprint: which authorities this worker would accept.
///
/// A leader rotating its own authority cannot sign under the new one until the fleet holds it, and an expiry date
/// does not say which root a worker has. This does.
fn fingerprints(pem: &[u8]) -> Vec<String> {
    match crate::leader::tls::describe_each(pem, "the leader's authority") {
        Ok(described) => described.into_iter().map(|d| d.fingerprint).collect(),
        Err(_) => Vec::new(),
    }
}

fn expires(pem: &[u8]) -> Option<i64> {
    match crate::leader::tls::describe_each(pem, "the leader's authority") {
        Ok(described) => described.iter().map(|d| d.not_after_millis).max(),
        Err(e) => {
            tracing::warn!(
                name: "authority_unreadable", target: "enrollment",
                error = %e,
                "could not read when this worker's copy of the leader's authority expires"
            );
            None
        }
    }
}

/// Check in, then heartbeat forever, redeploying whenever the leader deploys. Never returns.
pub fn run_worker(mut config: WorkerConfig) {
    std::fs::create_dir_all(&config.state_dir).expect("create worker state directory");

    let worker_id = load_or_create_worker_id(&config.state_dir);
    // `logs::start` runs before this process knows its role, so the buffer has been open since startup with
    // nothing to call itself. From here every event it carries says which worker spoke.
    crate::logs::set_worker(&worker_id);
    tracing::info!(
        name: "started", target: "processes",
        subject = %worker_id,
        group = %config.group_id,
        "worker starting"
    );

    // Settled before enrolling: the enrollment code names what to verify the leader with, and enrolling is the first
    // request that has to be verified.
    let leader_ca_pem = resolve_authority_waiting(&config);

    let token = match load_credential(&config.state_dir) {
        Some(t) => t,
        None => {
            // The binary checks `needs_an_enrollment_code` first and refuses to start with a message naming the
            // setting.
            let code = config.enrollment_code.as_deref().expect(
                "no persisted credential in state_dir and no enrollment code provided -- \
                     pass one on this worker's very first run",
            );
            // A first-boot worker whose leader is not up yet is a startup race, not a misconfiguration.
            let mut backoff = ENROLL_RETRY_MIN;
            let t = loop {
                match enroll(
                    &config.leader_url,
                    code,
                    &worker_id,
                    leader_ca_pem.as_deref(),
                    config.leader_trust_public,
                ) {
                    Ok(t) => break t,
                    Err(refused @ Unresolved::Refused(_)) => {
                        tracing::error!(
                            name: "was_refused", target: "enrollment",
                            error = %refused.message(),
                            "this worker cannot enroll with the enrollment code it was given"
                        );
                        crate::logs::stop();
                        std::process::exit(1);
                    }
                    Err(unreachable) => {
                        tracing::warn!(
                            name: "failed", target: "enrollment",
                            error = %unreachable.message(),
                            retry_in = ?backoff,
                            "enrollment failed, and will be retried"
                        );
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(ENROLL_RETRY_MAX);
                    }
                }
            };
            if let Err(e) = save_credential(&config.state_dir, &t) {
                // The enrollment code is spent, and this token is the only thing that came back. Starting without it
                // means enrolling again with an enrollment code that no longer works, so stopping here is what leaves
                // an operator something to fix.
                tracing::error!(
                    name: "credential_not_saved", target: "enrollment",
                    error = %e,
                    "this worker enrolled and could not keep the credential it was given, so it would have to \
                     enroll again with an enrollment code that is now spent"
                );
                crate::logs::stop();
                std::process::exit(1);
            }
            tracing::info!(
                name: "enrolled", target: "enrollment",
                path = %config.state_dir.display(),
                "enrolled, and the credential is saved"
            );
            t
        }
    };

    // Git's TLS trust config wants a path, not bytes.
    let git_roots = git_roots_path(&config.state_dir);
    write_git_roots(&git_roots, leader_ca_pem.as_deref(), config.leader_trust_public)
        .expect("write what git's fetch trusts of the leader");

    let repo_dir = repo_dir(&config.state_dir);

    // The process's, not a deployment's: a capture in flight when a redeploy lands is one somebody is still watching,
    // and losing it would be losing their records rather than restarting their session.
    let captures = Arc::new(capture::session::Captures::default());
    // The supervisor's own, for the life of the process. Its heartbeat reports from it, and a capture this process
    // serves reads it and reports into it under its own label, so a worker running nothing still has somewhere to
    // report from. A runtime builds a registry of its own.
    let registry = Arc::new(Metrics::new());
    let metrics_endpoint = config.metrics_endpoint.take();

    let supervisor = Arc::new(Supervisor {
        // The authority this worker resolved for itself, which is not always the one its configuration named: an
        // enrollment code pins one of its own, and a worker inside a leader's process follows what that leader serves
        // under.
        client: Mutex::new(Arc::new(
            HeartbeatClient::new(
                &config.leader_url,
                &token,
                leader_ca_pem.as_deref(),
                config.leader_trust_public,
            )
            .expect("build heartbeat client"),
        )),
        // What the leader would say about its own copy is not what stops this worker: the copy this worker holds
        // is what its verification uses. A leader still serving under a root that is itself running out is the
        // leader's own page to say so.
        authority_expires_millis: Mutex::new(leader_ca_pem.as_deref().and_then(expires)),
        trusting: Mutex::new(leader_ca_pem),
        worker_id,
        token,
        git_roots,
        repo_dir,
        captures,
        registry,
        secrets: Mutex::new(crate::topology::secrets::HeldSecrets::default()),
        last_contact: Mutex::new(None),
        heartbeat_failing: Default::default(),
        log_levels: Default::default(),
        sender_fields: Default::default(),
        deployed_cue: Mutex::new(None),
        target: Mutex::new(None),
        arrived: Condvar::new(),
        runtime: Mutex::new(None),
        owed: Mutex::new(Owed::default()),
        commit: Mutex::new(None),
        supervising: Mutex::new(heartbeat::Supervising {
            host_name: host_name(),
            ..Default::default()
        }),
        resources: Mutex::new(crate::resources::Sampler::new(config.state_dir.clone())),
        invitations: Mutex::new(Invitations::default()),
        outbox: Mutex::new(Vec::new()),
        offline_stop: AtomicBool::new(false),
        mirror_due: AtomicBool::new(false),
        logs_mirror: Mutex::new(None),
        exit: Mutex::new(Exit::Running),
        exit_changed: Condvar::new(),
        enrolled_again_at: Mutex::new(None),
        took: Mutex::new(None),
        restart_due: AtomicBool::new(false),
        presenting: Mutex::new(Vec::new()),
        holds: Arc::new(Mutex::new(Holds::default())),
        receiver_sockets: Mutex::new(crate::io::receiver::Sockets::default()),
        heartbeat_interval_ms: AtomicU64::new(crate::startup_config::DEFAULT_HEARTBEAT_INTERVAL.as_millis() as u64),
        config,
    });
    // One worker per process, so this is set once. A second would be a test running two in one process, and the
    // first is the one a signal ends.
    let _ = RUNNING.set(supervisor.clone());

    if let Some(port) = metrics_endpoint {
        let scraping = supervisor.clone();
        match port.serve(move || scraping.scrape()) {
            Ok(address) => tracing::info!(
                name: "metrics_endpoint", target: "logs",
                address = %address,
                path = metrics_endpoint::PATH,
                "serving metrics for Prometheus"
            ),
            // Bound already, so what is left to fail is the server's own runtime, which every receiver needs too.
            Err(e) => tracing::error!(
                name: "metrics_endpoint_failed", target: "logs",
                error = %e,
                "this worker could not serve its metrics endpoint"
            ),
        }
    }

    tracing::info!(
        name: "awaiting_first_heartbeat", target: "enrollment",
        "nothing runs until this worker has checked into the leader with a heartbeat request"
    );

    // Three schedules, because only one of them can stall. Stopping a deployment joins threads that may never
    // return, and a worker whose heartbeat and discovery were behind that join could not be told to run anything
    // else -- which is the state this separation exists to make unreachable.
    let discovering = supervisor.clone();
    crate::sync::spawn("smeltr-discovery", move || discovering.discover_forever()).expect("spawn the discovery thread");
    let deploying = supervisor.clone();
    crate::sync::spawn("smeltr-deployer", move || deploying.deploy_forever()).expect("spawn the deployment thread");
    // A fourth, for the one thing a worker sends that is not on anybody's clock: a capture is as big as the
    // leader allowed, and neither schedule above may wait behind it.
    let uploading = supervisor.clone();
    crate::sync::spawn("smeltr-capture-upload", move || uploading.upload_forever())
        .expect("spawn the capture upload thread");
    // The heartbeat keeps this thread, which is the one the process was given: a worker that stopped heartbeating
    // has stopped being a worker, whatever else is still running.
    supervisor.heartbeat_forever()
}

/// Fold `incoming` into `base` by session: a session already present has its entry replaced with the incoming
/// one, since `incoming` is always the fresher of the two -- newly finished captures over what the outbox already
/// held, or what arrived while a failed upload was in flight over the copy that failed. A session `incoming`
/// does not name is left exactly where `base` had it.
///
/// A final report already queued is never replaced by a progress report for the same session: a runtime
/// releases its local session as soon as it writes a final report to its own pipe, not once the leader has it
/// (`docs/status.md`), so a repeated invitation can re-admit that session and start it filling again while the
/// original final report is still waiting to go out. Its own next progress report must not erase what the
/// finished capture already caught.
fn merge_owed(base: &mut Vec<crate::heartbeat::CaptureReport>, incoming: Vec<crate::heartbeat::CaptureReport>) {
    for report in incoming {
        match base.iter_mut().find(|held| held.session == report.session) {
            Some(held) if held.finished.is_some() && report.finished.is_none() => {}
            Some(held) => *held = report,
            None => base.push(report),
        }
    }
}

/// Drop what is waiting until the outbox is within its bound. Every path that puts a report there ends here,
/// because one that did not would be the path that grows without limit.
///
/// The oldest progress report goes first, however many finished reports sit behind it: a progress report is one
/// growth tick away from being offered again, where a finished one -- once a live runtime has written it home
/// and released its own copy -- is gone for good if this worker does not keep it. Only once no progress report
/// is left does a finished one become the oldest thing here, and so the one dropped.
fn trim_outbox(outbox: &mut Vec<crate::heartbeat::CaptureReport>) {
    let Some(over) = outbox.len().checked_sub(CAPTURES_WAITING).filter(|n| *n > 0) else {
        return;
    };
    for _ in 0..over {
        let victim = outbox.iter().position(|r| r.finished.is_none()).unwrap_or(0);
        outbox.remove(victim);
    }
    tracing::warn!(
        name: "dropped", target: "captures",
        dropped = over,
        waiting = CAPTURES_WAITING,
        "more captures are waiting for the leader than this worker will hold, so some are dropped"
    );
}

/// The next batch to upload, oldest first, drained rather than copied out from under the lock. What stays behind
/// is what a concurrent `owe_captures` sees and counts against the cap, so a slow batch never leaves the outbox
/// holding more than the reports still queued behind it.
fn next_upload_batch(outbox: &Mutex<Vec<crate::heartbeat::CaptureReport>>) -> Vec<crate::heartbeat::CaptureReport> {
    let mut outbox = outbox.lock();
    let take = CAPTURE_UPLOADS_AT_ONCE.min(outbox.len());
    outbox.drain(..take).collect()
}

/// How many capture uploads may be in flight. Each is allowed a budget far past a heartbeat's, so one that spends
/// it must not be what a session behind it waits on.
const CAPTURE_UPLOADS_AT_ONCE: usize = 4;

/// How many finished captures may wait for a leader that is not taking them. Each is bounded by the ceilings the
/// leader set when it invited one, so this bounds the memory a worker spends holding them.
const CAPTURES_WAITING: usize = 32;

/// How long a runtime has to load, compile, open its connectors and say so. Kafka alone gives a client thirty
/// seconds to set itself up, and a bundle may name several, so this is generous: what it bounds is a startup that
/// will never finish, not one that is merely slow.
const STARTUP_BUDGET: Duration = Duration::from_secs(180);

/// How long a cooperative stop is given. It has to cover the readers' drain (`DRAIN_TIMEOUT`), the retries an egress
/// thread makes while it finishes, and a destination's own stall threshold -- a budget shorter than that sequence
/// would force-kill workers that were about to finish.
const GRACEFUL_STOP_BUDGET: Duration = Duration::from_secs(90);

/// How long the operating system is given to make a killed process tree gone, after which its exit is not
/// confirmed and nothing may take its place.
const HARD_STOP_BUDGET: Duration = Duration::from_secs(30);

/// How long a process asked to end waits for its runtime to be confirmed gone. A stop's whole allowance -- the
/// frame that asks, the drain and the kill -- twice over: a signal can land while the deployer is already inside
/// a start or a stop, each bounded the same way, and the stop it asks for comes after.
const EXIT_BUDGET: Duration = Duration::from_secs(
    2 * (child::CONTROL_FRAME_BUDGET.as_secs() + GRACEFUL_STOP_BUDGET.as_secs() + HARD_STOP_BUDGET.as_secs()),
);

/// How long a worker on its way out gives its leader to take the notice that it is stopping: one beat already on
/// its way, and the notice behind it, each allowed its retry. A leader that takes longer is told nothing, and reads
/// the worker as silent.
const NOTICE_BUDGET: Duration = Duration::from_secs(4 * heartbeat::REQUEST_BUDGET.as_secs());

/// The longest [`stop_before_exit`] takes: its runtime's end, then its leader's notice, each given all it gets.
pub const STOP_BUDGET: Duration = EXIT_BUDGET.saturating_add(NOTICE_BUDGET);

/// How often a worker its leader no longer knows tries its enrollment code again.
const ENROLL_AGAIN_EVERY: Duration = Duration::from_secs(60);

/// What a worker that enrolled again exits with, so it is started again as the new worker. It is sysexits'
/// temporary failure: a supervisor that restarts only a service that failed restarts this one too.
const ENROLLED_AGAIN_EXIT: i32 = 75;

/// What a worker blocked for too long exits with: a failure, so a supervisor that restarts only a service that
/// failed restarts this one.
const BLOCKED_EXIT: i32 = 75;

/// The worker this process runs, once it runs one. What a signal ends before the process does.
static RUNNING: std::sync::OnceLock<Arc<Supervisor>> = std::sync::OnceLock::new();

/// Ends this process's deployment before the process ends: the runtime drains, commits and closes its consumers, as it
/// does for a redeploy. Returns once the runtime is confirmed gone, or at once where this process
/// runs no worker or its worker has not yet checked in.
///
/// Without this a worker's exit leaves its runtime to find out from its closed pipe. Where the supervisor is a
/// container's first process that never happens: its exit ends every process in the container, the runtime
/// mid-batch among them, and the consumer group waits out a session timeout for a member that never left.
pub fn stop_before_exit() {
    if let Some(supervisor) = RUNNING.get() {
        supervisor.stop_for_exit();
    }
}

#[cfg(test)]
pub(crate) mod tests {

    use crate::sync::{Condvar, Mutex};

    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64};

    use std::time::{Duration, Instant};

    use crate::heartbeat::{self, HeartbeatClient, HeartbeatRequest};
    use crate::leader::git::content_id;
    use crate::metrics::Metrics;

    use crate::worker::deploy::Deployment;
    use crate::worker::report::COUNTERS_BYTES_PER_HEARTBEAT;
    use crate::worker::report::Reporting;
    use crate::worker::report::Window;
    use crate::worker::report::build_heartbeat_request;
    use crate::worker::report::record_log_counts;
    use crate::worker::report::record_memory_gauge;
    use crate::worker::report::take_window;
    use crate::worker::supervisor::start_deployment;

    use super::*;
    use std::process::Command;

    /// `ureq` and `axum-server` take the process's rustls provider, and `main` is what installs it. A test that
    /// opens a TLS connection installs the same one.
    pub(crate) fn install_crypto_provider() {
        static INSTALLED: std::sync::Once = std::sync::Once::new();
        INSTALLED.call_once(|| {
            rustls::crypto::aws_lc_rs::default_provider()
                .install_default()
                .expect("install rustls crypto provider");
        });
    }

    pub(crate) fn sample(metric: &str) -> crate::heartbeat::MetricSampleDto {
        crate::heartbeat::MetricSampleDto {
            metric: metric.to_string(),
            labels: vec![],
            value: crate::heartbeat::MetricValueDto::Counter(1),
        }
    }

    /// A runtime that released its session the moment it wrote a final report can be re-admitted by a repeated
    /// invitation and start filling again -- but its own progress report must not erase the final one still
    /// queued for upload.
    #[test]
    fn merge_owed_never_lets_a_progress_report_replace_a_queued_final_one() {
        let mut base = vec![crate::heartbeat::CaptureReport {
            session: "s1".to_string(),
            worker_id: "w1".to_string(),
            batches: vec![crate::heartbeat::CaptureBatch {
                columns: vec![crate::heartbeat::CaptureColumn {
                    name: "_raw".to_string(),
                    ty: "str".to_string(),
                }],
                rows: vec![crate::heartbeat::CapturedRow {
                    values: vec![serde_json::Value::String("a".to_string())],
                    failed: vec![],
                    worker: None,
                }],
            }],
            finished: Some(crate::heartbeat::CaptureEnd::Matches),
            sql: None,
            avro: Vec::new(),
        }];

        merge_owed(
            &mut base,
            vec![crate::heartbeat::CaptureReport {
                session: "s1".to_string(),
                worker_id: "w1".to_string(),
                batches: vec![],
                finished: None,
                sql: None,
                avro: Vec::new(),
            }],
        );

        assert_eq!(base.len(), 1);
        assert_eq!(base[0].batches.len(), 1, "the queued final report's rows survived");
        assert!(
            matches!(base[0].finished, Some(crate::heartbeat::CaptureEnd::Matches)),
            "a progress report replaced a final one still waiting to go out"
        );
    }

    pub(crate) fn invited(session: &str) -> crate::heartbeat::Invited {
        crate::heartbeat::Invited::Readable(Box::new(capture_invitation(session)))
    }

    /// A finished report is unrecoverable if this worker drops it -- a live runtime already released its own
    /// copy the moment it wrote it home. A progress report is only ever a growth tick away from being offered
    /// again, so it goes first however much older a finished report sitting behind it is.
    #[test]
    fn trim_outbox_drops_progress_reports_before_finished_ones() {
        fn report(session: &str, finished: Option<crate::heartbeat::CaptureEnd>) -> crate::heartbeat::CaptureReport {
            crate::heartbeat::CaptureReport {
                session: session.to_string(),
                worker_id: "w1".to_string(),
                batches: vec![],
                finished,
                sql: None,
                avro: Vec::new(),
            }
        }

        let mut outbox = vec![
            report("f1", Some(crate::heartbeat::CaptureEnd::Bytes)),
            report("f2", Some(crate::heartbeat::CaptureEnd::Bytes)),
        ];
        for i in 0..(CAPTURES_WAITING - 1) {
            outbox.push(report(&format!("p{i}"), None));
        }
        assert_eq!(outbox.len(), CAPTURES_WAITING + 1, "one past the bound");

        trim_outbox(&mut outbox);

        let sessions: Vec<&str> = outbox.iter().map(|r| r.session.as_str()).collect();
        assert_eq!(outbox.len(), CAPTURES_WAITING);
        assert!(
            sessions.contains(&"f1") && sessions.contains(&"f2"),
            "the oldest entries were finished reports and should have survived: {sessions:?}"
        );
        assert!(
            !sessions.contains(&"p0"),
            "the oldest progress report should have been dropped instead: {sessions:?}"
        );
    }

    /// A slow upload must not empty the outbox behind it: what stays is what `owe_captures` still counts against
    /// the cap. Taking the whole outbox for one upload pass let it grow to twice its bound while a batch of four
    /// spent minutes on the reports already drained out from under it.
    #[test]
    fn an_upload_batch_never_takes_more_than_it_is_uploading_at_once() {
        let outbox = Mutex::new(
            (0..CAPTURES_WAITING)
                .map(|i| crate::heartbeat::CaptureReport {
                    session: format!("s{i}"),
                    worker_id: "w1".to_string(),
                    batches: vec![],
                    finished: Some(crate::heartbeat::CaptureEnd::Bytes),
                    sql: None,
                    avro: Vec::new(),
                })
                .collect(),
        );

        let batch = next_upload_batch(&outbox);
        assert_eq!(
            batch.len(),
            CAPTURE_UPLOADS_AT_ONCE,
            "a batch took more than this worker uploads at once"
        );
        assert_eq!(batch[0].session, "s0", "the oldest was not what a batch took first");
        assert_eq!(
            outbox.lock().len(),
            CAPTURES_WAITING - CAPTURE_UPLOADS_AT_ONCE,
            "what a batch left behind is what the cap must still count -- taking the whole outbox at once left \
             nothing for a concurrent arrival to be capped against"
        );
    }

    pub(crate) fn source_key(source: &str) -> heartbeat::SourceKey {
        heartbeat::SourceKey {
            source: source.to_string(),
            place: format!("s3://logs/{source}/"),
        }
    }

    pub(crate) fn progress_of(source: &str, entries: usize, cursor: &str) -> heartbeat::SourceProgress {
        heartbeat::SourceProgress {
            key: source_key(source),
            progress: crate::io::Progress {
                cursor: Some(cursor.to_string()),
                added: (0..entries)
                    .map(|i| heartbeat::LedgerEntry {
                        item: format!("{source}-{i}"),
                        entry: String::new(),
                    })
                    .collect(),
                removed: vec![],
            },
        }
    }

    pub(crate) fn ledger_entries(progress: &[heartbeat::SourceProgress]) -> usize {
        progress
            .iter()
            .map(|p| p.progress.added.len() + p.progress.removed.len())
            .sum()
    }

    pub(crate) fn hold_of(source: &str, cursor: &str) -> heartbeat::Hold {
        heartbeat::Hold {
            key: source_key(source),
            cursor: Some(cursor.to_string()),
        }
    }

    pub(crate) fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-worker-test-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    pub(crate) fn git_ok(args: &[&str], cwd: &Path) {
        let status = Command::new("git").args(args).current_dir(cwd).status().unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    /// A fixture's own `HEAD`, read through `gix` rather than the git binary -- these fixtures are still built with
    /// real git (`git_ok`), but nothing here needs to shell out just to read back what it wrote.
    pub(crate) fn head_of(dir: &Path) -> String {
        gix::open(dir).unwrap().head_id().unwrap().to_string()
    }

    pub(crate) fn write(root: &Path, path: &str, body: &str) {
        let full = root.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, body).unwrap();
    }

    /// A checkout laid out the way the leader's repository is: two groups and `shared/`.
    pub(crate) fn repo(name: &str) -> PathBuf {
        let dir = temp_dir(name);
        std::fs::create_dir_all(&dir).unwrap();
        git_ok(&["init", "--quiet", "-b", "main"], &dir);
        git_ok(&["config", "user.email", "test@example.com"], &dir);
        git_ok(&["config", "user.name", "test"], &dir);
        write(&dir, "groups/west/system.json", r#"{"version":1}"#);
        write(&dir, "groups/east/system.json", r#"{"version":1}"#);
        write(&dir, "shared/sources.json", "[]");
        git_ok(&["add", "-A"], &dir);
        git_ok(&["commit", "--quiet", "-m", "first"], &dir);
        dir
    }

    /// `main` moves for every group, so this is the common case: nothing to do but remember the commit.
    #[test]
    fn another_group_s_change_leaves_this_group_s_content_alone() {
        let dir = repo("unrelated");
        let before = head_of(&dir);

        write(&dir, "groups/east/sources.json", r#"[{"id":"s"}]"#);
        let after = commit(&dir, "east only");

        assert_ne!(before, after, "the commit moved");
        assert_eq!(
            content_id(&dir, &before, "west").unwrap(),
            content_id(&dir, &after, "west").unwrap(),
            "west runs the same configuration, so nothing should restart"
        );
    }

    /// The leader's name for what a group runs changes exactly when a worker would restart: a commit that leaves the
    /// group alone keeps the name, one that changes the group gives it a new one, and a commit the leader cannot read
    /// has none.
    #[test]
    fn the_leader_names_a_group_s_config_by_its_content() {
        let data = temp_dir("configs");
        std::fs::create_dir_all(data.join("repos")).unwrap();
        let dir = crate::leader::git::repo_path(&data);
        std::fs::rename(repo("configs-repo"), &dir).unwrap();
        let before = head_of(&dir);
        write(&dir, "groups/east/sources.json", r#"[{"id":"s"}]"#);
        let east = commit(&dir, "east only");
        write(&dir, "groups/west/sources.json", r#"[{"id":"s"}]"#);
        let west = commit(&dir, "west");

        let key = |commit: &str| Some(content_id(&dir, commit, "west").ok()?.key());
        assert!(key(&before).is_some());
        assert_eq!(key(&before), key(&east), "a change to east renamed west");
        assert_ne!(key(&east), key(&west), "a change to west kept its name");
        assert_eq!(key("0000000000000000000000000000000000000000"), None);
    }

    /// Only the leader reads samples and tests (design doc, Config plane). The GUI saves a sample to `shared/` unless
    /// told otherwise, and every group draws on `shared/`.
    #[test]
    fn a_sample_or_a_test_leaves_every_group_s_content_alone() {
        let dir = repo("samples");
        let before = head_of(&dir);

        write(
            &dir,
            "shared/samples/orders.json",
            r#"{"id":"orders","name":"orders","columns":[],"rows":[]}"#,
        );
        write(
            &dir,
            "groups/west/samples/west.json",
            r#"{"id":"west","name":"west","columns":[],"rows":[]}"#,
        );
        write(&dir, "groups/west/tests/west.json", "{}");
        let after = commit(&dir, "samples and a test");

        for group in ["west", "east"] {
            assert_eq!(
                content_id(&dir, &before, group).unwrap(),
                content_id(&dir, &after, group).unwrap(),
                "{group} runs what it ran"
            );
        }
    }

    /// Anything else in a group's folder counts, a file the loader does not name included: a lookup file is found by
    /// the path a table gives, not by a list.
    #[test]
    fn a_file_beside_samples_still_moves_its_group_s_content() {
        let dir = repo("lookups");
        let before = head_of(&dir);

        write(&dir, "groups/west/lookups/users.csv", "name,shell\nroot,/bin/sh\n");
        let after = commit(&dir, "a lookup file");

        assert_ne!(
            content_id(&dir, &before, "west").unwrap(),
            content_id(&dir, &after, "west").unwrap()
        );
    }

    #[test]
    fn a_change_to_this_group_s_own_subtree_moves_its_content() {
        let dir = repo("own");
        let before = head_of(&dir);

        write(&dir, "groups/west/sources.json", r#"[{"id":"s"}]"#);
        let after = commit(&dir, "west");

        assert_ne!(
            content_id(&dir, &before, "west").unwrap(),
            content_id(&dir, &after, "west").unwrap()
        );
    }

    /// A group loads `shared/` merged with its own, so a shared change is its change.
    #[test]
    fn a_shared_change_moves_every_group_s_content() {
        let dir = repo("shared");
        let before = head_of(&dir);

        write(&dir, "shared/sources.json", r#"[{"id":"s"}]"#);
        let after = commit(&dir, "shared");

        for group in ["west", "east"] {
            assert_ne!(
                content_id(&dir, &before, group).unwrap(),
                content_id(&dir, &after, group).unwrap(),
                "{group} reads shared/"
            );
        }
    }

    /// A deleted group and a never-authored one look the same to `content_id`, so the worker's own state is what
    /// tells them apart: something running means the commit removed it, and it has to stop.
    #[test]
    fn removing_a_group_is_distinguishable_from_never_having_authored_it() {
        let dir = repo("removed");
        let authored = content_id(&dir, "HEAD", "west").unwrap();
        assert!(authored.group.is_some());

        std::fs::remove_dir_all(dir.join("groups").join("west")).unwrap();
        let after = commit(&dir, "delete west");

        let removed = content_id(&dir, &after, "west").unwrap();
        assert_eq!(removed.group, None);
        assert_ne!(removed, authored, "the deletion is a change, not a no-op");
        // `shared/` is still there, so this is not "the whole tree went away".
        assert!(removed.shared.is_some());
    }

    /// A group nobody has authored, and an unsafe id, are answers rather than errors -- and they are not each other's.
    #[test]
    fn a_group_the_commit_does_not_hold_has_no_content() {
        let dir = repo("absent");
        let head = head_of(&dir);

        let missing = content_id(&dir, &head, "nobody-authored-this").unwrap();
        assert_eq!(missing.group, None);
        assert!(missing.shared.is_some(), "shared/ is there whether or not the group is");
        assert_ne!(missing, content_id(&dir, &head, "west").unwrap());
    }

    pub(crate) fn worker_config(dir: &Path, group: &str) -> WorkerConfig {
        WorkerConfig {
            leader_url: "http://127.0.0.1:0".into(),
            leader_ca_pem: None,
            leader_trust_public: true,
            leader_authority_dir: None,
            group_id: group.to_string(),
            thread_limit: 1,
            memory: None,
            state_dir: dir.to_path_buf(),
            enrollment_code: None,
            stop_after_unreachable_secs: None,
            exit_after_blocked_secs: None,
            in_leader: false,
            metrics_endpoint: None,
        }
    }

    /// Commits to `dir` group `west` reading HTTP receiver `in`, on `port` under token `t`, into Elasticsearch, and
    /// answers the commit.
    pub(crate) fn receiver_into_elasticsearch(dir: &Path, port: u16) -> String {
        write(
            dir,
            "groups/west/sources.json",
            &format!(
                r#"[{{"id":"in","type":"httpReceiver","port":{port},"tokens":{{"t":{{"secret":"t","version":1}}}}}}]"#
            ),
        );
        write(
            dir,
            "groups/west/destinations.json",
            r#"[{"id":"es","type":"elasticsearch","url":"http://127.0.0.1:1","defaultIndex":"i"}]"#,
        );
        write(
            dir,
            "groups/west/pipelines/p.json",
            r#"{"id":"p","name":"p","steps":[]}"#,
        );
        write(
            dir,
            "groups/west/routes.json",
            r#"[{"id":"r","source":"in","pipeline":"p","deliver":[{"to":["es"]}]}]"#,
        );
        commit(dir, "a receiver into Elasticsearch")
    }

    /// Starts a deployment of a metrics source, routed by `routes`, with a Kafka destination nobody answers for, and
    /// returns it three seconds later: long enough for the source to hand over a batch.
    pub(crate) fn started_unanswered(name: &str, routes: &str) -> Deployment {
        let dir = repo(name);
        write(&dir, "groups/west/system.json", r#"{"version":1}"#);
        write(
            &dir,
            "groups/west/sources.json",
            r#"[{"id":"m","type":"metrics","bucketSeconds":1}]"#,
        );
        write(
            &dir,
            "groups/west/destinations.json",
            r#"[{"id":"d","type":"kafka","brokers":"127.0.0.1:1","defaultTopic":"t"}]"#,
        );
        write(
            &dir,
            "groups/west/pipelines/p.json",
            r#"{"id":"p","name":"p","steps":[]}"#,
        );
        write(&dir, "groups/west/routes.json", routes);
        let head = commit(&dir, name);
        let spec = child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: head,
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: None,
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
            incarnation: 1,
        };
        let deployment = start_deployment(&spec, &child::Runtime::default()).unwrap();
        std::thread::sleep(Duration::from_secs(3));
        deployment
    }

    pub(crate) fn capture_invitation(session: &str) -> crate::heartbeat::CaptureInvitation {
        crate::heartbeat::CaptureInvitation {
            raw: false,
            session: session.to_string(),
            group: "g".to_string(),
            destination: None,
            source: Some(crate::config_file::SourceDto {
                id: "orders".to_string(),
                kind: crate::config_file::SourceKindDto::Kafka(crate::config_file::KafkaSourceDto {
                    unknown: Default::default(),
                    schema_registry: None,
                    read: Default::default(),
                    brokers: "b1:9092".to_string(),
                    topics: vec!["orders".to_string()],
                    group_id: "production-group".to_string(),
                    tls: Default::default(),
                    start: Default::default(),
                    stop: None,
                    fetch_bytes: Default::default(),
                    encoding: Default::default(),
                    props: Default::default(),
                }),
            }),
            filter: None,
            start: None,
            max_matches: 1,
            max_bytes: 1,
            deadline_secs: 1,
            secrets: vec![],
        }
    }

    /// A beat built from a new window, as `Supervisor::next_beat` builds one: `deployed` is what the runtime's
    /// report holds.
    pub(crate) fn beat_from(
        about: Reporting<'_>,
        deployed: Option<&child::RuntimeReport>,
        registry: &Metrics,
    ) -> (HeartbeatRequest, Window) {
        record_log_counts(registry, "supervisor");
        record_memory_gauge(registry, "supervisor");
        let mut held = deployed.cloned();
        let window = take_window(registry, held.as_mut(), COUNTERS_BYTES_PER_HEARTBEAT, &mut None);
        let state = held.as_ref().map(|held| held.state.clone());
        let req = build_heartbeat_request(about, state.as_ref(), &window, 1, &Default::default());
        (req, window)
    }

    /// A fake runtime that reads its start frame, as a real one does, then leaves at once -- confirmed dead
    /// rather than merely given time, so a race that finds its pipe still open fails the test that uses this
    /// rather than passing it for the wrong reason.
    pub(crate) fn dead_pipe_runtime(inbox: &Arc<child::RuntimeInbox>) -> child::RuntimeHandle {
        let cmd = crate::process::shell("read -r _; exit 0", "set /p _= & exit 0");
        let mut handle = child::RuntimeHandle::start_as(
            cmd,
            child::StartSpec {
                state_dir: std::path::PathBuf::from("/nonexistent"),
                repo_dir: std::path::PathBuf::from("/nonexistent"),
                commit: "c0ffee".to_string(),
                group_id: "g".to_string(),
                thread_limit: 1,
                memory: None,
                heartbeat_interval: Duration::from_secs(1),
                worker_id: "w1".to_string(),
                secrets: vec![],
                incarnation: 1,
            },
            inbox,
        )
        .expect("a runtime stands up");
        let dead = (0..500).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            matches!(handle.exited(), child::Exit::Confirmed(_))
        });
        assert!(
            dead,
            "the fake runtime did not exit in time for this test to mean anything"
        );
        handle
    }

    /// What git's fetch trusts of a leader nobody pinned, written once for every test.
    pub(crate) fn public_roots() -> &'static Path {
        static ROOTS: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
        ROOTS.get_or_init(|| {
            let dir = temp_dir("public-roots");
            std::fs::create_dir_all(&dir).unwrap();
            let path = git_roots_path(&dir);
            write_git_roots(&path, None, true).unwrap();
            path
        })
    }

    /// A leader that accepts every connection and answers none, on the port this returns.
    ///
    /// This is the stall a budget exists for: the socket is open, so nothing reports a failure on its own, and an
    /// unbounded request would wait on it for as long as the leader stayed up.
    pub(crate) fn silent_leader() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = listener.local_addr().expect("an address").port();
        std::thread::spawn(move || {
            // Every accepted connection is held, never answered, until the test ends.
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept() {
                held.push(stream);
            }
        });
        port
    }

    /// A fake runtime that writes every frame it is sent to `file`, one per line, and reads until its pipe closes.
    pub(crate) fn recording_runtime(file: &Path, inbox: &Arc<child::RuntimeInbox>) -> child::RuntimeHandle {
        let file = file.display();
        // PowerShell, because it writes each line as it reads it; findstr held its output until its input ended.
        // One writer, opened once and sharing the file, because the test reads it while it is written: a writer
        // opened per line (Add-Content) is refused whenever that read holds the file.
        let cmd = crate::process::shell(
            &format!("cat > '{file}'"),
            &format!(
                "powershell -NoProfile -Command \"$w = [IO.StreamWriter]::new([IO.FileStream]::new('{file}', 'Create', 'Write', 'ReadWrite')); $w.AutoFlush = $true; while (($l = [Console]::In.ReadLine()) -ne $null) {{ $w.WriteLine($l) }}\""
            ),
        );
        child::RuntimeHandle::start_as(
            cmd,
            child::StartSpec {
                state_dir: std::path::PathBuf::from("/nonexistent"),
                repo_dir: std::path::PathBuf::from("/nonexistent"),
                commit: "c0ffee".to_string(),
                group_id: "g".to_string(),
                thread_limit: 1,
                memory: None,
                heartbeat_interval: Duration::from_secs(1),
                worker_id: "w1".to_string(),
                secrets: vec![],
                incarnation: 1,
            },
            inbox,
        )
        .expect("a runtime stands up")
    }

    /// Route the holds until `file` records `frames` holds frames, and answer them.
    pub(crate) fn routed_until(
        supervisor: &Supervisor,
        handle: &mut child::RuntimeHandle,
        file: &Path,
        frames: usize,
    ) -> Vec<String> {
        let begun = Instant::now();
        loop {
            assert!(!supervisor.route_holds(Some(&mut *handle)));
            let lines: Vec<String> = std::fs::read_to_string(file)
                .unwrap_or_default()
                .lines()
                .filter(|l| l.contains(r#""kind":"holds""#))
                .map(str::to_string)
                .collect();
            if lines.len() >= frames {
                return lines;
            }
            assert!(begun.elapsed() < Duration::from_secs(5), "holds never sent: {lines:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub(crate) fn commit(dir: &Path, message: &str) -> String {
        git_ok(&["add", "-A"], dir);
        git_ok(&["commit", "--quiet", "-m", message], dir);
        head_of(dir)
    }

    pub(crate) fn supervisor_for(state_dir: PathBuf) -> Supervisor {
        Supervisor {
            client: Mutex::new(Arc::new(
                HeartbeatClient::new("http://127.0.0.1:1", "t", None, true).expect("a client that talks to nothing"),
            )),
            trusting: Mutex::new(None),
            authority_expires_millis: Mutex::new(None),
            worker_id: "w1".to_string(),
            token: "t".to_string(),
            git_roots: PathBuf::new(),
            repo_dir: repo_dir(&state_dir),
            captures: Arc::new(capture::session::Captures::default()),
            registry: Arc::new(Metrics::new()),
            secrets: Mutex::new(crate::topology::secrets::HeldSecrets::default()),
            last_contact: Mutex::new(None),
            heartbeat_failing: Default::default(),
            log_levels: Default::default(),
            sender_fields: Default::default(),
            deployed_cue: Mutex::new(None),
            target: Mutex::new(None),
            arrived: Condvar::new(),
            runtime: Mutex::new(None),
            owed: Mutex::new(Owed::default()),
            commit: Mutex::new(None),
            supervising: Mutex::new(heartbeat::Supervising::default()),
            resources: Mutex::new(crate::resources::Sampler::new(state_dir.clone())),
            invitations: Mutex::new(Invitations::default()),
            outbox: Mutex::new(Vec::new()),
            offline_stop: AtomicBool::new(false),
            mirror_due: AtomicBool::new(false),
            logs_mirror: Mutex::new(None),
            exit: Mutex::new(Exit::Running),
            exit_changed: Condvar::new(),
            enrolled_again_at: Mutex::new(None),
            took: Mutex::new(None),
            restart_due: AtomicBool::new(false),
            presenting: Mutex::new(Vec::new()),
            holds: Arc::new(Mutex::new(Holds::default())),
            receiver_sockets: Mutex::new(crate::io::receiver::Sockets::default()),
            heartbeat_interval_ms: AtomicU64::new(50),
            config: WorkerConfig {
                leader_url: "http://127.0.0.1:1".to_string(),
                leader_ca_pem: None,
                leader_trust_public: true,
                leader_authority_dir: None,
                group_id: "g".to_string(),
                thread_limit: 1,
                memory: None,
                state_dir,
                enrollment_code: None,
                stop_after_unreachable_secs: None,
                exit_after_blocked_secs: None,
                in_leader: false,
                metrics_endpoint: None,
            },
        }
    }
}
