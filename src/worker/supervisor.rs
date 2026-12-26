//! Every deadline in this file is measured on a monotonic clock; the wall clock only says when something last happened,
//! to a leader that compares it against its own clock.

use super::slot::{Exited, Slot, Vacant};
use super::{assigned, capture, child, memory, slot};
use crate::config_file::LoadedSystem;
use crate::core::time::now_millis;
use crate::format::bytes_text::BytesForm;
use crate::heartbeat::{self, HeartbeatClient, HeartbeatRequest};
use crate::io::secrets::Named;
use crate::leader::git::{ContentId, content_id};
use crate::metrics::Metrics;
use crate::sync::{Condvar, Mutex};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::deploy::{Deployment, delivered, deploy, lane_depth, process_memory_budget};
use super::enroll::{
    enroll, generate_worker_id, host_name, pinned_path, repo_dir, save_credential, save_worker_id, write_git_roots,
};
use super::fetch::{fetch_deployed, fetched_reads, hold_running, is_bare_clone, merge_packs};
use super::report::{
    COUNTERS_BYTES_PER_HEARTBEAT, Owed, PROGRESS_BYTES_PER_HEARTBEAT, Reporting, build_heartbeat_request,
    record_log_counts, record_memory_gauge, record_resource_metrics, resolve_subject_labels, take_window,
};
use super::{EXIT_BUDGET, GRACEFUL_STOP_BUDGET, HARD_STOP_BUDGET, NOTICE_BUDGET, WorkerConfig, stop_before_exit};

/// How long the deployer waits before coming back to see to what it owes -- a report to absorb, a capture to hand
/// on, a runtime that has ended. Long enough that an idle worker is idle, short enough that none of those waits.
const IDLE_POLL: Duration = Duration::from_millis(250);

/// How long a deployment that failed waits before trying the same target again, and the ceiling that backoff
/// climbs to. A newer target does not wait: it is a different target, and whatever refused the last one says
/// nothing about it.
const REDEPLOY_RETRY_MIN: Duration = Duration::from_secs(1);
const REDEPLOY_RETRY_MAX: Duration = Duration::from_secs(60);

/// What a worker is, apart from whatever it happens to be running.
///
/// Three schedules share it. None of them holds a lock across anything external -- a network call, a git command,
/// a thread join -- so what one is waiting on is never what another is waiting for.
pub(crate) struct Supervisor {
    config: WorkerConfig,
    worker_id: String,
    token: String,
    /// Git's TLS trust wants a path, not bytes.
    git_roots: PathBuf,
    repo_dir: PathBuf,
    /// Replaced when the leader this worker lives inside serves TLS under a new authority, so it is read out and
    /// cloned rather than borrowed: an upload holding the client for a whole capture must not be what a heartbeat
    /// waits behind, which is the stall the separate schedules exist to rule out.
    client: Mutex<Arc<HeartbeatClient>>,
    /// The authority this worker verifies its leader with, and when it runs out. Both move together with `client`,
    /// and only for a worker inside the leader's own process: see `WorkerConfig::leader_authority_dir`.
    trusting: Mutex<Option<Vec<u8>>>,
    authority_expires_millis: Mutex<Option<i64>>,
    captures: Arc<capture::session::Captures>,
    registry: Arc<Metrics>,
    /// The credentials this worker can obtain. Worker-local ones are its own environment and are there from the
    /// start; the leader's arrive on the heartbeat and are read by a deployment deciding whether it can start.
    secrets: Mutex<crate::io::secrets::HeldSecrets>,
    /// When the leader last answered. `None` until it has answered once, which is what gates everything else:
    /// a worker runs nothing until it has checked in, and its clone buys speed rather than independence.
    last_contact: Mutex<Option<Instant>>,
    /// The heartbeat failing, and since when: said once per change and on the interval, not on every beat.
    heartbeat_failing: Mutex<(crate::logs::Relog, Option<Instant>)>,
    /// The levels the leader last sent.
    log_levels: Relayed<heartbeat::LogLevels>,
    /// What an editor changed of each source's sender fields, as the leader last sent it.
    sender_fields: Relayed<Vec<heartbeat::SenderFields>>,
    tables: Relayed<Vec<heartbeat::TableKey>>,
    /// The commit the leader's last answer said it deploys. `None` when the last beat went unanswered or the leader
    /// did not say, and then discovery fetches to find out.
    deployed_cue: Mutex<Option<String>>,
    /// The newest commit discovery has seen. Ordering is by observation and never by commit ancestry, so a
    /// rollback to an older commit is eligible the moment it is seen, like any other newly observed target.
    target: Mutex<Option<Target>>,
    arrived: Condvar,
    /// What the runtime last said about itself, or `None` when nothing is running. A snapshot rather than a set
    /// of locks: the threads it describes belong to another process now.
    runtime: Mutex<Option<child::RuntimeReport>>,
    /// The window the leader has not answered, sent again unchanged until it is.
    owed: Mutex<Owed>,
    /// The commit this worker represents. Not the runtime's to report: a commit whose group and `shared` subtrees
    /// match what is already running advances this without restarting anything.
    commit: Mutex<Option<String>>,
    /// What this supervisor is doing about what it runs, for the heartbeat to carry. Written by the thread whose
    /// business each fact is: discovery says when it last looked and when it last found, and the deployer says
    /// what phase it is in and why the last attempt did not run.
    supervising: Mutex<heartbeat::Supervising>,
    /// What this process is spending against what it is allowed to run in. A rate needs a previous reading, so
    /// one sampler lives for the supervisor's whole life rather than being built fresh each beat.
    resources: Mutex<crate::resources::Sampler>,
    /// What the leader lists, and the invitations waiting for the deployer. With a runtime running, the runtime
    /// decides -- it is what knows which sources it reads, and a second consumer opened here against one would be
    /// two on one source -- except for a session this process still holds, which stays here. While the runtime stops, a
    /// new capture that the deployment does not serve is served here, if its source connects out.
    invitations: Mutex<Invitations>,
    /// Capture reports waiting for the leader.
    outbox: Mutex<super::outbox::Outbox>,
    /// Set by the heartbeat when the leader has been unreachable past this worker's own limit, and acted on by
    /// the deployer. The stop joins threads, so the thread that noticed is not the thread that does it.
    offline_stop: AtomicBool,
    /// Set by each heartbeat once it has recorded this process's own gauges, and cleared by the deployer when it
    /// hands the runtime what this registry holds ([`Supervisor::mirror_to`]).
    mirror_due: AtomicBool,
    /// What this process has said since it last handed the runtime its logs, open while a runtime runs and closed
    /// while none does, so nothing accumulates for a runtime that does not exist.
    logs_mirror: Mutex<Option<crate::logs::Tap>>,
    /// How far this process is on its way out. The deployer, the heartbeat and the thread ending the process each
    /// move it on in turn, and each waits for the one before.
    exit: Mutex<Exit>,
    exit_changed: Condvar,
    /// When this worker last tried to enroll again, so an enrollment code that will not enroll it is not tried every
    /// beat.
    enrolled_again_at: Mutex<Option<Instant>>,
    /// The last directive this worker took, by id. Every beat names it, so the leader stops repeating it.
    took: Mutex<Option<String>>,
    /// Set by the heartbeat when the leader asks for a restart, or when a credential or certificate the running
    /// deployment names arrives, and acted on by the deployer, for the reason `offline_stop` is.
    restart_due: AtomicBool,
    /// The credentials and certificates the running deployment names. One of them arriving restarts it.
    named: Mutex<Named>,
    /// The single-worker sources the leader assigns to this worker, and what the running runtime was told of them.
    /// Shared with the thread fetching their ledgers.
    assignments: Arc<Mutex<Assignments>>,
    /// The sockets of the receivers this worker runs, held across the runtimes it starts.
    receiver_sockets: Mutex<crate::io::receiver::Sockets>,
    /// How often this worker beats, in milliseconds, as the leader's last answer set it.
    heartbeat_interval_ms: AtomicU64,
}

/// How long a grant the runtime did not make waits before it is offered again, at first and at most. It doubles
/// with each try, so a ledger that will never read costs one fetch every few minutes rather than one a turn.
const ASSIGNMENT_RETRY_MIN: Duration = Duration::from_secs(5);
const ASSIGNMENT_RETRY_MAX: Duration = Duration::from_secs(300);

/// What the leader last sent of a setting the runtime keeps too, whole on every answer, and what the running runtime
/// was last told of it: `None` for one that has just started.
#[derive(Default)]
pub(crate) struct Relayed<T>(Mutex<(T, Option<T>)>);

impl<T: Clone + PartialEq> Relayed<T> {
    fn held(&self) -> crate::sync::MutexGuard<'_, (T, Option<T>)> {
        self.0.lock()
    }

    /// Keep `value`, for the runtime to be told. Returns whether it differs from what was kept.
    fn follow(&self, value: &T) -> bool {
        let mut held = self.held();
        if held.0 == *value {
            return false;
        }
        held.0 = value.clone();
        true
    }

    /// A runtime has started, which holds nothing yet.
    fn restarted(&self) {
        self.held().1 = None;
    }

    /// Hand the running runtime what was kept, with `send`, when it does not have it. Returns whether the control pipe
    /// has stopped taking frames, which ends the runtime; `what` names what it would not take.
    fn route(
        &self,
        running: Option<&mut child::RuntimeHandle>,
        send: fn(&mut child::RuntimeHandle, T) -> std::io::Result<()>,
        what: &str,
    ) -> bool {
        let Some(handle) = running else { return false };
        let value = {
            let held = self.held();
            if held.1.as_ref() == Some(&held.0) {
                return false;
            }
            held.0.clone()
        };
        match send(handle, value.clone()) {
            Ok(()) => {
                self.held().1 = Some(value);
                false
            }
            Err(e) => {
                tracing::warn!(
                    name: "setting_not_forwarded", target: "processes",
                    error = %e,
                    "could not pass {what} to the runtime, so the runtime is being ended"
                );
                true
            }
        }
    }
}

/// The leader's assignments to this worker, set by the heartbeat and handed to the runtime by the deployer. Each grant
/// goes with its ledger, fetched on a thread of its own: a ledger can take far longer than a beat or a deployer
/// turn may.
///
/// ```text
///   heartbeat           deployer turn                              fetch thread
///   listed ------> plan: what the runtime has vs listed ----+--> fetch each ledger
///                         |                                  |        |
///                         | nothing to fetch                 |   fetched (if the epoch still stands)
///                         v                                  v        |
///                    Assignments frame (seq) <---------------+--------+
///                         |
///   report: granted, assignments_applied --> a grant missing once applied is offered again, after a backoff
/// ```
#[derive(Default)]
pub(crate) struct Assignments {
    /// What the leader's last answer assigned. An answer that did not come changes nothing, so an assigned worker keeps
    /// reading through an outage.
    listed: Vec<heartbeat::Assignment>,
    /// Every source the running runtime was last told is assigned to it, and the frame that last offered it a grant.
    /// Empty for a runtime that has just started.
    told: std::collections::BTreeMap<heartbeat::SourceKey, Offered>,
    /// The number of the last assignments frame sent. Never reset, so a report naming the last frame a runtime applied
    /// cannot be read against frames sent to the one before it.
    seq: u64,
    /// Moves when the sources listed change and when a runtime starts. A fetch begun under an earlier epoch is
    /// thrown away when it finishes.
    epoch: u64,
    /// The epoch a ledger fetch is running for.
    fetching: Option<u64>,
    /// Whether the progress waiting for the leader here is past [`assigned::BACKLOG_FULL`], and what the running
    /// runtime was last told of it: `None` for one that has just started.
    backlogged: bool,
    told_backlogged: Option<bool>,
    /// A frame whose ledgers have been fetched, for the deployer to send.
    fetched: Option<(u64, Vec<(assigned::Granted, Offer)>)>,
}

/// The frame that last offered a source a grant, and how many offers it has had.
#[derive(Debug, Clone, Copy)]
struct Offered {
    seq: u64,
    at: Instant,
    tries: u32,
}

/// What an assignments frame asks of the runtime for one source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Offer {
    /// Keep it as it is: reading if it is assigned, unassigned if it is not, since without its ledger it would read
    /// everything again.
    Keep,
    /// Grant it, with its ledger.
    Grant,
}

impl Assignments {
    /// What a frame would carry now, or `None` when the runtime has been told all there is: every listed source,
    /// each with what it asks. A source is granted when it is new to this runtime, or when a grant the runtime has
    /// applied did not take and its backoff has run. `holding` and `applied` are the runtime's latest report.
    fn plan(
        &self,
        granted: &[heartbeat::SourceKey],
        applied: u64,
        now: Instant,
    ) -> Option<Vec<(assigned::Granted, Offer)>> {
        let listed = |key: &heartbeat::SourceKey| self.listed.iter().any(|h| &h.key == key);
        let mut due = self.listed.len() != self.told.len()
            || self.listed.iter().any(|h| !self.told.contains_key(&h.key))
            || granted.iter().any(|key| !listed(key));
        let planned = self
            .listed
            .iter()
            .map(|assignment| {
                let offer = match self.told.get(&assignment.key) {
                    _ if granted.contains(&assignment.key) => Offer::Keep,
                    None => Offer::Grant,
                    // Not applied yet, or applied and backing off.
                    Some(o) if applied < o.seq || now < o.at + assignment_retry(o.tries) => Offer::Keep,
                    Some(_) => Offer::Grant,
                };
                due |= offer == Offer::Grant;
                let granted = assigned::Granted {
                    assignment: assignment.clone(),
                    ledger_file: None,
                };
                (granted, offer)
            })
            .collect();
        due.then_some(planned)
    }

    /// A new runtime has nothing assigned, so every listed source is granted it again, under a new epoch.
    pub(crate) fn restarted(&mut self) {
        self.told.clear();
        self.epoch += 1;
        self.told_backlogged = None;
    }

    /// Record frame `seq` as sent, with what it asked of each source.
    fn sent(&mut self, seq: u64, frame: &[(assigned::Granted, Offer)], now: Instant) {
        let before = std::mem::take(&mut self.told);
        for (granted, offer) in frame {
            let key = &granted.assignment.key;
            let offered = match (offer, before.get(key)) {
                (Offer::Keep, Some(o)) => *o,
                (Offer::Keep, None) => Offered { seq, at: now, tries: 0 },
                (Offer::Grant, o) => Offered {
                    seq,
                    at: now,
                    tries: o.map_or(0, |o| o.tries) + 1,
                },
            };
            self.told.insert(key.clone(), offered);
        }
    }
}

/// How long a source offered `tries` grants waits before the next.
fn assignment_retry(tries: u32) -> Duration {
    ASSIGNMENT_RETRY_MIN
        .saturating_mul(1 << tries.saturating_sub(1).min(6))
        .min(ASSIGNMENT_RETRY_MAX)
}

/// A worker's way out, in the order it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Exit {
    /// Nothing has asked this process to end.
    Running,
    /// Asked. The deployer ends the runtime and starts nothing more.
    Draining,
    /// The runtime is gone, or has been waited on for as long as it will be. The next heartbeat says the worker is
    /// stopping, and is the last.
    Notice,
    /// The leader has been told, or the heartbeat tried. The process may end.
    Told,
}

/// What the leader's last answer listed, and what of it waits for the deployer. One lock, so the deployer reads a
/// queue and a listing from the same answer. The heartbeat lets go of sessions under it, the upload thread marks an
/// answer under it, and the deployer decides under it whether to serve an invitation. An invitation this process
/// serves itself is admitted under it too, so it is never served after the answer that let its session go or after
/// the leader has this worker's answer to it. One forwarded to a runtime is written after the lock is released, and
/// the runtime admits it on its own thread, so it can be served after either; the next listing that leaves its
/// session out ends it there.
#[derive(Default)]
pub(crate) struct Invitations {
    /// Every capture session the leader's last answer listed for this worker.
    pub(crate) listed: HashSet<String>,
    /// Invitations waiting for the deployer to route. Each passed [`Invitations::wants`] when it was queued. An
    /// answer marked since can fail it, so the deployer asks again before it serves one.
    pub(crate) queued: Vec<crate::heartbeat::CaptureInvitation>,
    /// Listed sessions the leader already has this worker's final report for. The leader lists a session until
    /// it has that report, so an answer that crossed the acknowledgment still lists it; this keeps that answer from
    /// serving it again. Every one is in `listed`.
    pub(crate) answered: HashSet<String>,
    /// Set when `listed` moves, and cleared on the deployer's next turn, which tells the running runtime or finds
    /// none running. A runtime started later holds nothing a listing could let go of.
    pub(crate) changed: bool,
}

impl Invitations {
    /// Whether the leader wants `session` served by this worker: listed, and not yet answered.
    fn wants(&self, session: &str) -> bool {
        self.listed.contains(session) && !self.answered.contains(session)
    }
}

/// What the supervisor learned by loading a target it is about to run.
struct Validated {
    named: Named,
    /// Every source the target reads. A cold capture this process opened against one of them ends when the
    /// runtime starts, or it would go on consuming beside the runtime's own reader.
    sources: Vec<String>,
    /// The oid of every lookup file the target names, each now in this host's store.
    lookup_files: std::collections::HashSet<String>,
    /// What every receiver the target reads listens on, which this process holds for each runtime it starts.
    listens: Vec<crate::io::settings::Listen>,
    /// The same, by the source each is, as the heartbeat reports it once the target runs.
    listening: Vec<heartbeat::Listening>,
}

/// `read`'s answer, with a panic in it answered as an error that says so. The deployer is the only thread that
/// starts anything, so a commit that panics it is refused like any other rather than ending it.
fn unpanicked<T>(read: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).unwrap_or_else(|panic| {
        let said = crate::logs::panic_text(&*panic);
        Err(format!("reading the commit panicked: {said}"))
    })
}

/// What came of asking for a runtime.
enum Begun {
    /// It is running, and has said so.
    Started(child::RuntimeHandle),
    /// It will not run, and nothing of the attempt is left behind.
    Refused(Vacant),
    /// The attempt would not end. Nothing may take its place until it does.
    Unconfirmed(child::RuntimeHandle),
}

/// What the deployer holds from one pass to the next.
#[derive(Default)]
struct Schedule {
    /// The observation this thread last attempted, and when it may attempt that one again. A newer
    /// observation is always a reason to act; the same one only once its retry has come.
    acted: Option<u64>,
    retry_at: Option<Instant>,
    failures: u32,
    incarnation: u64,
    /// Since when the slot has been blocked.
    blocked_since: Option<Instant>,
}

impl Schedule {
    /// Counts a failure of the target, and sets when it is tried again.
    fn back_off(&mut self) {
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(Instant::now() + backoff(self.failures));
    }
}

/// A commit discovery has seen, and which observation saw it.
#[derive(Clone)]
pub(crate) struct Target {
    /// Monotonic per worker. What makes "newer" a fact about when this worker looked rather than about ancestry.
    generation: u64,
    commit: String,
}

impl Supervisor {
    /// A worker that has enrolled as `worker_id` and holds `token`, before it has heard from its leader. `trusting` is
    /// the authority of the leader that `client` verifies against, and `git_roots` is the file of roots that git
    /// verifies a fetch with.
    pub(crate) fn new(
        config: WorkerConfig,
        worker_id: String,
        token: String,
        client: HeartbeatClient,
        trusting: Option<Vec<u8>>,
        git_roots: PathBuf,
        heartbeat_interval: Duration,
    ) -> Supervisor {
        Supervisor {
            client: Mutex::new(Arc::new(client)),
            // What the leader would say about its own copy is not what stops this worker: the copy this worker holds
            // is what its verification uses. A leader still serving under a root that is itself running out is the
            // leader's own page to say so.
            authority_expires_millis: Mutex::new(trusting.as_deref().and_then(expires)),
            trusting: Mutex::new(trusting),
            worker_id,
            token,
            git_roots,
            repo_dir: repo_dir(&config.state_dir),
            // The process's, not a deployment's: a capture in flight when a redeploy lands is one somebody is still
            // watching, and losing it would be losing their records rather than restarting their session.
            captures: own_captures(config.memory),
            // The supervisor's own, for the life of the process. Its heartbeat reports from it, and a capture this
            // process serves reads it and reports into it under its own label, so a worker running nothing still has
            // somewhere to report from. A runtime builds a registry of its own.
            registry: Arc::new(Metrics::new()),
            secrets: Mutex::new(crate::io::secrets::HeldSecrets::default()),
            last_contact: Mutex::new(None),
            heartbeat_failing: Default::default(),
            log_levels: Default::default(),
            sender_fields: Default::default(),
            tables: Default::default(),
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
            outbox: Mutex::new(super::outbox::Outbox::default()),
            offline_stop: AtomicBool::new(false),
            mirror_due: AtomicBool::new(false),
            logs_mirror: Mutex::new(None),
            exit: Mutex::new(Exit::Running),
            exit_changed: Condvar::new(),
            enrolled_again_at: Mutex::new(None),
            took: Mutex::new(None),
            restart_due: AtomicBool::new(false),
            named: Mutex::new(Named::default()),
            assignments: Arc::new(Mutex::new(Assignments::default())),
            receiver_sockets: Mutex::new(crate::io::receiver::Sockets::default()),
            heartbeat_interval_ms: AtomicU64::new(u64::try_from(heartbeat_interval.as_millis()).unwrap_or(u64::MAX)),
            config,
        }
    }
    /// What `commit` names, or why this worker cannot read it. Nothing is torn down for a commit it cannot read.
    fn validate(&self, commit: &str) -> Result<Validated, String> {
        let lookup_files = self.fetch_lookup_files(commit)?;
        let system = load_target(&self.repo_dir, commit, &self.config.group_id)?;
        let listening: Vec<heartbeat::Listening> = system
            .topology
            .sources
            .iter()
            .filter_map(|s| {
                s.kind.listens().map(|l| heartbeat::Listening {
                    source: s.name.clone(),
                    transport: l.transport,
                    address: l.address,
                })
            })
            .collect();
        Ok(Validated {
            named: Named {
                secrets: system.topology.named_secrets,
                certificates: system.topology.named_certificates,
            },
            sources: system.topology.sources.iter().map(|s| s.name.clone()).collect(),
            lookup_files,
            listens: listening
                .iter()
                .map(|l| crate::io::settings::Listen {
                    transport: l.transport,
                    address: l.address,
                })
                .collect(),
            listening,
        })
    }

    /// Fetch every lookup file `commit` names for this group that this host's store lacks, each checked against its
    /// pointer, and answer the oids it names.
    fn fetch_lookup_files(&self, commit: &str) -> Result<std::collections::HashSet<String>, String> {
        use crate::lookup::store;
        let mut prefixes = vec![crate::config_file::SHARED_DIR.to_string()];
        prefixes.extend(crate::config_file::group_subtree(&self.config.group_id));
        let pointers = crate::leader::tree::lookup_pointers(&self.repo_dir, commit, &prefixes)?;
        let client = self.client.lock().clone();
        store::fetch_missing(&self.repo_dir, pointers.keys(), |pointer| {
            client.lookup_file(&pointer.oid).map_err(|e| e.to_string())
        })?;
        Ok(pointers.into_keys().map(|p| p.oid).collect())
    }

    /// Say what the deployer is doing now. The time is when this phase began, so a phase that does not move is
    /// visible as one whose start recedes.
    fn phase(&self, phase: &str) {
        let mut supervising = self.supervising.lock();
        if supervising.phase.as_deref() != Some(phase) {
            supervising.phase = Some(phase.to_string());
            supervising.phase_since_ms = Some(now_millis());
        }
    }

    /// Why the last attempt did not run, or `None` once one has. Cut to the length every reported string is.
    fn note_failure(&self, failure: Option<&str>) {
        self.supervising.lock().failure =
            failure.map(|f| crate::runtime::refusals::truncate(f, heartbeat::MAX_TEXT_LEN));
    }

    /// Whether the leader has ever answered. Until it has, this worker runs nothing.
    fn contacted(&self) -> bool {
        self.last_contact.lock().is_some()
    }

    /// Takes the authority the leader is serving now, for a worker running inside that leader's own process.
    fn follow_replaced_authority(&self, dir: &Path) {
        // Refused while the leader presents a stand-in under another root: this worker keeps the trust it has.
        let materials = match crate::leader::tls::current_if_agreed(dir) {
            Ok(materials) => materials,
            Err(crate::leader::tls::Refused::Conflict(_)) => return,
            Err(crate::leader::tls::Refused::Unavailable(e)) => {
                // A torn read while the leader is mid-change, most likely. Said out loud because every other
                // failure here is, and a silent one here looks like a worker that simply never noticed.
                tracing::warn!(
                    name: "authority_unreadable", target: "enrollment",
                    error = %e,
                    "could not read what this leader is serving TLS with"
                );
                return;
            }
        };
        // No copy is kept: the replacement is already on disk in the leader's authority directory, and a start reads
        // it there.
        if self.adopt_authority(materials.ca_pem, None) {
            tracing::info!(
                name: "authority_replaced", target: "enrollment",
                "the leader replaced its certificate authority, and this worker took the new one"
            );
        }
    }

    /// Takes `pem`, the authority the leader is rotating to, which this worker does not yet hold, as the authority
    /// this worker verifies its leader by. The worker also keeps `pem` on disk: without the kept copy, a restart would
    /// verify by the old authority, which a leader that has rotated no longer signs under.
    fn take_authority(&self, pem: Vec<u8>) {
        if self.adopt_authority(pem, Some(&pinned_path(&self.config.state_dir))) {
            tracing::info!(
                name: "authority_taken", target: "enrollment",
                "this worker took the certificate authority its leader is rotating to"
            );
        }
    }

    /// Takes `pem` as the authority this worker verifies its leader by, first keeping it at `keep` when given.
    /// Returns false when it already holds `pem` and when a step fails; a failed step is logged.
    ///
    /// Everything that means trusting a leader moves together: the client that verifies a heartbeat, the file git
    /// verifies through, and the date the leader warns on. Nothing counts as taken until all of it is, so a write
    /// that fails is tried again on the next beat rather than leaving git behind under an authority this worker
    /// has already reported adopting. The kept copy is written first, and stays when a later step fails.
    fn adopt_authority(&self, pem: Vec<u8>, keep: Option<&Path>) -> bool {
        if self.trusting.lock().as_deref() == Some(pem.as_slice()) {
            return false;
        }
        let rebuilt = match HeartbeatClient::new(
            &self.config.leader_url,
            &self.token,
            Some(&pem),
            self.config.leader_trust_public,
        ) {
            Ok(rebuilt) => rebuilt,
            Err(e) => {
                tracing::warn!(
                    name: "authority_unusable", target: "enrollment",
                    error = %e,
                    "the leader's authority is changing and this worker cannot use the new one, so this worker \
                     trusts the old one"
                );
                return false;
            }
        };
        // The kept copy first. It is the one a restart resolves from, and git's is rebuilt from it at every
        // start. So a crash between the two loses git's copy and nothing else, while the other order leaves the
        // restart resolving the old authority and writing it back over the new one.
        if let Some(kept) = keep
            && let Err(e) = crate::disk::write_whole(kept, &pem, crate::disk::Readers::Owner)
        {
            tracing::warn!(
                name: "authority_not_kept", target: "enrollment",
                error = %e,
                path = %kept.display(),
                "the leader is rotating its authority and this worker could not keep the new one, so this worker \
                 trusts the old one"
            );
            return false;
        }
        // Git's copy goes before the rest, because the rest can be set at once from memory and git's copy is a file
        // that can fail to write: taking the rest without it would leave this worker heartbeating under the new
        // authority and fetching under the old one. It is written beside the file and renamed, not written in place,
        // because `git fetch` reads the file from another thread and a truncating write is a window holding no
        // usable authority.
        if let Err(e) = write_git_roots(&self.git_roots, Some(&pem), self.config.leader_trust_public) {
            tracing::warn!(
                name: "authority_not_written", target: "enrollment",
                error = %e,
                path = %self.git_roots.display(),
                "git's copy of the leader's new authority could not be written, so this worker trusts the old one \
                 until git's copy can be written"
            );
            return false;
        }
        // Together, so no beat reports one authority's expiry while sending under another's.
        let mut expires_millis = self.authority_expires_millis.lock();
        let mut trusting = self.trusting.lock();
        let mut client = self.client.lock();
        *expires_millis = expires(&pem);
        *trusting = Some(pem);
        *client = Arc::new(rebuilt);
        true
    }

    // -- the heartbeat schedule ------------------------------------------------

    pub(crate) fn heartbeat_forever(&self) -> ! {
        loop {
            // Read before the beat is built, so the notice carries what the drain left the leader owed.
            let stopping = *self.exit.lock() >= Exit::Notice;
            // Every beat, rather than only when one fails. A connection already open keeps succeeding across a
            // certificate change, because only a new handshake sees the new one -- while git opens a connection
            // per fetch and is refused by the authority this worker still holds. Waiting for a failed heartbeat
            // would leave such a worker reporting itself healthy and taking no configuration at all.
            if let Some(dir) = self.config.leader_authority_dir.as_deref() {
                self.follow_replaced_authority(dir);
            }

            let req = self.next_beat(stopping);
            self.mirror_due.store(true, Ordering::Relaxed);
            // Cloned out rather than held: a beat that took the lock for the length of its request would be one
            // an upload could not replace the client behind, and the reverse is the stall that matters more.
            let client = self.client.lock().clone();
            let answered = client.send(&req);
            if stopping {
                match &answered {
                    Ok(_) => tracing::info!(
                        name: "stopping_told", target: "processes",
                        "told the leader this worker is stopping, so it will not report it silent"
                    ),
                    Err(e) => tracing::warn!(
                        name: "stopping_not_told", target: "processes",
                        error = %e,
                        "could not tell the leader this worker is stopping, so it will report it silent"
                    ),
                }
                // Nothing more is said, whatever the answer: a beat after the notice would take it back. It carried the
                // window owed, as any beat does, so what the drain counted since that window was taken is the one
                // window of counts this trade loses.
                self.exit_to(Exit::Told);
                loop {
                    std::thread::park();
                }
            }
            if answered.is_err() {
                *self.deployed_cue.lock() = None;
            }
            match answered {
                Ok(resp) => {
                    self.heartbeat_answered(&resp);
                    self.take_secrets(resp.secrets, resp.deployed, &req.secret_versions);
                    *self.last_contact.lock() = Some(Instant::now());
                    self.window_answered();

                    // The leader is rotating its authority and this worker does not hold what it is rotating to.
                    // Sent only in that window, and only to a worker whose trust the leader is the source of: one
                    // started with `SMELTR_LEADER_CA` is trusting what its operator manages, and that is not the
                    // leader's to replace.
                    if let Some(pem) = resp.authority.filter(|_| self.config.leader_ca_pem.is_none()) {
                        self.take_authority(pem.into_bytes());
                    }
                    self.hand_back_captures();
                    self.follow_captures(resp.captures);
                    self.follow_assignments(resp.assignments);
                    self.follow_log_levels(resp.log_levels);
                    self.follow_sender_fields(resp.sender_fields);
                    self.follow_tables(resp.tables);
                    if let Some(ms) = resp.heartbeat_interval_ms {
                        self.heartbeat_interval_ms.store(ms, Ordering::Relaxed);
                    }
                    if let Some(directive) = resp.directive {
                        self.follow_directive(directive);
                    }
                }
                Err(e) if e.certificate_untrusted() => {
                    self.heartbeat_failed(heartbeat::untrusted_certificate(&self.config.leader_url, &e.reason()));
                    self.consider_offline_stop();
                }
                Err(e) => {
                    self.heartbeat_failed(e.to_string());
                    if e.credential_unknown() {
                        self.enroll_again();
                    }
                    if e.too_large() {
                        self.drop_window(&req);
                    }
                    self.consider_offline_stop();
                }
            }
            // The interval, or less once the notice is due: a worker on its way out is inside a grace period
            // somebody else set.
            let exit = self.exit.lock();
            let _ = self
                .exit_changed
                .wait_timeout_while(exit, self.heartbeat_interval(), |exit| *exit < Exit::Notice);
        }
    }

    /// Takes the credentials and certificates of an answer, then the commit it says the leader deploys: discovery hands
    /// on only a commit an answer has named, so a deployment starts with everything the leader had for it.
    ///
    /// One the running deployment names restarts it: a certificate's new version, or a credential the leader did not
    /// have when the deployment started (`docs/architecture/security.md`, Secrets boundary). `asked_with` is what the
    /// heartbeat said this worker held. An answer leaves those out, so one dropped since is missing from it, and the
    /// commit waits for the next answer.
    fn take_secrets(
        &self,
        delivered: Vec<heartbeat::SecretDelivery>,
        deployed: Option<String>,
        asked_with: &[(String, i64)],
    ) {
        // Both locks at once, as `begin` takes them: what arrives either goes to the runtime or restarts it, never both.
        let named = self.named.lock();
        let mut held = self.secrets.lock();
        let versions = held.versions();
        *self.deployed_cue.lock() = deployed.filter(|_| asked_with.iter().all(|v| versions.contains(v)));
        let arrived = held.take(delivered);
        let awaited: Vec<&str> = (arrived.iter())
            .filter(|(name, version)| named.secret(name, *version) || named.certificate(name))
            .map(|(name, _)| name.as_str())
            .collect();
        if !awaited.is_empty() {
            tracing::info!(
                name: "arrived", target: "secrets",
                secrets = %awaited.join(", "),
                "a credential or certificate required by this worker's deployment has arrived; restarting deployment"
            );
            self.restart_due.store(true, Ordering::Relaxed);
            self.arrived.notify_all();
        }
    }

    /// A heartbeat the leader did not answer: said once per change and on the interval, not on every beat, and the
    /// recovery says how long it was.
    fn heartbeat_failed(&self, error: String) {
        let mut failing = self.heartbeat_failing.lock();
        failing.1.get_or_insert_with(Instant::now);
        if let Some(error) = failing.0.fail_due(error) {
            tracing::warn!(
                name: "failed", target: "heartbeats",
                error,
                "the heartbeat failed, so the leader has not heard from this worker"
            );
        }
    }

    /// A heartbeat the leader answered.
    fn heartbeat_answered(&self, resp: &heartbeat::HeartbeatResponse) {
        let mut failing = self.heartbeat_failing.lock();
        if failing.0.clear() {
            let down_for_secs = failing.1.take().map_or(0, |since| since.elapsed().as_secs());
            tracing::info!(name: "recovered", target: "heartbeats", down_for_secs, "the leader answers heartbeats again");
        }
        tracing::trace!(
            name: "answer_received", target: "heartbeats",
            assignments = resp.assignments.len(),
            captures = resp.captures.len(),
            directive = resp.directive.is_some(),
            deployed = resp.deployed.as_deref(),
            "the leader answered a heartbeat"
        );
    }

    /// The beat to send next: the window still owed, or else a new one under the next number, with what this
    /// worker and its runtime say of themselves now.
    fn next_beat(&self, stopping: bool) -> HeartbeatRequest {
        // On every beat, whether or not it takes a new window: a scrape reads these too.
        record_log_counts(&self.registry, "supervisor");
        crate::logs::report_losses();
        record_memory_gauge(&self.registry, "supervisor");
        // Read before the window's lock, which the supervisor's loop takes too: sampling reads files.
        let commit = self.commit.lock().clone();
        let supervising = self.supervising.lock().clone();
        let resources = self.resources.lock().sample();
        record_resource_metrics(&self.registry, &resources);
        let authority_fingerprints = self.trusting.lock().as_deref().map(fingerprints).unwrap_or_default();
        let about = Reporting {
            worker_id: &self.worker_id,
            group_id: &self.config.group_id,
            commit: commit.as_deref(),
            supervising: Some(supervising),
            resources: Some(heartbeat::ResourceReport::from(resources)),
            stop_after_unreachable_secs: self.config.stop_after_unreachable_secs,
            authority_expires_millis: *self.authority_expires_millis.lock(),
            authority_fingerprints,
            // The leader is this worker's source of trust: it is handed what the leader rotates to, or, inside the
            // leader's own process, reads it off the leader's disk each beat.
            takes_authority: self.config.leader_ca_pem.is_none() || self.config.leader_authority_dir.is_some(),
            stopping,
            accepts: self.accepts(),
            took: self.took.lock().clone(),
        };
        // The window still owed, or a new one. What the runtime last said is read under the lock; the deployment
        // it describes is another process, so nothing here can be waiting on one that is stopping.
        let mut owed = self.owed.lock();
        let mut runtime = self.runtime.lock();
        if let Some(window) = owed.window.as_mut() {
            // Nothing follows the notice, so the progress the drain committed since the window was taken goes with
            // it. The leader applies progress by item, so a window it already recorded takes this too.
            if stopping && let Some(held) = runtime.as_mut() {
                window.progress.extend(assigned::take_ledger(
                    &mut held.gathered.progress,
                    PROGRESS_BYTES_PER_HEARTBEAT,
                ));
            }
        } else {
            let window = take_window(
                &self.registry,
                runtime.as_mut(),
                COUNTERS_BYTES_PER_HEARTBEAT,
                &mut owed.counters_after,
            );
            owed.window = Some(window);
            owed.seq += 1;
        }
        let deployed = runtime.as_ref().map(|held| held.state.clone());
        drop(runtime);
        let seq = owed.seq;
        build_heartbeat_request(
            about,
            deployed.as_ref(),
            owed.window.as_ref().expect("taken above"),
            seq,
            &self.secrets.lock(),
        )
    }

    /// The leader has the window owed: the registry's cursor passes its samples, and the log buffer drops its logs.
    /// The runtime's had already left its report when the window took them.
    fn window_answered(&self) {
        if let Some(window) = self.owed.lock().window.take() {
            // Against the process's registry, so a worker with nothing deployed commits what it still reported.
            heartbeat::commit_for_heartbeat(&self.registry, &window.own);
            crate::logs::delivered(window.own_logs);
        }
    }

    /// `req` was refused for its size, by this worker or by the leader, so the window it carried is dropped rather than
    /// kept. Kept, it would be refused again on every heartbeat, and this worker would never report again. Metrics and
    /// logs are where this system trades durability for simplicity, and losing a window of them is that trade (design
    /// doc, Observability). Progress is not part of that trade: it goes back to the runtime's report, ahead of what has
    /// come since, and its cap keeps it inside the next window.
    fn drop_window(&self, req: &HeartbeatRequest) {
        let Some(window) = self.owed.lock().window.take() else {
            return;
        };
        heartbeat::commit_for_heartbeat(&self.registry, &window.own);
        crate::logs::delivered(window.own_logs);
        if let Some(held) = self.runtime.lock().as_mut() {
            let since = std::mem::replace(&mut held.gathered.progress, window.progress);
            held.gathered.progress.extend(since);
        }
        tracing::warn!(
            name: "too_large", target: "heartbeats",
            bytes = serde_json::to_vec(req).map_or(0, |body| body.len()),
            limit = heartbeat::HEARTBEAT_BODY_LIMIT,
            "a heartbeat was past what the leader accepts, so this window of counts, logs and streams is dropped"
        );
    }

    /// What this worker does when its leader asks.
    fn accepts(&self) -> Vec<heartbeat::DirectiveAction> {
        use heartbeat::DirectiveAction::{Restart, Shutdown};
        if self.config.in_leader {
            vec![Restart]
        } else {
            vec![Restart, Shutdown]
        }
    }

    /// Act on what the leader asked, once per id. Taken before it is done, so the leader stops repeating it on the
    /// next beat: a restart is the deployer's to carry out, and a shutdown ends with the notice that says so.
    fn follow_directive(&self, directive: heartbeat::Directive) {
        use heartbeat::DirectiveAction;
        let mut took = self.took.lock();
        if took.as_deref() == Some(directive.id.as_str()) {
            tracing::trace!(
                name: "directive_repeated", target: "deploy",
                "the leader repeated a directive this worker already took, so it is ignored"
            );
            return;
        }
        *took = Some(directive.id);
        drop(took);
        match directive.action {
            DirectiveAction::Restart if self.accepts().contains(&DirectiveAction::Restart) => {
                tracing::info!(name: "restart_asked", target: "processes", "the leader asked this worker to restart its deployment");
                self.restart_due.store(true, Ordering::Relaxed);
                self.arrived.notify_all();
            }
            DirectiveAction::Shutdown if self.accepts().contains(&DirectiveAction::Shutdown) => {
                tracing::info!(name: "shutdown_asked", target: "processes", "the leader asked this worker to shut down");
                // Off this thread: the stop waits for the notice, and the notice is this thread's to send.
                let spawned = std::thread::Builder::new().name("smeltr-exit".to_string()).spawn(|| {
                    stop_before_exit();
                    crate::logs::stop();
                    std::process::exit(0);
                });
                if let Err(e) = spawned {
                    tracing::warn!(
                        name: "shutdown_not_started", target: "processes",
                        error = %e,
                        "could not start the thread that shuts this worker down, so it keeps running"
                    );
                }
            }
            action => tracing::warn!(
                name: "directive_unknown", target: "deploy",
                action = ?action,
                "the leader asked this worker for something it does not do, so it does nothing"
            ),
        }
    }

    /// Follow the leader's list of captures, which is whole on every answer: let go of every session this process
    /// holds still filling that it leaves out, drop the progress reports the leader would throw away, and keep the
    /// deployer's queue to what the leader still wants. On the heartbeat thread, so a queued invitation for a
    /// session the leader wants nothing more of is purged even while a start or a stop holds the deployer for
    /// minutes. Called after `hand_back_captures`, so a finished session's final is owed before anything is let go.
    /// One queued invitation per session: the leader repeats each on every beat until the capture is over or this
    /// worker has answered, and each copy carries the credentials its source names.
    ///
    /// An invitation this build cannot read is answered at once with a failed report, so the capture shows this worker
    /// as unable to take part rather than waiting on it until its deadline.
    fn follow_captures(&self, invited: Vec<crate::heartbeat::Invited>) {
        let listed: HashSet<String> = invited.iter().map(|i| i.session().to_string()).collect();
        // Held from the let-go to the queue: the deployer decides under this lock, and admits under it when it
        // serves an invitation itself, so this process never admits a session after the answer that let it go.
        let mut held = self.invitations.lock();
        self.captures.drop_unlisted(&listed);
        let mut outbox = self.outbox.lock();
        outbox.keep_listed(&listed);

        let inv = &mut *held;
        let listed_before = std::mem::replace(&mut inv.listed, listed);
        inv.changed |= listed_before != inv.listed;
        let stopping = self.supervising.lock().phase.as_deref() == Some("stopping");
        inv.answered.retain(|s| inv.listed.contains(s));
        let queued = std::mem::take(&mut inv.queued);
        inv.queued = queued.into_iter().filter(|i| inv.wants(&i.session)).collect();
        let mut unreadable = Vec::new();
        for invitation in invited {
            match invitation {
                // Served here while the deployer waits for the runtime to stop. A capture that an earlier answer from the
                // leader listed is left alone, because that runtime may be filling it. A source that does not connect
                // out waits for the next runtime: a receiver needs its port, and a metrics or logs source reads the
                // runtime itself.
                crate::heartbeat::Invited::Readable(invitation)
                    if stopping
                        && invitation.source.as_ref().is_some_and(|s| s.kind.connects_out())
                        && !self.captures.served(&invitation)
                        && !listed_before.contains(&invitation.session) =>
                {
                    self.serve_here(*invitation);
                }
                crate::heartbeat::Invited::Readable(invitation) => {
                    if inv.wants(&invitation.session) && !inv.queued.iter().any(|q| q.session == invitation.session) {
                        inv.queued.push(*invitation);
                    }
                }
                crate::heartbeat::Invited::Unreadable { session } if inv.wants(&session) && !outbox.holds(&session) => {
                    tracing::warn!(name: "unreadable", target: "captures", %session, "a capture invitation could not be read, so the capture is answered as not served");
                    unreadable.push(crate::heartbeat::CaptureReport {
                        session,
                        worker_id: self.worker_id.clone(),
                        // Not the parser's own words: they can quote a value from the entry, and an entry carries
                        // its source's credentials.
                        finished: Some(crate::heartbeat::CaptureEnd::Failed(format!(
                            "this worker's build ({}) cannot read this capture; a newer build can",
                            crate::version::RELEASE.unwrap_or(crate::version::VERSION)
                        ))),
                        ..Default::default()
                    });
                }
                crate::heartbeat::Invited::Unreadable { .. } => {}
            }
        }
        drop((held, outbox));
        // Owed again on each beat that finds none waiting or being sent, until the leader has it.
        self.owe_captures(unreadable);
    }

    /// How often this worker beats now.
    fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.heartbeat_interval_ms.load(Ordering::Relaxed))
    }

    /// Take the leader's assignments, which are whole on every answer, for the deployer to hand the runtime.
    /// A change in which sources are assigned supersedes a ledger fetch in flight.
    pub(crate) fn follow_assignments(&self, assignments: Vec<heartbeat::Assignment>) {
        let mut assigned = self.assignments.lock();
        let keys = |list: &[heartbeat::Assignment]| list.iter().map(|h| h.key.clone()).collect::<HashSet<_>>();
        if keys(&assigned.listed) != keys(&assignments) {
            assigned.epoch += 1;
            tracing::info!(name: "assignments_changed", target: "heartbeats", assigned = assignments.len(), epoch = assigned.epoch, "the single-worker sources assigned to this worker changed");
        }
        assigned.listed = assignments;
    }

    /// The leader has this worker's final report for `session`. This process forgets it, and the deployer decides
    /// to serve it nowhere after this while an answer that crossed the acknowledgment still lists it. A copy a
    /// runtime admitted before then keeps filling until an answer leaves the session out: that answer moves the
    /// listing, and the deployer's next turn tells the runtime.
    fn answered(&self, session: &str) {
        let mut held = self.invitations.lock();
        if held.listed.contains(session) {
            held.answered.insert(session.to_string());
        }
        self.captures.sent(session);
    }

    /// Move each session's next report into the outbox. A finished session stays admitted until the upload thread
    /// confirms the leader has its final report -- released early, a leader still short of it repeats the invitation,
    /// finds the session gone, and admits a second driver for what the outbox is already carrying. Once confirmed,
    /// [`Supervisor::answered`] keeps an answer that crossed the confirmation from doing the same.
    fn hand_back_captures(&self) {
        // Only the reports go to the outbox, which holds at most `CAPTURES_WAITING` of them, uncharged.
        self.owe_captures(self.captures.reports(&self.worker_id));
    }

    /// Leave capture reports for the upload thread (`Outbox::owe`).
    fn owe_captures(&self, reports: Vec<crate::heartbeat::CaptureReport>) {
        let mut outbox = self.outbox.lock();
        for report in reports {
            outbox.owe(report);
        }
    }

    /// Hand the leader the capture reports this worker owes, on a schedule of its own.
    ///
    /// A capture is allowed an upload budget three orders of magnitude past a heartbeat interval, because it may
    /// legally carry that much. Spending it on the heartbeat's thread would make a healthy worker read as silent
    /// after three intervals, and spending it on the deployer's would hold up a redeploy behind an upload.
    pub(crate) fn upload_forever(&self) -> ! {
        // Consecutive batches this pass has answered with a failure. A leader rejecting every upload -- a
        // revoked credential, a proxy in the way -- is not a slow endpoint this bound waits out; it is grown the
        // way a redeploy's own retry is, so a rejection this fast does not spend every batch's worth of thread
        // spawns and requests on the interval a slow upload alone would justify.
        let mut failures: u32 = 0;
        loop {
            let batch = self.outbox.lock().next();
            if batch.is_empty() {
                failures = 0;
                std::thread::sleep(IDLE_POLL);
                continue;
            }
            // An upload is allowed minutes, and a capture that finished behind a slow one has a deadline of its
            // own that the leader is already counting down -- so this batch's uploads run at once rather than
            // one after another.
            // Cloned out once for the whole batch: an upload runs for minutes, and holding the lock across one
            // would be the heartbeat waiting behind a capture -- the stall the separate schedules rule out.
            let client = self.client.lock().clone();
            let failed = std::thread::scope(|scope| {
                let mut running = Vec::new();
                let mut failed = Vec::new();
                for report in batch {
                    let client = client.clone();
                    // Shared with the thread, so a spawn that fails still has the report to give back.
                    let report = std::sync::Arc::new(report);
                    let sent = report.clone();
                    // Fallible: at this host's thread limit a panicking spawn would take this schedule with it,
                    // and a worker whose only uploader has gone keeps every capture it ever finishes.
                    let started = std::thread::Builder::new()
                        .name("smeltr-capture-put".to_string())
                        .spawn_scoped(scope, move || client.report_capture(&sent));
                    match started {
                        Ok(handle) => running.push((report, handle)),
                        Err(e) => {
                            tracing::warn!(
                                name: "upload_not_started", target: "captures",
                                session = %report.session,
                                error = %e,
                                "could not start an upload, so this capture is offered again"
                            );
                            failed.push(report);
                        }
                    }
                }
                for (report, handle) in running {
                    match handle.join() {
                        Ok(Ok(())) => self.answered_report(&report),
                        Ok(Err(e)) => {
                            tracing::warn!(
                                name: "handback_failed", target: "captures",
                                session = %report.session,
                                error = %e,
                                "could not hand a capture report back, so it is offered again"
                            );
                            failed.push(report);
                        }
                        Err(_) => failed.push(report),
                    }
                }
                failed
            });
            if failed.is_empty() {
                failures = 0;
                continue;
            }
            {
                let mut outbox = self.outbox.lock();
                for report in failed {
                    // The thread that shared it has ended, so this is the only holder left.
                    outbox.unanswered(std::sync::Arc::unwrap_or_clone(report));
                }
            }
            failures = failures.saturating_add(1);
            std::thread::sleep(backoff(failures));
        }
    }

    /// The leader has `report`. A final report means it has this worker's answer for its session: the session is the
    /// leader's now. A report of a session still filling leaves it open, since removing it would stop a cold capture's
    /// own poll loop, which reads `open()` to decide whether to keep going.
    fn answered_report(&self, report: &crate::heartbeat::CaptureReport) {
        self.outbox.lock().answered(report);
        if report.finished.is_some() {
            self.answered(&report.session);
        }
    }

    /// Enrolls this worker again as a new one, where its leader no longer knows its credential and it still holds an
    /// enrollment code: an ephemeral worker forgotten while it was away, most often a container restarted in the pod
    /// whose state it kept. The new identity is kept first. Then the runtime ends the way any exit ends it, and the
    /// process exits for whatever supervises it to start it again as the new worker.
    ///
    /// A worker with no enrollment code, or one its enrollment code no longer enrolls, is left as it was -- refused,
    /// which it treats as a leader it cannot reach -- and tries again [`ENROLL_AGAIN_EVERY`] later. A revoked worker is
    /// not unknown, and never comes here.
    fn enroll_again(&self) {
        let Some(code) = self.config.enrollment_code.as_deref() else {
            return;
        };
        {
            let mut tried = self.enrolled_again_at.lock();
            if tried.is_some_and(|at| at.elapsed() < ENROLL_AGAIN_EVERY) {
                return;
            }
            *tried = Some(Instant::now());
        }
        let worker_id = generate_worker_id();
        let trusting = self.trusting.lock().clone();
        let token = match enroll(
            &self.config.leader_url,
            code,
            &worker_id,
            trusting.as_deref(),
            self.config.leader_trust_public,
        ) {
            Ok(token) => token,
            Err(refused) => {
                tracing::warn!(
                    name: "not_enrolled_again", target: "enrollment",
                    error = %refused.message(),
                    retry_in = ?ENROLL_AGAIN_EVERY,
                    "the leader no longer knows this worker's credential, and the enrollment code it holds did not \
                     enroll it again"
                );
                return;
            }
        };
        // The id before the credential: the leader answers a credential only for the id it was issued to. A start
        // between the two holds a credential the leader does not know, so it enrolls again under yet another id,
        // and the one enrolled here is never heard from and is forgotten like any ephemeral worker gone.
        if let Err(e) = save_worker_id(&self.config.state_dir, &worker_id)
            .and_then(|()| save_credential(&self.config.state_dir, &token))
        {
            tracing::error!(
                name: "not_kept_enrolled_again", target: "enrollment",
                error = %e,
                "this worker enrolled again and could not keep what it was given, so it will try again"
            );
            return;
        }
        tracing::info!(
            name: "enrolled_again", target: "enrollment",
            subject = %worker_id,
            "the leader no longer knew this worker's credential, so it enrolled again as a new worker, and stops \
             to start as it"
        );
        self.exit_to(Exit::Draining);
        self.arrived.notify_all();
        if !self.exit_reaches(Exit::Notice, EXIT_BUDGET) {
            tracing::warn!(
                name: "exit_not_drained", target: "processes",
                budget = ?EXIT_BUDGET,
                "this worker is ending before its runtime was confirmed stopped"
            );
        }
        // No notice: the leader has not heard from the new worker, and has already forgotten the old one.
        crate::logs::stop();
        std::process::exit(ENROLLED_AGAIN_EXIT);
    }

    /// The configured answer to a leader that has gone. Noticing is the heartbeat's; doing it is the deployer's,
    /// because stopping joins threads and this thread may not wait on them.
    fn consider_offline_stop(&self) {
        let Some(limit) = self.config.stop_after_unreachable_secs.map(Duration::from_secs) else {
            return;
        };
        let overdue = self.last_contact.lock().is_some_and(|last| last.elapsed() > limit);
        if overdue && self.commit.lock().is_some() {
            self.offline_stop.store(true, Ordering::Relaxed);
        }
    }

    // -- the discovery schedule ------------------------------------------------

    /// Make the clone and lookup store this worker starts with sound before anything reads them. Both are caches of
    /// what the leader holds: what does not read is removed, and fetched again as what was never fetched. Nothing
    /// runs from either until a fetch has succeeded, so removing them costs a worker that cannot reach its leader
    /// nothing it could run.
    fn check_caches(&self) {
        if is_bare_clone(&self.repo_dir)
            && let Err(e) = fetched_reads(&self.repo_dir)
        {
            tracing::warn!(
                name: "clone_damaged", target: "deploy",
                path = %self.repo_dir.display(),
                error = %e,
                "this worker's clone does not read, so it is removed and cloned again"
            );
            if let Err(e) = std::fs::remove_dir_all(&self.repo_dir) {
                tracing::warn!(
                    name: "clone_not_removed", target: "deploy",
                    path = %self.repo_dir.display(),
                    error = %e,
                    "this worker's clone does not read and could not be removed"
                );
            }
        }
        for (oid, removed) in crate::lookup::store::remove_damaged(&self.repo_dir) {
            match removed {
                Ok(()) => tracing::warn!(
                    name: "lookup_file_damaged", target: "deploy",
                    subject = %oid,
                    "a stored lookup file's bytes are not the ones its name says, so it is removed and fetched again"
                ),
                Err(e) => tracing::warn!(
                    name: "lookup_file_damaged", target: "deploy",
                    subject = %oid,
                    error = %e,
                    "a stored lookup file's bytes are not the ones its name says, and it could not be removed"
                ),
            }
        }
    }

    pub(crate) fn discover_forever(&self) -> ! {
        self.check_caches();
        // Said once per cause, not once per try: a fetch that keeps failing the same way is one fact.
        let mut failing: Option<String> = None;
        loop {
            // What the leader deploys is this worker's to follow only once it has checked in. After that this schedule is its own:
            // a heartbeat that fails cancels no discovery.
            if self.contacted() && self.confirmed_commit().is_some() {
                let mut supervising = self.supervising.lock();
                supervising.attempted_ms = Some(now_millis());
                supervising.discovered_ms = supervising.attempted_ms;
            } else if self.contacted() {
                self.supervising.lock().attempted_ms = Some(now_millis());
                let began = std::time::Instant::now();
                match fetch_deployed(&self.repo_dir, &self.config.leader_url, &self.token, &self.git_roots) {
                    Ok(head) => {
                        tracing::trace!(
                            name: "fetched", target: "deploy",
                            commit = %head,
                            ms = crate::logs::millis(began.elapsed()),
                            "the worker fetched the deployed commit from the leader"
                        );
                        if failing.take().is_some() {
                            tracing::info!(
                                name: "fetch_recovered", target: "deploy",
                                "fetched what the leader deploys again"
                            );
                        }
                        // Distinct from having looked: a worker whose fetches all fail keeps trying and learns
                        // nothing, and only one of these two moves while that is true.
                        let mut supervising = self.supervising.lock();
                        supervising.discovered_ms = Some(now_millis());
                        supervising.desired_commit = Some(head);
                        drop(supervising);
                        if let Err(e) = merge_packs(&self.repo_dir) {
                            tracing::warn!(
                                name: "packs_not_merged", target: "git",
                                error = %e,
                                "the clone's packs could not be merged, so it is tried again after the next fetch"
                            );
                        }
                    }
                    Err(e) => {
                        let cause = without_timings(&e);
                        if failing.as_ref() != Some(&cause) {
                            tracing::warn!(
                                name: "fetch_failed", target: "deploy",
                                error = %e,
                                "could not fetch what the leader deploys, so this worker keeps running what it has"
                            );
                            failing = Some(cause);
                        }
                    }
                }
            }
            // After the packs are merged, so none goes from under the build that reads the clone.
            if let Some(commit) = self.confirmed_commit() {
                self.publish(commit);
            }
            std::thread::sleep(self.heartbeat_interval());
        }
    }

    /// The commit discovery last fetched, when the leader's last answer names it too, so a fetch would learn nothing. A
    /// fetch is a new connection to the leader, and this is what keeps one off every interval of a fleet that is not
    /// being deployed to.
    fn confirmed_commit(&self) -> Option<String> {
        let cue = self.deployed_cue.lock().clone();
        cue.filter(|cue| self.supervising.lock().desired_commit.as_ref() == Some(cue))
    }

    /// Record `commit` as the newest thing seen, and wake the deployer. Only a commit that differs from the last
    /// one observed counts as a new observation: re-reporting the same head every interval would be a stream of
    /// targets that change nothing.
    fn publish(&self, commit: String) {
        let mut target = self.target.lock();
        if target.as_ref().is_some_and(|t| t.commit == commit) {
            return;
        }
        let generation = target.as_ref().map_or(1, |t| t.generation + 1);
        tracing::debug!(name: "target_discovered", target: "heartbeats", subject = %commit, generation, "the worker saw a new commit to deploy");
        *target = Some(Target { generation, commit });
        drop(target);
        self.arrived.notify_all();
    }

    // -- the deployment schedule -----------------------------------------------

    pub(crate) fn deploy_forever(&self) -> ! {
        let mut s = Schedule::default();
        let mut slot = Slot::Vacant(Vacant::at_startup());
        loop {
            if let Some(inbox) = slot.inbox() {
                self.absorb(inbox);
                self.drain_captured(inbox);
            }
            // Before any invitation is forwarded: a runtime about to be stopped for good is handed nothing more.
            if self.exiting() {
                self.end_for_exit(slot);
            }
            slot = self.end_wedged(slot, &mut s);
            slot = self.retire_exited(slot, &mut s);
            slot = self.stop_for_outage(slot, &mut s);
            slot = self.restart_if_asked(slot, &mut s);
            self.exit_if_blocked_too_long(&slot, &mut s);

            // Stopped for an outage stays stopped for the outage. Nothing is started while this holds, however
            // new the target, because what the setting is about is not processing without a leader to answer to.
            if self.out_of_contact() {
                self.phase("offline");
                std::thread::sleep(IDLE_POLL);
                continue;
            }

            self.phase(match slot {
                Slot::Blocked { .. } => "blocked",
                Slot::Running { .. } => "running",
                Slot::Vacant(_) => "idle",
            });

            let Some(target) = self.next_target(s.acted, s.retry_at) else {
                continue;
            };
            if s.acted != Some(target.generation) {
                // A different observation than the one this backoff was counted against: whatever made the
                // last target fail says nothing about this one, so it gets a first attempt rather than
                // inheriting how far the last one had backed off.
                s.failures = 0;
            }
            s.acted = Some(target.generation);
            s.retry_at = None;

            slot = match slot {
                // A newer target is not what unblocks this: what blocks it is a process that may still be
                // consuming, and starting a second one beside it is the thing that must not happen.
                blocked @ Slot::Blocked { .. } => blocked,
                slot => self.attempt(slot, &mut s, &target),
            };
        }
    }

    /// Ends what `slot` holds. The slot comes back vacant, or blocked when the end could not be confirmed.
    fn stop(&self, slot: Slot) -> Slot {
        let (handle, inbox) = match slot {
            Slot::Vacant(_) => return slot,
            Slot::Running { handle, inbox, .. } | Slot::Blocked { handle, inbox } => (handle, inbox),
        };
        self.phase("stopping");
        match self.end(handle, &inbox) {
            Ok(vacant) => {
                self.retired(&inbox);
                Slot::Vacant(vacant)
            }
            Err(handle) => Slot::Blocked { handle, inbox },
        }
    }

    /// Takes everything the runtime that has just stopped still had to say, including what it committed during its
    /// drain, before its inbox is dropped.
    fn retired(&self, inbox: &child::RuntimeInbox) {
        self.absorb(inbox);
        self.drain_captured(inbox);
        self.forget_runtime();
    }

    /// Records that the target is what this worker runs, so no failure of it is left to report or to back off from.
    fn succeeded(&self, s: &mut Schedule) {
        self.note_failure(None);
        s.failures = 0;
    }

    /// Reports `commit` as what the running runtime represents, and holds it against garbage collection.
    fn represent(&self, s: &mut Schedule, commit: &str) {
        *self.commit.lock() = Some(commit.to_string());
        self.succeeded(s);
        hold_running(&self.repo_dir, commit);
    }

    /// Hands the runtime what is waiting for it, and ends one that has stopped taking it.
    fn end_wedged(&self, mut slot: Slot, s: &mut Schedule) -> Slot {
        let wedged = self.route_invitations(slot.handle_mut())
            || self.mirror_to(slot.handle_mut())
            || self.route_assignments(slot.handle_mut())
            || self.route_backlog(slot.handle_mut())
            || self.route_log_levels(slot.handle_mut())
            || self.route_sender_fields(slot.handle_mut())
            || self.route_tables(slot.handle_mut());

        // A control pipe that has stopped taking frames: every capture forwarded to it from here on fails
        // the same way. `send_within`'s caller owes the tree a kill, and this is where that is paid -- the
        // tree may still be running, and ending it is what lets a replacement take its place.
        if wedged && let Some(handle) = slot.handle_mut() {
            tracing::warn!(
                name: "unresponsive", target: "processes",
                subject = %handle.commit,
                "a runtime stopped taking frames on its control pipe, so it is being ended"
            );
            slot = self.stop(slot);
            if matches!(slot, Slot::Vacant(_)) {
                s.back_off();
            }
        }
        slot
    }

    /// Retires a runtime that ended on its own. Confirmed dead is retired like any other ending; unconfirmed is
    /// not -- a descendant may still be consuming, so it blocks deployment the same as a kill this worker
    /// could not confirm, rather than being read as still running.
    fn retire_exited(&self, slot: Slot, s: &mut Schedule) -> Slot {
        let (handle, inbox, content) = match slot {
            Slot::Vacant(_) => return slot,
            Slot::Running { handle, inbox, content } => (handle, inbox, Some(content)),
            Slot::Blocked { handle, inbox } => (handle, inbox, None),
        };
        match (slot::exited(handle), content) {
            (Exited::Running(handle), Some(content)) => Slot::Running { handle, inbox, content },
            (Exited::Running(handle), None) => Slot::Blocked { handle, inbox },
            (Exited::Unconfirmed(handle), content) => {
                if content.is_some() {
                    tracing::error!(
                        name: "exit_unconfirmed", target: "processes",
                        subject = %handle.commit,
                        "the runtime ended but something it started may still be reading, so this worker deploys nothing until it is gone"
                    );
                }
                Slot::Blocked { handle, inbox }
            }
            (Exited::Confirmed { vacant, commit, exit }, _) => {
                tracing::warn!(
                    name: "exited", target: "processes",
                    subject = %commit,
                    %exit,
                    "the runtime ended on its own, so this worker is running nothing"
                );
                self.retired(&inbox);
                s.back_off();
                Slot::Vacant(vacant)
            }
        }
    }

    /// Stops the deployment when the leader has been unreachable for longer than this worker is set to run without it.
    fn stop_for_outage(&self, slot: Slot, s: &mut Schedule) -> Slot {
        if !self.take_offline_stop() || matches!(slot, Slot::Vacant(_)) {
            return slot;
        }
        tracing::warn!(
            name: "stopped_unreachable", target: "processes",
            limit = ?self.config.stop_after_unreachable_secs,
            "stopping the deployment: the leader has been unreachable for longer than this worker's \
             stop_after_unreachable_secs"
        );
        let slot = self.stop(slot);
        if matches!(slot, Slot::Vacant(_)) {
            // The target is worth acting on again, but not until the leader is back: the gate in
            // `deploy_forever` is what holds it, rather than this forgetting that it was ever deployed.
            s.acted = None;
            s.retry_at = None;
        }
        slot
    }

    /// Exits the process once the slot has been blocked for longer than this worker is set to wait. Whatever runs
    /// the worker then ends what is left of the runtime, which this process could not, and starts the worker again.
    fn exit_if_blocked_too_long(&self, slot: &Slot, s: &mut Schedule) {
        if !matches!(slot, Slot::Blocked { .. }) {
            s.blocked_since = None;
            return;
        }
        let since = *s.blocked_since.get_or_insert_with(Instant::now);
        let limit = self.config.exit_after_blocked_secs.map(Duration::from_secs);
        // Exiting would end the leader too, as a shutdown would.
        if self.config.in_leader || limit.is_none_or(|limit| since.elapsed() < limit) {
            return;
        }
        tracing::error!(
            name: "exiting_blocked", target: "processes",
            limit = ?self.config.exit_after_blocked_secs,
            "a deployment this worker stopped has not been confirmed gone for longer than exit_after_blocked_secs, so \
             the worker is exiting, for whatever runs it to end what is left and start it again"
        );
        // The runtime is not this thread's to end again, so the notice goes out at once.
        self.exit_to(Exit::Notice);
        self.exit_reaches(Exit::Told, NOTICE_BUDGET);
        crate::logs::stop();
        std::process::exit(BLOCKED_EXIT);
    }

    /// Restarts the deployment when asked: by an operator, or by a credential or certificate it names arriving. The same
    /// target starts again in a fresh runtime.
    fn restart_if_asked(&self, mut slot: Slot, s: &mut Schedule) -> Slot {
        if !self.restart_due.swap(false, Ordering::Relaxed) {
            return slot;
        }
        if matches!(slot, Slot::Blocked { .. }) {
            tracing::warn!(
                name: "restart_blocked", target: "processes",
                "a restart was asked for, but this worker's runtime could not be confirmed dead, so nothing \
                 restarts"
            );
        }
        if let Slot::Running { handle, .. } = &slot {
            tracing::info!(name: "restarting", target: "processes", subject = %handle.commit, "restarting the deployment");
            slot = self.stop(slot);
        }
        s.acted = None;
        s.retry_at = None;
        slot
    }

    /// Acts on `target`: represents it when what runs already holds it, and otherwise checks it, ends what runs and
    /// starts it.
    fn attempt(&self, slot: Slot, s: &mut Schedule, target: &Target) -> Slot {
        if let Slot::Running { handle, .. } = &slot
            && handle.commit == target.commit
        {
            // Already running exactly this. Said again because an unrelated commit may have moved what this
            // worker reports since, and rolling back to what is running is not being behind -- nor is it a
            // failure to go on reporting, or one to go on backing off from.
            self.represent(s, &target.commit);
            return slot;
        }

        let arriving = match unpanicked(|| content_id(&self.repo_dir, &target.commit, &self.config.group_id)) {
            Ok(arriving) => arriving,
            Err(why) => {
                self.refuse(s, target, &why);
                return slot;
            }
        };
        if let Slot::Running { content, .. } = &slot
            && *content == arriving
        {
            // Same configuration under a new commit: what this worker represents moves, and nothing restarts.
            tracing::debug!(name: "commit_represented", target: "deploy", subject = %target.commit, "a new commit holds what this worker already runs, so nothing restarts");
            self.represent(s, &target.commit);
            return slot;
        }

        // Every refusal comes before anything stops (design doc, Control plane). The runtime loads this
        // commit again in its own process, but that is past the teardown; this is the copy that decides
        // whether there is one, so a commit that will not load never costs a deployment that was working.
        let validated = match unpanicked(|| self.validate(&target.commit)) {
            Ok(validated) => validated,
            Err(why) => {
                self.refuse(s, target, &why);
                return slot;
            }
        };

        // Nothing may start while something might still be consuming, so the old runtime is confirmed dead
        // before the new one is asked to exist.
        match self.stop(slot) {
            // A process asked to end while the old runtime stopped starts nothing it would only stop again.
            Slot::Vacant(vacant) if self.exiting() => Slot::Vacant(vacant),
            Slot::Vacant(vacant) => self.start(vacant, s, target, arriving, validated),
            held => {
                self.note_failure(Some(
                    "a runtime could not be confirmed dead, so nothing will start in its place",
                ));
                held
            }
        }
    }

    /// Reports why `target` cannot run, and tries it again after a backoff. What runs keeps running.
    fn refuse(&self, s: &mut Schedule, target: &Target, why: &str) {
        tracing::error!(
            name: "commit_refused", target: "deploy",
            subject = %target.commit,
            error = %why,
            "a commit was fetched but will not run"
        );
        self.note_failure(Some(why));
        s.back_off();
    }

    /// Starts `target` in `vacant`.
    fn start(
        &self,
        vacant: Vacant,
        s: &mut Schedule,
        target: &Target,
        arriving: ContentId,
        validated: Validated,
    ) -> Slot {
        s.incarnation += 1;
        let inbox = Arc::new(child::RuntimeInbox::default());
        let commit = &target.commit;
        match self.begin(vacant, target, &validated, s.incarnation, &inbox) {
            Begun::Started(handle) => {
                tracing::info!(name: "deployed", target: "deploy", subject = %commit, incarnation = s.incarnation, "the runtime is running the commit");
                // What this process itself may have opened a capture against, it no longer may. Its sources
                // are all it needs: this process's own registry labels no subject.
                self.captures.set_deployed(&Arc::new(crate::metrics::Subjects {
                    sources: validated.sources,
                    ..Default::default()
                }));
                {
                    let mut supervising = self.supervising.lock();
                    supervising.incarnation = Some(s.incarnation);
                    supervising.listens = validated.listening;
                }
                // It has nothing assigned yet. Its first turn tells it what the leader assigns here, each ledger
                // fetched afresh: the last runtime's reports have moved them since.
                self.assignments.lock().restarted();
                self.log_levels.restarted();
                self.sender_fields.restarted();
                self.tables.restarted();
                self.represent(s, commit);
                // What the runtime that started names and nothing else: a version it does not quote is of no
                // further use here, and a worker that kept everything it had ever been sent would hold a
                // growing pile of dead credentials. Not while the leader deploys another commit, whose credentials
                // arrive before it starts.
                let mut secrets = self.secrets.lock();
                if self.deployed_cue.lock().as_ref() == Some(commit) {
                    secrets.keep_only(&validated.named);
                }
                drop(secrets);
                // The runtime it replaced is gone, so nothing maps a file this one does not name.
                crate::lookup::store::keep_only(&self.repo_dir, &validated.lookup_files);
                // Nor listens on an address this one does not.
                self.receiver_sockets.lock().keep_only(&validated.listens);
                Slot::Running {
                    handle,
                    inbox,
                    content: arriving,
                }
            }
            Begun::Refused(vacant) => {
                self.retired(&inbox);
                *self.named.lock() = Named::default();
                // Nothing runs, so nothing may look as if it listens: a sender is refused at once rather than
                // left waiting in a queue nobody takes from. The retry binds again.
                self.receiver_sockets.lock().keep_only(&[]);
                // The same target again once the backoff has run: a process that ended before it was ready may start
                // the next time.
                s.back_off();
                tracing::debug!(name: "retry_scheduled", target: "deploy", subject = %target.commit, failures = s.failures, retry_in_secs = backoff(s.failures).as_secs(), "the deploy is tried again after a backoff");
                Slot::Vacant(vacant)
            }
            Begun::Unconfirmed(handle) => {
                self.forget_runtime();
                Slot::Blocked { handle, inbox }
            }
        }
    }

    /// Start a runtime for `target` and wait for it to say the startup steps completed. A process that exists is
    /// not a deployment that runs, so what is waited for is readiness and never liveness.
    fn begin(
        &self,
        vacant: Vacant,
        target: &Target,
        validated: &Validated,
        incarnation: u64,
        inbox: &Arc<child::RuntimeInbox>,
    ) -> Begun {
        tracing::info!(name: "runtime_starting", target: "processes", subject = %target.commit, "starting a runtime for a commit");
        self.phase("starting");
        // Held until the runtime's credentials are chosen, so one that arrives while it starts restarts it.
        let mut named = self.named.lock();
        named.clone_from(&validated.named);
        let spec = child::StartSpec {
            state_dir: self.config.state_dir.clone(),
            repo_dir: self.repo_dir.clone(),
            commit: target.commit.clone(),
            group_id: self.config.group_id.clone(),
            thread_limit: self.config.thread_limit,
            memory: self.config.memory,
            memory_weights: self.config.memory_weights,
            heartbeat_interval: self.heartbeat_interval(),
            worker_id: self.worker_id.clone(),
            // Only what this commit quotes. A runtime is not handed credentials its own bundle does not name,
            // and never the pile of every version this worker has been sent since it started.
            secrets: self.secrets.lock().deliveries_for(&named),
            incarnation,
        };
        drop(named);
        let mut sockets = self.receiver_sockets.lock();
        sockets.hold(&validated.listens);
        // Only what this target serves: a socket a runtime adopts stays open for its life.
        let started = vacant.start(spec, inbox, &sockets, &validated.listens);
        drop(sockets);
        let handle = match started {
            Ok(h) => h,
            Err((vacant, e)) => {
                tracing::error!(
                    name: "not_started", target: "processes",
                    subject = %target.commit,
                    error = %e,
                    "could not start a runtime process"
                );
                self.note_failure(Some(&format!("could not start a runtime process: {e}")));
                return Begun::Refused(vacant);
            }
        };
        let deadline = Instant::now() + STARTUP_BUDGET;
        while Instant::now() < deadline {
            if inbox.ready.load(Ordering::Relaxed) {
                return Begun::Started(handle);
            }
            if let Some(reason) = inbox.failed.lock().clone() {
                tracing::error!(
                    name: "commit_refused", target: "deploy",
                    subject = %target.commit,
                    error = %reason,
                    "a commit was fetched but will not run"
                );
                self.note_failure(Some(&reason));
                // Ended even though it said so itself: a process that refused its target has still been started,
                // and what it may have spawned is this worker's to be sure of before anything replaces it.
                return self.ended(handle, inbox);
            }
            if inbox.exited.load(Ordering::Relaxed) {
                tracing::error!(
                    name: "exited_unready", target: "processes",
                    subject = %target.commit,
                    "a runtime exited before it reported itself ready"
                );
                self.note_failure(Some("a runtime exited before it reported itself ready"));
                return self.ended(handle, inbox);
            }
            // A process asked to end does not wait out a start only to stop what it started.
            if self.exiting() {
                return self.ended(handle, inbox);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        tracing::error!(
            name: "not_ready", target: "processes",
            subject = %target.commit,
            budget = ?STARTUP_BUDGET,
            "a runtime did not report itself ready in time, so it is being ended"
        );
        self.note_failure(Some("a runtime did not report itself ready in time"));
        self.ended(handle, inbox)
    }

    /// End an attempt that will not run. A startup that cannot be confirmed dead blocks exactly as a running
    /// deployment that cannot be does: it may still be holding a source, whatever it said about itself.
    fn ended(&self, handle: child::RuntimeHandle, inbox: &child::RuntimeInbox) -> Begun {
        match self.end(handle, inbox) {
            Ok(vacant) => Begun::Refused(vacant),
            Err(handle) => Begun::Unconfirmed(handle),
        }
    }

    /// End a runtime and confirm it. `Err` is a process the operating system would not confirm dead, which is the
    /// one state this worker cannot deploy out of: it says so and keeps heartbeating.
    fn end(&self, handle: child::RuntimeHandle, inbox: &child::RuntimeInbox) -> Result<Vacant, child::RuntimeHandle> {
        slot::end(handle, GRACEFUL_STOP_BUDGET, HARD_STOP_BUDGET, inbox).map_err(|(handle, e)| {
            tracing::error!(
                name: "unkillable", target: "processes",
                subject = %handle.commit,
                error = %e,
                "a runtime could not be confirmed dead, so nothing will be started in its place until it is: \
                 this needs an operator, since a replacement beside a reader that may still be consuming is \
                 two consumers on one source"
            );
            handle
        })
    }

    /// Take what the runtime has said since this was last called, and hold it for the heartbeat. Its counts and
    /// its logs are added to whatever the leader has not taken yet; what its threads are doing is replaced, since
    /// that is a description of now.
    fn absorb(&self, inbox: &child::RuntimeInbox) {
        let Some(mut arrived) = inbox.report.lock().take() else {
            return;
        };
        // Resolved here, against the names the runtime that wrote them sent alongside. A sample labels its source
        // by position, and a position is only meaningful against the topology it was written under: held until
        // the leader takes it, it may outlive that runtime and be read beside its replacement's names.
        resolve_subject_labels(&mut arrived.gathered.metrics, &arrived.state.subjects);
        // Totals for the metrics endpoint, which reads the whole worker from this process.
        self.registry.mirror(
            arrived
                .gathered
                .metrics
                .iter()
                .cloned()
                .filter_map(heartbeat::MetricSampleDto::into_sample),
        );
        let mut held = self.runtime.lock();
        *held = Some(match held.take() {
            Some(previous) => previous.followed_by(arrived),
            None => arrived,
        });
    }

    /// What the metrics endpoint answers a scrape with: this process's registry, its subjects named as the heartbeat
    /// names them, and the runtime's totals it mirrors. A counter both processes write, such as a capture's, reads as
    /// their sum, and a gauge both set as this process's own.
    pub(crate) fn scrape(&self) -> String {
        let mut own = self.registry.snapshot();
        if let Some(held) = self.runtime.lock().as_ref() {
            for sample in &mut own {
                held.state.subjects.resolve(&mut sample.key.labels);
            }
        }
        crate::metrics::exposition::render(own.into_iter().chain(self.registry.snapshot_mirrored()))
    }

    /// Stop reporting a runtime that is no longer there. A stale report would have the leader believe threads are
    /// running for the life of this process, and a stale incarnation would have it believe a dead process exists.
    fn forget_runtime(&self) {
        if let Some(held) = self.runtime.lock().as_mut() {
            // Its threads are gone, so nothing is reported about them. What it counted and said before it went is
            // still owed to the leader, and is carried by the beats that follow.
            held.state = child::RuntimeState::default();
            // Its streams are the exception: the leader judges a beat's streams by the commit the beat names, and a
            // later beat no longer names this runtime's commit.
            held.gathered.streams = None;
        }
        if let Some(window) = self.owed.lock().window.as_mut() {
            window.streams = None;
        }
        self.registry.forget_mirrored();
        *self.commit.lock() = None;
        {
            let mut supervising = self.supervising.lock();
            supervising.incarnation = None;
            supervising.listens.clear();
        }
        self.captures.set_deployed(&Arc::default());
    }

    /// Whether this process has been asked to end.
    fn exiting(&self) -> bool {
        *self.exit.lock() >= Exit::Draining
    }

    /// Moves this process on its way out, never back.
    fn exit_to(&self, step: Exit) {
        let mut exit = self.exit.lock();
        if *exit < step {
            *exit = step;
            self.exit_changed.notify_all();
        }
    }

    /// Waits until this process is at `step` on its way out, for at most `budget`. `false` is the budget spent.
    fn exit_reaches(&self, step: Exit, budget: Duration) -> bool {
        let deadline = Instant::now() + budget;
        let mut exit = self.exit.lock();
        while *exit < step {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            exit = self.exit_changed.wait_timeout(exit, left).0;
        }
        true
    }

    /// Ends this worker: the deployer ends the runtime, then the heartbeat tells the leader the worker is stopping.
    /// Returns once both are done, or once each has had as long as it gets.
    ///
    /// The notice goes out on the heartbeat's own thread, behind whatever beat it is already sending: a beat that
    /// landed after it would say the worker was back.
    pub(crate) fn stop_for_exit(&self) {
        self.exit_to(Exit::Draining);
        // Woken rather than left to its next poll, so a deployer waiting on a target sees this at once.
        self.arrived.notify_all();
        if !self.exit_reaches(Exit::Notice, EXIT_BUDGET) {
            tracing::warn!(
                name: "exit_not_drained", target: "processes",
                budget = ?EXIT_BUDGET,
                "this worker is ending before its runtime was confirmed stopped"
            );
            self.exit_to(Exit::Notice);
        }
        if !self.exit_reaches(Exit::Told, NOTICE_BUDGET) {
            tracing::warn!(
                name: "exit_not_told", target: "processes",
                budget = ?NOTICE_BUDGET,
                "this worker is ending before its leader was told it is stopping, so the leader will report it silent"
            );
        }
    }

    /// The deployer's half of [`Self::stop_for_exit`]: end what `slot` holds the way a redeploy ends it, then start
    /// nothing more. Never returns; the thread that asked ends the process.
    ///
    /// A blocked runtime is one whose kill already went unconfirmed. Asking it again buys nothing, so it is left for
    /// the process's own end, held here rather than dropped: a drop is one more kill, on the way out of a process
    /// that is ending anyway.
    fn end_for_exit(&self, slot: Slot) -> ! {
        let _held = match slot {
            running @ Slot::Running { .. } => self.stop(running),
            slot => slot,
        };
        self.phase("stopped");
        tracing::info!(
            name: "stopped_for_exit", target: "processes",
            "this worker's runtime has stopped, and nothing more will start before the process ends"
        );
        self.exit_to(Exit::Notice);
        loop {
            std::thread::park();
        }
    }

    /// Hand the runtime what this process recorded and said since it last did, once per heartbeat, so a metrics or
    /// logs source there reads the whole worker. The metrics cursor moves, and the logs leave, once the frame is on
    /// the pipe; with no runtime, the metrics wait for one and the logs are not kept.
    ///
    /// `true` is a control pipe that would not take the frame, as for [`Supervisor::route_invitations`].
    fn mirror_to(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        let mut logs_mirror = self.logs_mirror.lock();
        let Some(handle) = running else {
            *logs_mirror = None;
            return false;
        };
        let tap = logs_mirror.get_or_insert_with(crate::logs::tap);
        if !self.mirror_due.swap(false, Ordering::Relaxed) {
            return false;
        }
        let peeked = self.registry.peek_delta(crate::metrics::SUBSCRIBER_MIRROR);
        // As many as a report carries up, and no more than their share of the frame: a frame refused for its size
        // would be refused every time it was built, and the deploy loop would end the runtime over it.
        let mut said = tap.drain(heartbeat::LOGS_PER_HEARTBEAT);
        let mut logs = Vec::with_capacity(said.len());
        let mut bytes = 0;
        for event in &said {
            let log = heartbeat::LogDto::from(event);
            bytes += serde_json::to_vec(&log).map_or(0, |encoded| encoded.len());
            if bytes > child::MIRROR_LOG_BYTES && !logs.is_empty() {
                break;
            }
            logs.push(log);
        }
        tap.put_back(said.split_off(logs.len()));
        match handle.mirror(
            peeked.iter().cloned().map(heartbeat::MetricSampleDto::from).collect(),
            logs,
        ) {
            Ok(()) => {
                self.registry.commit_delta(crate::metrics::SUBSCRIBER_MIRROR, &peeked);
                false
            }
            Err(e) => {
                tap.put_back(said);
                tracing::warn!(
                    name: "not_mirrored", target: "logs",
                    error = %e,
                    "could not hand the runtime this process's metrics and logs, so it is being ended"
                );
                true
            }
        }
    }

    /// Serves a capture in this process. The caller holds the invitations lock.
    fn serve_here(&self, invitation: crate::heartbeat::CaptureInvitation) {
        let secrets = self.secrets.lock().clone();
        serve_capture(&self.captures, invitation, &self.registry, &secrets);
    }

    /// Hand each waiting invitation to the runtime, or serve it here when none is running. A worker with nothing
    /// deployed still answers a capture -- that is what lets an operator read a source before anything runs
    /// against it. A running runtime is first told every session the leader lists, when that has changed. A
    /// session this process still holds stays here, and one the leader no longer wants from this worker is not
    /// served. Each is decided under the invitations lock. One served here is admitted under it; one forwarded is
    /// written after it is released, so it can reach the runtime after the leader let its session go, and the next
    /// listing that leaves the session out ends it there.
    ///
    /// `true` is a control pipe that would not take a frame: `send_within`'s own obligation is that its caller
    /// owes the tree a kill, since the writer may be stuck on that frame until the pipe closes. Every other
    /// caller reaches `kill_tree` by dropping the handle or stopping on its own deadline; this one has no handle
    /// to drop, so it says so and leaves ending the runtime to the deploy loop.
    pub(crate) fn route_invitations(&self, mut running: Option<&mut child::RuntimeHandle>) -> bool {
        let (waiting, listing) = {
            let mut held = self.invitations.lock();
            let waiting = std::mem::take(&mut held.queued);
            let listing = std::mem::take(&mut held.changed).then(|| {
                let mut sessions: Vec<String> = held.listed.iter().cloned().collect();
                sessions.sort();
                sessions
            });
            (waiting, listing)
        };
        let mut wedged = false;
        // First, so the runtime lets go of what the leader dropped before it is handed anything new, and a pipe that
        // refused this is handed nothing.
        if let (Some(handle), Some(sessions)) = (running.as_deref_mut(), listing)
            && let Err(e) = handle.listed(sessions)
        {
            tracing::warn!(
                name: "listing_not_forwarded", target: "captures",
                error = %e,
                "could not tell the runtime which captures the leader still lists, so it is being ended"
            );
            wedged = true;
        }
        let mut requeue = Vec::new();
        for invitation in waiting {
            // Once one frame has gone unanswered, the deployment it was meant for is on its way out, but this
            // worker still reports its sources deployed until the deploy loop ends it -- serving the rest of the
            // batch now, the way a worker with nothing running would, would mark them covered by a source
            // nothing is reading. Left queued for the round after that deployment is gone.
            if wedged {
                requeue.push(invitation);
                continue;
            }
            let session = invitation.session.clone();
            // Decided under the lock the heartbeat lets go under and the upload thread marks an answer under. Held
            // while this process admits, so what it serves itself is never served after either. A forward is
            // written after it is released and admitted on the runtime's own thread, so it can land after either;
            // the next listing that leaves its session out ends it there.
            let held = self.invitations.lock();
            if !held.wants(&session) {
                continue;
            }
            match running.as_deref_mut() {
                Some(handle) => {
                    // Still held here: begun before the runtime started and still filling on a source it does not
                    // read, or finished and waiting for its report to be sent. The leader lists it until it has
                    // that report, and forwarding it would start a second driver under this worker's id.
                    let here = self.captures.holds(&session);
                    drop(held);
                    if here {
                        continue;
                    }
                    let _about = invitation.span().entered();
                    if let Err(e) = handle.capture(invitation) {
                        tracing::warn!(
                            name: "not_forwarded", target: "captures",
                            error = %e,
                            "could not hand a capture to the runtime, so it is not being served"
                        );
                        wedged = true;
                    }
                }
                None => self.serve_here(invitation),
            }
        }
        if !requeue.is_empty() {
            let mut held = self.invitations.lock();
            let inv = &mut *held;
            for invitation in requeue {
                if inv.wants(&invitation.session) && !inv.queued.iter().any(|q| q.session == invitation.session) {
                    inv.queued.push(invitation);
                }
            }
        }
        wedged
    }

    /// Tell the running runtime which single-worker sources are assigned to it, when that has changed or a grant it did
    /// not make is due again ([`Assignments::plan`]). A frame that grants a source waits for a thread of its own to
    /// fetch its ledger, and is sent on the first turn after; one that grants none goes at once.
    ///
    /// `true` is a control pipe that would not take the frame, as for [`Supervisor::route_invitations`].
    pub(crate) fn route_assignments(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        let Some(handle) = running else { return false };
        let (granted, applied) = self
            .runtime
            .lock()
            .as_ref()
            .map(|r| (r.state.granted.clone(), r.state.assignments_applied))
            .unwrap_or_default();
        let now = Instant::now();
        let (seq, frame) = {
            let mut assignments = self.assignments.lock();
            let fetched = assignments.fetched.take();
            let frame = match fetched {
                Some((epoch, frame)) if epoch == assignments.epoch => frame,
                stale => {
                    // Superseded while it was fetched: what it fetched is not this epoch's to hand over.
                    for (granted, _) in stale.into_iter().flat_map(|(_, frame)| frame) {
                        granted.discard_ledger();
                    }
                    if assignments.fetching == Some(assignments.epoch) {
                        return false;
                    }
                    let Some(plan) = assignments.plan(&granted, applied, now) else {
                        return false;
                    };
                    if plan.iter().any(|(_, offer)| *offer == Offer::Grant) {
                        assignments.fetching = self.fetch_ledgers(assignments.epoch, plan);
                        return false;
                    }
                    plan
                }
            };
            assignments.seq += 1;
            (assignments.seq, frame)
        };
        let granted: Vec<assigned::Granted> = frame.iter().map(|(h, _)| h.clone()).collect();
        match handle.assignments(seq, granted) {
            Ok(()) => {
                self.assignments.lock().sent(seq, &frame, now);
                false
            }
            Err(e) => {
                tracing::warn!(
                    name: "assignments_not_forwarded", target: "heartbeats",
                    error = %e,
                    "could not tell the runtime which sources the leader assigns to it, so it is being ended"
                );
                true
            }
        }
    }

    /// Keep this process's lines at the levels the leader sent, and have the runtime keep its at them too.
    fn follow_log_levels(&self, levels: heartbeat::LogLevels) {
        if self.log_levels.follow(&levels) {
            levels.apply();
            self.arrived.notify_all();
        }
    }

    /// Have the runtime count the sender fields the leader sent.
    fn follow_sender_fields(&self, fields: Vec<heartbeat::SenderFields>) {
        if self.sender_fields.follow(&fields) {
            self.arrived.notify_all();
        }
    }

    /// Have the runtime maintain the tables the leader has given this worker.
    fn follow_tables(&self, tables: Vec<heartbeat::TableKey>) {
        if self.tables.follow(&tables) {
            self.arrived.notify_all();
        }
    }

    /// Hand the running runtime the tables the leader last gave this worker, when it does not have them. Returns
    /// whether the control pipe has stopped taking frames.
    fn route_tables(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        self.tables
            .route(running, child::RuntimeHandle::tables, "the tables to maintain")
    }

    /// Hand the running runtime the levels the leader last sent, when it does not have them. Returns whether the
    /// control pipe has stopped taking frames.
    fn route_log_levels(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        self.log_levels
            .route(running, child::RuntimeHandle::log_levels, "the log levels")
    }

    /// Hand the running runtime the sender fields the leader last sent, when it does not have them. Returns whether the
    /// control pipe has stopped taking frames.
    fn route_sender_fields(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        self.sender_fields
            .route(running, child::RuntimeHandle::sender_fields, "the sender fields")
    }

    /// Tell the running runtime whether the progress waiting here for the leader is past its bound, when that has
    /// changed or the runtime has not been told. Held sources there read nothing new while it is, which is what
    /// bounds this backlog through an outage: their commits still arrive, and are kept.
    ///
    /// `true` is a control pipe that would not take the frame, as for [`Supervisor::route_invitations`].
    fn route_backlog(&self, running: Option<&mut child::RuntimeHandle>) -> bool {
        // What the owed window took waits for the leader as much as what the runtime's report still holds. Both
        // under the window's lock, taken first as `next_beat` takes it, so no progress moves between the two reads.
        let weight = {
            let owed = self.owed.lock();
            let runtime = self.runtime.lock();
            owed.window.as_ref().map_or(0, |w| assigned::backlog(&w.progress))
                + runtime.as_ref().map_or(0, |r| assigned::backlog(&r.gathered.progress))
        };
        let full = {
            let mut assignments = self.assignments.lock();
            let full = assigned::backlogged(assignments.backlogged, weight);
            if full != assignments.backlogged {
                assignments.backlogged = full;
                if full {
                    tracing::warn!(
                        name: "progress_backlogged", target: "pipelines",
                        weight,
                        "more progress is waiting for the leader than this worker keeps, so its assigned sources read \
                         nothing new until the leader takes it"
                    );
                } else {
                    tracing::info!(
                        name: "progress_drained", target: "pipelines",
                        weight,
                        "the progress waiting for the leader has drained, so this worker's assigned sources read again"
                    );
                }
            }
            if assignments.told_backlogged == Some(full) {
                return false;
            }
            full
        };
        let Some(handle) = running else { return false };
        match handle.backlogged(full) {
            Ok(()) => {
                self.assignments.lock().told_backlogged = Some(full);
                false
            }
            Err(e) => {
                tracing::warn!(
                    name: "backlog_not_forwarded", target: "pipelines",
                    error = %e,
                    "could not tell the runtime whether its progress is backlogged, so it is being ended"
                );
                true
            }
        }
    }

    /// Fetch the ledger of each source `plan` grants, on a thread of its own, and leave the frame for the deployer.
    /// A ledger that could not be fetched leaves its source kept rather than granted, and so offered again after its
    /// backoff. A frame whose epoch has moved on by the time it is ready is thrown away with its files.
    ///
    /// Returns the epoch it fetches for, or `None` when the thread did not start. The caller holds the lock on
    /// `assignments`, so this must not take it.
    fn fetch_ledgers(&self, epoch: u64, mut plan: Vec<(assigned::Granted, Offer)>) -> Option<u64> {
        let assignments = self.assignments.clone();
        let client = self.client.lock().clone();
        let dir = self.config.state_dir.join("ledgers");
        let spawned = std::thread::Builder::new()
            .name("smeltr-ledger-fetch".to_string())
            .spawn(move || {
                for (granted, _) in plan.iter_mut().filter(|(_, offer)| *offer == Offer::Grant) {
                    match fetch_ledger(&client, &dir, &granted.assignment.key, epoch) {
                        Ok(file) => granted.ledger_file = Some(file),
                        // Offered all the same, so the backoff counts this try.
                        Err(e) => tracing::warn!(
                            name: "ledger_not_fetched", target: "deploy",
                            subject = %granted.assignment.key.source,
                            error = %e,
                            "could not fetch the ledger of a source the leader assigns to this worker, so it is not \
                             read until it is fetched"
                        ),
                    }
                }
                let mut assigned = assignments.lock();
                if assigned.fetching == Some(epoch) {
                    assigned.fetching = None;
                }
                if assigned.epoch == epoch {
                    assigned.fetched = Some((epoch, plan));
                } else {
                    for (granted, _) in plan {
                        granted.discard_ledger();
                    }
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(
                name: "ledger_fetch_not_started", target: "deploy",
                error = %e,
                "could not start the thread that fetches ledgers, so the sources waiting on one are not read yet"
            );
            return None;
        }
        Some(epoch)
    }

    /// Hand the leader whatever captures a runtime finished. They arrive on the runtime's pipe and leave on the
    /// heartbeat's connection, so this is the one place they cross.
    fn drain_captured(&self, inbox: &child::RuntimeInbox) {
        // The runtime counted these delivered when it wrote them to this process, so from here the outbox is what
        // is holding them: a leader briefly unreachable costs a round trip rather than the records.
        let finished = std::mem::take(&mut *inbox.captured.lock());
        self.owe_captures(finished);
    }

    /// The target to act on now, or `None` when there is nothing to do yet.
    ///
    /// A generation this thread has not attempted is always something to do. The one it attempted last is
    /// something to do again only once `retry_at` has come, which is what makes a backoff a wait rather than a
    /// number nothing reads.
    fn next_target(&self, acted: Option<u64>, retry_at: Option<Instant>) -> Option<Target> {
        let ready = |held: &Option<Target>| {
            let due = retry_at.is_some_and(|at| Instant::now() >= at);
            held.as_ref().filter(|t| Some(t.generation) != acted || due).cloned()
        };
        let held = self.target.lock();
        if let Some(target) = ready(&held) {
            return Some(target);
        }
        // Woken by a newer target or by the retry falling due, whichever is first, and never for longer than it
        // takes to come back and see to everything else this thread owes.
        let wait = retry_at
            .map(|at| at.saturating_duration_since(Instant::now()))
            .unwrap_or(IDLE_POLL)
            .min(IDLE_POLL);
        let (held, _) = self.arrived.wait_timeout(held, wait);
        ready(&held)
    }

    /// Whether a queued offline stop still applies. The heartbeat queues one when contact is overdue and the
    /// deployer acts on it later; a leader that answered in between has ended the outage the stop was for.
    fn take_offline_stop(&self) -> bool {
        self.offline_stop.swap(false, Ordering::Relaxed) && self.out_of_contact()
    }

    /// Whether this worker has been out of contact for longer than its own setting says it may keep running.
    /// Being stopped for an outage lasts as long as the outage: a worker that restarted itself the moment after
    /// would be enforcing nothing.
    fn out_of_contact(&self) -> bool {
        let Some(limit) = self.config.stop_after_unreachable_secs.map(Duration::from_secs) else {
            return false;
        };
        self.last_contact.lock().is_none_or(|last| last.elapsed() > limit)
    }
}

/// The ledger the leader keeps for `key`, written into `dir` for the runtime to read, which removes it once read.
fn fetch_ledger(
    client: &HeartbeatClient,
    dir: &Path,
    key: &heartbeat::SourceKey,
    epoch: u64,
) -> Result<PathBuf, String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let file = dir.join(ledger_file_name(key, epoch));
    let mut body = client.fetch_ledger(key).map_err(|e| e.to_string())?;
    let mut out = std::fs::File::create(&file).map_err(|e| format!("{}: {e}", file.display()))?;
    std::io::copy(&mut body, &mut out).map_err(|e| format!("{}: {e}", file.display()))?;
    Ok(file)
}

/// The file a source's ledger is fetched into under `epoch`: a digest of its key, since a source's name and place
/// may hold anything a path cannot, and the epoch, so a fetch superseded while it runs never writes over the one
/// that replaced it.
fn ledger_file_name(key: &heartbeat::SourceKey, epoch: u64) -> String {
    let named = format!("{}\0{}", key.source, key.place);
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, named.as_bytes());
    let hex = BytesForm::Hex.text(digest.as_ref());
    format!("{hex}-{epoch}.ndjson")
}

/// Capped exponential backoff with jitter, so a fleet that all failed on one commit does not retry in step.
pub(crate) fn backoff(failures: u32) -> Duration {
    if failures == 0 {
        return REDEPLOY_RETRY_MIN;
    }
    let grown = REDEPLOY_RETRY_MIN.saturating_mul(1u32 << failures.min(6));
    let capped = grown.min(REDEPLOY_RETRY_MAX);
    // A quarter of the delay is enough to break a fleet out of lockstep.
    capped + crate::crypto::random_up_to(capped / 4)
}

/// Load what `group_id` runs at `commit`, not yet compiled. A refusal costs nothing that was running.
fn load_target(repo_dir: &Path, commit: &str, group_id: &str) -> Result<LoadedSystem, String> {
    // Whether the commit holds this group at all, which is what tells an unauthored group from an unreadable one.
    let content = content_id(repo_dir, commit, group_id)?;
    let mut system = match crate::leader::tree::resolve_group_at(repo_dir, commit, group_id) {
        Ok(s) => s,
        // A commit carries every group, so it holds this one before anybody authors it and after somebody deletes
        // it. Nothing to run is a state, not a failure.
        Err(_) if content.group.is_none() => {
            // Debug: the supervisor validates the commit and the runtime loads it, so an info line would be two.
            tracing::debug!(name: "group_not_authored", target: "deploy", %group_id, subject = %commit, "the commit has nothing for this worker's group, so it runs nothing");
            LoadedSystem::default()
        }
        Err(e) => return Err(format!("a commit was fetched but does not load: {e}")),
    };
    // What orders this commit's Kafka `start`s after those of the commits before it.
    let deployed_at = committer_time(repo_dir, commit)?;
    // Here rather than with the zone in `start_deployment`, so the supervisor holds the address the runtime binds.
    let listen_address = crate::startup_config::worker_listen_address();
    for source in &mut system.topology.sources {
        match &mut source.kind {
            crate::io::settings::SourceKind::Kafka(kafka) => kafka.deployed_at = deployed_at,
            crate::io::settings::SourceKind::Receiver(receiver) => receiver.listen.set_ip(listen_address),
            _ => {}
        }
    }
    Ok(system)
}

/// `commit`'s committer time, in unix seconds.
fn committer_time(repo_dir: &Path, commit: &str) -> Result<i64, String> {
    let repo = gix::open(repo_dir).map_err(|e| format!("opening {}: {e}", repo_dir.display()))?;
    let unreadable = |e: &dyn std::fmt::Display| format!("reading {commit}: {e}");
    let id = repo.rev_parse_single(commit).map_err(|e| unreadable(&e))?;
    let commit = id
        .object()
        .map_err(|e| unreadable(&e))?
        .try_into_commit()
        .map_err(|e| unreadable(&e))?;
    let time = commit
        .committer()
        .map_err(|e| unreadable(&e))?
        .time()
        .map_err(|e| unreadable(&e))?;
    Ok(time.seconds)
}

/// Load a commit and start running it, in the process that will run it. Every refusal here happens before
/// anything is consumed, and the supervisor tries the latest target again.
pub(crate) fn start_deployment(spec: &child::StartSpec, runtime: &child::Runtime) -> Result<Deployment, String> {
    let mut system = load_target(&spec.repo_dir, &spec.commit, &spec.group_id)?;
    let topology = system.compile_runnable();
    // What differs between the workers of a group, which the bundle they all run cannot say.
    let zone = crate::startup_config::worker_zone();
    for source in &mut system.topology.sources {
        if let crate::io::settings::SourceKind::Kafka(kafka) = &mut source.kind
            && kafka.service == crate::io::settings::KafkaService::Kafka
        {
            kafka.member = Some(spec.worker_id.clone());
            kafka.rack = zone.clone();
        }
    }
    for destination in &mut system.topology.destinations {
        destination.kind.take_zone(zone.as_deref());
    }
    let sources = system.topology.sources.len();
    let delivered = delivered(&system, &topology);
    let fitted = memory::fit(
        &mut system.topology,
        &delivered,
        sources * lane_depth(spec.thread_limit, sources),
        spec.memory,
        spec.thread_limit,
        crate::startup_config::stated_memory_budget_bytes(),
        spec.memory_weights,
    );
    tracing::debug!(name: "memory_fitted", target: "processes", columnar_bytes = fitted.columnar, "the deployment was sized to this worker's memory");
    process_memory_budget().set_limit(fitted.columnar);
    deploy(
        &system,
        Arc::new(topology),
        spec.thread_limit,
        spec.heartbeat_interval,
        fitted,
        runtime,
    )
    .map_err(|e| e.to_string())
}

/// The captures the supervisor serves itself, while no runtime runs or while the runtime stops. They are charged to the
/// memory a runtime would otherwise be sized to. A stopping runtime still uses its own, so the two together can use
/// more than that.
fn own_captures(memory: usize) -> Arc<capture::session::Captures> {
    let captures = capture::session::Captures::default();
    captures.charge_to(
        &crate::memory_bank::MemoryBank::new(memory.saturating_sub(2 * memory::BASELINE_BYTES)),
        0,
    );
    Arc::new(captures)
}

/// Serve one capture invitation. A source this deployment already reads is tapped by the transform threads with
/// no help from here, unless the capture reads the source itself; any other is opened on a thread of its own, which
/// never commits. A destination is
/// tapped by its egress thread, and one nothing here sends to is answered as such: a capture there opens nothing.
pub(crate) fn serve_capture(
    captures: &Arc<capture::session::Captures>,
    invitation: crate::heartbeat::CaptureInvitation,
    registry: &Arc<Metrics>,
    secrets: &crate::io::secrets::HeldSecrets,
) {
    for admitted in captures.admit(std::slice::from_ref(&invitation)) {
        if let Some(destination) = &admitted.invitation.destination {
            if !captures.sends_to(destination) {
                captures.fail(
                    &admitted,
                    format!("no deployment on this worker sends to destination {destination:?}"),
                );
            }
            continue;
        }
        if captures.served(&admitted.invitation) {
            continue;
        }
        let _about = admitted.invitation.span().entered();
        let (captures, thread_captures, registry) = (captures.clone(), captures.clone(), registry.clone());
        // Its own copy: a capture opens a source of its own, and a secured broker answers it no differently than
        // it answers the deployment.
        let secrets = secrets.clone();
        let name = format!("smeltr-capture-{}", admitted.invitation.session);
        let driven = admitted.clone();
        if let Err(e) = std::thread::Builder::new()
            .name(name)
            .spawn(move || capture::cold::run_cold_capture(&thread_captures, &driven, &registry, &secrets))
        {
            tracing::warn!(
                name: "thread_failed", target: "captures",
                error = %e,
                "could not start a capture thread"
            );
            // Admitted above, so a repeated invitation for this session would otherwise be ignored as a
            // duplicate forever. Reported rather than silently timing out as a quiet source.
            captures.fail(&admitted, format!("starting a capture thread failed: {e}"));
        }
    }
}

/// A fetch failure with the counts curl puts in it blanked -- how long it waited and how much it got, which differ
/// on every try of the same failure. Every other number, such as a status code, still tells two failures apart.
fn without_timings(error: &str) -> String {
    let words: Vec<&str> = error.split(' ').collect();
    let counts = |next: Option<&&str>| {
        next.is_some_and(|unit| {
            ["ms", "milliseconds", "seconds", "bytes", "out"]
                .iter()
                .any(|u| unit.starts_with(u))
        })
    };
    words
        .iter()
        .enumerate()
        .map(|(i, word)| {
            if !word.is_empty() && word.chars().all(|c| c.is_ascii_digit()) && counts(words.get(i + 1)) {
                "#"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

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

/// When a worker holding `pem` can verify no leader at all: the last of its roots to expire.
///
/// A rotation leaves a worker holding the outgoing root beside the incoming one, and reporting the outgoing date
/// would warn about the very step that resolves it.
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

/// How long a runtime has to load, compile and report that it is ready. This is generous: what it bounds is a startup
/// that will never finish, not one that is merely slow.
const STARTUP_BUDGET: Duration = Duration::from_secs(180);

/// How often a worker its leader no longer knows tries its enrollment code again.
const ENROLL_AGAIN_EVERY: Duration = Duration::from_secs(60);

/// What a worker that enrolled again exits with, so it is started again as the new worker. It is sysexits'
/// temporary failure: a supervisor that restarts only a service that failed restarts this one too.
const ENROLLED_AGAIN_EXIT: i32 = 75;

/// What a worker blocked for too long exits with: a failure, so a supervisor that restarts only a service that
/// failed restarts this one.
const BLOCKED_EXIT: i32 = 75;

#[cfg(test)]
mod tests {

    use crate::core::id::DestId;
    use crate::port::free_loopback;
    use crate::worker::capture::tests::{deployed, kafka_source};
    use crate::worker::deploy::reader_depth;
    use crate::worker::deploy::stop_deployment;
    use crate::worker::report::DEPLOY_LABEL;
    use crate::worker::report::Reporting;
    use crate::worker::report::Window;
    use crate::worker::report::threads_held;
    use crate::worker::tests::RUNTIME_WRITES_WITHIN;
    use crate::worker::tests::assignment_of;
    use crate::worker::tests::beat_from;
    use crate::worker::tests::capture_invitation;
    use crate::worker::tests::commit;
    use crate::worker::tests::dead_pipe_runtime;
    use crate::worker::tests::head_of;
    use crate::worker::tests::install_crypto_provider;
    use crate::worker::tests::invited;
    use crate::worker::tests::ledger_entries;
    use crate::worker::tests::progress_of;
    use crate::worker::tests::progress_weighing;
    use crate::worker::tests::receiver_into_elasticsearch;
    use crate::worker::tests::recording_runtime;
    use crate::worker::tests::repo;
    use crate::worker::tests::routed_until;
    use crate::worker::tests::silent_leader;
    use crate::worker::tests::source_key;
    use crate::worker::tests::started_unanswered;
    use crate::worker::tests::temp_dir;
    use crate::worker::tests::write;

    use std::collections::HashSet;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use std::time::{Duration, Instant};

    use crate::core::id::SourceId;

    use crate::heartbeat::{self, HeartbeatClient, HeartbeatRequest};

    use crate::metrics::Metrics;

    use super::*;
    use crate::worker::outbox::CAPTURES_WAITING;
    use std::sync::atomic::AtomicUsize;

    /// `ureq` bounds no part of a request on its own, so an agent built without a budget waits on a leader that
    /// accepts and never answers for as long as the socket stays open. `HeartbeatClient` builds its agents with the
    /// same builder as `agent_trusting`, so these cover the heartbeat and the capture report too.
    #[test]
    fn every_agent_that_talks_to_the_leader_gives_up_on_a_silent_one() {
        install_crypto_provider();
        let budget = Duration::from_millis(200);
        let platform =
            heartbeat::agent_trusting(None, true, budget).expect("an agent trusting the platform's own roots");
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("a self-signed certificate");
        let authority = heartbeat::agent_trusting(Some(cert.pem().as_bytes()), true, budget)
            .expect("an agent trusting an authority");
        // The one that verifies nothing included: it is a worker's very first request, made before it holds an
        // authority at all, and the address it goes to is the one nothing has vouched for yet.
        let unverified = heartbeat::agent_without_verification(budget);

        let port = silent_leader();
        // Over TLS the stall is in the handshake. Over plain HTTP it is in the wait for an answer.
        for scheme in ["https", "http"] {
            for (name, agent) in [
                ("platform", &platform),
                ("authority", &authority),
                ("unverified", &unverified),
            ] {
                // On its own thread, so an agent with no budget fails this test rather than hanging it. A thread
                // left waiting ends with the process.
                let (sent, received) = std::sync::mpsc::channel();
                let agent = agent.clone();
                let url = format!("{scheme}://127.0.0.1:{port}/api/health");
                std::thread::spawn(move || {
                    let _ = sent.send(agent.get(url).call().map(|response| response.status()));
                });
                let answered = received
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap_or_else(|_| panic!("{name} over {scheme}: the budget did not bound the stall"));
                // A timeout, and nothing else: a connection refused or dropped also fails fast, and proves no budget.
                assert!(
                    matches!(answered, Err(ureq::Error::Timeout(_))),
                    "{name} over {scheme}: a leader that never answers should end in a timeout: {answered:?}"
                );
            }
        }
    }

    #[test]
    fn a_dlq_does_not_hold_the_reader_at_the_floor() {
        use crate::core::error::ExceptionKind;
        use crate::plan::config::{Answer, OnException};
        let to_kafka = || Answer::Deliver(vec![DestId::new(2)]);
        use crate::topology::{CompiledDeliverRule, CompiledRoute, CompiledTopology};
        let route = |to: Vec<crate::core::id::DestId>| CompiledRoute {
            id: "r".into(),
            name: "r".into(),
            source: SourceId::new(0),
            cond: None,
            pipeline: 0,
            deliver: vec![CompiledDeliverRule {
                when: None,
                to,
                compiled_patterns: Default::default(),
            }],
            compiled_patterns: Default::default(),
            on_exception: Default::default(),
        };
        let mut topology = CompiledTopology {
            routes: vec![route(vec![DestId::new(1)])],
            pipelines: std::collections::HashMap::new(),
            metas: crate::io::settings::SourceMetas::new(),
            on_exception: {
                let mut group = OnException::default();
                for kind in [ExceptionKind::Unmatched, ExceptionKind::Unprocessable] {
                    group.answers[kind.index()] = to_kafka();
                }
                group
            },
            dlq_of: std::collections::HashMap::from([(DestId::new(1), vec![DestId::new(2)])]),
            records: std::collections::HashMap::new(),
            mappings: Default::default(),
            native_variants: Default::default(),
            payloads: std::collections::HashMap::new(),
            id_fields: Vec::new(),
        };
        const QUEUE: usize = 64 * 1024 * 1024;

        // The Kafka destination is the unprocessable destination, the unmatched destination and Elasticsearch's DLQ.
        // The flow goes to Elasticsearch, so the reader may have one queue outstanding.
        assert_eq!(reader_depth(&topology, SourceId::new(0), QUEUE), QUEUE);
        // Delivering to both still leaves one queue outstanding: each queue binds on its own.
        topology.routes = vec![route(vec![DestId::new(1), DestId::new(2)])];
        assert_eq!(reader_depth(&topology, SourceId::new(0), QUEUE), QUEUE);
        // A source with no routes has no flow to size for: its batch floor alone binds.
        assert_eq!(reader_depth(&topology, SourceId::new(5), QUEUE), 0);
    }

    /// A fact goes to the leader under its subject's name, as every sample does: its owner labels it by position,
    /// and the Issues page names a blocked source or a refusing destination by what the leader is told.
    #[test]
    fn a_fact_names_its_subject_as_the_author_did() {
        let fact = |label: &str, metric: &str| heartbeat::MetricSampleDto {
            metric: metric.to_string(),
            labels: vec![(label.to_string(), "0".to_string())],
            value: heartbeat::MetricValueDto::text("refusing"),
        };
        let deployed = child::RuntimeReport {
            state: child::RuntimeState {
                readers: vec![child::ReaderReport {
                    thread_id: "reader-0".to_string(),
                    partitions: vec![],
                    held: Some(fact("source", "smeltr_source_blocked_reason")),
                    connection_error: Some(fact("source", "smeltr_source_connection_error")),
                }],
                egress_ids: vec![DestId::new(0)],
                egress_refusals: vec![(
                    DestId::new(0),
                    vec![fact("destination", "smeltr_destination_last_refusal")],
                )],
                subjects: crate::metrics::Subjects {
                    sources: vec!["own-metrics".to_string()],
                    destinations: vec!["es-prod".to_string()],
                    ..Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let (req, _) = beat_from(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: None,
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            Some(&deployed),
            &Metrics::new(),
        );
        let named: Vec<(String, String)> = req
            .threads
            .iter()
            .flat_map(|t| &t.metrics)
            .filter(|m| matches!(m.value, heartbeat::MetricValueDto::Text(_)))
            .map(|m| (m.metric.clone(), m.labels[0].1.clone()))
            .collect();
        assert_eq!(
            named,
            [
                ("smeltr_source_blocked_reason".to_string(), "own-metrics".to_string()),
                ("smeltr_source_connection_error".to_string(), "own-metrics".to_string()),
                ("smeltr_destination_last_refusal".to_string(), "es-prod".to_string()),
            ],
            "a fact went to the leader under its position"
        );
    }

    /// A target that failed is tried again, but not at once. The retry is a time, not a flag: making the target
    /// eligible again without one turns a bounded backoff into a load-compile-spawn loop that never rests.
    #[test]
    fn a_failed_target_waits_for_its_backoff_before_it_is_offered_again() {
        let supervisor = supervisor_for(temp_dir("backoff"));
        supervisor.publish("c0ffee".to_string());

        let first = supervisor
            .next_target(None, None)
            .expect("a target nothing has attempted is offered at once");
        assert_eq!(first.commit, "c0ffee");

        // Attempted and failed: due later, and not before.
        let later = Instant::now() + Duration::from_secs(30);
        let waited = Instant::now();
        assert!(
            supervisor.next_target(Some(first.generation), Some(later)).is_none(),
            "a target was offered again before its backoff had run"
        );
        assert!(
            waited.elapsed() < Duration::from_secs(5),
            "waiting for the retry should not hold this thread from what else it owes"
        );

        // Due now.
        assert!(
            supervisor
                .next_target(Some(first.generation), Some(Instant::now()))
                .is_some(),
            "a target was not offered again once its backoff had run"
        );
    }

    /// A newer observation never waits on the last one's backoff: whatever refused that commit says nothing about
    /// a different one.
    #[test]
    fn a_newer_target_does_not_wait_on_an_older_one_s_backoff() {
        let supervisor = supervisor_for(temp_dir("bypass"));
        supervisor.publish("older".to_string());
        let first = supervisor.next_target(None, None).expect("the first target");

        supervisor.publish("newer".to_string());
        let offered = supervisor
            .next_target(Some(first.generation), Some(Instant::now() + Duration::from_secs(300)))
            .expect("a newly observed target is eligible whatever the last one is waiting out");
        assert_eq!(offered.commit, "newer");
    }

    /// The same head seen again is the same observation. A worker whose discovery answers every interval must not
    /// read that as a stream of new targets, or nothing would ever be a retry.
    #[test]
    fn seeing_the_same_head_again_is_not_a_new_observation() {
        let supervisor = supervisor_for(temp_dir("same-head"));
        supervisor.publish("c0ffee".to_string());
        let first = supervisor.next_target(None, None).expect("the first target");
        supervisor.publish("c0ffee".to_string());
        assert!(
            supervisor.next_target(Some(first.generation), None).is_none(),
            "the same commit was counted as something new to act on"
        );
    }

    /// Stopped for an outage stays stopped for the outage. This is the setting's whole purpose: a worker that
    /// restarted the moment after it stopped would consume through exactly the period it was told not to.
    #[test]
    fn a_leader_heard_from_since_cancels_a_queued_offline_stop() {
        let mut supervisor = supervisor_for(temp_dir("offline-canceled"));
        supervisor.config.stop_after_unreachable_secs = Some(3600);
        supervisor.offline_stop.store(true, Ordering::Relaxed);
        *supervisor.last_contact.lock() = Some(Instant::now());
        assert!(
            !supervisor.take_offline_stop(),
            "a stop queued for an outage that has ended still stopped the runtime"
        );
        assert!(
            !supervisor.offline_stop.load(Ordering::Relaxed),
            "a canceled stop was left queued"
        );

        supervisor.offline_stop.store(true, Ordering::Relaxed);
        *supervisor.last_contact.lock() = None;
        assert!(supervisor.take_offline_stop(), "a stop during an outage is a stop");
    }

    #[test]
    fn a_worker_out_of_contact_past_its_limit_stays_out() {
        let mut supervisor = supervisor_for(temp_dir("offline"));
        supervisor.config.stop_after_unreachable_secs = Some(0);
        assert!(
            supervisor.out_of_contact(),
            "a worker that has never heard from its leader is out of contact"
        );

        *supervisor.last_contact.lock() = Some(Instant::now());
        // Zero seconds: any elapsed time is past it, which is what makes this deterministic rather than a sleep.
        std::thread::sleep(Duration::from_millis(5));
        assert!(supervisor.out_of_contact(), "an outage past the limit is an outage");

        supervisor.config.stop_after_unreachable_secs = None;
        assert!(
            !supervisor.out_of_contact(),
            "a worker with no limit runs indefinitely without a leader"
        );
    }

    /// The credential `pw` at version 1, as the leader sends it, and a supervisor whose deployment names it.
    fn naming_pw(name: &str) -> (Supervisor, heartbeat::SecretDelivery) {
        let supervisor = supervisor_for(temp_dir(name));
        *supervisor.named.lock() = Named {
            secrets: vec![crate::io::secrets::NamedSecret {
                reference: crate::io::settings::SecretRef::LeaderStored {
                    name: "pw".to_string(),
                    version: 1,
                },
                owner: crate::io::secrets::Owner::Destination("d".to_string()),
                field: "auth",
            }],
            ..Default::default()
        };
        let delivery = heartbeat::SecretDelivery {
            name: "pw".to_string(),
            version: 1,
            value: "secret".to_string(),
            chain: None,
        };
        (supervisor, delivery)
    }

    /// A deployment that started without a credential it names restarts once when it arrives. One it does not name,
    /// such as the next commit's, restarts nothing.
    #[test]
    fn a_late_credential_restarts_the_deployment_that_names_it() {
        let (supervisor, pw) = naming_pw("late-credential");
        let restarts = |delivery: heartbeat::SecretDelivery| {
            supervisor.take_secrets(vec![delivery], Some("abc".to_string()), &[]);
            supervisor.restart_due.swap(false, Ordering::Relaxed)
        };
        let next = heartbeat::SecretDelivery {
            version: 2,
            ..pw.clone()
        };
        assert!(!restarts(next), "the next commit's credential");
        assert!(restarts(pw.clone()), "the one the deployment lacks");
        assert!(!restarts(pw), "the same one again");
    }

    /// A commit is deployed only once an answer that names it has brought its credentials, so it never starts without
    /// one the leader has and restarts for it.
    #[test]
    fn a_commit_waits_for_the_answer_that_brings_its_credentials() {
        let (supervisor, pw) = naming_pw("commit-waits");
        supervisor.supervising.lock().desired_commit = Some("abc".to_string());
        assert_eq!(
            supervisor.confirmed_commit(),
            None,
            "fetched before any answer named it"
        );

        let held = vec![("pw".to_string(), 1)];
        supervisor.take_secrets(vec![], Some("abc".to_string()), &held);
        assert_eq!(
            supervisor.confirmed_commit(),
            None,
            "the answer left out a credential this worker no longer holds"
        );
        supervisor.take_secrets(vec![pw], Some("abc".to_string()), &[]);
        assert_eq!(supervisor.confirmed_commit().as_deref(), Some("abc"));
        assert_eq!(supervisor.secrets.lock().versions(), held);
    }

    /// A commit this worker cannot read is refused at error at once, and leaves the worker as it was.
    #[test]
    fn a_commit_that_cannot_be_read_is_refused_at_error() {
        let mut supervisor = supervisor_for(temp_dir("refused-commit"));
        let dir = repo("refused-commit-repo");
        write(&dir, "groups/g/system.json", "not json");
        let target = Target {
            generation: 1,
            commit: commit(&dir, "a group that is not JSON"),
        };
        supervisor.repo_dir = dir;
        let mut s = Schedule::default();
        let said = crate::logs::said(|| {
            supervisor.attempt(Slot::Vacant(Vacant::at_startup()), &mut s, &target);
        });
        let refused = said.into_iter().find(|(_, _, name, _)| name == "commit_refused");
        assert_eq!(refused.map(|(level, ..)| level), Some(tracing::Level::ERROR));
        assert!(s.retry_at.is_some(), "it is tried again");
    }

    /// Discovery fetches only to learn something: not while the leader's answer names the commit already fetched,
    /// and always when the answer names another, names none, or never came.
    #[test]
    fn a_fetch_waits_on_a_cue_that_names_something_new() {
        let supervisor = supervisor_for(temp_dir("deployed-cue"));
        let cue = |c: Option<&str>| *supervisor.deployed_cue.lock() = c.map(str::to_string);
        assert!(supervisor.confirmed_commit().is_none(), "nothing fetched yet");
        supervisor.supervising.lock().desired_commit = Some("abc".to_string());
        cue(None);
        assert!(supervisor.confirmed_commit().is_none(), "no answer");
        cue(Some("def"));
        assert!(supervisor.confirmed_commit().is_none(), "the pointer moved");
        cue(Some("abc"));
        assert!(
            supervisor.confirmed_commit().is_some(),
            "the pointer is where the last fetch found it"
        );
    }

    /// The leader repeats a directive until a beat names it taken, so each id is acted on once however many
    /// answers carry it.
    #[test]
    fn a_restart_is_taken_once_per_request() {
        let supervisor = supervisor_for(temp_dir("restart-once"));
        let restart = |id: &str| heartbeat::Directive {
            id: id.to_string(),
            action: heartbeat::DirectiveAction::Restart,
        };
        supervisor.follow_directive(restart("a"));
        assert!(supervisor.restart_due.swap(false, Ordering::Relaxed));
        assert_eq!(supervisor.took.lock().as_deref(), Some("a"));
        supervisor.follow_directive(restart("a"));
        assert!(
            !supervisor.restart_due.load(Ordering::Relaxed),
            "a repeat is not a second restart"
        );
        supervisor.follow_directive(restart("b"));
        assert!(supervisor.restart_due.load(Ordering::Relaxed), "a new request is");
    }

    /// Exiting would end the leader this worker lives in.
    #[test]
    fn a_worker_inside_the_leader_never_offers_to_shut_down() {
        let mut supervisor = supervisor_for(temp_dir("in-leader"));
        assert!(supervisor.accepts().contains(&heartbeat::DirectiveAction::Shutdown));
        supervisor.config.in_leader = true;
        assert_eq!(supervisor.accepts(), vec![heartbeat::DirectiveAction::Restart]);
    }

    /// A capture leaves the heartbeat's thread and the deployer's thread the moment it is finished with, because
    /// uploading one is allowed to take far longer than either schedule may pause for. Both paths put it in the
    /// same place, and neither reaches the leader itself.
    #[test]
    fn a_finished_capture_leaves_the_schedules_that_produced_it() {
        let supervisor = supervisor_for(temp_dir("capture-outbox"));
        let report = |session: &str| crate::heartbeat::CaptureReport {
            session: session.to_string(),
            worker_id: "w1".to_string(),
            finished: Some(crate::heartbeat::CaptureEnd::Bytes),
            ..Default::default()
        };

        // What a runtime finished, arriving on its pipe.
        let inbox = child::RuntimeInbox::default();
        inbox.captured.lock().push(report("from-runtime"));
        supervisor.drain_captured(&inbox);
        assert!(
            inbox.captured.lock().is_empty(),
            "the runtime's inbox still holds a capture nothing is going to offer again"
        );

        // And what the supervisor served cold itself.
        supervisor.owe_captures(vec![report("from-supervisor")]);

        let waiting: Vec<String> = supervisor
            .outbox
            .lock()
            .waiting
            .iter()
            .map(|o| o.session.clone())
            .collect();
        assert_eq!(waiting, vec!["from-runtime", "from-supervisor"], "oldest first");
    }

    /// A session stays admitted until the leader has its report, not until this worker merely queues it for
    /// upload. Released as soon as it was handed to the outbox, a leader that repeats an unanswered invitation
    /// while the report is still waiting to go out found the session gone and admitted a second driver for what
    /// the outbox was already carrying.
    #[test]
    fn a_session_stays_admitted_until_its_report_is_actually_sent() {
        let supervisor = supervisor_for(temp_dir("capture-stays-admitted"));
        let invitation = crate::heartbeat::CaptureInvitation {
            raw: false,
            session: "s1".to_string(),
            group: "g".to_string(),
            destination: None,
            source: Some(crate::config_file::SourceDto {
                folder: None,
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
                    encoding: Default::default(),
                    props: Default::default(),
                }),
            }),
            filter: None,
            start: None,
            max_matches: 1,
            max_bytes: 1,
            // Already past, so the session is done the instant `finished()` first asks it whether it is open.
            deadline_secs: 0,
            secrets: vec![],
        };

        let admitted = supervisor.captures.admit(std::slice::from_ref(&invitation));
        assert_eq!(admitted.len(), 1, "the first invitation for a session was not admitted");

        // The heartbeat's own path: `finished()` sees the deadline has already passed and hands the report to
        // the outbox, with nothing from the leader yet acknowledging it.
        supervisor.hand_back_captures();
        assert_eq!(
            supervisor.outbox.lock().waiting.len(),
            1,
            "a finished session was not offered to the outbox"
        );

        // The leader has not answered, so the same invitation arrives again.
        let readmitted = supervisor.captures.admit(std::slice::from_ref(&invitation));
        assert!(
            readmitted.is_empty(),
            "a session already queued for upload was admitted again, opening a second driver for it"
        );
    }

    /// The leader offers an unanswered invitation on every beat, and the deployer may be minutes from draining the
    /// queue. One session is one queued invitation however many times it arrives.
    #[test]
    fn an_invitation_repeated_while_the_deployer_is_busy_is_queued_once() {
        let supervisor = supervisor_for(temp_dir("invitation-repeat"));

        for _ in 0..50 {
            supervisor.follow_captures(vec![invited("s1")]);
        }
        supervisor.follow_captures(vec![invited("s1"), invited("s2")]);

        let held = supervisor.invitations.lock();
        let sessions: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
        assert_eq!(sessions, vec!["s1", "s2"], "a repeated invitation was queued again");
    }

    /// While a runtime stops, the deployer takes nothing from the queue. A new capture that reads its source itself, or
    /// whose source is not deployed, is still served at once. One that taps the deployment waits for the next runtime.
    /// So does one listed before the stop, which the stopping runtime may be filling. So does a capture of a receiver, a
    /// metrics source or a logs source.
    #[test]
    fn a_capture_the_deployment_does_not_serve_is_served_while_the_runtime_stops() {
        let supervisor = supervisor_for(temp_dir("invitation-stopping"));
        supervisor.captures.set_deployed(&deployed(&["orders"]));
        let of = |source: &crate::config_file::SourceDto| {
            crate::heartbeat::Invited::Readable(Box::new(crate::heartbeat::CaptureInvitation {
                source: Some(source.clone()),
                ..capture_invitation(&source.id)
            }))
        };
        let undeployed = [
            kafka_source("kafka"),
            serde_json::from_str(r#"{"id":"receiver","type":"httpReceiver","port":8080}"#).unwrap(),
            serde_json::from_str(r#"{"id":"metrics","type":"metrics","bucketSeconds":5}"#).unwrap(),
            serde_json::from_str(r#"{"id":"logs","type":"logs"}"#).unwrap(),
        ];
        let reads_itself = |session: &str| {
            crate::heartbeat::Invited::Readable(Box::new(crate::heartbeat::CaptureInvitation {
                start: Some(crate::config_file::StartPositionDto::Earliest {}),
                ..capture_invitation(session)
            }))
        };
        supervisor.follow_captures(vec![reads_itself("before")]);

        supervisor.phase("stopping");
        for _ in 0..2 {
            let mut listed = vec![reads_itself("before"), invited("taps"), reads_itself("new")];
            listed.extend(undeployed.iter().map(of));
            supervisor.follow_captures(listed);
        }

        for new in ["new", "kafka"] {
            assert!(supervisor.captures.holds(new), "{new} waited for the stop");
        }
        for waiting in ["before", "taps", "receiver", "metrics", "logs"] {
            assert!(!supervisor.captures.holds(waiting), "{waiting} was served here");
        }
    }

    /// The leader lists every capture it still wants on every answer, and wants nothing more of a session it leaves
    /// out: one still filling here is let go, its progress reports go with it, and its invitation leaves the queue.
    /// A finished one stays until its report is sent.
    #[test]
    fn a_capture_the_leader_no_longer_lists_is_let_go_and_unqueued() {
        let supervisor = supervisor_for(temp_dir("capture-unlisted"));
        supervisor.captures.admit(&[
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 60,
                ..capture_invitation("s1")
            },
            // Already past its deadline, so it is finished the first time it is asked whether it is open.
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 0,
                ..capture_invitation("s3")
            },
        ]);
        let report = |session: &str, finished: Option<crate::heartbeat::CaptureEnd>| crate::heartbeat::CaptureReport {
            session: session.to_string(),
            worker_id: "w1".to_string(),
            finished,
            ..Default::default()
        };
        supervisor.owe_captures(vec![
            report("s1", None),
            report("s3", Some(crate::heartbeat::CaptureEnd::Deadline)),
            report("s2", None),
        ]);
        supervisor.follow_captures(vec![invited("s1"), invited("s2")]);
        {
            let mut held = supervisor.invitations.lock();
            let queued: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
            assert_eq!(queued, vec!["s1", "s2"]);
            // As the deployer's turn leaves it, so each answer below must set it on its own.
            held.changed = false;
        }

        supervisor.follow_captures(vec![invited("s2")]);

        assert!(
            !supervisor.captures.holds("s1"),
            "an unlisted session still filling was kept"
        );
        assert!(
            supervisor.captures.holds("s3"),
            "a finished session was let go before its report was sent"
        );
        {
            let mut held = supervisor.invitations.lock();
            let queued: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
            assert_eq!(queued, vec!["s2"], "an unlisted session's invitation stayed queued");
            assert_eq!(held.listed, HashSet::from(["s2".to_string()]));
            assert!(held.changed, "a runtime would not be told the list moved");
            held.changed = false;
        }
        let owed: Vec<String> = supervisor
            .outbox
            .lock()
            .waiting
            .iter()
            .map(|o| o.session.clone())
            .collect();
        assert_eq!(
            owed,
            vec!["s3", "s2"],
            "a progress report for an unlisted session was kept, or a final was dropped"
        );

        supervisor.follow_captures(vec![]);
        let held = supervisor.invitations.lock();
        assert!(held.queued.is_empty(), "an empty list left an invitation queued");
        assert!(held.listed.is_empty());
        assert!(held.changed, "a runtime would not be told the list emptied");
    }

    /// An invitation this build cannot read is answered once with a failed report, never queued, and not answered
    /// again once the leader has the answer.
    #[test]
    fn an_invitation_this_build_cannot_read_is_answered_as_failed() {
        let supervisor = supervisor_for(temp_dir("invitation-unreadable"));
        let unreadable = || crate::heartbeat::Invited::Unreadable {
            session: "s2".to_string(),
        };
        for _ in 0..3 {
            supervisor.follow_captures(vec![invited("s1"), unreadable()]);
        }
        let queued: Vec<String> = supervisor
            .invitations
            .lock()
            .queued
            .iter()
            .map(|i| i.session.clone())
            .collect();
        assert_eq!(queued, vec!["s1"]);
        let owed = supervisor.outbox.lock().waiting.clone();
        assert_eq!(
            owed.len(),
            1,
            "one report per session however often it is listed: {owed:?}"
        );
        assert_eq!(owed[0].session, "s2");
        assert!(
            matches!(&owed[0].finished, Some(crate::heartbeat::CaptureEnd::Failed(why)) if why.contains("cannot read"))
        );

        supervisor.outbox.lock().waiting.clear();
        supervisor.answered("s2");
        supervisor.follow_captures(vec![unreadable()]);
        assert!(
            supervisor.outbox.lock().waiting.is_empty(),
            "answered again after the leader had it"
        );
    }

    /// A capture is one more caller `send_within` leaves the same obligation to as `stop`: a control pipe the
    /// runtime is not reading from is a runtime this worker owes a kill, not one whose invitation is dropped with
    /// a warning while the deploy loop goes on believing it is still there.
    #[test]
    fn a_capture_the_control_pipe_will_not_take_reports_the_runtime_rather_than_only_warning() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let supervisor = supervisor_for(temp_dir("dead-pipe-capture"));
        *supervisor.invitations.lock() = Invitations {
            listed: ["s1".to_string()].into(),
            queued: vec![capture_invitation("s1")],
            ..Default::default()
        };

        let wedged = supervisor.route_invitations(Some(&mut handle));
        assert!(
            wedged,
            "a control pipe that will not take a frame was only logged, not reported as a runtime that is gone"
        );
    }

    /// The supervisor's metrics and logs go to the runtime once a heartbeat has recorded them, and stay owed until
    /// a frame carrying them is on the pipe. A pipe that will not take one is a runtime this worker owes a kill.
    /// With no runtime, no logs are kept for one.
    #[test]
    fn metrics_and_logs_are_mirrored_once_per_heartbeat_and_stay_owed_until_sent() {
        let _taps = crate::logs::TAPS_LOCK.lock();
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);
        let supervisor = supervisor_for(temp_dir("dead-pipe-mirror"));
        supervisor.registry.incr("smeltr_capture_records_total", &[], 3);

        assert!(
            !supervisor.mirror_to(Some(&mut handle)),
            "a mirror was sent before any heartbeat asked for one"
        );
        // Into every open queue, the supervisor's among them: no subscriber is installed here to carry a
        // `tracing` call there.
        let said = crate::logs::Event {
            timestamp: std::time::SystemTime::now(),
            level: crate::logs::Level::INFO,
            class: Some("logs".into()),
            r#type: "mirror_to_test".into(),
            service: None,
            message: String::new(),
            fields: Vec::new(),
            worker: None,
            thread: None,
            local_only: false,
            seq: 0,
        };
        crate::logs::mirror([said]);

        supervisor.mirror_due.store(true, Ordering::Relaxed);
        assert!(
            supervisor.mirror_to(Some(&mut handle)),
            "a control pipe that will not take the mirror was not reported"
        );
        let owed = supervisor.registry.peek_delta(crate::metrics::SUBSCRIBER_MIRROR);
        assert!(
            owed.iter().any(|s| s.key.name == "smeltr_capture_records_total"),
            "what the failed frame carried is no longer owed: {owed:?}"
        );
        let owed_logs = supervisor
            .logs_mirror
            .lock()
            .as_ref()
            .expect("a runtime is running, so the logs mirror is open")
            .drain(usize::MAX);
        assert!(
            owed_logs.iter().any(|e| e.r#type == "mirror_to_test"),
            "what the failed frame carried is no longer owed: {owed_logs:?}"
        );

        assert!(!supervisor.mirror_to(None));
        assert!(
            supervisor.logs_mirror.lock().is_none(),
            "logs are kept for a runtime that is not running"
        );
    }

    /// The rest of a batch behind a wedged frame is left queued rather than served the way a worker with nothing
    /// running serves one: this worker still reports its deployment's sources deployed until the deploy loop
    /// ends it, and serving one now would mark it covered by a source nothing is reading any more.
    #[test]
    fn invitations_behind_a_wedged_frame_are_left_for_the_next_round() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let supervisor = supervisor_for(temp_dir("dead-pipe-capture-batch"));
        supervisor.captures.set_deployed(&Arc::new(crate::metrics::Subjects {
            sources: vec!["orders".to_string()],
            ..Default::default()
        }));
        *supervisor.invitations.lock() = Invitations {
            listed: ["s1".to_string(), "s2".to_string()].into(),
            queued: vec![capture_invitation("s1"), capture_invitation("s2")],
            ..Default::default()
        };

        let wedged = supervisor.route_invitations(Some(&mut handle));
        assert!(wedged, "the first invitation's failed send was not reported");

        let queued: Vec<String> = supervisor
            .invitations
            .lock()
            .queued
            .iter()
            .map(|i| i.session.clone())
            .collect();
        assert_eq!(
            queued,
            vec!["s2"],
            "the invitation behind the wedged frame was not left for the round that ends the runtime"
        );
    }

    /// Returns the lines `file` holds once `done` accepts them, waiting up to [`RUNTIME_WRITES_WITHIN`] for a runtime to
    /// write them; past that it panics, naming the lines it holds.
    fn recorded_until(file: &Path, done: impl Fn(&[String]) -> bool) -> Vec<String> {
        let mut seen = Vec::new();
        crate::wait::wait_for(
            "the runtime to be sent what was expected",
            RUNTIME_WRITES_WITHIN,
            || {
                seen = std::fs::read_to_string(file)
                    .unwrap_or_default()
                    .lines()
                    .map(str::to_string)
                    .collect();
                done(&seen).then(|| seen.clone())
            },
        )
        .unwrap_or_else(|late| panic!("{late}: {seen:?}"))
    }

    /// A fake runtime that writes nothing for its first 5 seconds, as PowerShell had in nightly run 50633496329, still has
    /// its lines recorded.
    #[test]
    fn a_runtime_slow_to_write_is_waited_for() {
        const SLOW_START: Duration = Duration::from_millis(5_500);
        let file = temp_dir("runtime-slow").join("frames");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let writing = file.clone();
        std::thread::spawn(move || {
            std::thread::sleep(SLOW_START);
            std::fs::write(writing, "frame\n").unwrap();
        });
        assert_eq!(recorded_until(&file, |lines| !lines.is_empty()), vec!["frame"]);
    }

    /// A running runtime hears the leader's list ahead of any capture it covers, and hears an empty one too: that is
    /// the list that lets go of everything.
    #[test]
    fn the_runtime_is_told_which_captures_the_leader_still_lists() {
        let dir = temp_dir("runtime-listing");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-listing-supervisor"));

        supervisor.follow_captures(vec![invited("s1")]);
        assert!(!supervisor.route_invitations(Some(&mut handle)));
        let listing = r#"{"kind":"listed","sessions":["s1"]}"#;
        recorded_until(&file, |lines| {
            lines.iter().position(|l| l == listing).is_some_and(|at| {
                lines[at + 1..]
                    .iter()
                    .any(|l| l.contains(r#""kind":"capture""#) && l.contains(r#""session":"s1""#))
            })
        });

        supervisor.follow_captures(vec![]);
        assert!(!supervisor.route_invitations(Some(&mut handle)));
        recorded_until(&file, |lines| {
            lines.iter().any(|l| l == r#"{"kind":"listed","sessions":[]}"#)
        });
    }

    /// A listing is one more frame `send_within` leaves its caller owing the tree a kill for.
    #[test]
    fn a_listing_the_control_pipe_will_not_take_reports_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let supervisor = supervisor_for(temp_dir("dead-pipe-listing"));
        *supervisor.invitations.lock() = Invitations {
            changed: true,
            ..Default::default()
        };

        assert!(
            supervisor.route_invitations(Some(&mut handle)),
            "a control pipe that would not take a listing was not reported as a runtime that is gone"
        );
    }

    /// The deployer can take an invitation off the queue just before the answer that leaves its session out. By
    /// the time it routes, that answer has let the session go, and admitting it would start a fresh one the leader
    /// wants nothing of.
    #[test]
    fn an_invitation_taken_before_the_answer_that_let_it_go_is_not_served() {
        let supervisor = supervisor_for(temp_dir("capture-taken-then-unlisted"));
        // The deployer's copy of the queue, and the listing as the heartbeat left it after.
        *supervisor.invitations.lock() = Invitations {
            queued: vec![capture_invitation("s1")],
            ..Default::default()
        };

        assert!(!supervisor.route_invitations(None));
        assert!(
            !supervisor.captures.holds("s1"),
            "a session the leader let go of was admitted again"
        );
    }

    /// The leader lists a session until it has this worker's final report, so an answer can cross the
    /// acknowledgment and list it once more, and an invitation queued before the acknowledgment can be routed
    /// after it. Neither serves the session again: not here, and not in a runtime.
    #[test]
    fn a_session_the_leader_has_the_answer_to_is_served_nowhere_again() {
        let supervisor = supervisor_for(temp_dir("capture-answered"));
        supervisor.follow_captures(vec![invited("s1")]);
        supervisor.answered("s1");

        assert!(!supervisor.route_invitations(None));
        assert!(
            !supervisor.captures.holds("s1"),
            "an invitation queued before the acknowledgment was served after it"
        );

        supervisor.follow_captures(vec![invited("s1")]);
        assert!(
            supervisor.invitations.lock().queued.is_empty(),
            "an answer that crossed the acknowledgment queued the session again"
        );

        supervisor.follow_captures(vec![]);
        assert!(
            supervisor.invitations.lock().answered.is_empty(),
            "an answered session was remembered past the last answer that listed it"
        );
    }

    /// With a runtime running, a session the leader has this worker's answer to is not forwarded either: the
    /// runtime would admit it fresh.
    #[test]
    #[cfg(unix)]
    fn a_session_the_leader_has_the_answer_to_is_not_forwarded_to_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let supervisor = supervisor_for(temp_dir("capture-answered-runtime"));
        *supervisor.invitations.lock() = Invitations {
            listed: ["s1".to_string()].into(),
            queued: vec![capture_invitation("s1")],
            answered: ["s1".to_string()].into(),
            changed: false,
        };

        assert!(
            !supervisor.route_invitations(Some(&mut handle)),
            "a session the leader has the answer to was forwarded to the runtime"
        );
    }

    /// A leader that stops taking captures must not grow this worker without bound, and what it keeps when it has
    /// to choose is the newest.
    #[test]
    fn an_outbox_the_leader_is_not_draining_keeps_the_newest() {
        let supervisor = supervisor_for(temp_dir("capture-outbox-full"));
        for i in 0..CAPTURES_WAITING + 4 {
            supervisor.owe_captures(vec![crate::heartbeat::CaptureReport {
                session: format!("s{i}"),
                worker_id: "w1".to_string(),
                finished: Some(crate::heartbeat::CaptureEnd::Bytes),
                ..Default::default()
            }]);
        }
        let outbox = supervisor.outbox.lock();
        assert_eq!(
            outbox.waiting.len(),
            CAPTURES_WAITING,
            "the outbox grew past what it may hold"
        );
        assert_eq!(
            outbox.waiting[0].session, "s4",
            "it dropped the newest rather than the oldest"
        );
    }

    /// A window the leader did not answer goes again under its own number, unchanged -- its samples, logs, streams
    /// and progress -- while what arrives meanwhile waits for the window after; answered, the next window takes
    /// the next number and everything that waited.
    #[test]
    fn an_unanswered_window_goes_again_as_it_was() {
        let supervisor = supervisor_for(temp_dir("window-owed"));
        let unmatched = |rows| heartbeat::StreamReport {
            senders: Vec::new(),
            parsers: Vec::new(),
            unmatched: vec![heartbeat::UnmatchedStreams {
                source: "hec".to_string(),
                rows,
                keys: Vec::new(),
                keys_dropped: 0,
            }],
        };
        let said = |seqs: std::ops::Range<u64>| {
            seqs.map(|seq| heartbeat::LogDto {
                seq,
                timestamp_ms: 0,
                level: "INFO".to_string(),
                class: Some("logs".to_string()),
                r#type: "runtime".to_string(),
                service: None,
                site: String::new(),
                message: format!("log {seq}"),
                thread: None,
                boot_id: Some(7),
                fields: Vec::new(),
            })
            .collect::<Vec<_>>()
        };
        let report = |rows, cursor, logs| child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![crate::heartbeat::MetricSampleDto {
                    metric: "smeltr_rows_in_total".to_string(),
                    labels: vec![("thread".to_string(), "pool-0".to_string())],
                    value: crate::heartbeat::MetricValueDto::Counter(rows),
                }],
                logs,
                progress: vec![progress_of("a", 1, cursor)],
                streams: Some(unmatched(rows)),
            },
        };
        // The runtime's logs a beat carried, by number: its own process's carry no boot id.
        let runtime_logs = |req: &HeartbeatRequest| {
            req.logs
                .iter()
                .filter(|l| l.boot_id.is_some())
                .map(|l| l.seq)
                .collect::<Vec<_>>()
        };
        // More than a beat has room for, so the first window leaves some for the next.
        let first_said = heartbeat::LOGS_PER_HEARTBEAT as u64 + 2;
        // What a beat says that accumulates: the part the leader records once.
        let window = |req: &HeartbeatRequest| {
            serde_json::to_string(&(
                req.streams_window,
                &req.streams,
                &req.progress,
                &req.logs,
                req.threads.iter().map(|t| &t.metrics).collect::<Vec<_>>(),
            ))
            .unwrap()
        };
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(report(2, "a1", said(0..first_said)));
        supervisor.absorb(&inbox);
        let first = supervisor.next_beat(false);
        assert_eq!(first.streams_window, Some(1));
        assert_eq!(first.streams, Some(unmatched(2)));
        let carried = runtime_logs(&first);
        assert_eq!(
            carried,
            (0..carried.len() as u64).collect::<Vec<_>>(),
            "the runtime's logs did not fill the room its own left, oldest first"
        );
        assert_eq!(
            first.logs.len(),
            heartbeat::LOGS_PER_HEARTBEAT,
            "the window left room unused"
        );

        // Unanswered; the runtime says more before the next beat, and more again before the one after.
        *inbox.report.lock() = Some(report(3, "a2", said(first_said..first_said + 1)));
        supervisor.absorb(&inbox);
        assert_eq!(
            window(&supervisor.next_beat(false)),
            window(&first),
            "the owed window changed"
        );
        *inbox.report.lock() = Some(report(4, "a3", said(first_said + 1..first_said + 2)));
        supervisor.absorb(&inbox);
        supervisor.window_answered();

        let next = supervisor.next_beat(false);
        assert_eq!(next.streams_window, Some(2));
        assert_eq!(
            runtime_logs(&next),
            (carried.len() as u64..first_said + 2).collect::<Vec<_>>(),
            "what waited was lost"
        );
        assert_eq!(next.streams, Some(unmatched(7)), "what waited was lost");
        assert_eq!(
            next.progress,
            vec![progress_of("a", 1, "a2"), progress_of("a", 1, "a3")],
            "what waited was lost"
        );
        let pool = next.threads.iter().find(|t| t.thread_id == "pool-0").unwrap();
        assert!(
            matches!(pool.metrics[0].value, crate::heartbeat::MetricValueDto::Counter(7)),
            "what waited was lost: {:?}",
            pool.metrics
        );
    }

    /// A runtime that is gone takes its streams with it, both those still owed to the current window and those waiting
    /// for the next. A later beat names a different commit, and the leader judges streams by the commit the beat names,
    /// so the old runtime's streams would be judged against the wrong deployment.
    #[test]
    fn a_runtime_s_streams_go_with_it() {
        let supervisor = supervisor_for(temp_dir("streams-forgotten"));
        let unmatched = |rows| heartbeat::StreamReport {
            senders: Vec::new(),
            parsers: Vec::new(),
            unmatched: vec![heartbeat::UnmatchedStreams {
                source: "hec".to_string(),
                rows,
                keys: Vec::new(),
                keys_dropped: 0,
            }],
        };
        let said = |inbox: &child::RuntimeInbox, rows| {
            *inbox.report.lock() = Some(child::RuntimeReport {
                state: child::RuntimeState::default(),
                gathered: child::Gathered {
                    streams: Some(unmatched(rows)),
                    ..Default::default()
                },
            });
            supervisor.absorb(inbox);
        };
        let old = child::RuntimeInbox::default();
        said(&old, 2);
        assert_eq!(supervisor.next_beat(false).streams, Some(unmatched(2)));
        said(&old, 3);
        supervisor.forget_runtime();
        let owed = supervisor.next_beat(false);
        assert_eq!(
            (owed.streams_window, owed.streams),
            (Some(1), None),
            "the owed window kept them"
        );
        supervisor.window_answered();

        said(&child::RuntimeInbox::default(), 5);
        assert_eq!(
            supervisor.next_beat(false).streams,
            Some(unmatched(5)),
            "what the old runtime said waiting was carried on"
        );
    }

    /// The stopping beat is the last: it sends the window still owed, and with it the progress the drain
    /// committed since, which no later beat would carry.
    #[test]
    fn a_stopping_beat_carries_the_drain_s_progress_with_the_owed_window() {
        let supervisor = supervisor_for(temp_dir("window-stopping"));
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a1")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        let owed = supervisor.next_beat(false);

        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a2")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        let last = supervisor.next_beat(true);
        assert_eq!(
            last.streams_window, owed.streams_window,
            "the stopping beat is not the owed window"
        );
        assert_eq!(
            last.progress,
            vec![progress_of("a", 1, "a1"), progress_of("a", 1, "a2")],
            "the stopping beat held the drain's progress back"
        );
    }

    /// Past the budget, whole threads' counters go in turn from where the last window stopped, so every thread's
    /// comes; the first goes whatever it weighs, so no window is empty.
    #[test]
    fn counters_past_the_budget_go_by_whole_threads_in_turn() {
        let sample = |thread: &str| heartbeat::MetricSampleDto {
            metric: "smeltr_rows_in_total".to_string(),
            labels: vec![("thread".to_string(), thread.to_string())],
            value: heartbeat::MetricValueDto::Counter(1),
        };
        let samples = [sample("a"), sample("b"), sample("c")];
        let one = serde_json::to_vec(&samples[0]).unwrap().len();
        let held = |bytes: usize, after: &mut Option<String>| {
            threads_held(samples.iter(), bytes, after)
                .into_iter()
                .collect::<Vec<_>>()
        };

        let mut after = Some("b".to_string());
        assert!(held(3 * one, &mut after).is_empty());
        assert_eq!(after, None, "a window that took everything left a turn to resume");

        assert_eq!(held(2 * one, &mut after), ["c"]);
        assert_eq!(after.as_deref(), Some("b"));
        assert_eq!(held(2 * one, &mut after), ["b"], "the turn did not go round");
        assert_eq!(after.as_deref(), Some("a"));
        assert_eq!(
            held(1, &mut after),
            ["a", "c"],
            "a thread past the whole budget was never sent"
        );
        assert_eq!(after.as_deref(), Some("b"));
    }

    /// A beat the leader refuses for its size drops the window it carried -- sent again it would be refused again,
    /// and the worker would never report again -- but keeps its progress, which goes back ahead of what came
    /// since. The next beat is a new window.
    #[test]
    fn a_window_refused_for_size_is_dropped_but_its_progress_is_kept() {
        let supervisor = supervisor_for(temp_dir("window-too-large"));
        supervisor
            .registry
            .incr("smeltr_capture_records_total", &[("thread", "capture")], 2);
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a1")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        let refused = supervisor.next_beat(false);
        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a2")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        supervisor.drop_window(&refused);

        let next = supervisor.next_beat(false);
        assert_eq!(next.streams_window, Some(2), "the refused window was sent again");
        assert_eq!(
            next.progress,
            vec![progress_of("a", 1, "a1"), progress_of("a", 1, "a2")]
        );
        assert!(
            !next
                .threads
                .iter()
                .flat_map(|t| &t.metrics)
                .any(|m| m.metric == "smeltr_capture_records_total"
                    && !matches!(m.value, crate::heartbeat::MetricValueDto::Counter(0))),
            "the refused window's counts came back"
        );
    }

    /// A beat that lands between two of the runtime's own reports still describes its threads. Only its metrics
    /// and logs are a window a beat spends; taking the whole report, rather than just that window, reported an
    /// empty worker on every beat that did not race a fresh one from the runtime.
    #[test]
    fn a_beat_with_nothing_new_from_the_runtime_still_reports_its_threads() {
        let supervisor = supervisor_for(temp_dir("window-keeps-threads"));
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);

        // One beat, answered; then a second, with nothing new from the runtime since.
        supervisor.next_beat(false);
        supervisor.window_answered();
        let req = supervisor.next_beat(false);
        assert!(
            req.threads.iter().any(|t| t.thread_id == "pool-0"),
            "a beat that found nothing new reported an empty worker instead of the runtime's threads: {:?}",
            req.threads.iter().map(|t| &t.thread_id).collect::<Vec<_>>()
        );
    }

    /// What the runtime counted rides the heartbeat beside the thread it counted it on. The extend that carries it
    /// sits after the label resolution, and nothing else fails when a runtime's counters simply stop appearing.
    #[test]
    fn a_runtime_s_metrics_ride_the_heartbeat_under_their_thread() {
        let supervisor = supervisor_for(temp_dir("metrics-ride"));
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![crate::heartbeat::MetricSampleDto {
                    metric: "smeltr_rows_in_total".to_string(),
                    labels: vec![("thread".to_string(), "pool-0".to_string())],
                    value: crate::heartbeat::MetricValueDto::Counter(9),
                }],
                ..Default::default()
            },
        });
        supervisor.absorb(&inbox);

        let req = supervisor.next_beat(false);
        let pool = req
            .threads
            .iter()
            .find(|t| t.thread_id == "pool-0")
            .expect("the runtime's thread is reported");
        assert!(
            pool.metrics.iter().any(|m| m.metric == "smeltr_rows_in_total"),
            "the runtime's counter did not reach the request: {:?}",
            pool.metrics
        );
    }

    /// A scrape reads the whole worker: this process's series, and its runtime's summed over every report. Once the
    /// runtime goes, so does every series only it wrote.
    #[test]
    fn a_scrape_reads_the_runtime_s_totals_across_runtimes_and_its_gauges_until_it_goes() {
        let supervisor = supervisor_for(temp_dir("metrics-scrape"));
        supervisor
            .registry
            .incr("smeltr_capture_records_total", &[("thread", "capture")], 2);
        let report = |rows: u64, depth: f64| child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![
                    crate::heartbeat::MetricSampleDto {
                        metric: "smeltr_rows_in_total".to_string(),
                        labels: vec![("thread".to_string(), "pool-0".to_string())],
                        value: crate::heartbeat::MetricValueDto::Counter(rows),
                    },
                    crate::heartbeat::MetricSampleDto {
                        metric: "smeltr_queue_depth".to_string(),
                        labels: vec![("thread".to_string(), "pool-0".to_string())],
                        value: crate::heartbeat::MetricValueDto::Gauge(depth),
                    },
                ],
                ..Default::default()
            },
        };
        let inbox = child::RuntimeInbox::default();
        for (rows, depth) in [(9, 4.0), (5, 1.0)] {
            *inbox.report.lock() = Some(report(rows, depth));
            supervisor.absorb(&inbox);
        }
        let text = supervisor.scrape();
        assert!(
            text.contains("smeltr_capture_records_total{thread=\"capture\"} 2\n"),
            "{text}"
        );
        assert!(text.contains("smeltr_rows_in_total{thread=\"pool-0\"} 14\n"), "{text}");
        assert!(text.contains("smeltr_queue_depth{thread=\"pool-0\"} 1\n"), "{text}");

        supervisor.forget_runtime();
        let text = supervisor.scrape();
        assert!(!text.contains("smeltr_queue_depth"), "{text}");
        assert!(text.contains("smeltr_rows_in_total{thread=\"pool-0\"} 14\n"), "{text}");
        *inbox.report.lock() = Some(report(3, 2.0));
        supervisor.absorb(&inbox);
        assert!(
            supervisor
                .scrape()
                .contains("smeltr_rows_in_total{thread=\"pool-0\"} 17\n"),
            "the next runtime's counts add to the last one's"
        );
        assert!(
            text.contains("smeltr_capture_records_total{thread=\"capture\"} 2\n"),
            "{text}"
        );
    }

    /// A beat carries the oldest progress up to its cap, and the rest waits for the beats after. What a beat carried
    /// that the leader never answered goes again, so the leader takes it in order.
    #[test]
    fn a_beat_carries_progress_up_to_its_cap_and_keeps_what_the_leader_has_not_taken() {
        let supervisor = supervisor_for(temp_dir("progress-cap"));
        // Entries with 1,000-byte items, more than the cap holds.
        let wide = |entries: usize, cursor: &str| {
            let mut p = progress_of("a", entries, cursor);
            for e in &mut p.progress.added {
                e.item = format!("{:x>1000}", e.item);
            }
            p
        };
        let many = PROGRESS_BYTES_PER_HEARTBEAT / 1000;
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            state: child::RuntimeState {
                single_worker: vec![source_key("a"), source_key("b")],
                ..Default::default()
            },
            gathered: child::Gathered {
                progress: vec![wide(many, "a1"), wide(3, "a2")],
                ..Default::default()
            },
        });
        supervisor.absorb(&inbox);

        let sent = supervisor.next_beat(false);
        let carried = ledger_entries(&sent.progress);
        assert!(
            (PROGRESS_BYTES_PER_HEARTBEAT / 1100..many).contains(&carried),
            "a beat carried {carried} of {many} entries of about a KiB, past or far short of its cap"
        );
        let json = serde_json::to_vec(&sent.progress).unwrap().len();
        assert!(json <= PROGRESS_BYTES_PER_HEARTBEAT, "{json} bytes");
        assert_eq!(sent.single_worker, vec![source_key("a"), source_key("b")]);

        // More arrives from the runtime, and the beat is not answered: the next carries the same again.
        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a3")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        assert_eq!(supervisor.next_beat(false).progress, sent.progress);

        // Answered, the next carries only what is left.
        supervisor.window_answered();
        let rest = supervisor.next_beat(false).progress;
        assert_eq!(ledger_entries(&rest), many + 3 + 1 - carried);
        assert_eq!(rest.last().unwrap().progress.cursor.as_deref(), Some("a3"));
    }

    /// Progress outlives the runtime that read it: the leader has not had it, and nothing else will deliver it.
    #[test]
    fn forgetting_a_runtime_keeps_its_progress_and_forgets_its_sources() {
        let supervisor = supervisor_for(temp_dir("forget-progress"));
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            state: child::RuntimeState {
                single_worker: vec![source_key("a")],
                ..Default::default()
            },
            gathered: child::Gathered {
                progress: vec![progress_of("a", 2, "a1")],
                ..Default::default()
            },
        });
        supervisor.absorb(&inbox);
        supervisor.forget_runtime();
        let held = supervisor.runtime.lock().clone().unwrap();
        assert_eq!(held.gathered.progress, vec![progress_of("a", 2, "a1")]);
        assert!(
            held.state.single_worker.is_empty(),
            "a runtime that has gone still offered its sources"
        );
    }

    /// A source is granted when it is new to the runtime, and again once a grant the runtime applied did not take
    /// and its backoff has run. Where an assigned source resumes moves with every beat, and changes no assignment.
    #[test]
    fn a_grant_is_offered_again_once_the_runtime_applied_it_and_does_not_have_it() {
        let t0 = Instant::now();
        let mut assignments = Assignments {
            listed: vec![assignment_of("a", "c1")],
            ..Default::default()
        };
        let offers = |plan: Option<Vec<(assigned::Granted, Offer)>>| {
            plan.map(|p| (p.into_iter().map(|(g, o)| (g.assignment.key.source, o))).collect::<Vec<_>>())
        };
        assert_eq!(
            offers(assignments.plan(&[], 0, t0)),
            Some(vec![("a".to_string(), Offer::Grant)])
        );
        let frame = |offers: &[(&str, Offer)]| -> Vec<(assigned::Granted, Offer)> {
            offers
                .iter()
                .map(|(source, offer)| {
                    (
                        assigned::Granted {
                            assignment: assignment_of(source, "c1"),
                            ledger_file: None,
                        },
                        *offer,
                    )
                })
                .collect()
        };
        assignments.sent(1, &frame(&[("a", Offer::Grant)]), t0);

        assert_eq!(
            offers(assignments.plan(&[], 0, t0)),
            None,
            "a grant was judged before the runtime applied it"
        );
        let later = t0 + Duration::from_secs(1);
        assert_eq!(
            offers(assignments.plan(&[], 1, later)),
            None,
            "a failed grant was offered inside its backoff"
        );
        let due = t0 + assignment_retry(1) + Duration::from_millis(1);
        assert_eq!(
            offers(assignments.plan(&[], 1, due)),
            Some(vec![("a".to_string(), Offer::Grant)]),
            "a grant the runtime did not make was never offered again"
        );
        assignments.sent(2, &frame(&[("a", Offer::Grant)]), due);
        assert_eq!(assignments.told[&source_key("a")].tries, 2);
        assert!(assignment_retry(2) > assignment_retry(1), "the backoff does not grow");

        assert_eq!(offers(assignments.plan(&[source_key("a")], 2, due)), None);
        assignments.listed = vec![assignment_of("a", "c9")];
        assert_eq!(
            offers(assignments.plan(&[source_key("a")], 2, due)),
            None,
            "a moved cursor was taken for a new hold"
        );
        assignments.listed.push(assignment_of("b", "c1"));
        assert_eq!(
            offers(assignments.plan(&[source_key("a")], 2, due)),
            Some(vec![("a".to_string(), Offer::Keep), ("b".to_string(), Offer::Grant)])
        );
        assignments.listed.clear();
        assert_eq!(
            offers(assignments.plan(&[source_key("a")], 2, due)),
            Some(vec![]),
            "a revoke was missed"
        );
    }

    /// The runtime hears the holds when they change, an empty list included. A ledger is fetched off the deployer's
    /// turn, and one that could not be fetched leaves its source kept rather than granted. A fetch superseded by a
    /// newer answer hands nothing over.
    #[test]
    fn the_runtime_is_told_which_sources_are_assigned_to_it() {
        let dir = temp_dir("runtime-holds");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-holds-supervisor"));

        // This supervisor's leader is nowhere to fetch a ledger from.
        supervisor.follow_assignments(vec![assignment_of("a", "c1"), assignment_of("b", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 1);
        let first = &frames[0];
        assert!(first.contains(r#""seq":1"#), "{first}");
        assert!(
            first.contains(r#""source":"a""#) && first.contains(r#""source":"b""#),
            "{first}"
        );
        assert!(
            !first.contains(".ndjson"),
            "a ledger that was never fetched was handed over: {first}"
        );

        // A fetch the next answer supersedes hands nothing over.
        supervisor.follow_assignments(vec![assignment_of("c", "c1")]);
        assert!(!supervisor.route_assignments(Some(&mut handle)));
        assert!(
            supervisor.assignments.lock().fetching.is_some(),
            "no fetch began for a grant"
        );
        supervisor.follow_assignments(vec![assignment_of("d", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 2);
        assert!(frames[1].contains(r#""source":"d""#), "{}", frames[1]);
        assert!(
            !frames[1].contains(r#""source":"c""#),
            "a superseded fetch was handed over: {}",
            frames[1]
        );

        supervisor.follow_assignments(vec![]);
        let frames = routed_until(&supervisor, &mut handle, &file, 3);
        assert!(frames[2].ends_with(r#""assignments":[]}"#), "{}", frames[2]);
        std::thread::sleep(Duration::from_millis(200));
        assert!(!supervisor.route_assignments(Some(&mut handle)));
        assert!(supervisor.assignments.lock().told.is_empty());
        assert_eq!(
            routed_until(&supervisor, &mut handle, &file, 3).len(),
            3,
            "a frame was sent with nothing to say"
        );
    }

    #[test]
    fn the_runtime_is_told_the_log_levels_once_each_time_they_change_and_again_when_it_restarts() {
        let dir = temp_dir("runtime-log-levels");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-log-levels-supervisor"));
        let frames = |count: usize| {
            recorded_until(&file, |lines| {
                lines.iter().filter(|l| l.contains(r#""kind":"log_levels""#)).count() >= count
            })
            .into_iter()
            .filter(|l| l.contains(r#""kind":"log_levels""#))
            .collect::<Vec<_>>()
        };
        let kafka = heartbeat::LogLevels {
            default: None,
            overrides: vec![heartbeat::LevelOverride {
                service: Some("kafka".to_string()),
                level: "trace".to_string(),
                ..Default::default()
            }],
        };

        assert!(!supervisor.route_log_levels(Some(&mut handle)));
        assert_eq!(frames(1), [r#"{"kind":"log_levels","levels":{}}"#]);
        supervisor.follow_log_levels(kafka.clone());
        assert_eq!(
            crate::logs::levels::kept_at(Some("sources"), "lag_unmeasured", Some("kafka")),
            tracing::Level::TRACE
        );
        assert!(!supervisor.route_log_levels(Some(&mut handle)));
        assert!(!supervisor.route_log_levels(Some(&mut handle)));
        supervisor.follow_log_levels(kafka);
        assert!(!supervisor.route_log_levels(Some(&mut handle)));
        assert_eq!(
            frames(2)[1],
            r#"{"kind":"log_levels","levels":{"overrides":[{"service":"kafka","level":"trace"}]}}"#
        );
        supervisor.log_levels.restarted();
        assert!(!supervisor.route_log_levels(Some(&mut handle)));
        assert_eq!(frames(3).len(), 3, "a runtime that restarted is told again");
    }

    /// A setting that arrives while the one before it is being sent is sent too.
    #[test]
    fn a_setting_that_changes_while_it_is_sent_is_sent_again() {
        static SETTING: Relayed<u32> = Relayed(Mutex::new((1, None)));
        static SENT: Mutex<Vec<u32>> = Mutex::new(Vec::new());
        fn send(_: &mut child::RuntimeHandle, value: u32) -> std::io::Result<()> {
            SENT.lock().push(value);
            // The leader's next answer, heard before the send returns.
            SETTING.follow(&2);
            Ok(())
        }
        let mut handle = dead_pipe_runtime(&Arc::new(child::RuntimeInbox::default()));
        for _ in 0..3 {
            assert!(!SETTING.route(Some(&mut handle), send, "the setting"));
        }
        assert_eq!(*SENT.lock(), [1, 2]);
    }

    #[test]
    fn the_runtime_is_told_the_tables_assigned_to_it_once_each_time_they_change_and_again_when_it_restarts() {
        let dir = temp_dir("runtime-tables");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-tables-supervisor"));
        let frames = |count: usize| {
            recorded_until(&file, |lines| {
                lines.iter().filter(|l| l.contains(r#""kind":"tables""#)).count() >= count
            })
            .into_iter()
            .filter(|l| l.contains(r#""kind":"tables""#))
            .collect::<Vec<_>>()
        };
        let lake = vec![heartbeat::TableKey {
            destination: "lake".to_string(),
            place: "s3://b/t/".to_string(),
        }];

        assert!(!supervisor.route_tables(Some(&mut handle)));
        assert_eq!(frames(1), [r#"{"kind":"tables","tables":[]}"#]);
        supervisor.follow_tables(lake.clone());
        assert!(!supervisor.route_tables(Some(&mut handle)));
        assert!(!supervisor.route_tables(Some(&mut handle)));
        supervisor.follow_tables(lake);
        assert!(!supervisor.route_tables(Some(&mut handle)));
        assert_eq!(
            frames(2)[1],
            r#"{"kind":"tables","tables":[{"destination":"lake","place":"s3://b/t/"}]}"#
        );
        supervisor.tables.restarted();
        assert!(!supervisor.route_tables(Some(&mut handle)));
        assert_eq!(frames(3).len(), 3, "a runtime that restarted is told again");
    }

    /// The runtime hears when the progress waiting here passes its bound and when it has eased, once each, and a
    /// runtime that starts hears it again.
    #[test]
    fn the_runtime_is_told_when_the_progress_waiting_for_the_leader_is_backlogged() {
        let dir = temp_dir("runtime-backlog");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let supervisor = supervisor_for(temp_dir("runtime-backlog-supervisor"));
        let frames = |count: usize| {
            recorded_until(&file, |lines| {
                lines.iter().filter(|l| l.contains(r#""kind":"backlogged""#)).count() >= count
            })
            .into_iter()
            .filter(|l| l.contains(r#""kind":"backlogged""#))
            .collect::<Vec<_>>()
        };

        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert_eq!(frames(1), [r#"{"kind":"backlogged","full":false}"#]);
        assert!(!supervisor.route_backlog(Some(&mut handle)));

        *supervisor.runtime.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_weighing("a", assigned::BACKLOG_FULL)],
                ..Default::default()
            },
            ..Default::default()
        });
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert_eq!(frames(2)[1], r#"{"kind":"backlogged","full":true}"#);

        // Drained to between the marks: still full.
        supervisor.runtime.lock().as_mut().unwrap().gathered.progress =
            vec![progress_weighing("a", assigned::BACKLOG_EASED + 1)];
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        supervisor.runtime.lock().as_mut().unwrap().gathered.progress.clear();
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert_eq!(frames(3)[2], r#"{"kind":"backlogged","full":false}"#);

        supervisor.assignments.lock().restarted();
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert_eq!(frames(4).len(), 4, "a runtime that started was not told");

        // What the owed window took waits for the leader too.
        supervisor.owed.lock().window = Some(Window {
            progress: vec![progress_weighing("a", assigned::BACKLOG_FULL)],
            ..Default::default()
        });
        assert!(!supervisor.route_backlog(Some(&mut handle)));
        assert_eq!(
            frames(5)[4],
            r#"{"kind":"backlogged","full":true}"#,
            "the progress an unanswered window holds was not counted"
        );
    }

    /// Each source's ledger has a file of its own per epoch, named by nothing an author wrote.
    #[test]
    fn a_ledger_file_is_named_by_its_source_and_epoch_alone() {
        let a = ledger_file_name(&source_key("a"), 1);
        assert_eq!(a, ledger_file_name(&source_key("a"), 1));
        assert_ne!(a, ledger_file_name(&source_key("b"), 1));
        assert_ne!(a, ledger_file_name(&source_key("a"), 2));
        let odd = heartbeat::SourceKey {
            source: "../x".to_string(),
            place: "/etc/passwd".to_string(),
        };
        assert!(
            ledger_file_name(&odd, 1)
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
        );
    }

    /// A leader that answers a beat with an error status has not taken what it carried, so its progress stays
    /// owed, and goes before what came after it.
    #[test]
    fn progress_in_a_beat_the_leader_refuses_stays_pending() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = listener.local_addr().expect("an address").port();
        std::thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};
                let mut buf = vec![0u8; 1 << 16];
                let _ = stream.read(&mut buf);
                let _ = stream
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            }
        });
        let supervisor = supervisor_for(temp_dir("progress-503"));
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 2, "a1")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);

        let req = supervisor.next_beat(false);
        assert_eq!(req.progress, vec![progress_of("a", 2, "a1")]);
        let client = HeartbeatClient::new(format!("http://127.0.0.1:{port}"), "t", None, true).unwrap();
        assert!(client.send(&req).is_err(), "a 503 was taken for an answer");

        *inbox.report.lock() = Some(child::RuntimeReport {
            gathered: child::Gathered {
                progress: vec![progress_of("a", 1, "a2")],
                ..Default::default()
            },
            ..Default::default()
        });
        supervisor.absorb(&inbox);
        assert_eq!(
            supervisor.next_beat(false).progress,
            vec![progress_of("a", 2, "a1")],
            "progress the leader refused was not sent again"
        );
        supervisor.window_answered();
        assert_eq!(
            supervisor.next_beat(false).progress,
            vec![progress_of("a", 1, "a2")],
            "progress that came after it was not kept"
        );
    }

    /// A leader that refuses a beat for its size answers 413, and the worker must know that answer from any
    /// other failure: it is the one on which the window is dropped rather than sent again.
    #[test]
    fn a_413_from_the_leader_is_a_beat_too_large() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = listener.local_addr().expect("an address").port();
        std::thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};
                let mut buf = vec![0u8; 1 << 16];
                let _ = stream.read(&mut buf);
                let _ = stream
                    .write_all(b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                // What is left of the request. Hanging up on it would lose the answer with the connection.
                let _ = std::io::copy(&mut stream, &mut std::io::sink());
            }
        });
        let supervisor = supervisor_for(temp_dir("window-413"));
        let client = HeartbeatClient::new(format!("http://127.0.0.1:{port}"), "t", None, true).unwrap();
        let e = client
            .send(&supervisor.next_beat(false))
            .expect_err("a 413 was taken for an answer");
        assert!(e.too_large(), "a 413 was not a beat too large: {e}");
    }

    /// A leader hangs up on a beat past its limit while the rest is still being sent, and its 413 can be lost with the
    /// connection. The worker would then send the same window on every beat, so it refuses such a beat itself.
    #[test]
    fn a_beat_past_the_leaders_limit_is_too_large_and_never_sent() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port");
        let port = listener.local_addr().expect("an address").port();
        let mut beat = supervisor_for(temp_dir("window-past-the-limit")).next_beat(false);
        beat.smeltr_version = "x".repeat(heartbeat::HEARTBEAT_BODY_LIMIT);
        let client = HeartbeatClient::new(format!("http://127.0.0.1:{port}"), "t", None, true).unwrap();
        let e = client.send(&beat).expect_err("a beat past the limit was answered");
        assert!(e.too_large(), "a beat past the limit was not too large: {e}");
        listener.set_nonblocking(true).expect("a listener that does not wait");
        assert!(listener.accept().is_err(), "a beat past the limit was sent");
    }

    /// A worker that is running nothing says so -- no threads, no incarnation, no commit -- while still owing
    /// the leader whatever its last runtime counted and said before it went. The threads are gone; what they
    /// recorded is not, and nothing else will ever deliver it.
    #[test]
    fn forgetting_a_runtime_keeps_what_it_still_owes_and_claims_nothing_else() {
        let supervisor = supervisor_for(temp_dir("forget"));
        supervisor.supervising.lock().incarnation = Some(4);
        supervisor.supervising.lock().listens = vec![heartbeat::Listening {
            source: "in".to_string(),
            transport: crate::io::settings::Transport::Tcp,
            address: "[::]:8088".parse().unwrap(),
        }];
        *supervisor.commit.lock() = Some("c0ffee".to_string());
        let inbox = child::RuntimeInbox::default();
        *inbox.report.lock() = Some(child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![crate::heartbeat::MetricSampleDto {
                    metric: "smeltr_rows_in_total".to_string(),
                    labels: vec![],
                    value: crate::heartbeat::MetricValueDto::Counter(5),
                }],
                ..Default::default()
            },
        });
        supervisor.absorb(&inbox);

        supervisor.forget_runtime();

        assert_eq!(supervisor.commit.lock().clone(), None);
        assert_eq!(
            supervisor.supervising.lock().incarnation,
            None,
            "a dead runtime was still being named"
        );
        assert!(
            supervisor.supervising.lock().listens.is_empty(),
            "a dead runtime's receivers were still being named"
        );

        let runtime = supervisor.runtime.lock();
        let (req, _) = beat_from(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: None,
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            runtime.as_ref(),
            &supervisor.registry,
        );
        assert!(
            !req.threads.iter().any(|t| t.thread_id == "pool-0"),
            "a thread that has gone was still reported"
        );
        assert!(
            req.threads.iter().any(|t| t.thread_id == "w1-bootstrap"),
            "a worker running nothing still reports, or the leader hears nothing from it at all"
        );
        assert!(
            runtime.as_ref().is_some_and(|r| !r.gathered.metrics.is_empty()),
            "what the runtime counted was thrown away with the threads that counted it"
        );
    }

    /// Each part of a deployment sized to the worker's memory reports the most it may hold, named for what it is and,
    /// when it is one source's or destination's, for whose.
    #[test]
    fn a_fitted_deployment_reports_each_memory_part_by_what_it_is_and_whose() {
        let dir = repo("memory-parts");
        let port = free_loopback().port();
        let head = receiver_into_elasticsearch(&dir, port);
        let spec = child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: head,
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 1024 * 1024 * 1024,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
            incarnation: 1,
        };
        let mut runtime = child::Runtime::default();
        runtime.secrets.set_stored([("t".to_string(), 1, "T".to_string())]);
        let registry = runtime.registry.clone();
        let deployment = start_deployment(&spec, &runtime).unwrap();

        let parts = |samples: Vec<crate::metrics::MetricSample>| {
            let mut parts: Vec<Vec<(&'static str, String)>> = samples
                .into_iter()
                .filter(|s| s.key.name == "smeltr_memory_part_bytes")
                .map(|s| {
                    assert!(
                        matches!(s.value, crate::metrics::MetricValue::Gauge(g) if g > 0.0),
                        "{s:?}"
                    );
                    let mut labels = s.key.labels;
                    labels.sort();
                    labels
                })
                .collect();
            parts.sort();
            parts
        };
        let label = |pairs: &[(&'static str, &str)]| {
            let mut labels: Vec<(&'static str, String)> = pairs.iter().map(|(k, v)| (*k, v.to_string())).collect();
            labels.push(("thread", DEPLOY_LABEL.to_string()));
            labels.sort();
            labels
        };
        // By position, as every sample labels its subject until the heartbeat resolves it to the author's name.
        let (source, destination) = ("0", "0");
        let mut expected = vec![
            label(&[("part", "supervisor")]),
            label(&[("part", "runtime")]),
            label(&[("part", "captures")]),
            label(&[("part", "reserve"), ("source", source)]),
            label(&[("part", "lanes")]),
            label(&[("part", "reserve"), ("destination", destination)]),
            label(&[("part", "senders"), ("destination", destination)]),
            label(&[("part", "destination shared memory")]),
            label(&[("part", "source shared memory")]),
            label(&[("part", "columnar")]),
        ];
        expected.sort();
        assert_eq!(parts(registry.snapshot()), expected);

        // Recorded once, at deploy, and still on the heartbeat's read after the last one was sent.
        let sent = crate::heartbeat::peek_for_heartbeat(&registry);
        crate::heartbeat::commit_for_heartbeat(&registry, &sent);
        assert_eq!(parts(crate::heartbeat::peek_for_heartbeat(&registry)), expected);
        stop_deployment(deployment);
    }

    /// A target names each receiver it reads by its source, so the heartbeat can say which port is which.
    #[test]
    fn a_target_names_each_receiver_it_listens_for() {
        let dir = repo("listening");
        let head = receiver_into_elasticsearch(&dir, 18088);
        let mut supervisor = supervisor_for(temp_dir("listening-state"));
        supervisor.repo_dir = dir;
        supervisor.config.group_id = "west".to_string();
        supervisor
            .secrets
            .lock()
            .set_stored([("t".to_string(), 1, "T".to_string())]);

        let listening = supervisor.validate(&head).unwrap().listening;
        assert_eq!(listening.len(), 1, "{listening:?}");
        assert_eq!(listening[0].source, "in");
        assert_eq!(listening[0].transport, crate::io::settings::Transport::Tcp);
        assert_eq!(listening[0].address.port(), 18088);
    }

    /// A held batch ends the readers' drain at once: no batch polled after it can commit under this config, so
    /// waiting out the drain would only delay the deployment that clears it.
    #[test]
    fn a_held_batch_ends_the_drain() {
        let deployment = started_unanswered(
            "held-drain",
            r#"[{"id":"r","source":"m","pipeline":"p","deliver":[{"when":"false","to":["d"]}],
                 "exceptions":{"kinds":{"Unmatched":"block"}}}]"#,
        );
        assert!(
            deployment.readers.iter().any(|r| r.report.lock().held.is_some()),
            "no source was blocked"
        );

        let stopping = Instant::now();
        stop_deployment(deployment);
        let took = stopping.elapsed();
        assert!(
            took < Duration::from_secs(5),
            "the stop took {took:?}, waiting out the drain"
        );
    }

    /// A runtime handed a commit that does not load starts nothing and says why.
    #[test]
    fn a_commit_that_does_not_load_is_refused_rather_than_started() {
        let dir = repo("no-compile");
        let runtime = child::Runtime::default();

        // An empty bundle deploys: no sources, no destinations, and so no threads.
        let good = head_of(&dir);
        let spec = |commit: &str| child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: commit.to_string(),
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 4 << 30,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
            incarnation: 1,
        };
        let Ok(deployment) = start_deployment(&spec(&good), &runtime) else {
            panic!("an empty bundle runs")
        };
        stop_deployment(deployment);

        write(
            &dir,
            "groups/west/pipelines/p.json",
            r#"{"id":"p","steps":[{"type":"nonsense"}]}"#,
        );
        let bad = commit(&dir, "a pipeline that does not load");
        let Err(refused) = start_deployment(&spec(&bad), &runtime) else {
            panic!("a commit that does not load cannot start")
        };
        assert!(refused.contains("does not load"), "unexpected refusal: {refused}");
    }

    /// A panic while reading a commit is a refusal that says so, and the deployer goes on.
    #[test]
    fn a_commit_that_panics_the_reader_is_refused_and_named() {
        let refused = unpanicked::<()>(|| panic!("an index past the end"));
        assert_eq!(
            refused,
            Err("reading the commit panicked: an index past the end".to_string())
        );
        let owned = unpanicked::<()>(|| panic!("{} past the end", "an index"));
        assert_eq!(
            owned,
            Err("reading the commit panicked: an index past the end".to_string())
        );
    }

    /// Anything wrong with one source or destination keeps only it from opening, and the deployment still starts: a
    /// setting a save would refuse, a pipeline's error for the source feeding it, a certificate this worker lacks for
    /// the source serving it, and a credential it lacks for the destination signing in with it.
    #[test]
    fn what_is_wrong_with_a_source_or_a_destination_keeps_only_it_from_opening() {
        let dir = repo("one-part-broken");
        write(
            &dir,
            "groups/west/sources.json",
            r#"[{"id":"unset","type":"kafka","brokers":"","topics":["t"],"groupId":"g"},
                {"id":"broken","type":"metrics","bucketSeconds":1},
                {"id":"receiver","type":"socketReceiver","framing":"syslog","port":1514,"allowFrom":["10.0.0.0/8"],"certificate":"rx"},
                {"id":"works","type":"metrics","bucketSeconds":1}]"#,
        );
        write(
            &dir,
            "groups/west/destinations.json",
            r#"[{"id":"d","type":"http","url":"http://127.0.0.1:9",
                 "credentials":{"X-Key":{"secret":"pw","version":3}}}]"#,
        );
        write(
            &dir,
            "groups/west/pipelines/bad.json",
            r#"{"id":"bad","name":"Bad","steps":[{"id":"s","type":"code","body":"x = nope;"}]}"#,
        );
        write(
            &dir,
            "groups/west/pipelines/good.json",
            r#"{"id":"good","name":"Good","steps":[]}"#,
        );
        write(
            &dir,
            "groups/west/routes.json",
            r#"[{"id":"r1","source":"broken","pipeline":"bad","deliver":[{"to":["d"]}]},
                {"id":"r2","source":"works","pipeline":"good"},
                {"id":"r3","source":"receiver","pipeline":"good","deliver":[{"to":["d"]}]}]"#,
        );
        let head = commit(&dir, "a source, a pipeline and a destination that cannot run");
        let spec = child::StartSpec {
            state_dir: dir.clone(),
            repo_dir: dir.clone(),
            commit: head,
            group_id: "west".to_string(),
            thread_limit: 1,
            memory: 4 << 30,
            memory_weights: Default::default(),
            heartbeat_interval: Duration::from_secs(1),
            worker_id: "w1".to_string(),
            secrets: vec![],
            incarnation: 1,
        };
        let runtime = child::Runtime::default();
        let deployment = start_deployment(&spec, &runtime).unwrap_or_else(|e| panic!("{e}"));

        let errors = || -> Vec<Option<String>> {
            (deployment.readers.iter())
                .map(|r| {
                    let error = r.report.lock().connection_error.clone()?;
                    match error.value {
                        heartbeat::MetricValueDto::Text(why) => Some(why.to_string()),
                        _ => None,
                    }
                })
                .collect()
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        // No record reaches the destination, so only its opening can mark it down.
        let destination_down = || {
            (runtime.registry.snapshot().iter()).any(|s| {
                s.key.name == "smeltr_destination_healthy"
                    && matches!(s.value, crate::metrics::MetricValue::Gauge(v) if v == 0.0)
            })
        };
        while (errors().iter().flatten().count() < 3 || !destination_down()) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let (errors, destination_down) = (errors(), destination_down());
        stop_deployment(deployment);
        assert!(destination_down, "the destination lacks its credential");
        let [Some(unset), Some(broken), Some(receiver), None] = &errors[..] else {
            panic!("only the three that cannot open report an error: {errors:?}")
        };
        assert!(
            unset.contains("source \"unset\"") && unset.contains("brokers"),
            "{unset}"
        );
        assert!(
            broken.contains("pipeline Bad, step s") && broken.contains("nope"),
            "{broken}"
        );
        assert!(receiver.contains("certificate \"rx\""), "{receiver}");
    }

    /// The same failure on its next try reads the same, and a different status code does not.
    #[test]
    fn a_fetch_failure_is_the_same_failure_whatever_it_waited() {
        assert_eq!(
            super::without_timings("Failed to connect to leader port 8443 after 2 ms: Couldn't connect"),
            super::without_timings("Failed to connect to leader port 8443 after 3017 ms: Couldn't connect"),
        );
        assert_eq!(
            super::without_timings("Operation timed out after 30001 milliseconds with 0 out of 0 bytes received"),
            super::without_timings("Operation timed out after 30000 milliseconds with 12 out of 40 bytes received"),
        );
        assert_ne!(
            super::without_timings("the requested URL returned error: 409"),
            super::without_timings("the requested URL returned error: 403"),
        );
    }

    /// The supervisor's own captures are charged to the memory a runtime would otherwise be sized to, less the baseline
    /// the supervisor and a runtime each hold. With nothing above those two baselines a capture holds no row; a
    /// mebibyte more holds one.
    #[test]
    fn the_supervisors_captures_are_charged_to_the_workers_memory() {
        let row = || {
            vec![(
                vec![crate::heartbeat::CaptureColumn {
                    name: "n".to_string(),
                    ty: "i64".to_string(),
                }],
                crate::heartbeat::CapturedRow {
                    values: vec![serde_json::json!(1)],
                    ..Default::default()
                },
            )]
        };
        let held = |memory: usize| {
            let captures = own_captures(memory);
            captures.admit(&[crate::worker::capture::tests::at_destination("s1", "es", 10)]);
            let at = captures.at_destinations().remove(0);
            captures.offer_sent(&at, row());
            let report = captures.reports("w1").into_iter().next();
            report.map_or(0, |r| r.batches.iter().map(|b| b.rows.len()).sum::<usize>())
        };
        assert_eq!(
            held(2 * memory::BASELINE_BYTES),
            0,
            "no memory past the baselines holds no row"
        );
        assert_eq!(
            held(2 * memory::BASELINE_BYTES + (1 << 20)),
            1,
            "a MiB past them holds one"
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

        supervisor.follow_assignments(vec![assignment_of("a", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 1);
        assert!(
            frames[0].contains(".ndjson"),
            "a grant went without its ledger: {}",
            frames[0]
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // The same answer, heard again by a runtime that has just started.
        supervisor.assignments.lock().restarted();
        supervisor.follow_assignments(vec![assignment_of("a", "c1")]);
        let frames = routed_until(&supervisor, &mut handle, &file, 2);
        assert!(
            frames[1].contains(".ndjson"),
            "a regrant after a restart went without its ledger: {}",
            frames[1]
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "the regrant fetched no ledger");
    }

    /// A worker that cannot start the thread that fetches ledgers offers the source again on a later turn. The limit
    /// on memory that stops the thread is the whole process's, so this test needs a process of its own, as nextest
    /// gives it.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_ledger_fetch_that_cannot_start_is_tried_again() {
        /// Less than a thread's stack, and enough for what else runs here to allocate.
        const LEFT: u64 = 1 << 20;
        let limit_memory = |soft: Option<u64>| {
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: `limit` is a valid `rlimit` for the call to fill.
            assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut limit) }, 0);
            limit.rlim_cur = soft.unwrap_or(limit.rlim_max);
            // SAFETY: `limit` is a valid `rlimit`.
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &limit) }, 0);
        };
        let dir = temp_dir("ledger-fetch-not-started");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let mut handle = recording_runtime(&file, &Arc::new(child::RuntimeInbox::default()));
        let supervisor = supervisor_for(dir.join("supervisor"));
        supervisor.follow_assignments(vec![assignment_of("a", "c1")]);

        // Freed at once, for the allocator to hand out again while the limit lets it take no more.
        let set_aside = || drop(std::hint::black_box(vec![1u8; 4 << 20]));
        let (routed, turn) = std::sync::mpsc::channel();
        let (ready, is_ready) = std::sync::mpsc::channel();
        let (limited, go) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            set_aside();
            ready.send(()).unwrap();
            go.recv().unwrap();
            let wedged = supervisor.route_assignments(Some(&mut handle));
            routed.send((wedged, supervisor, handle)).ok();
        });
        is_ready.recv().unwrap();
        set_aside();
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let held = (status.lines().find_map(|l| l.strip_prefix("VmSize:")))
            .and_then(|l| l.trim().strip_suffix(" kB")?.parse::<u64>().ok())
            .expect("the memory this process has");
        limit_memory(Some(held * 1024 + LEFT));
        // A thread that ended leaves its stack for the next one, so those are taken first.
        while std::thread::Builder::new().spawn(std::thread::park).is_ok() {}
        limited.send(()).unwrap();
        let turn = turn.recv_timeout(RUNTIME_WRITES_WITHIN);
        limit_memory(None);

        let (wedged, supervisor, mut handle) = turn.expect("the turn deadlocked");
        assert!(!wedged);
        assert_eq!(
            supervisor.assignments.lock().fetching,
            None,
            "a fetch that never started is waited for"
        );
        routed_until(&supervisor, &mut handle, &file, 1);
    }

    /// Returns a supervisor that trusts no authority yet, with its git copy of the leader's roots at the path
    /// `git_roots` gives from the state directory.
    fn trusting_nothing_yet(name: &str, git_roots: impl FnOnce(&Path) -> PathBuf) -> Supervisor {
        install_crypto_provider();
        let dir = temp_dir(name);
        std::fs::create_dir_all(&dir).unwrap();
        let mut supervisor = supervisor_for(dir.clone());
        supervisor.git_roots = git_roots(&dir);
        supervisor
    }

    fn authority_pem() -> Vec<u8> {
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["leader.test".to_string()]).expect("a self-signed certificate");
        cert.pem().into_bytes()
    }

    /// A handed authority is kept, written for git and trusted, and handing it again changes nothing.
    #[test]
    fn a_handed_authority_is_kept_written_for_git_and_trusted() {
        let supervisor = trusting_nothing_yet("adopt", |dir| dir.join("roots.pem"));
        let pem = authority_pem();
        let kept = pinned_path(&supervisor.config.state_dir);
        assert!(supervisor.adopt_authority(pem.clone(), Some(&kept)));
        assert_eq!(std::fs::read(&kept).unwrap(), pem);
        assert!(supervisor.git_roots.exists());
        assert_eq!(supervisor.trusting.lock().as_deref(), Some(pem.as_slice()));
        assert!(supervisor.authority_expires_millis.lock().is_some());
        assert!(
            !supervisor.adopt_authority(pem, Some(&kept)),
            "the authority it already trusts was taken again"
        );
    }

    /// An authority no client can be built from is neither kept nor trusted, so a restart does not read it back.
    #[test]
    fn an_unusable_authority_is_not_kept() {
        let supervisor = trusting_nothing_yet("unusable", |dir| dir.join("roots.pem"));
        let kept = pinned_path(&supervisor.config.state_dir);
        assert!(!supervisor.adopt_authority(b"not a certificate".to_vec(), Some(&kept)));
        assert!(!kept.exists());
        assert!(supervisor.trusting.lock().is_none());
    }

    /// When git's copy cannot be written, the authority is not trusted and its expiry is not taken either, so the
    /// next beat tries again. The kept copy, written first, stays.
    #[test]
    fn an_authority_git_cannot_follow_is_not_trusted() {
        let supervisor = trusting_nothing_yet("git-unwritable", |dir| dir.join("missing").join("roots.pem"));
        let kept = pinned_path(&supervisor.config.state_dir);
        assert!(!supervisor.adopt_authority(authority_pem(), Some(&kept)));
        assert!(!supervisor.git_roots.exists(), "git's copy was written after all");
        assert!(kept.exists(), "the kept copy was not written before git's");
        assert!(supervisor.trusting.lock().is_none());
        assert!(supervisor.authority_expires_millis.lock().is_none());
    }

    fn supervisor_for(state_dir: PathBuf) -> Supervisor {
        Supervisor::new(
            WorkerConfig {
                leader_url: "http://127.0.0.1:1".to_string(),
                leader_ca_pem: None,
                leader_trust_public: true,
                leader_authority_dir: None,
                group_id: "g".to_string(),
                thread_limit: 1,
                memory: 4 << 30,
                memory_weights: Default::default(),
                state_dir,
                enrollment_code: None,
                stop_after_unreachable_secs: None,
                exit_after_blocked_secs: None,
                in_leader: false,
                metrics_endpoint: None,
            },
            "w1".to_string(),
            "t".to_string(),
            HeartbeatClient::new("http://127.0.0.1:1", "t", None, true).expect("a client that talks to nothing"),
            None,
            PathBuf::new(),
            Duration::from_millis(50),
        )
    }
}
