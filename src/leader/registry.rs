//! Live heartbeat state: what each worker thread last reported. Every read (`snapshot`, `workers_in`) and every
//! write serves the in-memory maps directly, so a lookup never waits on disk. `Registry::default` keeps nothing
//! beyond that, rebuilt from the next round of heartbeats like before. `Registry::open` additionally mirrors writes
//! into its own database (`series::RegistryStore`) and loads it back at construction, so a restart loses
//! at most the last minute of what heartbeats said -- the two durable shapes: `latest_state`, one row per (worker,
//! thread) replaced once a minute; and the series, `report.metrics` aggregated by subject into fixed buckets, rolled
//! up and expired (`series::Tier`).
//!
//! [`Registry`] also times the warning catalog (`leader::warnings`, design doc, Control plane): a fact read fresh
//! from a heartbeat has no memory of when it began, so [`FactKey`] and [`Registry::observe_facts`] are the leader's
//! only record of that. Not a warning table -- a key and a millisecond, forgotten the instant its fact is, and now
//! durable for the same reason `latest_state` is: a fact that began before a restart must keep its true start.
//!
//! An authority rotation waits on what the registry holds: [`rotation_workers`] says which workers have the incoming
//! root, [`cut_over_if_due`] signs under it once they all do or the deadline passes, and [`authority_to_hand`] is the
//! trust store a heartbeat hands a worker that holds a different one.

use crate::core::time::{millis, now_millis};
use crate::sync::{Mutex, MutexGuard};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::heartbeat::{MetricValueDto, ThreadHeartbeat, ThreadKind};

use super::deploy_checks::PipelineNames;
use super::series::{HeartbeatRows, LatestRow, RegistryStore, SeriesPoint};
use super::store::StoreError;
use super::warnings::Fact;
use super::{AppState, accounts, run_store, store, tls};

/// What a worker process says about itself on each heartbeat, apart from its threads' reports.
#[derive(Debug, Clone, Default)]
pub struct WorkerFacts {
    /// What the process was started with. Durable, so a worker that fell silent before a restart still answers
    /// what it would do about being unable to reach the leader.
    pub(crate) stop_after_unreachable_secs: Option<u64>,
    /// The commit whose bundle the process reported running.
    pub(crate) commit: Option<String>,
    /// The process's own build. Empty from a worker older than this field.
    pub(crate) smeltr_version: String,
    /// The release that build is. `None` on any other build, and from a worker older than this field.
    pub(crate) release: Option<String>,
    /// What the worker's supervisor said it was doing. Not persisted: it describes a moment rather than a state a
    /// restart should remember.
    pub(crate) supervising: Option<crate::heartbeat::Supervising>,
    /// What the process was spending against what it was allowed to run in. Not persisted, for the same reason
    /// `supervising` is not: a live reading a restarted leader cannot refresh is worse than none.
    pub(crate) resources: Option<crate::heartbeat::ResourceReport>,
    /// When the authority the worker verifies the leader against expires. Durable: the worker this warns about is
    /// one that can no longer reach the leader to say it again.
    pub(crate) authority_expires_millis: Option<i64>,
    /// When the worker said it was stopping, where that is the last thing it said. Durable for the same reason as
    /// the expiry: a worker that stopped says nothing more.
    pub(crate) stopped_at_ms: Option<i64>,
}

impl WorkerFacts {
    /// What `req` says about its worker, heard at `now_ms`.
    pub(crate) fn of(req: &crate::heartbeat::HeartbeatRequest, now_ms: i64) -> WorkerFacts {
        WorkerFacts {
            stop_after_unreachable_secs: req.stop_after_unreachable_secs,
            commit: req.commit.clone(),
            smeltr_version: req.smeltr_version.clone(),
            release: req.release.clone(),
            supervising: req.supervising.clone(),
            resources: req.resources,
            authority_expires_millis: req.authority_expires_millis,
            stopped_at_ms: req.stopping.then_some(now_ms),
        }
    }
}

/// One thread's last report, and when it arrived. The report is the worker's own `ThreadHeartbeat`: the leader adds
/// arrival time and nothing else, so a field added to the wire type reaches `/api/workers` without a hop to teach.
struct ThreadState {
    report: ThreadHeartbeat,
    /// What this thread's worker process said about itself, copied onto every thread it reports -- the same way
    /// `report.group_id` already is, a per-worker fact repeated because there is no row keyed by worker alone.
    worker: WorkerFacts,
    last_seen: Instant,
}

/// One thread as `GET /api/workers` serves it: the thread's own report, plus what is about the worker process behind
/// it rather than the thread -- which worker sent it, how long ago, what it was started with, and what it runs.
#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ThreadHealth {
    pub(crate) worker_id: String,
    /// The only liveness signal: the leader keeps no online flag.
    pub(crate) last_seen_millis_ago: u64,
    /// This worker's own `stop_after_unreachable_secs` (`smeltr.toml`, `[worker]`), as reported on its most recent
    /// heartbeat. `None` is a worker that reported no limit: it keeps running however long the leader is away.
    pub(crate) stop_after_unreachable_secs: Option<u64>,
    /// The commit whose bundle this worker reported running on its most recent heartbeat. `None` from a worker
    /// running nothing -- one that has not deployed yet, or whose deployment stopped -- and from one older than
    /// this field. What the fleet is on is the worker's own answer: a commit it fetched but refused never becomes
    /// a deployment, so the leader cannot read it off `main`.
    pub(crate) commit: Option<String>,
    /// This worker's own build, as reported on its most recent heartbeat. Empty from a worker older than this
    /// field.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) smeltr_version: String,
    /// The release that build is, as reported on its most recent heartbeat. `None` on any other build, and from a
    /// worker older than this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) release: Option<String>,
    /// What this worker's supervisor says it is doing. `None` from a worker older than this field, and from one
    /// that has not deployed since it started. A heartbeat says the supervisor is healthy; this is what says
    /// whether anything is running what it was told to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) supervising: Option<crate::heartbeat::Supervising>,
    /// What this worker process was spending against what it was allowed to run in, as reported on its most
    /// recent heartbeat. `None` from a worker older than this field, and from one whose first heartbeat has not
    /// yet produced a CPU rate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) resources: Option<crate::heartbeat::ResourceReport>,
    /// When the certificate authority this worker verifies the leader against expires, as it reported on its most
    /// recent heartbeat. `None` from a worker on plain HTTP, and from one older than this field.
    pub(crate) authority_expires_millis: Option<i64>,
    /// When this worker said it was stopping, where that is the last thing it said. Its silence since is a stop
    /// it announced rather than a failure. `None` for a worker that has said anything else since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stopped_at_millis: Option<i64>,
    #[serde(flatten)]
    pub(crate) report: ThreadHeartbeat,
}

/// Where a worker stands, as `GET /api/workers` serves it and `workerSilent` raises it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum WorkerStatus {
    Revoked,
    Online,
    Silent,
    /// Enrolled but never started, or heartbeating before the leader last restarted: the registry starts empty, so
    /// it cannot tell the two apart.
    NeverHeartbeated,
    /// Its last heartbeat said it was stopping, so its quiet since is what it announced.
    Stopped,
}

impl WorkerStatus {
    /// Revoked beats everything. Otherwise `thread` decides, which is any row of the worker's latest heartbeat. The
    /// worker is silent once that row is older than `silent_after`.
    pub(crate) fn of(revoked: bool, thread: Option<&ThreadHealth>, silent_after: Duration) -> WorkerStatus {
        match thread {
            _ if revoked => WorkerStatus::Revoked,
            None => WorkerStatus::NeverHeartbeated,
            Some(t) if t.stopped_at_millis.is_some() => WorkerStatus::Stopped,
            Some(t) if Duration::from_millis(t.last_seen_millis_ago) > silent_after => WorkerStatus::Silent,
            Some(_) => WorkerStatus::Online,
        }
    }
}

/// One instance of a fixed catalog entry (`leader::warnings::Warning`'s underlying condition): which entry, about
/// which subject. Not a warning itself -- carries no severity and no sentence, only enough to say "seen before, and
/// since when".
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FactKey {
    fact: Fact,
    subject: String,
}

impl FactKey {
    pub(crate) fn new(fact: impl Into<Fact>, subject: impl Into<String>) -> FactKey {
        FactKey {
            fact: fact.into(),
            subject: subject.into(),
        }
    }

    /// The issue this fact is, as its log line names it; `None` for a fact that is no issue.
    pub(crate) fn logged(&self) -> Option<super::warnings::LoggedIssue<'_>> {
        match self.fact {
            Fact::Issue(condition) => Some(super::warnings::logged_issue(condition, &self.subject)),
            Fact::SenderRowsBelow | Fact::TestFailing => None,
        }
    }

    /// Its stored name and subject, as the store keeps a fact.
    pub(crate) fn into_parts(self) -> (String, String) {
        (self.fact.name().to_string(), self.subject)
    }
}

/// What a worker last said of the authorities it would accept, and when.
struct Reported {
    held: Vec<String>,
    /// Whether the worker accepts authorities from this leader at all.
    takes: bool,
    at_ms: i64,
}

pub struct Registry {
    threads: Mutex<HashMap<(String, String), ThreadState>>,
    /// What each worker last said it would verify this leader by.
    ///
    /// Keyed by worker rather than by thread, unlike everything else here: a worker running nothing reports no
    /// thread at all, and that is exactly the worker a rotation must not sign away from. In memory only -- a
    /// leader restarted mid-rotation waits for the fleet to say it again, which is one heartbeat interval and is
    /// the more current answer in any case.
    authorities: Mutex<HashMap<String, Reported>>,
    /// When each currently-true catalog fact was first observed, in epoch milliseconds. See [`Registry::observe_facts`].
    fact_clock: Mutex<HashMap<FactKey, i64>>,
    /// The durable mirror refusing heartbeats, and refusing logs.
    mirror_failing: Mutex<crate::logs::Relog>,
    logs_failing: Mutex<crate::logs::Relog>,
    /// The durable mirror. `None` for `Registry::default` -- every read and write above stays in-memory-only, as
    /// it always has; `Registry::open` is what wires this in.
    store: Option<Arc<RegistryStore>>,
    /// When the next look for gone ephemeral workers is due, in epoch milliseconds (`leader::forget`).
    next_sweep_ms: std::sync::atomic::AtomicI64,
    /// When the next look for progress no deployed source reads is due, in epoch milliseconds
    /// (`leader::prune_source_progress`).
    next_prune_ms: std::sync::atomic::AtomicI64,
    /// When the housekeeping next looks at every issue, in epoch milliseconds (`leader::warnings::catalog`).
    next_issue_look_ms: std::sync::atomic::AtomicI64,
    /// The newest time the fact clock was observed at, in epoch milliseconds (`Registry::observe_facts`).
    observed_ms: std::sync::atomic::AtomicI64,
    /// When this registry began taking heartbeats: when this leader started.
    started: Instant,
    /// Who reads each single-worker source, settled on every beat.
    pub assignments: super::assignments::Assignments,
}

impl Default for Registry {
    fn default() -> Self {
        Registry {
            threads: Default::default(),
            authorities: Default::default(),
            fact_clock: Default::default(),
            mirror_failing: Default::default(),
            logs_failing: Default::default(),
            store: None,
            next_sweep_ms: Default::default(),
            next_prune_ms: Default::default(),
            next_issue_look_ms: Default::default(),
            observed_ms: Default::default(),
            started: Instant::now(),
            assignments: Default::default(),
        }
    }
}

impl Registry {
    /// Every thread's last report. A panic mid-update leaves part of one heartbeat applied, and that worker's next
    /// heartbeat replaces it.
    fn threads(&self) -> MutexGuard<'_, HashMap<(String, String), ThreadState>> {
        self.threads.lock()
    }

    /// The authority each worker last reported. A panic mid-update is repaired the same way: the worker's next
    /// report replaces it.
    fn authorities(&self) -> MutexGuard<'_, HashMap<String, Reported>> {
        self.authorities.lock()
    }

    /// Opens (or creates) the registry's own database at `path` and rebuilds in-memory state from what is durable
    /// there: every thread's last report, and every fact's true start time -- so a restart no longer resets either.
    /// `path` is the caller's to choose, the way `store::Store::open` already leaves `leader.db`'s
    /// path to its caller; a sibling of that file (`registry.db`) rather than a table inside it is the point (see
    /// `series` module docs).
    pub fn open(path: &std::path::Path) -> Result<Registry, StoreError> {
        let store = RegistryStore::open(path)?;
        let now_ms = now_millis();

        let mut threads = HashMap::new();
        let mut unreadable = (0usize, String::new());
        for row in store.load_latest_state()? {
            match serde_json::from_str::<ThreadHeartbeat>(&row.report_json) {
                Ok(report) => {
                    threads.insert(
                        (row.worker_id, row.thread_id),
                        ThreadState {
                            report,
                            worker: WorkerFacts {
                                stop_after_unreachable_secs: row.stop_after_unreachable_secs,
                                commit: row.commit,
                                smeltr_version: row.smeltr_version,
                                release: row.release,
                                supervising: row
                                    .supervising_json
                                    .as_deref()
                                    .and_then(|json| serde_json::from_str(json).ok()),
                                // Not durable: a restarted leader has nothing to reload here until the next beat.
                                resources: None,
                                authority_expires_millis: row.authority_expires_millis,
                                stopped_at_ms: row.stopped_at_ms,
                            },
                            last_seen: recovered_instant(row.last_seen_ms, now_ms),
                        },
                    );
                }
                Err(e) => {
                    if unreadable.0 == 0 {
                        unreadable.1 = format!("{}/{}: {e}", row.worker_id, row.thread_id);
                    }
                    unreadable.0 += 1;
                }
            }
        }
        if unreadable.0 > 0 {
            tracing::warn!(
                name: "latest_state_unreadable", target: "heartbeats",
                rows = unreadable.0,
                first = %unreadable.1,
                "saved worker status rows could not be read, so they are dropped"
            );
        }

        let mut fact_clock = HashMap::new();
        // A name this build does not know is a fact it does not raise, and nothing it reads asks for its start.
        for (entry, subject, started_ms) in store.load_fact_clock()? {
            if let Some(fact) = Fact::from_name(&entry) {
                fact_clock.insert(FactKey { fact, subject }, started_ms);
            }
        }

        Ok(Registry {
            threads: Mutex::new(threads),
            authorities: Mutex::new(HashMap::new()),
            fact_clock: Mutex::new(fact_clock),
            mirror_failing: Default::default(),
            logs_failing: Default::default(),
            store: Some(Arc::new(store)),
            next_sweep_ms: Default::default(),
            next_prune_ms: Default::default(),
            next_issue_look_ms: Default::default(),
            observed_ms: Default::default(),
            started: Instant::now(),
            assignments: Default::default(),
        })
    }

    /// How long this registry has been taking heartbeats. A silence that began before then began while this leader
    /// was not there to hear it.
    pub fn up_for(&self) -> Duration {
        self.started.elapsed()
    }

    /// This registry as if it had been taking heartbeats since `started`.
    #[cfg(test)]
    pub(crate) fn started_at(mut self, started: Instant) -> Self {
        self.started = started;
        self
    }

    /// A thread this database has queryable series for (`series::RegistryStore::points`), for whoever reads E2/E6
    /// next. `None` for an ephemeral `Registry::default`, the same as every other durability-dependent capability
    /// here.
    pub fn series(&self) -> Option<&RegistryStore> {
        self.store.as_deref()
    }

    /// One heartbeat: every thread it reported, durable and in memory. `reports` is the whole request's, because
    /// the durable mirror is written in one transaction -- a half-written heartbeat is a claim about a window that
    /// never held. `worker.stopped_at_ms` is set by a heartbeat saying the worker is stopping, and by no other.
    ///
    /// The leader keeps only what each worker's latest heartbeat reported. Of a stopping heartbeat, the worker's last
    /// word, it keeps only the reports about the worker itself: the threads have ended, so they own no partition and
    /// block no source. What those threads counted still reaches the series.
    ///
    /// `window` is what the beat gathered beside its samples, and which window of the worker's life both are: a
    /// window already recorded adds neither again (`RegistryStore::record_heartbeat`).
    ///
    /// An error is the durable mirror unwritten, window and all; the live view is updated either way.
    pub fn record_heartbeat(
        &self,
        worker_id: &str,
        reports: Vec<ThreadHeartbeat>,
        worker: WorkerFacts,
        window: super::series::Window,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        let stopping = worker.stopped_at_ms.is_some();
        let persisted = match &self.store {
            Some(store) => persist_heartbeat(
                store,
                &self.mirror_failing,
                worker_id,
                &reports,
                &worker,
                window,
                now_ms,
            ),
            None => Ok(()),
        };
        let mut threads = self.threads();
        let last_seen = Instant::now();
        threads.retain(|(w, _), _| w != worker_id);
        for report in reports
            .into_iter()
            .filter(|report| !stopping || about_the_worker(report))
        {
            threads.insert(
                (worker_id.to_string(), report.thread_id.clone()),
                ThreadState {
                    report,
                    worker: worker.clone(),
                    last_seen,
                },
            );
        }
        persisted
    }

    /// Drops everything held about `worker_id`, in memory and durably: the leader has forgotten it.
    pub(crate) fn forget_worker(&self, worker_id: &str) {
        if let Some(store) = &self.store
            && let Err(e) = store.forget_worker(worker_id)
        {
            tracing::warn!(
                name: "not_forgotten", target: "heartbeats",
                subject = %worker_id,
                error = %e,
                "a forgotten worker's rows could not be dropped from disk, so they come back at the next restart"
            );
        }
        self.threads().retain(|(worker, _), _| worker != worker_id);
        self.authorities().remove(worker_id);
    }

    /// Whether a look for gone ephemeral workers is due at `now_ms`, and if so, that the next is `every` later.
    /// Asked on every housekeeping tick; true for one caller per `every`.
    pub(crate) fn sweep_due(&self, now_ms: i64, every: Duration) -> bool {
        due(&self.next_sweep_ms, now_ms, every)
    }

    /// Whether a look for the progress of sources no bundle reads is due at `now_ms`, as [`Registry::sweep_due`].
    pub(crate) fn prune_due(&self, now_ms: i64, every: Duration) -> bool {
        due(&self.next_prune_ms, now_ms, every)
    }

    /// Whether the housekeeping's look at every issue is due at `now_ms`, as [`Registry::sweep_due`].
    pub(crate) fn issue_look_due(&self, now_ms: i64, every: Duration) -> bool {
        due(&self.next_issue_look_ms, now_ms, every)
    }

    /// Records which authorities a worker would accept, as it just reported them, and whether it takes one from
    /// this leader at all.
    pub(crate) fn record_authority(&self, worker_id: &str, fingerprints: Vec<String>, takes_authority: bool) {
        self.authorities().insert(
            worker_id.to_string(),
            Reported {
                held: fingerprints,
                takes: takes_authority,
                at_ms: now_millis(),
            },
        );
    }

    /// The workers that verify this leader by an authority their operator gave them, and so take none it hands
    /// out. A rotation reaches them through their operator or not at all.
    pub fn not_taking_authority(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .authorities()
            .iter()
            .filter(|(_, reported)| !reported.takes)
            .map(|(worker, _)| worker.clone())
            .collect();
        names.sort();
        names
    }

    /// The roots each of `expected` would use to verify this leader, one entry per worker, as reported at or after
    /// `since_ms`.
    ///
    /// The question a rotation asks: signing under a root any of these lists lacks strands that worker. A worker
    /// in `expected` that has said nothing holds nothing, which is never ready -- how long to wait for one that is
    /// quiet is the operator's deadline, and nothing here second-guesses it.
    ///
    /// Who to expect is the caller's, because the answer is the enrolled roster and this holds only what has been
    /// said out loud.
    ///
    /// A worker that takes no authority from this leader is left out: it can never hold what this leader hands
    /// out, so waiting on it is waiting for the deadline. [`Self::not_taking_authority`] names it to the operator
    /// instead, whose job the incoming root is.
    ///
    /// A rotation passes its start as `since_ms`. A report from before it can list a root the worker has since
    /// dropped, as when it has just switched away from one, so it counts as nothing held.
    pub(crate) fn authorities_held(&self, expected: &HashSet<String>, since_ms: i64) -> Vec<Vec<String>> {
        self.holders(expected, since_ms)
            .into_iter()
            .map(|(_, held)| held)
            .collect()
    }

    /// [`Self::authorities_held`], each list beside the worker it is for, in id order.
    pub(crate) fn holders(&self, expected: &HashSet<String>, since_ms: i64) -> Vec<(String, Vec<String>)> {
        let held = self.authorities();
        let mut holders: Vec<(String, Vec<String>)> = expected
            .iter()
            .filter_map(|worker| match held.get(worker) {
                Some(reported) if !reported.takes => None,
                Some(reported) if reported.at_ms >= since_ms => Some((worker.clone(), reported.held.clone())),
                _ => Some((worker.clone(), Vec::new())),
            })
            .collect();
        holders.sort();
        holders
    }

    /// Every worker this leader has heard from since it started, whether or not it reported a thread.
    ///
    /// Beside the enrolled roster rather than instead of it: a worker heartbeating is evidence the roster cannot
    /// contradict, and one enrolled but never heard from is exactly the worker a rotation must not sign away from.
    pub(crate) fn known_workers(&self) -> HashSet<String> {
        let mut known: HashSet<String> = self.authorities().keys().cloned().collect();
        known.extend(self.threads().keys().map(|(worker, _)| worker.clone()));
        known
    }

    /// Whether `worker_id` has heartbeated within `within` without saying it was stopping.
    pub(crate) fn heartbeating(&self, worker_id: &str, within: std::time::Duration) -> bool {
        self.threads().iter().any(|((worker, _), s)| {
            worker == worker_id && s.worker.stopped_at_ms.is_none() && s.last_seen.elapsed() <= within
        })
    }

    /// Every worker in `group` heard from within `within`.
    ///
    /// What a capture opened against that group expects to hear back from. A worker that has not heartbeated inside
    /// the window is not expected -- it may be gone -- and one that enrolls later is not either; the capture's
    /// deadline is what covers both.
    pub fn workers_in(&self, group: &str, within: std::time::Duration) -> HashSet<String> {
        self.threads()
            .iter()
            .filter(|((_, _), s)| s.report.group_id == group && s.last_seen.elapsed() <= within)
            .map(|((worker_id, _), _)| worker_id.clone())
            .collect()
    }

    /// Every thread the leader has heard from.
    pub fn snapshot(&self) -> Vec<ThreadHealth> {
        let map = self.threads();
        // One clock reading for every row, so the threads of one heartbeat report one age.
        let now = Instant::now();
        map.iter()
            .map(|((worker_id, _), s)| ThreadHealth {
                worker_id: worker_id.clone(),
                last_seen_millis_ago: now.duration_since(s.last_seen).as_millis() as u64,
                stop_after_unreachable_secs: s.worker.stop_after_unreachable_secs,
                commit: s.worker.commit.clone(),
                smeltr_version: s.worker.smeltr_version.clone(),
                release: s.worker.release.clone(),
                supervising: s.worker.supervising.clone(),
                resources: s.worker.resources,
                authority_expires_millis: s.worker.authority_expires_millis,
                stopped_at_millis: s.worker.stopped_at_ms,
                report: s.report.clone(),
            })
            .collect()
    }

    /// What one worker said about itself since the last beat the leader answered. Best-effort: the worker keeps
    /// them until this request succeeds, so a write that fails here costs a round trip rather than the events.
    pub(crate) fn record_logs(
        &self,
        worker_id: &str,
        boot_id: u64,
        group_id: Option<&str>,
        events: &[crate::heartbeat::LogDto],
    ) {
        let Some(store) = &self.store else { return };
        // Console-only for the duration: a store that will not take a batch says so, and that saying must not
        // join the queue it was failing to empty.
        crate::logs::while_delivering(|| {
            let mut failing = self.logs_failing.lock();
            match store.record_logs(worker_id, boot_id, group_id, events) {
                Err(e) => {
                    crate::retry_failed!(
                        failing.fail_due(e.to_string()),
                        name: "logs_not_persisted", target: "heartbeats",
                        "logs from a heartbeat could not be persisted, so that much of the fleet's record is \
                         missing",
                        subject = %worker_id,
                        events = events.len()
                    );
                }
                Ok(()) => {
                    crate::recovered!(failing.clear(), name: "logs_persisted_again", target: "heartbeats", "the fleet's logs are being persisted again");
                }
            }
        });
    }

    /// Every fact the clock holds for one catalog entry: what a caller that cannot yet say whether those facts still
    /// hold passes back to [`Registry::observe_facts`], so their start times are kept rather than forgotten.
    pub(crate) fn facts_of(&self, fact: impl Into<Fact>) -> Vec<FactKey> {
        let fact = fact.into();
        let clock = self.fact_clock.lock();
        clock.keys().filter(|k| k.fact == fact).cloned().collect()
    }

    /// When each of `keys` began, as [`Registry::observe_facts`] would answer at `now_ms` without changing the
    /// clock: the start it holds, or `now_ms` for a key it has not seen. What a caller reads while it is still
    /// working out the rest of what is active, before it observes the whole of it.
    pub(crate) fn starts_of(&self, keys: &HashSet<FactKey>, now_ms: i64) -> HashMap<FactKey, i64> {
        let clock = self.fact_clock.lock();
        keys.iter()
            .map(|k| (k.clone(), clock.get(k).copied().unwrap_or(now_ms)))
            .collect()
    }

    /// Reconcile the fact clock against `active`, everything a catalog entry currently reads as true. A key seen
    /// for the first time is stamped `now_ms`; one no longer present is forgotten -- so a fact that stops is a fact
    /// this clock has no memory of, same as the warning it times, which is never stored (design doc, Control plane).
    /// Returns every active key's start time, for `warnings::derive` to attach to the warning it becomes. The log
    /// names a pipeline as `pipelines` does.
    ///
    /// `warnings::catalog` calls this each time the warnings are read, and once every heartbeat interval from
    /// `housekeeping::run`. A start time is only as accurate as how often this runs, and nothing else ticks this
    /// clock.
    pub(crate) fn observe_facts(
        &self,
        active: &HashSet<FactKey>,
        pipelines: &PipelineNames,
        now_ms: i64,
    ) -> HashMap<FactKey, i64> {
        let mut clock = self.fact_clock.lock();
        // Catalogs run side by side; one that lost the race to the lock is older than the clock, and applying it
        // would clear and begin again whatever the newer one saw.
        if self.observed_ms.fetch_max(now_ms, std::sync::atomic::Ordering::Relaxed) > now_ms {
            return active
                .iter()
                .map(|k| (k.clone(), clock.get(k).copied().unwrap_or(now_ms)))
                .collect();
        }
        let removed: Vec<(FactKey, i64)> = clock
            .iter()
            .filter(|(k, _)| !active.contains(k))
            .map(|(k, start)| (k.clone(), *start))
            .collect();
        clock.retain(|k, _| active.contains(k));
        let mut inserted: Vec<FactKey> = Vec::new();
        for k in active {
            if !clock.contains_key(k) {
                clock.insert(k.clone(), now_ms);
                inserted.push(k.clone());
            }
        }
        // The one place every issue with a start time begins and ends, so the log has each one's history once
        // the Issues page no longer shows it. `issue` marks the line as an issue's own, which the catalog's
        // "worker logged warnings" entry leaves out (`warnings::recent_logs`): it would be the same issue twice.
        for it in inserted.iter().filter_map(FactKey::logged) {
            it.span(pipelines)
                .in_scope(|| tracing::warn!(name: "began", target: "status", "an issue began"));
        }
        for (it, start) in removed.iter().filter_map(|(k, start)| Some((k.logged()?, start))) {
            it.span(pipelines).in_scope(|| {
                tracing::info!(
                    name: "cleared", target: "status",
                    began_ms = *start,
                    held_secs = (now_ms - start).max(0) / 1000,
                    "an issue cleared"
                )
            });
        }
        if let Some(store) = &self.store {
            let removed: Vec<(String, String)> = removed.into_iter().map(|(k, _)| k.into_parts()).collect();
            let inserted: Vec<(String, String)> = inserted.into_iter().map(FactKey::into_parts).collect();
            if let Err(e) = store.sync_fact_clock(&removed, &inserted, now_ms) {
                tracing::warn!(
                    name: "fact_clock_not_persisted", target: "heartbeats",
                    error = %e,
                    "could not persist the fact clock, so first-seen times restart from this moment"
                );
            }
        }
        active.iter().map(|k| (k.clone(), clock[k])).collect()
    }
}

/// `last_seen_ms` (epoch milliseconds, from a durable row) as an `Instant`, backdated by how long ago that was.
/// `snapshot`/`workers_in` read `last_seen.elapsed()`, so this is what lets a reopened registry report the same
/// "how long ago" a live one would have -- a worker that was heartbeating before the restart reads as recently
/// seen, not as never seen. The row stands for every heartbeat in the [`super::series::WRITE_EVERY`] after it, so it is
/// read as the latest of those. Then a restart does not report as silent a worker that may have sent a heartbeat since
/// the row was written.
fn recovered_instant(last_seen_ms: i64, now_ms: i64) -> Instant {
    let ago_ms = (now_ms - last_seen_ms - millis(super::series::WRITE_EVERY)).max(0) as u64;
    Instant::now()
        .checked_sub(Duration::from_millis(ago_ms))
        .unwrap_or_else(Instant::now)
}

/// The labels that make a sample about a named object: the three kinds a map draws and a focus view charts. A sample
/// carrying none of them is about the worker, and its series is kept per worker.
const SUBJECT_LABELS: [&str; 3] = ["source", "destination", "pipeline"];

/// The Status page's flow metrics keep one series per authenticated worker so the dashboard can focus its
/// charts on a worker. Warning inputs deliberately remain logical group/subject series: partition ownership can
/// move between workers, and splitting those series would leave stale or duplicate warnings behind.
const WORKER_SCOPED_METRICS: [&str; 8] = [
    "smeltr_rows_polled_total",
    "smeltr_bytes_polled_total",
    "smeltr_route_matched_total",
    "smeltr_route_matched_bytes_total",
    "smeltr_rows_sent_total",
    "smeltr_bytes_sent_total",
    "smeltr_rows_delivered_total",
    "smeltr_bytes_delivered_total",
];

/// The series' aggregation key for one sample: `group` (the reporting worker's) plus every label but `thread`,
/// sorted, as canonical JSON.
///
/// `group` is part of the key, not just a label alongside it: a source or destination id is unique only within its
/// group plus `shared/` (same as a fact's own key, `warnings::scoped_subject`), so without it two groups running a
/// source of the same id would aggregate into one series -- their samples interleaving into a trend that belongs to
/// neither.
fn subject_key(group: &str, labels: &[(String, String)]) -> Option<String> {
    let mut kept: Vec<(&str, &str)> = labels
        .iter()
        .filter(|(k, _)| k != "thread")
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    kept.push(("group", group));
    kept.sort();
    serde_json::to_string(&kept).ok()
}

/// Whether `report` is about the worker process rather than one of its threads: the report a worker sends with
/// nothing deployed, or its deploy-time gauges.
fn about_the_worker(report: &ThreadHeartbeat) -> bool {
    report.kind == Some(ThreadKind::Worker)
}

/// Hands a heartbeat to the durable registry, in one transaction: every thread's `latest_state` row where it is due,
/// and every subject-scoped sample, kept in memory until the next write (`series`, What one heartbeat costs).
/// Best-effort -- a heartbeat must not fail because its durable mirror did, so a write that errors is reported and
/// dropped rather than propagated. A stopping heartbeat's rows are only those about the worker itself, as
/// [`Registry::record_heartbeat`] keeps them; its samples are all of them.
///
/// The encoding and the subject keys are assembled here because the wire types are this module's; `series` owns
/// the transaction and stores both opaquely.
fn persist_heartbeat(
    store: &RegistryStore,
    failing: &Mutex<crate::logs::Relog>,
    worker_id: &str,
    reports: &[ThreadHeartbeat],
    worker: &WorkerFacts,
    window: super::series::Window,
    now_ms: i64,
) -> Result<(), StoreError> {
    let threads: Vec<LatestRow<'_>> = reports
        .iter()
        .filter(|report| worker.stopped_at_ms.is_none() || about_the_worker(report))
        .filter_map(|report| match serde_json::to_string(report) {
            Ok(report_json) => Some(LatestRow {
                thread_id: &report.thread_id,
                report_json,
            }),
            // Its samples still ride along: a report that will not encode is one thread's state missing after a
            // restart, not a reason to lose the window's counts.
            Err(e) => {
                tracing::warn!(
                    name: "not_encoded", target: "heartbeats",
                    subject = %worker_id,
                    thread_id = %report.thread_id,
                    error = %e,
                    "could not encode a thread's report for storage, so it is missing after a restart"
                );
                None
            }
        })
        .collect();

    let points = series_points(worker_id, reports);

    let recorded = store.record_heartbeat(HeartbeatRows {
        worker_id,
        threads: &threads,
        points: &points,
        window,
        stop_after_unreachable_secs: worker.stop_after_unreachable_secs,
        commit: worker.commit.as_deref(),
        smeltr_version: &worker.smeltr_version,
        release: worker.release.as_deref(),
        supervising_json: worker.supervising.as_ref().and_then(|s| serde_json::to_string(s).ok()),
        authority_expires_millis: worker.authority_expires_millis,
        stopped_at_ms: worker.stopped_at_ms,
        now_ms,
    });
    let mut failing = failing.lock();
    match &recorded {
        Err(e) => {
            // One transaction, so this is the whole heartbeat's mirror rather than a count of the rows that failed.
            // An example row rides along: a store that refuses the same point every beat is diagnosable only by what
            // it refused, and the counts alone cannot name it.
            crate::retry_failed!(
                failing.fail_due(e.to_string()),
                name: "not_persisted", target: "heartbeats",
                "a heartbeat's durable mirror could not be written, so the worker is refused and sends its window \
                 again. `metric` and `subject_key` are the first point it carried, as an example of the shape",
                subject = %worker_id,
                threads = threads.len(),
                points = points.len(),
                metric = points.first().map(|p| p.metric).unwrap_or_default(),
                subject_key = points.first().map(|p| p.subject_key.as_str()).unwrap_or_default()
            );
        }
        Ok(()) => {
            crate::recovered!(failing.clear(), name: "persisted_again", target: "heartbeats", "heartbeats are being mirrored to disk again");
        }
    }

    store.maybe_maintain(now_ms);
    recorded
}

/// Each sample `reports` carries that is a series point: all but a fact carried as text and a kind from a newer build.
fn series_points<'a>(worker_id: &str, reports: &'a [ThreadHeartbeat]) -> Vec<SeriesPoint<'a>> {
    reports
        .iter()
        .flat_map(|report| report.metrics.iter().map(move |s| (report, s)))
        .filter_map(|(report, sample)| {
            let (value, counter) = match &sample.value {
                MetricValueDto::Counter(v) => (*v as f64, true),
                MetricValueDto::FloatCounter(v) => (*v, true),
                MetricValueDto::Gauge(v) => (*v, false),
                MetricValueDto::Text(_) | MetricValueDto::Unknown(_) => return None,
            };
            let mut labels = sample.labels.clone();
            // Identity comes from authentication, never from a label supplied in the heartbeat. Flow metrics and those
            // about the worker itself need it; warning metrics must continue across worker handoffs as one logical
            // subject series.
            labels.retain(|(key, _)| key != "worker");
            let about_the_worker = !labels.iter().any(|(k, _)| SUBJECT_LABELS.contains(&k.as_str()));
            if about_the_worker || WORKER_SCOPED_METRICS.contains(&sample.metric.as_str()) {
                labels.push(("worker".to_string(), worker_id.to_string()));
            }
            Some(SeriesPoint {
                metric: &sample.metric,
                subject_key: subject_key(&report.group_id, &labels)?,
                counter,
                value,
            })
        })
        .collect()
}

/// Whether `next_ms` has come at `now_ms`, or the clock was set back, and if so, moves it `every` later. True for one
/// caller per `every`.
pub(super) fn due(next_ms: &std::sync::atomic::AtomicI64, now_ms: i64, every: Duration) -> bool {
    use std::sync::atomic::Ordering;
    let due = next_ms.load(Ordering::Relaxed);
    // Further ahead than `every` only once the clock was set back, which must not put the work off until it catches up.
    !(due - millis(every)..due).contains(&now_ms)
        && next_ms
            .compare_exchange(due, now_ms + millis(every), Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
}

static ROTATION_UNREADABLE: Mutex<crate::logs::Relog> = Mutex::new(crate::logs::Relog::new());

/// The trust store to hand this worker, when what it reports holding is not what this leader publishes.
///
/// Whole, not the roots it lacks: a worker takes this as everything it will verify by. Sending only what is
/// missing would drop the root it is verifying this very connection with -- and a root leaves a worker's trust
/// store only by being absent from a set handed whole, which is what carries a retirement out to the fleet.
///
/// Answered off the published bundle rather than off an open rotation, because a retirement outlives the
/// rotation that ordered it: the intent is gone by the time the shortened bundle needs to reach anybody.
///
/// `takes_authority` is false for a worker started with `SMELTR_LEADER_CA`. Its trust is its operator's, it
/// reports what they gave it and refuses what this leader offers, so it would differ here on every beat forever.
///
/// The bundle is the authority of whatever set is in force, an operator's uploaded one included: a switch from
/// one source to another is a rotation like any other, and the worker that follows it is the one handed the
/// incoming root here.
pub(crate) fn authority_to_hand(data_dir: &std::path::Path, held: &[String], takes_authority: bool) -> Option<String> {
    if !takes_authority {
        return None;
    }
    let dir = tls::dir_of(data_dir);
    let materials = tls::current_if_agreed(&dir).ok()?;
    let published: std::collections::HashSet<String> = tls::describe_each(&materials.ca_pem, tls::CA_CERT)
        .ok()?
        .into_iter()
        .map(|root| root.fingerprint)
        .collect();
    if published == held.iter().cloned().collect() {
        return None;
    }
    String::from_utf8(materials.ca_pem).ok()
}

/// Every worker an open rotation waits for, or `None` where the roster could not be read.
async fn expected_workers(state: &AppState) -> Result<std::collections::HashSet<String>, String> {
    // Every worker enrolled, which is the roster rather than whoever has spoken: one that enrolled and has never
    // reported a thread, or has not beaten since this leader started, is exactly the worker a rotation must not
    // sign away from. Read here rather than kept, because an enrollment or a revocation during a rotation counts.
    //
    // A revoked worker is refused at the gate and can never report anything, so waiting on one is waiting on
    // nobody.
    // A roster this leader could not read is not a fleet with nobody in it. Taken as one, every remaining entry
    // reads as ready and the rotation signs away from every worker enrolled. So readiness goes unanswered -- but
    // only readiness: a store that stays unreadable would otherwise hold the rotation open past the deadline an
    // operator set for the case where waiting is not working, while the outgoing authority runs down.
    let credentials = match run_store(state.store.clone(), |s| s.list_worker_credentials()).await {
        Ok(credentials) => Ok(credentials),
        Err(e) => {
            tracing::warn!(
                name: "rotation_roster_unreadable", target: "enrollment",
                error = %e,
                "could not read which workers are enrolled, so this leader cannot tell whether its fleet holds the \
                 authority it is rotating to. The deadline still decides"
            );
            Err(format!("could not read which workers are enrolled: {e}"))
        }
    };
    credentials.map(|credentials| {
        let gone: std::collections::HashSet<&str> = credentials
            .iter()
            .filter(|c| c.revoked)
            .map(|c| c.worker_id.as_str())
            .collect();
        let mut expected: std::collections::HashSet<String> = credentials
            .iter()
            .filter(|c| !c.revoked)
            .map(|c| c.worker_id.clone())
            .collect();
        // Beside the roster: a worker heartbeating is evidence no roster read can contradict.
        expected.extend(
            state
                .registry
                .known_workers()
                .into_iter()
                .filter(|worker| !gone.contains(worker.as_str())),
        );
        expected
    })
}

/// Each worker an open rotation waits for, by id, and whether it has said it holds `incoming` since `since_ms`, as
/// [`Registry::authorities_held`]. An error where the roster could not be read, which is not a fleet with nobody in it.
pub async fn rotation_workers(state: &AppState, incoming: &str, since_ms: i64) -> Result<Vec<(String, bool)>, String> {
    let expected = expected_workers(state).await?;
    Ok(state
        .registry
        .holders(&expected, since_ms)
        .into_iter()
        .map(|(worker, held)| (worker, held.iter().any(|root| root == incoming)))
        .collect())
}

/// Signs under the incoming root once the fleet holds it, or once the operator's deadline says to stop waiting.
///
/// Called wherever the leader has a reason to look: the heartbeat that carries the evidence, and the page an
/// operator watches it on -- a leader with no workers left has no beats and would otherwise wait out a deadline
/// nobody is coming to satisfy.
pub async fn cut_over_if_due(state: &AppState, now_ms: i64) {
    let dir = tls::dir_of(&state.data_dir);
    // Asked first, and cheaply: no rotation is the ordinary state, and everything below -- a roster read included
    // -- is worth doing only while one is open.
    let rotation = match tls::rotation(&dir) {
        Ok(Some(rotation)) => rotation,
        Ok(None) => return,
        Err(e) => {
            crate::retry_failed!(ROTATION_UNREADABLE.lock().fail_due(e), name: "rotation_unreadable", target: "enrollment", "the fleet's certificate authority rotation could not be read, so it does not cut over");
            return;
        }
    };
    let holders = expected_workers(state)
        .await
        .ok()
        .map(|expected| state.registry.authorities_held(&expected, rotation.started_millis));
    let cut_over = match tls::cut_over_if_due(
        &dir,
        crate::startup_config::leader_certificate_names(&state.origin_hosts),
        crate::startup_config::leader_ca_validity(),
        holders.as_deref(),
        now_ms,
    ) {
        Ok(cut_over) => cut_over,
        Err(e) => {
            tracing::warn!(
                name: "authority_not_cut_over", target: "enrollment",
                error = %e,
                "this leader could not sign under the authority it is rotating to, and keeps serving the one it \
                 was signing under"
            );
            return;
        }
    };
    if cut_over {
        // Nobody asked for this one: it is the deadline arriving, or the fleet ready. The operator's own button
        // records itself, before it acts; this one is recorded after, because it is known only once it happened.
        accounts::record_async(
            state.store.clone(),
            &store::Actor::system(),
            "authority-cut-over",
            "leader",
            &rotation.incoming,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heartbeat::{MetricSampleDto, ThreadKind};
    use crate::leader::series;
    use crate::leader::series::Window;
    use crate::leader::warnings;

    /// The question a rotation asks is about the fleet, not about whoever has spoken. A leader restarted
    /// mid-rotation knows its workers from the durable snapshot and has heard from none of them yet; cutting over
    /// on the first to check in would sign away from every worker still on the outgoing root.
    #[test]
    fn a_worker_expected_but_not_heard_from_holds_nothing() {
        let r = Registry::default();
        // Two workers the leader knows about, from threads the snapshot carries across a restart.
        r.record_heartbeat(
            "w1",
            vec![report("t1", "g")],
            WorkerFacts::default(),
            Window::default(),
            0,
        )
        .unwrap();
        r.record_heartbeat(
            "w2",
            vec![report("t2", "g")],
            WorkerFacts::default(),
            Window::default(),
            0,
        )
        .unwrap();
        // Only one of them has said what it holds this run.
        r.record_authority("w1", vec!["incoming".to_string()], true);

        let held = r.authorities_held(&r.known_workers(), 0);
        assert_eq!(
            held.len(),
            2,
            "a worker the leader expects was left out of the question"
        );
        assert!(
            held.iter().any(Vec::is_empty),
            "a worker that has not said what it holds was counted as holding the incoming root"
        );
    }

    /// The other half: a worker running nothing reports no thread at all, and is in nothing but this map.
    #[test]
    fn a_worker_with_nothing_deployed_is_still_expected() {
        let r = Registry::default();
        r.record_authority("idle", vec!["incoming".to_string()], true);
        assert_eq!(
            r.authorities_held(&r.known_workers(), 0),
            vec![vec!["incoming".to_string()]]
        );
    }

    /// A worker verifying by its operator's authority can never hold what this leader hands out: it is named to
    /// the operator rather than waited for.
    #[test]
    fn a_worker_taking_no_authority_is_named_rather_than_waited_for() {
        let r = Registry::default();
        r.record_authority("follows", vec!["incoming".to_string()], true);
        r.record_authority("theirs", vec!["operators-root".to_string()], false);
        let expected = HashSet::from(["follows".to_string(), "theirs".to_string()]);
        assert_eq!(r.authorities_held(&expected, 0), vec![vec!["incoming".to_string()]]);
        assert_eq!(r.not_taking_authority(), vec!["theirs".to_string()]);
    }

    /// A worker enrolled and never heard from is exactly the one a rotation must not sign away from, and it is in
    /// nothing this holds.
    #[test]
    fn a_worker_the_caller_expects_but_this_has_never_heard_from_holds_nothing() {
        let r = Registry::default();
        r.record_authority("spoke", vec!["incoming".to_string()], true);
        let expected = HashSet::from(["spoke".to_string(), "enrolled-and-silent".to_string()]);
        let held = r.authorities_held(&expected, 0);
        assert_eq!(held.len(), 2);
        assert!(
            held.iter().any(Vec::is_empty),
            "a worker that has said nothing was counted as ready"
        );
    }

    /// A revoked worker is refused at the gate and can never answer, so waiting on it is waiting on nobody.
    #[test]
    fn a_worker_that_can_never_answer_is_not_waited_for() {
        let r = Registry::default();
        r.record_heartbeat(
            "gone",
            vec![report("t1", "g")],
            WorkerFacts::default(),
            Window::default(),
            0,
        )
        .unwrap();
        r.record_authority("gone", vec!["outgoing".to_string()], true);
        // Expected is the caller's answer, and a revoked worker is not in it.
        assert!(r.authorities_held(&HashSet::new(), 0).is_empty());
    }

    /// A report from before a rotation began can name a root the worker has since dropped.
    #[test]
    fn a_report_from_before_a_rotation_holds_nothing_for_it() {
        let r = Registry::default();
        r.record_authority("w1", vec!["incoming".to_string()], true);
        let later = now_millis() + 1;
        assert_eq!(
            r.authorities_held(&r.known_workers(), later),
            vec![Vec::<String>::new()]
        );
    }

    /// Quiet is not gone. However long ago in the rotation a worker said what it holds, it still holds it: how long
    /// a rotation waits on a quiet worker is the operator's deadline, and nothing here ages it out first.
    #[test]
    fn a_worker_that_has_merely_gone_quiet_is_still_waited_for() {
        let r = Registry::default();
        r.record_heartbeat(
            "quiet",
            vec![report("t1", "g")],
            WorkerFacts::default(),
            Window::default(),
            0,
        )
        .unwrap();
        r.record_authority("quiet", vec!["outgoing".to_string()], true);

        // Nothing injects a clock here, so the moment it was last heard from is set back instead: a day, or as far
        // as this machine's clock reaches.
        let long_ago = [86_400, 3_600, 60]
            .into_iter()
            .find_map(|secs| Instant::now().checked_sub(Duration::from_secs(secs)))
            .expect("a clock that reaches back a minute");
        for state in r.threads.lock().values_mut() {
            state.last_seen = long_ago;
        }

        assert_eq!(
            r.authorities_held(&r.known_workers(), 0),
            vec![vec!["outgoing".to_string()]]
        );
    }

    fn report(thread_id: &str, group_id: &str) -> ThreadHeartbeat {
        ThreadHeartbeat {
            thread_id: thread_id.to_string(),
            group_id: group_id.to_string(),
            kind: Some(ThreadKind::Reader),
            partitions_owned: vec![],
            metrics: vec![],
        }
    }

    #[test]
    fn snapshot_holds_one_entry_per_worker_thread_pair() {
        let r = Registry::default();
        let beat = |worker_id: &str, threads: Vec<ThreadHeartbeat>| {
            r.record_heartbeat(worker_id, threads, WorkerFacts::default(), Window::default(), 0)
                .unwrap();
        };
        beat("w1", vec![report("t0", "pool"), report("t1", "pool")]);
        beat("w2", vec![report("t0", "pool")]);
        beat("w1", vec![report("t0", "prod"), report("t1", "prod")]);
        let snapshot = r.snapshot();
        assert_eq!(snapshot.len(), 3);
        let w1t0 = snapshot
            .iter()
            .find(|s| s.worker_id == "w1" && s.report.thread_id == "t0")
            .unwrap();
        assert_eq!(w1t0.report.group_id, "prod", "the latest report wins");
    }

    #[test]
    fn health_keeps_the_report_s_own_field_names() {
        let r = Registry::default();
        r.record_heartbeat(
            "w1",
            vec![report("t0", "pool")],
            WorkerFacts {
                stop_after_unreachable_secs: Some(300),
                commit: Some("c0ffee".to_string()),
                ..Default::default()
            },
            Window::default(),
            0,
        )
        .unwrap();
        let json = serde_json::to_value(&r.snapshot()[0]).unwrap();
        // Flattened, so the report's fields sit beside the leader's rather than under a key of their own.
        for key in [
            "workerId",
            "lastSeenMillisAgo",
            "stopAfterUnreachableSecs",
            "commit",
            "authorityExpiresMillis",
            "threadId",
            "groupId",
            "kind",
            "partitionsOwned",
            "metrics",
        ] {
            assert!(json.get(key).is_some(), "{key} missing from {json}");
        }
        assert_eq!(json.as_object().unwrap().len(), 10, "no key beyond those ten");
        assert_eq!(json["stopAfterUnreachableSecs"], 300);
        assert_eq!(json["commit"], "c0ffee");
    }

    #[test]
    fn a_fact_seen_for_the_first_time_is_stamped_with_now() {
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::SourceBlocked, "7");
        let active = HashSet::from([key.clone()]);
        let starts = r.observe_facts(&active, &PipelineNames::default(), 1_000);
        assert_eq!(starts[&key], 1_000);
    }

    #[test]
    fn a_fact_still_active_keeps_its_original_start() {
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::SourceBlocked, "7");
        let active = HashSet::from([key.clone()]);
        r.observe_facts(&active, &PipelineNames::default(), 1_000);
        let starts = r.observe_facts(&active, &PipelineNames::default(), 5_000);
        assert_eq!(
            starts[&key], 1_000,
            "the fact has been true the whole time, so its start does not move"
        );
    }

    #[test]
    fn a_fact_no_longer_active_is_forgotten_and_restarts_if_it_returns() {
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::SourceBlocked, "7");
        r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 1_000);
        r.observe_facts(&HashSet::new(), &PipelineNames::default(), 2_000);
        let starts = r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 9_000);
        assert_eq!(
            starts[&key], 9_000,
            "gone once, so this is a new occurrence, not the old one continuing"
        );
    }

    #[test]
    fn an_observation_older_than_the_clock_changes_nothing() {
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::SourceBlocked, "7");
        r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 2_000);
        // A catalog that read the fleet before the one above, and reached the clock after it.
        r.observe_facts(&HashSet::new(), &PipelineNames::default(), 1_000);
        let starts = r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 3_000);
        assert_eq!(
            starts[&key], 2_000,
            "the stale look neither cleared it nor began it again"
        );
    }

    /// The log lines for an issue's start and end, by type, each with its fields.
    fn issue_lines(f: impl FnOnce()) -> Vec<(tracing::Level, String, HashMap<String, crate::logs::Value>)> {
        crate::logs::handed(f)
            .into_iter()
            .filter(|e| e.class.as_deref() == Some("status") && e.r#type != "finished")
            .map(|e| {
                let fields = e.fields.iter().map(|(n, v)| (n.to_string(), v.clone())).collect();
                (e.level, e.r#type.to_string(), fields)
            })
            .collect()
    }

    #[test]
    fn an_issue_is_logged_when_it_begins_and_when_it_clears() {
        use crate::logs::Value;
        let str = |s: &str| Value::Str(s.into());
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::SourceBlocked, r#"["prod","syslog"]"#);
        let began = issue_lines(|| {
            r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 1_000);
            // Still active: nothing new to say.
            r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 2_000);
        });
        assert_eq!(began.len(), 1, "{began:?}");
        let (level, kind, fields) = &began[0];
        assert_eq!((*level, kind.as_str()), (tracing::Level::WARN, "began"));
        let field = |k: &str| fields.get(k).cloned();
        assert_eq!(field("issue"), Some(str("sourceBlocked")));
        assert_eq!(field("group"), Some(str("prod")));
        assert_eq!(
            field("source"),
            Some(str("syslog")),
            "named as the source its own logs show"
        );
        assert_eq!(field("subject"), None);

        let cleared = issue_lines(|| {
            r.observe_facts(&HashSet::new(), &PipelineNames::default(), 61_000);
        });
        assert_eq!(cleared.len(), 1, "{cleared:?}");
        let (level, kind, fields) = &cleared[0];
        assert_eq!((*level, kind.as_str()), (tracing::Level::INFO, "cleared"));
        let field = |k: &str| fields.get(k).cloned();
        assert_eq!(field("held_secs"), Some(Value::Int(60)));
        assert_eq!(field("source"), Some(str("syslog")));
    }

    #[test]
    fn an_issue_about_no_map_object_names_its_subject() {
        let str = |s: &str| crate::logs::Value::Str(s.into());
        let r = Registry::default();
        let key = FactKey::new(warnings::Condition::WorkerSilent, "w1");
        let began = issue_lines(|| {
            r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 1_000);
        });
        let fields = &began[0].2;
        assert_eq!((fields.get("subject"), fields.get("source")), (Some(&str("w1")), None));
    }

    /// Two pipelines may share a name, so an issue's lines give its pipeline's name and id, each in a field of its own.
    #[test]
    fn an_issue_about_a_pipeline_gives_its_name_and_its_id() {
        let str = |s: &str| crate::logs::Value::Str(s.into());
        let names = |pairs: &[(&str, &str, &str)]| {
            let mut names = PipelineNames::default();
            for (area, id, name) in pairs {
                let area = names.0.entry(area.to_string()).or_default();
                area.insert(id.to_string(), name.to_string());
            }
            names
        };
        let known = names(&[
            ("prod", "pipeline-2tj1hrww", "Parse logins"),
            ("shared", "pipeline-ab", "Enrich"),
        ]);
        let said = |condition, subject: &str, names: &PipelineNames| {
            let key = FactKey::new(condition, subject);
            let lines = issue_lines(|| {
                Registry::default().observe_facts(&HashSet::from([key]), names, 1_000);
            });
            let fields = &lines[0].2;
            ["pipeline", "pipeline_id", "subject"].map(|name| fields.get(name).cloned())
        };
        use warnings::Condition::{DeclaredFieldGone, DeployFailsTests};
        let own = r#"["prod","pipeline-2tj1hrww"]"#;
        assert_eq!(
            said(DeclaredFieldGone, own, &known),
            [Some(str("Parse logins")), Some(str("pipeline-2tj1hrww")), None]
        );
        assert_eq!(
            said(DeclaredFieldGone, own, &names(&[])),
            [None, Some(str("pipeline-2tj1hrww")), None]
        );
        assert_eq!(
            said(DeclaredFieldGone, r#"["prod","pipeline-ab"]"#, &known),
            [Some(str("Enrich")), Some(str("pipeline-ab")), None],
            "a shared pipeline a group runs"
        );
        assert_eq!(
            said(DeployFailsTests, "pipeline-ab", &known),
            [Some(str("Enrich")), Some(str("pipeline-ab")), None],
            "a test of a shared pipeline"
        );
        assert_eq!(
            said(DeployFailsTests, r#"["prod","prod"]"#, &known),
            [None, None, Some(str("prod"))],
            "an end-to-end test is about its group"
        );
    }

    #[test]
    fn distinct_subjects_of_the_same_entry_are_tracked_independently() {
        let r = Registry::default();
        let a = FactKey::new(warnings::Condition::SourceBlocked, "1");
        let b = FactKey::new(warnings::Condition::SourceBlocked, "2");
        r.observe_facts(&HashSet::from([a.clone()]), &PipelineNames::default(), 1_000);
        let starts = r.observe_facts(&HashSet::from([a.clone(), b.clone()]), &PipelineNames::default(), 2_000);
        assert_eq!(starts[&a], 1_000, "already active");
        assert_eq!(starts[&b], 2_000, "just appeared");
    }

    fn temp_registry_path(label: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("smeltr-registry-test-{label}-{}-{n}.db", std::process::id()));
        cleanup_registry_db(&path);
        path
    }

    fn cleanup_registry_db(path: &std::path::Path) {
        let _ = std::fs::remove_file(path);
        for suffix in ["-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            let _ = std::fs::remove_file(std::path::PathBuf::from(p));
        }
    }

    /// A worker that said it was stopping has stopped, and says nothing more -- so the leader keeps that across its
    /// own restart. What it keeps is what the worker said about itself: the threads it ran are over, so their rows
    /// go, partitions and all, while what they counted last still reaches the series. The worker's next ordinary
    /// heartbeat is it back, and ends the stop.
    #[test]
    fn a_stop_on_notice_keeps_only_the_worker_and_survives_a_restart() {
        let path = temp_registry_path("stopped");
        let started_at = now_millis();
        let beat = |r: &Registry, threads: Vec<ThreadHeartbeat>, stopping: bool, at: i64| {
            r.record_heartbeat(
                "w1",
                threads,
                WorkerFacts {
                    stopped_at_ms: stopping.then_some(at),
                    ..Default::default()
                },
                Window::default(),
                at,
            )
            .unwrap();
        };
        let itself = ThreadHeartbeat {
            kind: Some(ThreadKind::Worker),
            ..report("w1-bootstrap", "pool")
        };
        let reading = ThreadHeartbeat {
            partitions_owned: vec![crate::heartbeat::PartitionRef {
                topic: "orders".to_string(),
                partition: 0,
            }],
            ..report("reader-0", "pool")
        };
        // What a reader counted before it ended, riding the notice under its own thread id, as a worker sends it.
        let counted_last = ThreadHeartbeat {
            kind: None,
            metrics: vec![MetricSampleDto {
                metric: "smeltr_rows_polled_total".to_string(),
                labels: vec![
                    ("source".to_string(), "orders-west".to_string()),
                    ("thread".to_string(), "reader-0".to_string()),
                ],
                value: MetricValueDto::Counter(5),
            }],
            ..report("reader-0", "pool")
        };
        let rows = |r: &Registry| -> Vec<(String, Option<i64>)> {
            let mut rows: Vec<_> = r
                .snapshot()
                .into_iter()
                .map(|t| (t.report.thread_id, t.stopped_at_millis))
                .collect();
            rows.sort();
            rows
        };
        let stopped = vec![("w1-bootstrap".to_string(), Some(started_at + 1))];
        {
            let r = Registry::open(&path).unwrap();
            beat(&r, vec![reading, itself.clone()], false, started_at);
            beat(&r, vec![itself.clone(), counted_last], true, started_at + 1);
            assert_eq!(rows(&r), stopped);
            r.series().unwrap().maintain(started_at + 20_000).unwrap();
        }

        let r = Registry::open(&path).unwrap();
        assert_eq!(rows(&r), stopped);
        let key = subject_key(
            "pool",
            &[
                ("source".to_string(), "orders-west".to_string()),
                ("thread".to_string(), "reader-0".to_string()),
                ("worker".to_string(), "w1".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(
            r.series()
                .unwrap()
                .points("smeltr_rows_polled_total", &key, series::Tier::TenSeconds)
                .unwrap(),
            vec![(series::Tier::TenSeconds.align(started_at + 1), 5.0)]
        );

        beat(&r, vec![itself], false, started_at + 2);
        assert!(r.snapshot().iter().all(|t| t.stopped_at_millis.is_none()));
        drop(r);
        cleanup_registry_db(&path);
    }

    /// A beat the store will not take is an error, so the leader refuses it and the worker sends its window again;
    /// what it said of its threads still reaches the live view.
    #[test]
    fn a_beat_the_store_will_not_take_is_an_error_and_still_seen() {
        let path = temp_registry_path("not-taken");
        let r = Registry::open(&path).unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TRIGGER refused BEFORE INSERT ON windows BEGIN SELECT RAISE(ABORT, 'refused'); END")
            .unwrap();
        let window = Window {
            boot_id: 7,
            seq: Some(1),
            streams: None,
        };
        assert!(
            r.record_heartbeat(
                "w1",
                vec![report("reader-0", "pool")],
                WorkerFacts::default(),
                window,
                0
            )
            .is_err(),
            "a beat that was not recorded was answered as recorded"
        );
        assert!(r.snapshot().iter().any(|t| t.report.thread_id == "reader-0"));
        drop(r);
        cleanup_registry_db(&path);
    }

    /// What makes the registry durable: across a restart a warning keeps its start time, and a worker that never
    /// heartbeated is told from one that was heartbeating right up until the leader restarted.
    #[test]
    fn latest_state_and_the_fact_clock_survive_a_reopen() {
        let path = temp_registry_path("reopen");
        let key = FactKey::new(warnings::Condition::SourceBlocked, "7");
        // Real epoch milliseconds, not small test literals: `recovered_instant` backdates against
        // `now_millis()` at the reopen, so the start time here has to be a real "a moment ago".
        let started_at = now_millis();
        {
            let r = Registry::open(&path).unwrap();
            r.record_heartbeat(
                "w1",
                vec![report("t0", "pool")],
                WorkerFacts::default(),
                Window::default(),
                started_at,
            )
            .unwrap();
            r.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), started_at);
        }

        let r = Registry::open(&path).unwrap();
        let snapshot = r.snapshot();
        assert_eq!(snapshot.len(), 1, "the thread's last report survived the reopen");
        assert_eq!(snapshot[0].worker_id, "w1");
        assert!(
            snapshot[0].last_seen_millis_ago < 60_000,
            "a worker heartbeating right up to the restart must not read as never seen, got {}ms ago",
            snapshot[0].last_seen_millis_ago
        );

        let starts = r.observe_facts(
            &HashSet::from([key.clone()]),
            &PipelineNames::default(),
            started_at + 50_000,
        );
        assert_eq!(
            starts[&key], started_at,
            "the fact's start is when it was first observed, not when the registry reopened"
        );
        cleanup_registry_db(&path);
    }

    /// A worker's row is written once a minute. So a restart treats a worker whose row is from the last minute as still
    /// sending heartbeats, and only one with an older row as silent.
    #[test]
    fn a_restart_reports_silent_only_a_worker_whose_row_was_due() {
        for (row_age_ms, silent) in [(50_000, false), (600_000, true)] {
            let path = temp_registry_path("silent-reopen");
            let (threads, at) = (vec![report("t0", "pool")], now_millis() - row_age_ms);
            let r = Registry::open(&path).unwrap();
            r.record_heartbeat("w1", threads, WorkerFacts::default(), Window::default(), at)
                .unwrap();
            drop(r);
            let seen_ago = Registry::open(&path).unwrap().snapshot()[0].last_seen_millis_ago;
            let threshold = millis(crate::startup_config::leader_heartbeat_interval() * 3) as u64;
            assert_eq!(
                seen_ago > threshold,
                silent,
                "a row {row_age_ms} ms old read as {seen_ago} ms"
            );
            cleanup_registry_db(&path);
        }
    }

    /// A worker behind its desired commit stays behind across a leader restart. The
    /// `Condition::WorkerNotDeployingItsTarget` fact ages from when the worker fell behind, and the fact clock keeps a
    /// start time only while the fact reads as true; a restored row that forgot its supervisor would read as caught
    /// up, drop the fact, and restart the clock on the next beat -- so repeated restarts would hold the warning off
    /// indefinitely.
    #[test]
    fn a_worker_behind_its_target_is_still_behind_after_a_restart() {
        let path = temp_registry_path("supervising-reopen");
        let started_at = now_millis();
        let supervising = crate::heartbeat::Supervising {
            desired_commit: Some("beef".to_string()),
            phase: Some("starting".to_string()),
            ..Default::default()
        };
        {
            let r = Registry::open(&path).unwrap();
            r.record_heartbeat(
                "w1",
                vec![report("t0", "pool")],
                WorkerFacts {
                    commit: Some("c0ffee".to_string()),
                    supervising: Some(supervising.clone()),
                    ..Default::default()
                },
                Window::default(),
                started_at,
            )
            .unwrap();
        }

        let r = Registry::open(&path).unwrap();
        let snapshot = r.snapshot();
        assert_eq!(
            snapshot[0]
                .supervising
                .as_ref()
                .and_then(|s| s.desired_commit.as_deref()),
            Some("beef"),
            "a restored worker forgot the commit it was told to deploy"
        );
        assert!(
            warnings::not_deploying_facts(&snapshot).any(|k| k == warnings::not_deploying_key("w1", "beef")),
            "a worker behind its target read as caught up after the restart"
        );
        cleanup_registry_db(&path);
    }

    #[test]
    fn a_silent_worker_still_answers_what_it_does_when_the_leader_is_away() {
        let path = temp_registry_path("policy-reopen");
        let started_at = now_millis();
        {
            let r = Registry::open(&path).unwrap();
            r.record_heartbeat(
                "w1",
                vec![report("t0", "pool")],
                WorkerFacts {
                    stop_after_unreachable_secs: Some(300),
                    commit: Some("c0ffee".to_string()),
                    ..Default::default()
                },
                Window::default(),
                started_at,
            )
            .unwrap();
        }

        // The worker never heartbeats again: this is the restart during which it was already gone.
        let r = Registry::open(&path).unwrap();
        let snapshot = r.snapshot();
        assert_eq!(
            snapshot[0].stop_after_unreachable_secs,
            Some(300),
            "a worker that fell silent before the restart still answers what it would do about it"
        );
        assert_eq!(
            snapshot[0].commit.as_deref(),
            Some("c0ffee"),
            "and what it was last running, which nothing else can reconstruct"
        );
        cleanup_registry_db(&path);
    }

    /// The leader keeps only what a worker's latest heartbeat reported, in memory and on disk. A worker with nothing
    /// deployed reports only about itself. Without this, the rows of its removed threads would go on claiming
    /// partitions, and showing the authority it had before it was given a new one.
    #[test]
    fn a_heartbeat_replaces_every_row_of_its_worker_and_no_other() {
        let path = temp_registry_path("replaced-rows");
        let started_at = now_millis();
        let r = Registry::open(&path).unwrap();
        let beat = |worker_id: &str, threads: Vec<ThreadHeartbeat>, facts: WorkerFacts, at: i64| {
            r.record_heartbeat(worker_id, threads, facts, Window::default(), at)
                .unwrap();
        };
        let reading = || {
            vec![ThreadHeartbeat {
                partitions_owned: vec![crate::heartbeat::PartitionRef {
                    topic: "orders".to_string(),
                    partition: 0,
                }],
                ..report("reader-0", "pool")
            }]
        };
        let deployed = || WorkerFacts {
            commit: Some("c0ffee".to_string()),
            authority_expires_millis: Some(started_at + 1000),
            ..Default::default()
        };
        beat("w1", reading(), deployed(), started_at);
        beat("w2", reading(), deployed(), started_at);

        // Its deployment stopped, and it took a new authority. Its supervisor is meanwhile trying to deploy a
        // commit it has not got running.
        let itself = ThreadHeartbeat {
            kind: Some(ThreadKind::Worker),
            ..report("w1-bootstrap", "pool")
        };
        let idle = WorkerFacts {
            supervising: Some(crate::heartbeat::Supervising {
                desired_commit: Some("beef".to_string()),
                phase: Some("starting".to_string()),
                ..Default::default()
            }),
            authority_expires_millis: Some(started_at + 9000),
            ..Default::default()
        };
        beat("w1", vec![itself], idle, started_at + 60_000);

        let holds = |r: &Registry| {
            let mut snapshot = r.snapshot();
            snapshot.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
            let ids: Vec<&str> = snapshot.iter().map(|t| t.report.thread_id.as_str()).collect();
            assert_eq!(ids, ["w1-bootstrap", "reader-0"]);
            let (w1, w2) = (&snapshot[0], &snapshot[1]);
            assert_eq!(w1.authority_expires_millis, Some(started_at + 9000));
            assert_eq!(w1.commit, None);
            assert_eq!(
                w1.supervising.as_ref().and_then(|s| s.desired_commit.as_deref()),
                Some("beef")
            );
            assert_eq!(w2.worker_id, "w2");
            assert_eq!(w2.report.partitions_owned.len(), 1);
            assert_eq!(w2.commit.as_deref(), Some("c0ffee"));
        };
        holds(&r);
        holds(&Registry::open(&path).unwrap());
        cleanup_registry_db(&path);
    }

    /// The worker this warns about is one whose expiring authority is about to stop it reaching the leader, so it
    /// will never be in a position to say this again. Lost at a restart, the warning naming it goes too.
    #[test]
    fn a_stranded_worker_s_authority_expiry_survives_a_restart() {
        let path = temp_registry_path("authority-reopen");
        let started_at = now_millis();
        let expires = started_at + 3 * 24 * 60 * 60 * 1000;
        {
            let r = Registry::open(&path).unwrap();
            r.record_heartbeat(
                "w1",
                vec![report("t0", "pool")],
                WorkerFacts {
                    authority_expires_millis: Some(expires),
                    ..Default::default()
                },
                Window::default(),
                started_at,
            )
            .unwrap();
        }

        let r = Registry::open(&path).unwrap();
        assert_eq!(
            r.snapshot()[0].authority_expires_millis,
            Some(expires),
            "a worker that cannot reach the leader again lost the expiry that says why"
        );
        cleanup_registry_db(&path);
    }

    /// A heartbeat is written whole: every thread it reported reaches `latest_state`, and every thread's
    /// subject-scoped samples reach the series -- while what is not a series point (a text fact, a sample naming
    /// no subject) is skipped without taking the rest of the heartbeat with it.
    #[test]
    fn one_heartbeat_persists_every_threads_state_and_only_its_subject_scoped_samples() {
        let path = temp_registry_path("beat-write-through");
        let r = Registry::open(&path).unwrap();

        let mut reader = report("reader-0", "pool");
        reader.metrics = vec![
            MetricSampleDto {
                metric: "smeltr_rows_polled_total".to_string(),
                labels: vec![("source".to_string(), "orders-west".to_string())],
                value: MetricValueDto::Counter(5),
            },
            // A fact, not a figure: no series point.
            MetricSampleDto {
                metric: "smeltr_source_blocked_reason".to_string(),
                labels: vec![("source".to_string(), "orders-west".to_string())],
                value: MetricValueDto::Text("held".to_string()),
            },
            // Worker-scoped: names no subject, so `subject_key` drops it.
            MetricSampleDto {
                metric: "smeltr_memory_peak_bytes".to_string(),
                labels: vec![],
                value: MetricValueDto::Gauge(900.0),
            },
        ];
        let mut egress = report("egress-1", "pool");
        egress.metrics = vec![MetricSampleDto {
            metric: "smeltr_rows_sent_total".to_string(),
            labels: vec![("destination".to_string(), "es-prod".to_string())],
            value: MetricValueDto::Counter(4),
        }];

        r.record_heartbeat(
            "w1",
            vec![reader, egress],
            WorkerFacts::default(),
            Window::default(),
            12_345,
        )
        .unwrap();

        assert_eq!(r.snapshot().len(), 2, "both threads are live state");
        let series = r.series().unwrap();
        let bucket = series::Tier::TenSeconds.align(12_345);
        let points = |metric: &str, labels: &[(&str, &str)]| {
            let mut owned: Vec<(String, String)> = labels
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            owned.push(("worker".to_string(), "w1".to_string()));
            series
                .points(metric, &subject_key("pool", &owned).unwrap(), series::Tier::TenSeconds)
                .unwrap()
        };
        assert_eq!(
            points("smeltr_rows_polled_total", &[("source", "orders-west")]),
            vec![(bucket, 5.0)],
            "the reader's counter"
        );
        assert_eq!(
            points("smeltr_rows_sent_total", &[("destination", "es-prod")]),
            vec![(bucket, 4.0)],
            "and the egress thread's, from the same call"
        );
        assert!(
            points("smeltr_source_blocked_reason", &[("source", "orders-west")]).is_empty(),
            "a text fact is no series point"
        );
        cleanup_registry_db(&path);
    }

    #[test]
    fn record_heartbeat_persists_a_subject_scoped_sample_into_the_series() {
        let path = temp_registry_path("series-write-through");
        let r = Registry::open(&path).unwrap();
        let mut with_metrics = report("reader-0", "pool");
        with_metrics.metrics = vec![crate::heartbeat::MetricSampleDto {
            metric: "smeltr_rows_polled_total".to_string(),
            labels: vec![
                ("source".to_string(), "orders-west".to_string()),
                ("thread".to_string(), "reader-0".to_string()),
                ("worker".to_string(), "spoofed-worker".to_string()),
            ],
            value: MetricValueDto::Counter(5),
        }];
        r.record_heartbeat(
            "w1",
            vec![with_metrics],
            WorkerFacts::default(),
            Window::default(),
            12_345,
        )
        .unwrap();

        let key = subject_key(
            "pool",
            &[
                ("source".to_string(), "orders-west".to_string()),
                ("thread".to_string(), "reader-0".to_string()),
                ("worker".to_string(), "w1".to_string()),
            ],
        )
        .unwrap();
        let points = r
            .series()
            .unwrap()
            .points("smeltr_rows_polled_total", &key, series::Tier::TenSeconds)
            .unwrap();
        assert_eq!(points, vec![(series::Tier::TenSeconds.align(12_345), 5.0)]);
        let spoofed_key = subject_key(
            "pool",
            &[
                ("source".to_string(), "orders-west".to_string()),
                ("worker".to_string(), "spoofed-worker".to_string()),
            ],
        )
        .unwrap();
        assert!(
            r.series()
                .unwrap()
                .points("smeltr_rows_polled_total", &spoofed_key, series::Tier::TenSeconds)
                .unwrap()
                .is_empty(),
            "a submitted worker label must not override the authenticated worker"
        );
        cleanup_registry_db(&path);
    }

    #[test]
    fn warning_series_are_logical_subjects_not_worker_scoped() {
        let path = temp_registry_path("logical-warning-series");
        let r = Registry::open(&path).unwrap();
        let mut with_lag = report("reader-0", "pool");
        with_lag.metrics = vec![MetricSampleDto {
            metric: "smeltr_source_lag".to_string(),
            labels: vec![
                ("source".to_string(), "orders-west".to_string()),
                ("topic".to_string(), "orders".to_string()),
                ("partition".to_string(), "0".to_string()),
                ("worker".to_string(), "spoofed-worker".to_string()),
            ],
            value: MetricValueDto::Gauge(12.0),
        }];
        r.record_heartbeat("w1", vec![with_lag], WorkerFacts::default(), Window::default(), 12_345)
            .unwrap();

        let key = subject_key(
            "pool",
            &[
                ("source".to_string(), "orders-west".to_string()),
                ("topic".to_string(), "orders".to_string()),
                ("partition".to_string(), "0".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(
            r.series()
                .unwrap()
                .points("smeltr_source_lag", &key, series::Tier::TenSeconds)
                .unwrap(),
            vec![(series::Tier::TenSeconds.align(12_345), 12.0)]
        );
        cleanup_registry_db(&path);
    }

    /// A sample naming no subject is about the worker, so it is kept per worker: one worker's memory is not
    /// another's.
    #[test]
    fn a_sample_naming_no_subject_is_kept_per_worker() {
        let path = temp_registry_path("worker-wide-series");
        let r = Registry::open(&path).unwrap();
        let mut deploy = report("deploy", "pool");
        deploy.metrics = vec![MetricSampleDto {
            metric: "smeltr_memory_allocated_bytes".to_string(),
            labels: vec![
                ("thread".to_string(), "deploy".to_string()),
                ("worker".to_string(), "spoofed-worker".to_string()),
            ],
            value: MetricValueDto::Gauge(4096.0),
        }];
        r.record_heartbeat("w1", vec![deploy], WorkerFacts::default(), Window::default(), 12_345)
            .unwrap();

        let key = subject_key("pool", &[("worker".to_string(), "w1".to_string())]).unwrap();
        let points = r
            .series()
            .unwrap()
            .points("smeltr_memory_allocated_bytes", &key, series::Tier::TenSeconds)
            .unwrap();
        assert_eq!(points, vec![(series::Tier::TenSeconds.align(12_345), 4096.0)]);
        cleanup_registry_db(&path);
    }

    /// A pipeline is a subject too: its per-function counts are what a focus view charts, and before this they were
    /// dropped on the way into the store for naming neither a source nor a destination.
    #[test]
    fn subject_key_keeps_a_pipeline_scoped_sample() {
        let key = subject_key(
            "g",
            &[
                ("function".to_string(), "2".to_string()),
                ("pipeline".to_string(), "orders-normalize".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(
            key,
            r#"[["function","2"],["group","g"],["pipeline","orders-normalize"]]"#
        );
    }

    #[test]
    fn subject_key_drops_the_thread_label_but_keeps_the_rest_sorted_with_the_group() {
        let key = subject_key(
            "g",
            &[
                ("thread".to_string(), "reader-0".to_string()),
                ("partition".to_string(), "3".to_string()),
                ("source".to_string(), "orders".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(key, r#"[["group","g"],["partition","3"],["source","orders"]]"#);
    }

    /// Two groups running a source of the same id are two series.
    #[test]
    fn subject_key_differs_between_groups_for_the_same_labels() {
        let labels = [("source".to_string(), "7".to_string())];
        assert_ne!(
            subject_key("g1", &labels),
            subject_key("g2", &labels),
            "two groups' samples for the same source must not land in one series"
        );
    }
}
