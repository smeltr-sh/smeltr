//! The single-worker sources the leader assigns this worker, and what its runtime has been told of them.

use super::child;
use crate::format::bytes_text::BytesForm;
use crate::heartbeat::{self, HeartbeatClient};
use crate::sync::Mutex;
use crate::worker::assigned;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a grant the runtime did not make waits before it is offered again, at first and at most. It doubles
/// with each try, so a ledger that will never read costs one fetch every few minutes rather than one a turn.
const ASSIGNMENT_RETRY_MIN: Duration = Duration::from_secs(5);
const ASSIGNMENT_RETRY_MAX: Duration = Duration::from_secs(300);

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
pub(super) struct Assignments {
    /// Shared with the thread fetching their ledgers.
    state: Arc<Mutex<State>>,
    /// The directory that ledgers are fetched into.
    ledgers: PathBuf,
}

#[derive(Default)]
struct State {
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
    /// Nothing assigned yet, with ledgers fetched into `ledgers`.
    pub(super) fn new(ledgers: PathBuf) -> Assignments {
        Assignments {
            state: Default::default(),
            ledgers,
        }
    }

    /// Take the leader's assignments, which are whole on every answer, for the deployer to hand the runtime.
    /// A change in which sources are assigned supersedes a ledger fetch in flight.
    pub(super) fn follow(&self, assignments: Vec<heartbeat::Assignment>) {
        let mut assigned = self.state.lock();
        let keys = |list: &[heartbeat::Assignment]| list.iter().map(|h| h.key.clone()).collect::<HashSet<_>>();
        if keys(&assigned.listed) != keys(&assignments) {
            assigned.epoch += 1;
            tracing::info!(name: "assignments_changed", target: "heartbeats", assigned = assignments.len(), epoch = assigned.epoch, "the single-worker sources assigned to this worker changed");
        }
        assigned.listed = assignments;
    }

    /// A new runtime has nothing assigned, so every listed source is granted it again, under a new epoch.
    pub(super) fn restarted(&self) {
        let mut assigned = self.state.lock();
        assigned.told.clear();
        assigned.epoch += 1;
    }

    /// Tell the running runtime which single-worker sources are assigned to it, when that has changed or a grant it did
    /// not make is due again ([`State::plan`]). A frame that grants a source waits for a thread of its own to
    /// fetch its ledger, and is sent on the first turn after; one that grants none goes at once.
    ///
    /// `true` is a control pipe that would not take the frame, as for `Supervisor::route_invitations`.
    pub(super) fn route(
        &self,
        handle: &mut child::RuntimeHandle,
        granted: &[heartbeat::SourceKey],
        applied: u64,
        client: &Arc<HeartbeatClient>,
    ) -> bool {
        let now = Instant::now();
        let (seq, frame) = {
            let mut assignments = self.state.lock();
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
                    let Some(plan) = assignments.plan(granted, applied, now) else {
                        return false;
                    };
                    if plan.iter().any(|(_, offer)| *offer == Offer::Grant) {
                        assignments.fetching = self.fetch_ledgers(assignments.epoch, plan, client.clone());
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
                self.state.lock().sent(seq, &frame, now);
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

    /// Fetch the ledger of each source `plan` grants, on a thread of its own, and leave the frame for the deployer.
    /// A ledger that could not be fetched leaves its source kept rather than granted, and so offered again after its
    /// backoff. A frame whose epoch has moved on by the time it is ready is thrown away with its files.
    ///
    /// Returns the epoch it fetches for, or `None` when the thread did not start. The caller holds the lock on
    /// the state, so this must not take it.
    fn fetch_ledgers(
        &self,
        epoch: u64,
        mut plan: Vec<(assigned::Granted, Offer)>,
        client: Arc<HeartbeatClient>,
    ) -> Option<u64> {
        let state = self.state.clone();
        let dir = self.ledgers.clone();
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
                let mut assigned = state.lock();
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
}

impl State {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::tests::{RUNTIME_WRITES_WITHIN, assignment_of, recording_runtime, source_key, temp_dir};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A client of the leader at `port` here.
    fn client_of(port: u16) -> Arc<HeartbeatClient> {
        Arc::new(HeartbeatClient::new(format!("http://127.0.0.1:{port}"), "t", None, true).expect("a client"))
    }

    /// Route the assignments until `file` records `frames` assignments frames, and answer them.
    fn routed_until(
        assignments: &Assignments,
        client: &Arc<HeartbeatClient>,
        handle: &mut child::RuntimeHandle,
        file: &Path,
        frames: usize,
    ) -> Vec<String> {
        let mut seen = Vec::new();
        crate::wait::wait_for("the assignments to be sent", RUNTIME_WRITES_WITHIN, || {
            assert!(!assignments.route(handle, &[], 0, client));
            seen = (std::fs::read_to_string(file).unwrap_or_default().lines())
                .filter(|l| l.contains(r#""kind":"assignments""#))
                .map(str::to_string)
                .collect();
            (seen.len() >= frames).then(|| seen.clone())
        })
        .unwrap_or_else(|late| panic!("{late}: {seen:?}"))
    }

    /// A source is granted when it is new to the runtime, and again once a grant the runtime applied did not take
    /// and its backoff has run. Where an assigned source resumes moves with every beat, and changes no assignment.
    #[test]
    fn a_grant_is_offered_again_once_the_runtime_applied_it_and_does_not_have_it() {
        let t0 = Instant::now();
        let mut assignments = State {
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
        let assignments = Assignments::new(temp_dir("runtime-holds-supervisor"));

        // Nowhere to fetch a ledger from.
        let client = client_of(1);
        assignments.follow(vec![assignment_of("a", "c1"), assignment_of("b", "c1")]);
        let frames = routed_until(&assignments, &client, &mut handle, &file, 1);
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
        assignments.follow(vec![assignment_of("c", "c1")]);
        assert!(!assignments.route(&mut handle, &[], 0, &client));
        assert!(
            assignments.state.lock().fetching.is_some(),
            "no fetch began for a grant"
        );
        assignments.follow(vec![assignment_of("d", "c1")]);
        let frames = routed_until(&assignments, &client, &mut handle, &file, 2);
        assert!(frames[1].contains(r#""source":"d""#), "{}", frames[1]);
        assert!(
            !frames[1].contains(r#""source":"c""#),
            "a superseded fetch was handed over: {}",
            frames[1]
        );

        assignments.follow(vec![]);
        let frames = routed_until(&assignments, &client, &mut handle, &file, 3);
        assert!(frames[2].ends_with(r#""assignments":[]}"#), "{}", frames[2]);
        std::thread::sleep(Duration::from_millis(200));
        assert!(!assignments.route(&mut handle, &[], 0, &client));
        assert!(assignments.state.lock().told.is_empty());
        assert_eq!(
            routed_until(&assignments, &client, &mut handle, &file, 3).len(),
            3,
            "a frame was sent with nothing to say"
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
        let assignments = Assignments::new(temp_dir("runtime-restart-holds-supervisor"));
        let client = client_of(port);

        assignments.follow(vec![assignment_of("a", "c1")]);
        let frames = routed_until(&assignments, &client, &mut handle, &file, 1);
        assert!(
            frames[0].contains(".ndjson"),
            "a grant went without its ledger: {}",
            frames[0]
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // The same answer, heard again by a runtime that has just started.
        assignments.restarted();
        assignments.follow(vec![assignment_of("a", "c1")]);
        let frames = routed_until(&assignments, &client, &mut handle, &file, 2);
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
        let assignments = Assignments::new(dir.join("supervisor"));
        let client = client_of(1);
        assignments.follow(vec![assignment_of("a", "c1")]);

        // Freed at once, for the allocator to hand out again while the limit lets it take no more.
        let set_aside = || drop(std::hint::black_box(vec![1u8; 4 << 20]));
        let (routed, turn) = std::sync::mpsc::channel();
        let (ready, is_ready) = std::sync::mpsc::channel();
        let (limited, go) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            set_aside();
            ready.send(()).unwrap();
            go.recv().unwrap();
            let wedged = assignments.route(&mut handle, &[], 0, &client);
            routed.send((wedged, assignments, client, handle)).ok();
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

        let (wedged, assignments, client, mut handle) = turn.expect("the turn deadlocked");
        assert!(!wedged);
        assert_eq!(
            assignments.state.lock().fetching,
            None,
            "a fetch that never started is waited for"
        );
        routed_until(&assignments, &client, &mut handle, &file, 1);
    }
}
