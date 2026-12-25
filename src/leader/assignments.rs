//! Who reads each single-worker source, and who maintains each table a destination writes: one live worker of the
//! group, for as long as it stays live. A source's assignment carries where its reading resumes; a table's carries
//! nothing.
//!
//! Every worker of a group runs the same bundle, so each lists the same single-worker sources, and the tables it has
//! open, on its heartbeat. On each beat the leader settles that worker's share: an assignment it already has stays
//! with it, one another live worker has stays with that one, and a free one goes to whichever worker listing it has
//! fewest assignments. Which worker is assigned what is kept in `leader.db` (`assignments`), so a restart keeps every
//! assignment where it was. Who is live and what each lists is only in memory, rebuilt by the next round of beats.
//!
//! An assigned worker is live while it has beaten, and listed the source or table, within the grace period, three
//! heartbeat intervals. So a redeploy that runs nothing for less than the grace period keeps its assignments. Past
//! that:
//! - The assignment is free, and the next worker to beat that lists it takes it. A source resumes from the last
//!   progress stored.
//! - An assigned worker that was only slow reads on until its next answer leaves the source out. That is duplicates,
//!   never lost rows.
//! - A table that the slow worker and the next both maintain meanwhile is maintained twice, and that is safe:
//!   - An Iceberg expiry commits only on the table as it read it.
//!   - A Delta log cleanup deletes only entries older than the table's log retention.
//!   - Orphan-file removal deletes only files the table no longer uses.
//!   - Compaction commits only on the files as it read them.
//!   - A Delta checkpoint has the whole table as of its version, so either worker's will do.
//!
//! A beat that says the worker is stopping has its progress kept, then frees every assignment it had.
//!
//! ```mermaid
//! flowchart LR
//!   B[beat from W: sources it runs, progress] --> A[progress kept for every source the store assigns to W]
//!   A --> S{stored assigned worker}
//!   S -- W --> H[W keeps it]
//!   S -- another worker, heard and listing it within the grace period --> N[W does not]
//!   S -- none, or one past the grace period --> F{a live worker listing it has fewer?}
//!   F -- no --> G[give it to W] --> H
//!   F -- yes --> L[left for that worker's beat]
//!   H --> P[answered with its cursor]
//! ```

use crate::sync::{Mutex, RwLock};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::heartbeat::{
    Assignment, AssignmentKey, AssignmentKind, MAX_CURSOR, MAX_LEDGER_ENTRY, MAX_LEDGER_ITEM, SourceKey,
    SourceProgress, TableKey,
};
use crate::io::Progress;

use super::store::{Store, StoreError};

/// Who each worker is and what it last said, and which assignments it was last answered with.
#[derive(Default)]
pub struct Assignments {
    workers: Mutex<Workers>,
    /// A lock held shared while a beat's progress is recorded, and alone while an assignment is given or forgotten: beats
    /// record their progress side by side, outside the lock on `workers`, and no source moves or is forgotten while
    /// progress for it is recorded. Whoever takes it alone holds `workers` first, and a beat recording progress never
    /// waits on `workers`, so neither waits on the other forever.
    landing: RwLock<()>,
}

#[derive(Default)]
struct Workers {
    heard: HashMap<String, Heard>,
    /// Workers forgotten, revoked or stopped since this leader started. Only asked while the leader is younger than
    /// the grace period, when a stored assigned worker it has not heard from yet still counts as live; one of these is
    /// not.
    gone: HashSet<String>,
}

struct Heard {
    group: String,
    at: Instant,
    /// When this worker last listed each source or table, within the grace period. An assigned worker keeps one it
    /// stops listing for that long, so a redeploy or a runtime restart between two beats does not free its assignments.
    listed: HashMap<AssignmentKey, Instant>,
    /// The assignments this worker was last answered with.
    answered: Vec<AssignmentKey>,
}

/// What this leader has heard from a stored assigned worker ([`Assignments::seen`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    /// Answered with the assignment, this long ago.
    Answered(Duration),
    /// Not heard from since this leader started.
    Unheard,
}

/// What one heartbeat says about single-worker sources and the tables it writes.
pub(crate) struct Beat<'a> {
    pub(crate) worker: &'a str,
    pub(crate) group: &'a str,
    /// Every single-worker source the worker's deployment runs: the ones it may be assigned.
    pub(crate) runs: Vec<SourceKey>,
    /// Every table the worker's deployment writes and may maintain: the ones it may be assigned.
    pub(crate) tables: Vec<TableKey>,
    pub(crate) progress: Vec<SourceProgress>,
    /// The worker is going. Its progress is recorded, it is assigned nothing, and what it was assigned is free.
    pub(crate) stopping: bool,
}

/// How long a leader is up before it forgets progress: longer than any worker's heartbeat interval.
const FORGET_AFTER_UP: Duration = Duration::from_secs(3600);

/// The times one beat is judged by.
#[derive(Clone, Copy, Debug)]
pub struct Clock {
    now: Instant,
    /// How long this leader has been up. An assigned worker it has not heard from yet counts as live until the grace
    /// period has passed since it started, so a restart never gives a source to a second worker while the first still
    /// reads.
    up_for: Duration,
    /// How long an assigned worker may go unheard, or not list a source, before the source is free.
    grace: Duration,
}

impl Clock {
    /// Now, for a leader up for `up_for`, with a grace period of three heartbeat intervals: two missed beats are a
    /// slow worker, three are a gone one.
    pub fn at(up_for: Duration) -> Clock {
        Clock {
            now: Instant::now(),
            up_for,
            grace: 3 * crate::startup_config::leader_heartbeat_interval(),
        }
    }

    fn within(&self, at: Instant) -> bool {
        self.now.saturating_duration_since(at) <= self.grace
    }

    fn young(&self) -> bool {
        self.up_for <= self.grace
    }
}

impl Workers {
    /// Whether `worker` still has `key` in `group`: heard within the grace period, and listed it within the grace
    /// time.
    fn reading(&self, worker: &str, group: &str, key: &AssignmentKey, clock: Clock) -> bool {
        match self.heard.get(worker) {
            Some(w) => w.group == group && clock.within(w.at) && w.listed.get(key).is_some_and(|&at| clock.within(at)),
            None => clock.young() && !self.gone.contains(worker),
        }
    }
}

impl Assignments {
    /// Records the progress `beat` reports for every source the store assigns to its worker, settles which of the
    /// sources it runs and the tables it writes are assigned to it, and answers those, each source with where it
    /// resumes. Progress for a source not assigned to it is a former assigned worker's late report and is dropped.
    ///
    /// An error is a beat whose progress may not all be recorded: the worker sends it again on its next beat.
    ///
    /// Records the progress first, and beats record theirs side by side. Settling assignments is serialized across
    /// workers, so two beats never both take one free source. Blocking: it reads and writes the store, and settles
    /// under the lock every other call here takes.
    pub(crate) fn beat(&self, store: &Store, mut beat: Beat<'_>, clock: Clock) -> Result<Answered, StoreError> {
        {
            let _landing = self.landing.read();
            land(store, beat.worker, beat.group, std::mem::take(&mut beat.progress))?;
        }
        let mut workers = self.workers.lock();
        if !clock.young() {
            workers.gone.clear();
        }
        let answered = settle(&workers, &self.landing, store, &mut beat, clock)?;
        let Beat {
            worker,
            group,
            runs,
            tables,
            ..
        } = beat;
        if beat.stopping {
            workers.heard.remove(worker);
            workers.gone.insert(worker.to_string());
            return Ok(Answered::of(answered));
        }
        let heard = workers.heard.entry(worker.to_string()).or_insert_with(|| Heard {
            group: group.to_string(),
            at: clock.now,
            listed: HashMap::new(),
            answered: Vec::new(),
        });
        if heard.group != group {
            heard.group = group.to_string();
            heard.listed.clear();
        }
        heard.at = clock.now;
        heard.listed.retain(|_, &mut at| clock.within(at));
        let listed = runs
            .iter()
            .map(AssignmentKey::from)
            .chain(tables.iter().map(AssignmentKey::from));
        heard.listed.extend(listed.map(|key| (key, clock.now)));
        heard.answered = answered.iter().map(|(key, _)| key.clone()).collect();
        tracing::trace!(
            name: "assignments_settled", target: "heartbeats",
            %worker,
            %group,
            assignments = answered.len(),
            "the leader settled the assignments a heartbeat listed"
        );
        Ok(Answered::of(answered))
    }

    /// The group `key` is assigned to `worker` in, by its last answer. The store still has the last word: an assignment
    /// can move while its former worker is silent. Blocking: it waits on any beat in progress.
    pub(crate) fn assigned_in(&self, worker: &str, key: &SourceKey) -> Option<String> {
        let workers = self.workers.lock();
        let heard = workers.heard.get(worker)?;
        heard
            .answered
            .iter()
            .any(|h| *h == AssignmentKey::from(key))
            .then(|| heard.group.clone())
    }

    /// The worker of `group` whose last answer gave it the source named `source`. Blocking: it waits on any beat in
    /// progress.
    pub(crate) fn worker(&self, group: &str, source: &str) -> Option<String> {
        let workers = self.workers.lock();
        workers
            .heard
            .iter()
            .find(|(_, heard)| {
                heard.group == group
                    && heard
                        .answered
                        .iter()
                        .any(|h| h.kind == AssignmentKind::Source && h.name == source)
            })
            .map(|(worker, _)| worker.clone())
    }

    /// How the map may show `worker` as the assigned worker of `key` in `group`, an assignment the store keeps:
    /// `Answered` when its last answer named that assignment, with how long ago it was heard; `Unheard` when this
    /// leader has not heard from it yet and is young enough that it still counts as live. `None` otherwise: the
    /// assignment is at a place its source no longer reads, or its worker is gone. Blocking: it waits on any beat in
    /// progress.
    pub fn seen(&self, worker: &str, group: &str, key: &SourceKey, clock: Clock) -> Option<Seen> {
        let workers = self.workers.lock();
        match workers.heard.get(worker) {
            Some(heard) => (heard.group == group && heard.answered.iter().any(|h| *h == AssignmentKey::from(key)))
                .then(|| Seen::Answered(clock.now.saturating_duration_since(heard.at))),
            None => (clock.young() && !workers.gone.contains(worker)).then_some(Seen::Unheard),
        }
    }

    /// Drops `worker`, forgotten or revoked, so the sources assigned to it are free on the next beat that lists them
    /// rather than after the grace period. Blocking: it waits on any beat in progress.
    pub(crate) fn forget(&self, worker: &str) {
        let mut workers = self.workers.lock();
        workers.heard.remove(worker);
        workers.gone.insert(worker.to_string());
    }

    /// Forgets the assignment and progress of every source the store keeps that is not in `read`, and the assignment of
    /// every table, that no worker heard within its grace period listed: nothing reads or writes it, so nothing would
    /// resume from it. Returns what was forgotten, by group.
    ///
    /// Nothing until the leader has been up for [`FORGET_AFTER_UP`], since a worker it has not heard from yet may still
    /// be reading. No beat records progress while it runs, so none is recorded for a source being forgotten. Blocking.
    pub(crate) fn forget_unread(
        &self,
        store: &Store,
        read: &HashSet<(String, SourceKey)>,
        clock: Clock,
    ) -> Result<Vec<(String, AssignmentKey)>, StoreError> {
        let workers = self.workers.lock();
        let _landing = self.landing.write();
        if clock.up_for <= clock.grace.max(FORGET_AFTER_UP) {
            return Ok(Vec::new());
        }
        let _pass = tracing::trace_span!(target: "heartbeats", "a background pass", task = "forget progress of sources nothing reads").entered();
        let listed = |group: &str, key: &AssignmentKey| {
            workers.heard.values().any(|w| {
                w.group == group && clock.within(w.at) && w.listed.get(key).is_some_and(|&at| clock.within(at))
            })
        };
        let read = |group: &String, key: &AssignmentKey| {
            let source = SourceKey {
                source: key.name.clone(),
                place: key.place.clone(),
            };
            key.kind == AssignmentKind::Source && read.contains(&(group.clone(), source))
        };
        let mut forgotten = Vec::new();
        for (group, key) in store.assigned()? {
            if read(&group, &key) || listed(&group, &key) {
                continue;
            }
            store.forget(&group, &key)?;
            forgotten.push((group, key));
        }
        Ok(forgotten)
    }
}

/// Records `progress` from `worker` for every source the store assigns to it in `group`. It runs before
/// anything is settled, and whether or not the beat lists the source: a worker between two runtimes lists nothing and
/// still carries what the last one delivered, which it counts as recorded once answered.
fn land(store: &Store, worker: &str, group: &str, progress: Vec<SourceProgress>) -> Result<(), StoreError> {
    for p in progress {
        if store
            .assignment(group, &AssignmentKey::from(&p.key))?
            .is_some_and(|assignment| assignment.worker == worker)
        {
            let admitted = admitted(worker, &p.key, p.progress);
            store.apply_source_progress(group, &p.key, &admitted)?;
        }
    }
    Ok(())
}

/// What a beat is answered with: the sources assigned to its worker, each with where it resumes, and the tables.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Answered {
    pub(crate) assignments: Vec<Assignment>,
    pub(crate) tables: Vec<TableKey>,
}

impl Answered {
    fn of(assigned: Vec<(AssignmentKey, Option<String>)>) -> Answered {
        let mut answered = Answered::default();
        for (key, cursor) in assigned {
            match key.kind {
                AssignmentKind::Source => answered.assignments.push(Assignment {
                    key: SourceKey {
                        source: key.name,
                        place: key.place,
                    },
                    cursor,
                }),
                AssignmentKind::Table => answered.tables.push(TableKey {
                    destination: key.name,
                    place: key.place,
                }),
            }
        }
        answered
    }
}

/// [`Assignments::beat`]'s work against the store, after its progress has been saved: every assignment the beat's
/// worker keeps or takes, each with the cursor a source resumes from.
fn settle(
    workers: &Workers,
    landing: &RwLock<()>,
    store: &Store,
    beat: &mut Beat<'_>,
    clock: Clock,
) -> Result<Vec<(AssignmentKey, Option<String>)>, StoreError> {
    let (worker, group) = (beat.worker, beat.group);
    if beat.stopping {
        return Ok(Vec::new());
    }

    let mut assigned = Vec::new();
    let mut free = Vec::new();
    let listed: BTreeSet<AssignmentKey> = (beat.runs.iter().map(AssignmentKey::from))
        .chain(beat.tables.iter().map(AssignmentKey::from))
        .collect();
    for key in listed {
        match store.assignment(group, &key)? {
            Some(assignment) if assignment.worker == worker => assigned.push((key, assignment.cursor)),
            Some(assignment) if workers.reading(&assignment.worker, group, &key, clock) => {}
            assignment => free.push((key, assignment.map(|h| h.worker))),
        }
    }
    // After every assignment this worker keeps, so the count it is compared by is what it already has.
    for (key, from) in free {
        let fewer = workers.heard.iter().any(|(other, w)| {
            other != worker && workers.reading(other, group, &key, clock) && w.answered.len() < assigned.len()
        });
        if !fewer {
            // Held alone, so that the former worker's progress is not being recorded while the source moves. Otherwise
            // the new worker could get a cursor from before that progress.
            let _landing = landing.write();
            let cursor = store.assign(group, &key, worker)?;
            let kind = key.kind.as_str();
            let moved = match key.kind {
                AssignmentKind::Source => {
                    "another worker took over this source and will resume reading from the last saved position"
                }
                AssignmentKind::Table => "another worker took over maintenance for this table",
            };
            match &from {
                Some(from) if from != worker => tracing::info!(
                    name: "assignment_moved", target: "heartbeats",
                    kind,
                    name = %key.name,
                    %group,
                    %from,
                    to = %worker,
                    "{moved}"
                ),
                Some(_) => {}
                None => tracing::info!(
                    name: "assignment_granted", target: "heartbeats",
                    kind,
                    name = %key.name,
                    %group,
                    %worker,
                    "a worker was assigned a source to read or a table to maintain"
                ),
            }
            assigned.push((key, cursor));
        }
    }
    Ok(assigned)
}

/// `progress` without what is over the limits a ledger keeps. What is dropped is read again by the next assigned
/// worker: duplicates, never lost rows.
fn admitted(worker: &str, key: &SourceKey, mut progress: Progress) -> Progress {
    let (cursor_refused, refused) = progress.admit();
    if cursor_refused {
        tracing::warn!(
            name: "progress_refused", target: "heartbeats",
            subject = %worker,
            source = %key.source,
            "a cursor longer than {MAX_CURSOR} bytes was refused, so the source resumes from the one before it"
        );
    }
    if refused > 0 {
        tracing::warn!(
            name: "progress_refused", target: "heartbeats",
            subject = %worker,
            source = %key.source,
            refused,
            "ledger entries over {MAX_LEDGER_ITEM} bytes of item or {MAX_LEDGER_ENTRY} of entry were refused, so \
             their items are read again by the next worker"
        );
    }
    progress
}

/// A store on disk whose assignments table is gone, so every read or write of an assignment fails.
#[cfg(test)]
pub(crate) fn store_without_assignments(label: &str) -> super::store::Store {
    let dir = std::env::temp_dir().join(format!("smeltr-assignments-{label}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("leader.db");
    let _ = std::fs::remove_file(&db);
    let store = super::store::Store::open(&db, &dir.join("sealing.key")).unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TABLE assignments")
        .unwrap();
    store
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::heartbeat::LedgerEntry;
    use crate::leader::store::Store;

    const BEAT: Duration = Duration::from_secs(5);

    fn store(label: &str) -> Store {
        let key = std::env::temp_dir().join(format!("smeltr-assignments-{}-{label}", std::process::id()));
        Store::open(Path::new(":memory:"), &key.join("sealing.key")).unwrap()
    }

    fn key(source: &str) -> SourceKey {
        SourceKey {
            source: source.to_string(),
            place: format!("bucket/{source}"),
        }
    }

    /// A leader long up, at `secs` past `base`.
    fn at(base: Instant, secs: u64) -> Clock {
        Clock {
            now: base + Duration::from_secs(secs),
            up_for: Duration::from_secs(3600 + secs),
            grace: 3 * BEAT,
        }
    }

    fn beat(
        assignments: &Assignments,
        s: &Store,
        worker: &str,
        group: &str,
        runs: Vec<SourceKey>,
        progress: Vec<SourceProgress>,
        clock: Clock,
    ) -> Vec<Assignment> {
        let beat = Beat {
            worker,
            group,
            runs,
            tables: Vec::new(),
            progress,
            stopping: false,
        };
        assignments.beat(s, beat, clock).unwrap().assignments
    }

    /// Progress is forgotten only for a source no kept bundle reads and no live worker lists, and never while the
    /// leader is young enough that a worker it has not heard from yet may still be reading.
    #[test]
    fn only_progress_nothing_reads_is_forgotten() {
        let (assignments, s, t) = (Assignments::default(), store("forget-unread"), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("listed")], Vec::new(), at(t, 0));
        for source in ["read", "unread"] {
            s.assign("g", &AssignmentKey::from(&key(source)), "w9").unwrap();
        }
        let read = HashSet::from([("g".to_string(), key("read"))]);
        let young = Clock {
            up_for: FORGET_AFTER_UP,
            ..at(t, 1)
        };

        assert!(assignments.forget_unread(&s, &read, young).unwrap().is_empty());
        let forgotten = assignments.forget_unread(&s, &read, at(t, 1)).unwrap();
        assert_eq!(
            forgotten.iter().map(|(_, key)| key.name.as_str()).collect::<Vec<_>>(),
            ["unread"]
        );
        assert_eq!(s.assignment("g", &AssignmentKey::from(&key("unread"))).unwrap(), None);
        assert!(s.assignment("g", &AssignmentKey::from(&key("read"))).unwrap().is_some());

        // Once w1 has been silent past the grace period, what only it listed is forgotten too.
        let late = assignments.forget_unread(&s, &read, at(t, 60)).unwrap();
        assert_eq!(
            late.iter().map(|(_, key)| key.name.as_str()).collect::<Vec<_>>(),
            ["listed"]
        );
    }

    /// How long a test waits for progress to be recorded.
    const LANDS_WITHIN: Duration = Duration::from_secs(10);

    /// How long a test watches for progress that must not be recorded.
    const STAYS_UNLANDED_FOR: Duration = Duration::from_millis(300);

    /// A beat's progress is recorded while another beat settles, and none is recorded while the forget pass runs.
    #[test]
    fn progress_lands_beside_other_beats_and_never_during_a_forget() {
        let (s, assignments, t) = (store("landing"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let kept = || {
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor
        };
        let lands = |c: &str| {
            let deadline = Instant::now() + LANDS_WITHIN;
            while kept().as_deref() != Some(c) {
                assert!(Instant::now() < deadline, "progress {c} did not land");
                std::thread::yield_now();
            }
        };
        std::thread::scope(|threads| {
            let settling = assignments.workers.lock();
            let landing = threads.spawn(|| {
                beat(
                    &assignments,
                    &s,
                    "w1",
                    "g",
                    Vec::new(),
                    reported("a", cursor("5")),
                    at(t, 1),
                )
            });
            lands("5");
            drop(settling);
            landing.join().unwrap();

            let forgetting = assignments.landing.write();
            let waiting = threads.spawn(|| {
                beat(
                    &assignments,
                    &s,
                    "w1",
                    "g",
                    Vec::new(),
                    reported("a", cursor("6")),
                    at(t, 2),
                )
            });
            std::thread::sleep(STAYS_UNLANDED_FOR);
            assert_eq!(kept().as_deref(), Some("5"), "progress was recorded during a forget");
            drop(forgetting);
            waiting.join().unwrap();
            lands("6");
        });
    }

    /// A source waits to move until the progress being recorded for it is, and its next worker resumes from that.
    #[test]
    fn a_source_moves_only_once_its_progress_is_recorded() {
        let (s, assignments, t) = (store("takeover"), Assignments::default(), Instant::now());
        let a = key("a");
        let entry = LedgerEntry {
            item: "x".to_string(),
            entry: "e".to_string(),
        };
        let last = Progress {
            added: vec![entry.clone()],
            ..cursor("7")
        };
        beat(&assignments, &s, "w1", "g", vec![a.clone()], Vec::new(), at(t, 0));
        std::thread::scope(|threads| {
            // w1's beat has found the source is its own, and its progress is not recorded yet.
            let recording = assignments.landing.read();
            let taking = threads.spawn(|| beat(&assignments, &s, "w2", "g", vec![a.clone()], Vec::new(), at(t, 60)));
            std::thread::sleep(STAYS_UNLANDED_FOR);
            let held = s.assignment("g", &AssignmentKey::from(&a)).unwrap().unwrap();
            assert_eq!(
                held.worker, "w1",
                "the source moved while its progress was being recorded"
            );
            s.apply_source_progress("g", &a, &last).unwrap();
            drop(recording);

            let taken = taking.join().unwrap();
            assert_eq!(assigned(&taken), ["a"]);
            assert_eq!(taken[0].cursor.as_deref(), Some("7"));
        });
        assert_eq!(s.ledger_page("g", &a, None, 10).unwrap(), [entry]);
    }

    /// How long workers beat side by side in a test that looks for a deadlock.
    const BEATS_FOR: Duration = Duration::from_secs(1);

    /// Beats that record progress, sources that move and the forget pass never wait on each other forever.
    #[test]
    fn beats_takeovers_and_forgetting_never_deadlock() {
        const WORKERS: u64 = 8;
        const SOURCES: usize = 8;
        const GRACE: Duration = Duration::from_millis(5);
        let leader = Arc::new((Assignments::default(), store("deadlock")));
        let started = Instant::now();
        let clock = || Clock {
            now: Instant::now(),
            up_for: 2 * FORGET_AFTER_UP,
            grace: GRACE,
        };
        let (finished, finishes) = std::sync::mpsc::channel();
        for w in 0..WORKERS {
            let (leader, finished) = (leader.clone(), finished.clone());
            std::thread::spawn(move || {
                let (assignments, s) = &*leader;
                let runs: Vec<SourceKey> = (0..SOURCES).map(|i| key(&format!("s{i}"))).collect();
                let (worker, mut had, mut taken) = (format!("w{w}"), Vec::new(), 0);
                while started.elapsed() < BEATS_FOR {
                    let progress = had
                        .iter()
                        .flat_map(|source: &String| reported(source, cursor("1")))
                        .collect();
                    let has = assigned(&beat(assignments, s, &worker, "g", runs.clone(), progress, clock()));
                    taken += has.iter().filter(|source| !had.contains(source)).count();
                    had = has;
                    // Long enough for a worker with sources to pass the grace period, so its sources move.
                    std::thread::sleep(if had.is_empty() { GRACE / 5 } else { 2 * GRACE });
                }
                finished.send(taken).unwrap();
            });
        }
        std::thread::spawn(move || {
            let (assignments, s) = &*leader;
            while started.elapsed() < BEATS_FOR {
                assignments.forget_unread(s, &HashSet::new(), clock()).unwrap();
            }
            finished.send(0).unwrap();
        });
        // Every worker, and the forget pass.
        let taken: usize = (0..=WORKERS)
            .map(|_| finishes.recv_timeout(LANDS_WITHIN).expect("a deadlock"))
            .sum();
        assert!(taken > SOURCES, "no source moved, so nothing was tested");
    }

    fn assigned(assignments: &[Assignment]) -> Vec<String> {
        assignments.iter().map(|h| h.key.source.clone()).collect()
    }

    fn cursor(c: &str) -> Progress {
        Progress {
            cursor: Some(c.to_string()),
            ..Progress::default()
        }
    }

    fn reported(source: &str, progress: Progress) -> Vec<SourceProgress> {
        vec![SourceProgress {
            key: key(source),
            progress,
        }]
    }

    #[test]
    fn a_lone_worker_is_assigned_every_source_it_runs() {
        let (s, assignments, t) = (store("lone"), Assignments::default(), Instant::now());
        let answer = beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a"), key("b")],
            Vec::new(),
            at(t, 0),
        );
        assert_eq!(assigned(&answer), ["a", "b"]);
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .worker,
            "w1"
        );
        // Sticky: the next beat answers the same.
        let again = beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a"), key("b")],
            Vec::new(),
            at(t, 5),
        );
        assert_eq!(assigned(&again), ["a", "b"]);
    }

    /// Assignments are sticky, so what is spread is what comes free: here, everything a silent worker had.
    #[test]
    fn two_workers_share_what_comes_free_between_them() {
        let (s, assignments, t) = (store("spread"), Assignments::default(), Instant::now());
        let runs = || vec![key("a"), key("b"), key("c"), key("d")];
        assert_eq!(beat(&assignments, &s, "w1", "g", runs(), Vec::new(), at(t, 0)).len(), 4);
        assert!(beat(&assignments, &s, "w2", "g", runs(), Vec::new(), at(t, 1)).is_empty());
        assert!(beat(&assignments, &s, "w3", "g", runs(), Vec::new(), at(t, 1)).is_empty());
        let (mut two, mut three) = (Vec::new(), Vec::new());
        for secs in [16, 21, 26] {
            two = beat(&assignments, &s, "w2", "g", runs(), Vec::new(), at(t, secs));
            three = beat(&assignments, &s, "w3", "g", runs(), Vec::new(), at(t, secs + 1));
        }
        assert_eq!(
            (two.len(), three.len()),
            (2, 2),
            "{:?} / {:?}",
            assigned(&two),
            assigned(&three)
        );
        let mut all = [assigned(&two), assigned(&three)].concat();
        all.sort();
        assert_eq!(all, ["a", "b", "c", "d"]);
    }

    /// The map shows an assigned worker by what it was last answered with, dated by when it beat; one this young leader
    /// has not heard yet, until it is gone.
    #[test]
    fn an_assigned_worker_is_seen_by_its_last_answer() {
        let (s, assignments, t) = (store("seen"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert_eq!(
            assignments.seen("w1", "g", &key("a"), at(t, 4)),
            Some(Seen::Answered(Duration::from_secs(4)))
        );
        assert_eq!(assignments.seen("w1", "h", &key("a"), at(t, 4)), None, "another group");
        assert_eq!(
            assignments.seen("w1", "g", &key("b"), at(t, 4)),
            None,
            "not answered with it"
        );

        let young = Clock {
            up_for: Duration::from_secs(1),
            ..at(t, 4)
        };
        assert_eq!(assignments.seen("w9", "g", &key("a"), young), Some(Seen::Unheard));
        assert_eq!(
            assignments.seen("w9", "g", &key("a"), at(t, 4)),
            None,
            "unheard past the grace period"
        );
        assignments.forget("w9");
        assert_eq!(assignments.seen("w9", "g", &key("a"), young), None, "forgotten");
    }

    #[test]
    fn another_group_is_another_reader() {
        let (s, assignments, t) = (store("groups"), Assignments::default(), Instant::now());
        assert_eq!(
            assigned(&beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0))),
            ["a"]
        );
        assert_eq!(
            assigned(&beat(&assignments, &s, "w2", "h", vec![key("a")], Vec::new(), at(t, 1))),
            ["a"]
        );
    }

    #[test]
    fn a_source_moves_once_its_worker_is_silent_past_the_grace() {
        let (s, assignments, t) = (store("silent"), Assignments::default(), Instant::now());
        beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("7")),
            at(t, 0),
        );
        beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("8")),
            at(t, 1),
        );
        assert!(beat(&assignments, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 2)).is_empty());
        // Within the grace period of w1's last beat, w2 still waits.
        assert!(beat(&assignments, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 16)).is_empty());
        let taken = beat(&assignments, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 17));
        assert_eq!(assigned(&taken), ["a"]);
        assert_eq!(
            taken[0].cursor.as_deref(),
            Some("8"),
            "the new worker resumes where the old one stopped"
        );
        // The old assigned worker, back, finds it gone.
        assert!(beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 18)).is_empty());
    }

    /// A redeploy or a runtime restart can leave a beat or two listing nothing; the source waits for its assigned
    /// worker.
    #[test]
    fn an_assigned_worker_keeps_a_source_it_stops_listing_for_the_grace() {
        let (s, assignments, t) = (store("unlisted"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        beat(&assignments, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 5));
        assert!(beat(&assignments, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 6)).is_empty());
        beat(&assignments, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 10));
        assert!(beat(&assignments, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 15)).is_empty());
        assert_eq!(
            assigned(&beat(
                &assignments,
                &s,
                "w2",
                "g",
                vec![key("a")],
                Vec::new(),
                at(t, 16)
            )),
            ["a"]
        );
    }

    /// An assigned worker listing it again within the grace period still has it.
    #[test]
    fn an_assigned_worker_that_lists_a_source_again_keeps_it() {
        let (s, assignments, t) = (store("relisted"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert!(beat(&assignments, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 5)).is_empty());
        assert_eq!(
            assigned(&beat(
                &assignments,
                &s,
                "w1",
                "g",
                vec![key("a")],
                Vec::new(),
                at(t, 10)
            )),
            ["a"]
        );
    }

    /// A worker between two runtimes lists nothing, and still carries what the last one delivered.
    #[test]
    fn progress_from_the_assigned_worker_counts_when_its_beat_lists_nothing() {
        let (s, assignments, t) = (store("between"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let answer = beat(
            &assignments,
            &s,
            "w1",
            "g",
            Vec::new(),
            reported("a", cursor("5")),
            at(t, 5),
        );
        assert!(answer.is_empty(), "only what it lists is answered");
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor
                .as_deref(),
            Some("5")
        );
        let back = beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 10));
        assert_eq!(back[0].cursor.as_deref(), Some("5"));
    }

    /// A stopping worker's last progress is recorded, and its source goes to the next worker at once.
    #[test]
    fn a_stopping_worker_records_its_progress_and_frees_its_sources() {
        let (s, assignments, t) = (store("stopping"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert!(
            beat(
                &assignments,
                &s,
                "w2",
                "g",
                vec![key("a"), key("b")],
                Vec::new(),
                at(t, 1)
            )
            .len()
                == 1
        );
        let last = Beat {
            worker: "w1",
            group: "g",
            runs: vec![key("a"), key("c")],
            tables: Vec::new(),
            progress: reported("a", cursor("9")),
            stopping: true,
        };
        assert!(
            assignments.beat(&s, last, at(t, 2)).unwrap() == Answered::default(),
            "a stopping worker is assigned nothing"
        );
        assert_eq!(s.assignment("g", &AssignmentKey::from(&key("c"))).unwrap(), None);
        let taken = beat(
            &assignments,
            &s,
            "w2",
            "g",
            vec![key("a"), key("b")],
            Vec::new(),
            at(t, 3),
        );
        assert_eq!(assigned(&taken), ["b", "a"]);
        assert_eq!(taken[1].cursor.as_deref(), Some("9"));
    }

    /// A table's assignment goes to one worker of the group, separately from a source's assignment of the same name
    /// and place, and is answered as a table.
    #[test]
    fn a_table_is_assigned_to_one_worker_apart_from_a_source_of_its_name() {
        let (s, assignments, t) = (store("tables"), Assignments::default(), Instant::now());
        let table = TableKey {
            destination: "a".to_string(),
            place: "bucket/a".to_string(),
        };
        let beat = |worker, secs| {
            let beat = Beat {
                worker,
                group: "g",
                runs: vec![key("a")],
                tables: vec![table.clone()],
                progress: Vec::new(),
                stopping: false,
            };
            assignments.beat(&s, beat, at(t, secs)).unwrap()
        };
        let first = beat("w1", 0);
        assert_eq!(assigned(&first.assignments), ["a"]);
        assert_eq!(first.tables, std::slice::from_ref(&table));
        assert_eq!(beat("w2", 1), Answered::default());
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&table)).unwrap().unwrap().worker,
            "w1"
        );
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .worker,
            "w1"
        );
    }

    /// A beat the store cannot settle is an error, so the heartbeat fails and the worker sends its progress again.
    #[test]
    fn a_store_that_cannot_be_read_fails_the_beat() {
        let s = store_without_assignments("broken");
        let broken = Beat {
            worker: "w1",
            group: "g",
            runs: vec![key("a")],
            tables: Vec::new(),
            progress: reported("a", cursor("1")),
            stopping: false,
        };
        assert!(Assignments::default().beat(&s, broken, at(Instant::now(), 0)).is_err());
    }

    #[test]
    fn a_restarted_leader_counts_the_stored_worker_as_live_for_the_grace() {
        let (s, t) = (store("restart"), Instant::now());
        beat(
            &Assignments::default(),
            &s,
            "w1",
            "g",
            vec![key("a")],
            Vec::new(),
            at(t, 0),
        );

        let restarted = Assignments::default();
        let young = |secs| Clock {
            now: t + Duration::from_secs(100 + secs),
            up_for: Duration::from_secs(secs),
            grace: 3 * BEAT,
        };
        assert!(beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(1)).is_empty());
        assert!(beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(15)).is_empty());
        assert_eq!(
            assigned(&beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(16))),
            ["a"]
        );
    }

    #[test]
    fn a_forgotten_worker_frees_its_sources_at_once() {
        let (s, t) = (store("forgotten"), Instant::now());
        beat(
            &Assignments::default(),
            &s,
            "w1",
            "g",
            vec![key("a")],
            Vec::new(),
            at(t, 0),
        );
        let restarted = Assignments::default();
        let young = Clock {
            now: t + Duration::from_secs(100),
            up_for: Duration::from_secs(1),
            grace: 3 * BEAT,
        };
        restarted.forget("w1");
        assert_eq!(
            assigned(&beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young)),
            ["a"]
        );
    }

    #[test]
    fn progress_counts_only_from_the_assigned_worker() {
        let (s, assignments, t) = (store("progress"), Assignments::default(), Instant::now());
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let late = Progress {
            cursor: Some("99".to_string()),
            added: vec![LedgerEntry {
                item: "x".to_string(),
                entry: "e".to_string(),
            }],
            removed: Vec::new(),
        };
        beat(
            &assignments,
            &s,
            "w2",
            "g",
            vec![key("a")],
            reported("a", late),
            at(t, 1),
        );
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor,
            None
        );
        assert!(s.ledger_page("g", &key("a"), None, 1).unwrap().is_empty());

        let answer = beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("3")),
            at(t, 2),
        );
        assert_eq!(answer[0].cursor.as_deref(), Some("3"));
        assert_eq!(
            s.assignment("g", &AssignmentKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor
                .as_deref(),
            Some("3")
        );
    }

    #[test]
    fn progress_over_the_limits_is_dropped_and_the_rest_kept() {
        let (s, assignments, t) = (store("limits"), Assignments::default(), Instant::now());
        // Progress counts from a beat after the one that grants the assignment.
        beat(&assignments, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("1")),
            at(t, 1),
        );
        let entry = |item: String, entry: String| LedgerEntry { item, entry };
        let over = Progress {
            cursor: Some("c".repeat(MAX_CURSOR + 1)),
            added: vec![
                entry("fits".to_string(), "e".repeat(MAX_LEDGER_ENTRY)),
                entry("i".repeat(MAX_LEDGER_ITEM + 1), "e".to_string()),
                entry("long".to_string(), "e".repeat(MAX_LEDGER_ENTRY + 1)),
            ],
            removed: Vec::new(),
        };
        let answer = beat(
            &assignments,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", over),
            at(t, 2),
        );
        assert_eq!(
            answer[0].cursor.as_deref(),
            Some("1"),
            "the cursor before the refused one stands"
        );
        let page = s.ledger_page("g", &key("a"), None, 10).unwrap();
        assert_eq!(page.iter().map(|e| e.item.as_str()).collect::<Vec<_>>(), ["fits"]);
    }
}
