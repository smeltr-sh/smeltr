//! Who reads each single-worker source, and who maintains each table a destination writes: one live worker of the
//! group, for as long as it stays live. A source's hold carries where its reading resumes; a table's carries nothing.
//!
//! Every worker of a group runs the same bundle, so each lists the same single-worker sources, and the tables it has
//! open, on its heartbeat. On each beat the leader settles that worker's share: a hold it already has stays with it,
//! a hold another live worker has stays with that one, and a free hold goes to whichever worker listing it holds
//! fewest. Who holds what is kept in `leader.db` (`holds`), so a restart keeps every hold where it was. Who is live
//! and what each lists is only in memory, rebuilt by the next round of beats.
//!
//! A holder is live while it has beaten, and listed the source or table, within the hold time. So a redeploy that runs
//! nothing for less than the hold time keeps its holds. Past that:
//! - The hold is free, and the next worker to beat that lists it takes it. A source resumes from the last progress
//!   stored.
//! - A holder that was only slow reads on until its next answer leaves the source out. That is duplicates, never lost
//!   rows.
//! - A table that the slow holder and the next both maintain meanwhile is maintained twice, and that is safe:
//!   - An Iceberg expiry commits only on the table as it read it.
//!   - A Delta log cleanup deletes only entries older than the table's log retention.
//!   - Orphan-file removal deletes only files the table no longer uses.
//!   - Compaction commits only on the files as it read them.
//!
//! A beat that says the worker is stopping has its progress kept, then frees every hold it had.
//!
//! ```mermaid
//! flowchart LR
//!   B[beat from W: sources it runs, progress] --> A[progress kept for every source the store names W holder of]
//!   A --> S{stored holder}
//!   S -- W --> H[W holds it]
//!   S -- another worker, heard and listing it within the hold time --> N[W does not]
//!   S -- none, or one past the hold time --> F{a live worker listing it holds fewer?}
//!   F -- no --> G[give it to W] --> H
//!   F -- yes --> L[left for that worker's beat]
//!   H --> P[answered with its cursor]
//! ```

use crate::sync::{Mutex, RwLock};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::heartbeat::{
    Hold, HoldKey, HoldKind, MAX_CURSOR, MAX_LEDGER_ENTRY, MAX_LEDGER_ITEM, SourceKey, SourceProgress, TableKey,
};
use crate::io::Progress;

use super::store::{Store, StoreError};

/// Who each worker is and what it last said, and which holds it was last answered with.
#[derive(Default)]
pub struct Holds {
    workers: Mutex<Workers>,
    /// A lock held shared while a beat's progress is recorded and alone while [`Holds::forget_unread`] forgets: beats
    /// record their progress side by side, outside the lock on `workers`, and none is recorded for a source while it
    /// is being forgotten.
    landing: RwLock<()>,
}

#[derive(Default)]
struct Workers {
    heard: HashMap<String, Heard>,
    /// Workers forgotten, revoked or stopped since this leader started. Only asked while the leader is younger than
    /// the hold time, when a stored holder it has not heard from yet still counts as live; one of these is not.
    gone: HashSet<String>,
}

struct Heard {
    group: String,
    at: Instant,
    /// When this worker last listed each source or table, within the hold time. A holder keeps one it stops listing
    /// for that long, so a redeploy or a runtime restart between two beats does not free its holds.
    listed: HashMap<HoldKey, Instant>,
    /// The holds this worker was last answered with.
    answered: Vec<HoldKey>,
}

/// What this leader has heard from a stored holder ([`Holds::seen`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    /// Answered with the hold, this long ago.
    Answered(Duration),
    /// Not heard from since this leader started.
    Unheard,
}

/// What one heartbeat says about single-worker sources and the tables it writes.
pub(crate) struct Beat<'a> {
    pub(crate) worker: &'a str,
    pub(crate) group: &'a str,
    /// Every single-worker source the worker's deployment runs: the ones it may be given.
    pub(crate) runs: Vec<SourceKey>,
    /// Every table the worker's deployment writes and may maintain: the ones it may be given.
    pub(crate) tables: Vec<TableKey>,
    pub(crate) progress: Vec<SourceProgress>,
    /// The worker is going. Its progress is recorded, it is given nothing, and what it held is free.
    pub(crate) stopping: bool,
}

/// How long a leader is up before it forgets progress: longer than any worker's heartbeat interval.
const FORGET_AFTER_UP: Duration = Duration::from_secs(3600);

/// The times one beat is judged by.
#[derive(Clone, Copy, Debug)]
pub struct Clock {
    now: Instant,
    /// How long this leader has been up. A holder it has not heard from yet counts as live until the hold time has
    /// passed since it started, so a restart never gives a source to a second worker while its holder still reads.
    up_for: Duration,
    /// How long a holder may go unheard, or not list a source, before the source is free.
    hold_time: Duration,
}

impl Clock {
    /// Now, for a leader up for `up_for`, holding a source for three heartbeat intervals: two missed beats are
    /// a slow worker, three are a gone one.
    pub fn at(up_for: Duration) -> Clock {
        Clock {
            now: Instant::now(),
            up_for,
            hold_time: 3 * crate::startup_config::leader_heartbeat_interval(),
        }
    }

    fn within(&self, at: Instant) -> bool {
        self.now.saturating_duration_since(at) <= self.hold_time
    }

    fn young(&self) -> bool {
        self.up_for <= self.hold_time
    }
}

impl Workers {
    /// Whether `holder` still holds `key` in `group`: heard within the hold time, and listed it within the hold
    /// time.
    fn reading(&self, holder: &str, group: &str, key: &HoldKey, clock: Clock) -> bool {
        match self.heard.get(holder) {
            Some(w) => w.group == group && clock.within(w.at) && w.listed.get(key).is_some_and(|&at| clock.within(at)),
            None => clock.young() && !self.gone.contains(holder),
        }
    }
}

impl Holds {
    /// Records the progress `beat` reports for every source the store names its worker the holder of, settles
    /// which of the sources it runs and the tables it writes it holds, and answers those, each source with where it
    /// resumes. Progress for a source it does not hold is a former holder's late report and is dropped.
    ///
    /// An error is a beat whose progress may not all be recorded: the worker sends it again on its next beat.
    ///
    /// Records the progress first, and beats record theirs side by side. The rest is serialised across workers, so two
    /// beats never both take one free source. Blocking: it reads and writes the store, the rest under the lock every
    /// other call here takes.
    pub(crate) fn beat(&self, store: &Store, mut beat: Beat<'_>, clock: Clock) -> Result<Answered, StoreError> {
        {
            let _landing = self.landing.read();
            land(store, beat.worker, beat.group, std::mem::take(&mut beat.progress))?;
        }
        let mut workers = self.workers.lock();
        if !clock.young() {
            workers.gone.clear();
        }
        let answered = settle(&workers, store, &mut beat, clock)?;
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
        let listed = runs.iter().map(HoldKey::from).chain(tables.iter().map(HoldKey::from));
        heard.listed.extend(listed.map(|key| (key, clock.now)));
        heard.answered = answered.iter().map(|(key, _)| key.clone()).collect();
        tracing::trace!(
            name: "holds_settled", target: "heartbeats",
            %worker,
            %group,
            holds = answered.len(),
            "the leader settled the holds a heartbeat listed"
        );
        Ok(Answered::of(answered))
    }

    /// The group `worker` holds `key` in, by its last answer. The store still has the last word: a hold can move
    /// while its former holder is silent. Blocking: it waits on any beat in progress.
    pub(crate) fn held_in(&self, worker: &str, key: &SourceKey) -> Option<String> {
        let workers = self.workers.lock();
        let heard = workers.heard.get(worker)?;
        heard
            .answered
            .iter()
            .any(|h| *h == HoldKey::from(key))
            .then(|| heard.group.clone())
    }

    /// The worker of `group` whose last answer gave it the source named `source`. Blocking: it waits on any beat in
    /// progress.
    pub(crate) fn holder(&self, group: &str, source: &str) -> Option<String> {
        let workers = self.workers.lock();
        workers
            .heard
            .iter()
            .find(|(_, heard)| {
                heard.group == group
                    && heard
                        .answered
                        .iter()
                        .any(|h| h.kind == HoldKind::Source && h.name == source)
            })
            .map(|(worker, _)| worker.clone())
    }

    /// How the map may show `worker` as the holder of `key` in `group`, a hold the store keeps: `Answered` when its
    /// last answer named that hold, with how long ago it was heard; `Unheard` when this leader has not heard from it
    /// yet and is young enough that it still counts as live. `None` otherwise: the hold is at a place its source no
    /// longer reads, or its holder is gone. Blocking: it waits on any beat in progress.
    pub fn seen(&self, worker: &str, group: &str, key: &SourceKey, clock: Clock) -> Option<Seen> {
        let workers = self.workers.lock();
        match workers.heard.get(worker) {
            Some(heard) => (heard.group == group && heard.answered.iter().any(|h| *h == HoldKey::from(key)))
                .then(|| Seen::Answered(clock.now.saturating_duration_since(heard.at))),
            None => (clock.young() && !workers.gone.contains(worker)).then_some(Seen::Unheard),
        }
    }

    /// Drops `worker`, forgotten or revoked, so the sources it held are free on the next beat that lists them
    /// rather than after the hold time. Blocking: it waits on any beat in progress.
    pub(crate) fn forget(&self, worker: &str) {
        let mut workers = self.workers.lock();
        workers.heard.remove(worker);
        workers.gone.insert(worker.to_string());
    }

    /// Forgets the hold and progress of every source the store keeps that is not in `read`, and the hold of every
    /// table, that no worker heard within its hold time listed: nothing reads or writes it, so nothing would resume
    /// from it. Returns what was forgotten, by group.
    ///
    /// Nothing until the leader has been up for [`FORGET_AFTER_UP`], since a worker it has not heard from yet may still
    /// be reading. No beat records progress while it runs, so none is recorded for a source being forgotten. Blocking.
    pub(crate) fn forget_unread(
        &self,
        store: &Store,
        read: &HashSet<(String, SourceKey)>,
        clock: Clock,
    ) -> Result<Vec<(String, HoldKey)>, StoreError> {
        let _landing = self.landing.write();
        let workers = self.workers.lock();
        if clock.up_for <= clock.hold_time.max(FORGET_AFTER_UP) {
            return Ok(Vec::new());
        }
        let _pass = tracing::trace_span!(target: "heartbeats", "a background pass", task = "forget progress of sources nothing reads").entered();
        let listed = |group: &str, key: &HoldKey| {
            workers.heard.values().any(|w| {
                w.group == group && clock.within(w.at) && w.listed.get(key).is_some_and(|&at| clock.within(at))
            })
        };
        let read = |group: &String, key: &HoldKey| {
            let source = SourceKey {
                source: key.name.clone(),
                place: key.place.clone(),
            };
            key.kind == HoldKind::Source && read.contains(&(group.clone(), source))
        };
        let mut forgotten = Vec::new();
        for (group, key) in store.held()? {
            if read(&group, &key) || listed(&group, &key) {
                continue;
            }
            store.forget(&group, &key)?;
            forgotten.push((group, key));
        }
        Ok(forgotten)
    }
}

/// Records `progress` from `worker` for every source the store names it the holder of in `group`. It runs before
/// anything is settled, and whether or not the beat lists the source: a worker between two runtimes lists nothing and
/// still carries what the last one delivered, which it counts as recorded once answered.
fn land(store: &Store, worker: &str, group: &str, progress: Vec<SourceProgress>) -> Result<(), StoreError> {
    for p in progress {
        if store
            .hold(group, &HoldKey::from(&p.key))?
            .is_some_and(|hold| hold.holder == worker)
        {
            let admitted = admitted(worker, &p.key, p.progress);
            store.apply_source_progress(group, &p.key, worker, &admitted)?;
        }
    }
    Ok(())
}

/// What a beat is answered with: the sources its worker holds, each with where it resumes, and the tables it holds.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Answered {
    pub(crate) holds: Vec<Hold>,
    pub(crate) tables: Vec<TableKey>,
}

impl Answered {
    fn of(held: Vec<(HoldKey, Option<String>)>) -> Answered {
        let mut answered = Answered::default();
        for (key, cursor) in held {
            match key.kind {
                HoldKind::Source => answered.holds.push(Hold {
                    key: SourceKey {
                        source: key.name,
                        place: key.place,
                    },
                    cursor,
                }),
                HoldKind::Table => answered.tables.push(TableKey {
                    destination: key.name,
                    place: key.place,
                }),
            }
        }
        answered
    }
}

/// [`Holds::beat`]'s work against the store, after its progress has been saved: every hold the beat's worker keeps or
/// takes, each with the cursor a source resumes from.
fn settle(
    workers: &Workers,
    store: &Store,
    beat: &mut Beat<'_>,
    clock: Clock,
) -> Result<Vec<(HoldKey, Option<String>)>, StoreError> {
    let (worker, group) = (beat.worker, beat.group);
    if beat.stopping {
        return Ok(Vec::new());
    }

    let mut held = Vec::new();
    let mut free = Vec::new();
    let listed: BTreeSet<HoldKey> = (beat.runs.iter().map(HoldKey::from))
        .chain(beat.tables.iter().map(HoldKey::from))
        .collect();
    for key in listed {
        match store.hold(group, &key)? {
            Some(hold) if hold.holder == worker => held.push((key, hold.cursor)),
            Some(hold) if workers.reading(&hold.holder, group, &key, clock) => {}
            hold => {
                let from = hold.as_ref().map(|h| h.holder.clone());
                free.push((key, from, hold.and_then(|h| h.cursor)));
            }
        }
    }
    // After every hold this worker keeps, so the count it is compared by is what it already holds.
    for (key, from, cursor) in free {
        let fewer = workers.heard.iter().any(|(other, w)| {
            other != worker && workers.reading(other, group, &key, clock) && w.answered.len() < held.len()
        });
        if !fewer {
            store.set_holder(group, &key, worker)?;
            let kind = key.kind.as_str();
            match &from {
                Some(from) if from != worker => tracing::info!(
                    name: "hold_moved", target: "heartbeats",
                    kind,
                    name = %key.name,
                    %group,
                    %from,
                    to = %worker,
                    "a hold moved to another worker, which resumes from the saved progress"
                ),
                Some(_) => {}
                None => tracing::info!(
                    name: "hold_granted", target: "heartbeats",
                    kind,
                    name = %key.name,
                    %group,
                    %worker,
                    "a worker was given a source to read or a table to maintain"
                ),
            }
            held.push((key, cursor));
        }
    }
    Ok(held)
}

/// `progress` without what is over the limits a ledger keeps. What is dropped is read again by the next holder:
/// duplicates, never lost rows.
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
             their items are read again by the next holder"
        );
    }
    progress
}

/// A store on disk whose holds table is gone, so every read or write of a hold fails.
#[cfg(test)]
pub(crate) fn store_without_holds(label: &str) -> super::store::Store {
    let dir = std::env::temp_dir().join(format!("smeltr-holds-{label}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("leader.db");
    let _ = std::fs::remove_file(&db);
    let store = super::store::Store::open(&db, &dir.join("sealing.key")).unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TABLE holds")
        .unwrap();
    store
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::heartbeat::LedgerEntry;
    use crate::leader::store::Store;

    const BEAT: Duration = Duration::from_secs(5);

    fn store(label: &str) -> Store {
        let key = std::env::temp_dir().join(format!("smeltr-holds-{}-{label}", std::process::id()));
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
            hold_time: 3 * BEAT,
        }
    }

    fn beat(
        holds: &Holds,
        s: &Store,
        worker: &str,
        group: &str,
        runs: Vec<SourceKey>,
        progress: Vec<SourceProgress>,
        clock: Clock,
    ) -> Vec<Hold> {
        let beat = Beat {
            worker,
            group,
            runs,
            tables: Vec::new(),
            progress,
            stopping: false,
        };
        holds.beat(s, beat, clock).unwrap().holds
    }

    /// Progress is forgotten only for a source no kept bundle reads and no live worker lists, and never while the
    /// leader is young enough that a worker it has not heard from yet may still be reading.
    #[test]
    fn only_progress_nothing_reads_is_forgotten() {
        let (holds, s, t) = (Holds::default(), store("forget-unread"), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("listed")], Vec::new(), at(t, 0));
        for source in ["read", "unread"] {
            s.set_holder("g", &HoldKey::from(&key(source)), "w9").unwrap();
        }
        let read = HashSet::from([("g".to_string(), key("read"))]);
        let young = Clock {
            up_for: FORGET_AFTER_UP,
            ..at(t, 1)
        };

        assert!(holds.forget_unread(&s, &read, young).unwrap().is_empty());
        let forgotten = holds.forget_unread(&s, &read, at(t, 1)).unwrap();
        assert_eq!(
            forgotten.iter().map(|(_, key)| key.name.as_str()).collect::<Vec<_>>(),
            ["unread"]
        );
        assert_eq!(s.hold("g", &HoldKey::from(&key("unread"))).unwrap(), None);
        assert!(s.hold("g", &HoldKey::from(&key("read"))).unwrap().is_some());

        // Once w1 has been silent past the hold time, what only it listed is forgotten too.
        let late = holds.forget_unread(&s, &read, at(t, 60)).unwrap();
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
        let (s, holds, t) = (store("landing"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let kept = || s.hold("g", &HoldKey::from(&key("a"))).unwrap().unwrap().cursor;
        let lands = |c: &str| {
            let deadline = Instant::now() + LANDS_WITHIN;
            while kept().as_deref() != Some(c) {
                assert!(Instant::now() < deadline, "progress {c} did not land");
                std::thread::yield_now();
            }
        };
        std::thread::scope(|threads| {
            let settling = holds.workers.lock();
            let landing =
                threads.spawn(|| beat(&holds, &s, "w1", "g", Vec::new(), reported("a", cursor("5")), at(t, 1)));
            lands("5");
            drop(settling);
            landing.join().unwrap();

            let forgetting = holds.landing.write();
            let waiting =
                threads.spawn(|| beat(&holds, &s, "w1", "g", Vec::new(), reported("a", cursor("6")), at(t, 2)));
            std::thread::sleep(STAYS_UNLANDED_FOR);
            assert_eq!(kept().as_deref(), Some("5"), "progress landed during a forget");
            drop(forgetting);
            waiting.join().unwrap();
            lands("6");
        });
    }

    fn held(holds: &[Hold]) -> Vec<String> {
        holds.iter().map(|h| h.key.source.clone()).collect()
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
    fn a_lone_worker_holds_every_source_it_runs() {
        let (s, holds, t) = (store("lone"), Holds::default(), Instant::now());
        let answer = beat(&holds, &s, "w1", "g", vec![key("a"), key("b")], Vec::new(), at(t, 0));
        assert_eq!(held(&answer), ["a", "b"]);
        assert_eq!(s.hold("g", &HoldKey::from(&key("a"))).unwrap().unwrap().holder, "w1");
        // Sticky: the next beat answers the same.
        let again = beat(&holds, &s, "w1", "g", vec![key("a"), key("b")], Vec::new(), at(t, 5));
        assert_eq!(held(&again), ["a", "b"]);
    }

    /// Holds are sticky, so what is spread is what comes free: here, everything a silent holder had.
    #[test]
    fn two_workers_share_what_comes_free_between_them() {
        let (s, holds, t) = (store("spread"), Holds::default(), Instant::now());
        let runs = || vec![key("a"), key("b"), key("c"), key("d")];
        assert_eq!(beat(&holds, &s, "w1", "g", runs(), Vec::new(), at(t, 0)).len(), 4);
        assert!(beat(&holds, &s, "w2", "g", runs(), Vec::new(), at(t, 1)).is_empty());
        assert!(beat(&holds, &s, "w3", "g", runs(), Vec::new(), at(t, 1)).is_empty());
        let (mut two, mut three) = (Vec::new(), Vec::new());
        for secs in [16, 21, 26] {
            two = beat(&holds, &s, "w2", "g", runs(), Vec::new(), at(t, secs));
            three = beat(&holds, &s, "w3", "g", runs(), Vec::new(), at(t, secs + 1));
        }
        assert_eq!(
            (two.len(), three.len()),
            (2, 2),
            "{:?} / {:?}",
            held(&two),
            held(&three)
        );
        let mut all = [held(&two), held(&three)].concat();
        all.sort();
        assert_eq!(all, ["a", "b", "c", "d"]);
    }

    /// The map shows a holder by what it was last answered with, dated by when it beat; one this young leader has
    /// not heard yet, until it is gone.
    #[test]
    fn a_holder_is_seen_by_its_last_answer() {
        let (s, holds, t) = (store("seen"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert_eq!(
            holds.seen("w1", "g", &key("a"), at(t, 4)),
            Some(Seen::Answered(Duration::from_secs(4)))
        );
        assert_eq!(holds.seen("w1", "h", &key("a"), at(t, 4)), None, "another group");
        assert_eq!(holds.seen("w1", "g", &key("b"), at(t, 4)), None, "not answered with it");

        let young = Clock {
            up_for: Duration::from_secs(1),
            ..at(t, 4)
        };
        assert_eq!(holds.seen("w9", "g", &key("a"), young), Some(Seen::Unheard));
        assert_eq!(
            holds.seen("w9", "g", &key("a"), at(t, 4)),
            None,
            "unheard past the hold time"
        );
        holds.forget("w9");
        assert_eq!(holds.seen("w9", "g", &key("a"), young), None, "forgotten");
    }

    #[test]
    fn another_group_is_another_reader() {
        let (s, holds, t) = (store("groups"), Holds::default(), Instant::now());
        assert_eq!(
            held(&beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0))),
            ["a"]
        );
        assert_eq!(
            held(&beat(&holds, &s, "w2", "h", vec![key("a")], Vec::new(), at(t, 1))),
            ["a"]
        );
    }

    #[test]
    fn a_source_moves_once_its_holder_is_silent_past_the_hold_time() {
        let (s, holds, t) = (store("silent"), Holds::default(), Instant::now());
        beat(
            &holds,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("7")),
            at(t, 0),
        );
        beat(
            &holds,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("8")),
            at(t, 1),
        );
        assert!(beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 2)).is_empty());
        // Within the hold time of w1's last beat, w2 still waits.
        assert!(beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 16)).is_empty());
        let taken = beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 17));
        assert_eq!(held(&taken), ["a"]);
        assert_eq!(
            taken[0].cursor.as_deref(),
            Some("8"),
            "the new holder resumes where the old one stopped"
        );
        // The old holder, back, finds it gone.
        assert!(beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 18)).is_empty());
    }

    /// A redeploy or a runtime restart can leave a beat or two listing nothing; the source waits for its holder.
    #[test]
    fn a_holder_keeps_a_source_it_stops_listing_for_the_hold_time() {
        let (s, holds, t) = (store("unlisted"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        beat(&holds, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 5));
        assert!(beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 6)).is_empty());
        beat(&holds, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 10));
        assert!(beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 15)).is_empty());
        assert_eq!(
            held(&beat(&holds, &s, "w2", "g", vec![key("a")], Vec::new(), at(t, 16))),
            ["a"]
        );
    }

    /// A holder listing it again within the hold time still has it.
    #[test]
    fn a_holder_that_lists_a_source_again_still_holds_it() {
        let (s, holds, t) = (store("relisted"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert!(beat(&holds, &s, "w1", "g", Vec::new(), Vec::new(), at(t, 5)).is_empty());
        assert_eq!(
            held(&beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 10))),
            ["a"]
        );
    }

    /// A worker between two runtimes lists nothing, and still carries what the last one delivered.
    #[test]
    fn progress_from_the_holder_counts_when_its_beat_lists_nothing() {
        let (s, holds, t) = (store("between"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let answer = beat(&holds, &s, "w1", "g", Vec::new(), reported("a", cursor("5")), at(t, 5));
        assert!(answer.is_empty(), "only what it lists is answered");
        assert_eq!(
            s.hold("g", &HoldKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor
                .as_deref(),
            Some("5")
        );
        let back = beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 10));
        assert_eq!(back[0].cursor.as_deref(), Some("5"));
    }

    /// A stopping holder's last progress lands, and its source goes to the next worker at once.
    #[test]
    fn a_stopping_holder_records_its_progress_and_frees_its_sources() {
        let (s, holds, t) = (store("stopping"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        assert!(beat(&holds, &s, "w2", "g", vec![key("a"), key("b")], Vec::new(), at(t, 1)).len() == 1);
        let last = Beat {
            worker: "w1",
            group: "g",
            runs: vec![key("a"), key("c")],
            tables: Vec::new(),
            progress: reported("a", cursor("9")),
            stopping: true,
        };
        assert!(
            holds.beat(&s, last, at(t, 2)).unwrap() == Answered::default(),
            "a stopping worker is given nothing"
        );
        assert_eq!(s.hold("g", &HoldKey::from(&key("c"))).unwrap(), None);
        let taken = beat(&holds, &s, "w2", "g", vec![key("a"), key("b")], Vec::new(), at(t, 3));
        assert_eq!(held(&taken), ["b", "a"]);
        assert_eq!(taken[1].cursor.as_deref(), Some("9"));
    }

    /// A table's hold goes to one worker of the group, apart from a source's of the same name and place, and is
    /// answered as a table.
    #[test]
    fn a_table_is_held_by_one_worker_apart_from_a_source_of_its_name() {
        let (s, holds, t) = (store("tables"), Holds::default(), Instant::now());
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
            holds.beat(&s, beat, at(t, secs)).unwrap()
        };
        let first = beat("w1", 0);
        assert_eq!(held(&first.holds), ["a"]);
        assert_eq!(first.tables, std::slice::from_ref(&table));
        assert_eq!(beat("w2", 1), Answered::default());
        assert_eq!(s.hold("g", &HoldKey::from(&table)).unwrap().unwrap().holder, "w1");
        assert_eq!(s.hold("g", &HoldKey::from(&key("a"))).unwrap().unwrap().holder, "w1");
    }

    /// A beat the store cannot settle is an error, so the heartbeat fails and the worker sends its progress again.
    #[test]
    fn a_store_that_cannot_be_read_fails_the_beat() {
        let s = store_without_holds("broken");
        let broken = Beat {
            worker: "w1",
            group: "g",
            runs: vec![key("a")],
            tables: Vec::new(),
            progress: reported("a", cursor("1")),
            stopping: false,
        };
        assert!(Holds::default().beat(&s, broken, at(Instant::now(), 0)).is_err());
    }

    #[test]
    fn a_restarted_leader_counts_the_stored_holder_as_live_for_the_hold_time() {
        let (s, t) = (store("restart"), Instant::now());
        beat(&Holds::default(), &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));

        let restarted = Holds::default();
        let young = |secs| Clock {
            now: t + Duration::from_secs(100 + secs),
            up_for: Duration::from_secs(secs),
            hold_time: 3 * BEAT,
        };
        assert!(beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(1)).is_empty());
        assert!(beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(15)).is_empty());
        assert_eq!(
            held(&beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young(16))),
            ["a"]
        );
    }

    #[test]
    fn a_forgotten_holder_frees_its_sources_at_once() {
        let (s, t) = (store("forgotten"), Instant::now());
        beat(&Holds::default(), &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let restarted = Holds::default();
        let young = Clock {
            now: t + Duration::from_secs(100),
            up_for: Duration::from_secs(1),
            hold_time: 3 * BEAT,
        };
        restarted.forget("w1");
        assert_eq!(
            held(&beat(&restarted, &s, "w2", "g", vec![key("a")], Vec::new(), young)),
            ["a"]
        );
    }

    #[test]
    fn progress_counts_only_from_the_holder() {
        let (s, holds, t) = (store("progress"), Holds::default(), Instant::now());
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        let late = Progress {
            cursor: Some("99".to_string()),
            added: vec![LedgerEntry {
                item: "x".to_string(),
                entry: "e".to_string(),
            }],
            removed: Vec::new(),
        };
        beat(&holds, &s, "w2", "g", vec![key("a")], reported("a", late), at(t, 1));
        assert_eq!(s.hold("g", &HoldKey::from(&key("a"))).unwrap().unwrap().cursor, None);
        assert!(s.ledger_page("g", &key("a"), None, 1).unwrap().is_empty());

        let answer = beat(
            &holds,
            &s,
            "w1",
            "g",
            vec![key("a")],
            reported("a", cursor("3")),
            at(t, 2),
        );
        assert_eq!(answer[0].cursor.as_deref(), Some("3"));
        assert_eq!(
            s.hold("g", &HoldKey::from(&key("a")))
                .unwrap()
                .unwrap()
                .cursor
                .as_deref(),
            Some("3")
        );
    }

    #[test]
    fn progress_over_the_limits_is_dropped_and_the_rest_kept() {
        let (s, holds, t) = (store("limits"), Holds::default(), Instant::now());
        // Progress counts from a beat after the one that grants the hold.
        beat(&holds, &s, "w1", "g", vec![key("a")], Vec::new(), at(t, 0));
        beat(
            &holds,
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
        let answer = beat(&holds, &s, "w1", "g", vec![key("a")], reported("a", over), at(t, 2));
        assert_eq!(
            answer[0].cursor.as_deref(),
            Some("1"),
            "the cursor before the refused one stands"
        );
        let page = s.ledger_page("g", &key("a"), None, 10).unwrap();
        assert_eq!(page.iter().map(|e| e.item.as_str()).collect::<Vec<_>>(), ["fits"]);
    }
}
