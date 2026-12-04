//! Capture sessions the leader is running: what was asked for, which workers have answered, and the records they
//! sent back.
//!
//! In memory only, like the registry beside it. A capture is something a person is watching happen; one interrupted
//! by a restart is one nobody is waiting on any more, and the sample it would have produced was never saved. A
//! restarted leader lists no capture to any worker, so every worker lets go of what it was running for the old one.
//!
//! The leader opens no connection of its own here. It hands every heartbeating worker the same invitation and merges
//! what comes back, so a source running on one worker and a source running on none are the same request.

use crate::core::time::DateTime;
use crate::memory_bank::{MemoryAccount, MemoryBank, MemoryGrant};
use crate::sync::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::heartbeat::{CaptureBatch, CaptureEnd, CaptureInvitation, CaptureReport, CapturedRow, rows_in};

/// What bounds a capture, and what a caller may ask for. A request past a ceiling is clamped rather than refused.
/// The total is at most what a sample holds ([`crate::config_file::MAX_SAMPLE_RECORDS`]), since a capture ends as
/// one; the byte and deadline ceilings protect the leader's memory and a worker's time.
pub(crate) const MAX_BYTES_CEILING: usize = 64 * 1024 * 1024;
const MAX_DEADLINE_SECS: u64 = 300;

/// What one capture may hold in bytes, however many workers answer it: a fleet's records sit in the leader, which
/// also serves the GUI and every heartbeat.
const SESSION_BYTES_CEILING: usize = MAX_BYTES_CEILING;

/// What every capture the leader holds may hold together: the reserve of `held` in the leader's capture memory. A
/// capture still running holds all it may grow to, a finished one what it holds; a new one drops the oldest until it
/// fits ([`Captures::open`]).
const HELD_BYTES_CEILING: usize = 8 * SESSION_BYTES_CEILING;

/// How long a finished capture is held once nobody reads it: its status, its records or a preview over them.
pub(crate) const HELD_IDLE: Duration = Duration::from_secs(20 * 60);

/// How long any capture is held from when it opened, however much it is read.
pub(crate) const HELD_AT_MOST: Duration = Duration::from_secs(12 * 60 * 60);

/// What one worker's report may weigh encoded, on the leader's endpoint and on the runtime pipe alike: the raw
/// ceiling with JSON escaping at its worst of six bytes per one, and room for what a record carries beside its
/// raw text.
pub(crate) const REPORT_BODY_LIMIT: usize = 6 * MAX_BYTES_CEILING + 8 * 1024 * 1024;

const DEFAULT_MAX_MATCHES: usize = 100;
const DEFAULT_MAX_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_DEADLINE_SECS: u64 = 30;

/// What a caller asked for, before clamping. Exactly one of `source` and `destination` is set.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CaptureRequest {
    /// The worker group to ask (`docs/user-stories.md` G1): a source in one may not exist in another, and a capture
    /// goes only to the workers of the group it was opened against.
    pub group: String,
    #[serde(default)]
    pub source: Option<crate::config_file::SourceDto>,
    /// A destination the group's deployment sends to, by name. What it reads saves as a sample that names no source:
    /// an outgoing row is what a pipeline finished, which no route takes in.
    #[serde(default)]
    pub destination: Option<String>,
    #[serde(default)]
    pub filter: Option<String>,
    /// Where a Kafka or Event Hubs source's capture starts. Absent, it reads from the latest.
    #[serde(default)]
    pub start: Option<crate::config_file::StartPositionDto>,
    /// Capture a receiver as sent: what arrives at it before it frames any of it, in place of its records
    /// (`CaptureInvitation::raw`).
    #[serde(default)]
    pub raw: bool,
    /// How many records the capture wants in all, at most what a sample holds. Each worker is handed the same
    /// number as its own bound, so any one of them can fill the capture alone, and the leader stops at that many
    /// whoever sent them.
    #[serde(default)]
    pub max_matches: Option<usize>,
    #[serde(default)]
    pub max_bytes: Option<usize>,
    #[serde(default)]
    pub deadline_secs: Option<u64>,
}

/// A capture as a caller watching it sees it.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CaptureStatus {
    session: String,
    /// The destination a capture there reads, by name. Absent on a capture of a source.
    #[serde(skip_serializing_if = "Option::is_none")]
    destination: Option<String>,
    /// The source this capture was taken from, by name: what a sample saved from the capture stands for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub done: bool,
    /// Ended by whoever was watching, before its deadline or its total. What it holds is what it will ever hold.
    pub stopped: bool,
    /// How many records the capture asked for in all.
    max_matches: usize,
    /// Every worker the capture knows of -- expected when it opened, or handed the invitation since -- in name
    /// order. No worker leaves the list for the capture's life.
    workers: Vec<CaptureWorker>,
    /// How many records the capture holds. Read them with [`Captures::batches`].
    pub records: usize,
    /// Moves each time what the capture holds changes, which is when its records are worth reading again. The count
    /// alone can stay put while they change: a worker's newest report replaces its last whole, and may hold as many
    /// records, but not the same ones.
    revision: u64,
    /// Why each worker stopped, so a short sample says which bound it hit.
    ended: Vec<(String, CaptureEnd)>,
    seconds_left: u64,
    /// Workers that were expected to answer and have not yet. Empty on a finished capture that heard from everyone.
    /// Once a capture is over, only a worker named here that had stopped before it ended may still say why; the
    /// rest never answer.
    pub waiting_on: Vec<String>,
    /// Whether the byte ceiling dropped records a worker sent. A sample saved from it holds only what the ceiling
    /// kept, and the sample file carries no mark of the loss.
    truncated: bool,
    /// Records a person pasted rather than captured: kept as one column that holds the whole record; a preview or a
    /// save reads them back as the records written, with no columns of their own and no `__capture` fields.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub pasted: bool,
    /// What Run found out about an SQL source's query: its columns, and what the database plans for a poll.
    #[serde(skip_serializing_if = "Option::is_none")]
    sql: Option<crate::heartbeat::SqlRun>,
    /// The fields the newest Avro writer's schema a worker read declares, in its order. Empty from a source that
    /// reads no Avro.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    avro: Vec<crate::heartbeat::AvroField>,
}

/// One worker in a capture, and where it stands.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct CaptureWorker {
    worker: String,
    state: WorkerState,
}

/// `Waiting` has sent no report the capture folded in. `Filling` has, and has not yet said why it stopped; the
/// capture may hold none of its records. `Answered` has said why.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum WorkerState {
    Waiting,
    Filling,
    Answered,
}

struct Session {
    invitation: CaptureInvitation,
    /// Who opened it, by `Actor::id`. A person holds one capture at a time.
    owner: String,
    started: Instant,
    /// When it was last read ([`Captures::status`]), which keeps a finished capture held ([`HELD_IDLE`]).
    used: Instant,
    /// When it opened, in microseconds since the epoch, and the commit the fleet ran then: what a sample saved from
    /// it records ([`Captures::capture_fields`]).
    opened: DateTime,
    config: Option<String>,
    /// Set by [`Captures::stop`] on a capture still running. Nothing more is folded in and nobody more is invited.
    stopped: bool,
    /// The workers this capture is waiting for: those in its group the leader had heard from when it opened.
    ///
    /// Fixed at that moment rather than grown as workers heartbeat. A set that grows cannot say whether it is
    /// complete, so a capture keyed on it finishes as soon as the first worker to be invited answers -- and every
    /// worker that had not heartbeated yet is left out of a sample nothing marks as partial. A one-worker capture
    /// waits for the one it invited instead.
    expected: HashSet<String>,
    /// The workers of `expected` that held rows for this capture when it opened (`warnings::holding_for_capture`). Its
    /// total does not end it before each has reported, since what they hold is what the capture is opened to see.
    holding: HashSet<String>,
    /// Every worker handed this invitation, and every one that has sent a report saying why it stopped. A worker
    /// still filling has reported -- [`Session::per_worker`] may already hold what it caught -- without being
    /// answered: that is what a progress report is.
    invited: HashSet<String>,
    answered: HashSet<String>,
    /// What each worker's reports carried, as batches: a report of the rows after the last one's adds them, and a
    /// report of every row the worker holds replaces them ([`Captures::record`]).
    ///
    /// Trimmed by [`Session::recompute`] to what it actually folded in, so a worker's entry never outgrows its
    /// own share of the session's ceilings -- unbounded here would let a capture's fleet, not its ceilings, set
    /// how much the leader holds: a hundred workers each up to a byte ceiling meant for the whole session.
    ///
    /// The only copy of a capture's records: [`Session::batches`] folds them for whoever reads them.
    per_worker: HashMap<String, Vec<CaptureBatch>>,
    /// How many rows each worker's reports have carried, trimmed or not: the `from` its next growth report must have to
    /// be added.
    received: HashMap<String, usize>,
    /// `rows` and `bytes`, counted from `per_worker` against the session's own ceilings.
    rows: usize,
    bytes: usize,
    truncated: bool,
    /// Bumped by [`Captures::record`] whenever what [`Session::batches`] folds changes (`CaptureStatus::revision`).
    revision: u64,
    ended: Vec<(String, CaptureEnd)>,
    /// Whether one worker reads this capture's source: a single-worker kind is read by one worker at a time, and Run
    /// asks its database once.
    one_worker: bool,
    sql: Option<crate::heartbeat::SqlRun>,
    avro: Vec<crate::heartbeat::AvroField>,
    /// Set on records a person pasted rather than captured ([`Captures::hold`]).
    pasted: Option<Pasted>,
    /// What it holds of the leader's capture memory: all it may grow to while it runs, then what it holds
    /// ([`Session::settle`]).
    memory: MemoryGrant,
}

/// Records a person pasted, held as a capture is so that every preview runs over them and they save as one does. They
/// are kept as one column that holds the whole record; a preview or a save reads them back as the records written, with
/// no columns of their own and no `__capture` fields: they were read from nowhere.
struct Pasted {
    /// The source they stand for, where the person named one.
    source: Option<String>,
    batch: CaptureBatch,
}

impl Session {
    fn new(invitation: CaptureInvitation, owner: String, config: Option<String>) -> Session {
        Session {
            stopped: false,
            invitation,
            owner,
            started: Instant::now(),
            used: Instant::now(),
            opened: DateTime::now(),
            config,
            expected: HashSet::new(),
            holding: HashSet::new(),
            invited: HashSet::new(),
            answered: HashSet::new(),
            per_worker: HashMap::new(),
            received: HashMap::new(),
            rows: 0,
            bytes: 0,
            truncated: false,
            revision: 0,
            ended: Vec::new(),
            one_worker: false,
            sql: None,
            avro: Vec::new(),
            pasted: None,
            memory: MemoryGrant::nothing(),
        }
    }

    /// Recount `rows`, `bytes` and `truncated` from `per_worker`, in worker-id order so the same inputs always count
    /// the same way. Called every time `per_worker` changes -- sessions are small, bounded by their total and
    /// [`SESSION_BYTES_CEILING`] however many workers or reports contribute to them, so recounting from scratch each
    /// time costs nothing a capture would notice.
    ///
    /// Also trims `per_worker` itself to what it kept: what a worker's entry loses here is what no reader is shown,
    /// so total memory stays bounded by the session's own ceilings rather than growing with the fleet. A row a later
    /// report adds is counted after every row already kept, so what this trims stays trimmed.
    ///
    /// `truncated` only ever turns on, never off, because that trim is the reason a later count can no longer
    /// see what an earlier one dropped: a worker sorted after the one that filled the ceiling is trimmed to
    /// nothing, and a later report replacing some *other* worker's entry would otherwise recount from a `per_worker`
    /// that no longer remembers the loss, and report the sample as whole when it is not.
    fn recompute(&mut self) {
        let mut rows = 0usize;
        let mut bytes = 0usize;
        let mut truncated = false;
        // How many rows of each worker's batch, by its place in that worker's entry, the session keeps.
        let mut kept: HashMap<(&str, usize), usize> = HashMap::new();
        for (worker, at, sent) in in_order(&self.per_worker) {
            if truncated || rows >= self.invitation.max_matches {
                break;
            }
            let mut taken = 0;
            for row in &sent.rows {
                if rows >= self.invitation.max_matches {
                    break;
                }
                // Each worker's batch keeps its own header, so each is charged once, however many share it.
                let cost = row.size() + if taken == 0 { sent.header_size() } else { 0 };
                if bytes + cost > SESSION_BYTES_CEILING {
                    truncated = true;
                    break;
                }
                bytes += cost;
                taken += 1;
                rows += 1;
            }
            kept.insert((worker, at), taken);
        }
        let kept: HashMap<(String, usize), usize> = kept
            .into_iter()
            .map(|((worker, at), taken)| ((worker.to_string(), at), taken))
            .collect();
        for (worker, batches) in &mut self.per_worker {
            for (at, batch) in batches.iter_mut().enumerate() {
                batch
                    .rows
                    .truncate(kept.get(&(worker.clone(), at)).copied().unwrap_or(0));
            }
            batches.retain(|batch| !batch.rows.is_empty());
        }
        self.rows = rows;
        self.bytes = bytes;
        // Sticky: this pass may no longer have the evidence an earlier one did, once that evidence is the very
        // thing the trim above discarded.
        self.truncated |= truncated;
    }

    /// What the capture holds, folded: one batch per distinct column list, each row naming its worker. Built on each
    /// read of the records rather than kept beside `per_worker`.
    fn batches(&self) -> Vec<CaptureBatch> {
        if let Some(pasted) = &self.pasted {
            return vec![pasted.batch.clone()];
        }
        let mut batches: Vec<CaptureBatch> = Vec::new();
        for (worker, _, sent) in in_order(&self.per_worker) {
            let i = match batches.iter().position(|b| b.columns == sent.columns) {
                Some(i) => i,
                None => {
                    batches.push(CaptureBatch::new(sent.columns.clone()));
                    batches.len() - 1
                }
            };
            batches[i].rows.extend(sent.rows.iter().map(|row| CapturedRow {
                worker: Some(worker.to_string()),
                ..row.clone()
            }));
        }
        batches
    }

    /// A capture is over when it holds what it asked for and has heard from every worker in `holding`, when its
    /// deadline passes, when every worker it was
    /// waiting for has answered, or when whoever was watching stopped it.
    ///
    /// Each is needed. Without the deadline a fleet with one silent worker never finishes; without the answers a
    /// capture that filled instantly still makes someone wait out the clock; without the total a fleet that has
    /// sent more than was wanted keeps everyone waiting on the slowest. A capture whose group held no worker the
    /// leader had heard from ends only on the deadline, its total, or a stop -- there is nobody whose silence would
    /// end it sooner.
    ///
    /// Once over it stays over. Every clause but the total moves one way, and [`Captures::record`] folds nothing
    /// into a capture that is over, so what it holds -- and with it the total -- never changes after. The heartbeat
    /// relies on this: a worker lets go of a capture the leader stops listing, and one listed again would start over
    /// on every worker.
    fn done(&self) -> bool {
        self.stopped
            || (self.rows >= self.invitation.max_matches
                && self.holding.iter().all(|w| self.per_worker.contains_key(w)))
            || self.elapsed() >= Duration::from_secs(self.invitation.deadline_secs)
            || (!self.expected.is_empty() && self.expected.is_subset(&self.answered))
    }

    /// Who this capture is still waiting for.
    fn waiting_on(&self) -> Vec<String> {
        let mut out: Vec<String> = self.expected.difference(&self.answered).cloned().collect();
        out.sort();
        out
    }

    /// Every worker this capture expected or invited, in name order, with where each stands.
    fn workers(&self) -> Vec<CaptureWorker> {
        let mut names: Vec<&String> = self.expected.union(&self.invited).collect();
        names.sort();
        names
            .into_iter()
            .map(|worker| CaptureWorker {
                worker: worker.clone(),
                state: if self.answered.contains(worker) {
                    WorkerState::Answered
                } else if self.per_worker.contains_key(worker) {
                    WorkerState::Filling
                } else {
                    WorkerState::Waiting
                },
            })
            .collect()
    }

    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// Gives back what a capture that is over no longer needs of its memory: all but what it holds.
    fn settle(&mut self) {
        if self.done() && self.memory.bytes() > self.bytes {
            drop(self.memory.split(self.memory.bytes() - self.bytes));
        }
    }

    fn seconds_left(&self) -> u64 {
        Duration::from_secs(self.invitation.deadline_secs)
            .saturating_sub(self.elapsed())
            .as_secs()
    }

    fn status(&self, session: &str) -> CaptureStatus {
        CaptureStatus {
            session: session.to_string(),
            destination: self.invitation.destination.clone(),
            source: match (&self.pasted, &self.invitation.destination) {
                (Some(pasted), _) => pasted.source.clone(),
                (None, Some(_)) => None,
                (None, None) => self.invitation.source.as_ref().map(|s| s.id.clone()),
            },
            pasted: self.pasted.is_some(),
            done: self.done(),
            stopped: self.stopped,
            max_matches: self.invitation.max_matches,
            workers: self.workers(),
            records: self.rows,
            revision: self.revision,
            ended: self.ended.clone(),
            seconds_left: self.seconds_left(),
            waiting_on: self.waiting_on(),
            truncated: self.truncated,
            sql: self.sql.clone(),
            avro: self.avro.clone(),
        }
    }
}

/// Every batch of `per_worker` with the worker that sent it and its place in that worker's entry, in the order a
/// capture takes them: rows a block holds first, from every worker, then the rest, each in worker-id order. Rows a
/// block holds are what a capture of something blocked is opened to see, and the total would otherwise go to
/// whichever workers sort first.
fn in_order<'a>(
    per_worker: &'a HashMap<String, Vec<CaptureBatch>>,
) -> impl Iterator<Item = (&'a str, usize, &'a CaptureBatch)> {
    let mut workers: Vec<&'a String> = per_worker.keys().collect();
    workers.sort();
    [true, false].into_iter().flat_map(move |held| {
        let workers = workers.clone();
        workers.into_iter().flat_map(move |worker| {
            (per_worker[worker].iter().enumerate())
                .filter(move |(_, b)| is_held(b) == held)
                .map(move |(at, b)| (worker.as_str(), at, b))
        })
    })
}

/// Whether a worker's batch holds rows a block keeps: [`crate::worker::capture::rows::EXCEPTION_MESSAGE`] leads them.
fn is_held(batch: &CaptureBatch) -> bool {
    batch
        .columns
        .first()
        .is_some_and(|c| c.name == crate::worker::capture::rows::EXCEPTION_MESSAGE)
}

/// How many rows `batches` hold in all.
/// How a pipeline's output was made, as the `__capture` fields a sample saved from it carries on every record in place of
/// its input's: the instant it ran at, the pipeline by id, and the sample it ran over by id. A field with nothing to say
/// is left out.
pub(crate) fn output_fields(
    at: DateTime,
    pipeline: &str,
    sample: Option<&str>,
) -> Vec<(crate::heartbeat::CaptureColumn, serde_json::Value)> {
    use crate::core::column::DataType;
    let text = |v: &str| serde_json::Value::String(v.to_string());
    [
        ("timestamp", DataType::DateTime, Some(text(&instant(at)))),
        ("pipeline", DataType::Str, Some(text(pipeline))),
        ("sample", DataType::Str, sample.map(text)),
    ]
    .into_iter()
    .filter_map(said)
    .collect()
}

/// `micros` as a `__capture.timestamp` spells it.
fn instant(at: DateTime) -> String {
    let mut timestamp = Vec::new();
    crate::ops::datetime::write_iso8601_micros_bare(at.as_micros(), &mut timestamp);
    String::from_utf8(timestamp).expect("an instant is written as ASCII")
}

/// One `__capture` field, as its column and value, if it has something to say.
fn said(
    (name, ty, value): (&str, crate::core::column::DataType, Option<serde_json::Value>),
) -> Option<(crate::heartbeat::CaptureColumn, serde_json::Value)> {
    let column = crate::heartbeat::CaptureColumn {
        name: format!("__capture.{name}"),
        ty: ty.spell(),
    };
    value.map(|v| (column, v))
}

/// Who opened a capture, and the commit the fleet ran then, for a sample saved from it to record.
pub struct Opened {
    /// By `Actor::id`. A person holds one capture at a time.
    pub owner: String,
    pub config: Option<String>,
}

/// Makes room for a capture `owner` opens and returns its grant of `bytes` from `held`: drops the one they hold, then
/// the oldest until `bytes` fits.
fn make_room(
    sessions: &mut HashMap<String, Session>,
    owner: &str,
    held: &Arc<MemoryAccount>,
    bytes: usize,
) -> MemoryGrant {
    let theirs: Vec<String> = sessions
        .iter()
        .filter(|(_, s)| s.owner == owner)
        .map(|(id, _)| id.clone())
        .collect();
    for id in theirs {
        sessions.remove(&id);
        tracing::info!(name: "dropped_for_next", target: "captures", session = %id, owner, "a capture was dropped for its owner's next one");
    }
    sessions.values_mut().for_each(Session::settle);
    loop {
        // `held`'s reserve is its own, so `try_take` answers `None` only while other captures hold the room, and fails
        // only for `bytes` above the reserve, which no capture asks.
        if let Some(grant) = held
            .try_take(bytes)
            .expect("one capture fits what the leader holds of every capture")
        {
            return grant;
        }
        let oldest = (sessions.iter().min_by_key(|(_, s)| s.started).map(|(id, _)| id.clone()))
            .expect("one capture fits what the leader holds of every capture");
        let dropped = sessions.remove(&oldest).map(|s| s.owner).unwrap_or_default();
        tracing::info!(name: "dropped_for_room", target: "captures", session = %oldest, owner = %dropped, "the oldest capture was dropped to make room for a new one");
    }
}

/// What the reports being read may hold together: the body of one report of the largest size a worker may send, and
/// what that report holds once read. Smaller reports are read side by side within it.
const READING_BYTES: usize = REPORT_BODY_LIMIT + MAX_BYTES_CEILING;

/// Why a worker's capture report was not read.
#[derive(Debug, PartialEq)]
pub(crate) enum ReportRefused {
    /// Other reports hold the memory reports are read in. The worker offers it again.
    Busy,
    TooLarge(String),
    Unreadable(String),
}

impl std::fmt::Display for ReportRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReportRefused::Busy => {
                f.write_str("the leader is reading other capture reports, so this one has to be sent again")
            }
            ReportRefused::TooLarge(why) | ReportRefused::Unreadable(why) => f.write_str(why),
        }
    }
}

/// Every capture the leader is running.
///
/// What they hold is the leader's capture memory, one bank of two accounts. The bank holds exactly their reserves, so
/// neither borrows from the other:
///
/// ```text
/// capture memory
/// ├─ held      every capture held, each a grant (HELD_BYTES_CEILING)
/// └─ reading   every report being read, each a grant (READING_BYTES)
/// ```
pub struct Captures {
    sessions: Mutex<HashMap<String, Session>>,
    held: Arc<MemoryAccount>,
    /// What the reports being read hold, before [`Captures::record`] keeps what a capture takes of them
    /// ([`Captures::read_report`]).
    reading: Arc<MemoryAccount>,
}

impl Default for Captures {
    fn default() -> Captures {
        let memory = MemoryBank::new(HELD_BYTES_CEILING + READING_BYTES);
        Captures {
            sessions: Mutex::default(),
            held: memory.open(HELD_BYTES_CEILING),
            reading: memory.open(READING_BYTES),
        }
    }
}

impl Captures {
    /// A worker's report, read from `body` under a grant of the memory reports are read in: each part of the body as
    /// it arrives, then what the report may hold once read ([`MAX_BYTES_CEILING`], which a worker counts its rows
    /// against). The grant goes with the report, to be dropped once [`Captures::record`] has kept what it takes. Workers
    /// answering at once are refused as busy when there is no room, rather than each holding a whole report beside
    /// the others.
    pub(crate) async fn read_report(
        &self,
        body: axum::body::Body,
    ) -> Result<(CaptureReport, MemoryGrant), ReportRefused> {
        use futures_util::StreamExt;
        let mut grant = self.reading.grant();
        let take = |grant: &mut MemoryGrant, bytes: usize| match grant.try_add(bytes) {
            Ok(true) => Ok(()),
            Ok(false) => Err(ReportRefused::Busy),
            Err(too_large) => Err(ReportRefused::TooLarge(too_large.to_string())),
        };
        let mut read: Vec<u8> = Vec::new();
        let mut parts = body.into_data_stream();
        while let Some(part) = parts.next().await {
            let part = part.map_err(|e| ReportRefused::Unreadable(e.to_string()))?;
            let needed = read.len() + part.len();
            if needed > REPORT_BODY_LIMIT {
                return Err(ReportRefused::TooLarge(format!(
                    "a capture report may be at most {REPORT_BODY_LIMIT} bytes"
                )));
            }
            // Grown by doubling as a `Vec` grows, but never past the limit, so a report the limit allows always fits.
            let held = read.capacity();
            if needed > held {
                read.reserve_exact((2 * held).clamp(needed, REPORT_BODY_LIMIT) - read.len());
                take(&mut grant, read.capacity() - held)?;
            }
            read.extend_from_slice(&part);
        }
        take(&mut grant, MAX_BYTES_CEILING)?;
        let report = serde_json::from_slice(&read).map_err(|e| ReportRefused::Unreadable(e.to_string()))?;
        Ok((report, grant))
    }

    /// Open a session under `id` and answer the invitation workers will be handed.
    ///
    /// `expected` is the workers in this capture's group the leader has heard from: who it waits for before calling
    /// itself finished. `holding` is those of them holding rows a block keeps, which its total waits for. `secrets`
    /// is what this source's own credentials resolved to, which the caller reads out of the store once here rather
    /// than on every heartbeat that hands the invitation on.
    ///
    /// Its owner holds this capture in place of any other they held, which is dropped, running or not. Then the
    /// oldest captures are dropped until all this one may grow to fits [`HELD_BYTES_CEILING`].
    pub fn open(
        &self,
        id: String,
        request: CaptureRequest,
        expected: HashSet<String>,
        holding: HashSet<String>,
        secrets: Vec<crate::heartbeat::SecretDelivery>,
        opened: Opened,
    ) -> CaptureInvitation {
        let Opened { owner, config } = opened;
        let one_worker = request.source.as_ref().is_some_and(|s| s.kind.single_worker());
        let invitation = CaptureInvitation {
            session: id.clone(),
            group: request.group,
            source: request.source,
            destination: request.destination,
            filter: request.filter,
            // The latest is where a capture reads from without one, so it is no start of its own.
            start: request
                .start
                .filter(|s| *s != crate::config_file::StartPositionDto::Latest),
            raw: request.raw,
            // A capture ends as a sample, so it asks for no more than one holds.
            max_matches: request
                .max_matches
                .unwrap_or(DEFAULT_MAX_MATCHES)
                .clamp(1, crate::config_file::MAX_SAMPLE_RECORDS),
            max_bytes: request
                .max_bytes
                .unwrap_or(DEFAULT_MAX_BYTES)
                .clamp(1, MAX_BYTES_CEILING),
            deadline_secs: request
                .deadline_secs
                .unwrap_or(DEFAULT_DEADLINE_SECS)
                .clamp(1, MAX_DEADLINE_SECS),
            secrets,
        };
        let mut sessions = self.sessions.lock();
        let memory = make_room(&mut sessions, &owner, &self.held, SESSION_BYTES_CEILING);
        sessions.insert(
            id,
            Session {
                expected,
                holding,
                one_worker,
                memory,
                ..Session::new(invitation.clone(), owner, config)
            },
        );
        invitation
    }

    /// Hold `records` that `owner` pasted, standing for `source` where they name one, as a finished capture of `group`
    /// under `id`. It replaces any capture they held. Refused when they exceed the limit for a sample or for
    /// one capture.
    pub fn hold(
        &self,
        id: String,
        owner: String,
        group: String,
        source: Option<String>,
        records: Vec<crate::io::RecordObject>,
    ) -> Result<(), String> {
        crate::config_file::refuse_sample_size(records.len())?;
        let batch = CaptureBatch::pasted(records).stamped(DateTime::now());
        let bytes = batch.size();
        if bytes > SESSION_BYTES_CEILING {
            return Err(format!(
                "these records are {bytes} bytes, and the leader keeps at most {SESSION_BYTES_CEILING} for one person"
            ));
        }
        let rows = batch.rows.len();
        let invitation = CaptureInvitation {
            session: id.clone(),
            group,
            source: None,
            destination: None,
            filter: None,
            start: None,
            raw: false,
            max_matches: rows,
            max_bytes: bytes,
            deadline_secs: 0,
            secrets: Vec::new(),
        };
        let mut sessions = self.sessions.lock();
        let memory = make_room(&mut sessions, &owner, &self.held, bytes);
        sessions.insert(
            id,
            Session {
                stopped: true,
                memory,
                rows,
                bytes,
                revision: 1,
                pasted: Some(Pasted { source, batch }),
                ..Session::new(invitation, owner, None)
            },
        );
        Ok(())
    }

    /// What `worker_id`, reporting `group`, should run: every capture the leader still wants from it, whole on every
    /// answer. A worker lets go of a session still filling that this leaves out, so a session leaves it only once
    /// the leader wants nothing more from this worker for it -- the capture is over, this worker has answered, or it
    /// was saved, discarded or swept -- and never comes back: `done` never falls, a worker once answered stays
    /// answered, a closed session is gone for good, and a session id is never reused.
    ///
    /// Only captures opened against that group -- minimization, as with secrets (design doc, Secrets boundary): a
    /// source's configuration goes to the workers of the group that runs it.
    ///
    /// A worker that has already answered is not invited again: the session is finished with it, and re-inviting
    /// would start a second capture on the same worker for the same session.
    ///
    /// A single-worker source is captured by one worker: the one `holder` names as holding it in the group, whose
    /// deployment reads it, or the first to ask where none does.
    pub(crate) fn invitations_for(
        &self,
        worker_id: &str,
        group: &str,
        holder: impl Fn(&str) -> Option<String>,
    ) -> Vec<CaptureInvitation> {
        let mut sessions = self.sessions.lock();
        let mut out = Vec::new();
        for session in sessions.values_mut() {
            if session.invitation.group != group || session.done() || session.answered.contains(worker_id) {
                continue;
            }
            if session.one_worker && !session.invited.contains(worker_id) {
                let source = session.invitation.source.as_ref().map_or("", |s| s.id.as_str());
                if !session.invited.is_empty() || holder(source).is_some_and(|h| h != worker_id) {
                    continue;
                }
                session.expected = HashSet::from([worker_id.to_string()]);
            }
            session.invited.insert(worker_id.to_string());
            out.push(session.invitation.clone());
        }
        out
    }

    /// Merge one worker's report, progress or final, while the capture runs. Once it is over what it holds is final,
    /// and a report only notes why its worker stopped.
    ///
    /// Unknown, un-invited, or already-answered sessions are dropped: a report for a capture nobody is watching any
    /// more is not an error, it is late, and a worker that has already answered has nothing left to say -- a report
    /// crossing that one in flight changes nothing.
    ///
    /// A worker that was never invited is refused. It learns a session id only by being handed one, so a report
    /// from anyone else is not a late answer -- it is records the leader never asked for, from a credential that
    /// has no part in this capture.
    pub(crate) fn record(&self, report: CaptureReport) {
        // Late reports come in runs as a capture ends, so one is said at debug every RELOG_EVERY and the rest at trace.
        static DROPPED: crate::sync::Mutex<crate::logs::Repeat> = crate::sync::Mutex::new(crate::logs::Repeat::new());
        let dropped = |why: &str| {
            crate::debug_when!(DROPPED.lock().due(), name: "report_dropped", target: "captures", subject = %report.worker_id, session = %report.session, why, "a capture report was dropped");
        };
        let mut sessions = self.sessions.lock();
        let Some(session) = sessions.get_mut(&report.session) else {
            dropped("no such session");
            return;
        };
        if !session.invited.contains(&report.worker_id) || session.answered.contains(&report.worker_id) {
            dropped("not invited, or answered already");
            return;
        }
        // Checked before this report's own answer is noted, so the final that completes the capture is folded.
        // Once over, what it holds is what whoever watched it was last shown, and what a save commits.
        if !session.done() {
            // A report of every row the worker holds replaces what it sent before, unless it holds fewer. A runtime
            // releases its session once it writes a report to its own pipe, not once the leader has it
            // (`docs/status.md`), so a crash between the two can see the leader re-invite a worker that already
            // answered in part; the replacement starts filling from nothing, and its reports must not erase what the
            // leader already holds from the attempt before it. A report of the rows after the rows its earlier reports
            // carried adds them only when it follows on from them: one that does not, after a report lost on the way,
            // is ignored, and its rows reach the leader in the final report, which carries every row.
            let worker = report.worker_id.clone();
            let received = session.received.get(&worker).copied().unwrap_or(0);
            let rows = rows_in(&report.batches);
            let changed = match report.from {
                None if rows >= received => {
                    session.received.insert(worker.clone(), rows);
                    let before = session.per_worker.insert(worker.clone(), report.batches);
                    session.recompute();
                    before.unwrap_or_default().as_slice() != session.per_worker[&worker].as_slice()
                }
                Some(from) if from == received => {
                    session.received.insert(worker.clone(), received + rows);
                    let held = session.per_worker.entry(worker.clone()).or_default();
                    let before = rows_in(held);
                    // Rows after a row the ceiling trimmed are trimmed too, as in a report of every row.
                    if before < received {
                        false
                    } else {
                        crate::heartbeat::append(held, report.batches);
                        session.recompute();
                        rows_in(&session.per_worker[&worker]) != before
                    }
                }
                _ => false,
            };
            // What a reader is shown changes only through this worker's entry: the trim takes from the others only
            // what this entry now holds instead.
            if changed {
                session.revision += 1;
            }
            if report.sql.is_some() {
                session.sql = report.sql;
            }
            if !report.avro.is_empty() {
                session.avro = report.avro;
            }
        }
        if let Some(reason) = report.finished {
            session.answered.insert(report.worker_id.clone());
            session.ended.push((report.worker_id, reason));
        }
    }

    /// Where `session` stands. Reading it keeps it held.
    pub fn status(&self, session: &str) -> Option<CaptureStatus> {
        let mut sessions = self.sessions.lock();
        let s = sessions.get_mut(session)?;
        s.used = Instant::now();
        Some(s.status(session))
    }

    /// What `session` holds, folded: one batch per distinct column list, each row naming its worker. Reading it keeps
    /// the session from being dropped as idle.
    pub fn batches(&self, session: &str) -> Option<Vec<CaptureBatch>> {
        let mut sessions = self.sessions.lock();
        let s = sessions.get_mut(session)?;
        s.used = Instant::now();
        Some(s.batches())
    }

    /// Who opened `session`, by `Actor::id`.
    pub fn owner(&self, session: &str) -> Option<String> {
        self.sessions.lock().get(session).map(|s| s.owner.clone())
    }

    /// The capture `owner` holds, by its session id.
    pub fn held_by(&self, owner: &str) -> Option<String> {
        let sessions = self.sessions.lock();
        sessions
            .iter()
            .find(|(_, s)| s.owner == owner)
            .map(|(id, _)| id.clone())
    }

    /// How `session` was taken, as the `__capture` fields a sample saved from it carries on every record: when it
    /// opened, what it read, in which group, under which filter, on which commit, and each worker that failed with
    /// why. A field with nothing to say is left out.
    pub fn capture_fields(&self, session: &str) -> Vec<(crate::heartbeat::CaptureColumn, serde_json::Value)> {
        let sessions = self.sessions.lock();
        let Some(s) = sessions.get(session) else {
            return Vec::new();
        };
        let timestamp = instant(s.opened);
        let failed: Vec<serde_json::Value> = s
            .ended
            .iter()
            .filter_map(|(worker, end)| match end {
                CaptureEnd::Failed(reason) => Some(serde_json::json!({"worker": worker, "reason": reason})),
                _ => None,
            })
            .collect();
        use crate::core::column::DataType;
        let text = |v: &str| serde_json::Value::String(v.to_string());
        let failure = DataType::Struct(
            vec![
                ("worker".to_string(), DataType::Str),
                ("reason".to_string(), DataType::Str),
            ],
            false,
        );
        [
            ("timestamp", DataType::DateTime, Some(text(&timestamp))),
            (
                "source",
                DataType::Str,
                s.invitation.source.as_ref().map(|source| text(&source.id)),
            ),
            (
                "destination",
                DataType::Str,
                s.invitation.destination.as_deref().map(text),
            ),
            ("group", DataType::Str, Some(text(&s.invitation.group))),
            ("filter", DataType::Str, s.invitation.filter.as_deref().map(text)),
            ("config", DataType::Str, s.config.as_deref().map(text)),
            (
                "failed",
                DataType::Array(Box::new(failure)),
                (!failed.is_empty()).then_some(serde_json::Value::Array(failed)),
            ),
        ]
        .into_iter()
        .filter_map(said)
        .collect()
    }

    /// The group `session` was opened against, which is the area whoever follows it must edit.
    pub fn group(&self, session: &str) -> Option<String> {
        self.sessions.lock().get(session).map(|s| s.invitation.group.clone())
    }

    /// End a capture still running where it stands. What it holds is what it will ever hold: records that land
    /// after this are dropped, a worker not yet invited never is, and every worker still running it lets go once
    /// its next heartbeat's answer no longer lists it -- a supervisor's own capture on that beat, a runtime's on the
    /// deployer's next turn. A capture already over is answered as it ended.
    pub fn stop(&self, session: &str) -> Option<CaptureStatus> {
        let mut sessions = self.sessions.lock();
        let s = sessions.get_mut(session)?;
        if !s.done() {
            s.stopped = true;
        }
        Some(s.status(session))
    }

    /// Forget a session. Called when its records have been saved as a sample, or when whoever started it gave up.
    pub fn close(&self, session: &str) -> Option<CaptureStatus> {
        let mut sessions = self.sessions.lock();
        sessions.remove(session).map(|s| s.status(session))
    }

    /// Drop every finished session nobody has read for `idle`, and every session opened more than `at_most` ago. A
    /// capture nobody collected must not hold its records forever; with [`HELD_BYTES_CEILING`], this is what bounds
    /// the leader's memory across sessions.
    pub(crate) fn sweep(&self, idle: Duration, at_most: Duration) {
        let _pass =
            tracing::trace_span!(target: "captures", "a background pass", task = "drop finished captures").entered();
        let mut sessions = self.sessions.lock();
        sessions.retain(|id, s| {
            let keep = (!s.done() || s.used.elapsed() < idle) && s.elapsed() < at_most;
            if !keep {
                tracing::info!(name: "dropped_unread", target: "captures", session = %id, owner = %s.owner, "a capture nobody read was dropped");
            }
            keep
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_file::KafkaSourceDto;
    use crate::config_file::{SourceDto, SourceKindDto};

    fn expect(workers: &[&str]) -> HashSet<String> {
        workers.iter().map(|w| w.to_string()).collect()
    }

    fn request(deadline_secs: Option<u64>) -> CaptureRequest {
        CaptureRequest {
            raw: false,
            group: "prod-west".to_string(),
            source: Some(SourceDto {
                id: "orders".to_string(),
                kind: SourceKindDto::Kafka(KafkaSourceDto {
                    unknown: Default::default(),
                    schema_registry: None,
                    read: Default::default(),
                    brokers: "b1:9092".to_string(),
                    topics: vec!["orders".to_string()],
                    group_id: "production".to_string(),
                    tls: Default::default(),
                    start: Default::default(),
                    stop: None,
                    encoding: Default::default(),
                    props: Default::default(),
                }),
            }),
            destination: None,
            filter: None,
            start: None,
            max_matches: None,
            max_bytes: None,
            deadline_secs,
        }
    }

    fn report(session: &str, worker: &str, raws: &[&str]) -> CaptureReport {
        CaptureReport {
            finished: Some(CaptureEnd::Matches),
            ..progress_report(session, worker, raws)
        }
    }

    /// A worker still filling, reporting what it has caught so far -- `finished: None`.
    fn progress_report(session: &str, worker: &str, raws: &[&str]) -> CaptureReport {
        CaptureReport {
            session: session.to_string(),
            worker_id: worker.to_string(),
            from: None,
            batches: vec![CaptureBatch {
                columns: vec![crate::heartbeat::CaptureColumn {
                    name: "_raw".to_string(),
                    ty: "str".to_string(),
                }],
                rows: raws
                    .iter()
                    .map(|raw| CapturedRow {
                        values: vec![serde_json::Value::from(*raw)],
                        ..CapturedRow::default()
                    })
                    .collect(),
            }],
            finished: None,
            sql: None,
            avro: Vec::new(),
        }
    }

    /// Each worker a status names, with where it stands.
    fn workers(status: &CaptureStatus) -> Vec<(&str, WorkerState)> {
        status.workers.iter().map(|w| (w.worker.as_str(), w.state)).collect()
    }

    /// Each record a capture holds, as the worker that sent it and its text.
    fn held(batches: &[CaptureBatch]) -> Vec<(&str, &str)> {
        batches
            .iter()
            .flat_map(|b| &b.rows)
            .map(|r| (r.worker.as_deref().unwrap(), r.values[0].as_str().unwrap()))
            .collect()
    }

    /// How many records a status holds.
    fn count(status: &CaptureStatus) -> usize {
        status.records
    }

    /// A status counts what the capture holds and leaves the records to be read on their own. Its revision moves
    /// whenever they change, even where the count does not: a worker's newest report replaces its last whole.
    #[test]
    fn a_status_counts_its_records_and_its_revision_moves_when_they_change() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(3),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        let opened = captures.status("s1").unwrap();
        assert_eq!((opened.records, opened.revision), (0, 0));

        captures.record(progress_report("s1", "w2", &["b1", "b2"]));
        let first = captures.status("s1").unwrap();
        assert_eq!(first.records, 2);
        let polled = serde_json::to_value(&first).unwrap();
        assert!(polled.get("batches").is_none(), "{polled}");
        assert_eq!(polled["records"], 2);

        captures.record(progress_report("s1", "w2", &["b1", "b2"]));
        assert_eq!(
            captures.status("s1").unwrap().revision,
            first.revision,
            "the same records again"
        );

        captures.record(progress_report("s1", "w2", &["c1", "c2"]));
        let replaced = captures.status("s1").unwrap();
        assert_eq!(replaced.records, 2);
        assert_eq!(held(&captures.batches("s1").unwrap()), [("w2", "c1"), ("w2", "c2")]);
        assert!(replaced.revision > first.revision);
    }

    /// A sample saved from a capture records how it was taken: what it read, in which group, under which filter, on
    /// which commit, and each worker that failed with why.
    #[test]
    fn a_capture_says_how_it_was_taken() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                filter: Some("_raw.includes(\"x\")".to_string()),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: Some("54bf84a1".to_string()),
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));
        captures.record(CaptureReport {
            finished: Some(CaptureEnd::Failed("the broker refused the credential".to_string())),
            ..progress_report("s1", "w2", &[])
        });

        let taken = captures.capture_fields("s1");
        let field = |name: &str| {
            taken
                .iter()
                .find(|(c, _)| c.name == format!("__capture.{name}"))
                .map(|(_, v)| v.clone())
        };
        let timestamp = field("timestamp").unwrap();
        let timestamp = timestamp.as_str().unwrap();
        assert!(timestamp.ends_with('Z') && timestamp.contains('T'), "{timestamp}");
        assert_eq!(field("source"), Some(serde_json::json!("orders")));
        assert_eq!(field("destination"), None);
        assert_eq!(field("group"), Some(serde_json::json!("prod-west")));
        assert_eq!(field("filter"), Some(serde_json::json!("_raw.includes(\"x\")")));
        assert_eq!(field("config"), Some(serde_json::json!("54bf84a1")));
        assert_eq!(
            field("failed"),
            Some(serde_json::json!([{"worker": "w2", "reason": "the broker refused the credential"}])),
            "a worker that finished is not a failure"
        );
        let columns: Vec<_> = taken.into_iter().map(|(c, _)| c).collect();
        let meta =
            crate::plan::fields::SourceMeta::of_columns(&columns).expect("a sample reads its `__capture` columns");
        assert!(
            meta.fields().any(|(name, _)| name == "__capture.config"),
            "a pipeline reads them"
        );
    }

    /// A capture asks for one total. Each worker is handed that number as its own bound, and the leader stops
    /// folding at it whoever sent what: the fleet may send more, and what it holds is what was asked for.
    #[test]
    fn a_capture_holds_what_it_asked_for_and_is_done() {
        let captures = Captures::default();
        let invitation = captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(3),
                ..request(Some(60))
            },
            expect(&["w1", "w2", "w3"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(invitation.max_matches, 3, "each worker may fill it alone");
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);

        captures.record(progress_report("s1", "w1", &["a", "b"]));
        let status = captures.status("s1").unwrap();
        assert!(!status.done, "two of three, and nobody has answered");

        captures.record(progress_report("s1", "w2", &["c", "d"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(count(&status), 3, "what was asked for, not what was sent");
        assert!(status.done, "holding the total finishes it, with w3 never heard from");
        assert!(!status.truncated, "the fourth was never wanted, so nothing was lost");
        assert_eq!(
            held(&captures.batches("s1").unwrap())
                .iter()
                .map(|(w, _)| *w)
                .collect::<Vec<_>>(),
            vec!["w1", "w1", "w2"],
            "each record says who sent it"
        );
        assert!(
            captures.invitations_for("w3", "prod-west", |_| None).is_empty(),
            "a finished capture invites nobody else"
        );
    }

    /// The fields of the Avro schema a worker read with are the capture's to show, and a report without them keeps
    /// those already shown.
    #[test]
    fn a_capture_shows_the_fields_of_the_avro_schema_read() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        let fields = vec![crate::heartbeat::AvroField {
            name: "id".to_string(),
            avro_type: "long".to_string(),
            suggested: "i64".to_string(),
        }];
        captures.record(CaptureReport {
            avro: fields.clone(),
            ..progress_report("s1", "w1", &["a"])
        });
        captures.record(progress_report("s1", "w2", &["b"]));
        assert_eq!(captures.status("s1").unwrap().avro, fields);
    }

    /// A source one worker reads at a time is captured by one worker too: the first to ask, which is then the only
    /// one the capture waits for. What Run found out about its query is the capture's to show.
    #[test]
    fn a_single_worker_source_is_captured_by_the_first_worker_to_ask() {
        let captures = Captures::default();
        let source: SourceDto = serde_json::from_value(serde_json::json!({
            "id": "pg", "type": "postgres", "host": "db", "database": "auth", "user": "r",
            "query": "SELECT id FROM t", "mode": {"type": "everyPoll"}, "fields": []
        }))
        .unwrap();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                source: Some(source),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(captures.invitations_for("w2", "prod-west", |_| None).len(), 1);
        assert!(
            captures.invitations_for("w1", "prod-west", |_| None).is_empty(),
            "w2 reads it"
        );
        assert_eq!(captures.status("s1").unwrap().waiting_on, ["w2"]);

        let run = crate::heartbeat::SqlRun {
            columns: vec![crate::heartbeat::SqlColumn {
                name: "id".to_string(),
                database_type: "int8".to_string(),
                suggested: "i64".to_string(),
                table: Some("public.t".to_string()),
                unique: true,
            }],
            verdict: None,
        };
        captures.record(CaptureReport {
            sql: Some(run.clone()),
            ..report("s1", "w2", &["1"])
        });
        let status = captures.status("s1").unwrap();
        assert!(status.done, "the one worker it waits for has answered");
        assert_eq!(status.sql, Some(run));
    }

    /// A deployed single-worker source is read only by the worker that holds it, so that worker captures it, whoever
    /// asks first.
    #[test]
    fn a_held_source_is_captured_by_its_holder() {
        let captures = Captures::default();
        let source: SourceDto = serde_json::from_value(serde_json::json!({
            "id": "pg", "type": "postgres", "host": "db", "database": "auth", "user": "r",
            "query": "SELECT id FROM t", "mode": {"type": "everyPoll"}, "fields": []
        }))
        .unwrap();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                source: Some(source),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        let held_by_w1 = |source: &str| (source == "pg").then(|| "w1".to_string());
        assert!(
            captures.invitations_for("w2", "prod-west", held_by_w1).is_empty(),
            "w2 does not hold it"
        );
        assert_eq!(captures.invitations_for("w1", "prod-west", held_by_w1).len(), 1);
        assert_eq!(captures.status("s1").unwrap().waiting_on, ["w1"]);
    }

    /// Stopped is over where it stands. Records that land after it are dropped, a late final still says why its
    /// worker stopped, and a worker that had not been invited yet never is.
    #[test]
    fn a_stopped_capture_keeps_what_it_had_and_drops_what_comes_after() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.record(progress_report("s1", "w1", &["a"]));
        assert!(!captures.status("s1").unwrap().done);

        let stopped = captures.stop("s1").expect("open");
        assert!(stopped.done && stopped.stopped);
        assert_eq!(count(&stopped), 1);
        assert_eq!(
            stopped.waiting_on,
            vec!["w1".to_string(), "w2".to_string()],
            "still says who never answered: w1 was filling, w2 was never heard from"
        );

        captures.record(report("s1", "w1", &["a", "b", "c"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(count(&status), 1, "late records are dropped");
        assert_eq!(
            status.ended,
            vec![("w1".to_string(), CaptureEnd::Matches)],
            "the late final still says why w1 stopped"
        );
        assert_eq!(status.waiting_on, vec!["w2".to_string()], "and w1 is no longer owed");
        assert!(
            captures.invitations_for("w2", "prod-west", |_| None).is_empty(),
            "and nobody new is asked"
        );
        assert!(captures.stop("nope").is_none());
    }

    /// A capture that holds its total is over, and what it holds is final: a later report folds nothing, even one
    /// from a worker that sorts first, and a final only says why its worker stopped.
    #[test]
    fn a_capture_that_holds_its_total_takes_nothing_more() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(2),
                ..request(Some(60))
            },
            expect(&["w1", "w2", "w3"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        for worker in ["w1", "w2", "w3"] {
            captures.invitations_for(worker, "prod-west", |_| None);
        }

        captures.record(progress_report("s1", "w2", &["c", "d"]));
        assert!(captures.status("s1").unwrap().done, "it holds its total");

        captures.record(progress_report("s1", "w1", &["a"]));
        assert_eq!(
            held(&captures.batches("s1").unwrap()),
            vec![("w2", "c"), ("w2", "d")],
            "what the capture showed when it finished is what it holds"
        );

        captures.record(report("s1", "w3", &["z"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(
            held(&captures.batches("s1").unwrap()),
            vec![("w2", "c"), ("w2", "d")],
            "a final folds nothing either"
        );
        assert_eq!(status.ended, vec![("w3".to_string(), CaptureEnd::Matches)]);
        assert_eq!(status.waiting_on, vec!["w1".to_string(), "w2".to_string()]);
    }

    /// A worker's report of the records a block holds: each under `__exception.message`, `why`.
    fn held_report(session: &str, worker: &str, why: &str) -> CaptureReport {
        let mut report = progress_report(session, worker, &["blocked"]);
        let batch = &mut report.batches[0];
        batch.columns.insert(
            0,
            crate::heartbeat::CaptureColumn {
                name: crate::worker::capture::rows::EXCEPTION_MESSAGE.to_string(),
                ty: "str".to_string(),
            },
        );
        batch.rows[0].values.insert(0, serde_json::Value::from(why));
        report
    }

    /// Rows a block holds take the total before any other worker's, whatever the workers' names: they are what a
    /// capture of something blocked is opened to see.
    #[test]
    fn held_rows_take_the_total_first() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(2),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            expect(&["w2"]),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        for worker in ["w1", "w2"] {
            captures.invitations_for(worker, "prod-west", |_| None);
        }

        captures.record(held_report("s1", "w2", "refused"));
        captures.record(progress_report("s1", "w1", &["a", "b"]));
        let status = captures.status("s1").unwrap();
        assert!(status.done);
        assert_eq!(
            held(&captures.batches("s1").unwrap()),
            vec![("w2", "refused"), ("w1", "a")]
        );
    }

    /// A capture's total does not end it before every worker holding rows for it has reported: whichever worker's
    /// heartbeat lands first would otherwise fill it.
    #[test]
    fn a_capture_waits_for_the_workers_holding_rows_before_its_total_ends_it() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(2),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            expect(&["w2"]),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        for worker in ["w1", "w2"] {
            captures.invitations_for(worker, "prod-west", |_| None);
        }

        captures.record(progress_report("s1", "w1", &["a", "b"]));
        assert!(
            !captures.status("s1").unwrap().done,
            "w2 holds rows and has not reported"
        );

        captures.record(held_report("s1", "w2", "refused"));
        let status = captures.status("s1").unwrap();
        assert!(status.done);
        assert_eq!(
            held(&captures.batches("s1").unwrap()),
            vec![("w2", "refused"), ("w1", "a")]
        );
    }

    /// Once over, a capture stays over. A report that would push the fold past the byte ceiling and leave it short
    /// of its total is not folded, so the capture never reads as running again and invites nobody.
    #[test]
    fn a_finished_capture_stays_finished_when_a_later_report_would_cross_the_byte_ceiling() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(2),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);

        captures.record(progress_report("s1", "w2", &["x", "y"]));
        assert!(captures.status("s1").unwrap().done, "it holds its total");

        let whole_ceiling = "a".repeat(SESSION_BYTES_CEILING);
        captures.record(progress_report("s1", "w1", &[whole_ceiling.as_str()]));
        let status = captures.status("s1").unwrap();
        assert!(status.done, "still over");
        assert_eq!(held(&captures.batches("s1").unwrap()), vec![("w2", "x"), ("w2", "y")]);
        assert!(!status.truncated, "nothing it holds was dropped");
        assert!(
            captures.invitations_for("w3", "prod-west", |_| None).is_empty(),
            "a finished capture invites nobody"
        );
    }

    /// Stop ends a capture still running. One already over is answered as it ended, and a final that lands after
    /// still says why its worker stopped.
    #[test]
    fn stopping_a_finished_capture_leaves_it_finished() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(1),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        captures.record(progress_report("s1", "w1", &["a"]));

        let status = captures.stop("s1").expect("open");
        assert!(status.done && !status.stopped, "it finished on its total, and says so");

        captures.record(report("s1", "w1", &["a"]));
        assert_eq!(
            captures.status("s1").unwrap().ended,
            vec![("w1".to_string(), CaptureEnd::Matches)]
        );
    }

    /// Every worker a capture expected or invited is named, with where it stands. A worker whose records the fold
    /// pushed out is still filling, and a worker invited after the capture opened is named too.
    #[test]
    fn every_worker_in_a_capture_is_named_with_where_it_stands() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(2),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        for worker in ["w2", "w1", "w3"] {
            captures.invitations_for(worker, "prod-west", |_| None);
        }

        captures.record(progress_report("s1", "w2", &["x"]));
        captures.record(progress_report("s1", "w1", &["a", "b"]));
        let status = captures.status("s1").unwrap();
        assert!(status.done, "it holds its total");
        assert_eq!(
            workers(&status),
            vec![
                ("w1", WorkerState::Filling),
                ("w2", WorkerState::Filling),
                ("w3", WorkerState::Waiting),
            ]
        );
        assert!(
            held(&captures.batches("s1").unwrap()).iter().all(|(w, _)| *w == "w1"),
            "w2 is filling with nothing held: the fold kept w1's"
        );

        captures.record(report("s1", "w3", &[]));
        let status = captures.status("s1").unwrap();
        assert_eq!(
            workers(&status),
            vec![
                ("w1", WorkerState::Filling),
                ("w2", WorkerState::Filling),
                ("w3", WorkerState::Answered),
            ]
        );
    }

    /// A capture that is over, or gone, is listed to nobody. Its absence from the heartbeat's answer is what tells a
    /// worker to let go.
    #[test]
    fn a_capture_that_is_over_is_listed_to_nobody() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(captures.invitations_for("w1", "prod-west", |_| None).len(), 1);
        captures.stop("s1");
        assert!(
            captures.invitations_for("w1", "prod-west", |_| None).is_empty(),
            "the worker running it is not asked again"
        );
        assert!(
            captures.invitations_for("w9", "prod-west", |_| None).is_empty(),
            "and nobody new is asked"
        );

        captures.open(
            "s2".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s2".to_string(),
                config: None,
            },
        );
        let listed: Vec<String> = captures
            .invitations_for("w1", "prod-west", |_| None)
            .into_iter()
            .map(|i| i.session)
            .collect();
        assert_eq!(listed, vec!["s2".to_string()]);
        captures.close("s2");
        assert!(captures.invitations_for("w1", "prod-west", |_| None).is_empty());
        assert!(captures.invitations_for("w9", "prod-west", |_| None).is_empty());
    }

    /// Every worker answers, and the leader merges them into one set of records.
    #[test]
    fn a_capture_merges_every_workers_answer() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );

        assert_eq!(captures.invitations_for("w1", "prod-west", |_| None).len(), 1);
        assert_eq!(captures.invitations_for("w2", "prod-west", |_| None).len(), 1);
        captures.record(report("s1", "w1", &["a", "b"]));
        assert!(!captures.status("s1").unwrap().done, "w2 has not answered");

        captures.record(report("s1", "w2", &["c"]));
        let status = captures.status("s1").unwrap();
        assert!(status.done, "every invited worker answered");
        assert_eq!(count(&status), 3);
        assert_eq!(
            workers(&status),
            vec![("w1", WorkerState::Answered), ("w2", WorkerState::Answered)]
        );
    }

    /// A worker that has answered is not invited again: it is finished with this session, and a second invitation
    /// would start a second capture under the same id.
    #[test]
    fn a_worker_that_answered_is_not_invited_again() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));
        assert!(captures.invitations_for("w1", "prod-west", |_| None).is_empty());
    }

    /// A second report from one worker is dropped rather than counted twice: an invitation repeats on every
    /// heartbeat, so a report crossing one in flight is ordinary.
    #[test]
    fn a_repeated_report_is_not_merged_twice() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));
        captures.record(report("s1", "w1", &["a"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(count(&status), 1);
        assert_eq!(status.ended.len(), 1, "the repeat is not a second answer");
    }

    /// A worker still filling shows up in the sample as it goes: a progress report merges the same way a final
    /// one does, and does not answer the capture.
    #[test]
    fn a_progress_report_grows_the_sample_without_finishing_it() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);

        captures.record(progress_report("s1", "w1", &["a"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(count(&status), 1);
        assert!(!status.done, "a progress report is not an answer");
        assert_eq!(workers(&status), vec![("w1", WorkerState::Filling)]);
    }

    /// A report of every row a worker holds replaces what its reports carried before rather than adding to it: two
    /// reports of a growing list must not double what it already had.
    #[test]
    fn a_later_report_replaces_a_workers_earlier_one_rather_than_adding_to_it() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);

        captures.record(progress_report("s1", "w1", &["a"]));
        captures.record(progress_report("s1", "w2", &["x"]));
        captures.record(progress_report("s1", "w1", &["a", "b", "c"]));
        assert_eq!(
            count(&captures.status("s1").unwrap()),
            4,
            "w1's three plus w2's one, not w1's four counted twice"
        );

        captures.record(report("s1", "w1", &["a", "b", "c"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(count(&status), 4, "the final report named the same records again");
        assert!(!status.done, "w2 has not answered yet");
        assert_eq!(status.waiting_on, vec!["w2".to_string()]);
    }

    /// The rows after the ones a worker's reports carried are added to them, and the capture's revision moves.
    #[test]
    fn a_report_of_the_rows_after_the_last_adds_them() {
        let captures = one_worker_capture();
        captures.record(growth("s1", "w1", 0, &["a"]));
        let first = captures.status("s1").unwrap().revision;
        captures.record(growth("s1", "w1", 1, &["b", "c"]));
        let status = captures.status("s1").unwrap();
        assert_eq!(raws(&captures), vec!["a", "b", "c"]);
        assert!(status.revision > first, "what a reader is shown changed");
        assert!(!status.done, "growth is not an answer");
    }

    /// A report that does not follow on from what the worker's reports carried, after one was lost on the way, adds
    /// nothing, and neither does any after it; the final report carries every row.
    #[test]
    fn a_report_that_does_not_follow_on_waits_for_the_final_one() {
        let captures = one_worker_capture();
        captures.record(growth("s1", "w1", 0, &["a"]));
        captures.record(growth("s1", "w1", 2, &["c"]));
        captures.record(growth("s1", "w1", 3, &["d"]));
        assert_eq!(raws(&captures), vec!["a"], "the report of `b` never came");

        captures.record(report("s1", "w1", &["a", "b", "c", "d"]));
        assert_eq!(raws(&captures), vec!["a", "b", "c", "d"]);
        assert!(captures.status("s1").unwrap().done);
    }

    /// A restarted runtime's session starts over from no rows: its growth does not follow on from what the leader
    /// holds from the attempt before, so it adds nothing to it.
    #[test]
    fn growth_from_a_session_started_over_adds_nothing() {
        let captures = one_worker_capture();
        captures.record(growth("s1", "w1", 0, &["a", "b"]));
        captures.record(growth("s1", "w1", 0, &["x"]));
        assert_eq!(raws(&captures), vec!["a", "b"]);
    }

    /// Rows the session's byte ceiling trims are still counted as carried, so the worker's next report follows on.
    /// What it adds is past the trimmed row, so it is trimmed too, as in a report of every row.
    #[test]
    fn rows_the_ceiling_trims_still_count_as_carried() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        let over_half = "x".repeat(SESSION_BYTES_CEILING / 2 + 1);
        captures.record(growth("s1", "w1", 0, &[&over_half]));
        captures.record(growth("s1", "w2", 0, &[&over_half]));
        captures.record(growth("s1", "w2", 1, &["y"]));

        let sessions = captures.sessions.lock();
        let session = &sessions["s1"];
        assert!(session.truncated, "w2's first row was past the ceiling");
        assert_eq!(session.received["w2"], 2, "the report of `y` followed on");
        assert_eq!(rows_in(&session.per_worker["w2"]), 0, "`y` came after the trimmed row");
    }

    /// A capture of one worker, `w1`, invited.
    fn one_worker_capture() -> Captures {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures
    }

    /// A worker still filling, reporting the rows `raws` after the `from` its reports carried before.
    fn growth(session: &str, worker: &str, from: usize, raws: &[&str]) -> CaptureReport {
        CaptureReport {
            from: Some(from),
            ..progress_report(session, worker, raws)
        }
    }

    /// Every row `s1` holds, by its `_raw`.
    fn raws(captures: &Captures) -> Vec<String> {
        (captures.batches("s1").unwrap().iter())
            .flat_map(|b| b.rows.iter().map(|r| r.values[0].as_str().unwrap().to_string()))
            .collect()
    }

    /// A worker that has answered is done talking: a progress report arriving after its final one -- offered late,
    /// or crossing it in flight -- changes nothing.
    #[test]
    fn a_progress_report_after_a_worker_has_answered_is_ignored() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);

        captures.record(report("s1", "w1", &["a", "b"]));
        captures.record(progress_report("s1", "w1", &["a", "b", "c"]));

        let status = captures.status("s1").unwrap();
        assert_eq!(
            count(&status),
            2,
            "the late progress report did not reopen what had already answered"
        );
        assert!(status.done);
    }

    /// A restarted runtime re-admits its session fresh and starts filling from nothing: its own early reports
    /// must not erase what an earlier attempt already gave the leader before it crashed.
    #[test]
    fn a_smaller_report_never_erases_what_a_worker_already_gave() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);

        captures.record(progress_report("s1", "w1", &["a", "b", "c"]));
        assert_eq!(count(&captures.status("s1").unwrap()), 3);

        captures.record(progress_report("s1", "w1", &["x"]));
        assert_eq!(
            count(&captures.status("s1").unwrap()),
            3,
            "the smaller report from the restarted worker did not erase the earlier attempt's records"
        );
    }

    /// `per_worker` holds only what `recompute` kept, so a fleet's reports cost the leader one session's bound
    /// however many workers send them.
    #[test]
    fn a_workers_stored_copy_is_trimmed_to_what_the_fold_kept() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(3),
                ..request(Some(60))
            },
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);

        captures.record(progress_report("s1", "w1", &["a", "b"]));
        captures.record(progress_report("s1", "w2", &["c", "d"]));
        assert!(captures.status("s1").unwrap().done, "it holds its total");

        let sessions = captures.sessions.lock();
        let session = sessions.get("s1").unwrap();
        assert_eq!(rows_in(&session.per_worker["w1"]), 2, "all of w1's report fit");
        assert_eq!(
            rows_in(&session.per_worker["w2"]),
            1,
            "w2 keeps only the record that reached the total, and what was past it is gone from memory too"
        );
    }

    /// A report is read under the memory reports are read in: what it holds is given back once it is let go, and one
    /// that finds no room is refused as busy, to be offered again.
    #[tokio::test]
    async fn a_report_is_read_under_the_memory_reports_are_read_in() {
        let captures = Captures::default();
        let body = || axum::body::Body::from(serde_json::to_vec(&report("s1", "w1", &["a"])).unwrap());

        let (read, grant) = captures.read_report(body()).await.unwrap();
        assert_eq!(read.batches, report("s1", "w1", &["a"]).batches);
        assert!(
            grant.bytes() >= MAX_BYTES_CEILING,
            "it holds what a report may hold once read"
        );
        drop(grant);
        assert_eq!(captures.reading.held(), 0, "and gives it back");

        let mut others = captures.reading.grant();
        assert!(others.try_add(READING_BYTES - MAX_BYTES_CEILING).unwrap());
        assert_eq!(captures.read_report(body()).await.unwrap_err(), ReportRefused::Busy);
        drop(others);
        assert!(captures.read_report(body()).await.is_ok(), "read once there is room");
    }

    /// A report past the limit is refused as it arrives, before it is all held.
    #[tokio::test]
    async fn a_report_past_the_limit_is_refused() {
        let captures = Captures::default();
        // Zeros, which the allocator hands over untouched: what is refused is never written.
        let past = axum::body::Body::from(vec![0u8; REPORT_BODY_LIMIT + 1]);
        assert!(matches!(
            captures.read_report(past).await,
            Err(ReportRefused::TooLarge(_))
        ));
        let unreadable = axum::body::Body::from("{");
        assert!(matches!(
            captures.read_report(unreadable).await,
            Err(ReportRefused::Unreadable(_))
        ));
        assert_eq!(captures.reading.held(), 0, "a refused report holds nothing");
    }

    /// `truncated` must not clear once a later report's own recompute no longer has the evidence: the worker
    /// that got cut was already trimmed to nothing, so a later fold over it alone finds nothing to trip the
    /// ceiling and would otherwise conclude, wrongly, that nothing was ever dropped.
    #[test]
    fn truncated_stays_true_after_a_later_report_from_an_unrelated_worker() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);

        // Records sized so that w1's report fills the byte ceiling exactly: nothing of w1's is past it, and w2's
        // one record is.
        // Each record costs its row and its one value beside its text, and the batch's one column costs its own
        // once; the last record takes up what that leaves.
        let row = std::mem::size_of::<CapturedRow>() + std::mem::size_of::<serde_json::Value>();
        let header = progress_report("s1", "w1", &[]).batches[0].header_size();
        let big = "x".repeat(SESSION_BYTES_CEILING / 16 - row);
        let last = "x".repeat(SESSION_BYTES_CEILING / 16 - row - header);
        let refs: Vec<&str> = (0..15).map(|_| big.as_str()).chain([last.as_str()]).collect();
        captures.record(progress_report("s1", "w1", &refs));
        assert!(
            !captures.status("s1").unwrap().truncated,
            "w1's records fit the ceiling exactly"
        );
        captures.record(report("s1", "w2", &["z"]));
        assert!(captures.status("s1").unwrap().truncated, "w2's record did not fit");

        // Sixteen held of a hundred, and w1 still owed: the capture runs. w1 answers with what it already had --
        // nothing new, and it fits whole. w2's own entry is already empty from the earlier trim, so this fold finds
        // nothing past the ceiling.
        captures.record(report("s1", "w1", &refs));
        assert!(
            captures.status("s1").unwrap().truncated,
            "the earlier loss must stay reported even though this fold alone would not rediscover it"
        );
    }

    /// Every worker's batch keeps its own copy of the columns, so a wide header two workers share counts twice
    /// against the ceiling, not once.
    #[test]
    fn each_workers_copy_of_a_shared_header_counts_against_the_ceiling() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        let wide = |worker: &str| {
            let mut report = report("s1", worker, &["a"]);
            report.batches[0].columns[0].name = "x".repeat(SESSION_BYTES_CEILING / 2);
            report
        };
        captures.record(wide("w1"));
        captures.record(wide("w2"));
        let status = captures.status("s1").unwrap();
        assert_eq!(held(&captures.batches("s1").unwrap()), [("w1", "a")]);
        assert!(status.truncated);
    }

    /// A fleet where some worker never answers still finishes, on the deadline.
    #[test]
    fn a_capture_finishes_on_its_deadline_with_a_silent_worker() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(1)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.invitations_for("w2", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));

        let status = captures.status("s1").unwrap();
        assert!(!status.done, "w2 is still owed, and the deadline has not passed");

        std::thread::sleep(Duration::from_millis(1100));
        let status = captures.status("s1").unwrap();
        assert!(status.done, "the deadline finished it");
        assert_eq!(count(&status), 1, "with what did arrive");
    }

    /// `done` is not keyed on the workers that happen to have heartbeated: the first worker to be invited and answer
    /// would then finish the capture, a worker that had not heartbeated yet would never be asked, and the sample
    /// would silently be one worker's.
    #[test]
    fn a_capture_is_not_finished_by_the_first_worker_to_answer() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1", "w2"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );

        // Only w1 has heartbeated so far, and it answers immediately.
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));

        let status = captures.status("s1").unwrap();
        assert!(!status.done, "w2 was always expected and has not answered");
        assert_eq!(status.waiting_on, vec!["w2".to_string()]);

        // w2 heartbeats late and is still handed the invitation.
        assert_eq!(
            captures.invitations_for("w2", "prod-west", |_| None).len(),
            1,
            "a capture that is not finished still invites"
        );
        captures.record(report("s1", "w2", &["b"]));
        let status = captures.status("s1").unwrap();
        assert!(status.done);
        assert_eq!(count(&status), 2);
        assert!(status.waiting_on.is_empty());
    }

    /// A worker is handed only the captures opened against its own group.
    #[test]
    fn a_worker_is_not_invited_to_another_groups_capture() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );

        assert!(
            captures
                .invitations_for("w-elsewhere", "prod-east", |_| None)
                .is_empty(),
            "another group's worker is not invited"
        );
        assert_eq!(captures.invitations_for("w1", "prod-west", |_| None).len(), 1);
    }

    /// A capture keeps the group it was opened against for its whole life, and a closed one names none.
    #[test]
    fn a_capture_keeps_its_group() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(captures.group("s1").as_deref(), Some("prod-west"));
        captures.stop("s1");
        assert_eq!(captures.group("s1").as_deref(), Some("prod-west"));
        captures.close("s1");
        assert_eq!(captures.group("s1"), None);
        assert_eq!(captures.group("unknown"), None);
    }

    /// A worker learns a session id only by being handed one, so a report from a worker nobody invited is not a late
    /// answer -- it is records the leader never asked for.
    #[test]
    fn a_report_from_a_worker_that_was_never_invited_is_refused() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        captures.record(report("s1", "impostor", &["forged", "forged"]));

        let status = captures.status("s1").unwrap();
        assert!(count(&status) == 0, "nothing uninvited was merged");
        assert_eq!(
            workers(&status),
            vec![("w1", WorkerState::Waiting)],
            "and the impostor is nobody the capture names"
        );
    }

    /// A request past a ceiling is clamped, and the total's ceiling is what a sample holds.
    #[test]
    fn a_request_past_a_ceiling_is_clamped() {
        let captures = Captures::default();
        let invitation = captures.open(
            "s1".to_string(),
            CaptureRequest {
                max_matches: Some(usize::MAX),
                max_bytes: Some(usize::MAX),
                deadline_secs: Some(u64::MAX),
                ..request(None)
            },
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(invitation.max_matches, crate::config_file::MAX_SAMPLE_RECORDS);
        assert_eq!(invitation.max_bytes, MAX_BYTES_CEILING);
        assert_eq!(invitation.deadline_secs, MAX_DEADLINE_SECS);
    }

    /// The latest is where a capture reads from with no start, so asking for it is asking for no start: the capture
    /// taps a deployment that reads the source rather than reading it again.
    #[test]
    fn a_start_at_the_latest_is_no_start() {
        use crate::config_file::StartPositionDto;
        let captures = Captures::default();
        let open = |id: &str, start| {
            captures.open(
                id.to_string(),
                CaptureRequest { start, ..request(None) },
                expect(&["w1"]),
                Default::default(),
                Vec::new(),
                Opened {
                    owner: id.to_string(),
                    config: None,
                },
            )
        };
        assert_eq!(open("s1", Some(StartPositionDto::Latest)).start, None);
        assert_eq!(
            open("s2", Some(StartPositionDto::Earliest)).start,
            Some(StartPositionDto::Earliest)
        );
    }

    /// Nothing collects a capture nobody came back for, so the sweep is what stops finished sessions accumulating:
    /// one nobody reads goes after the idle time, and any goes after the most it is held for.
    #[test]
    fn the_sweep_drops_a_finished_session_nobody_read_and_any_held_too_long() {
        let captures = Captures::default();
        // One expected worker, which answers: the session is finished and nobody ever collects it.
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "alice".to_string(),
                config: None,
            },
        );
        captures.invitations_for("w1", "prod-west", |_| None);
        captures.record(report("s1", "w1", &["a"]));
        assert!(captures.status("s1").unwrap().done);

        captures.sweep(Duration::from_secs(3600), Duration::from_secs(3600));
        assert!(captures.status("s1").is_some(), "read within the idle time");

        std::thread::sleep(Duration::from_millis(50));
        captures.sweep(Duration::from_millis(40), Duration::from_secs(3600));
        assert!(
            captures.status("s1").is_none(),
            "nobody read it for longer than the idle time"
        );

        // A running capture is never idle, but is held no longer than the most.
        captures.open(
            "s2".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "bob".to_string(),
                config: None,
            },
        );
        std::thread::sleep(Duration::from_millis(50));
        captures.sweep(Duration::from_millis(40), Duration::from_secs(3600));
        assert!(captures.status("s2").is_some(), "still running");
        captures.sweep(Duration::from_secs(3600), Duration::from_millis(40));
        assert!(captures.status("s2").is_none(), "held past the most");
    }

    /// A person holds one capture: opening another drops the first, running or not, and leaves everyone else's.
    #[test]
    fn a_new_capture_replaces_its_owners_last() {
        let captures = Captures::default();
        for (id, owner) in [("s1", "alice"), ("s2", "bob"), ("s3", "alice")] {
            captures.open(
                id.to_string(),
                request(Some(60)),
                expect(&["w1"]),
                Default::default(),
                Vec::new(),
                Opened {
                    owner: owner.to_string(),
                    config: None,
                },
            );
        }
        assert!(captures.status("s1").is_none(), "alice's first, replaced");
        assert!(captures.status("s2").is_some(), "bob's own");
        assert_eq!(captures.held_by("alice").as_deref(), Some("s3"));
        assert_eq!(captures.owner("s2").as_deref(), Some("bob"));
    }

    /// Every running capture is charged all it may grow to, so once they fill the ceiling a new one drops the oldest.
    #[test]
    fn a_new_capture_past_the_ceiling_drops_the_oldest() {
        let captures = Captures::default();
        let fit = HELD_BYTES_CEILING / SESSION_BYTES_CEILING;
        for i in 0..=fit {
            captures.open(
                format!("s{i}"),
                request(Some(60)),
                expect(&["w1"]),
                Default::default(),
                Vec::new(),
                Opened {
                    owner: format!("owner{i}"),
                    config: None,
                },
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(captures.status("s0").is_none(), "the oldest made room");
        assert!((1..=fit).all(|i| captures.status(&format!("s{i}")).is_some()));

        // A finished capture gives back all but what its records hold, so it leaves room for running ones.
        captures.stop("s1");
        captures.open(
            "late".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "late".to_string(),
                config: None,
            },
        );
        assert!(
            (1..=fit).all(|i| captures.status(&format!("s{i}")).is_some()),
            "an empty finished capture took no room"
        );
        assert_eq!(
            captures.held.held(),
            fit * SESSION_BYTES_CEILING,
            "each running capture holds all it may grow to, and the finished one what it holds"
        );
        captures.close("late");
        assert_eq!(
            captures.held.held(),
            (fit - 1) * SESSION_BYTES_CEILING,
            "closing a capture gives back what it held"
        );
    }

    /// A capture at a destination says so in its status, which is how a save knows to refuse it: what a destination
    /// sends is not what a pipeline takes in.
    #[test]
    fn a_destination_capture_names_its_destination() {
        let captures = Captures::default();
        let invitation = captures.open(
            "s1".to_string(),
            CaptureRequest {
                source: None,
                destination: Some("es".to_string()),
                ..request(Some(60))
            },
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        assert_eq!(invitation.destination.as_deref(), Some("es"));
        assert!(invitation.source.is_none());
        assert_eq!(captures.status("s1").unwrap().destination.as_deref(), Some("es"));
        assert!(captures.status("s1").unwrap().source.is_none());
        assert!(captures.status("s1").is_some_and(|s| !s.done));
    }

    /// A source's capture names the source, so a sample saved from it later stands for that source.
    #[test]
    fn a_source_capture_names_its_source() {
        let captures = Captures::default();
        captures.open(
            "s1".to_string(),
            request(Some(60)),
            expect(&["w1"]),
            Default::default(),
            Vec::new(),
            Opened {
                owner: "s1".to_string(),
                config: None,
            },
        );
        let status = captures.status("s1").unwrap();
        assert_eq!(status.source.as_deref(), Some("orders"));
        assert!(status.destination.is_none());
    }
}
