use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::DataType;
use crate::core::ctx::Ctx;
use crate::core::error::ErrorSink;
use crate::expr::eval::eval;
use crate::expr::ir::{Ir, flatten};
use crate::heartbeat::{CaptureBatch, CaptureColumn, CaptureEnd, CaptureInvitation, CaptureReport, CapturedRow};
use crate::io::{DecodedBatch, SourceRecord};
use crate::memory_bank::{MemoryAccount, MemoryBank, MemoryGrant};
use crate::plan::compile::parse;
use crate::plan::compile::{compile_patterns, ingest_fields};
use crate::plan::fields::SourceMeta;
use crate::plan::resolve::{ResourceBuilder, SymbolTable, resolve};
use crate::sync::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::rows::{AtDestination, EXCEPTION_MESSAGE, held_row, noted_by_row, raw_row, source_columns, source_row};

/// A compiled filter, or nothing when the invitation carried none.
#[derive(Debug)]
pub struct Filter {
    ir: Option<Ir>,
    patterns: crate::core::id::ById<crate::core::id::PatternId, crate::core::ctx::CompiledPattern>,
    meta: SourceMeta,
    /// The captured source's name, what `__source.name` reads.
    source: String,
}

impl Filter {
    /// Compile `src` against the record and what `meta` declares -- the same symbol table a route condition resolves
    /// against, because both run at the same moment: before a pipeline exists to have parsed anything. `source` is the
    /// name of the source it filters.
    pub fn compile(src: Option<&str>, meta: SourceMeta, source: &str) -> Result<Filter, String> {
        let Some(src) = src else {
            return Ok(Filter::none(meta, source));
        };
        let mut res = ResourceBuilder::default();
        let ast = parse(src, None).map_err(|e| e.to_string())?;
        let mut syms = SymbolTable::new(&ingest_fields(&meta));
        let ir = flatten(resolve(&ast, &mut syms, &mut res).map_err(|e| e.to_string())?);
        let ir = crate::topology::condition(ir, src, "a capture filter").map_err(|e| e.to_string())?;
        let patterns = compile_patterns(&res.patterns).map_err(|e| e.to_string())?;
        Ok(Filter {
            ir: Some(ir),
            patterns,
            meta,
            source: source.to_string(),
        })
    }

    /// A filter that keeps every record.
    fn none(meta: SourceMeta, source: &str) -> Filter {
        Filter {
            ir: None,
            patterns: Default::default(),
            meta,
            source: source.to_string(),
        }
    }

    /// The rows of `decoded` the filter keeps; `decoded` is the records decoded as this filter's source declares
    /// them. All of them when there is no filter.
    ///
    /// A row the filter errors on is not kept: a capture that cannot say a record matched must not claim it did.
    pub fn keeps(&self, decoded: &DecodedBatch) -> Vec<bool> {
        let rows = decoded.batch.rows();
        let Some(ir) = &self.ir else {
            return vec![true; rows];
        };
        let mut pool = BufferPool::new();
        let mut errors = ErrorSink::new();
        let batch = &decoded.batch;

        let mut keep = vec![false; rows];
        {
            let mut ctx = Ctx::new(&mut pool, &mut errors);
            ctx.patterns = &self.patterns;
            let mask = eval(ir, batch, &mut ctx);
            if let Ok(b) = mask.bool() {
                for (row, k) in keep.iter_mut().enumerate() {
                    *k = b.validity.is_valid(row) && bits::get_row(b.values, row);
                }
            }
            mask.reclaim(&mut pool);
        }
        keep
    }
}

/// One capture in progress on this worker: what it keeps, what it has kept, and what stops it.
struct Session {
    pub(crate) invitation: CaptureInvitation,
    /// Which admission of its id this is. See [`Admitted`].
    pub(crate) admission: u64,
    /// Compiled once, when the session is admitted. A transform thread reaches this on every batch, and compiling
    /// there would put a parser on the hot path. Shared so a filter can run outside the lock that found it. `None` on
    /// a capture at a destination, whose filter reads a pipeline's output and is compiled where that is known.
    filter: Option<Arc<Filter>>,
    started: Instant,
    /// What it has kept: one batch per distinct column list, in the order each first appeared.
    batches: Vec<CaptureBatch>,
    /// How many rows `batches` holds in all.
    rows: usize,
    bytes: usize,
    /// Twice `bytes`, taken from the memory this worker's captures are charged to ([`Captures::charge_to`]): its rows,
    /// and the copy of them a report makes ([`Session::report`]), so a report never waits for room for its copy.
    memory: MemoryGrant,
    /// What this session already holds, where the source stamps a record with an identity. A source can be read
    /// twice at once -- a cold capture whose source a redeploy makes hot is tapped by the transform threads while
    /// its own consumer is still polling -- and the same record must appear in the sample once.
    seen: Option<HashSet<String>>,
    end: Option<CaptureEnd>,
    /// For each batch of `batches`, how many of its rows progress reports have already carried. A session with nothing
    /// past these has nothing new to say, so [`Session::progress`] is silent until it grows again.
    reported: Vec<usize>,
    /// What `reported`, `sql_reported` and `avro_reported` were before the last progress report, for
    /// [`Session::unsent`] to put back if that report did not go.
    before_progress: Option<Carried>,
    /// What Run found out about an SQL source's query, and whether a progress report has carried it since it
    /// changed.
    sql: Option<crate::heartbeat::SqlRun>,
    sql_reported: bool,
    /// The newest Avro writer's schema among the records it was offered, the fields that schema declares, and whether
    /// a progress report has carried them since they changed.
    avro_writer: Option<Arc<crate::io::avro::Parsed>>,
    avro: Vec<crate::heartbeat::AvroField>,
    avro_reported: bool,
    /// Set while this worker holds rows a block keeps for what the session captures and has not shown them yet. Until
    /// they are shown the session takes no other row and sends no report: the leader waits for this worker's first,
    /// and the rows it holds are what the capture is opened to see.
    awaiting_held: bool,
    /// Whether a progress report has gone to the leader. The first goes as soon as nothing is awaited, rows or none.
    reported_once: bool,
}

impl Session {
    /// A session over `invitation`. A filter that will not compile makes a session that is finished before it
    /// starts: the leader hears why rather than an empty sample that looks like a quiet source.
    fn new(invitation: CaptureInvitation, admission: u64) -> Session {
        let (filter, seen, end) = match (&invitation.source, &invitation.destination) {
            // What it keeps is what arrived, before there is a record for a filter to read or an identity to tell
            // apart.
            (Some(source), None) if invitation.raw => {
                (Some(Arc::new(Filter::none(source.kind.meta(), &source.id))), None, None)
            }
            (Some(source), None) => {
                let meta = source.kind.meta();
                // A source with no fields yet has its filter compiled once its query is described (`describe`).
                let filter = if source.kind.undeclared() {
                    None
                } else {
                    invitation.filter.as_deref()
                };
                let (filter, end) = match Filter::compile(filter, meta.clone(), &source.id) {
                    Ok(filter) => (filter, None),
                    Err(e) => {
                        tracing::warn!(
                            name: "filter_not_compiled", target: "captures",
                            subject = %invitation.session,
                            error = %e,
                            "a capture's filter would not compile, so it keeps every record it reads"
                        );
                        (Filter::none(meta.clone(), &source.id), Some(CaptureEnd::Failed(e)))
                    }
                };
                // A record's identity is the source's to declare. Where one is declared it is `(topic, partition,
                // offset)`, which is intrinsic to the record rather than to whoever read it, so two readers agree
                // on it.
                let seen = meta
                    .source_fields()
                    .iter()
                    .any(|f| f.0 == "__source.offset")
                    .then(HashSet::new);
                (Some(Arc::new(filter)), seen, end)
            }
            // A route run offers each row it finished once, so there is nothing to tell apart. Its filter is compiled
            // by each transform thread, against each route feeding the destination (`AtDestination`).
            (None, Some(_)) => (None, None, None),
            _ => {
                let why = "the capture names neither one source nor one destination".to_string();
                (None, None, Some(CaptureEnd::Failed(why)))
            }
        };
        Session {
            invitation,
            admission,
            filter,
            started: Instant::now(),
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            memory: MemoryGrant::nothing(),
            seen,
            end,
            reported: Vec::new(),
            before_progress: None,
            sql: None,
            sql_reported: true,
            avro_writer: None,
            avro: Vec::new(),
            avro_reported: true,
            awaiting_held: false,
            reported_once: false,
        }
    }

    /// Where this session would be shown rows a block keeps: the source it taps, or the destination it captures.
    fn held_at(&self) -> Option<HeldAt> {
        if self.invitation.raw {
            // A block holds records, which a capture as sent is never shown.
            return None;
        }
        match (self.invitation.tapped(), &self.invitation.destination) {
            (Some(source), _) => Some(HeldAt::Source(source.id.clone())),
            (None, Some(destination)) => Some(HeldAt::Destination(destination.clone())),
            (None, None) => None,
        }
    }

    /// Whether this session still wants records. A deadline that has passed ends it here rather than waiting for a
    /// record to arrive and notice -- a capture on a silent source has to finish too.
    fn open(&mut self) -> bool {
        if self.end.is_some() {
            return false;
        }
        if self.started.elapsed() >= Duration::from_secs(self.invitation.deadline_secs) {
            self.end = Some(CaptureEnd::Deadline);
            return false;
        }
        true
    }

    /// Whether this session takes the records a deployment reads from the source named `source`.
    fn reads(&self, source: &str) -> bool {
        !self.invitation.raw && self.invitation.tapped().is_some_and(|s| s.id == source)
    }

    /// Whether this session takes what arrives at the receiver named `source` that a deployment runs, as sent.
    fn reads_raw(&self, source: &str) -> bool {
        self.invitation.raw && self.invitation.tapped().is_some_and(|s| s.id == source)
    }

    /// Whether this session captures the destination named `destination`.
    fn sends(&self, destination: &str) -> bool {
        self.invitation.destination.as_deref() == Some(destination)
    }

    /// Take one row, under `columns`, if there is still room. Returns whether the session is still open afterward.
    ///
    /// A row already held is skipped and the session stays open: it is the same record, not a second one.
    ///
    /// A record a block holds is taken whether or not it is held already: the copy that was read as it arrived does not
    /// say why it blocked.
    fn offer(&mut self, columns: &[CaptureColumn], row: CapturedRow, held: bool) -> bool {
        if !self.open() {
            return false;
        }
        // Room is kept for what a block holds here, which is offered once it is shown.
        if self.awaiting_held && !held {
            return true;
        }
        if let Some(seen) = &mut self.seen
            && !held
        {
            let at = |name: &str| columns.iter().position(|c| c.name == name).map(|c| &row.values[c]);
            let identity = ["__source.topic", "__source.partition", "__source.offset"].map(at);
            if !seen.insert(serde_json::json!(identity).to_string()) {
                return true;
            }
        }
        let held = self.batches.iter().position(|b| b.columns == columns);
        let header = match held {
            Some(_) => 0,
            None => CaptureBatch::new(columns.to_vec()).header_size(),
        };
        let cost = header + row.size();
        // A row the worker has no memory left for ends the capture as its byte limit would: both are bytes it may
        // not hold.
        let room = self.bytes + cost <= self.invitation.max_bytes && self.memory.try_add(2 * cost).unwrap_or(false);
        if !room {
            self.end = Some(CaptureEnd::Bytes);
            return false;
        }
        self.bytes += cost;
        let batch = match held {
            Some(i) => &mut self.batches[i],
            None => {
                self.batches.push(CaptureBatch::new(columns.to_vec()));
                self.batches.last_mut().expect("just pushed")
            }
        };
        batch.rows.push(row);
        self.rows += 1;
        if self.rows >= self.invitation.max_matches {
            self.end = Some(CaptureEnd::Matches);
            return false;
        }
        true
    }

    /// This session's growth since its last progress report: the rows past what progress reports carried, with what
    /// Run and the newest Avro writer's schema told it. Nothing when it is closed or has nothing new. A closed session
    /// is [`Captures::finished`]'s to report, once, with every row and why it stopped -- this is only for one still
    /// filling.
    fn progress(&mut self, session: &str, worker_id: &str) -> Option<Report> {
        if !self.open() || self.awaiting_held {
            return None;
        }
        let carried: usize = self.reported.iter().sum();
        if self.reported_once && self.rows <= carried && self.sql_reported && self.avro_reported {
            return None;
        }
        let grown = (self.batches.iter().enumerate())
            .filter_map(|(i, batch)| {
                let from = self.reported.get(i).copied().unwrap_or(0);
                (batch.rows.len() > from).then(|| CaptureBatch {
                    columns: batch.columns.clone(),
                    rows: batch.rows[from..].to_vec(),
                })
            })
            .collect();
        let report = Report {
            report: CaptureReport {
                session: session.to_string(),
                worker_id: worker_id.to_string(),
                batches: grown,
                from: Some(carried),
                finished: None,
                sql: self.sql.clone(),
                avro: self.avro.clone(),
            },
            memory: self.memory.account().grant(),
        };
        self.before_progress = Some(Carried {
            rows: std::mem::replace(&mut self.reported, self.batches.iter().map(|b| b.rows.len()).collect()),
            sql: self.sql_reported,
            avro: self.avro_reported,
            once: self.reported_once,
        });
        self.reported_once = true;
        self.sql_reported = true;
        self.avro_reported = true;
        Some(report)
    }

    /// Takes back its last progress report, which did not go, so the next one carries the rows it carried.
    fn unsent(&mut self) {
        if let Some(before) = self.before_progress.take() {
            self.reported = before.rows;
            self.sql_reported = before.sql;
            self.avro_reported = before.avro;
            self.reported_once = before.once;
        }
    }

    /// A report of every row it holds, and why it ended. The copy of the rows it makes lies in the room the session
    /// took for it. The report's grant on the same account is what its line is charged to when it is sent.
    fn report(&self, session: &str, worker_id: &str, finished: CaptureEnd) -> Report {
        Report {
            report: CaptureReport {
                session: session.to_string(),
                worker_id: worker_id.to_string(),
                batches: self.batches.clone(),
                from: None,
                finished: Some(finished),
                sql: self.sql.clone(),
                avro: self.avro.clone(),
            },
            memory: self.memory.account().grant(),
        }
    }

    /// Takes `writer` as the newest Avro writer's schema the session was offered records of.
    fn read_with(&mut self, writer: &Arc<crate::io::avro::Parsed>) {
        if self.avro_writer.as_ref().is_some_and(|w| Arc::ptr_eq(w, writer)) {
            return;
        }
        self.avro = crate::io::avro::fields_of(writer);
        self.avro_writer = Some(writer.clone());
        self.avro_reported = false;
    }
}

/// What a session's progress reports have carried: how many rows of each of its batches; whether its SQL run and its
/// Avro fields were carried as they now stand; and whether a report had gone before the last.
#[derive(Debug)]
struct Carried {
    rows: Vec<usize>,
    sql: bool,
    avro: bool,
    /// Whether a progress report had gone before the last one.
    once: bool,
}

/// One admission of a capture session: the invitation it was admitted for, and which admission of that id it is. A
/// cold driver drives exactly this one. Its session id alone would not do: a session let go of can be admitted again
/// under the same id while the driver that served it is still in a poll, and that driver must end rather than take
/// the new admission for its own.
#[derive(Debug, Clone)]
pub struct Admitted {
    pub(crate) invitation: CaptureInvitation,
    pub(crate) admission: u64,
}

/// A session's report, with the grant its line is charged to while it is sent.
#[derive(Debug)]
pub struct Report {
    pub report: CaptureReport,
    pub(crate) memory: MemoryGrant,
}

impl std::ops::Deref for Report {
    type Target = CaptureReport;
    fn deref(&self) -> &CaptureReport {
        &self.report
    }
}

impl std::ops::DerefMut for Report {
    fn deref_mut(&mut self) -> &mut CaptureReport {
        &mut self.report
    }
}

/// The memory captures are charged to on a worker whose memory is not known: nothing bounds it.
fn unbounded() -> &'static Arc<MemoryAccount> {
    static UNBOUNDED: std::sync::LazyLock<Arc<MemoryAccount>> =
        std::sync::LazyLock::new(|| MemoryBank::new(usize::MAX).open(0));
    &UNBOUNDED
}

/// How long a worker keeps offering a finished capture to the leader before dropping it. Several heartbeats: a
/// leader unreachable for this long is not one still holding the session the records belong to.
const REPORT_GRACE: Duration = Duration::from_secs(60);

/// Every capture this worker is running, by session id.
///
/// A transform thread reaches this on every batch. Nobody is capturing in the common case, and `watching` answers
/// that from an atomic without taking the lock; when someone is, the filter runs between lock holds rather than
/// inside one, so evaluating a session's expression never paces another lane.
#[derive(Default)]
pub struct Captures {
    sessions: Mutex<HashMap<String, Session>>,
    /// How many sessions in the map read a source, and how many watch a destination, written under the same lock that
    /// changes it. Kept apart so a capture of one kind costs the other kind's threads nothing.
    reading: AtomicUsize,
    at_destinations: AtomicUsize,
    /// How many of the sessions reading a source read it as sent. What a receiver's tap asks on every read.
    reading_raw: AtomicUsize,
    /// The names in what this worker's deployment runs. Its sources decide whether a capture is served by tapping
    /// what is already flowing or by opening a consumer of its own, and a capture of a metrics source labels by it.
    pub(crate) deployed: Mutex<Arc<crate::metrics::Subjects>>,
    /// How many sessions this process has admitted. Numbers each admission.
    admissions: AtomicU64,
    /// The destinations an egress thread in this process is sending to, by the author's name. A capture at any other
    /// has nothing to read here.
    sending: Mutex<HashSet<String>>,
    /// How many things here hold rows a block keeps, by where a capture is shown them. Taken inside the sessions lock
    /// wherever both are, so a session admitted as a holder lets go is never left awaiting it.
    holders: Mutex<HashMap<HeldAt, usize>>,
    /// The memory a session admitted from now on charges its rows to ([`Captures::charge_to`]).
    memory: Mutex<Option<Arc<MemoryAccount>>>,
}

/// Where a worker holds rows a block keeps: a source whose block keeps records, or a destination that keeps rows it
/// refused. A capture of the one, or at the other, is shown them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum HeldAt {
    Source(String),
    Destination(String),
}

/// That something here holds rows a block keeps at `at`, from [`Captures::holding`] until this is dropped. A capture
/// there admitted meanwhile takes nothing else and reports nothing until it is shown them.
pub(crate) struct Holding {
    captures: Arc<Captures>,
    at: HeldAt,
}

impl Drop for Holding {
    fn drop(&mut self) {
        let mut sessions = self.captures.sessions.lock();
        let mut holders = self.captures.holders.lock();
        let Some(count) = holders.get_mut(&self.at) else {
            return;
        };
        *count -= 1;
        if *count > 0 {
            return;
        }
        holders.remove(&self.at);
        // Nothing here holds rows for them any more, so nothing will show them any.
        for s in sessions.values_mut() {
            if s.held_at().as_ref() == Some(&self.at) {
                s.awaiting_held = false;
            }
        }
    }
}

/// The session held under `id`, while it is admission `admission` of that id.
fn admitted_session<'a>(
    sessions: &'a mut HashMap<String, Session>,
    id: &str,
    admission: u64,
) -> Option<&'a mut Session> {
    sessions.get_mut(id).filter(|s| s.admission == admission)
}

impl Captures {
    /// Start any session in `invitations` this worker does not hold. An invitation repeats on every heartbeat while
    /// the leader lists it, so this is idempotent.
    ///
    /// Returns the sessions that were new, for the caller to open a source for where one is needed.
    pub fn admit(&self, invitations: &[CaptureInvitation]) -> Vec<Admitted> {
        let mut sessions = self.sessions.lock();
        let mut started = Vec::new();
        for invitation in invitations {
            if !sessions.contains_key(&invitation.session) {
                let admission = self.admissions.fetch_add(1, Ordering::Relaxed);
                let mut session = Session::new(invitation.clone(), admission);
                session.memory = self.memory.lock().as_ref().unwrap_or_else(|| unbounded()).grant();
                session.awaiting_held = session
                    .held_at()
                    .is_some_and(|at| self.holders.lock().contains_key(&at));
                sessions.insert(invitation.session.clone(), session);
                started.push(Admitted {
                    invitation: invitation.clone(),
                    admission,
                });
            }
        }
        self.recount(&sessions);
        started
    }

    /// Charges the rows of every session admitted from now on to `bank`, on an account that keeps `reserve`: captures
    /// hold their reserve, then what the bank lends while it has room, and a capture ends when there is none. A
    /// session admitted before keeps the memory it was admitted with.
    pub(crate) fn charge_to(&self, bank: &Arc<MemoryBank>, reserve: usize) {
        *self.memory.lock() = Some(bank.open(reserve));
    }

    /// Record what this worker's deployment reads, as `deploy` left it.
    ///
    /// A session still filling on a source the deployment now reads is dropped rather than reported, so the runtime
    /// serves it. It stopped filling the moment the deployment took the source, and the deployer hands the runtime
    /// only a session this process no longer holds: kept, it would sit unread until its deadline and answer with a
    /// partial sample. The leader lists a session to a worker until that worker answers or the capture is over, so
    /// the runtime is handed the same invitation on the next beat.
    ///
    /// One that already reached a bound is a finished answer and stays: it is what the leader asked for, nothing
    /// else is going to produce it, and the session it belongs to may expire before a replacement could.
    pub(crate) fn set_deployed(&self, deployed: &Arc<crate::metrics::Subjects>) {
        let mut sessions = self.sessions.lock();
        sessions.retain(|_, s| {
            !s.open()
                || !s
                    .invitation
                    .tapped()
                    .is_some_and(|source| deployed.sources.contains(&source.id))
        });
        self.recount(&sessions);
        *self.deployed.lock() = deployed.clone();
    }

    /// Note that something here holds rows a block keeps at `at`, until the returned [`Holding`] is dropped.
    pub(crate) fn holding(self: &Arc<Self>, at: HeldAt) -> Holding {
        *self.holders.lock().entry(at.clone()).or_default() += 1;
        Holding {
            captures: self.clone(),
            at,
        }
    }

    /// Note that an egress thread here sends to `destination`, so a capture there reads what it takes.
    pub(crate) fn send_to(&self, destination: &str) {
        self.sending.lock().insert(destination.to_string());
    }

    /// Note that nothing here sends to `destination` any more. A capture still filling there ends with what it has:
    /// it would otherwise wait out its deadline on a destination nothing feeds.
    pub(crate) fn stop_sending_to(&self, destination: &str) {
        self.sending.lock().remove(destination);
        for s in self.sessions.lock().values_mut() {
            if s.open() && s.sends(destination) {
                s.end = Some(CaptureEnd::Failed(format!(
                    "this worker stopped sending to destination {destination:?}"
                )));
            }
        }
    }

    /// Whether an egress thread here sends to `destination`.
    pub fn sends_to(&self, destination: &str) -> bool {
        self.sending.lock().contains(destination)
    }

    /// Every capture at a destination still taking rows. Asked by a transform thread on every attempt, so a worker
    /// running none answers from one atomic load and takes no lock.
    pub fn at_destinations(&self) -> Vec<AtDestination> {
        if self.at_destinations.load(Ordering::Relaxed) == 0 {
            return Vec::new();
        }
        let mut sessions = self.sessions.lock();
        sessions
            .iter_mut()
            .filter_map(|(id, s)| {
                let destination = s.invitation.destination.clone()?;
                s.open().then(|| AtDestination {
                    session: id.clone(),
                    admission: s.admission,
                    destination,
                    filter: s.invitation.filter.clone(),
                    wanted: s.invitation.max_matches.saturating_sub(s.rows),
                    room: s.invitation.max_bytes.saturating_sub(s.bytes),
                })
            })
            .collect()
    }

    /// Offer `rows`, each under its columns, to `at`'s session, while it is still that admission.
    pub(crate) fn offer_sent(&self, at: &AtDestination, rows: Vec<(Vec<CaptureColumn>, CapturedRow)>) {
        let mut sessions = self.sessions.lock();
        let Some(s) = admitted_session(&mut sessions, &at.session, at.admission) else {
            return;
        };
        for (columns, row) in rows {
            if !s.offer(&columns, row, false) {
                break;
            }
        }
    }

    /// Offer `rows`, which `destination` refused and keeps to send again, to every capture at it whose admission is not
    /// in `shown`, each under [`EXCEPTION_MESSAGE`], `why` of the same row, and add those admissions to `shown`. An
    /// admission no longer open leaves `shown`: rows can be held for as long as the destination refuses them, and
    /// captures come and go meanwhile.
    ///
    /// Every row is offered, whatever the capture's filter: that is compiled against a route's output on a transform
    /// thread, and these rows are what holds the destination up. Asked by an egress thread on every pass while it keeps
    /// refused rows, so a worker running no capture at a destination answers from one atomic load.
    pub(crate) fn offer_held_at(
        &self,
        destination: &str,
        shown: &mut HashSet<u64>,
        rows: &[crate::io::OwnedRecord],
        why: &[String],
    ) {
        if self.at_destinations.load(Ordering::Relaxed) == 0 {
            shown.clear();
            return;
        }
        let owed = self.owed(shown, |s| s.sends(destination));
        if owed.is_empty() {
            return;
        }
        // Outside the lock, which covers every session on this worker: each row's document is parsed here.
        let held: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(i, row)| held_row(row, why.get(i).map_or("", String::as_str)))
            .collect();
        let mut sessions = self.sessions.lock();
        for (session, admission) in &owed {
            let Some(s) = admitted_session(&mut sessions, session, *admission) else {
                continue;
            };
            for (columns, row) in &held {
                if !s.offer(columns, row.clone(), true) {
                    break;
                }
            }
            s.awaiting_held = false;
        }
        shown.extend(owed.into_iter().map(|(_, admission)| admission));
    }

    /// The open sessions `at` picks whose admission is not in `shown`, by id and admission: those held rows are still
    /// owed to. An admission no longer open leaves `shown`.
    fn owed(&self, shown: &mut HashSet<u64>, at: impl Fn(&Session) -> bool) -> Vec<(String, u64)> {
        let mut sessions = self.sessions.lock();
        let mut open = HashSet::new();
        let owed = sessions
            .iter_mut()
            .filter_map(|(id, s)| {
                if !(s.open() && at(s)) {
                    return None;
                }
                open.insert(s.admission);
                (!shown.contains(&s.admission)).then(|| (id.clone(), s.admission))
            })
            .collect();
        shown.retain(|admission| open.contains(admission));
        owed
    }

    /// End `at`'s session with `why`, for a filter that will not compile against a route feeding its destination. A
    /// later admission under the same id is left alone.
    pub(crate) fn fail_at(&self, at: &AtDestination, why: String) {
        let mut sessions = self.sessions.lock();
        if let Some(s) = admitted_session(&mut sessions, &at.session, at.admission) {
            s.end = Some(CaptureEnd::Failed(why));
        }
    }

    fn recount(&self, sessions: &HashMap<String, Session>) {
        let at_destinations = sessions.values().filter(|s| s.invitation.destination.is_some()).count();
        self.at_destinations.store(at_destinations, Ordering::Relaxed);
        self.reading.store(sessions.len() - at_destinations, Ordering::Relaxed);
        let raw = sessions.values().filter(|s| s.invitation.raw).count();
        self.reading_raw.store(raw, Ordering::Relaxed);
    }

    /// The tap a deployment attaches to the receiver it runs as `source`, for the captures of it as sent.
    pub(crate) fn raw_tap(self: &Arc<Self>, source: &str) -> Arc<dyn crate::io::raw::RawTap> {
        Arc::new(RawCapture {
            captures: self.clone(),
            at: RawAt::Deployed(source.to_string()),
        })
    }

    /// Offer `read` to every open session `at` names.
    fn offer_raw(&self, at: &RawAt, read: crate::io::raw::RawRead<'_>) {
        let (columns, row) = raw_row(read, at.source());
        let mut sessions = self.sessions.lock();
        for session in sessions.values_mut().filter(|s| at.takes(s)) {
            session.offer(&columns, row.clone(), false);
        }
    }

    /// Whether a deployment is reading `source` right now.
    fn is_deployed(&self, source: &str) -> bool {
        self.deployed.lock().sources.iter().any(|s| s == source)
    }

    /// Whether `admitted` needs no reader of its own: it names no source, so it was admitted finished, or a
    /// deployment reading its source serves it, as one does any session that does not read its source itself.
    pub(crate) fn served(&self, admitted: &Admitted) -> bool {
        let invitation = &admitted.invitation;
        invitation.source.is_none() || invitation.tapped().is_some_and(|source| self.is_deployed(&source.id))
    }

    /// Whether any session is watching `source`, by the name the author gave it. Checked before a batch's text is
    /// gathered, so a worker running no capture answers from one atomic load.
    pub(crate) fn watching(&self, source: &str) -> bool {
        if self.reading.load(Ordering::Relaxed) == 0 {
            return false;
        }
        self.sessions.lock().values_mut().any(|s| s.open() && s.reads(source))
    }

    /// Offer one batch to every session watching `source`, each keeping what its own filter matches.
    ///
    /// Called from a transform thread on the batch it is about to run. `decoded` is the batch's records as their
    /// source's `meta` declares them: what a filter reads and a captured record carries. The batch is already
    /// decoded, so a capture never decodes twice.
    pub(crate) fn tap(&self, source: &str, records: &[SourceRecord], meta: &SourceMeta, decoded: &DecodedBatch) {
        let watching: Vec<(String, u64)> = {
            let mut sessions = self.sessions.lock();
            sessions
                .iter_mut()
                .filter_map(|(id, s)| (s.reads(source) && s.open()).then(|| (id.clone(), s.admission)))
                .collect()
        };
        for (session, admission) in watching {
            self.fill(&session, admission, records, meta, decoded, None);
        }
    }

    /// Whether a session watching `source` has an admission not in `shown`: one a block's records are still owed to.
    pub(crate) fn owed_held(&self, source: &str, shown: &HashSet<u64>) -> bool {
        self.sessions
            .lock()
            .values_mut()
            .any(|s| s.open() && s.reads(source) && !shown.contains(&s.admission))
    }

    /// Offer the records a block holds on `source` to every session watching it whose admission is not in `shown`,
    /// each keeping what its own filter matches under [`EXCEPTION_MESSAGE`], `why` of the same record, and add those
    /// admissions to `shown`. An admission no longer open leaves `shown`.
    pub(crate) fn tap_held(
        &self,
        source: &str,
        shown: &mut HashSet<u64>,
        records: &[SourceRecord],
        meta: &SourceMeta,
        decoded: &DecodedBatch,
        why: &[String],
    ) {
        let watching = self.owed(shown, |s| s.reads(source));
        for (session, admission) in &watching {
            self.fill(session, *admission, records, meta, decoded, Some(why));
        }
        let mut sessions = self.sessions.lock();
        for (session, admission) in &watching {
            if let Some(s) = admitted_session(&mut sessions, session, *admission) {
                s.awaiting_held = false;
            }
        }
        shown.extend(watching.into_iter().map(|(_, admission)| admission));
    }

    /// Offer records to one admission of a session, for the cold path, which polls a source of its own.
    pub(crate) fn offer(
        &self,
        admitted: &Admitted,
        records: &[SourceRecord],
        meta: &SourceMeta,
        decoded: &DecodedBatch,
    ) {
        self.fill(
            &admitted.invitation.session,
            admitted.admission,
            records,
            meta,
            decoded,
            None,
        );
    }

    /// Keep what `session`'s filter matches, while the session held under that id is admission `admission`.
    ///
    /// The filter runs between the two lock holds rather than inside either. It builds a batch and evaluates an
    /// expression over every row, and one lock covers every session on this worker: held across that, a capture on
    /// one source would pace the transform threads of all the others.
    ///
    /// `why`, for records a block holds, says why each blocked, and is kept beside it as [`EXCEPTION_MESSAGE`].
    fn fill(
        &self,
        session: &str,
        admission: u64,
        records: &[SourceRecord],
        meta: &SourceMeta,
        decoded: &DecodedBatch,
        why: Option<&[String]>,
    ) {
        let filter = {
            let mut sessions = self.sessions.lock();
            let Some(s) = admitted_session(&mut sessions, session, admission) else {
                return;
            };
            if !s.open() {
                return;
            }
            let Some(filter) = s.filter.clone() else {
                return;
            };
            filter
        };
        // A session invited with a source declaration that differs from the running one's reads the records as the
        // session's declaration has them.
        let mut pool = BufferPool::new();
        let own = (filter.meta != *meta).then(|| {
            filter.meta.decode(
                records,
                Some(&decoded.raw(meta)),
                decoded.writers.as_ref(),
                Some(&filter.source),
                &mut pool,
            )
        });
        let rows: Vec<Option<CapturedRow>> = {
            let decoded = own.as_ref().unwrap_or(decoded);
            let fields = decoded.source_objects(&filter.meta);
            let noted = noted_by_row(decoded);
            (filter.keeps(decoded).iter().zip(&fields).enumerate())
                .map(|(row, (keep, source))| keep.then(|| source_row(&filter.meta, decoded, row, source, &noted[row])))
                .collect()
        };
        if let Some(own) = own {
            own.batch.reclaim(&mut pool);
        }

        let mut sessions = self.sessions.lock();
        let Some(s) = admitted_session(&mut sessions, session, admission) else {
            return;
        };
        if let Some(writer) = &decoded.writer {
            s.read_with(writer);
        }
        // A record polled before the reader saw this capture had its headers left behind. Kept, it would say it had
        // none; the capture starts with the first record that kept them instead.
        let has_headers = filter
            .meta
            .source_fields()
            .iter()
            .any(|(name, _)| *name == "__source.headers");
        let mut columns = source_columns(&filter.meta);
        // First, since why a record blocked is what a capture of a blocked source is opened to see.
        if why.is_some() {
            columns.insert(
                0,
                CaptureColumn {
                    name: EXCEPTION_MESSAGE.to_string(),
                    ty: DataType::Str.spell(),
                },
            );
        }
        for (i, row) in rows.into_iter().enumerate() {
            let Some(mut row) = row else { continue };
            let payload = decoded.payload[i] as usize;
            // A held record was polled before any capture of it, so it never kept its headers. It is shown without
            // them: it is the record that has to be found.
            if why.is_none() && has_headers && records[payload].headers.is_none() {
                continue;
            }
            if let Some(why) = why {
                row.values
                    .insert(0, why.get(payload).cloned().unwrap_or_default().into());
                for field in &mut row.failed {
                    *field += 1;
                }
            }
            if !s.offer(&columns, row, why.is_some()) {
                break;
            }
        }
    }

    /// Whether `admitted` is still held and still wants records. The cold driver's loop condition: false once its
    /// session is let go, even while a later admission holds the same id.
    pub(crate) fn open(&self, admitted: &Admitted) -> bool {
        let mut sessions = self.sessions.lock();
        admitted_session(&mut sessions, &admitted.invitation.session, admitted.admission).is_some_and(|s| s.open())
    }

    /// Keep what Run found out about `admitted`'s query. `meta`, where given, is the record the worker declared from
    /// the query's columns for a source that declared none, and the session's filter is compiled against it.
    pub(crate) fn describe(&self, admitted: &Admitted, run: crate::heartbeat::SqlRun, meta: Option<SourceMeta>) {
        let mut sessions = self.sessions.lock();
        let Some(s) = admitted_session(&mut sessions, &admitted.invitation.session, admitted.admission) else {
            return;
        };
        if let (Some(meta), Some(source)) = (meta, &s.invitation.source) {
            match Filter::compile(s.invitation.filter.as_deref(), meta, &source.id) {
                Ok(filter) => s.filter = Some(Arc::new(filter)),
                Err(e) => s.end = Some(CaptureEnd::Failed(e)),
            }
        }
        s.sql = Some(run);
        s.sql_reported = false;
    }

    /// Mark `admitted` finished with `reason`, for a source that would not open or a poll that failed. A later
    /// admission under the same id is left alone.
    pub(crate) fn fail(&self, admitted: &Admitted, reason: impl Into<String>) {
        let mut sessions = self.sessions.lock();
        if let Some(s) = admitted_session(&mut sessions, &admitted.invitation.session, admitted.admission) {
            s.end = Some(CaptureEnd::Failed(reason.into()));
        }
    }

    /// End `admitted` with what it has, for a capture that has read all its source gives it. It ends as at its match
    /// count, the bound a leader already knows: the sample is as large as it will get.
    pub(crate) fn end(&self, admitted: &Admitted) {
        let mut sessions = self.sessions.lock();
        if let Some(s) = admitted_session(&mut sessions, &admitted.invitation.session, admitted.admission)
            && s.open()
        {
            s.end = Some(CaptureEnd::Matches);
        }
    }

    /// End every session still filling, keeping what it has. For a runtime that is stopping: its records are
    /// worth more delivered short than lost with the process, and a leader that invites the session again gets a
    /// fresh one in the replacement, never these.
    pub(crate) fn end_all(&self, reason: &str) {
        for s in self.sessions.lock().values_mut() {
            if s.open() {
                s.end = Some(CaptureEnd::Failed(reason.to_string()));
            }
        }
    }

    /// Every finished session's report. A session that has hit a bound or run out of time is done; one still
    /// filling is left alone -- [`Captures::progress`] is its report, in the meantime.
    ///
    /// The session stays until [`Captures::sent`] says the leader has it, so a report that does not arrive is
    /// offered again on the next heartbeat. The leader keeps the first answer from each worker and ignores the
    /// rest, so sending one twice cannot double a sample. A session still unacknowledged [`REPORT_GRACE`] past its
    /// deadline is dropped.
    pub fn finished(&self, worker_id: &str) -> Vec<Report> {
        let mut sessions = self.sessions.lock();
        sessions.retain(|_, s| s.started.elapsed() < Duration::from_secs(s.invitation.deadline_secs) + REPORT_GRACE);
        self.recount(&sessions);

        sessions
            .iter_mut()
            .filter_map(|(id, s)| {
                let done = !s.open();
                done.then(|| s.report(id, worker_id, s.end.clone().unwrap_or(CaptureEnd::Deadline)))
            })
            .collect()
    }

    /// Every open session's growth since it last reported, one `CaptureReport` per session that has caught
    /// something new. Polled on the same schedule as [`Captures::finished`]; a session with nothing new since its
    /// last progress report is left out rather than repeating a list nothing changed.
    pub fn progress(&self, worker_id: &str) -> Vec<Report> {
        let mut sessions = self.sessions.lock();
        sessions
            .iter_mut()
            .filter_map(|(id, s)| s.progress(id, worker_id))
            .collect()
    }

    /// Takes back `session`'s last progress report, which did not go, so its next one carries that one's rows.
    pub(crate) fn unsent(&self, session: &str) {
        if let Some(s) = self.sessions.lock().get_mut(session) {
            s.unsent();
        }
    }

    /// Forget a session the leader has acknowledged.
    pub(crate) fn sent(&self, session: &str) {
        let mut sessions = self.sessions.lock();
        sessions.remove(session);
        self.recount(&sessions);
    }

    /// Let go of every session still filling that `listed` leaves out. The leader lists every capture it still
    /// wants from this worker on every heartbeat answer, so it wants nothing more from this worker of one it leaves
    /// out. The transform tap stops offering to it at once; a cold driver sees it gone at its next poll and drops its
    /// source and its copy of the lent credentials; the invitation, and what it lent, go with the session. A finished
    /// session stays until its report is sent: it is this worker's answer, and the leader still takes its reason.
    pub(crate) fn drop_unlisted(&self, listed: &HashSet<String>) {
        let mut sessions = self.sessions.lock();
        sessions.retain(|id, s| !s.open() || listed.contains(id));
        self.recount(&sessions);
    }

    /// Whether this process holds `session`, filling or finished and waiting for its report to be sent.
    pub(crate) fn holds(&self, session: &str) -> bool {
        self.sessions.lock().contains_key(session)
    }
}

/// Where a receiver's reads go as sent: to the sessions of the receiver a deployment runs, by its name, or to the one
/// admission a cold capture listens for, by its session id and admission, of the receiver named `source`.
pub(crate) enum RawAt {
    Deployed(String),
    Cold {
        session: String,
        admission: u64,
        source: String,
    },
}

impl RawAt {
    pub(crate) fn cold(admitted: &Admitted) -> RawAt {
        RawAt::Cold {
            session: admitted.invitation.session.clone(),
            admission: admitted.admission,
            source: admitted
                .invitation
                .source
                .as_ref()
                .map_or_else(String::new, |s| s.id.clone()),
        }
    }

    /// The receiver's name, what a row's `__source.name` reads.
    fn source(&self) -> &str {
        match self {
            RawAt::Deployed(source) | RawAt::Cold { source, .. } => source,
        }
    }

    /// Whether `session` takes what this tap is offered.
    fn takes(&self, session: &Session) -> bool {
        match self {
            RawAt::Deployed(source) => session.reads_raw(source),
            RawAt::Cold {
                session: id, admission, ..
            } => session.invitation.session == *id && session.admission == *admission,
        }
    }
}

/// A receiver's tap, for the captures that read it as sent.
pub(crate) struct RawCapture {
    pub(crate) captures: Arc<Captures>,
    pub(crate) at: RawAt,
}

impl crate::io::raw::RawTap for RawCapture {
    fn watching(&self) -> bool {
        self.captures.reading_raw.load(Ordering::Relaxed) > 0
    }

    fn offer(&self, read: crate::io::raw::RawRead<'_>) {
        self.captures.offer_raw(&self.at, read);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::worker::capture::rows::tests::sent;

    use std::collections::HashSet;
    use std::sync::Arc;

    use crate::heartbeat::{CaptureBatch, CaptureEnd, CaptureInvitation};
    use crate::plan::fields::SourceMeta;
    use crate::worker::capture::tests::{
        at_destination, column, invitation, kafka_source, kept, offer, records, refused, rows, syslog_receiver, tap,
    };

    #[test]
    fn a_filter_keeps_only_matching_records() {
        let filter = Filter::compile(Some(r#"includes(_raw, "keep")"#), SourceMeta::KAFKA, "orders").expect("compiles");
        let recs = records(0, &["{\"a\":\"keep me\"}", "{\"a\":\"not this\"}"]);
        let text: Vec<&str> = vec!["{\"a\":\"keep me\"}", "{\"a\":\"not this\"}"];
        assert_eq!(kept(&filter, &recs, &text), vec![true, false]);
    }

    #[test]
    fn no_filter_keeps_everything() {
        let filter = Filter::compile(None, SourceMeta::KAFKA, "orders").expect("compiles");
        let recs = records(0, &["a", "b"]);
        assert_eq!(kept(&filter, &recs, &["a", "b"]), vec![true, true]);
    }

    /// A filter runs before any pipeline, so it reads the record as it arrived. Naming a parsed field is a compile
    /// error rather than a filter that silently matches nothing.
    #[test]
    fn a_filter_naming_a_parsed_field_is_refused() {
        let err = Filter::compile(Some("customer_id == \"c1\""), SourceMeta::KAFKA, "orders").expect_err("refused");
        assert!(err.contains("customer_id"), "{err}");
    }

    #[test]
    fn a_filter_that_is_not_a_predicate_is_refused() {
        let err = Filter::compile(Some("_raw"), SourceMeta::KAFKA, "orders").expect_err("refused");
        assert!(err.contains("must be bool"), "{err}");
    }

    #[test]
    fn a_session_stops_at_its_match_count() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 2, 1_000_000, 60)]).remove(0);
        let recs = records(0, &["one", "two", "three"]);
        offer(&captures, &s1, &recs, &["one", "two", "three"]);

        let reports = captures.finished("w1");
        assert_eq!(reports.len(), 1);
        assert_eq!(rows(&reports[0].batches), 2, "the third was past the bound");
        assert_eq!(reports[0].finished, Some(CaptureEnd::Matches));
    }

    /// What `raws` cost a capture with no bound but its count: its batch's names once, and each row.
    fn captured(raws: &[&str], headers: Option<Vec<(String, Vec<u8>)>>) -> CaptureBatch {
        let captures = Arc::new(Captures::default());
        let s0 = captures.admit(&[invitation("s0", raws.len(), 1_000_000, 60)]).remove(0);
        let mut recs = records(0, raws);
        recs.iter_mut().for_each(|r| r.headers = headers.clone());
        offer(&captures, &s0, &recs, raws);
        captures.finished("w1").remove(0).batches.remove(0)
    }

    /// Bytes bound the buffer whatever the records weigh: a hundred small records and one huge one are the same
    /// question to a worker's memory.
    #[test]
    fn a_session_stops_at_its_byte_ceiling() {
        let recs = records(0, &["12345", "67890"]);
        let one = captured(&["12345"], Some(Vec::new()));
        let ceiling = one.size() + one.rows[0].size() - 1;

        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 1000, ceiling, 60)]).remove(0);
        offer(&captures, &s1, &recs, &["12345", "67890"]);

        let reports = captures.finished("w1");
        assert_eq!(rows(&reports[0].batches), 1, "the second would have passed the ceiling");
        assert_eq!(reports[0].finished, Some(CaptureEnd::Bytes));
    }

    /// A capture holds what the worker's memory lends it. A row past what the memory has room for ends it as its byte
    /// limit would, and what it held is given back once it is gone.
    #[test]
    fn a_session_stops_where_the_workers_memory_has_no_room() {
        let one = captured(&["12345"], Some(Vec::new()));
        let bank = MemoryBank::new(2 * (one.size() + one.rows[0].size()) - 1);
        let captures = Arc::new(Captures::default());
        captures.charge_to(&bank, 0);
        let s1 = captures.admit(&[invitation("s1", 1000, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["12345", "67890"]), &["12345", "67890"]);
        assert_eq!(bank.lent(), 2 * one.size(), "the session holds what it took");

        let reports = captures.finished("w1");
        assert_eq!(rows(&reports[0].batches), 1, "the second had no room");
        assert_eq!(reports[0].finished, Some(CaptureEnd::Bytes));
        captures.sent("s1");
        assert_eq!(bank.lent(), 0, "a session gone holds nothing");
    }

    /// A session takes room for each row twice: for the row, and for the copy of it a report makes. So a capture
    /// that ran out of memory still has the room its report's copy needs.
    #[test]
    fn a_session_takes_room_for_its_reports_copy() {
        let one = captured(&["12345"], Some(Vec::new()));
        let bank = MemoryBank::new(2 * one.size());
        let captures = Arc::new(Captures::default());
        captures.charge_to(&bank, 0);
        let s1 = captures.admit(&[invitation("s1", 1000, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["12345", "67890"]), &["12345", "67890"]);
        assert_eq!(bank.lent(), 2 * one.size(), "the row and room for its copy");

        let report = captures.finished("w1").remove(0);
        assert_eq!(rows(&report.batches), 1, "the second had no room");
        assert_eq!(report.finished, Some(CaptureEnd::Bytes));
        assert_eq!(bank.lent(), 2 * one.size(), "the copy took no more");
    }

    /// Within its reserve a capture takes rows whatever else the bank is doing: it does not end while a source's
    /// payload, growing past its own reserve, holds the bank's turn.
    #[test]
    fn a_session_takes_its_reserve_while_a_source_grows_a_payload() {
        let one = captured(&["12345"], Some(Vec::new()));
        let bank = MemoryBank::new(4 * one.size() + 100);
        let source = bank.open(0);
        let mut payload = source.grant();
        assert!(payload.try_grow(100).unwrap(), "the payload holds the bank's turn");
        let captures = Arc::new(Captures::default());
        captures.charge_to(&bank, 4 * one.size());
        let s1 = captures.admit(&[invitation("s1", 2, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["12345", "67890"]), &["12345", "67890"]);

        let reports = captures.finished("w1");
        assert_eq!(rows(&reports[0].batches), 2, "both fit its reserve");
    }

    /// A batch's names travel with it, so they weigh against the ceiling as its values do.
    #[test]
    fn a_batch_s_names_count_against_the_byte_ceiling() {
        let one = captured(&["12345"], Some(Vec::new()));
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 1000, one.size() - 1, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["12345"]), &["12345"]);

        let reports = captures.finished("w1");
        assert!(reports[0].batches.is_empty(), "{:?}", reports[0].batches);
        assert_eq!(reports[0].finished, Some(CaptureEnd::Bytes));
    }

    /// A record's headers travel with it, so they weigh against the ceiling as its text does.
    #[test]
    fn a_records_headers_count_against_the_byte_ceiling() {
        let bare = captured(&["1"], Some(Vec::new()));
        let captures = Arc::new(Captures::default());
        let s1 = captures
            .admit(&[invitation("s1", 1000, bare.size() + 100, 60)])
            .remove(0);
        let mut recs = records(0, &["1"]);
        recs[0].headers = Some(vec![("k".to_string(), vec![b'v'; 200])]);
        offer(&captures, &s1, &recs, &["1"]);

        let reports = captures.finished("w1");
        assert!(reports[0].batches.is_empty(), "{:?}", reports[0].batches);
        assert_eq!(reports[0].finished, Some(CaptureEnd::Bytes));
    }

    /// An invitation repeats on every heartbeat until the leader has the report, so admitting one twice must not
    /// restart it and lose what it has.
    #[test]
    fn admitting_the_same_session_twice_starts_it_once() {
        let captures = Arc::new(Captures::default());
        let mut admitted = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]);
        assert_eq!(admitted.len(), 1);
        let s1 = admitted.remove(0);
        let one = records(0, &["one"]);
        offer(&captures, &s1, &one, &["one"]);
        assert!(
            captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).is_empty(),
            "the second admit is a no-op"
        );

        let two = records(1, &["two"]);
        offer(&captures, &s1, &two, &["two"]);
        assert_eq!(rows(&held(&captures, "s1")), 2, "nothing was lost");
    }

    /// A capture of a receiver as sent keeps what its tap is offered, each read a row, and none of the records a
    /// transform thread taps; a connection closed unread is a row of its own saying why.
    #[test]
    fn a_capture_as_sent_keeps_what_arrives_and_no_records() {
        use crate::io::raw::RawRead;
        use crate::io::settings::Transport;

        let captures = Arc::new(Captures::default());
        let mut inv = invitation("s1", 10, 1_000_000, 60);
        inv.source = Some(syslog_receiver(1514));
        inv.raw = true;
        captures.admit(&[inv]);
        assert!(
            !captures.watching("sys"),
            "a transform thread would gather records for it"
        );
        let tap = captures.raw_tap("sys");
        assert!(tap.watching());

        tap.offer(RawRead {
            remote: "192.0.2.7",
            transport: Transport::Tcp,
            tls: true,
            bytes: b"<34>hi\xff",
            closed: None,
        });
        tap.offer(RawRead {
            remote: "192.0.2.8",
            transport: Transport::Tcp,
            tls: true,
            bytes: &[],
            closed: Some("TLS handshake failed: no shared cipher"),
        });
        captures.raw_tap("other").offer(RawRead {
            remote: "192.0.2.9",
            transport: Transport::Udp,
            tls: false,
            bytes: b"elsewhere",
            closed: None,
        });

        let batches = held(&captures, "s1");
        assert_eq!(rows(&batches), 2, "another receiver's reads were kept");
        assert_eq!(
            column(&batches, "_raw"),
            [serde_json::json!("<34>hi\u{fffd}"), serde_json::Value::Null]
        );
        assert_eq!(column(&batches, "__source.bytes")[0], "PDM0Pmhp/w==");
        assert_eq!(column(&batches, "__source.remote"), ["192.0.2.7", "192.0.2.8"]);
        assert_eq!(column(&batches, "__source.transport"), ["tcp", "tcp"]);
        assert_eq!(column(&batches, "__source.tls"), [true, true]);
        assert_eq!(
            column(&batches, EXCEPTION_MESSAGE),
            [
                serde_json::Value::Null,
                serde_json::json!("TLS handshake failed: no shared cipher")
            ]
        );
    }

    /// A session still filling reports its growth, with no reason -- there isn't one yet -- and stays open
    /// afterward: a progress report is not a finished one.
    #[test]
    fn an_open_session_reports_its_growth_as_progress() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);

        let progress = captures.progress("w1");
        assert_eq!(progress.len(), 1);
        assert_eq!(rows(&progress[0].batches), 1);
        assert_eq!(progress[0].finished, None);
        assert!(captures.open(&s1), "a progress report does not close the session");
        assert!(captures.finished("w1").is_empty(), "not done, so nothing to finish yet");
    }

    /// Nothing new since the last progress report is nothing to say: repeating an unchanged list on every beat
    /// would be a frame spent on records the leader already has.
    #[test]
    fn a_session_with_nothing_new_reports_no_progress() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);

        assert_eq!(captures.progress("w1").len(), 1, "the first record is news");
        assert!(captures.progress("w1").is_empty(), "nothing has arrived since");

        offer(&captures, &s1, &records(1, &["two"]), &["two"]);
        let second = captures.progress("w1");
        assert_eq!(second.len(), 1, "the second record is news again");
        assert_eq!(
            column(&second[0].batches, "_raw"),
            [serde_json::json!("two")],
            "only what is new"
        );
        assert_eq!(second[0].from, Some(1), "after the one the first report carried");
    }

    /// Each batch's new rows go, under its columns: rows that join a batch already reported carry only themselves.
    #[test]
    fn progress_carries_the_new_rows_of_each_batch() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);
        let first = captures.progress("w1").remove(0);
        assert_eq!(first.from, Some(0));

        offer(&captures, &s1, &records(1, &["two", "three"]), &["two", "three"]);
        let second = captures.progress("w1").remove(0);
        assert_eq!(second.batches.len(), 1);
        assert_eq!(second.batches[0].columns, first.batches[0].columns);
        assert_eq!(
            column(&second.batches, "_raw"),
            [serde_json::json!("two"), serde_json::json!("three")]
        );
    }

    /// A progress report taken back, one that did not go, leaves its rows to the next, which follows on from the
    /// report before it.
    #[test]
    fn a_progress_report_taken_back_leaves_its_rows_to_the_next() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);
        captures.progress("w1");
        offer(&captures, &s1, &records(1, &["two"]), &["two"]);
        captures.progress("w1");
        captures.unsent("s1");

        offer(&captures, &s1, &records(2, &["three"]), &["three"]);
        let next = captures.progress("w1").remove(0);
        assert_eq!(next.from, Some(1));
        assert_eq!(
            column(&next.batches, "_raw"),
            [serde_json::json!("two"), serde_json::json!("three")]
        );
        captures.unsent("s1");
        captures.unsent("s1");
        assert_eq!(
            captures.progress("w1")[0].from,
            Some(1),
            "only the last report is taken back"
        );
    }

    /// The final report carries every row, whatever progress reports carried before it, so it stands in for any
    /// that were lost on the way.
    #[test]
    fn the_final_report_carries_every_row() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 2, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);
        captures.progress("w1");
        offer(&captures, &s1, &records(1, &["two"]), &["two"]);

        let report = captures.finished("w1").remove(0);
        assert_eq!(report.from, None, "it carries every row");
        assert_eq!(rows(&report.batches), 2);
    }

    /// A closed session is `finished`'s to report, once, with why it stopped -- not `progress`'s, whatever it
    /// caught on the way.
    #[test]
    fn a_finished_session_reports_no_further_progress() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 1, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);
        assert!(!captures.open(&s1), "hit its match count");

        assert!(captures.progress("w1").is_empty(), "finished, not filling");
        assert_eq!(captures.finished("w1").len(), 1, "finished still answers once");
    }

    /// A report that does not reach the leader is offered again. Removing the session as the report was built would
    /// lose the records to a dropped connection, and let the leader's next invitation start the capture over.
    #[test]
    fn a_finished_capture_is_offered_until_the_leader_has_it() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 1, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);

        let first = captures.finished("w1");
        assert_eq!(rows(&first[0].batches), 1);
        let again = captures.finished("w1");
        assert_eq!(again.len(), 1, "the send failed, so it is still owed");
        assert_eq!(rows(&again[0].batches), 1, "with the records it caught");

        captures.sent("s1");
        assert!(captures.finished("w1").is_empty(), "the leader has it");
    }

    /// A redeploy can make a cold capture's source hot, and for a moment both its own consumer and the transform
    /// threads read the same partition. A record is one record however many readers saw it.
    #[test]
    fn a_record_already_held_is_not_captured_twice() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        let recs = records(7, &["one", "two"]);

        offer(&captures, &s1, &recs, &["one", "two"]);
        tap(&captures, &recs, &["one", "two"]);

        let held = held(&captures, "s1");
        assert_eq!(rows(&held), 2, "two records, read twice");
        assert_eq!(column(&held, "__source.offset"), [7, 8]);
    }

    /// A record polled before the reader knew of the capture has no headers to show, so it is not kept.
    #[test]
    fn a_record_polled_without_its_headers_is_not_captured() {
        let captures = Arc::new(Captures::default());
        captures.admit(&[invitation("s1", 10, 1_000_000, 60)]);
        let mut recs = records(7, &["before", "after"]);
        recs[0].headers = None;

        tap(&captures, &recs, &["before", "after"]);

        assert_eq!(column(&held(&captures, "s1"), "_raw"), ["after"]);
    }

    /// The lock is worth taking only when someone is capturing, which is the question a transform thread asks on
    /// every batch.
    #[test]
    fn a_worker_running_no_capture_is_watching_nothing() {
        let captures = Arc::new(Captures::default());
        assert!(!captures.watching("orders"));

        captures.admit(&[invitation("s1", 10, 1_000_000, 60)]);
        assert!(captures.watching("orders"));
        captures.sent("s1");
        assert!(!captures.watching("orders"));
    }

    /// The leader wants nothing more of a session it leaves off its list, so the worker lets go of it while it is
    /// still filling. A finished one stays until its report is sent: the leader still takes its reason.
    #[test]
    fn a_session_the_leader_no_longer_lists_is_let_go() {
        let captures = Arc::new(Captures::default());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        let mut payments = invitation("s2", 10, 1_000_000, 60);
        payments.source = Some(kafka_source("payments"));
        captures.admit(&[payments]);
        let s3 = captures.admit(&[invitation("s3", 1, 1_000_000, 60)]).remove(0);
        offer(&captures, &s1, &records(0, &["one"]), &["one"]);
        offer(&captures, &s3, &records(1, &["two"]), &["two"]);
        assert!(!captures.open(&s3), "s3 reached its match count");

        captures.drop_unlisted(&["s2".to_string()].into());

        assert!(!captures.holds("s1"), "an unlisted session still filling was kept");
        assert!(captures.holds("s2"), "a listed session was let go");
        assert!(
            captures.holds("s3"),
            "a finished session was let go before its report was sent"
        );
        assert!(!captures.watching("orders"), "the tap still offers to a session let go");
        assert!(captures.watching("payments"));
        assert!(
            captures.progress("w1").iter().all(|r| r.session != "s1"),
            "a session let go still reports progress"
        );
        let finished = captures.finished("w1");
        assert!(
            finished.iter().any(|r| r.session == "s3"),
            "a finished session lost its report"
        );
        assert!(finished.iter().all(|r| r.session != "s1"));
    }

    /// A capture admitted while this worker holds refused rows for its destination takes nothing else and reports
    /// nothing until it is shown them; then it holds them first, takes ordinary rows after, and reports.
    #[test]
    fn a_capture_waits_for_the_rows_held_for_it_before_anything_else() {
        let captures = Arc::new(Captures::default());
        let holding = captures.holding(HeldAt::Destination("es".to_string()));
        captures.admit(&[at_destination("s1", "es", 10)]);
        let at = captures.at_destinations().remove(0);
        let ordinary = || vec![sent(serde_json::json!({"n": 9}), &[("n", "i64")], "r1")];

        captures.offer_sent(&at, ordinary());
        assert!(
            captures.progress("w1").is_empty(),
            "no report before the held rows are shown"
        );

        let mut shown = HashSet::new();
        captures.offer_held_at("es", &mut shown, &[refused(1)], &["refused".to_string()]);
        assert_eq!(shown, HashSet::from([at.admission]));
        captures.offer_sent(&at, ordinary());
        let report = captures.progress("w1").remove(0);
        let values: Vec<&serde_json::Value> = report.batches.iter().map(|b| &b.rows[0].values[0]).collect();
        assert_eq!(
            values,
            [&serde_json::json!("refused"), &serde_json::json!(9)],
            "held first"
        );
        drop(holding);
    }

    /// A capture with nothing held for it reports at once, empty: the leader waits for a holding worker's first
    /// report, and a worker whose rows went before they were shown has nothing else to send.
    #[test]
    fn a_capture_reports_once_at_once_when_nothing_is_held_for_it() {
        let captures = Arc::new(Captures::default());
        let holding = captures.holding(HeldAt::Destination("es".to_string()));
        captures.admit(&[at_destination("s1", "es", 10)]);
        assert!(captures.progress("w1").is_empty(), "awaiting what is held");

        drop(holding);
        let report = captures.progress("w1");
        assert_eq!(report.len(), 1, "the rows went, so it reports what it has");
        assert_eq!(rows(&report[0].batches), 0);
        assert!(captures.progress("w1").is_empty(), "one report, not one a beat");
    }

    /// Only an open capture at a destination is served to the transform threads, with its filter and what it still
    /// takes; a worker running none answers from its count.
    #[test]
    fn an_open_capture_at_a_destination_is_served_with_its_filter() {
        let captures = Arc::new(Captures::default());
        assert!(captures.at_destinations().is_empty());
        captures.admit(&[
            CaptureInvitation {
                filter: Some("a > 1".to_string()),
                start: None,
                ..at_destination("s1", "es", 10)
            },
            invitation("s2", 10, 1_000_000, 60),
        ]);
        let at = captures.at_destinations();
        assert_eq!(at.len(), 1, "a source capture is not served here");
        assert_eq!(
            (at[0].destination.as_str(), at[0].filter.as_deref()),
            ("es", Some("a > 1"))
        );
        assert_eq!(at[0].wanted, 10);
    }

    /// A capture asks for a number of rows and is done when it has them, however many more are offered.
    #[test]
    fn a_destination_capture_stops_at_its_match_count() {
        let captures = Arc::new(Captures::default());
        captures.send_to("es");
        captures.admit(&[at_destination("s1", "es", 2)]);
        let at = captures.at_destinations().remove(0);
        let rows: Vec<_> = (0..5)
            .map(|i| sent(serde_json::json!({"n": i}), &[("n", "i64")], "r"))
            .collect();
        captures.offer_sent(&at, rows);
        let done = captures.finished("w1");
        assert_eq!(done[0].finished, Some(CaptureEnd::Matches));
        assert_eq!(column(&done[0].batches, "n"), [0, 1]);
        assert!(
            captures.at_destinations().is_empty(),
            "a finished capture copies nothing more"
        );
    }

    /// A filter that will not compile against a route ends the capture with why.
    #[test]
    fn a_capture_failed_at_its_destination_says_why() {
        let captures = Arc::new(Captures::default());
        captures.admit(&[at_destination("s1", "es", 10)]);
        let at = captures.at_destinations().remove(0);
        captures.fail_at(&at, "no field `b`".to_string());
        assert_eq!(
            captures.finished("w1")[0].finished,
            Some(CaptureEnd::Failed("no field `b`".to_string()))
        );
    }

    /// A capture at a destination this worker does not send to opens nothing, and says so.
    #[test]
    fn a_capture_at_a_destination_not_sent_to_here_answers_so() {
        let captures = std::sync::Arc::new(Captures::default());
        let registry = std::sync::Arc::new(crate::metrics::Metrics::default());
        crate::worker::supervisor::serve_capture(
            &captures,
            at_destination("s1", "es", 10),
            &registry,
            &Default::default(),
        );
        let done = captures.finished("w1");
        assert!(
            matches!(&done[0].finished, Some(CaptureEnd::Failed(why)) if why.contains("\"es\"")),
            "{done:?}"
        );
    }

    /// A deployment that stops sending to a destination ends the capture there with what it has, rather than leaving
    /// it to wait out its deadline.
    #[test]
    fn a_destination_capture_ends_when_its_destination_stops() {
        let captures = Arc::new(Captures::default());
        captures.send_to("es");
        captures.admit(&[at_destination("s1", "es", 10)]);
        let at = captures.at_destinations().remove(0);
        captures.offer_sent(&at, vec![sent(serde_json::json!({"a": 1}), &[("a", "i64")], "r")]);
        captures.stop_sending_to("es");
        assert!(!captures.sends_to("es"));
        let done = captures.finished("w1");
        assert!(matches!(&done[0].finished, Some(CaptureEnd::Failed(_))));
        assert_eq!(rows(&done[0].batches), 1, "what it caught stays");
    }

    /// An invitation naming neither a source nor a destination is answered as such, not left to its deadline.
    #[test]
    fn a_capture_naming_nothing_is_finished_before_it_starts() {
        let captures = Arc::new(Captures::default());
        captures.admit(&[CaptureInvitation {
            source: None,
            ..invitation("s1", 10, 1_000_000, 60)
        }]);
        assert!(matches!(
            captures.finished("w1")[0].finished,
            Some(CaptureEnd::Failed(_))
        ));
    }

    /// What `session` holds so far.
    pub(crate) fn held(captures: &Captures, session: &str) -> Vec<CaptureBatch> {
        captures.sessions.lock()[session].batches.clone()
    }

    /// Whether `captures` counts `source` as read by a running deployment.
    pub(crate) fn deployed_here(captures: &Captures, source: &str) -> bool {
        captures.is_deployed(source)
    }
}
