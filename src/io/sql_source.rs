//! An SQL source: a query run on a timer, its rows handed on as typed records, and the place it reached kept.
//!
//! ```text
//!   every poll:  statement(query, mode, cursor) ──► Driver::run ──► pieces ──► a read per hand-out ──► records
//!                         ▲                                                            │
//!                         └───────── the last row's position and :last values ◄────────┘
//!
//!   a read every destination acknowledged, and every read before it ──► progress: cursor, or ledger entries
//! ```
//!
//! A [`Driver`] speaks one database: it runs a statement read-only and reads its rows as [`Value`]s. This engine
//! owns the rest, the same for every database: the mode, what it remembers between polls, the record each row
//! becomes, and when progress moves. Each hand-out is a partition of its own, as an API source's page is, so it is
//! done once its last record commits, and progress is what the last done hand-out reached.
//!
//! A statement runs on a thread of its own, which holds the driver until it answers, so a poll that outlasts the
//! reader's timeout leaves the reader free and is picked up by a later call.
//!
//! With a position that has an integer or a time, the statement's rows reach the source in pieces while the statement
//! still runs, so they are handed out while the database sends the rest. A statement that ends early loses nothing: the
//! next one starts after the last row handed out. Any other statement that ends early must be run again from its start,
//! so its rows reach the source as one piece, once it has them all.
//!
//! When a poll comes back full, the next starts at once, so the database reads the next rows while this poll's last
//! rows are handed out.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use super::PAYLOAD_RESERVE;
use super::ledger::{Generation, Ledger, Seen};
use super::pacer::Pacer;
use super::reads::Reads;
use super::sql::{Bind, Dialect, Poll, Query, ReadFrom, Settle, Statement, quote};
use super::sql_connection::Failure;
use super::values::{Value, chunk, stored, unbuilt};
use super::{BatchId, IoError, Meta, Progress, Source, SourceRecord};
use crate::core::column::DataType;
use crate::core::variant;
use crate::format::bytes_text::BytesForm;
use crate::heartbeat::{LedgerEntry, MAX_CURSOR, MAX_LEDGER_ENTRY, MAX_LEDGER_ITEM};
use crate::memory_bank::{Claim, GrowingGrant, MemoryAccount, MemoryBank, MemoryGrant, Refused, TooLarge};

/// The most rows comparing values reads in one poll. Each is a ledger entry the leader keeps.
const MAX_COMPARED_ROWS: u32 = 1_000_000;

/// When a piece of a result ends, and how long a statement waits for its source.
#[derive(Clone, Copy)]
struct PieceLimits {
    /// A piece may end once it holds this many rows, or this many bytes.
    rows: usize,
    bytes: usize,
    /// How long a statement that hands over pieces waits for its source in total: for it to take them, and for room
    /// to read the next row.
    wait: Duration,
}

const PIECE: PieceLimits = PieceLimits {
    rows: 5_000,
    // The three a source holds at once, one being filled, one waiting and one handed out, fit in its reserve.
    bytes: PAYLOAD_RESERVE as usize / 4,
    // An open statement keeps its transaction open, which keeps the database from cleaning up, so a destination that
    // stops taking records ends the statement.
    wait: Duration::from_secs(10),
};

/// About the bytes `row` takes in memory: its own allocation, and each value's. A narrow cell costs more held than its
/// eight bytes of record.
pub(crate) fn held(row: &[Value]) -> usize {
    std::mem::size_of::<Vec<Value>>() + row.iter().map(Value::held).sum::<usize>()
}

/// The failure of a statement whose rows are not all read. The rest are still coming, and a new connection is quicker
/// than reading them.
fn unread(text: String) -> Failure {
    Failure {
        text,
        broken: true,
        found_closed: false,
    }
}

/// `rows` read as a driver reads them, and then `end`: a driver's answer for a test.
#[cfg(test)]
fn read_as_driver(held: &DriverGrant, rows: Rows, end: Result<(), String>) -> Result<Rows, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let unwanted = held.unwanted();
    let read = async {
        let mut attempt = held.attempt(rows.columns, rows.as_text).map_err(|e| e.text)?;
        for row in rows.rows {
            attempt.push(row).await.map_err(|e| e.text)?;
        }
        end.map(|()| attempt.answered())
    };
    runtime.block_on(async {
        tokio::select! {
            read = read => read,
            () = unwanted.cancelled() => Err("cancelled, no longer waiting for the result".to_string()),
        }
    })
}

/// The memory for a statement's rows, handed to the driver while the statement runs. The rows are counted against the
/// source's account as they are read, so a result that could never fit is [`TooLarge`] at once.
pub struct DriverGrant(Rc<RefCell<Handed>>);

/// What a [`DriverGrant`] carries between the source and the driver's attempts.
struct Handed {
    account: Arc<MemoryAccount>,
    /// The memory for the rows of the attempt that answered.
    held: MemoryGrant,
    /// The source's claim, whose room the rows take first. Held by the attempt while one runs.
    claim: Option<Claim>,
    /// Why the last attempt stopped reading, when it was not the database's doing.
    stopped: Option<Failed>,
    /// Where rows go as they arrive. `None` when the source takes the result whole.
    pieces: Option<Pieces>,
    limits: PieceLimits,
    /// An attempt has handed over a piece, so another would hand it over again.
    handed_over: bool,
    /// Cancelled once nothing waits for the statement's result: a piece of it failed the poll, or the source is gone.
    unwanted: CancellationToken,
}

/// How a statement's rows reach the source while it runs.
#[derive(Clone)]
struct Pieces {
    /// The columns of the source's position. A piece ends only where an integer or a time among them changes, so the
    /// next statement, which starts after a piece's last row, skips no row that the database treats as at the same
    /// position.
    position: Vec<String>,
    /// One permit: a piece keeps it until the source takes the piece.
    room: Arc<Semaphore>,
    to: Sender<Piece>,
}

/// Some of a statement's rows, and the memory that holds them.
struct Piece {
    rows: Rows,
    held: MemoryGrant,
    _room: OwnedSemaphorePermit,
}

impl DriverGrant {
    fn new(
        account: &Arc<MemoryAccount>,
        claim: Option<Claim>,
        limits: PieceLimits,
        pieces: Option<Pieces>,
        unwanted: CancellationToken,
    ) -> DriverGrant {
        DriverGrant(Rc::new(RefCell::new(Handed {
            account: account.clone(),
            held: account.grant(),
            claim,
            stopped: None,
            pieces,
            limits,
            handed_over: false,
            unwanted,
        })))
    }

    /// The memory for a statement's rows, of `account`: for a driver run alone.
    pub fn of(account: &Arc<MemoryAccount>) -> DriverGrant {
        DriverGrant::new(account, None, PIECE, None, CancellationToken::new())
    }

    /// What a driver's [`Shell::call_until`](super::sql_connection::Shell::call_until) stops the statement on.
    pub(crate) fn unwanted(&self) -> CancellationToken {
        self.0.borrow().unwanted.clone()
    }

    /// Another handle on the same rows' memory, for a driver's attempts. A driver drops every handle before it returns,
    /// so the source gets that memory.
    pub(crate) fn share(&self) -> DriverGrant {
        DriverGrant(self.0.clone())
    }

    /// Starts one attempt at the statement, whose result has `columns`, those in `as_text` read as text.
    /// One attempt runs at a time. Err once an attempt has handed over a piece.
    pub(crate) fn attempt(&self, columns: Vec<String>, as_text: Vec<String>) -> Result<Attempt, Failure> {
        let mut handed = self.0.borrow_mut();
        if handed.handed_over {
            return Err(unread("the connection closed while the result was being read".into()));
        }
        handed.stopped = None;
        let index = |name: &String| columns.iter().position(|c| c == name);
        let position = (handed.pieces.iter()).flat_map(|p| &p.position).filter_map(index);
        Ok(Attempt {
            from: self.share(),
            position: position.collect(),
            // A statement that takes its result whole runs again from the start if it ends early, so only the call's
            // own timeout limits its wait.
            wait: (handed.pieces.as_ref()).map_or(Duration::MAX, |_| handed.limits.wait),
            pieces: handed.pieces.clone(),
            limits: handed.limits,
            grant: handed.account.growing_grant(),
            claim: handed.claim.take(),
            read: Rows {
                columns,
                rows: Vec::new(),
                as_text,
            },
            answered: false,
        })
    }

    /// Returns the grant for the answered rows and the claim, once the driver is done with them, and why the last
    /// attempt stopped reading, when it was not the database's doing.
    fn give_back(self) -> (MemoryGrant, Option<Claim>, Option<Failed>) {
        let handed = Rc::try_unwrap(self.0)
            .map_err(|_| ())
            .expect("the driver keeps no attempt")
            .into_inner();
        (handed.held, handed.claim, handed.stopped)
    }
}

/// One attempt at a statement, holding its rows of the source's account. Unless it answers, it gives back what its rows
/// took, so a retry on a new connection holds only its own rows.
pub(crate) struct Attempt {
    /// Where its rows' memory goes when it answers, and its claim when it ends.
    from: DriverGrant,
    pieces: Option<Pieces>,
    limits: PieceLimits,
    /// How much longer the attempt may wait for its source.
    wait: Duration,
    /// The index of each column of the source's position.
    position: Vec<usize>,
    grant: GrowingGrant,
    /// The source's claim, whose room the rows take first.
    claim: Option<Claim>,
    /// The rows read and not handed over.
    read: Rows,
    answered: bool,
}

impl Attempt {
    /// Takes a row the database sent, first handing the source the rows before it when they are a piece. Err once the
    /// attempt must stop: the source has no room for the row, could never hold the result, or has kept it waiting for
    /// [`PieceLimits::wait`] in total. Why is also kept for the source ([`Handed::stopped`]).
    pub(crate) async fn push(&mut self, row: Vec<Value>) -> Result<(), Failure> {
        let began = Instant::now();
        let wait = self.wait;
        let taken = async {
            self.hand_over_before(&row).await?;
            Ok(self.grant.grow_from(self.claim.as_mut(), held(&row)).await?)
        };
        let stopped = match tokio::time::timeout(wait, taken).await {
            Ok(Ok(())) => {
                self.wait = wait.saturating_sub(began.elapsed());
                self.read.rows.push(row);
                return Ok(());
            }
            Ok(Err(failed)) => failed,
            Err(_) => Failed::Stopped,
        };
        let text = stopped.said();
        self.from.0.borrow_mut().stopped = Some(stopped);
        Err(unread(text))
    }

    /// Hands the source the rows read, when they are a piece and `next` is not at the last one's position.
    async fn hand_over_before(&mut self, next: &[Value]) -> Result<(), Failed> {
        let (Some(pieces), Some(last)) = (&self.pieces, self.read.rows.last()) else {
            return Ok(());
        };
        let bytes = self.grant.bytes();
        // The database may treat two values as equal that smeltr treats as different, such as the texts `a` and `A`.
        // It never does this with two integers or two times.
        let moved = |i: &usize| matches!(last[*i], Value::Int(_) | Value::Time(_)) && last[*i] != next[*i];
        if (self.read.rows.len() < self.limits.rows && bytes < self.limits.bytes) || !self.position.iter().any(moved) {
            return Ok(());
        }
        let room = pieces.room.clone().acquire_owned().await.map_err(|_| Failed::Stopped)?;
        let piece = Piece {
            rows: Rows {
                rows: std::mem::take(&mut self.read.rows),
                ..self.read.clone()
            },
            held: self.grant.split(bytes),
            _room: room,
        };
        self.from.0.borrow_mut().handed_over = true;
        pieces.to.send(piece).map_err(|_| Failed::Stopped)
    }

    /// Marks the attempt answered: it read the whole result, so its rows stay held. Returns those not handed over.
    pub(crate) fn answered(mut self) -> Rows {
        self.answered = true;
        std::mem::take(&mut self.read)
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        let read = self.grant.split(self.grant.bytes());
        let mut handed = self.from.0.borrow_mut();
        if self.answered {
            handed.held.join(read);
        } else if let Some(claim) = &mut self.claim {
            // What came of the claim's room stays the claim's, for the next attempt.
            claim.keep(read);
        }
        handed.claim = self.claim.take();
    }
}

/// Why a driver stops reading a result its source could never hold.
pub(crate) fn too_large(e: &TooLarge) -> String {
    format!("this poll's result is too large: {e}; give the worker more memory, or make each poll smaller")
}

/// A result: its columns' names, and each row's values in that order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Rows {
    pub(crate) columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// The columns of a type the driver cannot read, read as their text. Their values cannot be bound back as
    /// their own type, so none can be remembered.
    pub(crate) as_text: Vec<String>,
}

/// One column of a query's result, as the database describes it without running the query, or of a table.
#[derive(Clone, Debug, PartialEq)]
pub struct Described {
    pub name: String,
    /// The database's or the table's own name for the column's type.
    pub database_type: String,
    /// What the column is declared as by default; `None` for a type a record cannot hold yet.
    pub suggested: Option<DataType>,
    /// The table the column is read from, when it is a plain column of one.
    pub table: Option<String>,
    /// Whether that table has a unique index or primary key on this column alone.
    pub unique: bool,
}

/// A read of a whole table estimated past this many rows is a full scan Run reports. Below it, reading the whole table
/// each poll costs about what an index lookup would; above it, every poll re-reads a table that grows, a load on a
/// database smeltr does not own.
const FULL_SCAN_ROWS: u64 = 100_000;

/// What the database plans for a poll's statement.
#[derive(Clone, Debug, PartialEq)]
pub enum Verdict {
    /// Every relation is reached through an index, or is small. `indexes` names each index the plan reads through, in
    /// plan order, once; `rows` is the database's estimate of the rows the poll returns.
    Indexed { indexes: Vec<String>, rows: u64 },
    /// The poll reads the whole of `relation`, which the database estimates at `rows` rows.
    FullScan { relation: String, rows: u64 },
}

impl Verdict {
    /// `FullScan`, with the largest of `scans` (each a relation and the rows it reads), if that is past
    /// [`FULL_SCAN_ROWS`]; otherwise `Indexed` through `indexes`, returning about `rows`.
    pub(crate) fn of(scans: impl IntoIterator<Item = (String, u64)>, indexes: Vec<String>, rows: u64) -> Verdict {
        match scans
            .into_iter()
            .filter(|(_, read)| *read > FULL_SCAN_ROWS)
            .max_by_key(|(_, read)| *read)
        {
            Some((relation, rows)) => Verdict::FullScan { relation, rows },
            None => Verdict::Indexed { indexes, rows },
        }
    }
}

/// The text at `key` in the plan node `node`.
pub(super) fn text_at<'p>(node: variant::Encoded<'p>, key: &str) -> Option<&'p str> {
    match variant::read(variant::member(node, key)?) {
        variant::Value::Str(s) => Some(s),
        _ => None,
    }
}

/// One database's half of an SQL source.
pub trait Driver: Send {
    fn dialect(&self) -> Dialect;

    /// Runs `statement` in a read-only transaction, `values[n]` bound to placeholder `n + 1`, taking what its rows
    /// hold of the grant `held`, row by row ([`Attempt::push`]). A connection that broke is opened again here. Err is
    /// the database's own message, or [`too_large`] for a result the source could never hold.
    fn run(&mut self, statement: &Statement, values: &[Value], held: &DriverGrant) -> Result<Rows, String>;

    /// The columns `statement`'s result has, without running it.
    fn describe(&mut self, statement: &Statement) -> Result<Vec<Described>, String>;

    /// What the database plans for `statement`, `values` bound.
    fn plan(&mut self, statement: &Statement, values: &[Value]) -> Result<Verdict, String>;
}

/// How a source knows a row is due, cheapest first.
#[derive(Clone, Debug, PartialEq)]
pub enum Mode {
    /// Rows past the last one sent, by a column that only grows as rows are added.
    Incrementing(Position),
    /// Rows past the last one sent, by a time every insert and update sets.
    UpdatedAt(Position),
    /// Every row each poll, compared with the last poll by `key`: a row is sent when it is new or its values changed.
    Comparing { key: Vec<String> },
    /// Every row each poll, sent whole.
    EveryPoll,
}

impl Mode {
    /// Returns whether a source reading by this mode keeps a ledger of what it has read.
    pub(crate) fn keeps_ledger(&self) -> bool {
        matches!(self, Mode::Comparing { .. })
    }

    /// The mode Run reads by: its position from the beginning, noting no value to wait for. One with no position reads
    /// the query's first rows, unordered.
    pub(crate) fn for_run(&self) -> Mode {
        let (columns, settle) = match self {
            Mode::Incrementing(p) | Mode::UpdatedAt(p) => (p.columns.clone(), p.settle),
            Mode::Comparing { .. } | Mode::EveryPoll => (Vec::new(), None),
        };
        Mode::Incrementing(Position {
            columns,
            settle: settle.filter(|settle| matches!(settle, Settle::Clock(_))),
            start: Start::Beginning,
        })
    }
}

/// The columns that put the result in a fixed order, how long to wait for late commits, and where to begin.
#[derive(Clone, Debug, PartialEq)]
pub struct Position {
    /// The ordering column, then the columns that tell apart rows with the same value in it.
    pub columns: Vec<String>,
    pub settle: Option<Settle>,
    /// Where a source with no progress begins. A source with progress resumes from it whatever this says.
    pub start: Start,
}

/// Where a position mode with no progress begins, in the position's first column.
#[derive(Clone, Debug, PartialEq)]
pub enum Start {
    /// Every row the query returns.
    Beginning,
    /// At the largest value the query returns on the first poll: rows already there are not read, but for those
    /// sharing that value.
    Now,
    /// At this value, of the first column's type.
    From(Value),
}

/// The key a stored cursor holds where a source began, before it sent a row. No field takes it: a field's name
/// cannot begin with `__`.
const FROM: &str = "__from";

/// What an SQL source reads, apart from its connection.
#[derive(Clone, Debug)]
pub struct SqlSourceConfig {
    pub query: Query,
    pub mode: Mode,
    /// Each field of the record, matched to a result column by name.
    pub fields: Arc<[(String, DataType)]>,
    pub poll_interval: Duration,
    /// The most rows one poll reads in the position modes.
    pub batch: u32,
    /// The address of the database the source reads from, which each record's `__source.database` names.
    pub place: Arc<str>,
}

impl SqlSourceConfig {
    /// The statement a poll reading `from` runs. Only a position mode reads from anywhere but the beginning.
    pub fn statement(&self, from: ReadFrom) -> Statement {
        super::sql::statement(&self.query, &self.poll(from, false))
    }

    /// What a poll reading `from` reads, twice the batch when `wide`.
    fn poll(&self, from: ReadFrom, wide: bool) -> Poll<'_> {
        let (settle, batch) = match &self.mode {
            Mode::Incrementing(p) | Mode::UpdatedAt(p) => (p.settle, self.batch * if wide { 2 } else { 1 }),
            // One more than the most a poll may read, so a result over the limit is seen to be.
            Mode::Comparing { .. } => (None, MAX_COMPARED_ROWS + 1),
            Mode::EveryPoll => (None, self.batch + 1),
        };
        Poll {
            position: self.position(),
            from,
            settle,
            batch,
            fields: &self.fields,
        }
    }

    /// The columns that order the result, empty for a mode with no position.
    pub fn position(&self) -> &[String] {
        match &self.mode {
            Mode::Incrementing(p) | Mode::UpdatedAt(p) => &p.columns,
            Mode::Comparing { .. } | Mode::EveryPoll => &[],
        }
    }
}

/// The cursor a position mode keeps: each remembered column's value in the last row sent.
type Cursor = BTreeMap<String, Value>;

/// Rows read and not yet handed out, and what handing out the last of them moves progress to.
struct Pending {
    rows: VecDeque<Vec<Value>>,
    /// Each pending row's ledger entry, when comparing values.
    entries: VecDeque<LedgerEntry>,
    /// Where the position stands after the last pending row.
    cursor: Option<String>,
    /// Keys this poll found gone, sent with its last hand-out.
    removed: Vec<String>,
}

/// What a read moves progress to once it is committed whole: where the position stands after it, and what comparing
/// values found added and gone.
struct Reached {
    cursor: Option<String>,
    added: Vec<LedgerEntry>,
    removed: Vec<String>,
}

/// The message for expecting the source's driver or grant to be present: both are away only while a statement runs.
const NOT_RUNNING: &str = "no statement is running";

/// What a statement answers: its rows, or why it failed.
type Answer = Result<Rows, Failed>;

/// Why a statement failed.
enum Failed {
    /// The database's own message, or the driver's.
    Said(String),
    /// The source's grant could never hold the rows read.
    TooLarge(TooLarge),
    /// The source's grant got no room for the rows read past its reserve: it holds `need` once there is room.
    NoRoom { need: usize },
    /// The source took no more of its rows.
    Stopped,
}

impl From<String> for Failed {
    fn from(said: String) -> Failed {
        Failed::Said(said)
    }
}

impl From<Refused> for Failed {
    fn from(refused: Refused) -> Failed {
        match refused {
            Refused::TooLarge(e) => Failed::TooLarge(e),
            Refused::NoRoom { need } => Failed::NoRoom { need },
        }
    }
}

impl Failed {
    /// The failure as the driver said it.
    fn said(&self) -> String {
        match self {
            Failed::Said(text) => text.clone(),
            Failed::TooLarge(refused) => too_large(refused),
            Failed::NoRoom { .. } => "the worker has no room for this poll's result now".to_string(),
            Failed::Stopped => "the source stopped reading this poll's result".to_string(),
        }
    }
}

/// What a statement's thread sends back: the driver, the grant for the answered rows, the source's claim, and the
/// answer.
struct Ran<D> {
    driver: D,
    held: MemoryGrant,
    claim: Option<Claim>,
    answer: Answer,
}

/// A statement on its thread.
struct Running<D> {
    /// The rows it hands over before it answers.
    pieces: Receiver<Piece>,
    ran: Receiver<Ran<D>>,
    /// Cancelled once a piece fails the poll, because no later row may be sent, and when the source is gone.
    unwanted: CancellationToken,
}

/// The longest a source that goes away waits for the database to cancel its statement.
const CANCEL_WAIT: Duration = Duration::from_secs(5);

/// Cancels a statement that has not answered. It waits for the cancel, because a runtime exits once its sources are
/// gone, and the thread that asks the database would end with it.
impl<D> Drop for Running<D> {
    fn drop(&mut self) {
        self.unwanted.cancel();
        let _ = self.ran.recv_timeout(CANCEL_WAIT);
    }
}

pub struct SqlSource<D: Driver> {
    /// `None` while a statement runs; it comes back with the answer.
    driver: Option<D>,
    running: Option<Running<D>>,
    piece: PieceLimits,
    /// How many rows the last statement started has handed over in pieces.
    streamed: usize,
    /// The source's account of the sources' bank: its reserve, and what it borrows.
    account: Arc<MemoryAccount>,
    /// The grant of `account` that holds the pending rows. A poll holds its rows in a grant of its own, joined to this
    /// one as it hands them over, so a poll can run while the last poll's rows are still being handed out.
    held: MemoryGrant,
    /// The claim that holds the source's place in line for room past its reserve, taken by a poll that got none. It is
    /// kept until that poll's rows are read, and goes to the driver with the poll's statement.
    claim: Option<Claim>,
    config: SqlSourceConfig,
    /// The result column each field is read from, found on the first result.
    columns: Option<Vec<usize>>,
    /// Where the next poll reads past.
    cursor: Option<Cursor>,
    /// Where a position mode begins before its first row: `None` for the beginning. Found by the first poll when the
    /// source starts now, and kept as progress at once, so a source moved before its first row begins there too.
    from: Option<Value>,
    /// Whether `from` is known.
    from_known: bool,
    /// The running statement finds the position's largest value.
    finding_newest: bool,
    /// The value the poll under way noted and reads up to ([`Settle::Noted`]), and when the poll after it is due.
    noted: Option<(Value, Instant)>,
    /// What comparing values last saw: each key, and the hash of its row.
    ledger: Ledger,
    /// The last poll that compared values.
    generation: Generation,
    pending: Option<Pending>,
    /// Reads not yet committed whole, each carrying what it reached.
    reads: Reads<Reached>,
    progress: Option<Progress>,
    next_poll: Instant,
    blocked: bool,
    /// When the source may ask again after a failure, and the failure to show.
    pacer: Pacer,
    warned: HashSet<String>,
    /// How many polls have answered.
    answered: u64,
    /// The next poll reads twice the batch: rows sharing one value of a position with no tie-break filled the last.
    wide: bool,
    /// Whether a full poll's next poll starts while its rows are handed out. False when the source runs once, which
    /// reads no poll ahead.
    reads_ahead: bool,
}

impl<D: Driver + 'static> SqlSource<D> {
    /// A source reading through `driver`, its results held of an account in `sources`.
    /// Its ledger, when comparing values, is a file in `ledgers`.
    pub fn new(driver: D, config: SqlSourceConfig, sources: &Arc<MemoryBank>, ledgers: &Path) -> SqlSource<D> {
        let (from, from_known) = match &config.mode {
            Mode::Incrementing(p) | Mode::UpdatedAt(p) => match &p.start {
                Start::Beginning => (None, true),
                Start::Now => (None, false),
                Start::From(value) => (Some(value.clone()), true),
            },
            Mode::Comparing { .. } | Mode::EveryPoll => (None, true),
        };
        // A reserve fits in `usize` wherever a result of it could be held.
        let account = sources.open(usize::try_from(PAYLOAD_RESERVE).unwrap_or(usize::MAX));
        SqlSource {
            driver: Some(driver),
            running: None,
            piece: PIECE,
            streamed: 0,
            ledger: Ledger::new(ledgers, sources),
            generation: Generation::default(),
            held: account.grant(),
            claim: None,
            account,
            config,
            columns: None,
            cursor: None,
            from,
            from_known,
            finding_newest: false,
            noted: None,
            pending: None,
            reads: Reads::in_order(),
            progress: None,
            next_poll: Instant::now(),
            blocked: false,
            pacer: Pacer::new("SQL"),
            warned: HashSet::new(),
            answered: 0,
            wide: false,
            reads_ahead: true,
        }
    }

    /// Whether a poll has answered and every row it read is handed out: what Run waits for, since it reads once.
    pub(crate) fn read_once(&self) -> bool {
        self.answered > 0 && self.pending.is_none()
    }

    /// Reads at most `rows` a poll from here on, in the position modes. Run reads fewer than a poll does.
    pub(crate) fn read_at_most(&mut self, rows: u32) {
        self.config.batch = rows;
        self.reads_ahead = false;
    }

    /// Whether the next statement finds the position's largest value: where a source starting now begins, or what a
    /// poll notes before it waits.
    fn needs_newest(&self) -> bool {
        let notes = matches!(&self.config.mode, Mode::Incrementing(p) | Mode::UpdatedAt(p)
            if matches!(p.settle, Some(Settle::Noted(_))));
        (notes && self.noted.is_none()) || (!self.from_known && self.cursor.is_none())
    }

    /// The statement this source runs next, and the values it binds: one that finds the position's largest value when
    /// `newest`, else the poll's rows. Run shows exactly the latter.
    fn next_statement(&self, newest: bool) -> (Statement, Vec<Value>) {
        let from = match (&self.cursor, &self.from) {
            (Some(_), _) => ReadFrom::LastRow,
            (None, Some(_)) => ReadFrom::Start,
            (None, None) => ReadFrom::Beginning,
        };
        let poll = self.config.poll(from, self.wide);
        let statement = match newest {
            true => super::sql::newest(&self.config.query, poll),
            false => super::sql::statement(&self.config.query, &poll),
        };
        let values = self.values(&statement.binds);
        (statement, values)
    }

    /// What the database plans for the next poll, judged. `None` while a statement is running, since the driver is
    /// on its thread.
    pub(crate) fn plan(&mut self) -> Option<Result<Verdict, String>> {
        let (statement, values) = self.next_statement(false);
        self.driver.as_mut().map(|driver| driver.plan(&statement, &values))
    }

    /// The value each of `binds` takes. Before the first row, a `:last` of the position's first column is where the
    /// source begins.
    fn values(&self, binds: &[Bind]) -> Vec<Value> {
        let position = self.config.position();
        binds
            .iter()
            .map(|bind| {
                let name = match bind {
                    Bind::Start => return self.from.clone().unwrap_or(Value::Null),
                    Bind::Noted => return self.noted.as_ref().map_or(Value::Null, |(noted, _)| noted.clone()),
                    Bind::Position(n) => &position[*n],
                    Bind::Last(name) => name,
                };
                match &self.cursor {
                    Some(cursor) => cursor.get(name).cloned().unwrap_or(Value::Null),
                    None if Some(name) == position.first() => self.from.clone().unwrap_or(Value::Null),
                    None => Value::Null,
                }
            })
            .collect()
    }

    /// Takes the position's largest value, which `result` holds, or none where the poll has nothing to read. A source
    /// starting now begins there, which is kept as progress at once. A poll that notes it reads up to it once it has
    /// waited.
    fn found_newest(&mut self, result: Result<Rows, String>) -> Result<(), String> {
        let result = result?;
        if !result.as_text.is_empty() {
            return Err(
                "the position's first column is of a type smeltr reads only as text; cast it in the query \
                        to a type smeltr reads"
                    .into(),
            );
        }
        let newest = (result.rows.into_iter().flatten().next()).filter(|value| *value != Value::Null);
        if !self.from_known && self.cursor.is_none() {
            let cursor = stored_cursor([(FROM, newest.as_ref().unwrap_or(&Value::Null))]);
            self.from = newest.clone();
            self.from_known = true;
            self.progress.get_or_insert_with(Progress::default).cursor = Some(cursor);
        }
        if let Mode::Incrementing(p) | Mode::UpdatedAt(p) = &self.config.mode
            && let Some(Settle::Noted(wait)) = p.settle
        {
            let now = Instant::now();
            let next = now + self.config.poll_interval;
            self.next_poll = if newest.is_some() { now + wait } else { next };
            self.noted = newest.map(|value| (value, next));
        }
        Ok(())
    }

    /// The columns a position mode remembers: the position, then each `:last.<column>` the query names.
    fn remembered(&self) -> Vec<&str> {
        let mut names: Vec<&str> = match &self.config.mode {
            Mode::Incrementing(p) | Mode::UpdatedAt(p) => p.columns.iter().map(String::as_str).collect(),
            Mode::Comparing { .. } | Mode::EveryPoll => return Vec::new(),
        };
        for name in self.config.query.last_columns() {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        names
    }

    /// Runs the next poll on a thread of its own; the rows it reads are held in a grant of their own until it hands
    /// them over.
    fn start(&mut self) {
        self.finding_newest = self.needs_newest();
        let (statement, values) = self.next_statement(self.finding_newest);
        let mut driver = self.driver.take().expect(NOT_RUNNING);
        let (tell, ran) = mpsc::channel();
        let (to, pieces) = mpsc::channel();
        // Only a position says where a statement that ends early goes on; any other result counts only whole.
        let handing = (!self.finding_newest && !self.config.position().is_empty()).then(|| Pieces {
            position: self.config.position().to_vec(),
            room: Arc::new(Semaphore::new(1)),
            to,
        });
        self.streamed = 0;
        let limits = self.piece;
        let account = self.account.clone();
        let claim = self.claim.take();
        let unwanted = CancellationToken::new();
        let stop = unwanted.clone();
        std::thread::spawn(move || {
            let handed = DriverGrant::new(&account, claim, limits, handing, stop);
            // A driver parses what the database sent, so a panic in it is the database's bad answer, reported and
            // retried like any other. The driver is kept: a connection it left broken is opened again on its next run.
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.run(&statement, &values, &handed)
            }))
            .unwrap_or_else(|panic| {
                let said = crate::logs::panic_text(&*panic);
                Err(format!("the driver panicked running the statement: {said}"))
            });
            let (held, claim, stopped) = handed.give_back();
            let answer = result.map_err(|said| stopped.unwrap_or(Failed::Said(said)));
            // The source may be gone; the answer then has no one to go to.
            let _ = tell.send(Ran {
                driver,
                held,
                claim,
                answer,
            });
        });
        self.running = Some(Running { pieces, ran, unwanted });
    }

    /// The running statement's next piece, or its answer after the last, if one comes within `timeout`. It was the
    /// answer when [`Self::running`] is then `None`.
    fn answer(&mut self, timeout: Duration) -> Option<Answer> {
        let running = self.running.as_ref()?;
        let failed = running.unwanted.is_cancelled();
        if !failed {
            match running.pieces.recv_timeout(timeout) {
                Ok(piece) => {
                    self.held.join(piece.held);
                    return Some(Ok(piece.rows));
                }
                Err(RecvTimeoutError::Timeout) => return None,
                Err(RecvTimeoutError::Disconnected) => {}
            }
        }
        let Ran {
            driver,
            held,
            claim,
            answer,
        } = match running.ran.recv_timeout(timeout) {
            Ok(answered) => answered,
            Err(RecvTimeoutError::Timeout) => return None,
            Err(RecvTimeoutError::Disconnected) => panic!("a driver panicked running a statement"),
        };
        self.running = None;
        self.driver = Some(driver);
        self.held.join(held);
        self.claim = claim;
        Some(if failed { Err(Failed::Stopped) } else { answer })
    }

    /// Keeps the rows a poll read, or a piece of them, as pending. Returns `Ok(true)` when more are waiting, as after a
    /// piece or a poll that came back full, and `Err` when it failed.
    fn poll(&mut self, result: Answer) -> Result<bool, Failed> {
        let result = match result {
            Ok(rows) => rows,
            Err(Failed::TooLarge(refused)) if matches!(self.config.mode, Mode::Comparing { .. }) => {
                return Err(too_many(&refused).into());
            }
            Err(failed) => return Err(failed),
        };
        let index = |name: &str| result.columns.iter().position(|c| c == name);
        self.columns = Some(self.match_fields(&result.columns)?);
        let mut pending = Pending {
            rows: VecDeque::new(),
            entries: VecDeque::new(),
            cursor: None,
            removed: Vec::new(),
        };
        let mut full = false;
        match &self.config.mode {
            Mode::Incrementing(_) | Mode::UpdatedAt(_) => {
                let remembered: Vec<(String, usize)> = self
                    .remembered()
                    .into_iter()
                    .map(|name| index(name).map(|i| (name.to_string(), i)).ok_or(name))
                    .collect::<Result<_, _>>()
                    .map_err(|name| format!("the result has no column `{name}`, which this source remembers"))?;
                if let Some((name, _)) = remembered.iter().find(|(name, _)| result.as_text.contains(name)) {
                    return Err(Failed::Said(format!(
                        "`{name}` is of a type smeltr reads only as text, so it cannot be compared again; \
                         cast it in the query to a type smeltr reads, or remember another column"
                    )));
                }
                // A null position sorts outside every later `>` test, so the source would stop there without a word.
                if let Mode::Incrementing(p) | Mode::UpdatedAt(p) = &self.config.mode {
                    for name in &p.columns {
                        let i = remembered
                            .iter()
                            .find(|(n, _)| n == name)
                            .expect("a position column is remembered")
                            .1;
                        if result.rows.iter().any(|row| matches!(row[i], Value::Null)) {
                            return Err(Failed::Said(format!(
                                "a row's position `{name}` is null or infinite; a position must hold a value"
                            )));
                        }
                    }
                }
                let mut rows = result.rows;
                let read = rows.len();
                full = self.running.is_some() || self.streamed + read >= self.config.batch as usize;
                if self.running.is_none() {
                    self.cut_at_last_run(&mut rows, &remembered);
                }
                if let Some(last) = rows.last() {
                    let cursor: Cursor = remembered.iter().map(|(n, i)| (n.clone(), last[*i].clone())).collect();
                    let nested = |v: &Value| matches!(v, Value::Array(items) if items.iter().any(|i| matches!(i, Value::Array(_))));
                    if let Some(name) = cursor.iter().find(|(_, v)| nested(v)).map(|(name, _)| name) {
                        return Err(Failed::Said(format!(
                            "`{name}` holds an array of arrays, which cannot be bound to compare again; \
                             remember another column"
                        )));
                    }
                    let text = stored_cursor(cursor.iter().map(|(name, value)| (name.as_str(), value)));
                    if text.len() > MAX_CURSOR {
                        return Err(Failed::Said(format!(
                            "the last row's remembered values take {} bytes, over the {MAX_CURSOR} a position may",
                            text.len()
                        )));
                    }
                    self.cursor = Some(cursor);
                    pending.cursor = Some(text);
                }
                pending.rows = rows.into();
                if self.running.is_some() {
                    self.streamed += read;
                }
            }
            Mode::Comparing { key } => {
                if result.rows.len() > MAX_COMPARED_ROWS as usize {
                    return Err(Failed::Said(format!(
                        "comparing values reads at most {MAX_COMPARED_ROWS} rows a poll; this result has more"
                    )));
                }
                let key: Vec<usize> = key
                    .iter()
                    .map(|name| index(name).ok_or(name))
                    .collect::<Result<_, _>>()
                    .map_err(|name| format!("the result has no column `{name}`, which is this source's key"))?;
                let declared = self.columns.clone().expect("matched above");
                let generation = self.generation.next();
                self.generation = generation;
                for row in result.rows {
                    let item = stored_row(key.iter().map(|i| &row[*i]));
                    let item = String::from_utf8(item).expect("a stored value is UTF-8");
                    if item.len() > MAX_LEDGER_ITEM {
                        return Err(Failed::Said(format!(
                            "a key takes {} bytes, over the {MAX_LEDGER_ITEM} a key may",
                            item.len()
                        )));
                    }
                    // Only what the record carries: a column no field reads cannot make a row new.
                    let entry = hash(&declared.iter().map(|i| &row[*i]).collect::<Vec<_>>());
                    debug_assert!(entry.len() <= MAX_LEDGER_ENTRY);
                    match self.ledger.stamp(&item, &entry, generation)? {
                        Seen::Same => {}
                        Seen::Again => return Err(twice(&item).into()),
                        Seen::New | Seen::Changed => {
                            pending.entries.push_back(LedgerEntry { item, entry });
                            pending.rows.push_back(row);
                        }
                    }
                }
                // `stamp` does not see a new key twice, as it stamps a key only once kept: sort the new keys and look for a
                // pair.
                let sorting = pending.entries.len() * std::mem::size_of::<&str>();
                if let Err(refused) = self.held.try_take_more_from(self.claim.as_mut(), sorting) {
                    return Err(match refused {
                        Refused::TooLarge(e) => too_many(&e).into(),
                        no_room => no_room.into(),
                    });
                }
                let mut new: Vec<&str> = pending.entries.iter().map(|e| e.item.as_str()).collect();
                new.sort_unstable();
                if let Some(pair) = new.windows(2).find(|pair| pair[0] == pair[1]) {
                    return Err(twice(pair[0]).into());
                }
                drop(new);
                drop(self.held.split(sorting));
                // The ledger changes only once nothing above can fail the poll, or a changed row would match it unsent.
                let kept = pending.entries.iter().map(|e| (e.item.as_str(), e.entry.as_str()));
                pending.removed = self.ledger.settle(kept, generation)?;
            }
            Mode::EveryPoll => {
                if result.rows.len() > self.config.batch as usize {
                    return Err(Failed::Said(format!(
                        "every poll reads at most {} rows; this result has more",
                        self.config.batch
                    )));
                }
                pending.rows = result.rows.into();
            }
        }
        // A position mode whose poll came back full has more waiting, and reads it at once.
        if !full {
            let next = Instant::now() + self.config.poll_interval;
            self.next_poll = self.noted.take().map_or(next, |(_, next)| next);
        }
        if pending.rows.is_empty() {
            // Nothing to hand out: a deletion found is delivered as soon as everything before it is.
            if !pending.removed.is_empty() {
                self.reads.carry(Reached {
                    cursor: None,
                    added: Vec::new(),
                    removed: pending.removed,
                });
                self.settle();
            }
            return Ok(full);
        }
        self.pending = Some(pending);
        Ok(full)
    }

    /// Without a tie-break, a cursor inside rows sharing the position's value would skip the rest of them. So a full
    /// result keeps only the rows before its last run of one value, and the next poll begins at that run. A run that
    /// fills the batch is read again at twice the batch; one that fills that too is sent whole, and the rows sharing
    /// its value past it are skipped with a warning.
    fn cut_at_last_run(&mut self, rows: &mut Vec<Vec<Value>>, remembered: &[(String, usize)]) {
        let wide = std::mem::take(&mut self.wide);
        let (Mode::Incrementing(p) | Mode::UpdatedAt(p)) = &self.config.mode else {
            return;
        };
        let limit = self.config.batch as usize * if wide { 2 } else { 1 };
        if p.columns.len() != 1 || self.streamed + rows.len() < limit {
            return;
        }
        let name = &p.columns[0];
        let i = remembered
            .iter()
            .find(|(n, _)| n == name)
            .expect("a position column is remembered")
            .1;
        let last = rows.last().expect("a full result ends in rows not handed over")[i].clone();
        let run = rows.iter().rev().take_while(|row| row[i] == last).count();
        if run < rows.len() || self.streamed > 0 {
            rows.truncate(rows.len() - run);
        } else if !wide {
            rows.clear();
            self.wide = true;
        } else {
            tracing::error!(
                name: "rows_skipped", target: "sources",
                position = %name,
                value = ?last,
                rows = limit,
                "more rows share one position value than twice the batch; the rest of them are skipped. \
                 Add a tie-break to the position, or a larger batch"
            );
        }
    }

    /// The result column each field reads, by name. A field the result lacks fails the poll; a column no field
    /// reads is warned of once.
    fn match_fields(&mut self, columns: &[String]) -> Result<Vec<usize>, String> {
        let mut names = HashSet::new();
        for c in columns {
            if !names.insert(c) {
                return Err(format!("the result has two columns named `{c}`; give one an alias"));
            }
        }
        for (name, ty) in self.config.fields.iter() {
            if let Some(t) = unbuilt(ty) {
                return Err(format!(
                    "field `{name}` is declared {}, which a SQL source cannot read",
                    t.spell()
                ));
            }
        }
        let found = self
            .config
            .fields
            .iter()
            .map(|(name, _)| {
                columns
                    .iter()
                    .position(|c| c == name)
                    .ok_or_else(|| format!("the result has no column `{name}`, which the record declares"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for c in columns {
            if !self.config.fields.iter().any(|(name, _)| name == c) && self.warned.insert(c.clone()) {
                tracing::warn!(name: "column_unread", target: "sources", column = %c, "a result column that no record field reads is left out");
            }
        }
        Ok(found)
    }

    /// Hands out up to `max_rows` pending rows as one read, in `batch`.
    fn hand_out(&mut self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Vec<SourceRecord> {
        let Some(pending) = self.pending.as_mut() else {
            return Vec::new();
        };
        let mut n = 0;
        let mut bytes = 0;
        for row in pending.rows.iter().take(max_rows) {
            bytes += row.iter().map(Value::size).sum::<usize>();
            if n > 0 && bytes > max_bytes {
                break;
            }
            n += 1;
        }
        // A row over `max_bytes` still goes, alone: refusing it would stop the source there.
        let n = n.max(1);
        let rows: Vec<Vec<Value>> = pending.rows.drain(..n).collect();
        let rows_held = rows.iter().map(|row| held(row)).sum::<usize>();
        drop(self.held.split(rows_held));
        let added: Vec<LedgerEntry> = pending.entries.drain(..n.min(pending.entries.len())).collect();
        let last = pending.rows.is_empty();
        let (cursor, removed) = match last {
            true => (pending.cursor.take(), std::mem::take(&mut pending.removed)),
            false => (None, Vec::new()),
        };
        if last {
            self.pending = None;
        }
        let reached = Reached { cursor, added, removed };
        self.reads.open_whole(batch, reached);
        self.records(rows)
    }

    /// `rows` as the records of one chunk.
    fn records(&self, mut rows: Vec<Vec<Value>>) -> Vec<SourceRecord> {
        let columns = self.columns.as_ref().expect("a poll matched the fields");
        // Taken out of the rows, so a column is built without copying every value.
        let columns = (columns.iter())
            .map(|&at| {
                rows.iter_mut()
                    .map(|r| std::mem::replace(&mut r[at], Value::Null))
                    .collect()
            })
            .collect();
        let chunk = chunk(&self.config.fields, columns);
        let chunk = Arc::new(chunk.with_constant("__source.database", Meta::Str(self.config.place.as_bytes())));
        (0..rows.len() as u32)
            .map(|row| SourceRecord {
                chunk: chunk.clone(),
                row,
            })
            .collect()
    }

    /// Waits in line for `need` bytes in all, holding nothing else of the sources' bank, so the next poll runs at once
    /// with room for what this one could not hold (`Claim`). Blocking: the source reads on a thread of its own.
    fn wait_for_room(&mut self, need: usize) {
        if let Err(e) = self.account.wait_blocking(&mut self.claim, need) {
            let said = match self.config.mode {
                Mode::Comparing { .. } => too_many(&e),
                _ => too_large(&e),
            };
            self.pacer.failed(said, None);
        }
    }

    /// Gives back what its grant holds past its pending rows, such as rows a poll left out or read before it
    /// failed.
    fn trim(&mut self) {
        let keep = self
            .pending
            .as_ref()
            .map_or(0, |p| p.rows.iter().map(|row| held(row)).sum());
        let held = &mut self.held;
        drop(held.split(held.bytes().saturating_sub(keep)));
    }

    /// Takes the oldest reads that are finished, and keeps what they reached as progress.
    fn settle(&mut self) {
        for reached in self.reads.take() {
            if reached.cursor.is_none() && reached.added.is_empty() && reached.removed.is_empty() {
                continue;
            }
            let progress = self.progress.get_or_insert_with(Progress::default);
            if reached.cursor.is_some() {
                progress.cursor = reached.cursor;
            }
            // One pass over each list for the whole read, not one per key: a commit can finish many reads of many new
            // rows at once, so a pass per key is quadratic.
            let added: HashSet<&str> = reached.added.iter().map(|e| e.item.as_str()).collect();
            progress.removed.retain(|item| !added.contains(item.as_str()));
            progress.added.retain(|e| !added.contains(e.item.as_str()));
            progress.added.extend(reached.added);
            let removed: HashSet<&str> = reached.removed.iter().map(String::as_str).collect();
            progress.added.retain(|e| !removed.contains(e.item.as_str()));
            progress.removed.extend(reached.removed);
        }
    }
}

impl<D: Driver + 'static> Source for SqlSource<D> {
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        if self.blocked {
            std::thread::sleep(timeout);
            return Ok(Vec::new());
        }
        if self.pending.is_none() {
            if self.running.is_none() {
                let now = Instant::now();
                if self.pacer.retrying() {
                    // A backoff can outlast the warning, so a failure is told again while it is waited out.
                    self.pacer.relog();
                    self.pacer.wait(now + timeout);
                    return Ok(Vec::new());
                }
                if now < self.next_poll {
                    std::thread::sleep((self.next_poll - now).min(timeout));
                    return Ok(Vec::new());
                }
                self.start();
            }
            let Some(result) = self.answer(timeout) else {
                return Ok(Vec::new());
            };
            let finding = std::mem::take(&mut self.finding_newest);
            let polled = match result {
                Err(stopped @ (Failed::NoRoom { .. } | Failed::Stopped)) => Err(stopped),
                result if finding => {
                    (self.found_newest(result.map_err(|e| e.said())).map(|()| false)).map_err(Failed::Said)
                }
                result => self.poll(result),
            };
            self.trim();
            match polled {
                Ok(full) => {
                    // Its rows are held: what the claim was granted past them goes back.
                    self.claim = None;
                    // A poll that only asks for a wider read, or finds the largest value, has read nothing yet.
                    if !finding && !self.wide && self.running.is_none() {
                        self.answered += 1;
                    }
                    self.pacer.landed();
                    if finding {
                        return Ok(Vec::new());
                    }
                    // The database reads what a full poll left waiting while these rows go out.
                    if full && self.reads_ahead && self.pending.is_some() && self.running.is_none() {
                        self.start();
                    }
                }
                Err(Failed::NoRoom { need }) => {
                    self.wait_for_room(need);
                    return Ok(Vec::new());
                }
                Err(Failed::Stopped) => {
                    self.claim = None;
                    return Ok(Vec::new());
                }
                Err(failed) => {
                    self.claim = None;
                    if let Some(running) = &self.running {
                        running.unwanted.cancel();
                    }
                    self.pacer.failed(failed.said(), None);
                    return Ok(Vec::new());
                }
            }
        }
        Ok(self.hand_out(batch, max_rows, max_bytes))
    }

    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        self.reads.commit(done);
        self.settle();
        Ok(())
    }

    fn block(&mut self) -> Result<(), IoError> {
        self.blocked = true;
        Ok(())
    }

    fn held(&mut self, max_rows: usize) -> Vec<SourceRecord> {
        let rows = |pending: &Pending| pending.rows.iter().take(max_rows).cloned().collect();
        (self.pending.as_ref()).map_or_else(Vec::new, |pending| self.records(rows(pending)))
    }

    fn release(&mut self) -> Result<(), IoError> {
        self.blocked = false;
        Ok(())
    }

    fn connection_error(&self) -> Option<String> {
        self.pacer.error().map(str::to_string)
    }

    fn waiting(&self) -> usize {
        self.reads.waiting()
    }

    fn wanted(&self, down: bool) -> bool {
        self.account.wanted(down)
    }

    fn held_bytes(&self) -> Option<u64> {
        // The rows a running poll reads are not counted here until it hands them over.
        Some(self.held.bytes() as u64)
    }

    fn take_progress(&mut self) -> Option<Progress> {
        self.progress.take()
    }

    fn resume(&mut self, from: Progress) -> Result<(), IoError> {
        self.cursor = match from.cursor {
            Some(text) => Some(
                serde_json::from_str(&text)
                    .map_err(|e| IoError::rejected(format!("the stored position is not one this source wrote: {e}")))?,
            ),
            None => None,
        };
        // Where an earlier assigned worker began, before it sent a row.
        if let Some(begun) = self.cursor.as_mut().and_then(|c| c.remove(FROM)) {
            self.cursor = None;
            self.from = (begun != Value::Null).then_some(begun);
            self.from_known = true;
        }
        // A position column the stored cursor lacks would bind null, which no row passes: the source would read
        // nothing ever again, and say nothing.
        if let (Some(cursor), Mode::Incrementing(p) | Mode::UpdatedAt(p)) = (&self.cursor, &self.config.mode)
            && let Some(name) = p.columns.iter().find(|name| !cursor.contains_key(*name))
        {
            return Err(IoError::rejected(format!(
                "the stored position has no `{name}`, which this source's position is ordered by; \
                 it was stored under another position"
            )));
        }
        // A source switched to a mode that keeps no ledger ignores the ledger it resumed with.
        if !self.config.mode.keeps_ledger() {
            return Ok(());
        }
        let added = from.added.iter().map(|e| (e.item.as_str(), e.entry.as_str()));
        self.ledger.keep(added, |_| self.generation).map_err(IoError::transient)
    }
}

/// The error for a source comparing values whose rows the memory bank refused as [`TooLarge`].
fn too_many(e: &TooLarge) -> String {
    format!(
        "`By comparing values` has too many rows to remember in the {} this worker gives this source, so this poll \
         sends none. Return fewer rows in the query, give the worker more memory, or choose `By an incrementing column` \
         or `By updated at`.",
        crate::worker::memory::mib(e.most as u64),
    )
}

/// Why a poll that found `key` on two rows failed.
fn twice(key: &str) -> String {
    format!("two rows have the key {key}; a key must be unique")
}

/// A cursor as it is stored: an object of each name's value, in the order given.
fn stored_cursor<'v>(members: impl IntoIterator<Item = (&'v str, &'v Value)>) -> String {
    let mut out = vec![b'{'];
    for (i, (name, value)) in members.into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        crate::format::json::write_json_string(name.as_bytes(), &mut out);
        out.push(b':');
        stored(value, &mut out);
    }
    out.push(b'}');
    String::from_utf8(out).expect("a stored value is UTF-8")
}

/// Values as they are stored: an array of each.
fn stored_row<'v>(values: impl IntoIterator<Item = &'v Value>) -> Vec<u8> {
    let mut out = vec![b'['];
    for (i, value) in values.into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        stored(value, &mut out);
    }
    out.push(b']');
    out
}

/// A row's values, hashed: SHA-256 of their JSON, which is canonical for one order of fields.
fn hash(row: &[&Value]) -> String {
    let text = stored_row(row.iter().copied());
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &text);
    BytesForm::Hex.text(digest.as_ref())
}

/// The SQL that reads a column smeltr cannot read as its text: an expression over the column's quoted name, with `q.`
/// before the name.
pub(crate) type AsText = fn(&str) -> String;

/// `sql` rebuilt to read each column smeltr cannot read as its text, with those columns' names; None when smeltr reads
/// every column. `columns` are the statement's, each by name, with how it is read as text when smeltr cannot read its
/// type. A query's own types are the user's to choose, and `SELECT *` takes whatever the table holds; text keeps the
/// value.
pub(crate) fn cast_unreadable<'c>(
    sql: &str,
    dialect: Dialect,
    columns: impl IntoIterator<Item = (Cow<'c, str>, Option<AsText>)>,
) -> Option<(String, Vec<String>)> {
    let columns: Vec<_> = columns.into_iter().collect();
    let mut names = HashSet::new();
    // Two columns of one name cannot be named apart; the poll refuses them, saying so, without the cast.
    if columns.iter().all(|(_, text)| text.is_none()) || !columns.iter().all(|(name, _)| names.insert(name)) {
        return None;
    }
    let rest = sql.strip_prefix("SELECT *")?;
    let list: Vec<String> = (columns.iter())
        .map(|(name, text)| {
            let name = quote(dialect, name);
            match text {
                None => format!("q.{name}"),
                Some(text) => format!("{} AS {name}", text(&format!("q.{name}"))),
            }
        })
        .collect();
    let cast = (columns.iter().filter(|(_, text)| text.is_some()))
        .map(|(name, _)| name.to_string())
        .collect();
    Some((format!("SELECT {}{rest}", list.join(", ")), cast))
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::Batches;
    use crate::sync::Mutex;

    /// `v` as a driver reads a JSON column.
    fn json(v: serde_json::Value) -> Value {
        crate::io::values::json(&serde_json::to_vec(&v).unwrap()).unwrap()
    }

    /// One run a driver was asked for: the statement and the values bound to it.
    type Asked = (Statement, Vec<Value>);

    /// A driver that answers each run with the next scripted result, and keeps what it was asked.
    #[derive(Clone, Default)]
    struct Scripted {
        answers: Arc<Mutex<VecDeque<Result<Rows, String>>>>,
        asked: Arc<Mutex<Vec<Asked>>>,
        /// When set, the next run panics instead of answering, as a driver does on a wire answer it cannot parse.
        panic_next: Arc<Mutex<bool>>,
        /// When set, each run answers only once a signal comes through it.
        gate: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
        /// When set, the next run fails with it once its rows are read.
        fail_after_rows: Arc<Mutex<Option<String>>>,
        /// How many statements have ended.
        ended: Arc<Mutex<usize>>,
        /// What the last run would stop on.
        unwanted: Arc<Mutex<Option<CancellationToken>>>,
    }

    impl Scripted {
        fn answer(&self, columns: &[&str], rows: Vec<Vec<Value>>) {
            self.answers.lock().push_back(Ok(Rows {
                columns: columns.iter().map(|c| c.to_string()).collect(),
                rows,
                as_text: Vec::new(),
            }));
        }

        fn fail(&self, why: &str) {
            self.answers.lock().push_back(Err(why.to_string()));
        }

        fn panic_once(&self) {
            *self.panic_next.lock() = true;
        }

        fn last_asked(&self) -> (Statement, Vec<Value>) {
            self.asked.lock().last().cloned().expect("a run")
        }
    }

    impl Driver for Scripted {
        fn dialect(&self) -> Dialect {
            Dialect::Postgres
        }

        fn run(&mut self, statement: &Statement, values: &[Value], held: &DriverGrant) -> Result<Rows, String> {
            self.asked.lock().push((statement.clone(), values.to_vec()));
            *self.unwanted.lock() = Some(held.unwanted());
            if std::mem::take(&mut *self.panic_next.lock()) {
                panic!("the wire said nothing a driver expects");
            }
            if let Some(gate) = self.gate.lock().as_ref() {
                gate.recv().unwrap();
            }
            let rows = self.answers.lock().pop_front().unwrap_or_else(|| Ok(Rows::default()))?;
            let end = self.fail_after_rows.lock().take().map_or(Ok(()), Err);
            let read = read_as_driver(held, rows, end);
            *self.ended.lock() += 1;
            read
        }

        fn describe(&mut self, _: &Statement) -> Result<Vec<Described>, String> {
            Ok(Vec::new())
        }

        fn plan(&mut self, _: &Statement, _: &[Value]) -> Result<Verdict, String> {
            Ok(Verdict::Indexed {
                indexes: Vec::new(),
                rows: 0,
            })
        }
    }

    const COLUMNS: &[&str] = &["id", "name"];

    fn row(id: i64, name: &str) -> Vec<Value> {
        vec![Value::Int(id), Value::Str(name.into())]
    }

    fn source(driver: &Scripted, mode: Mode, batch: u32) -> SqlSource<Scripted> {
        SqlSource::new(
            driver.clone(),
            SqlSourceConfig {
                query: Query::parse("SELECT id, name FROM t", Dialect::Postgres).unwrap(),
                mode,
                fields: Arc::from(vec![
                    ("id".to_string(), DataType::I64),
                    ("name".to_string(), DataType::Str),
                ]),
                poll_interval: Duration::ZERO,
                batch,
                place: Arc::from("postgres://db/t"),
            },
            &MemoryBank::new(0),
            &crate::io::ledger::tests::folder("sql"),
        )
    }

    fn by_id() -> Mode {
        Mode::Incrementing(Position {
            columns: vec!["id".into()],
            settle: None,
            start: Start::Beginning,
        })
    }

    /// A position with a tie-break.
    fn by_id_and_name() -> Mode {
        Mode::Incrementing(Position {
            columns: vec!["id".into(), "name".into()],
            settle: None,
            start: Start::Beginning,
        })
    }

    /// Returns one hand-out, waiting for a running poll when there is nothing to hand out.
    fn poll(s: &mut SqlSource<Scripted>, max_rows: usize) -> Batches {
        loop {
            let got = crate::fake::poll(s, max_rows, usize::MAX, Duration::ZERO).unwrap();
            if !got.records.is_empty() || s.running.is_none() {
                return got;
            }
        }
    }

    fn commit(s: &mut SqlSource<Scripted>, polled: &Batches) {
        s.commit(&polled.ids).unwrap();
    }

    fn ids(records: &[SourceRecord]) -> Vec<i64> {
        records
            .iter()
            .map(|r| r.chunk.column(0).i64().unwrap().values[r.row as usize])
            .collect()
    }

    /// A blocked source shows copies of the rows it read and has not handed over, and still hands over each.
    #[test]
    fn a_blocked_source_shows_the_rows_it_holds_and_keeps_them() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, "c")]);
        let mut s = source(&driver, by_id(), 100);
        assert!(s.held(10).is_empty(), "it has read nothing");
        assert_eq!(ids(&poll(&mut s, 1).records), [1]);
        s.block().unwrap();
        assert_eq!(ids(&s.held(1)), [2]);
        assert_eq!(ids(&s.held(10)), [2, 3]);
        s.release().unwrap();
        assert_eq!(ids(&poll(&mut s, 10).records), [2, 3]);
    }

    #[test]
    fn a_full_poll_reads_the_next_rows_while_its_own_go_out() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b")]);
        driver.answer(COLUMNS, vec![row(3, "c")]);
        let mut s = source(&driver, by_id_and_name(), 2);
        assert_eq!(ids(&poll(&mut s, 1).records), [1]);
        assert!(s.running.is_some(), "the next poll runs while row 2 waits to go out");
        assert_eq!(ids(&poll(&mut s, 1).records), [2]);
        assert_eq!(ids(&poll(&mut s, 1).records), [3]);
        assert_eq!(
            driver.last_asked().1,
            [Value::Int(2), Value::Str("b".into())],
            "it read past the full poll's last row"
        );
    }

    #[test]
    fn run_reads_no_poll_ahead() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b")]);
        let mut s = source(&driver, by_id(), 100);
        s.read_at_most(2);
        assert_eq!(ids(&poll(&mut s, 1).records), [1]);
        assert!(s.running.is_none(), "Run reads once");
    }

    #[test]
    fn a_position_moves_only_once_every_record_before_it_commits() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, "c")]);
        let mut s = source(&driver, by_id(), 100);
        let first = poll(&mut s, 2);
        let second = poll(&mut s, 2);
        assert_eq!((ids(&first), ids(&second)), (vec![1, 2], vec![3]));
        commit(&mut s, &second);
        assert!(s.take_progress().is_none(), "the first hand-out is not yet delivered");
        commit(&mut s, &first);
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"id":{"int":3}}"#)
        );
    }

    /// The rows a poll asks for, from its `LIMIT`.
    fn limit_asked(driver: &Scripted) -> u32 {
        let sql = driver.last_asked().0.sql;
        sql.rsplit("LIMIT ").next().unwrap().trim().parse().unwrap()
    }

    #[test]
    fn a_source_holds_the_rows_it_has_not_handed_out() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, "c")]);
        let mut s = source(&driver, by_id(), 100);
        assert_eq!(s.held_bytes(), Some(0));
        poll(&mut s, 2);
        assert_eq!(s.held_bytes(), Some(held(&row(3, "c")) as u64));
        poll(&mut s, 2);
        assert_eq!(s.held_bytes(), Some(0));
    }

    /// A poll whose rows find no room past the source's reserve gives them back and waits in line holding nothing, and
    /// the next poll reads them into the room its claim was granted.
    #[test]
    fn a_poll_refused_room_past_its_reserve_waits_in_line_and_polls_again() {
        /// How long another source keeps the bank's room before it gives it back.
        const KEPT_FOR: Duration = Duration::from_millis(200);
        let driver = Scripted::default();
        let mut s = source(&driver, by_id(), 100);
        let rows = vec![row(1, "a"), row(2, "b")];
        let need: usize = rows.iter().map(|r| held(r)).sum();
        let bank = MemoryBank::new(need);
        s.account = bank.open(0);
        s.held = s.account.grant();
        let elsewhere = bank
            .open(0)
            .try_take(need)
            .unwrap()
            .expect("another source borrows all there is");
        driver.answer(COLUMNS, rows.clone());
        driver.answer(COLUMNS, rows);
        let giving_back = std::thread::spawn(move || {
            std::thread::sleep(KEPT_FOR);
            drop(elsewhere);
        });
        assert!(poll(&mut s, 10).records.is_empty(), "no room: the poll waited in line");
        giving_back.join().unwrap();
        let polled = poll(&mut s, 10);
        assert_eq!(polled.records.len(), 2, "the poll ran again with room for its rows");
        assert_eq!(driver.asked.lock().len(), 2);
        assert!(s.claim.is_none(), "its rows are held, and the claim is done");
        assert!(!s.pacer.retrying(), "waiting for room is not a failure");
    }

    fn attempt(handed: &DriverGrant) -> Attempt {
        let columns = COLUMNS.iter().map(|c| c.to_string()).collect();
        handed.attempt(columns, Vec::new()).unwrap()
    }

    /// A driver takes each row it reads of the source's account, and a result larger than the source could ever hold
    /// fails the poll, saying so.
    #[tokio::test]
    async fn a_result_past_what_its_source_could_hold_fails() {
        let a = row(1, "a");
        let account = MemoryBank::new(0).open(held(&a));
        let handed = DriverGrant::of(&account);
        let mut result = attempt(&handed);
        assert!(result.push(a.clone()).await.is_ok());
        assert_eq!(account.held(), held(&a));
        let failure = result.push(a.clone()).await.unwrap_err();
        assert!(failure.text.contains("too large"), "{}", failure.text);
        assert!(failure.broken, "the rest of the result is not read");
        drop(result);
        assert_eq!(account.held(), 0);
        let Some(Failed::TooLarge(refused)) = handed.give_back().2 else {
            panic!("the refusal is kept");
        };
        assert_eq!((refused.bytes, refused.most), (2 * held(&a), held(&a)));
    }

    /// An attempt that does not answer, such as one retried on a new connection, gives back what its rows took; one
    /// that answers keeps them.
    #[tokio::test]
    async fn an_attempt_that_does_not_answer_gives_its_rows_back() {
        let a = row(1, "a");
        let account = MemoryBank::new(0).open(4 * held(&a));
        let handed = DriverGrant::of(&account);
        let mut failed = attempt(&handed);
        assert!(failed.push(a.clone()).await.is_ok());
        assert_eq!(account.held(), held(&a));
        drop(failed);
        assert_eq!(account.held(), 0);
        let mut answered = attempt(&handed);
        assert!(answered.push(a.clone()).await.is_ok());
        assert_eq!(answered.answered().rows, std::slice::from_ref(&a));
        assert_eq!(handed.give_back().0.bytes(), held(&a));
    }

    /// Rows go out in pieces while the statement still reads, and the next statement goes on past the last.
    #[test]
    fn a_result_goes_out_in_pieces_as_it_arrives() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (1..=5).map(|i| row(i, "a")).collect());
        let mut s = source(&driver, by_id_and_name(), 5);
        s.piece.rows = 2;
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2]);
        assert!(
            s.running.is_some(),
            "the statement waits for its second piece to be taken"
        );
        assert!(!s.read_once(), "the poll has not answered");
        assert_eq!(ids(&poll(&mut s, 10)), [3, 4]);
        assert_eq!(ids(&poll(&mut s, 10)), [5]);
        assert!(s.read_once());
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(driver.asked.lock().len(), 2, "one statement read all five rows");
        assert_eq!(driver.last_asked().1, [Value::Int(5), Value::Str("a".into())]);
    }

    #[test]
    fn progress_moves_with_each_piece() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (1..=3).map(|i| row(i, "a")).collect());
        let mut s = source(&driver, by_id(), 100);
        s.piece.rows = 2;
        let first = poll(&mut s, 10);
        commit(&mut s, &first);
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"id":{"int":2}}"#)
        );
    }

    /// Without a tie-break, a source that stopped after half the rows of one value would skip the rest.
    #[test]
    fn rows_sharing_a_position_stay_in_one_piece() {
        let driver = Scripted::default();
        let rows = [1, 2, 2, 2, 3].map(|i| row(i, "a")).to_vec();
        driver.answer(COLUMNS, rows);
        let mut s = source(&driver, by_id(), 100);
        s.piece.rows = 2;
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2, 2, 2]);
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
    }

    #[test]
    fn a_piece_of_wide_rows_ends_at_its_bytes() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (1..=3).map(|i| row(i, "a")).collect());
        let mut s = source(&driver, by_id(), 100);
        s.piece.bytes = 2 * held(&row(1, "a"));
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2]);
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
    }

    /// A full result without a tie-break may lack rows of its last value, whether or not that value fills what is left
    /// after its last piece: the next statement reads them all.
    #[test]
    fn a_full_result_in_pieces_stops_before_its_last_run_of_one_value() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, [1, 2, 3, 3].map(|i| row(i, "a")).to_vec());
        let mut s = source(&driver, by_id(), 4);
        s.piece.rows = 1;
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        assert_eq!(ids(&poll(&mut s, 10)), [2]);
        assert!(poll(&mut s, 10).is_empty());
        poll(&mut s, 10);
        assert_eq!((driver.last_asked().1, limit_asked(&driver)), (vec![Value::Int(2)], 4));
    }

    /// A source that takes no piece for the wait ends the statement, and reads on after the last piece it took.
    #[test]
    fn a_statement_its_source_stops_reading_ends_and_the_next_goes_on_after_the_last_piece() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (1..=4).map(|i| row(i, "a")).collect());
        driver.answer(COLUMNS, (3..=4).map(|i| row(i, "a")).collect());
        let mut s = source(&driver, by_id(), 100);
        s.piece.rows = 1;
        s.piece.wait = Duration::from_millis(50);
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        // The second piece waits to be taken and the third for the second, until the statement ends.
        let deadline = Instant::now() + Duration::from_secs(10);
        while *driver.ended.lock() == 0 {
            assert!(Instant::now() < deadline, "the statement waits on");
            std::thread::yield_now();
        }
        assert_eq!(ids(&poll(&mut s, 10)), [2]);
        assert!(
            poll(&mut s, 10).is_empty(),
            "the statement ended before its third piece"
        );
        assert!(
            s.connection_error().is_none(),
            "a slow destination is not a database failure"
        );
        s.piece.wait = PIECE.wait;
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
        assert_eq!(driver.last_asked().1, [Value::Int(2)]);
        assert_eq!(ids(&poll(&mut s, 10)), [4]);
    }

    #[test]
    fn a_statement_waits_for_its_source_only_so_long_in_all() {
        let account = MemoryBank::new(0).open(PAYLOAD_RESERVE as usize);
        let (to, pieces) = mpsc::channel();
        let handing = Pieces {
            position: vec!["id".into()],
            room: Arc::new(Semaphore::new(1)),
            to,
        };
        let wait = Duration::from_secs(3);
        let limits = PieceLimits { rows: 1, wait, ..PIECE };
        let handed = DriverGrant::new(&account, None, limits, Some(handing), CancellationToken::new());
        // Each piece is taken well within the wait, but all of them together are not.
        let taking = std::thread::spawn(move || {
            let mut taken = 0;
            while let Ok(piece) = pieces.recv() {
                std::thread::sleep(wait / 4);
                drop(piece);
                taken += 1;
            }
            taken
        });
        let rows = Rows {
            columns: vec!["id".into(), "name".into()],
            rows: (0..100).map(|i| row(i, "a")).collect(),
            as_text: Vec::new(),
        };
        assert!(read_as_driver(&handed, rows, Ok(())).is_err());
        assert!(matches!(handed.give_back().2, Some(Failed::Stopped)));
        assert!((2..=6).contains(&taking.join().unwrap()));
    }

    #[test]
    fn a_piece_never_ends_between_texts_the_database_may_hold_equal() {
        let rows = || vec![row(1, "a"), row(1, "A"), row(2, "A"), row(2, "b")];
        let pieces = |columns: &[&str]| {
            let driver = Scripted::default();
            driver.answer(COLUMNS, rows());
            let position = Position {
                columns: columns.iter().map(|c| c.to_string()).collect(),
                settle: None,
                start: Start::Beginning,
            };
            let mut s = source(&driver, Mode::Incrementing(position), 100);
            s.piece.rows = 1;
            let mut sizes = Vec::new();
            while sizes.iter().sum::<usize>() < rows().len() {
                sizes.push(poll(&mut s, 10).len());
            }
            sizes
        };
        assert_eq!(pieces(&["name"]), [4], "text alone: the result goes out whole");
        assert_eq!(pieces(&["id", "name"]), [2, 2], "only where the number changes");
    }

    #[test]
    fn a_statement_the_database_ends_early_goes_on_after_the_last_piece() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (1..=3).map(|i| row(i, "a")).collect());
        *driver.fail_after_rows.lock() = Some("the server is shutting down".into());
        driver.answer(COLUMNS, vec![row(3, "a")]);
        let mut s = source(&driver, by_id(), 100);
        s.piece.rows = 1;
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        assert_eq!(ids(&poll(&mut s, 10)), [2]);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("shutting down"));
        s.pacer.retry_now();
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
        assert_eq!(driver.last_asked().1, [Value::Int(2)]);
    }

    /// A row of one piece that fails the poll stops the pieces after it, which would otherwise move the position past
    /// it.
    #[test]
    fn no_piece_after_a_failed_one_goes_out() {
        let driver = Scripted::default();
        let null = vec![Value::Null, Value::Str("b".into())];
        driver.answer(COLUMNS, vec![row(1, "a"), null, row(3, "c"), row(4, "d")]);
        driver.answer(COLUMNS, vec![row(2, "b"), row(3, "c")]);
        let mut s = source(&driver, by_id(), 100);
        s.piece.rows = 1;
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("is null"));
        assert!(driver.unwanted.lock().as_ref().unwrap().is_cancelled());
        assert!(poll(&mut s, 10).is_empty(), "the failed statement ends");
        assert!(s.connection_error().is_some(), "its end is not a success");
        s.pacer.retry_now();
        assert_eq!(ids(&poll(&mut s, 10)), [2]);
        assert_eq!(driver.last_asked().1, [Value::Int(1)]);
    }

    /// A driver tries a statement again when it finds its connection closed. Once rows have gone out, that would send
    /// them again and move the position back.
    #[tokio::test]
    async fn a_statement_that_has_handed_over_a_piece_is_not_tried_again() {
        let account = MemoryBank::new(0).open(PAYLOAD_RESERVE as usize);
        let (to, pieces) = mpsc::channel();
        let handing = Pieces {
            position: vec!["id".into()],
            room: Arc::new(Semaphore::new(1)),
            to,
        };
        let limits = PieceLimits { rows: 1, ..PIECE };
        let handed = DriverGrant::new(&account, None, limits, Some(handing), CancellationToken::new());
        let mut first = attempt(&handed);
        assert!(first.push(row(1, "a")).await.is_ok());
        assert!(first.push(row(2, "b")).await.is_ok());
        assert_eq!(pieces.try_recv().unwrap().rows.rows, [row(1, "a")]);
        drop(first);
        assert!(handed.attempt(Vec::new(), Vec::new()).is_err());
    }

    #[test]
    fn a_full_poll_without_a_tie_break_stops_before_its_last_run_of_one_value() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(2, "c")]);
        let mut s = source(&driver, by_id(), 3);
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        poll(&mut s, 10);
        assert_eq!((driver.last_asked().1, limit_asked(&driver)), (vec![Value::Int(1)], 3));
    }

    #[test]
    fn a_run_of_one_value_filling_the_batch_is_read_again_at_twice_the_batch() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(5, "a"), row(5, "b")]);
        driver.answer(COLUMNS, vec![row(5, "a"), row(5, "b"), row(5, "c"), row(6, "d")]);
        let mut s = source(&driver, by_id(), 2);
        assert!(poll(&mut s, 10).is_empty());
        assert!(!s.read_once(), "a poll that only asks to read wider has read nothing");
        assert_eq!(ids(&poll(&mut s, 10)), [5, 5, 5]);
        assert!(driver.asked.lock()[1].0.sql.ends_with("LIMIT 4"));
        poll(&mut s, 10);
        assert_eq!((driver.last_asked().1, limit_asked(&driver)), (vec![Value::Int(5)], 2));
    }

    #[test]
    fn a_run_of_one_value_past_twice_the_batch_is_sent_and_the_rest_skipped() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(5, "a"), row(5, "b")]);
        driver.answer(COLUMNS, vec![row(5, "a"), row(5, "b"), row(5, "c"), row(5, "d")]);
        let mut s = source(&driver, by_id(), 2);
        poll(&mut s, 10);
        assert_eq!(ids(&poll(&mut s, 10)), [5, 5, 5, 5]);
        poll(&mut s, 10);
        assert_eq!((driver.last_asked().1, limit_asked(&driver)), (vec![Value::Int(5)], 2));
    }

    #[test]
    fn a_source_read_at_most_some_rows_plans_its_own_batch_first() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id(), 5000);
        assert!(s.next_statement(false).0.sql.ends_with("LIMIT 5000"));
        s.read_at_most(20);
        assert!(s.next_statement(false).0.sql.ends_with("LIMIT 20"));
    }

    #[test]
    fn a_position_with_a_tie_break_reads_its_whole_batch() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(2, "c")]);
        let mut s = source(&driver, by_id_and_name(), 3);
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2, 2]);
    }

    #[test]
    fn the_next_poll_reads_past_the_last_row_read() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(7, "a")]);
        let mut s = source(&driver, by_id(), 100);
        poll(&mut s, 10);
        assert!(
            driver.last_asked().1.is_empty(),
            "the first poll reads from the beginning"
        );
        poll(&mut s, 10);
        let (statement, values) = driver.last_asked();
        assert!(statement.sql.contains("q.\"id\" > $1"), "{}", statement.sql);
        assert_eq!(values, [Value::Int(7)]);
    }

    #[test]
    fn a_full_poll_reads_again_at_once_and_a_short_one_waits() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b")]);
        driver.answer(COLUMNS, vec![row(3, "c")]);
        let mut s = source(&driver, by_id_and_name(), 2);
        s.config.poll_interval = Duration::from_secs(3600);
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2]);
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(driver.asked.lock().len(), 2);
    }

    #[test]
    fn a_resumed_source_reads_past_the_stored_position() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id(), 100);
        s.resume(Progress {
            cursor: Some(r#"{"id":{"int":41}}"#.into()),
            ..Progress::default()
        })
        .unwrap();
        poll(&mut s, 10);
        assert_eq!(driver.last_asked().1, [Value::Int(41)]);
        assert!(
            s.resume(Progress {
                cursor: Some("not json".into()),
                ..Progress::default()
            })
            .is_err()
        );
    }

    #[test]
    fn a_stored_position_without_the_position_column_is_refused() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id(), 100);
        let refused = s
            .resume(Progress {
                cursor: Some(r#"{"stamp":{"int":41}}"#.into()),
                ..Progress::default()
            })
            .unwrap_err();
        assert!(refused.to_string().contains("has no `id`"), "{refused}");
    }

    #[test]
    fn a_poll_hands_out_rows_up_to_its_bytes_and_one_over_alone() {
        let driver = Scripted::default();
        let big = "x".repeat(100);
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, &big), row(4, "c")]);
        let mut s = source(&driver, by_id(), 100);
        let first = crate::fake::poll(&mut s, 10, 20, Duration::from_secs(5)).unwrap();
        assert_eq!(ids(&first), [1, 2], "each row is eight bytes and one");
        let second = crate::fake::poll(&mut s, 10, 20, Duration::ZERO).unwrap();
        assert_eq!(ids(&second), [3], "a row over the limit goes alone");
        assert_eq!(ids(&crate::fake::poll(&mut s, 10, 20, Duration::ZERO).unwrap()), [4]);
    }

    #[test]
    fn a_statement_that_outlasts_the_timeout_is_picked_up_by_a_later_poll() {
        let driver = Scripted::default();
        let (go, gate) = mpsc::channel();
        *driver.gate.lock() = Some(gate);
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut s = source(&driver, by_id(), 100);
        let started = Instant::now();
        assert!(
            crate::fake::poll(&mut s, 10, usize::MAX, Duration::from_millis(50))
                .unwrap()
                .is_empty()
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the poll waited out the statement"
        );
        assert!(
            crate::fake::poll(&mut s, 10, usize::MAX, Duration::ZERO)
                .unwrap()
                .is_empty()
        );
        go.send(()).unwrap();
        let got = crate::fake::poll(&mut s, 10, usize::MAX, Duration::from_secs(5)).unwrap();
        assert_eq!(ids(&got), [1]);
        assert_eq!(driver.asked.lock().len(), 1, "one statement ran");
    }

    #[test]
    fn a_running_statement_is_unwanted_once_its_source_is_gone() {
        let driver = Scripted::default();
        let (go, gate) = mpsc::channel();
        *driver.gate.lock() = Some(gate);
        let mut s = source(&driver, by_id(), 100);
        crate::wait::wait_until("the statement to run", Duration::from_secs(5), || {
            crate::fake::poll(&mut s, 10, usize::MAX, Duration::ZERO).unwrap();
            driver.unwanted.lock().is_some()
        });
        let unwanted = driver.unwanted.lock().clone().unwrap();
        assert!(!unwanted.is_cancelled(), "its source waits for it");
        let answering = std::thread::spawn(move || {
            let stopped = crate::wait::wait_for("the stop", Duration::from_secs(4), || {
                unwanted.is_cancelled().then_some(())
            });
            go.send(()).unwrap();
            stopped
        });
        drop(s);
        assert_eq!(*driver.ended.lock(), 1, "the source waited for its statement to stop");
        answering.join().unwrap().unwrap();
    }

    #[test]
    fn last_binds_null_before_the_first_row_and_is_remembered_after() {
        let driver = Scripted::default();
        driver.answer(
            &["id", "name", "batch"],
            vec![vec![Value::Int(1), Value::Str("a".into()), Value::Int(9)]],
        );
        let mut s = source(&driver, by_id(), 100);
        s.config.query = Query::parse(
            "SELECT id, name, batch FROM t WHERE (:last.batch IS NULL OR batch >= :last.batch)",
            Dialect::Postgres,
        )
        .unwrap();
        let records = poll(&mut s, 10);
        commit(&mut s, &records);
        assert_eq!(driver.last_asked().1, [Value::Null]);
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"batch":{"int":9},"id":{"int":1}}"#)
        );
        poll(&mut s, 10);
        assert_eq!(
            driver.last_asked().1,
            [Value::Int(9), Value::Int(1)],
            "and past the last row"
        );
    }

    #[test]
    fn a_position_too_large_to_keep_fails_the_poll() {
        let driver = Scripted::default();
        driver.answer(
            &["id", "name"],
            vec![vec![Value::Str("x".repeat(MAX_CURSOR)), Value::Null]],
        );
        let mut s = source(
            &driver,
            Mode::Incrementing(Position {
                columns: vec!["id".into()],
                settle: None,
                start: Start::Beginning,
            }),
            100,
        );
        assert!(poll(&mut s, 10).is_empty());
        assert!(
            s.connection_error().unwrap().contains("over the 1024"),
            "{:?}",
            s.connection_error()
        );
    }

    #[test]
    fn comparing_sends_new_and_changed_rows_and_notes_the_gone() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b")]);
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "B")]);
        driver.answer(COLUMNS, vec![row(2, "B")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let first = poll(&mut s, 10);
        assert_eq!(ids(&first), [1, 2]);
        commit(&mut s, &first);
        let progress = s.take_progress().unwrap();
        assert_eq!(
            progress.added.iter().map(|e| e.item.as_str()).collect::<Vec<_>>(),
            [r#"[{"int":1}]"#, r#"[{"int":2}]"#]
        );
        let second = poll(&mut s, 10);
        assert_eq!(ids(&second), [2], "only the changed row");
        commit(&mut s, &second);
        assert_eq!(s.take_progress().unwrap().added.len(), 1);
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(s.take_progress().unwrap().removed, [r#"[{"int":1}]"#]);
    }

    #[test]
    fn comparing_ignores_a_change_in_a_column_no_field_reads() {
        let driver = Scripted::default();
        let with_extra = |extra: i64| vec![vec![Value::Int(1), Value::Str("a".into()), Value::Int(extra)]];
        driver.answer(&["id", "name", "seen"], with_extra(1));
        driver.answer(&["id", "name", "seen"], with_extra(2));
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let first = poll(&mut s, 10);
        assert_eq!(ids(&first), [1]);
        commit(&mut s, &first);
        assert!(poll(&mut s, 10).is_empty());
    }

    #[test]
    fn a_narrow_cell_counts_more_held_than_its_record_bytes() {
        let row = [Value::Bool(true), Value::Null];
        assert!(held(&row) > row.iter().map(Value::size).sum::<usize>() + 2 * 8);
        assert_eq!(
            held(&[Value::Str("abc".into())]) - held(&[Value::Null]),
            3,
            "text counts its bytes"
        );
    }

    /// What the leader is handed holds each key at its last state: a key that changed, went away and came back is added
    /// once, with its last entry, and is not removed.
    #[test]
    fn progress_holds_each_keys_last_word_across_reads() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b")]);
        driver.answer(COLUMNS, vec![row(2, "c")]);
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "c")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        for _ in 0..3 {
            let read = poll(&mut s, 10);
            commit(&mut s, &read);
        }
        let progress = s.take_progress().unwrap();
        assert!(progress.removed.is_empty(), "{:?}", progress.removed);
        let mut added: Vec<&str> = progress.added.iter().map(|e| e.item.as_str()).collect();
        added.sort_unstable();
        assert_eq!(added, [r#"[{"int":1}]"#, r#"[{"int":2}]"#]);
        let changed = progress.added.iter().find(|e| e.item == r#"[{"int":2}]"#).unwrap();
        assert_eq!(
            changed.entry,
            hash(&[&Value::Int(2), &Value::Str("c".into())]),
            "the last entry"
        );
    }

    /// The number of new rows that [`a_commit_of_many_reads_settles_in_time`] reads before one commit.
    const ACKNOWLEDGED_AT_ONCE: i64 = 200_000;
    /// How many rows the reader takes at a time, as the runtime sets it.
    const READER_ROWS: usize = crate::worker::deploy::TICK_MAX_ROWS;
    /// A limit far longer than committing [`ACKNOWLEDGED_AT_ONCE`] rows takes, and far shorter than a pass over every
    /// key per key would take.
    const COMMIT_TAKES_AT_MOST: Duration = Duration::from_secs(10);

    /// A destination that acknowledges many reads at once, such as one that writes a file, commits them in one call.
    #[test]
    fn a_commit_of_many_reads_settles_in_time() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, (0..ACKNOWLEDGED_AT_ONCE).map(|i| row(i, "")).collect());
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let mut read = poll(&mut s, READER_ROWS);
        while read.records.len() < ACKNOWLEDGED_AT_ONCE as usize {
            let more = poll(&mut s, READER_ROWS);
            read.ids.extend(more.ids);
            read.records.extend(more.records);
        }
        let started = Instant::now();
        commit(&mut s, &read);
        let took = started.elapsed();
        assert_eq!(s.take_progress().unwrap().added.len(), ACKNOWLEDGED_AT_ONCE as usize);
        assert!(took < COMMIT_TAKES_AT_MOST, "{took:?}");
    }

    #[test]
    fn comparing_resumes_from_the_ledger() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut first = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let records = poll(&mut first, 10);
        commit(&mut first, &records);
        let progress = first.take_progress().unwrap();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut second = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        second.resume(progress).unwrap();
        assert!(poll(&mut second, 10).is_empty(), "an unchanged row is not sent again");
    }

    /// A source switched from comparing values to a position ignores its old ledger, and keeps no ledger.
    #[test]
    fn a_source_switched_from_comparing_leaves_its_old_ledger_behind() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id(), 100);
        s.resume(Progress {
            added: vec![LedgerEntry {
                item: r#"[{"int":1}]"#.to_string(),
                entry: "e".to_string(),
            }],
            ..Default::default()
        })
        .unwrap();
        assert!(!s.ledger.opened());
    }

    /// A poll that finds more keys gone than one batch hands the leader one batch, and the next poll the rest.
    #[test]
    fn keys_gone_past_one_batch_are_handed_on_by_later_polls() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, Vec::new());
        driver.answer(COLUMNS, Vec::new());
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let many = crate::io::ledger::GONE_AT_ONCE + 3;
        s.resume(Progress {
            added: (0..many)
                .map(|i| LedgerEntry {
                    item: format!(r#"[{{"int":{i}}}]"#),
                    entry: "e".to_string(),
                })
                .collect(),
            ..Default::default()
        })
        .unwrap();
        poll(&mut s, 10);
        assert_eq!(
            s.take_progress().unwrap().removed.len(),
            crate::io::ledger::GONE_AT_ONCE
        );
        poll(&mut s, 10);
        assert_eq!(s.take_progress().unwrap().removed.len(), 3, "the rest");
    }

    #[test]
    fn comparing_refuses_a_key_two_rows_share() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(1, "b")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("must be unique"));
    }

    #[test]
    fn comparing_refuses_a_kept_key_two_rows_share() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        driver.answer(COLUMNS, vec![row(1, "a"), row(1, "b")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let first = poll(&mut s, 10);
        commit(&mut s, &first);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("must be unique"));
    }

    /// The room to sort a poll's keys is taken whole, so the reserve's turn is free after the poll.
    #[test]
    fn a_compared_poll_leaves_the_reserves_turn_free() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, "c")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        s.account = MemoryBank::new(0).open(PAYLOAD_RESERVE as usize);
        s.held = s.account.grant();
        assert_eq!(poll(&mut s, 1).records.len(), 1);
        assert!(s.held_bytes().unwrap() > 0, "two rows wait");
        assert!(
            s.account.growing_grant().try_grow(1).unwrap(),
            "another grant grows into the reserve"
        );
    }

    /// The ledger is a file of its own, holding its own reserve: the source's account holds only rows not yet handed
    /// out.
    #[test]
    fn comparing_keeps_its_ledger_off_the_sources_account() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "b"), row(3, "c")]);
        driver.answer(COLUMNS, vec![row(3, "c")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let first = poll(&mut s, 10);
        commit(&mut s, &first);
        assert_eq!(
            (s.held_bytes(), s.account.held()),
            (Some(0), 0),
            "every row is handed out"
        );
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(s.take_progress().unwrap().removed.len(), 2, "the gone keys are found");
    }

    #[test]
    fn a_resumed_ledger_is_kept_off_the_sources_account() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let mut first = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let records = poll(&mut first, 10);
        commit(&mut first, &records);
        let progress = first.take_progress().unwrap();
        let rest = Progress {
            cursor: progress.cursor.clone(),
            added: (2..100)
                .map(|i| LedgerEntry {
                    item: format!(r#"[{{"int":{i}}}]"#),
                    entry: "e".repeat(64),
                })
                .collect(),
            ..Default::default()
        };
        s.resume(progress).unwrap();
        s.resume(rest).unwrap();
        assert_eq!((s.held_bytes(), s.account.held()), (Some(0), 0));
        driver.answer(COLUMNS, vec![row(1, "a")]);
        assert!(poll(&mut s, 10).is_empty(), "the resumed ledger has the row");
    }

    #[test]
    fn too_many_rows_to_compare_says_what_to_do() {
        let refused = TooLarge {
            bytes: 412_000_000,
            most: 268_435_456,
        };
        assert_eq!(
            too_many(&refused),
            "`By comparing values` has too many rows to remember in the 256 MiB this worker gives this source, so this \
             poll sends none. Return fewer rows in the query, give the worker more memory, or choose `By an \
             incrementing column` or `By updated at`."
        );
    }

    /// A source reading every poll remembers no ledger, so a result it could never hold says how to make it smaller.
    #[test]
    fn a_result_too_large_for_every_poll_says_how_to_make_it_smaller() {
        let driver = Scripted::default();
        let rows = PAYLOAD_RESERVE as usize / held(&row(0, "")) + 1;
        driver.answer(COLUMNS, (0..rows as i64).map(|i| row(i, "")).collect());
        let mut s = source(&driver, Mode::EveryPoll, 100);
        assert!(poll(&mut s, 10).is_empty());
        let error = s.connection_error().unwrap();
        assert!(
            error.contains("give the worker more memory, or make each poll smaller"),
            "{error}"
        );
    }

    #[test]
    fn a_changed_row_in_a_failed_poll_is_sent_by_the_next() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        driver.answer(COLUMNS, vec![row(1, "b"), row(2, "x"), row(2, "y")]);
        driver.answer(COLUMNS, vec![row(1, "b"), row(2, "x")]);
        let mut s = source(&driver, Mode::Comparing { key: vec!["id".into()] }, 100);
        let first = poll(&mut s, 10);
        commit(&mut s, &first);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("must be unique"));
        s.pacer.retry_now();
        s.next_poll = Instant::now();
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2]);
    }

    #[test]
    fn a_null_position_fails_the_poll() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a"), vec![Value::Null, Value::Str("b".into())]]);
        let mut s = source(&driver, by_id(), 100);
        assert!(poll(&mut s, 10).is_empty());
        assert!(
            s.connection_error().unwrap().contains("position `id` is null"),
            "{:?}",
            s.connection_error()
        );
    }

    #[test]
    fn a_position_read_only_as_text_fails_the_poll() {
        let driver = Scripted::default();
        driver.answers.lock().push_back(Ok(Rows {
            columns: COLUMNS.iter().map(|c| c.to_string()).collect(),
            rows: vec![row(1, "a")],
            as_text: vec!["id".into()],
        }));
        let mut s = source(&driver, by_id(), 100);
        assert!(poll(&mut s, 10).is_empty());
        assert!(
            s.connection_error()
                .unwrap()
                .contains("`id` is of a type smeltr reads only as text"),
            "{:?}",
            s.connection_error()
        );
    }

    #[test]
    fn a_position_holding_an_array_of_arrays_fails_the_poll() {
        let driver = Scripted::default();
        let grid = Value::Array(vec![Value::Array(vec![Value::Int(1)])]);
        driver.answer(
            &["id", "name", "batch"],
            vec![vec![Value::Int(1), Value::Str("a".into()), grid]],
        );
        let mut s = source(&driver, by_id(), 100);
        s.config.query = Query::parse("SELECT id, name FROM t WHERE batch > :last.batch", Dialect::Postgres).unwrap();
        assert!(poll(&mut s, 10).is_empty());
        assert!(
            s.connection_error()
                .unwrap()
                .contains("`batch` holds an array of arrays"),
            "{:?}",
            s.connection_error()
        );
    }

    #[test]
    fn a_float_that_is_not_finite_keeps_its_value_through_json() {
        for f in [f64::INFINITY, f64::NEG_INFINITY, 1.5] {
            let text = serde_json::to_string(&Value::Float(f)).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), Value::Float(f), "{text}");
        }
        let nan = serde_json::to_string(&Value::Float(f64::NAN)).unwrap();
        assert_eq!(nan, r#"{"float":"NaN"}"#);
        assert!(matches!(serde_json::from_str(&nan).unwrap(), Value::Float(f) if f.is_nan()));
        assert_ne!(hash(&[&Value::Float(f64::NAN)]), hash(&[&Value::Null]));
    }

    #[test]
    fn every_poll_sends_the_whole_result_and_keeps_nothing() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut s = source(&driver, Mode::EveryPoll, 100);
        let first = poll(&mut s, 10);
        commit(&mut s, &first);
        assert_eq!(ids(&poll(&mut s, 10)), [1]);
        assert!(s.take_progress().is_none());
        assert!(!driver.last_asked().0.sql.contains("WHERE"));
    }

    #[test]
    fn a_declared_column_the_result_lacks_fails_the_poll_and_an_extra_one_is_left_out() {
        let driver = Scripted::default();
        driver.answer(&["id"], vec![vec![Value::Int(1)]]);
        driver.answer(
            &["extra", "name", "id"],
            vec![vec![Value::Int(0), Value::Str("a".into()), Value::Int(1)]],
        );
        let mut s = source(&driver, by_id(), 100);
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.connection_error().unwrap().contains("no column `name`"));
        s.pacer.retry_now();
        s.next_poll = Instant::now();
        assert_eq!(ids(&poll(&mut s, 10)), [1], "matched by name, not by place");
        assert!(s.connection_error().is_none());
    }

    #[test]
    fn a_field_of_a_type_no_column_is_built_as_fails_the_poll() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut s = source(&driver, Mode::EveryPoll, 100);
        s.config.fields = Arc::from(vec![
            ("id".to_string(), DataType::I64),
            ("name".to_string(), DataType::Array(Box::new(DataType::Null))),
        ]);
        assert!(poll(&mut s, 10).is_empty());
        assert!(
            s.connection_error().unwrap().contains("field `name`"),
            "{:?}",
            s.connection_error()
        );
    }

    #[test]
    fn a_value_that_is_not_its_fields_type_is_null_and_noted() {
        let driver = Scripted::default();
        driver.answer(COLUMNS, vec![vec![Value::Int(1), json(serde_json::json!({"a": 1}))]]);
        let mut s = source(&driver, by_id(), 100);
        s.config.fields = Arc::from(vec![
            ("id".to_string(), DataType::I64),
            ("name".to_string(), DataType::I64),
        ]);
        let records = poll(&mut s, 10);
        let chunk = &records[0].chunk;
        assert!(!chunk.column(1).is_valid(0));
        assert_eq!(chunk.failed(), [(0, 1, r#"{"a":1}"#.to_string())]);
    }

    /// An open object keeps the keys of its column's value that it declares no field for, and a value that is not an
    /// object is noted under each field read from inside it.
    #[test]
    fn an_open_object_column_keeps_its_other_keys() {
        let driver = Scripted::default();
        driver.answer(
            &["id", "owner"],
            vec![
                vec![
                    Value::Int(1),
                    json(serde_json::json!({"name": "ann", "age": 4, "home": {"city": "Oslo"}})),
                ],
                vec![Value::Int(2), json(serde_json::json!("ann"))],
            ],
        );
        let mut s = source(&driver, by_id(), 100);
        s.config.fields = Arc::from(vec![
            ("id".to_string(), DataType::I64),
            (
                "owner".to_string(),
                DataType::Struct(vec![("name".into(), DataType::Str)], true),
            ),
        ]);
        let meta = crate::plan::fields::SourceMeta::POSTGRES
            .declaring(s.config.fields.to_vec())
            .unwrap();
        let records = poll(&mut s, 10);
        let row = |at: usize| -> serde_json::Value { serde_json::from_slice(&meta.record_json(&records[at])).unwrap() };
        assert_eq!(
            row(0),
            serde_json::json!({"id": 1, "owner": {"name": "ann", "age": 4, "home": {"city": "Oslo"}}})
        );
        assert_eq!(row(1), serde_json::json!({"id": 2}));
        let noted = r#""ann""#.to_string();
        assert_eq!(records[0].chunk.failed(), [(1, 1, noted.clone()), (1, 2, noted)]);
    }

    #[test]
    fn an_array_or_object_column_takes_its_declared_shape() {
        let driver = Scripted::default();
        driver.answer(
            &["id", "tags", "owner"],
            vec![
                vec![
                    Value::Int(1),
                    json(serde_json::json!(["a", "b"])),
                    json(serde_json::json!({"name": "ann", "age": 4})),
                ],
                vec![Value::Int(2), json(serde_json::json!("not a list")), Value::Null],
            ],
        );
        let mut s = source(&driver, by_id(), 100);
        let owner = DataType::Struct(
            vec![("age".into(), DataType::I64), ("name".into(), DataType::Str)],
            false,
        );
        s.config.fields = Arc::from(vec![
            ("id".to_string(), DataType::I64),
            ("tags".to_string(), DataType::Array(Box::new(DataType::Str))),
            ("owner".to_string(), owner),
        ]);
        let records = poll(&mut s, 10);
        let chunk = &records[0].chunk;
        assert_eq!(chunk.column(1).data_type(), DataType::Array(Box::new(DataType::Str)));
        // `owner` is declared as its leaves, each read from inside the `owner` column.
        assert_eq!(chunk.column(2).data_type(), DataType::I64);
        assert_eq!(chunk.column(3).data_type(), DataType::Str);
        assert_eq!(chunk.column(2).i64().unwrap().values[0], 4);
        assert!(chunk.column(1).is_valid(0) && chunk.column(3).is_valid(0));
        assert!(!chunk.column(2).is_valid(1) && !chunk.column(3).is_valid(1));
        assert!(chunk.column(1).is_valid(1), "a single value is a list of one");
        assert!(chunk.failed().is_empty());
    }

    #[test]
    fn an_array_is_built_from_its_typed_elements() {
        let driver = Scripted::default();
        driver.answer(
            &["id", "seen"],
            vec![
                vec![
                    Value::Int(1),
                    Value::Array(vec![Value::Time(5), Value::Null, Value::Time(7)]),
                ],
                vec![
                    Value::Int(2),
                    Value::Array(vec![Value::Time(9), Value::Str("never".into())]),
                ],
            ],
        );
        let mut s = source(&driver, by_id(), 100);
        let seen = DataType::Array(Box::new(DataType::DateTime));
        s.config.fields = Arc::from(vec![
            ("id".to_string(), DataType::I64),
            ("seen".to_string(), seen.clone()),
        ]);
        let records = poll(&mut s, 10);
        let column = records[0].chunk.column(1);
        assert_eq!(column.data_type(), seen);
        let list = column.list().unwrap();
        assert_eq!(list.offsets, [0, 3, 5]);
        assert_eq!(list.child.datetime().unwrap().values[..3], [5, 0, 7]);
        assert!(column.is_valid(0));
        assert!(
            !column.is_valid(1),
            "an element that is not a time refuses its row's array"
        );
        assert_eq!(records[0].chunk.failed().len(), 1);
    }

    #[test]
    fn a_failed_poll_is_retried_after_a_backoff() {
        let driver = Scripted::default();
        driver.fail("connection refused");
        let mut s = source(&driver, by_id(), 100);
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(s.connection_error().as_deref(), Some("connection refused"));
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(driver.asked.lock().len(), 1, "not asked again before the backoff");
    }

    /// A driver parses what the database sent, so a panic in it is the database's failure: reported, backed off
    /// and retried, with the same driver.
    #[test]
    fn a_driver_that_panics_is_a_failed_poll_and_not_a_dead_source() {
        let driver = Scripted::default();
        driver.panic_once();
        driver.answer(COLUMNS, vec![row(1, "a")]);
        let mut s = source(&driver, by_id(), 100);
        assert!(poll(&mut s, 10).is_empty());
        let error = s.connection_error().expect("the panic is the poll's failure");
        assert!(
            error.starts_with("the driver panicked running the statement"),
            "{error}"
        );
        assert_eq!(driver.asked.lock().len(), 1);
        s.pacer.retry_now();
        s.next_poll = Instant::now();
        assert_eq!(poll(&mut s, 10).len(), 1, "the retry runs on the same driver");
        assert_eq!(s.connection_error(), None);
    }

    fn by_id_from(start: Start) -> Mode {
        Mode::Incrementing(Position {
            columns: vec!["id".into()],
            settle: None,
            start,
        })
    }

    #[test]
    fn a_source_starting_now_begins_at_the_largest_position_and_keeps_it_at_once() {
        let driver = Scripted::default();
        driver.answer(&["id"], vec![vec![Value::Int(41)]]);
        let mut s = source(&driver, by_id_from(Start::Now), 100);
        assert!(poll(&mut s, 10).is_empty());
        let (found, values) = driver.last_asked();
        assert!(found.sql.starts_with("SELECT q.\"id\" FROM"), "{}", found.sql);
        assert!(values.is_empty());
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"__from":{"int":41}}"#)
        );
        driver.answer(COLUMNS, vec![row(41, "a"), row(42, "b")]);
        assert_eq!(ids(&poll(&mut s, 10)), [41, 42]);
        let (read, values) = driver.last_asked();
        assert!(read.sql.contains("q.\"id\" >= $1"), "{}", read.sql);
        assert_eq!(values, [Value::Int(41)]);
    }

    #[test]
    fn a_source_starting_now_on_an_empty_result_begins_at_the_beginning() {
        let driver = Scripted::default();
        driver.answer(&["id"], Vec::new());
        let mut s = source(&driver, by_id_from(Start::Now), 100);
        poll(&mut s, 10);
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"__from":"null"}"#)
        );
        poll(&mut s, 10);
        let (read, values) = driver.last_asked();
        assert!(read.sql.contains("\nWHERE q.\"id\" IS NOT NULL\nORDER"), "{}", read.sql);
        assert!(values.is_empty());
    }

    #[test]
    fn a_source_moved_before_its_first_row_begins_where_it_began() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id_from(Start::Now), 100);
        s.resume(Progress {
            cursor: Some(r#"{"__from":{"int":41}}"#.into()),
            ..Progress::default()
        })
        .unwrap();
        poll(&mut s, 10);
        assert_eq!(driver.asked.lock().len(), 1, "where it began is not found again");
        assert_eq!(driver.last_asked().1, [Value::Int(41)]);
    }

    #[test]
    fn a_source_starting_from_a_value_reads_at_or_past_it() {
        let driver = Scripted::default();
        let mut s = source(&driver, by_id_from(Start::From(Value::Int(7))), 100);
        poll(&mut s, 10);
        let (read, values) = driver.last_asked();
        assert!(read.sql.contains("q.\"id\" >= $1"), "{}", read.sql);
        assert_eq!(values, [Value::Int(7)]);
        assert!(s.take_progress().is_none(), "a start the source is given is not kept");
    }

    #[test]
    fn before_the_first_row_a_last_of_the_first_column_is_where_the_source_begins() {
        let driver = Scripted::default();
        let mut s = SqlSource::new(
            driver.clone(),
            SqlSourceConfig {
                query: Query::parse("SELECT id, name FROM t WHERE id > :last.id", Dialect::Postgres).unwrap(),
                ..source(&driver, by_id_from(Start::From(Value::Int(7))), 100).config
            },
            &MemoryBank::new(0),
            &crate::io::ledger::tests::folder("sql"),
        );
        poll(&mut s, 10);
        assert_eq!(
            driver.last_asked().1,
            [Value::Int(7), Value::Int(7)],
            "in the query, and as the start outside it"
        );
    }

    /// A source by an ID that waits `wait` for late commits, and polls an hour apart.
    fn noting(driver: &Scripted, wait: Duration, start: Start, batch: u32) -> SqlSource<Scripted> {
        let mode = Mode::Incrementing(Position {
            columns: vec!["id".into()],
            settle: Some(Settle::Noted(wait)),
            start,
        });
        let mut s = source(driver, mode, batch);
        s.config.poll_interval = Duration::from_secs(3600);
        s
    }

    #[test]
    fn a_poll_by_an_id_notes_the_largest_waits_and_reads_up_to_it() {
        let wait = Duration::from_secs(30);
        let driver = Scripted::default();
        driver.answer(&["id"], vec![vec![Value::Int(3)]]);
        let mut s = noting(&driver, wait, Start::Beginning, 3);
        let noted = Instant::now();
        assert!(poll(&mut s, 10).is_empty());
        assert!(s.next_poll >= noted + wait, "it waits from when it noted");
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(driver.asked.lock().len(), 1, "nothing is read while it waits");

        s.next_poll = Instant::now();
        driver.answer(COLUMNS, vec![row(1, "a"), row(2, "late"), row(3, "c")]);
        driver.answer(COLUMNS, vec![row(3, "c")]);
        assert_eq!(ids(&poll(&mut s, 10)), [1, 2]);
        assert_eq!(
            ids(&poll(&mut s, 10)),
            [3],
            "a full batch is followed by the next, up to the same value"
        );
        let (read, values) = driver.last_asked();
        assert!(read.sql.contains("q.\"id\" > $1\n  AND q.\"id\" <= $2"), "{}", read.sql);
        assert_eq!(values, [Value::Int(2), Value::Int(3)]);
        let due = s.next_poll - noted;
        assert!(
            due >= s.config.poll_interval && due < s.config.poll_interval + wait,
            "the next poll is an interval after this one noted: {due:?}"
        );

        s.next_poll = Instant::now();
        assert!(poll(&mut s, 10).is_empty());
        let (found, values) = driver.last_asked();
        assert!(found.sql.ends_with("ORDER BY q.\"id\" DESC\nLIMIT 1"), "{}", found.sql);
        assert_eq!(values, [Value::Int(3)], "past the last row sent");
        assert!(
            s.next_poll > Instant::now() + wait,
            "with nothing new there is nothing to wait for"
        );
        assert_eq!(driver.asked.lock().len(), 4);
    }

    #[test]
    fn a_source_starting_now_by_an_id_finds_where_it_begins_and_what_it_reads_up_to_at_once() {
        let driver = Scripted::default();
        driver.answer(&["id"], vec![vec![Value::Int(41)]]);
        let mut s = noting(&driver, Duration::ZERO, Start::Now, 100);
        assert!(poll(&mut s, 10).is_empty());
        assert_eq!(
            s.take_progress().unwrap().cursor.as_deref(),
            Some(r#"{"__from":{"int":41}}"#)
        );
        poll(&mut s, 10);
        let (read, values) = driver.last_asked();
        assert!(
            read.sql.contains("q.\"id\" >= $1\n  AND q.\"id\" <= $2"),
            "{}",
            read.sql
        );
        assert_eq!(values, [Value::Int(41), Value::Int(41)]);
    }

    #[test]
    fn a_read_that_fails_is_retried_up_to_the_value_already_noted() {
        let driver = Scripted::default();
        driver.answer(&["id"], vec![vec![Value::Int(3)]]);
        driver.fail("connection reset");
        let mut s = noting(&driver, Duration::ZERO, Start::Beginning, 100);
        poll(&mut s, 10);
        poll(&mut s, 10);
        assert!(s.connection_error().is_some());
        s.pacer.retry_now();
        driver.answer(COLUMNS, vec![row(3, "c")]);
        assert_eq!(ids(&poll(&mut s, 10)), [3]);
        assert_eq!(driver.last_asked().1, [Value::Int(3)]);
    }

    #[test]
    fn run_reads_an_id_without_waiting() {
        let mode = |settle| {
            Mode::UpdatedAt(Position {
                columns: vec!["at".into()],
                settle: Some(settle),
                start: Start::Now,
            })
        };
        let settle = |mode: Mode| match mode.for_run() {
            Mode::Incrementing(p) => (p.columns.len(), p.settle, p.start),
            other => panic!("Run reads by a position, not {other:?}"),
        };
        let clock = Settle::Clock(30);
        assert_eq!(settle(mode(clock)), (1, Some(clock), Start::Beginning));
        let noted = Settle::Noted(Duration::from_secs(30));
        assert_eq!(settle(mode(noted)), (1, None, Start::Beginning));
        assert_eq!(settle(Mode::EveryPoll), (0, None, Start::Beginning));
    }
}
