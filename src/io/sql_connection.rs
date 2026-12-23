//! How every SQL driver holds its database connection. A driver implements [`Connection`]; a [`Shell`] holds one,
//! with the runtime it runs on, opens it on first use, and opens it again after it breaks.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// The innermost cause beneath `e`: what a driver's own wrappers hide when the server sent no message, such as which
/// certificate check failed under "error performing TLS handshake".
pub(crate) fn cause(e: &(dyn std::error::Error + 'static)) -> String {
    let mut cause = e;
    while let Some(inner) = cause.source() {
        cause = inner;
    }
    cause.to_string()
}

/// Whether a database connection is encrypted. `Require` also verifies the server's certificate and name: rustls has
/// no mode that encrypts without verifying.
#[derive(Clone, Debug)]
pub enum Encrypted {
    Disable,
    Require,
}

/// The longest a driver waits for the server to accept its connection.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// The longest a [`Shell`] waits on one open, and on one call's work. A poll's statement is bounded by its batch, so
/// work past this is a database that has stopped answering, or a whole result its source has no room for. The
/// connection is dropped rather than waited on.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(300);
/// How much sooner than [`CALL_TIMEOUT`] the server stops a statement.
pub(crate) const STATEMENT_MARGIN: Duration = Duration::from_secs(10);

/// One call's work on a driver's connection.
type Work<'c, T> = Pin<Box<dyn Future<Output = Result<T, Failure>> + 'c>>;

/// Why a call's work failed, and whether the connection went with it.
#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) text: String,
    /// The connection is gone, or in a state not worth finding out: the next call opens another.
    pub(crate) broken: bool,
    /// It may have been gone before this call reached the server, so the call can be made again on a new one.
    pub(crate) found_closed: bool,
}

impl From<String> for Failure {
    fn from(text: String) -> Failure {
        Failure {
            text,
            broken: false,
            found_closed: false,
        }
    }
}

/// One database's connection, as a [`Shell`] opens and watches it.
pub(crate) trait Connection: Sized {
    /// The database as a message names it: "PostgreSQL".
    const NAME: &'static str;
    /// What `open` takes, with every secret resolved, kept to open again after a break.
    type Opening: Clone;

    fn open(opening: Self::Opening) -> impl Future<Output = Result<Self, Failure>>;

    /// Known closed while idle, so the next call opens another without trying it. False where the client cannot
    /// tell.
    fn closed(&self) -> bool {
        false
    }
}

/// A driver's connection, opened on first use and opened again on the call after it breaks.
pub(crate) struct Shell<C: Connection> {
    opening: C::Opening,
    opened: Option<Opened<C>>,
}

/// A connection and the runtime it runs on: the client libraries are async, and a call waits on the runtime. A client
/// may run its socket as a task there, so the socket closes only once the runtime is dropped too.
struct Opened<C> {
    connection: C,
    runtime: tokio::runtime::Runtime,
}

impl<C: Connection> Opened<C> {
    fn open(opening: C::Opening) -> Result<Opened<C>, Failure> {
        // Current-thread is enough: every call is a `block_on`, and the connection is driven while one runs.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("{}: cannot start a runtime: {e}", C::NAME))?;
        // The timer is made inside `block_on`, where the runtime's clock is.
        let connection = runtime
            .block_on(async { tokio::time::timeout(CALL_TIMEOUT, C::open(opening)).await })
            .map_err(|_| unanswered::<C>())??;
        Ok(Opened { connection, runtime })
    }
}

impl<C: Connection> Shell<C> {
    /// Connects lazily, on the first call.
    pub(crate) fn new(opening: C::Opening) -> Shell<C> {
        Shell { opening, opened: None }
    }

    /// Runs `work` on the connection, opening it first when there is none or it broke. A connection that closed
    /// while idle is only found closed when used, so `work` that finds it so runs once more on a new one. A closed
    /// connection may also have taken `work` before it closed, so a write run again may be written twice: a destination
    /// that writes through a shell delivers at least once.
    pub(crate) fn call<T>(&mut self, work: impl for<'c> Fn(&'c mut C) -> Work<'c, T>) -> Result<T, String> {
        let reused = self.opened.as_ref().is_some_and(|o| !o.connection.closed());
        match self.attempt(&work) {
            Err(failure) if reused && failure.found_closed => self.attempt(&work),
            result => result,
        }
        .map_err(|failure| failure.text)
    }

    fn attempt<T>(&mut self, work: &impl for<'c> Fn(&'c mut C) -> Work<'c, T>) -> Result<T, Failure> {
        let mut opened = match self.opened.take().filter(|o| !o.connection.closed()) {
            Some(opened) => opened,
            None => Opened::open(self.opening.clone())?,
        };
        let connection = &mut opened.connection;
        let result = (opened.runtime)
            .block_on(async { tokio::time::timeout(CALL_TIMEOUT, work(connection)).await })
            // The call stopped mid-way, perhaps inside a transaction; the connection's state is unknown.
            .map_err(|_| unanswered::<C>())?;
        if !result.as_ref().is_err_and(|failure| failure.broken) {
            self.opened = Some(opened);
        }
        result
    }
}

fn unanswered<C: Connection>() -> String {
    format!("{} did not answer within {CALL_TIMEOUT:?}", C::NAME)
}
