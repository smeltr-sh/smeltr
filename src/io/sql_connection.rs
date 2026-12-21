//! How every SQL driver holds its database connection. A driver implements [`Connection`]; a [`Shell`] holds one,
//! with the runtime the Shell drives it on, opens it on first use, and opens it again after it breaks.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use super::IoError;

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
/// work past this is a database that has stopped answering, and the connection is dropped rather than waited on.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(300);
/// How much sooner than [`CALL_TIMEOUT`] the server stops a statement.
pub(crate) const STATEMENT_MARGIN: Duration = Duration::from_secs(10);

/// One call's work on a driver's connection.
type Work<'c, T> = Pin<Box<dyn Future<Output = Result<T, Failure>> + 'c>>;

/// Why a call's work failed, and whether the connection went with it.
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

/// A driver's connection and the runtime it runs on. The client libraries are async, so the shell owns a small
/// runtime and waits on it. The connection is opened on first use and opened again on the call after it breaks.
pub(crate) struct Shell<C: Connection> {
    opening: C::Opening,
    runtime: tokio::runtime::Runtime,
    connection: Option<C>,
}

impl<C: Connection> Shell<C> {
    /// Connects lazily, on the first call.
    pub(crate) fn new(opening: C::Opening) -> Result<Shell<C>, IoError> {
        // Current-thread is enough: every call is a `block_on`, and the connection is driven while one runs.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| IoError::transient(format!("{}: cannot start a runtime: {e}", C::NAME)))?;
        Ok(Shell {
            opening,
            runtime,
            connection: None,
        })
    }

    /// Runs `work` on the connection, opening it first when there is none or it broke. A connection that closed
    /// while idle is only found closed when used, so `work` that finds it so runs once more on a new one. A closed
    /// connection may also have taken `work` before it closed, so a write run again may be written twice: a destination
    /// that writes through a shell delivers at least once.
    pub(crate) fn call<T>(&mut self, work: impl for<'c> Fn(&'c mut C) -> Work<'c, T>) -> Result<T, String> {
        let reused = self.connection.as_ref().is_some_and(|c| !c.closed());
        match self.attempt(&work) {
            Err(failure) if reused && failure.found_closed => self.attempt(&work),
            result => result,
        }
        .map_err(|failure| failure.text)
    }

    fn attempt<T>(&mut self, work: &impl for<'c> Fn(&'c mut C) -> Work<'c, T>) -> Result<T, Failure> {
        if self.connection.as_ref().is_none_or(C::closed) {
            self.connection = None;
            let opening = self.opening.clone();
            let connection = self
                .runtime
                .block_on(async { tokio::time::timeout(CALL_TIMEOUT, C::open(opening)).await })
                .map_err(|_| unanswered::<C>())??;
            self.connection = Some(connection);
        }
        let connection = self.connection.as_mut().expect("connected above");
        // The timer is made inside `block_on`, where the runtime's clock is.
        match self
            .runtime
            .block_on(async { tokio::time::timeout(CALL_TIMEOUT, work(connection)).await })
        {
            Ok(Err(failure)) if failure.broken => {
                self.connection = None;
                Err(failure)
            }
            Ok(result) => result,
            Err(_) => {
                // The call stopped mid-way, perhaps inside a transaction; the connection's state is unknown.
                self.connection = None;
                Err(unanswered::<C>().into())
            }
        }
    }
}

fn unanswered<C: Connection>() -> String {
    format!("{} did not answer within {CALL_TIMEOUT:?}", C::NAME)
}
