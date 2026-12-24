//! How every SQL driver holds its database connection. A driver implements [`Connection`]; a [`Shell`] holds one,
//! with the runtime it runs on, opens it on first use, and opens it again after it breaks.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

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

/// The longest a driver waits for the server to accept its connection, and a [`Shell`] for it to take a cancel.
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

    /// Asks the server to stop the statement this connection runs, over another connection opened from `opening`: a
    /// server need not notice that a connection closed until the statement ends. Best effort, so a failure is not
    /// reported.
    fn cancel(&self, opening: Self::Opening) -> impl Future<Output = ()>;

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
        self.call_until(&CancellationToken::new(), work)
    }

    /// Runs `work` as [`Shell::call`] does, until `unwanted` says nothing waits for its result.
    pub(crate) fn call_until<T>(
        &mut self,
        unwanted: &CancellationToken,
        work: impl for<'c> Fn(&'c mut C) -> Work<'c, T>,
    ) -> Result<T, String> {
        let reused = self.opened.as_ref().is_some_and(|o| !o.connection.closed());
        match self.attempt(unwanted, &work) {
            Err(failure) if reused && failure.found_closed => self.attempt(unwanted, &work),
            result => result,
        }
        .map_err(|failure| failure.text)
    }

    fn attempt<T>(
        &mut self,
        unwanted: &CancellationToken,
        work: &impl for<'c> Fn(&'c mut C) -> Work<'c, T>,
    ) -> Result<T, Failure> {
        let mut opened = match self.opened.take().filter(|o| !o.connection.closed()) {
            Some(opened) => opened,
            None => Opened::open(self.opening.clone())?,
        };
        let connection = &mut opened.connection;
        // An `Err` here is a call that stopped mid-way, perhaps inside a transaction; the connection's state is
        // unknown.
        let result = opened.runtime.block_on(async {
            let ended = tokio::select! {
                ended = tokio::time::timeout(CALL_TIMEOUT, work(connection)) => ended.map_err(|_| unanswered::<C>()),
                () = unwanted.cancelled() => Err(format!("{}: cancelled, no longer waiting for the result", C::NAME)),
            };
            if ended.is_err() {
                let _ = tokio::time::timeout(CONNECT_TIMEOUT, connection.cancel(self.opening.clone())).await;
            }
            ended
        })?;
        if !result.as_ref().is_err_and(|failure| failure.broken) {
            self.opened = Some(opened);
        }
        result
    }
}

fn unanswered<C: Connection>() -> String {
    format!("{} did not answer within {CALL_TIMEOUT:?}", C::NAME)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// How many connections were opened, and how many statements cancelled.
    #[derive(Default)]
    struct Counts {
        opened: AtomicUsize,
        cancelled: AtomicUsize,
    }

    struct Counted;

    impl Connection for Counted {
        const NAME: &'static str = "Counted";
        type Opening = Arc<Counts>;

        async fn open(counts: Arc<Counts>) -> Result<Counted, Failure> {
            counts.opened.fetch_add(1, Ordering::SeqCst);
            Ok(Counted)
        }

        async fn cancel(&self, counts: Arc<Counts>) {
            counts.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_call_nothing_waits_for_is_cancelled_and_its_connection_dropped() {
        let counts = Arc::new(Counts::default());
        let mut shell = Shell::<Counted>::new(counts.clone());
        assert_eq!(shell.call(|_| Box::pin(async { Ok(1) })), Ok(1));
        assert_eq!(counts.cancelled.load(Ordering::SeqCst), 0, "it answered");

        let unwanted = CancellationToken::new();
        unwanted.cancel();
        let ended = shell.call_until::<()>(&unwanted, |_| Box::pin(std::future::pending()));
        assert_eq!(
            ended,
            Err("Counted: cancelled, no longer waiting for the result".to_string())
        );
        assert_eq!(counts.cancelled.load(Ordering::SeqCst), 1);

        assert_eq!(shell.call(|_| Box::pin(async { Ok(2) })), Ok(2));
        assert_eq!(
            counts.opened.load(Ordering::SeqCst),
            2,
            "the stopped call's connection is not used again"
        );
    }
}
