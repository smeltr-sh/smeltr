//! A receiver: a source the sender connects to. Every worker of the group listens on the receiver's address, and the
//! sender, or a balancer in front of the group, picks the worker for each connection, so the transport assigns the
//! work (`Source`'s own rule).
//!
//! A sender drops what it sent once it hears success. A request is answered once it is in the inbox, so the sender
//! never waits on a destination. A stop hands the inbox over before it ends and saves what is not delivered
//! ([`saved`]), and a crash loses it. A receiver set to
//! answer after delivery answers only once every destination has its records. Until then the sender holds the only
//! other copy, and it sends again when no answer comes: a worker that stops with a request held costs a duplicate,
//! never a loss.
//!
//! ```text
//!   sender ── POST ──► server ── records ──► inbox ──► poll_batch ──► pipelines, destinations
//!     ▲                                                                        │
//!     └──────────── 200 ◄── commit: every batch holding the request's records is done
//! ```
//!
//! The server runs on the process's receiver runtime and only fills the inbox and waits; the reader drains it on its own thread.
//! A full inbox, or a blocked source, answers a new request busy at once. The inbox and the bodies being read take
//! from one memory account. That account bounds the receiver's memory, however many senders there are.
//! A sender's token is checked before any of its body is read.
//!
//! A receiver whose protocol streams records over a connection it holds open (`streams::serve_streams`) has no busy
//! answer: it waits for room before it reads on, and the sender's TCP window fills instead.
//!
//! A runtime is replaced on every deploy, so its supervisor binds each receiver's address and hands the socket to
//! every runtime it starts ([`Sockets`]): across a deploy, a connection waits in the kernel's queue rather than being
//! refused.

use crate::sync::{Condvar, Mutex, MutexGuard};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tracing::Instrument;

use aws_lc_rs::constant_time::verify_slices_are_equal;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, oneshot};

use super::batch_wait::BatchWait;
use super::connections::{self, Connections, Marked};
use super::elastic_receiver;
use super::framing::{Framed, Framing, frame_whole};
use super::hec;
use super::line_breaker::LineBreaker;
use super::otlp;
use super::pending::Pending;
use super::prometheus;
use super::raw::{RawRead, RawTap, Tapping};
use super::s2s_receiver;
use super::socket_receiver;
use super::{BatchId, ChunkRows, IoError, Meta, RecordChunk, Source, SourceRecord};
use crate::io::secrets::HeldSecrets;
use crate::io::senders::{Fingerprint, Hash};
use crate::io::settings::{ConnectionLimits, Listen, Receiver, ReceiverConfig, Tls, Transport};
use crate::memory_bank::{GrowingGrant, MemoryAccount, MemoryBank, MemoryGrant, SpareGrant, TooLarge};
use crate::plan::fields::Signal;

mod saved;
mod serve_elastic;
mod serve_hec;
mod serve_otlp;
mod serve_prometheus;
mod sockets;
mod streams;

pub(super) use saved::Saved;
pub(crate) use saved::delete_others;
use serve_elastic::*;
use serve_hec::*;
use serve_otlp::*;
use serve_prometheus::*;
pub use sockets::*;
pub use streams::*;

/// Where a receiver answers whether it takes requests: 200 while it does, 503 while it is busy, blocked or stopping.
/// What a balancer's health check or a Kubernetes readiness probe asks.
pub(crate) const HEALTH_PATH: &str = "/health";

/// The most a receiver keeps for one request of its own: its reserve's bound. A request may be larger, up to the
/// receiver's `max_request_bytes`, and borrows the rest from the sources' shared memory.
pub const INBOX_BYTES: usize = 64 * 1024 * 1024;

/// How long a sender has to send a request's whole body. One that sends slower holds read budget other senders need.
const BODY_READ_SECS: u64 = 30;

/// How long a busy answer tells a sender to wait before sending again.
const RETRY_AFTER_SECS: &str = "1";

/// What a receiver started from `config` keeps for its turn: one request, up to [`INBOX_BYTES`], decoded where its
/// protocol decodes it, or for a receiver that streams, what framing one request holds and the room a connection takes
/// before it reads on; and the inflater's state, which a gzip request holds while it is read.
pub(crate) fn reserve(config: &ReceiverConfig) -> usize {
    holds(config, config.max_request_bytes.min(INBOX_BYTES)) + acks_held(config)
}

/// Returns the bytes a receiver started from `config` keeps for its `ackId`s: none unless it acknowledges with them.
fn acks_held(config: &ReceiverConfig) -> usize {
    match &config.receiver {
        Receiver::Hec(hec) if !hec.acknowledging.is_empty() => hec::ACKS_HELD,
        _ => 0,
    }
}

/// What one request of `request` bytes holds in a receiver started from `config`.
fn holds(config: &ReceiverConfig, request: usize) -> usize {
    let held = match config.receiver {
        // A HEC receiver also takes a forwarder's `httpout` requests, which it inflates and decodes whole.
        Receiver::Otlp(_) | Receiver::Prometheus | Receiver::Elastic | Receiver::Hec(_) => request.max(INBOX_BYTES),
        // While a stream frames, it holds its unframed rest twice, as the rest and as its copy in the framer's buffer,
        // and the read it frames.
        Receiver::S2s(_) | Receiver::Socket(_) => request.saturating_mul(2).saturating_add(READ_STEP),
        // Its records' column, whose allocation is the next power of two of their bytes.
        Receiver::Http(_) => request.checked_next_power_of_two().unwrap_or(usize::MAX),
    };
    held.saturating_add(crate::io::gzip::INFLATE_STATE_BYTES)
}

/// Opens a receiver: takes its socket, from this process's supervisor when it handed one over, and serves it. It holds
/// one request of its own and borrows above that from `bank`, which the deployment's sources share. It takes back what
/// `saved` has.
pub(crate) fn open(
    config: &ReceiverConfig,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    bank: &Arc<MemoryBank>,
    saved: Saved,
) -> Result<Box<dyn Source>, IoError> {
    let shared = Shared::opened(config, bank, saved);
    // Before it serves, so that new requests queue behind the saved ones and see that the saved ones already use their
    // memory.
    shared.take_back();
    // The next try to open it reads the file again.
    serve(config, tls, secrets, shared.clone()).inspect_err(|_| shared.save())
}

/// Serves `config`'s address, filling the inbox of `shared`.
fn serve(
    config: &ReceiverConfig,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    shared: Arc<Shared>,
) -> Result<Box<dyn Source>, IoError> {
    let acknowledging = |name: &String| match &config.receiver {
        Receiver::Hec(hec) => hec.acknowledging.contains(name),
        Receiver::Http(_)
        | Receiver::Otlp(_)
        | Receiver::Prometheus
        | Receiver::S2s(_)
        | Receiver::Socket(_)
        | Receiver::Elastic => false,
    };
    let tokens = config
        .tokens
        .iter()
        .map(|(name, reference)| {
            Ok(Admits {
                token: super::held(secrets, reference, "the receiver", &format!("token {name:?}"))?.into_bytes(),
                acknowledges: acknowledging(name),
            })
        })
        .collect::<Result<Vec<_>, IoError>>()?;
    let server = |speaks, tokens| {
        Arc::new(Server {
            shared: shared.clone(),
            speaks,
            tokens,
            max_request_bytes: config.max_request_bytes,
            answer_after_delivery: config.answer_after_delivery,
        })
    };
    use axum::routing::{get, post};
    let (speaks, router) = match &config.receiver {
        Receiver::Otlp(signal) => {
            let joined = OtlpPort::join(config, *signal, server(Speaks::Otlp, tokens), tls, secrets)?;
            return Ok(Box::new(ReceiverSource {
                shared,
                serving: None,
                _port: Some(joined),
            }));
        }
        Receiver::Socket(datagrams) if datagrams.transport == Transport::Udp => {
            let runtime = receiver_runtime()?;
            let socket = std::net::UdpSocket::from(bound(config.listens())?);
            // `from_std` registers the socket with the runtime it is called in.
            let socket = {
                let _entered = runtime.enter();
                tokio::net::UdpSocket::from_std(socket)
            }
            .map_err(|e| IoError::transient(format!("receiver could not serve {}: {e}", named(config.listens()))))?;
            let handler = socket_receiver::Handler::new(datagrams, config.max_request_bytes);
            let cut = move |datagram: &[u8], peer| handler.datagram(datagram, peer);
            let allow_from = datagrams.allow_from.clone();
            let task = runtime.spawn(serve_datagrams(
                socket,
                allow_from,
                shared.clone(),
                config.max_request_bytes,
                cut,
            ));
            return Ok(Box::new(ReceiverSource {
                shared,
                serving: Some(Serving::Task(task)),
                _port: None,
            }));
        }
        Receiver::S2s(s2s) => {
            let handler = Arc::new(s2s_receiver::Handler::new(s2s, tokens, config.max_request_bytes));
            let handle = move |connection| handler.clone().serve(connection);
            return open_streams(config, tls, secrets, shared, Vec::new(), handle);
        }
        Receiver::Socket(socket) => {
            let handler = Arc::new(socket_receiver::Handler::new(socket, config.max_request_bytes));
            let handle = move |connection| handler.clone().serve(connection);
            return open_streams(config, tls, secrets, shared, socket.allow_from.clone(), handle);
        }
        Receiver::Http(http) => {
            // A client percent-encodes what it must of a path, so a path that is not plain ASCII is asked encoded
            // and matched decoded.
            let path = http.path.clone();
            let encoded = move |method: axum::http::Method, uri: axum::http::Uri, s, c, h, b| {
                let decoded = crate::ops::webops::percent_decode(uri.path().as_bytes(), false, true);
                // An encoded `/` is not a separator (RFC 3986), so `/a%2Fb` is not `/a/b`.
                let slash = uri.path().to_ascii_lowercase().contains("%2f");
                let ours = !slash && decoded.as_deref() == Some(path.as_bytes());
                async move {
                    match (ours, method == axum::http::Method::POST) {
                        (true, true) => receive(s, c, h, b).await,
                        (true, false) => ([(header::ALLOW, "POST")], StatusCode::METHOD_NOT_ALLOWED).into_response(),
                        (false, _) => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            };
            let router = axum::Router::new()
                // Braces in the configured path are doubled, so the router matches them literally and reads no
                // parameter.
                .route(&http.path.replace('{', "{{").replace('}', "}}"), post(receive))
                .route(HEALTH_PATH, get(health))
                .fallback(encoded);
            (Speaks::Http(http.framing.clone()), router)
        }
        // Each path as Splunk serves it, with and without its version.
        Receiver::Hec(hec) => (
            Speaks::Hec(hec.sourcetypes.clone()),
            axum::Router::new()
                .route("/services/collector", post(hec_event))
                .route("/services/collector/event", post(hec_event))
                .route("/services/collector/event/1.0", post(hec_event))
                .route("/services/collector/raw", post(hec_raw))
                .route("/services/collector/raw/1.0", post(hec_raw))
                .route("/services/collector/s2s", post(hec_s2s))
                .route("/services/collector/ack", post(hec_ack))
                .route("/services/collector/ack/1.0", post(hec_ack))
                .route(hec::HEALTH_PATH, get(health))
                .route("/services/collector/health/1.0", get(health)),
        ),
        Receiver::Prometheus => (
            Speaks::Prometheus,
            axum::Router::new()
                .route(prometheus::WRITE_PATH, post(prometheus_write))
                .route(HEALTH_PATH, get(health)),
        ),
        // A client asks `/` which version it sends to, and a Beat asks `/_license` what it may send under, before
        // either sends; any other path, a template or a lifecycle policy, is one a receiver has none of.
        Receiver::Elastic => (
            Speaks::Elastic,
            axum::Router::new()
                .route("/", get(|s, c, h| elastic_about(s, c, h, elastic_receiver::cluster)))
                .route(
                    "/_license",
                    get(|s, c, h| elastic_about(s, c, h, elastic_receiver::license)),
                )
                // Elasticsearch takes a path with a slash after it, as Fluent Bit sends one naming a pipeline.
                .route("/_bulk", post(elastic_bulk).put(elastic_bulk))
                .route("/_bulk/", post(elastic_bulk).put(elastic_bulk))
                .route("/{index}/_bulk", post(elastic_bulk_into).put(elastic_bulk_into))
                .route("/{index}/_bulk/", post(elastic_bulk_into).put(elastic_bulk_into))
                .route(HEALTH_PATH, get(health))
                .fallback(elastic_unknown),
        ),
    };
    let router = router.with_state(server(speaks, tokens));
    let listener = TcpListener::from(bound(config.listens())?);
    let server = serve_router(
        listener,
        http_tls(tls, secrets)?,
        router,
        config.listen,
        "receiver",
        Some(shared.clone()),
        config.connections,
    )?;
    Ok(Box::new(ReceiverSource {
        shared,
        serving: Some(Serving::Server(server)),
        _port: None,
    }))
}

/// `listen`'s socket, or why a receiver cannot listen on it.
fn bound(listen: Listen) -> Result<socket2::Socket, IoError> {
    socket(listen).map_err(|e| {
        IoError::transient(format!(
            "receiver could not listen on {}: {e}. Another process may hold the port, or a port below 1024 \
             may need permission this host has not given",
            named(listen)
        ))
    })
}

/// The TLS an HTTP receiver serves, offering HTTP/2, which gRPC needs, and HTTP/1.1.
fn http_tls(tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<Option<Arc<rustls::ServerConfig>>, IoError> {
    let Some(tls) = tls else {
        return Ok(None);
    };
    let mut tls = server_tls(tls, secrets)?;
    tls.alpn_protocols = http_alpn();
    Ok(Some(Arc::new(tls)))
}

/// What a server of HTTP offers in its TLS handshake: HTTP/2, which gRPC needs, and HTTP/1.1.
pub(crate) fn http_alpn() -> Vec<Vec<u8>> {
    vec![b"h2".to_vec(), b"http/1.1".to_vec()]
}

/// Serves `router` on `listener` on the receiver runtime, under TLS when there is some, until the returned handle shuts
/// it down.
/// `serving` names what serves it, for an operator reading the failure. Its connections are held to `limits`, as a
/// receiver that streams holds its own ([`connections`]).
///
/// `tap`, where given, is offered every read of every connection, after TLS, and every connection closed unread.
pub(crate) fn serve_router(
    listener: TcpListener,
    tls: Option<Arc<rustls::ServerConfig>>,
    router: axum::Router,
    address: SocketAddr,
    serving: &str,
    tap: Option<Arc<dyn RawTap>>,
    limits: ConnectionLimits,
) -> Result<axum_server::Handle<SocketAddr>, IoError> {
    let runtime = receiver_runtime()?;
    // `from_tcp` registers the socket with the runtime it is called in.
    let _entered = runtime.enter();
    let open = Connections::new(limits);
    let said = Arc::new(Mutex::new(Said::of(&open)));
    close_idle_http(&open, &said);
    let service = router.into_make_service_with_connect_info::<SocketAddr>();
    let handle = axum_server::Handle::new();
    // A server that stops on its own leaves a receiver that reads nothing: said where it happens, since nothing
    // else watches the task.
    let stopped = move |served: std::io::Result<()>| {
        if let Err(e) = served {
            tracing::error!(name: "receiver_stopped", target: "sources", listen = %address, error = %e, "a receiver stopped serving its address, so nothing it would take arrives until the deployment restarts");
        }
    };
    let served = match tls {
        Some(tls) => axum_server::from_tcp(listener).map(|server| {
            let acceptor = Tapping {
                inner: Admitting {
                    inner: Handshaking(tokio_rustls::TlsAcceptor::from(tls)),
                    open,
                    said,
                },
                tap,
                tls: true,
            };
            let server = bound_wait(server.acceptor(acceptor).handle(handle.clone()), HEADER_READ);
            runtime.spawn(async move { stopped(server.serve(service).await) }.in_current_span())
        }),
        None => axum_server::from_tcp(listener).map(|server| {
            let acceptor = Tapping {
                inner: Admitting {
                    inner: axum_server::accept::DefaultAcceptor,
                    open,
                    said,
                },
                tap,
                tls: false,
            };
            let server = bound_wait(server.acceptor(acceptor).handle(handle.clone()), HEADER_READ);
            runtime.spawn(async move { stopped(server.serve(service).await) }.in_current_span())
        }),
    };
    served
        .map(|_| handle)
        .map_err(|e| IoError::transient(format!("{serving} could not serve {address}: {e}")))
}

/// How long a client has to send its first request's headers after connecting. Over HTTP/1 it also has this long
/// between requests, which bounds an idle keep-alive.
pub const HEADER_READ: Duration = Duration::from_secs(30);

/// Gives `server`, which closes a connection that sends no first request within `headers`. It also closes an HTTP/1
/// connection whose client takes longer than that to send a later request's headers. The first bound is its own because
/// the header timeout covers HTTP/1 only, so it would not close an HTTP/2 connection that sends no request. HTTP/2 is not
/// pinged, because a ping's answer counts as a read, so a connection that answers pings would never be idle. Eviction
/// and the idle timeout close idle ones.
pub(crate) fn bound_wait<A>(
    mut server: axum_server::Server<SocketAddr, A>,
    headers: Duration,
) -> axum_server::Server<SocketAddr, A> {
    server.http_builder().http1().header_read_timeout(headers);
    server.first_request_timeout(headers)
}

/// Closes the connections of `open` that have idled for its idle timeout, if it has one, until the server holding
/// `open` and every connection it admitted are gone.
fn close_idle_http(open: &Arc<Mutex<Connections>>, said: &Arc<Mutex<Said>>) {
    let Some(every) = open.lock().idle_check() else {
        return;
    };
    let (open, said) = (Arc::downgrade(open), said.clone());
    tokio::spawn(async move {
        let mut check = tokio::time::interval(every);
        loop {
            check.tick().await;
            let Some(open) = open.upgrade() else {
                return;
            };
            said.lock().close_idle(&open);
        }
    });
}

/// Why a receiver refused a connection before its handshake. It is the error an HTTP connection fails with, and what a
/// capture shows when one is watching. Its message is built only when it is read.
#[derive(Clone, Copy, Debug)]
pub(super) struct Refusal {
    why: connections::Refused,
    limits: ConnectionLimits,
    budget: usize,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Refusal { why, limits, budget } = *self;
        match why {
            connections::Refused::Full => write!(
                f,
                "refused: the receiver holds its `max connections`, {}, and none has been idle a minute to close for it",
                limits.max.unwrap_or(budget)
            ),
            connections::Refused::FullFromSender => write!(
                f,
                "refused: the receiver holds its `max connections per sender`, {}, from this sender, and none has \
                 been idle a minute to close for it",
                limits.per_sender.unwrap_or_default()
            ),
            connections::Refused::WorkerFull => write!(
                f,
                "refused: the worker's receivers hold the {budget} connections its open-file limit leaves room for, \
                 and none has been idle a minute to close for it"
            ),
        }
    }
}

impl std::error::Error for Refusal {}

/// An HTTP server's acceptor, `inner`, that holds its connections to `limits` as `serve_streams` does: it admits each
/// before its handshake, closing the one the limits say to make room, and closes it unread when there is none.
#[derive(Clone)]
struct Admitting<A> {
    inner: A,
    open: Arc<Mutex<Connections>>,
    said: Arc<Mutex<Said>>,
}

impl<A, S> axum_server::accept::Accept<tokio::net::TcpStream, S> for Admitting<A>
where
    A: axum_server::accept::Accept<Marked<tokio::net::TcpStream>, S>,
{
    type Stream = A::Stream;
    type Service = connections::Counting<A::Service>;
    type Future = futures_util::future::Either<
        std::future::Ready<std::io::Result<(A::Stream, Self::Service)>>,
        Counts<A::Future>,
    >;

    fn accept(&self, stream: tokio::net::TcpStream, service: S) -> Self::Future {
        let peer = match stream.peer_addr() {
            Ok(peer) => peer.ip().to_canonical(),
            Err(e) => return futures_util::future::Either::Left(std::future::ready(Err(e))),
        };
        let admitted = self.said.lock().admit(&self.open, peer);
        let place = match admitted {
            Ok(place) => place,
            Err(refusal) => {
                let refused = std::io::Error::other(refusal);
                return futures_util::future::Either::Left(std::future::ready(Err(refused)));
            }
        };
        futures_util::future::Either::Right(Counts {
            accepting: Box::pin(self.inner.accept(Marked::new(stream, &place, &self.open), service)),
            in_flight: place.in_flight,
        })
    }
}

/// An accepted connection whose service counts its requests in flight.
struct Counts<F> {
    accepting: std::pin::Pin<Box<F>>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
}

impl<F, T, S> Future for Counts<F>
where
    F: Future<Output = std::io::Result<(T, S)>>,
{
    type Output = std::io::Result<(T, connections::Counting<S>)>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.accepting.as_mut().poll(cx).map_ok(|(stream, inner)| {
            let in_flight = self.in_flight.clone();
            (stream, connections::Counting { inner, in_flight })
        })
    }
}

/// The runtime every receiver of this process serves on, sized by cores, so a worker's receiver threads stay the same
/// however many receivers it runs. The worker's metrics endpoint serves on it too.
fn receiver_runtime() -> Result<&'static tokio::runtime::Runtime, IoError> {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let built = tokio::runtime::Builder::new_multi_thread()
        .thread_name("smeltr-receiver")
        // A worker frees what other threads allocated, and they what it did, into pages only its own collect hands
        // back. One gone idle collects nothing, so it collects as it parks.
        .on_thread_park(|| {
            crate::core::buffer::release_if_due();
        })
        .enable_all()
        .build()
        .map_err(|e| IoError::transient(format!("receiver could not start its server: {e}")))?;
    // Two receivers starting at once may both build one; the second is dropped before it serves anything.
    Ok(RUNTIME.get_or_init(|| built))
}

/// What one receiver serves on the receiver runtime. Dropping it ends the receiver's listener and every connection it
/// holds, and leaves the others serving.
enum Serving {
    /// An HTTP server, which ends its connections itself when shut down.
    Server(axum_server::Handle<SocketAddr>),
    /// A task holding its socket and, for a receiver that streams, its connections.
    Task(tokio::task::JoinHandle<()>),
}

impl Drop for Serving {
    fn drop(&mut self) {
        match self {
            Serving::Server(handle) => handle.shutdown(),
            Serving::Task(task) => task.abort(),
        }
    }
}

/// A receiver's half on the reader's thread: the inbox it drains, and the answers its commits release.
struct ReceiverSource {
    shared: Arc<Shared>,
    /// Dropped with the source, which ends the server and every connection it holds.
    serving: Option<Serving>,
    /// An OTLP receiver's place on the port it shares with the receivers of other signals. Nothing reads it: it is held
    /// so that dropping the source leaves the port, which closes when its last receiver leaves.
    _port: Option<Joined>,
}

impl Drop for ReceiverSource {
    fn drop(&mut self) {
        self.shared.save();
        self.shared.close();
        self.serving.take();
    }
}

impl Source for ReceiverSource {
    fn poll_batch(
        &mut self,
        batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        Ok(self.shared.take(batch, max_rows, max_bytes, timeout))
    }

    fn filler(&self) -> Option<Arc<dyn super::Fill>> {
        Some(Arc::new(Filler {
            shared: Arc::downgrade(&self.shared),
        }))
    }

    fn take_dropped(&mut self) -> u64 {
        self.shared.dropped.swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    fn tap_raw(&mut self, tap: Arc<dyn RawTap>) {
        // A source is tapped once, by the deployment that opened it.
        self.shared.raw.get_or_init(|| tap);
    }

    /// What a sender is already waiting on is delivered, so it hears success rather than sending it again.
    fn stop_taking(&mut self) -> bool {
        self.shared.stop_taking()
    }

    fn take_full(&mut self) -> u64 {
        self.shared.full.swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    fn wanted(&self, down: bool) -> bool {
        // The reader asks this on every step, so copies also give way to what other sources borrow.
        self.shared.state.lock().let_go_of_copies(&self.shared.account);
        self.shared.account.wanted(down)
    }

    fn give_back(&mut self) -> Result<super::GivenBack, IoError> {
        Ok(super::GivenBack::Lost(self.shared.give_back()))
    }

    fn read_again(&mut self, given_up: &[(BatchId, u64)]) -> Result<super::GivenBack, IoError> {
        Ok(super::GivenBack::Lost(self.shared.give_up(given_up)))
    }

    fn held_bytes(&self) -> Option<u64> {
        Some(self.shared.account.held() as u64)
    }

    fn take_refused(&mut self) -> Vec<(&'static str, u64)> {
        std::mem::take(&mut self.shared.refused.lock().unread)
            .into_iter()
            .collect()
    }

    /// Each request a sender waits on is answered once every batch holding its records is done, whatever the others
    /// do (`io::pending`, each on its own). One nobody waits on was answered on receipt, so it has nothing to commit.
    fn commit(&mut self, done: &[BatchId]) -> Result<(), IoError> {
        self.shared.answer_done(done);
        Ok(())
    }

    fn block(&mut self) -> Result<(), IoError> {
        self.shared.state.lock().blocked = true;
        Ok(())
    }

    fn held(&mut self, max_rows: usize) -> Vec<SourceRecord> {
        let inbox = self.shared.state.lock();
        let rows = inbox.queued.iter().flat_map(|r| r.records.rest());
        rows.take(max_rows).collect()
    }

    fn release(&mut self) -> Result<(), IoError> {
        self.shared.state.lock().blocked = false;
        self.shared.woken(Duration::ZERO);
        self.shared.room.notify_waiters();
        Ok(())
    }
}

/// A receiver's batches, filled by transform threads from its inbox.
struct Filler {
    /// Weak, so a lane that outlives its receiver holds nothing of it.
    shared: Weak<Shared>,
}

impl super::Fill for Filler {
    fn fill(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> super::Filled {
        super::Filled {
            records: (self.shared.upgrade()).map_or_else(Vec::new, |s| s.take_now(batch, max_rows, max_bytes)),
            serve: false,
        }
    }

    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>) {
        if let Some(shared) = self.shared.upgrade() {
            let _ = shared.fillers.set(Arc::from(wake));
        }
    }
}

/// What the server and the reader share.
struct Shared {
    state: Mutex<Inbox>,
    /// What its queued requests, the bodies it reads and its connections use.
    account: Arc<MemoryAccount>,
    /// Times a taker found no room, once for each wait, since the reader last asked.
    full: std::sync::atomic::AtomicU64,
    arrived: Condvar,
    /// What wakes the transform threads that fill from the inbox, once its lane is made.
    fillers: OnceLock<Arc<dyn Fn() + Send + Sync>>,
    /// Woken when the inbox may take what it could not: bytes taken, the source released, or the receiver closed.
    room: Notify,
    /// Datagrams let go for want of room since the reader last asked.
    dropped: std::sync::atomic::AtomicU64,
    refused: Mutex<Refused>,
    /// Where what arrives is copied before it is framed, once the deployment reading this receiver has attached it.
    raw: OnceLock<Arc<dyn RawTap>>,
    /// The room the receiver's `ackId`s take, held for the receiver's life so that no request takes it.
    acks: MemoryGrant,
    /// Where what it alone has goes when it stops. A receiver with no next start, as a capture's, has none.
    saved: Option<Saved>,
    /// Whether a request answered on receipt is saved once it leaves the queue. A datagram is not: the network can lose
    /// datagrams anyway, so they are not worth copying.
    keeps_copies: bool,
}

impl Default for Shared {
    /// A receiver alone: no reserve, and a bank of its own the size of one request's largest.
    fn default() -> Shared {
        Shared::new(MemoryBank::new(INBOX_BYTES).open(0))
    }
}

impl RawTap for Shared {
    fn watching(&self) -> bool {
        self.raw.get().is_some_and(|tap| tap.watching())
    }

    fn offer(&self, read: RawRead<'_>) {
        if let Some(tap) = self.raw.get() {
            tap.offer(read);
        }
    }
}

/// The requests a receiver refused, by reason.
#[derive(Default)]
struct Refused {
    /// Since the reader last asked.
    unread: BTreeMap<&'static str, u64>,
    /// When each reason was last logged, and how many since.
    logged: HashMap<&'static str, (Option<Instant>, u64)>,
}

#[derive(Default)]
struct Inbox {
    /// Requests whose records the reader has not all taken, oldest first.
    queued: VecDeque<Request>,
    /// What `queued` holds in memory, of the receiver's account.
    queued_bytes: usize,
    /// When the reader hands `queued` over.
    wait: BatchWait,
    /// The key the next request queued takes.
    next_request: u64,
    /// Each request a sender waits on, until it is answered, carrying its answer.
    answers: Pending<u64, Answer>,
    /// Each request answered on receipt with records in a batch, until it is delivered: this worker's is the only copy.
    receipts: Pending<u64, Receipt>,
    /// For each batch in flight, the request key of each record whose sender waits for no answer. This worker has the
    /// only copy of those records.
    unanswered: HashMap<BatchId, Vec<u64>>,
    /// The `ackId`s a HEC receiver has given.
    acks: hec::Acks,
    blocked: bool,
    /// Its deployment is stopping: it takes nothing new, and hands over what it holds.
    stopping: bool,
    closed: bool,
}

impl Inbox {
    fn open(&self) -> bool {
        !self.closed && !self.blocked && !self.stopping
    }

    /// Drops each queued request that `keeps` refuses.
    fn retain_queued(
        &mut self,
        mut keeps: impl FnMut(&Request, &mut Pending<u64, Answer>, &mut Pending<u64, Receipt>) -> bool,
    ) {
        let (answers, receipts) = (&mut self.answers, &mut self.receipts);
        self.queued.retain(|request| keeps(request, answers, receipts));
        self.queued_bytes = self.queued.iter().map(|r| r.bytes.bytes()).sum();
    }

    /// Drops the oldest receipts while others want the memory that `account`'s copies are in.
    fn let_go_of_copies(&mut self, account: &MemoryAccount) {
        while account.spare_wanted()
            && let Some((key, receipt)) = self.receipts.oldest()
            && receipt.taken.is_some()
        {
            self.receipts.remove(key);
        }
    }

    /// How many records in flight are lost at a stop: their senders wait for no answer, and their requests have no
    /// copy.
    fn uncopied(&self) -> usize {
        let in_flight = self.unanswered.values().flatten();
        in_flight.filter(|key| !self.receipts.is_open(**key)).count()
    }

    /// Queues a request. `answer` hears when it is delivered, if anyone waits for it. When whoever takes from the inbox
    /// needs waking, returns how long until what it holds can be taken ([`BatchWait::arrived`]).
    fn queue(&mut self, mut request: Request, answer: Option<Answer>) -> Option<Duration> {
        request.key = self.next_request;
        self.next_request += 1;
        if let Some(answer) = answer {
            self.answers.open(request.key, answer);
        }
        let first = self.queued.is_empty();
        let before = self.queued_bytes;
        self.queued_bytes += request.bytes.bytes();
        self.queued.push_back(request);
        let wake = self.wait.arrived(first, before, self.queued_bytes);
        wake.then(|| self.wait.left(self.queued_bytes))
    }
}

struct Request {
    records: ChunkRows,
    bytes: MemoryGrant,
    /// Its key among the answers, set when it is queued.
    key: u64,
}

/// A request answered on receipt, from when a batch takes its first record. When it leaves the queue and the bank has no
/// spare room for its copy, its receipt is dropped.
struct Receipt {
    /// Its records, to save if the receiver stops before they are delivered.
    copy: Arc<RecordChunk>,
    /// The memory the copy uses once its last record has left the queue.
    taken: Option<SpareGrant>,
}

/// What a kept copy uses beyond its chunk: the chunk's own allocations, its receipt and its place in each
/// batch.
const COPY_COST: usize = 1024;

/// Who hears that a request is delivered.
enum Answer {
    /// A sender holding its connection open for the answer.
    Held(oneshot::Sender<()>),
    /// A HEC sender given this `ackId` on its channel, which asks after it.
    Acked(Arc<str>, u64),
}

/// What cuts a request's records from its body.
pub(super) enum Cutter {
    /// Payloads framed already, each filed under what the request names.
    Filed(Framed, Arc<hec::Filed>),
    Events(hec::Events),
    /// Records cut already, each filed under its own.
    Each(s2s_receiver::Cuts),
    /// Payloads framed already, filed under nothing.
    Framed(Framed),
    Documents(elastic_receiver::Documents),
}

/// A request's records, cut into one chunk on its handler's thread when it arrived, so the reader only hands out
/// rows, each from `remote`, with what it is filed under as its `__source` fields. The request's size is what its chunk holds.
/// `None` when it holds no record.
fn cut(records: Cutter, remote: &str) -> Option<(ChunkRows, usize)> {
    let mut filed = Vec::new();
    let out = match records {
        Cutter::Framed(framed) => framed,
        Cutter::Filed(framed, under) => {
            filed = vec![under; framed.len()];
            framed
        }
        Cutter::Events(events) => {
            let (framed, under) = events.into_parts();
            filed = under;
            framed
        }
        Cutter::Documents(documents) => {
            filed = documents.filed;
            documents.framed
        }
        Cutter::Each(cuts) => Framed::of(|out| {
            for i in 0..cuts.len() {
                out.push(cuts.record(i));
                filed.push(cuts.filed(i).clone());
            }
        }),
    };
    if out.is_empty() {
        return None;
    }
    let chunk = out
        .into_chunk()
        .with_constant("__source.remote", Meta::Str(remote.as_bytes()));
    let chunk = hec::with_filed(chunk, &filed);
    let size = chunk.held();
    Some((ChunkRows::new(Arc::new(chunk)), size))
}

/// What became of a request offered to the inbox.
enum Admitted {
    /// Nothing waits for it to be delivered: it held no records, or its sender is answered on receipt.
    Now,
    /// Answered once its last record is committed. A sender dropped without a send is a receiver stopping.
    Later(oneshot::Receiver<()>),
    /// Given this `ackId` on its channel, delivered once its last record is committed.
    Acked(u64),
    /// No room, or the source is blocked or stopping. The sender is told to send it again.
    Busy,
    /// The request holds more than the receiver could ever hold, however much room is given back, so its sender is
    /// told it is too large.
    TooLarge,
}

impl Shared {
    /// Count `answer` if it refuses `peer`'s request, and log it, once per reason every [`crate::logs::RELOG_EVERY`]
    /// with how many were refused since. Busy and late are counted, not logged: they are this receiver falling
    /// behind, which its source's block already reports.
    fn answered(&self, answer: Response, peer: SocketAddr) -> Response {
        let Some(reason) = refusal(&answer) else {
            return answer;
        };
        let mut refused = self.refused.lock();
        *refused.unread.entry(reason).or_default() += 1;
        if matches!(reason, "busy" | "late") {
            return answer;
        }
        let (since, count) = refused.logged.entry(reason).or_insert((None, 0));
        *count += 1;
        if since.is_none_or(|at| at.elapsed() >= crate::logs::RELOG_EVERY) {
            tracing::warn!(
                name: "receiver_refused", target: "sources",
                sender = %peer.ip().to_canonical(),
                reason,
                status = answer.status().as_u16(),
                refused = *count,
                "a receiver refused a sender's request; refused counts every sender's since this was last logged"
            );
            *since = Some(Instant::now());
            *count = 0;
        }
        answer
    }

    /// Offers a request of `bytes`, whose body the `records` cutter cuts into records. One on a `channel` is given an
    /// `ackId` and not held. One without a channel is held only if its sender `waits` for it to be delivered;
    /// otherwise it is answered on receipt.
    ///
    /// `charge` is what the caller already took of the account for the request. It passes to the inbox, resized here
    /// to the larger of `bytes` and what the request's records hold once cut. A request that is not queued gives all
    /// of it back.
    fn admit(
        &self,
        records: Cutter,
        bytes: usize,
        remote: Arc<str>,
        channel: Option<&Arc<str>>,
        waits: bool,
        mut charge: GrowingGrant,
    ) -> Admitted {
        let records = cut(records, &remote);
        let mut inbox = self.state.lock();
        let Some((records, cut)) = records else {
            // Nothing to deliver: an `ackId` asked after is already true.
            let Some(channel) = channel else {
                return Admitted::Now;
            };
            let Some(id) = inbox.acks.give(channel, Instant::now()) else {
                return Admitted::Busy;
            };
            inbox.acks.deliver(channel, id);
            return Admitted::Acked(id);
        };
        if !inbox.open() {
            return Admitted::Busy;
        }
        match resize(&mut charge, bytes.max(cut)) {
            Ok(true) => {}
            Ok(false) => {
                self.note_full();
                return Admitted::Busy;
            }
            Err(_) => return Admitted::TooLarge,
        }
        let (answer, admitted) = match channel {
            None if !waits => (None, Admitted::Now),
            None => {
                let (answer, rx) = oneshot::channel();
                (Some(Answer::Held(answer)), Admitted::Later(rx))
            }
            Some(channel) => match inbox.acks.give(channel, Instant::now()) {
                Some(id) => (Some(Answer::Acked(channel.clone(), id)), Admitted::Acked(id)),
                None => return Admitted::Busy,
            },
        };
        let request = Request {
            records,
            bytes: charge.finished(),
            key: 0,
        };
        self.queue(inbox, request, answer);
        admitted
    }

    /// Queues a request as [`Inbox::queue`] does, and wakes whoever takes from the inbox when it needs waking.
    fn queue(&self, mut inbox: MutexGuard<'_, Inbox>, request: Request, answer: Option<Answer>) {
        let wake = inbox.queue(request, answer);
        inbox.let_go_of_copies(&self.account);
        drop(inbox);
        if let Some(after) = wake {
            self.woken(after);
        }
    }

    /// Offers a request held for its answer, whose `bytes` its connection already took, and waits while the source is
    /// blocked.
    ///
    /// A request whose sender `waits` for no answer is queued at once, even while the source is blocked, so a stop
    /// saves it.
    ///
    /// What it returns fires once every batch holding the request's records is done, as [`Admitted::Later`]'s does. A
    /// sender that `waits` for no answer has none to hear.
    async fn admit_waiting(
        &self,
        records: Cutter,
        bytes: MemoryGrant,
        remote: Arc<str>,
        waits: bool,
    ) -> Result<oneshot::Receiver<()>, Closed> {
        let (answer, delivered) = oneshot::channel();
        let Some((records, _)) = cut(records, &remote) else {
            drop(bytes);
            let _ = answer.send(());
            return Ok(delivered);
        };
        let request = Request { records, bytes, key: 0 };
        let mut offered = Some((request, waits.then_some(Answer::Held(answer))));
        loop {
            // Enabled before the inbox is looked at, so room made between the look and the wait still wakes it.
            let mut room = std::pin::pin!(self.room.notified());
            room.as_mut().enable();
            {
                let inbox = self.state.lock();
                if inbox.closed {
                    return Err(Closed);
                }
                let reads_on = inbox.open();
                let ends = inbox.stopping && !waits;
                if let Some((request, answer)) = offered.take_if(|_| reads_on || !waits) {
                    self.queue(inbox, request, answer);
                }
                if reads_on {
                    return Ok(delivered);
                }
                if ends {
                    return Err(Closed);
                }
            }
            room.await;
        }
    }

    /// Wakes whoever takes from the inbox: a reader waiting on `arrived` now, and the transform threads that fill from
    /// it once `after` has passed, when what it holds can be taken. Every arrival runs on the receiver's runtime, which
    /// keeps the timer.
    fn woken(&self, after: Duration) {
        self.arrived.notify_all();
        let Some(fillers) = self.fillers.get().cloned() else {
            return;
        };
        if after.is_zero() {
            fillers();
        } else {
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                fillers();
            });
        }
    }

    /// As [`take_now`](Self::take_now), waiting up to `timeout` for the first record to arrive, and then as
    /// [`BatchWait`] says for a batch's worth.
    fn take(&self, batch: BatchId, max_rows: usize, max_bytes: usize, timeout: Duration) -> Vec<SourceRecord> {
        let deadline = Instant::now() + timeout;
        let mut inbox = self.state.lock();
        while inbox.queued.is_empty() || inbox.blocked {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || inbox.closed {
                return Vec::new();
            }
            inbox = self.arrived.wait_timeout(inbox, left).0;
        }
        loop {
            let left = inbox.wait.left(inbox.queued_bytes);
            if left.is_zero() {
                break;
            }
            inbox = self.arrived.wait_timeout(inbox, left).0;
        }
        drop(inbox);
        self.take_now(batch, max_rows, max_bytes)
    }

    /// Up to `max_rows` records and `max_bytes` of them, the first whatever its size, once [`BatchWait`] lets what the
    /// inbox holds go. Nothing while blocked: a blocked source stops supplying.
    fn take_now(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Vec<SourceRecord> {
        let mut inbox = self.state.lock();
        if inbox.queued.is_empty() || inbox.blocked || !inbox.wait.left(inbox.queued_bytes).is_zero() {
            return Vec::new();
        }
        let inbox = &mut *inbox;
        let mut taken = Vec::new();
        let mut bytes = 0usize;
        let mut freed = false;
        let mut unanswered = Vec::new();
        while let Some(front) = inbox.queued.front_mut() {
            let before = taken.len();
            while !front.records.is_done() && taken.len() < max_rows.max(1) {
                let size = front.records.next_size();
                if !taken.is_empty() && bytes + size > max_bytes {
                    break;
                }
                bytes += size;
                taken.push(front.records.take());
            }
            let records = taken.len() - before;
            if records == 0 {
                break;
            }
            if !inbox.answers.hold(batch, front.key) {
                if self.keeps_copies {
                    let copy = front.records.chunk().clone();
                    inbox.receipts.open(front.key, Receipt { copy, taken: None });
                    inbox.receipts.hold(batch, front.key);
                }
                unanswered.extend(std::iter::repeat_n(front.key, records));
            }
            if front.records.is_done() {
                let done = inbox.queued.pop_front().expect("the front was there");
                inbox.queued_bytes -= done.bytes.bytes();
                inbox.answers.end(done.key);
                if let Some(receipt) = inbox.receipts.get_mut(done.key) {
                    receipt.taken = self.account.take_spare(receipt.copy.held() + COPY_COST);
                    if receipt.taken.is_none() {
                        inbox.receipts.remove(done.key);
                    }
                }
                inbox.receipts.end(done.key);
                freed = true;
            }
        }
        if !unanswered.is_empty() {
            inbox.unanswered.insert(batch, unanswered);
        }
        if freed {
            self.room.notify_waiters();
        }
        taken
    }

    /// Drops the queued requests that hold borrowed memory. The senders that wait for an answer hear busy, so they send
    /// them again. Returns how many records were lost: those whose senders do not wait, because this worker had the only
    /// copy.
    fn give_back(&self) -> u64 {
        let mut lost = 0;
        let mut inbox = self.state.lock();
        inbox.retain_queued(|request, answers, receipts| {
            let keeps = !request.bytes.borrows();
            if !keeps && answers.remove(request.key).is_none() {
                lost += request.records.left() as u64;
                receipts.remove(request.key);
            }
            keeps
        });
        lost
    }

    /// The batches in `given_up` will not be delivered. Each request they have a record of is answered busy, so its
    /// sender sends it again, and what the inbox still has of it is dropped. Returns how many records had no sender
    /// waiting, which are lost.
    fn give_up(&self, given_up: &[(BatchId, u64)]) -> u64 {
        let mut inbox = self.state.lock();
        let mut lost = 0;
        for (batch, rows) in given_up {
            if let Some(unanswered) = inbox.unanswered.get_mut(batch) {
                // At most what was given up: the rest of the batch may be delivered.
                let of_these = unanswered.len().min(usize::try_from(*rows).unwrap_or(usize::MAX));
                unanswered.truncate(unanswered.len() - of_these);
                lost += of_these as u64;
            }
            let refused = inbox.answers.give_up(*batch);
            inbox.retain_queued(|request, _, _| !refused.contains(&request.key));
        }
        lost
    }

    /// Answers each request no batch in flight holds a record of once `done` are done.
    fn answer_done(&self, done: &[BatchId]) {
        let mut inbox = self.state.lock();
        for &batch in done {
            inbox.answers.done(batch);
            inbox.receipts.done(batch);
            inbox.unanswered.remove(&batch);
        }
        // Freed once the inbox is unlocked.
        let _delivered = inbox.receipts.take_each();
        let mut held = Vec::new();
        for (_, answer) in inbox.answers.take_each() {
            match answer {
                Answer::Held(answer) => held.push(answer),
                Answer::Acked(channel, id) => inbox.acks.deliver(&channel, id),
            }
        }
        drop(inbox);
        for answer in held {
            // A sender that hung up is not waiting for this.
            let _ = answer.send(());
        }
    }

    /// Every new request is answered busy from now on. Whether it still holds requests its reader has not taken.
    fn stop_taking(&self) -> bool {
        let mut inbox = self.state.lock();
        if !std::mem::replace(&mut inbox.stopping, true) {
            // A connection waiting for the source to be released has queued its request, and ends.
            self.room.notify_waiters();
        }
        !inbox.queued.is_empty()
    }

    /// Saves the requests answered on receipt that are not delivered, if it has anywhere to. A request is saved whole, so
    /// what was delivered of it is delivered again.
    fn save(&self) {
        let Some(saved) = &self.saved else { return };
        let mut inbox = self.state.lock();
        // Its connections add nothing from here on.
        inbox.closed = true;
        let lost = inbox.uncopied();
        let queued = (inbox.queued.iter())
            .filter(|request| !inbox.answers.is_open(request.key) && !inbox.receipts.is_open(request.key))
            .map(|request| request.records.chunk().clone());
        let in_flight = inbox.receipts.carried().map(|receipt| receipt.copy.clone());
        let undelivered: Vec<_> = in_flight.chain(queued).collect();
        drop(inbox);
        if lost > 0 {
            tracing::error!(name: "undelivered_lost", target: "sources", lost, "a receiver stopped before these records were delivered, and they are lost");
        }
        if let Err(e) = saved.write(&undelivered) {
            tracing::error!(name: "undelivered_not_saved", target: "sources", file = %saved.path().display(), error = %e, "a receiver could not save the records it had not delivered, and they are lost");
        }
    }

    /// Queues what this receiver saved when it last closed, however much of the bank it takes: it was in the same
    /// memory before, and nothing more is taken until there is room again.
    fn take_back(&self) {
        let Some(saved) = &self.saved else { return };
        let mut records = 0;
        let read = saved.read(|request, bytes| {
            records += request.left();
            let request = Request {
                records: request,
                bytes: self.account.take_anyway(bytes),
                key: 0,
            };
            self.queue(self.state.lock(), request, None);
        });
        if records > 0 {
            tracing::info!(name: "undelivered_read_back", target: "sources", records, "a receiver took back the records its last runtime had not delivered");
        }
        if let Err(e) = read {
            tracing::error!(name: "undelivered_unreadable", target: "sources", file = %saved.path().display(), error = %e, "a receiver could not read back all the records its last runtime had not delivered, and the rest are lost");
        }
    }

    /// Every held request is answered busy, and every new one too: its records were never delivered, and the sender
    /// sends them again. An `ackId` given and not delivered is never delivered.
    fn close(&self) {
        let mut inbox = self.state.lock();
        inbox.closed = true;
        inbox.queued.clear();
        inbox.queued_bytes = 0;
        inbox.answers = Pending::default();
        inbox.receipts = Pending::default();
        inbox.acks = hec::Acks::default();
        drop(inbox);
        self.arrived.notify_all();
        self.room.notify_waiters();
    }

    fn ready(&self) -> bool {
        let inbox = self.state.lock();
        inbox.open() && (inbox.queued.is_empty() || self.account.held() < self.account.most())
    }

    /// What a receiver started from `config` shares, with the room its `ackId`s take already held.
    fn opened(config: &ReceiverConfig, bank: &Arc<MemoryBank>, saved: Saved) -> Arc<Shared> {
        let acks = acks_held(config);
        let mut shared = Shared::new(bank.open(reserve(config) - acks));
        // An account of its own, so requests are still measured against the reserve they had.
        let taken = bank.open(acks).try_take(acks).ok().flatten();
        shared.saved = Some(saved);
        shared.keeps_copies = config.listens().transport != Transport::Udp;
        shared.acks = taken.expect("the account's own reserve holds the room");
        Arc::new(shared)
    }

    fn new(account: Arc<MemoryAccount>) -> Shared {
        Shared {
            state: Mutex::default(),
            acks: account.grant(),
            account,
            full: std::sync::atomic::AtomicU64::default(),
            arrived: Condvar::default(),
            fillers: OnceLock::default(),
            room: Notify::default(),
            dropped: std::sync::atomic::AtomicU64::default(),
            refused: Mutex::default(),
            raw: OnceLock::default(),
            saved: None,
            keeps_copies: true,
        }
    }

    /// Counts a taker that found no room.
    fn note_full(&self) {
        self.full.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Holds `bytes` in all, taking or giving back the difference. Returns whether it could.
fn resize(grant: &mut GrowingGrant, bytes: usize) -> Result<bool, TooLarge> {
    match bytes.checked_sub(grant.bytes()) {
        Some(more) => grant.try_grow(more),
        None => {
            drop(grant.split(grant.bytes() - bytes));
            Ok(true)
        }
    }
}

/// The receiver stopped: a request waiting for room was never admitted, and its sender sends it again.
#[derive(Debug)]
pub(super) struct Closed;

/// A receiver's server: who it admits, how much of its senders' bodies it reads, and the protocol it speaks.
struct Server {
    shared: Arc<Shared>,
    speaks: Speaks,
    /// Each token a sender may present. Empty admits whoever TLS admitted, and holds each request.
    tokens: Vec<Admits>,
    /// The largest body it reads. A request takes each read's bytes of the receiver's account as they arrive.
    max_request_bytes: usize,
    /// Whether a request held for its answer waits for its records' commit, or is answered once it is in the inbox.
    answer_after_delivery: bool,
}

/// A token a receiver admits.
pub(super) struct Admits {
    token: Vec<u8>,
    /// Whether its senders name a channel and are given an `ackId` there, rather than held.
    acknowledges: bool,
}

/// Returns `None` when no presented form is one of `tokens`, otherwise whether a token it matches acknowledges. Every
/// token is compared with every presented form, so the time taken does not show which token matched, only whether a
/// presented form is as long as a token.
pub(super) fn admitted(tokens: &[Admits], presented: &[impl AsRef<[u8]>]) -> Option<bool> {
    let (found, acknowledges) = (tokens.iter())
        .flat_map(|admits| presented.iter().map(move |p| (admits, p)))
        .fold((false, false), |(found, acknowledges), (admits, presented)| {
            // An unequal length is refused at once, so timing tells whether the presented token is as long as a
            // configured one, and nothing of the configured one's bytes.
            let matches = verify_slices_are_equal(presented.as_ref(), &admits.token).is_ok();
            (found | matches, acknowledges | (matches & admits.acknowledges))
        });
    found.then_some(acknowledges)
}

/// The protocol a receiver speaks: how a sender presents its token, how a body becomes records, and the words of
/// each answer.
enum Speaks {
    /// A POST of one record, a record per line, or a record per element of a JSON array, with a bearer token.
    Http(Framing),
    /// Splunk's HTTP Event Collector, with a `Splunk` token, and where a raw body of each sourcetype breaks.
    Hec(BTreeMap<String, LineBreaker>),
    /// OpenTelemetry's OTLP exports, with a bearer token.
    Otlp,
    /// Prometheus remote_write, with a bearer token.
    Prometheus,
    /// Elasticsearch's `_bulk` API, with a bearer token, an API key, or a password.
    Elastic,
}

/// What a sender's `Authorization` comes to.
#[derive(Debug, PartialEq)]
enum Token {
    Admitted {
        acknowledges: bool,
    },
    Missing,
    /// Not the scheme the protocol takes.
    Malformed,
    Unknown,
}

/// What a request comes to, which each protocol answers in its own words. A body that does not read as the protocol
/// says is refused where it is cut.
enum Outcome {
    Delivered,
    /// Given this `ackId`, which its sender asks after.
    Acked(u64),
    Refused(Token),
    TooLarge,
    Late,
    Unreadable(String),
    Unsupported(String),
    Busy,
}

impl Server {
    /// The most one request holds decoded: `max_request_bytes`, or [`INBOX_BYTES`] when that is more, as [`reserve`]
    /// counts it.
    fn decodes(&self) -> usize {
        self.max_request_bytes.max(INBOX_BYTES)
    }

    fn token(&self, headers: &HeaderMap) -> Token {
        if self.tokens.is_empty() {
            return Token::Admitted { acknowledges: false };
        }
        let Some(value) = headers.get(header::AUTHORIZATION) else {
            return Token::Missing;
        };
        let Some(presented) = value
            .to_str()
            .ok()
            .and_then(|v| v.split_once(' '))
            .and_then(|(scheme, token)| self.presented(scheme, token.trim()))
        else {
            return Token::Malformed;
        };
        match admitted(&self.tokens, &presented) {
            Some(acknowledges) => Token::Admitted { acknowledges },
            None => Token::Unknown,
        }
    }

    /// What a sender presents as its token under `scheme`, each way it may hold it, or `None` for a scheme its
    /// protocol does not take.
    fn presented(&self, scheme: &str, token: &str) -> Option<Vec<Vec<u8>>> {
        use base64::Engine;
        let is = |name: &str| scheme.eq_ignore_ascii_case(name);
        let decoded = || base64::engine::general_purpose::STANDARD.decode(token).ok();
        match self.speaks {
            Speaks::Http(_) | Speaks::Otlp | Speaks::Prometheus => is("Bearer").then(|| vec![token.into()]),
            Speaks::Hec(_) => is("Splunk").then(|| vec![token.into()]),
            Speaks::Elastic if is("Bearer") => Some(vec![token.into()]),
            // A client given an API key as `id:key` sends it encoded; the token may be either.
            Speaks::Elastic if is("ApiKey") => Some([Some(token.into()), decoded()].into_iter().flatten().collect()),
            // The user is whoever the sender says; the password is the token.
            Speaks::Elastic if is("Basic") => {
                let pair = decoded()?;
                let colon = pair.iter().position(|b| *b == b':')?;
                Some(vec![pair[colon + 1..].to_vec()])
            }
            Speaks::Elastic => None,
        }
    }

    fn answer(&self, outcome: Outcome) -> Response {
        match self.speaks {
            Speaks::Http(_) | Speaks::Prometheus => {
                let prometheus = matches!(self.speaks, Speaks::Prometheus);
                match outcome {
                    // Neither names a channel, so neither gives an `ackId`.
                    Outcome::Delivered | Outcome::Acked(_) if prometheus => StatusCode::ACCEPTED.into_response(),
                    Outcome::Delivered | Outcome::Acked(_) => StatusCode::OK.into_response(),
                    Outcome::Refused(_) => {
                        bearer((StatusCode::UNAUTHORIZED, "a receiver token is required\n").into_response())
                    }
                    Outcome::TooLarge => {
                        (StatusCode::PAYLOAD_TOO_LARGE, format!("{}\n", self.too_large())).into_response()
                    }
                    // A Prometheus sender sends again on 5xx and 429 and drops a request on any other 4xx, so a
                    // request sent too slowly, which was never taken, is answered busy.
                    Outcome::Late if prometheus => {
                        retry_after((StatusCode::SERVICE_UNAVAILABLE, format!("{}\n", late())).into_response())
                    }
                    Outcome::Late => (StatusCode::REQUEST_TIMEOUT, format!("{}\n", late())).into_response(),
                    Outcome::Unreadable(why) => (StatusCode::BAD_REQUEST, format!("{why}\n")).into_response(),
                    Outcome::Unsupported(why) => {
                        (StatusCode::UNSUPPORTED_MEDIA_TYPE, format!("{why}\n")).into_response()
                    }
                    Outcome::Busy => {
                        retry_after((StatusCode::SERVICE_UNAVAILABLE, "busy; send it again\n").into_response())
                    }
                }
            }
            Speaks::Hec(_) => match outcome {
                Outcome::Delivered => hec_answer(StatusCode::OK, Some(0), "Success"),
                Outcome::Acked(id) => json(
                    StatusCode::OK,
                    format!(r#"{{"ackId":{id},"code":0,"text":"Success"}}"#).into_bytes(),
                ),
                Outcome::Refused(Token::Missing) => hec_answer(StatusCode::UNAUTHORIZED, Some(2), "Token is required"),
                Outcome::Refused(Token::Malformed) => {
                    hec_answer(StatusCode::UNAUTHORIZED, Some(3), "Invalid authorization")
                }
                Outcome::Refused(_) => hec_answer(StatusCode::FORBIDDEN, Some(4), "Invalid token"),
                Outcome::TooLarge => hec_answer(StatusCode::PAYLOAD_TOO_LARGE, None, &self.too_large()),
                Outcome::Late => hec_answer(StatusCode::REQUEST_TIMEOUT, None, &late()),
                Outcome::Unreadable(_) => hec_answer(StatusCode::BAD_REQUEST, Some(6), "Invalid data format"),
                Outcome::Unsupported(why) => hec_answer(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &why),
                Outcome::Busy => retry_after(hec_answer(StatusCode::SERVICE_UNAVAILABLE, Some(9), "Server is busy")),
            },
            // Protobuf is OTLP/HTTP's default encoding; an export's own handler answers in the encoding it was sent.
            Speaks::Otlp => otlp_answer(self, outcome, Wire::Http(otlp::Encoding::Protobuf)),
            Speaks::Elastic => match outcome {
                // A bulk request's own handler answers each of its actions.
                Outcome::Delivered | Outcome::Acked(_) => unreachable!("a bulk request is answered by its handler"),
                Outcome::Refused(Token::Missing) => elastic_refused("missing authentication credentials"),
                Outcome::Refused(_) => elastic_refused("unable to authenticate with provided credentials"),
                Outcome::TooLarge => {
                    elastic_error(StatusCode::PAYLOAD_TOO_LARGE, "content_too_long", &self.too_large())
                }
                Outcome::Late => elastic_error(StatusCode::REQUEST_TIMEOUT, "timeout_exception", &late()),
                Outcome::Unreadable(why) => elastic_error(StatusCode::BAD_REQUEST, "parse_exception", &why),
                Outcome::Unsupported(why) => {
                    elastic_error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "illegal_argument_exception", &why)
                }
                // A client sends again on 429.
                Outcome::Busy => retry_after(elastic_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "es_rejected_execution_exception",
                    "busy; send it again",
                )),
            },
        }
    }

    fn too_large(&self) -> String {
        format!(
            "the request is too large: its body may be at most {} bytes, and its records, which can hold more than \
             the body, must fit in the memory the receiver may hold; send fewer records in each request",
            self.max_request_bytes
        )
    }
}

fn late() -> String {
    format!("a request body is sent whole within {BODY_READ_SECS}s")
}

/// `body` as JSON.
fn json(status: StatusCode, body: Vec<u8>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// `refused`, naming the scheme a token is presented in.
fn bearer(mut refused: Response) -> Response {
    refused
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    refused
}

fn retry_after(mut busy: Response) -> Response {
    busy.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static(RETRY_AFTER_SECS));
    busy
}

async fn receive(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let Speaks::Http(framing) = &server.speaks else {
        unreachable!("only an HTTP receiver routes here")
    };
    // A body is held whole before it is framed, so a frame is never longer than `max_request_bytes`.
    let cut = |body: Vec<u8>, holding: &mut Holding<'_>| {
        hold_framing(holding, &server, &body)?;
        match frame_whole(framing.clone(), server.max_request_bytes, body) {
            Ok(framed) => Ok(Cutter::Framed(framed)),
            Err(why) => Err(Box::new(
                (StatusCode::BAD_REQUEST, format!("the body is unreadable: {why}\n")).into_response(),
            )),
        }
    };
    take_in(&server, peer, &headers, Ok(None), Incoming::Http(body), cut, |o| {
        server.answer(o)
    })
    .await
}

/// `body` as one payload, filed under `content_type`, by which transform decodes it.
fn payload(body: Vec<u8>, content_type: &str) -> Cutter {
    let filed = vec![(hec::CONTENT_TYPE, content_type.as_bytes().to_vec())];
    Cutter::Filed(Framed::of(|out| out.push(&body)), Arc::new(filed))
}

/// Why `answer` refuses its request, or `None` when it does not, read from its status alone. A gRPC answer is HTTP 200
/// and names its refusal in `grpc-status`, which folds a body too large or in an encoding not taken into unreadable.
/// OTLP/HTTP and Prometheus answer late `503`, so there it counts as busy; HEC answers a missing channel `400`, so it
/// counts as unreadable.
fn refusal(answer: &Response) -> Option<&'static str> {
    let grpc = (answer.headers().get("grpc-status"))
        .and_then(|v| v.to_str().ok()?.parse::<i32>().ok())
        .filter(|code| *code != 0);
    Some(match (answer.status().as_u16(), grpc) {
        (401 | 403, _) | (_, Some(16)) => "token",
        (400, _) | (_, Some(3)) => "unreadable",
        (413, _) => "too_large",
        (415, _) | (_, Some(12)) => "unsupported",
        (408, _) | (_, Some(4)) => "late",
        (429 | 503, _) | (_, Some(14)) => "busy",
        (status, _) if status >= 400 => "other",
        (_, Some(_)) => "other",
        _ => return None,
    })
}

/// Reads a request whole, offers its records to the inbox as `cut` cuts them, and answers once they are delivered,
/// or, for a sender whose token acknowledges, at once with an `ackId` on the channel its headers name. `named` is that
/// channel, or the refusal of headers its protocol does not take, which an admitted sender hears before its body is
/// read. `cut` refuses a body that is not what its protocol reads, in that protocol's words, and `answer` words each
/// outcome. Every refusal is counted ([`Shared::answered`]).
async fn take_in(
    server: &Server,
    peer: SocketAddr,
    headers: &HeaderMap,
    named: Result<Option<Arc<str>>, Box<Response>>,
    body: Incoming,
    cut: impl FnOnce(Vec<u8>, &mut Holding<'_>) -> Result<Cutter, Box<Response>>,
    answer: impl Fn(Outcome) -> Response,
) -> Response {
    let answered = answer_request(server, peer, headers, named, body, cut, answer).await;
    server.shared.answered(answered, peer)
}

/// [`take_in`]'s answer, before it is counted.
async fn answer_request(
    server: &Server,
    peer: SocketAddr,
    headers: &HeaderMap,
    named: Result<Option<Arc<str>>, Box<Response>>,
    body: Incoming,
    cut: impl FnOnce(Vec<u8>, &mut Holding<'_>) -> Result<Cutter, Box<Response>>,
    answer: impl Fn(Outcome) -> Response,
) -> Response {
    let acknowledges = match server.token(headers) {
        Token::Admitted { acknowledges } => acknowledges,
        refused => return answer(Outcome::Refused(refused)),
    };
    // `httpout` names no channel and asks after no `ackId`: its answer acks it, whatever its token says, so it is
    // answered only once delivered.
    let forwarded = matches!(body, Incoming::Httpout(_));
    let acknowledges = acknowledges && !forwarded;
    let channel = match (named, acknowledges) {
        (Err(refused), _) => return *refused,
        (Ok(Some(channel)), true) => Some(channel),
        // Only a HEC token acknowledges, so only HEC asks for a channel.
        (Ok(None), true) => return hec_refused(hec::Invalid::NO_CHANNEL),
        (Ok(_), false) => None,
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
    if declared.is_some_and(|n| n > server.max_request_bytes) {
        return answer(Outcome::TooLarge);
    }
    // A receiver that would refuse the records refuses them before they are sent; `admit` decides the race.
    if !server.shared.ready() {
        return answer(Outcome::Busy);
    }
    let read = match body {
        Incoming::Http(body) | Incoming::Httpout(body) => {
            let encoding = headers.get(header::CONTENT_ENCODING).and_then(|v| v.to_str().ok());
            read_body(body, encoding, server).await
        }
        Incoming::Grpc(body) => read_grpc(body, headers, server).await,
        // Its own protocol decompresses it, from what its header says it holds.
        Incoming::Snappy(body) => read_body(body, None, server).await,
    };
    let (body, reading) = match read {
        Ok(read) => read,
        Err(outcome) => return answer(outcome),
    };
    let mut holding = Holding {
        taken: reading.bytes(),
        reading,
        shared: &server.shared,
        bytes: body.len(),
    };
    let records = match cut(body, &mut holding) {
        Ok(records) => records,
        Err(refused) => return *refused,
    };
    // A dual-stack socket sees an IPv4 sender as `::ffff:a.b.c.d`; it is named as the IPv4 address it is.
    let remote = Arc::from(peer.ip().to_canonical().to_string());
    // What the body took passes to the inbox with its records, so it is never counted twice.
    let Holding { reading, bytes, .. } = holding;
    // In the inbox is as far as the answer waits, unless the source answers after delivery: a stop hands what the inbox
    // holds over before it ends.
    let waits = server.answer_after_delivery || forwarded;
    let admitted = server
        .shared
        .admit(records, bytes, remote, channel.as_ref(), waits, reading);
    answer(match admitted {
        Admitted::Now => Outcome::Delivered,
        Admitted::Later(answer) => match answer.await {
            Ok(()) => Outcome::Delivered,
            Err(_) => Outcome::Busy,
        },
        Admitted::Acked(id) => Outcome::Acked(id),
        Admitted::Busy => Outcome::Busy,
        Admitted::TooLarge => Outcome::TooLarge,
    })
}

/// A request's body, and how it is framed.
enum Incoming {
    /// As HTTP sends it, gzip where its `Content-Encoding` says.
    Http(axum::body::Body),
    /// One gRPC message.
    Grpc(axum::body::Body),
    /// As remote_write sends it: snappy, read as sent.
    Snappy(axum::body::Body),
    /// As a forwarder's `httpout` sends it: read as HTTP sends it, and answered once delivered.
    Httpout(axum::body::Body),
}

/// Holds, while a body is framed whole, its own room and the room for the records' copy of its bytes.
fn hold_framing(holding: &mut Holding<'_>, server: &Server, body: &Vec<u8>) -> Result<(), Box<Response>> {
    holding
        .hold(body.capacity() + body.len())
        .map_err(|o| Box::new(server.answer(o)))
}

/// What a request holds while it is cut: the read budget it has taken, and what the inbox counts it as once
/// admitted. Both are its body, or more where its protocol decodes it into more.
struct Holding<'a> {
    reading: GrowingGrant,
    shared: &'a Shared,
    taken: usize,
    bytes: usize,
}

impl Holding<'_> {
    /// Takes the read budget for holding `bytes` in all, or busy when the budget has no room for them. At most what the
    /// receiver decodes (`Server::decodes`).
    fn hold(&mut self, bytes: usize) -> Result<(), Outcome> {
        if let Some(more) = bytes.checked_sub(self.taken).filter(|n| *n > 0) {
            budget(&mut self.reading, self.shared, more)?;
            self.taken = bytes;
        }
        Ok(())
    }

    /// Splits off `bytes` of what it has taken, held apart from what passes to the inbox.
    fn split(&mut self, bytes: usize) -> MemoryGrant {
        self.taken -= bytes;
        self.reading.split(bytes)
    }

    /// Has the inbox count it as `bytes`.
    fn counts(&mut self, bytes: usize) {
        self.bytes = bytes;
    }
}

/// `body` whole and decoded as its `encoding` says, with the read budget its bytes took. Refused past
/// `max_request_bytes` read or decoded, past `BODY_READ_SECS`, or when the budget has no room for a chunk.
async fn read_body(
    body: axum::body::Body,
    encoding: Option<&str>,
    server: &Server,
) -> Result<(Vec<u8>, GrowingGrant), Outcome> {
    let gzip = gzip_named(encoding, "a request body")?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(BODY_READ_SECS);
    let declared = http_body::Body::size_hint(&body)
        .exact()
        .and_then(|n| usize::try_from(n).ok());
    let chunks = body.into_data_stream();
    read_into(chunks, Bytes::new(), gzip, None, declared, deadline, server).await
}

/// Returns whether `encoding` names gzip. No encoding, an empty value and `identity` name the bytes as they are; `gzip`
/// in any case names gzip; any other encoding is refused, saying that `what` is sent as it is or as gzip.
fn gzip_named(encoding: Option<&str>, what: &str) -> Result<bool, Outcome> {
    match encoding.map(str::trim) {
        None | Some("") => Ok(false),
        Some(e) if e.eq_ignore_ascii_case("identity") => Ok(false),
        Some(e) if e.eq_ignore_ascii_case("gzip") => Ok(true),
        Some(other) => Err(Outcome::Unsupported(format!(
            "{what} is sent as it is or as gzip, not as {other}"
        ))),
    }
}

/// The next chunk of a body, `None` at its end, read by `deadline`.
async fn next_chunk(
    chunks: &mut axum::body::BodyDataStream,
    deadline: tokio::time::Instant,
) -> Result<Option<Bytes>, Outcome> {
    match tokio::time::timeout_at(deadline, chunks.next()).await {
        Err(_) => Err(Outcome::Late),
        Ok(None) => Ok(None),
        Ok(Some(Err(e))) => Err(Outcome::Unreadable(format!("the body broke off: {e}"))),
        Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
    }
}

/// `first`, then the rest of `chunks`, held as [`Taken`] holds them and inflated where `gzip`. With `exactly`, the
/// bytes read are one gRPC message of that many bytes. A body the sender `declared` the length of, and that is not
/// inflated, is given room for that many bytes from the start.
async fn read_into(
    mut chunks: axum::body::BodyDataStream,
    first: Bytes,
    gzip: bool,
    exactly: Option<usize>,
    declared: Option<usize>,
    deadline: tokio::time::Instant,
    server: &Server,
) -> Result<(Vec<u8>, GrowingGrant), Outcome> {
    let mut taken = Taken {
        body: Vec::new(),
        server,
        reading: server.shared.account.growing_grant(),
    };
    // The inflater's state is charged while it inflates, and given back once the body is whole.
    if gzip {
        budget(&mut taken.reading, &server.shared, crate::io::gzip::INFLATE_STATE_BYTES)?;
    }
    let mut inflater = gzip.then(|| crate::io::gzip::Inflater::new(crate::io::gzip::Wrap::Gzip));
    if let Some(declared) = declared.filter(|_| !gzip) {
        taken.grow_to(declared.min(server.max_request_bytes))?;
    }
    let mut sent = 0usize;
    let mut chunk = Some(first);
    while let Some(read) = chunk {
        sent += read.len();
        if sent > server.max_request_bytes {
            return Err(Outcome::TooLarge);
        }
        if exactly.is_some_and(|length| sent > length) {
            return Err(Outcome::Unreadable("a gRPC request carries one message".to_string()));
        }
        match &mut inflater {
            None => taken.take(&read)?,
            // A small input can inflate to a whole request, which takes long enough to stall every other connection
            // this runtime serves.
            Some(inflater) => tokio::task::block_in_place(|| taken.inflate(inflater, &read))?,
        }
        chunk = next_chunk(&mut chunks, deadline).await?;
    }
    if exactly.is_some_and(|length| sent < length) {
        return Err(Outcome::Unreadable("the gRPC message broke off".to_string()));
    }
    if let Some(mut inflater) = inflater {
        taken.inflate(&mut inflater, &[])?;
        if !inflater.ended() {
            return Err(Outcome::Unreadable(
                "the compressed stream stops short of its end".to_string(),
            ));
        }
        drop(inflater);
        let _ = resize(&mut taken.reading, taken.body.capacity());
    }
    Ok((taken.body, taken.reading))
}

/// Where a body's bytes go as they are read: its room is reserved before it grows, and a body past
/// `max_request_bytes` is refused. A gzip body's are what it inflates to, so its compressed bytes are never held
/// whole and a small body that inflates without bound holds no more than a large one.
struct Taken<'a> {
    body: Vec<u8>,
    server: &'a Server,
    reading: GrowingGrant,
}

impl Taken<'_> {
    fn take(&mut self, bytes: &[u8]) -> Result<(), Outcome> {
        if self.body.len() + bytes.len() > self.server.max_request_bytes {
            return Err(Outcome::TooLarge);
        }
        let needed = self.body.len() + bytes.len();
        if needed > self.body.capacity() {
            // Grows as a Vec does, by doubling, so a body taken in pieces is copied a few times, not once a piece.
            self.grow_to(needed.max(2 * self.body.capacity()).min(self.server.max_request_bytes))?;
        }
        self.body.extend_from_slice(bytes);
        Ok(())
    }

    /// Reserves room for `capacity` bytes, then allocates it.
    fn grow_to(&mut self, capacity: usize) -> Result<(), Outcome> {
        budget(&mut self.reading, &self.server.shared, capacity - self.body.capacity())?;
        self.body.reserve_exact(capacity - self.body.len());
        Ok(())
    }

    /// Takes what `compressed` inflates to, and with no input, what `inflater` inflated before and had no room for.
    fn inflate(&mut self, inflater: &mut crate::io::gzip::Inflater, compressed: &[u8]) -> Result<(), Outcome> {
        // Inflated a piece at a time, so each is budgeted before the body grows by it.
        let mut piece = [0u8; 16 * 1024];
        inflater.inflate_all(compressed, &mut piece, |bytes| self.take(bytes))
    }
}

impl From<crate::io::gzip::Corrupt> for Outcome {
    fn from(e: crate::io::gzip::Corrupt) -> Outcome {
        Outcome::Unreadable(format!("the compressed stream does not decompress: {e}"))
    }
}

/// Grows `reading` by `bytes`, or answers busy when the receiver's account has no room for them, and too large when it
/// never could.
fn budget(reading: &mut GrowingGrant, shared: &Shared, bytes: usize) -> Result<(), Outcome> {
    match reading.try_grow(bytes) {
        Err(_) => Err(Outcome::TooLarge),
        Ok(true) => Ok(()),
        Ok(false) => {
            shared.note_full();
            Err(Outcome::Busy)
        }
    }
}

async fn health(State(server): State<Arc<Server>>) -> Response {
    let ready = server.shared.ready();
    match (&server.speaks, ready) {
        (Speaks::Http(_), true) => StatusCode::OK.into_response(),
        (Speaks::Hec(_), true) => hec_answer(StatusCode::OK, Some(17), "HEC is healthy"),
        (Speaks::Hec(_), false) => retry_after(hec_answer(
            StatusCode::SERVICE_UNAVAILABLE,
            Some(18),
            "HEC is unhealthy, queues are full",
        )),
        (Speaks::Http(_) | Speaks::Otlp | Speaks::Prometheus | Speaks::Elastic, false) => server.answer(Outcome::Busy),
        (Speaks::Otlp | Speaks::Prometheus | Speaks::Elastic, true) => StatusCode::OK.into_response(),
    }
}

/// What a receiver serves: its certificate and key, and, when it names authorities, a sender's certificate required
/// to chain to one of them or be one of them. It offers no application protocol: the caller adds what it speaks.
fn server_tls(tls: &crate::io::settings::Tls, secrets: &HeldSecrets) -> Result<rustls::ServerConfig, IoError> {
    let named = |what: &str| format!("{}: {what}", tls.of);
    // Save-time validation refuses a receiver that names no certificate.
    let super::trust::Presented { chain, key, .. } = super::trust::presented(tls, secrets)?
        .ok_or_else(|| IoError::transient(named("it names no certificate for a receiver to serve")))?;
    let authorities = match tls.authorities.as_deref() {
        None => None,
        Some(pem) => Some(super::trust::certificates(&tls.of, pem, "what it trusts")?),
    };
    // A sender's own certificate, pasted among the authorities, admits that sender, as its fingerprint would.
    let mut senders = tls.senders.clone();
    let pasted = authorities.iter().flatten();
    (senders.fingerprints).extend(pasted.map(|der| Fingerprint::of(Hash::Sha256, der)));
    serving_tls(chain, key, authorities, &senders).map_err(|refused| {
        IoError::transient(match refused {
            (Some(what), e) => named(&format!("{what}: {e}")),
            (None, e) => format!("receiver: {e}"),
        })
    })
}

/// TLS that presents `chain` signed by `key` and, given `authorities` or `senders`, requires a client certificate
/// they admit (`io::senders`). A refusal names the setting that was wrong, `what it trusts` or `its certificate and
/// key`, beside why, and names none when the TLS library itself refused.
pub(crate) fn serving_tls(
    chain: Vec<rustls::pki_types::CertificateDer<'static>>,
    key: rustls::pki_types::PrivateKeyDer<'static>,
    authorities: Option<Vec<rustls::pki_types::CertificateDer<'static>>>,
    senders: &crate::io::settings::Senders,
) -> Result<rustls::ServerConfig, (Option<&'static str>, String)> {
    let provider = crate::crypto::in_use();
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| (None, e.to_string()))?;
    // Names alone admit no one, as nothing vouches for a sender; the verifier refuses every sender then.
    let builder = match authorities.is_none() && *senders == Default::default() {
        true => builder.with_no_client_auth(),
        false => builder.with_client_cert_verifier(
            super::senders::verifier(&authorities.unwrap_or_default(), senders, provider)
                .map_err(|e| (Some("what it trusts"), e))?,
        ),
    };
    builder
        .with_single_cert(chain, key)
        .map_err(|e| (Some("its certificate and key"), e.to_string()))
}

/// How long a sender has to complete its TLS handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// A sender's TLS handshake on `io`, within [`HANDSHAKE_TIMEOUT`]. When `acceptor` refuses it, the connection is
/// closed so the sender reads why. `Err` says why it failed.
async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    acceptor: &tokio_rustls::TlsAcceptor,
    io: Marked<S>,
) -> Result<tokio_rustls::server::TlsStream<Marked<S>>, String> {
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(io).into_fallible()).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err((e, mut io))) => {
            // The shutdown lingers, so the sender reads the alert the handshake sent it.
            let _ = tokio::io::AsyncWriteExt::shutdown(&mut io).await;
            Err(e.to_string())
        }
        Err(_) => Err(format!("none within {}s", HANDSHAKE_TIMEOUT.as_secs())),
    }
}

/// An HTTP server's TLS acceptor that shakes hands as a receiver that streams does ([`handshake`]).
#[derive(Clone)]
struct Handshaking(tokio_rustls::TlsAcceptor);

impl<I, S> axum_server::accept::Accept<Marked<I>, S> for Handshaking
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Send + 'static,
{
    type Stream = tokio_rustls::server::TlsStream<Marked<I>>;
    type Service = S;
    type Future = std::pin::Pin<Box<dyn Future<Output = std::io::Result<(Self::Stream, S)>> + Send>>;

    fn accept(&self, io: Marked<I>, service: S) -> Self::Future {
        let acceptor = self.0.clone();
        Box::pin(async move {
            let stream = handshake(&acceptor, io).await.map_err(std::io::Error::other)?;
            Ok((stream, service))
        })
    }
}

/// What a receiver says of the connections its limits close or refuse: each kind once, then again every
/// [`crate::logs::RELOG_EVERY`] while it goes on, so a sender that opens connections by the thousand fills no log.
struct Said {
    limits: ConnectionLimits,
    /// The worker's budget for every receiver's connections.
    budget: usize,
    closed: [crate::logs::Repeat; 4],
    refused: [crate::logs::Repeat; 3],
}

impl Said {
    fn of(open: &Arc<Mutex<Connections>>) -> Said {
        let open = open.lock();
        Said {
            limits: open.limits(),
            budget: open.budget(),
            closed: Default::default(),
            refused: Default::default(),
        }
    }

    /// Admits a connection from `peer` to `open`, logging what it closed to make room. Returns the connection's place, or
    /// why it is refused.
    fn admit(&mut self, open: &Arc<Mutex<Connections>>, peer: std::net::IpAddr) -> Result<connections::Place, Refusal> {
        let (closed, place) = Connections::admit(open, peer);
        for (gone, why) in closed {
            self.closed(gone, why);
        }
        place.map_err(|why| self.refused(peer, why))
    }

    /// Closes the connections of `open` that have idled for its idle timeout, and logs it.
    fn close_idle(&mut self, open: &Arc<Mutex<Connections>>) {
        let closed = open.lock().close_idle();
        for peer in closed {
            self.closed(peer, connections::Closed::Idle);
        }
    }

    fn closed(&mut self, peer: std::net::IpAddr, why: connections::Closed) {
        let limits = self.limits;
        let at = match why {
            connections::Closed::ForNew => 0,
            connections::Closed::ForNewFromSender => 1,
            connections::Closed::Idle => 2,
            connections::Closed::ForNewOnWorker => 3,
        };
        if !self.closed[at].due() {
            return;
        }
        let message = match why {
            connections::Closed::ForNew => format!(
                "the receiver holds its maxConnections, {}, and closed the connection idle longest for a new one",
                limits.max.unwrap_or(self.budget)
            ),
            connections::Closed::ForNewFromSender => format!(
                "the receiver holds its maxConnectionsPerSender, {}, from this sender, and closed the sender's \
                 connection idle longest for a new one",
                limits.per_sender.unwrap_or_default()
            ),
            connections::Closed::Idle => format!(
                "the receiver closed a connection that sent nothing for its idleTimeoutSecs, {}, while it waited",
                limits.idle.unwrap_or_default().as_secs()
            ),
            connections::Closed::ForNewOnWorker => format!(
                "the worker's receivers hold the {} connections its open-file limit leaves room for, and closed the \
                 connection idle longest on any of them for a new one",
                self.budget
            ),
        };
        tracing::warn!(name: "receiver_connection_closed", target: "sources", sender = %peer, "{message}");
    }

    /// Logs that a connection from `peer` was refused, and returns why.
    fn refused(&mut self, peer: std::net::IpAddr, why: connections::Refused) -> Refusal {
        let at = match why {
            connections::Refused::Full => 0,
            connections::Refused::FullFromSender => 1,
            connections::Refused::WorkerFull => 2,
        };
        let refusal = Refusal {
            why,
            limits: self.limits,
            budget: self.budget,
        };
        if self.refused[at].due() {
            tracing::warn!(name: "receiver_connection_refused", target: "sources", sender = %peer, "{refusal}");
        }
        refusal
    }
}

/// Whether a sender at `peer` may connect, or send a datagram. An empty list admits any.
/// Why a sender from `peer` was refused unread, naming it so an administrator can add it to allowFrom.
fn refused(peer: std::net::IpAddr) -> String {
    format!("refused: {peer} is not in any of the receiver's allowFrom networks")
}

pub(super) fn admits(allow_from: &[ipnetwork::IpNetwork], peer: std::net::IpAddr) -> bool {
    allow_from.is_empty() || allow_from.iter().any(|network| network.contains(peer))
}

/// Refuses the senders of `receiver`, which cannot open, rather than leave them waiting for an answer on the socket the
/// supervisor holds. [`socket`] listens on it again, and fails if another process took the port meanwhile. An OTLP port
/// that another signal's receiver serves stays open, and answers for this one ([`OtlpReceivers::not_taken`]). A UDP
/// sender waits for no answer, so its datagrams stay queued. Only Linux is known to stop a listening socket this way.
pub(crate) fn refuse_senders(receiver: &ReceiverConfig) {
    let listen = receiver.listens();
    // Held as `OtlpPort::join` holds it, so no port starts on the socket while it is stopped.
    let mut ports = otlp_ports().lock();
    if let Receiver::Otlp(signal) = &receiver.receiver {
        let (receivers, port) = ports.entry(listen.address).or_default();
        receivers.0.lock().entry(*signal).or_default();
        if port.strong_count() > 0 {
            return;
        }
    }
    if let (Transport::Tcp, Some(handed)) = (listen.transport, inherited().lock().get(&listen)) {
        let _ = handed.shutdown(std::net::Shutdown::Read);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The batch every take in these tests is, unless a test names its own.
    pub(super) const BATCH: BatchId = 1;

    use crate::io::batch_wait::SMALL_BATCH_WAIT;

    /// A plain HTTP receiver and a Prometheus one answer alike, except to a delivery (200 and 202) and to a request
    /// sent too slowly (408, and 503 with a `Retry-After`, which a Prometheus sender sends again on).
    #[test]
    fn http_and_prometheus_differ_only_in_delivered_and_late() {
        let http = server(Speaks::Http(Framing::Object), &[], 1024);
        let prometheus = server(Speaks::Prometheus, &[], 1024);
        let answered = |s: &Server, outcome| {
            let r = s.answer(outcome);
            (r.status(), r.headers().contains_key(header::RETRY_AFTER))
        };
        assert_eq!(answered(&http, Outcome::Delivered), (StatusCode::OK, false));
        assert_eq!(answered(&prometheus, Outcome::Delivered), (StatusCode::ACCEPTED, false));
        assert_eq!(answered(&http, Outcome::Late), (StatusCode::REQUEST_TIMEOUT, false));
        assert_eq!(
            answered(&prometheus, Outcome::Late),
            (StatusCode::SERVICE_UNAVAILABLE, true)
        );
        for s in [&http, &prometheus] {
            assert_eq!(answered(s, Outcome::TooLarge), (StatusCode::PAYLOAD_TOO_LARGE, false));
            assert_eq!(answered(s, Outcome::Busy), (StatusCode::SERVICE_UNAVAILABLE, true));
            assert_eq!(
                answered(s, Outcome::Refused(Token::Unknown)).0,
                StatusCode::UNAUTHORIZED
            );
        }
    }

    /// No encoding, an empty value and `identity`, in any case and with spaces around, are the bytes as they are;
    /// `gzip` in any case is gzip; any other encoding is refused, naming `what` and the encoding.
    #[test]
    fn gzip_is_named_in_any_case_and_other_encodings_are_refused() {
        for plain in [None, Some(""), Some(" identity "), Some("IDENTITY")] {
            assert!(matches!(gzip_named(plain, "a body"), Ok(false)), "{plain:?}");
        }
        assert!(matches!(gzip_named(Some("GZip"), "a body"), Ok(true)));
        let Err(Outcome::Unsupported(why)) = gzip_named(Some("br"), "a gRPC message") else {
            panic!("br was taken");
        };
        assert_eq!(why, "a gRPC message is sent as it is or as gzip, not as br");
    }

    /// A presented form is admitted when it equals any configured token, and acknowledges when a token it equals does.
    /// A form that only begins or contains a token is not admitted.
    #[test]
    fn a_token_is_admitted_by_any_match_and_acknowledges_by_its_own() {
        let tokens = [
            Admits {
                token: b"a".to_vec(),
                acknowledges: false,
            },
            Admits {
                token: b"b".to_vec(),
                acknowledges: true,
            },
        ];
        assert_eq!(admitted(&tokens, &[b"a"]), Some(false));
        assert_eq!(admitted(&tokens, &[b"x".as_slice(), b"b"]), Some(true));
        assert_eq!(admitted(&tokens, &[b"x"]), None);
        assert_eq!(admitted(&tokens, &[b"ab"]), None);
    }

    #[test]
    fn allow_from_admits_only_its_networks() {
        let allow: Vec<ipnetwork::IpNetwork> = vec!["10.0.0.0/8".parse().unwrap(), "fd00::/8".parse().unwrap()];
        assert!(admits(&allow, "10.1.2.3".parse().unwrap()));
        assert!(admits(&allow, "fd00::1".parse().unwrap()));
        assert!(!admits(&allow, "192.168.1.1".parse().unwrap()));
        assert!(!admits(&allow, "::1".parse().unwrap()));
        assert!(admits(&[], "192.168.1.1".parse().unwrap()));
    }

    /// `n` records of two bytes each, and the size of the body they are cut from.
    fn records(n: usize) -> (Cutter, usize) {
        let body: String = (0..n).map(|i| format!("r{i}\n")).collect();
        let bytes = body.len();
        (lines(body.into_bytes()), bytes)
    }

    /// A request of `body`'s lines.
    pub(super) fn lines(body: Vec<u8>) -> Cutter {
        Cutter::Framed(frame_whole(Framing::Lines, INBOX_BYTES, body).unwrap())
    }

    fn admit(shared: &Shared, (records, bytes): (Cutter, usize)) -> Admitted {
        shared.admit(records, bytes, remote(), None, true, shared.account.growing_grant())
    }

    /// `bytes` taken of `shared`'s account, as a connection takes them before it admits a request.
    pub(super) fn taken(shared: &Shared, bytes: usize) -> MemoryGrant {
        shared.account.try_take(bytes).unwrap().expect("room for them")
    }

    pub(super) fn remote() -> Arc<str> {
        Arc::from("10.0.0.1")
    }

    pub(super) fn answered(rx: &mut oneshot::Receiver<()>) -> bool {
        rx.try_recv().is_ok()
    }

    /// What a receiver's reader thread can take, and what its handlers spend admitting: requests of a thousand
    /// 275-byte lines, polled as a worker's reader polls them, with the commit map it keeps.
    #[test]
    #[ignore = "a measurement: `cargo test --profile optimized --lib receiver::tests::reader_speed -- --ignored --nocapture`"]
    fn reader_speed() {
        for waits in [true, false] {
            println!("senders wait: {waits}");
            read_at_speed(waits);
        }
    }

    fn read_at_speed(waits: bool) {
        let shared = Arc::new(Shared::default());
        let mut source = ReceiverSource {
            shared: shared.clone(),
            serving: None,
            _port: None,
        };
        let line = format!("{{\"message\":\"{}\"}}\n", "x".repeat(260));
        let body: Vec<u8> = line.repeat(1000).into_bytes();
        let (mut admitting, mut reading, mut rows) = (Duration::ZERO, Duration::ZERO, 0usize);
        for _ in 0..200 {
            let bodies: Vec<_> = (0..10).map(|_| body.clone()).collect();
            let t = Instant::now();
            for body in bodies {
                let bytes = body.len();
                let charge = shared.account.growing_grant();
                shared.admit(lines(body), bytes, remote(), None, waits, charge);
            }
            admitting += t.elapsed();
            let t = Instant::now();
            let mut polls = Vec::new();
            loop {
                let batch = crate::io::next_batch_id();
                let polled = source.poll_batch(batch, 4000, 4 << 20, Duration::ZERO).unwrap();
                if polled.is_empty() {
                    break;
                }
                polls.push(batch);
                rows += polled.len();
                std::hint::black_box(polled);
            }
            source.commit(&polls).unwrap();
            reading += t.elapsed();
        }
        let per_sec = |d: Duration| rows as f64 / d.as_secs_f64();
        println!(
            "reader {:.0} rows/s, admitting {:.0} rows/s on one thread",
            per_sec(reading),
            per_sec(admitting)
        );
    }

    /// A request is answered once every batch holding its records is done, whatever the batches before it do.
    #[test]
    fn a_request_is_answered_once_every_batch_holding_its_records_is_done() {
        let shared = Shared::default();
        let Admitted::Later(mut first) = admit(&shared, records(2)) else {
            panic!()
        };
        let Admitted::Later(mut second) = admit(&shared, records(1)) else {
            panic!()
        };
        let Admitted::Later(mut third) = admit(&shared, records(1)) else {
            panic!()
        };
        let taken = shared.take(1, 1, 1 << 20, Duration::ZERO);
        assert_eq!(taken.iter().map(|q| q.bytes().unwrap()).collect::<Vec<_>>(), [b"r0"]);
        assert_eq!(shared.take(2, 2, 1 << 20, Duration::ZERO).len(), 2);
        assert_eq!(shared.take(3, 10, 1 << 20, Duration::ZERO).len(), 1);

        shared.answer_done(&[3]);
        assert!(answered(&mut third), "answered whatever the requests before it do");
        assert!(!answered(&mut second));
        shared.answer_done(&[1]);
        assert!(!answered(&mut first), "its second record's batch is not yet done");
        shared.answer_done(&[2]);
        assert!(answered(&mut first));
        assert!(answered(&mut second));
    }

    /// A request nobody waits on was answered on receipt, so it holds nothing to answer.
    #[test]
    fn a_request_answered_on_receipt_holds_no_answer() {
        let shared = Shared::default();
        let (records, bytes) = records(2);
        assert!(matches!(
            shared.admit(records, bytes, remote(), None, false, shared.account.growing_grant()),
            Admitted::Now
        ));
        assert_eq!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).len(), 2);
        assert!(shared.state.lock().answers.is_empty());
    }

    /// A lone small request waits for more before it is handed over, so small requests make batches of many rows.
    #[test]
    fn a_lone_small_request_waits_for_a_batchs_worth() {
        let shared = Shared::default();
        // Twice: the first admit pays for first use, about as long as the wait itself.
        for _ in 0..2 {
            let sent = Instant::now();
            admit(&shared, records(1));
            assert_eq!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).len(), 1);
            let waited = sent.elapsed();
            assert!(waited >= SMALL_BATCH_WAIT, "handed over after {waited:?}");
        }
    }

    /// How long a test waits for a wake it expects.
    const WAKE_WITHIN: Duration = Duration::from_secs(5);

    /// A filler of `shared`, and the channel each wake it gets sends its time on.
    fn filler(shared: &Arc<Shared>) -> (Filler, std::sync::mpsc::Receiver<Instant>) {
        use crate::io::Fill;
        let fill = Filler {
            shared: Arc::downgrade(shared),
        };
        let (woke, wakes) = std::sync::mpsc::channel();
        fill.wake_with(Box::new(move || {
            let _ = woke.send(Instant::now());
        }));
        (fill, wakes)
    }

    /// A lone small request is filled once its batch wait ends, and the fillers are woken then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_lone_small_request_wakes_its_fillers_once_its_batch_wait_ends() {
        use crate::io::Fill;
        let shared = Arc::new(Shared::default());
        let (fill, wakes) = filler(&shared);
        let sent = Instant::now();
        admit(&shared, records(1));
        let early = fill.fill(BATCH, 10, 1 << 20).records;
        assert!(
            early.is_empty() || sent.elapsed() >= SMALL_BATCH_WAIT,
            "taken before its wait ended"
        );
        let woken = wakes.recv_timeout(WAKE_WITHIN).expect("woken once the wait ends");
        assert!(woken - sent >= SMALL_BATCH_WAIT, "woken after {:?}", woken - sent);
        assert_eq!(early.len() + fill.fill(BATCH, 10, 1 << 20).records.len(), 1);
    }

    /// A request that makes a batch's worth wakes the fillers at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_batchs_worth_wakes_the_fillers_at_once() {
        use crate::io::Fill;
        let shared = Arc::new(Shared::default());
        let (fill, wakes) = filler(&shared);
        let line = format!("{}\n", "x".repeat(1000));
        let body = line.repeat(crate::worker::LEAST_BATCH_BYTES / 1000 + 1).into_bytes();
        let bytes = body.len();
        admit(&shared, (lines(body), bytes));
        assert!(wakes.try_recv().is_ok(), "woken as it arrived");
        assert!(!fill.fill(BATCH, 1, 1 << 20).records.is_empty());
    }

    /// A blocked receiver fills nothing, and its release wakes the fillers for what it held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_blocked_receiver_fills_nothing_and_its_release_wakes_the_fillers() {
        use crate::io::Fill;
        let shared = Arc::new(Shared::default());
        let mut source = ReceiverSource {
            shared: shared.clone(),
            serving: None,
            _port: None,
        };
        let (fill, wakes) = filler(&shared);
        admit(&shared, records(1));
        wakes.recv_timeout(WAKE_WITHIN).expect("woken once the wait ends");
        source.block().unwrap();
        assert!(fill.fill(BATCH, 10, 1 << 20).records.is_empty(), "blocked");
        source.release().unwrap();
        assert!(wakes.try_recv().is_ok(), "the release wakes the fillers");
        assert_eq!(fill.fill(BATCH, 10, 1 << 20).records.len(), 1);
    }

    /// A stopping receiver takes nothing new, hands over what it holds, and answers its senders once that lands.
    #[test]
    fn a_stopping_receiver_refuses_new_requests_and_hands_over_the_rest() {
        let shared = Shared::default();
        let Admitted::Later(mut held) = admit(&shared, records(2)) else {
            panic!()
        };
        assert!(shared.stop_taking(), "it still holds a request");
        assert!(matches!(admit(&shared, records(1)), Admitted::Busy));
        assert_eq!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).len(), 2);
        assert!(!shared.stop_taking(), "it has handed everything over");
        shared.answer_done(&[BATCH]);
        assert!(answered(&mut held));
    }

    /// A request taken over several polls is answered only once its last record is delivered, and is counted until
    /// then.
    #[test]
    fn a_request_taken_over_several_polls_is_answered_after_its_last_record() {
        let shared = Shared::default();
        let Admitted::Later(mut held) = admit(&shared, records(3)) else {
            panic!()
        };
        let queued = shared.state.lock().queued_bytes;
        assert_eq!(shared.take(1, 2, 1 << 20, Duration::ZERO).len(), 2);
        assert_eq!(
            shared.state.lock().queued_bytes,
            queued,
            "its body is held until its last record is taken"
        );
        shared.answer_done(&[1]);
        assert!(!answered(&mut held));
        let last = shared.take(2, 10, 1 << 20, Duration::ZERO);
        assert_eq!(last.iter().map(|q| q.bytes().unwrap()).collect::<Vec<_>>(), [b"r2"]);
        assert_eq!(shared.state.lock().queued_bytes, 0);
        shared.answer_done(&[2]);
        assert!(answered(&mut held));
    }

    /// Each raw line carries its own copy of what the query files it under, so a poll counts the copies.
    #[test]
    fn a_poll_counts_what_each_record_is_filed_under() {
        let shared = Shared::default();
        let filed = vec![("host", vec![b'h'; 1000])];
        let lines = frame_whole(Framing::Lines, INBOX_BYTES, b"a\nb\nc\n".to_vec()).unwrap();
        assert!(matches!(
            shared.admit(
                Cutter::Filed(lines, Arc::new(filed)),
                6,
                remote(),
                None,
                true,
                shared.account.growing_grant()
            ),
            Admitted::Later(_)
        ));
        assert_eq!(shared.take(BATCH, 10, 2000, Duration::ZERO).len(), 1);
    }

    /// The lines of one request share what its query files them under, so the inbox holds it once.
    #[test]
    fn an_inbox_holds_what_a_requests_lines_share_once() {
        let shared = Shared::default();
        let filed = vec![("host", vec![b'h'; 1000])];
        let lines = frame_whole(Framing::Lines, INBOX_BYTES, b"a\nb\nc\n".to_vec()).unwrap();
        let charge = shared.account.growing_grant();
        assert!(matches!(
            shared.admit(Cutter::Filed(lines, Arc::new(filed)), 6, remote(), None, true, charge),
            Admitted::Later(_)
        ));
        // The filed host is held once, beside the column of its three lines: three copies would be 3,000 bytes.
        let queued = shared.state.lock().queued_bytes;
        assert!(queued < 2000, "{queued}");
    }

    #[test]
    fn an_empty_request_is_answered_at_once() {
        assert!(matches!(admit(&Shared::default(), records(0)), Admitted::Now));
    }

    #[test]
    fn a_full_inbox_answers_busy_and_takes_one_again_once_drained() {
        let big = || {
            let framed = frame_whole(Framing::Object, INBOX_BYTES, vec![b'x'; INBOX_BYTES / 2]).unwrap();
            (Cutter::Framed(framed), INBOX_BYTES / 2)
        };
        // An inbox with room for one big request: the request is charged its column's allocation.
        let probe = Shared::default();
        assert!(matches!(admit(&probe, big()), Admitted::Later(_)));
        let shared = Shared::new(MemoryBank::new(probe.account.held()).open(0));
        assert!(matches!(admit(&shared, big()), Admitted::Later(_)));
        assert!(matches!(admit(&shared, records(1)), Admitted::Busy));
        assert_eq!(
            shared.take(BATCH, 10, 1, Duration::ZERO).len(),
            1,
            "one record comes back whatever its size"
        );
        assert!(matches!(admit(&shared, records(1)), Admitted::Later(_)));
    }

    /// A request whose records hold more than the receiver's reserve and everything it may borrow from its bank could
    /// never be taken, so its sender is told it is too large, not to send it again; one that fits in the reserve and
    /// what it may borrow is taken.
    #[test]
    fn a_request_that_could_never_fit_is_too_large() {
        let blank = |n: usize| (lines(vec![b'\n'; n]), n);
        let shared = Shared::new(MemoryBank::new(64 * 1024).open(1024));
        assert!(matches!(admit(&shared, blank(4096)), Admitted::Later(_)));
        assert!(matches!(admit(&shared, blank(64 * 1024)), Admitted::TooLarge));
    }

    /// A receiver that a down destination blocks gives back what it borrowed once a receiver that is not blocked is
    /// refused room, though neither ever makes a claim.
    #[test]
    fn a_receiver_that_is_down_gives_back_what_another_receiver_is_refused() {
        const BANK: usize = 1 << 20;
        let bank = MemoryBank::new(BANK);
        let (down, healthy) = (Shared::new(bank.open(0)), Shared::new(bank.open(0)));
        let mut charge = down.account.growing_grant();
        assert!(charge.try_grow(BANK).unwrap());
        let (records, _) = records(1);
        let admitted = down.admit(records, BANK, remote(), None, false, charge);
        assert!(matches!(admitted, Admitted::Now));
        down.account.went_down_long_ago();
        assert!(!down.account.wanted(true), "nobody was refused");
        let mut reading = healthy.account.growing_grant();
        assert!(!reading.try_grow(BANK / 2).unwrap());
        assert!(!healthy.account.wanted(false));
        assert!(down.account.wanted(true));
        assert_eq!(down.give_back(), 1, "its sender was answered on receipt");
        assert!(reading.try_grow(BANK / 2).unwrap());
    }

    /// A copy the bank has no spare room for is dropped. A receiver that is down is not made to give back what it queued
    /// for it.
    #[test]
    fn copies_never_make_another_receiver_give_back_its_queue() {
        const LENT: usize = 1 << 20;
        let bank = MemoryBank::new(LENT + (1 << 16));
        let (down, healthy) = (Shared::new(bank.open(0)), Shared::new(bank.open(1 << 16)));
        let borrowed = down.account.try_take(LENT).unwrap().expect("the bank lends it");
        assert!(borrowed.borrows());
        down.account.went_down_long_ago();
        admit_answered(&healthy, records(1));
        assert_eq!(healthy.take(BATCH, 9, usize::MAX, Duration::ZERO).len(), 1);
        assert!(healthy.state.lock().receipts.is_empty(), "it had no room");
        assert!(!down.account.wanted(true));
    }

    /// A receiver's grant takes the receiver's reserve first while no other grant holds it; the others borrow from its
    /// bank.
    #[test]
    fn a_receiver_takes_its_reserve_then_borrows_from_its_bank() {
        let bank = MemoryBank::new(16);
        let shared = Shared::new(bank.open(6));
        let mut first = shared.account.growing_grant();
        assert!(first.try_grow(4).unwrap());
        assert_eq!(bank.borrowed(), 0, "all of it from the reserve");
        let mut second = shared.account.growing_grant();
        assert!(second.try_grow(6).unwrap());
        let mut third = shared.account.growing_grant();
        assert!(third.try_grow(4).unwrap());
        assert_eq!(bank.borrowed(), 10, "the reserve is held, so these borrowed");
        let mut fourth = shared.account.growing_grant();
        assert!(
            !fourth.try_grow(1).unwrap(),
            "nothing more may be borrowed, and another grant holds the reserve"
        );
        drop(first);
        assert!(fourth.try_grow(1).unwrap(), "the reserve was let go");
        drop(second);
        drop(third);
        drop(fourth);
        assert_eq!(bank.borrowed(), 0);
        assert_eq!(shared.account.held(), 0);
        assert!(
            shared.account.growing_grant().try_grow(17).is_err(),
            "more than its reserve and all it may borrow"
        );
    }

    #[test]
    fn a_blocked_receiver_supplies_nothing_and_takes_nothing() {
        let shared = Shared::default();
        assert!(matches!(admit(&shared, records(1)), Admitted::Later(_)));
        shared.state.lock().blocked = true;
        assert!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).is_empty());
        assert!(matches!(admit(&shared, records(1)), Admitted::Busy));
        shared.state.lock().blocked = false;
        assert_eq!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).len(), 1);
    }

    /// A blocked receiver shows copies of the records it keeps, up to a batch's rows, and still hands over each.
    #[test]
    fn a_blocked_receiver_shows_what_it_holds_and_keeps_it() {
        let shared = Arc::new(Shared::default());
        let mut source = ReceiverSource {
            shared: shared.clone(),
            serving: None,
            _port: None,
        };
        assert!(matches!(admit(&shared, records(3)), Admitted::Later(_)));
        assert_eq!(shared.take(BATCH, 1, 1 << 20, Duration::ZERO).len(), 1);
        assert!(matches!(admit(&shared, records(2)), Admitted::Later(_)));
        source.block().unwrap();
        let raws = |records: Vec<SourceRecord>| -> Vec<String> {
            (records.iter())
                .map(|r| String::from_utf8(r.bytes().unwrap().to_vec()).unwrap())
                .collect()
        };
        assert_eq!(raws(source.held(10)), ["r1", "r2", "r0", "r1"]);
        assert_eq!(raws(source.held(3)), ["r1", "r2", "r0"]);
        source.release().unwrap();
        assert_eq!(
            raws(shared.take(BATCH, 10, 1 << 20, Duration::ZERO)),
            ["r1", "r2", "r0", "r1"]
        );
    }

    #[test]
    fn closing_answers_every_held_request_busy() {
        let shared = Shared::default();
        let Admitted::Later(mut held) = admit(&shared, records(1)) else {
            panic!()
        };
        shared.close();
        assert!(matches!(held.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
        assert!(matches!(admit(&shared, records(1)), Admitted::Busy));
    }

    #[test]
    fn a_poll_stops_at_its_row_and_byte_bounds() {
        let shared = Shared::default();
        assert!(matches!(admit(&shared, records(5)), Admitted::Later(_)));
        let first = shared.take(BATCH, 2, 1 << 20, Duration::ZERO);
        assert_eq!(first.len(), 2);
        assert_eq!(
            shared.take(BATCH, 10, 2 * first[0].size(), Duration::ZERO).len(),
            2,
            "two records' worth"
        );
        assert_eq!(shared.take(BATCH, 10, 1 << 20, Duration::ZERO).len(), 1);
        assert_eq!(shared.state.lock().queued_bytes, 0);
    }

    #[test]
    fn a_body_splits_as_its_receiver_reads_it() {
        let split = |framing: Framing, body: &[u8]| {
            frame_whole(framing, INBOX_BYTES, body.to_vec()).map(|framed| framed.payloads())
        };
        let lines = split(Framing::Lines, b"a\r\nb\n\nc").unwrap();
        assert_eq!(lines, [b"a".to_vec(), b"b".to_vec(), b"".to_vec(), b"c".to_vec()]);
        let whole = split(Framing::Object, b"{\"a\":1}").unwrap();
        assert_eq!(whole, [b"{\"a\":1}".to_vec()]);
    }

    /// A body takes from the receiver's account what it sent, not what it may send, and keeps it until it is let go.
    #[tokio::test]
    async fn a_body_takes_the_budget_its_bytes_need() {
        let server = server(Speaks::Http(Framing::Object), &[], 10);
        let body = |n: usize| axum::body::Body::from(vec![b'x'; n]);

        let (first, held) = read_body(body(8), None, &server).await.ok().unwrap();
        assert_eq!(
            (first.len(), first.capacity()),
            (8, 8),
            "a declared length is the room it takes"
        );
        assert_eq!(server.shared.account.held(), 8);
        let busy = read_body(body(8), None, &server).await.err().unwrap();
        assert!(matches!(busy, Outcome::Busy));
        drop(held);
        assert_eq!(server.shared.account.held(), 0);

        let large = read_body(body(1025), None, &server).await.err().unwrap();
        assert!(matches!(large, Outcome::TooLarge));
        assert_eq!(
            server.shared.account.held(),
            0,
            "a refused body gives back what it took"
        );
    }

    /// A body of no declared length, taken in pieces, is charged for the room it grows to, which is more than its
    /// bytes, and is refused when that room does not fit.
    #[tokio::test]
    async fn a_body_holds_the_room_it_grows_to() {
        let server = server(Speaks::Http(Framing::Object), &[], 14);
        let chunked = |sizes: &[usize]| {
            let pieces: Vec<Result<Vec<u8>, std::io::Error>> = sizes.iter().map(|&n| Ok(vec![b'x'; n])).collect();
            axum::body::Body::from_stream(futures_util::stream::iter(pieces))
        };

        let (body, held) = read_body(chunked(&[3, 3, 3]), None, &server).await.ok().unwrap();
        assert_eq!(
            (body.len(), body.capacity()),
            (9, 12),
            "it doubles as its chunks arrive"
        );
        assert_eq!(server.shared.account.held(), 12);
        let busy = read_body(chunked(&[3]), None, &server).await.err().unwrap();
        assert!(matches!(busy, Outcome::Busy), "2 bytes are left, and it needs 3");
        drop(held);
        assert_eq!(server.shared.account.held(), 0);
    }

    /// A body framed whole is held twice while it is framed, as its own bytes and as its records' copy of them, so a
    /// body that fits the receiver once but not twice is too large.
    #[tokio::test]
    async fn a_body_framed_whole_holds_its_copy_too() {
        let posted = |ceiling: usize| async move {
            let server = Arc::new(Server {
                answer_after_delivery: false,
                ..server(Speaks::Http(Framing::Object), &["t"], ceiling)
            });
            let peer = SocketAddr::from(([127, 0, 0, 1], 1));
            let body = axum::body::Body::from(vec![b'x'; 1000]);
            receive(State(server), ConnectInfo(peer), with("Bearer t"), body)
                .await
                .status()
        };
        assert_eq!(
            posted(1999).await,
            StatusCode::PAYLOAD_TOO_LARGE,
            "1000 bytes and their copy need 2000"
        );
        assert_eq!(posted(2000).await, StatusCode::OK);
    }

    /// Documents filed under the index a path names hold it once, as one value for the whole request.
    #[test]
    fn documents_under_a_path_index_hold_it_once() {
        let defaults = elastic_receiver::Defaults {
            index: Some("logs".to_string()),
            pipeline: None,
        };
        let body = b"{\"index\":{}}\n{}\n".repeat(3);
        let filter = elastic_receiver::Filter::of(None);
        let (documents, _) = elastic_receiver::read(body, defaults, &filter, |_| Ok::<_, Box<Response>>(())).unwrap();
        let (mut rows, _) = cut(Cutter::Documents(documents), "peer").unwrap();
        let record = rows.take();
        let index = &record.chunk.source_column("__source.index").unwrap().column;
        assert_eq!(index.len(), 3);
        assert!(index.constant_value().is_some(), "{index:?}");
    }

    /// A gzip body is inflated whole, and what it inflates to is held to the request's limit and takes its budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_gzip_body_is_inflated_within_its_limits() {
        use std::io::Write;
        let gzip = |bytes: &[u8]| {
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(bytes).unwrap();
            axum::body::Body::from(encoder.finish().unwrap())
        };
        let server = server(Speaks::Http(Framing::Object), &[], INBOX_BYTES);
        let (inflated, held) = read_body(gzip(b"a\nb\n"), Some("gzip"), &server).await.ok().unwrap();
        assert_eq!(inflated, b"a\nb\n");
        assert!(server.shared.account.held() > 0);
        drop(held);

        let bomb = read_body(gzip(&[0; 2048]), Some("gzip"), &server).await.err().unwrap();
        assert!(matches!(bomb, Outcome::TooLarge), "it inflates past maxRequestBytes");
        let garbage = axum::body::Body::from(b"not gzip".to_vec());
        assert!(matches!(
            read_body(garbage, Some("gzip"), &server).await.err().unwrap(),
            Outcome::Unreadable(_)
        ));
        let br = axum::body::Body::from(b"x".to_vec());
        assert!(matches!(
            read_body(br, Some("br"), &server).await.err().unwrap(),
            Outcome::Unsupported(_)
        ));
        assert_eq!(server.shared.account.held(), 0);

        let whole = {
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(b"one\ntwo\nthree\n").unwrap();
            encoder.finish().unwrap()
        };
        let pieces: Vec<Result<Vec<u8>, std::io::Error>> = whole.chunks(3).map(|c| Ok(c.to_vec())).collect();
        let chunked = axum::body::Body::from_stream(futures_util::stream::iter(pieces));
        let (inflated, held) = read_body(chunked, Some("gzip"), &server).await.ok().unwrap();
        assert_eq!(inflated, b"one\ntwo\nthree\n", "it inflates as its chunks arrive");
        assert_eq!(held.bytes(), inflated.capacity(), "it holds the room the body takes");
        drop(held);
        let cut = axum::body::Body::from(whole[..whole.len() / 2].to_vec());
        assert!(matches!(
            read_body(cut, Some("gzip"), &server).await.err().unwrap(),
            Outcome::Unreadable(_)
        ));

        // What it inflates to, and the inflater's state while it inflates, is all the budget it needs.
        let state = crate::io::gzip::INFLATE_STATE_BYTES;
        let short = super::tests::server(Speaks::Http(Framing::Object), &[], 999 + state);
        assert!(read_body(gzip(&[0; 1000]), Some("gzip"), &short).await.is_err());
        let tight = super::tests::server(Speaks::Http(Framing::Object), &[], 1000 + state);
        let (inflated, held) = read_body(gzip(&[0; 1000]), Some("gzip"), &tight).await.ok().unwrap();
        assert_eq!(inflated.len(), 1000);
        assert_eq!(
            tight.shared.account.held(),
            1000,
            "the state is given back once the body is whole"
        );
        drop(held);
    }

    /// A server whose receiver holds at most `ceiling`.
    pub(super) fn server(speaks: Speaks, tokens: &[&str], ceiling: usize) -> Server {
        let shared = Shared::new(MemoryBank::new(ceiling).open(0));
        Server {
            shared: Arc::new(shared),
            speaks,
            tokens: tokens
                .iter()
                .map(|t| Admits {
                    token: t.as_bytes().to_vec(),
                    acknowledges: false,
                })
                .collect(),
            max_request_bytes: 1024,
            answer_after_delivery: true,
        }
    }

    pub(super) fn with(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn only_a_listed_token_is_admitted() {
        let http = server(Speaks::Http(Framing::Object), &["one", "two"], INBOX_BYTES);
        let admitted = Token::Admitted { acknowledges: false };
        assert_eq!(http.token(&with("Bearer two")), admitted);
        assert_eq!(
            http.token(&with("bearer two")),
            admitted,
            "a scheme is matched regardless of case"
        );
        assert_eq!(http.token(&with("Bearer three")), Token::Unknown);
        assert_eq!(http.token(&with("Basic two")), Token::Malformed);
        assert_eq!(http.token(&HeaderMap::new()), Token::Missing);
    }

    /// A refusal is read from the answer every protocol gives, gRPC's status included; a delivery is no refusal.
    #[test]
    fn a_refusal_is_named_from_its_answer() {
        let hec = server(Speaks::Hec(BTreeMap::new()), &["one"], INBOX_BYTES);
        assert_eq!(refusal(&hec.answer(Outcome::Delivered)), None);
        assert_eq!(refusal(&hec.answer(Outcome::Refused(Token::Unknown))), Some("token"));
        assert_eq!(refusal(&hec.answer(Outcome::TooLarge)), Some("too_large"));
        assert_eq!(refusal(&hec.answer(Outcome::Busy)), Some("busy"));
        assert_eq!(refusal(&hec_refused(hec::Invalid::NO_DATA)), Some("unreadable"));
        assert_eq!(refusal(&grpc_answer(0, "", Some(Vec::new()))), None);
        assert_eq!(refusal(&grpc_answer(16, "no token", None)), Some("token"));
        assert_eq!(refusal(&grpc_answer(14, "busy", None)), Some("busy"));
    }

    /// Whether the receiver closes `sender`'s connection within `within`. It reads and discards any answer the receiver
    /// sends first.
    pub(super) async fn closed(sender: &mut tokio::net::TcpStream, within: Duration) -> bool {
        use tokio::io::AsyncReadExt;
        let mut read = [0; 16];
        let ends = async { while let Ok(1..) = sender.read(&mut read).await {} };
        tokio::time::timeout(within, ends).await.is_ok()
    }

    /// An HTTP server holds its connections to its limits as a receiver that streams does. Its idle timeout closes a
    /// keep-alive connection that hyper waits on for its next request, and never one whose request it is answering.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_http_server_holds_its_connections_to_its_limits() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let limits = ConnectionLimits {
            max: Some(1),
            per_sender: None,
            idle: Some(Duration::from_secs(1)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let at = listener.local_addr().unwrap();
        let router = axum::Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .route(
                "/slow",
                axum::routing::get(|| async {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    "ok"
                }),
            );
        let _handle = serve_router(listener, None, router, at, "a test", None, limits).unwrap();
        let asks = async |sender: &mut tokio::net::TcpStream, path: &str| {
            let request = format!("GET {path} HTTP/1.1\r\nhost: test\r\n\r\n");
            sender.write_all(request.as_bytes()).await.unwrap();
            let mut answer = [0; 512];
            let n = sender.read(&mut answer).await.unwrap();
            String::from_utf8_lossy(&answer[..n]).into_owned()
        };
        let mut held = tokio::net::TcpStream::connect(at).await.unwrap();
        assert!(asks(&mut held, "/").await.starts_with("HTTP/1.1 200"));
        let mut refused = tokio::net::TcpStream::connect(at).await.unwrap();
        // Well within the idle timeout, so only the cap could close it.
        assert!(
            closed(&mut refused, Duration::from_millis(300)).await,
            "a connection past the cap is closed"
        );
        assert!(
            closed(&mut held, Duration::from_secs(5)).await,
            "a keep-alive connection idle 1 second is closed"
        );
        let mut next = tokio::net::TcpStream::connect(at).await.unwrap();
        assert!(
            asks(&mut next, "/slow").await.starts_with("HTTP/1.1 200"),
            "a connection whose request is answered after its idle timeout is kept"
        );
    }

    /// An HTTP server with no idle timeout still closes a connection that never sends a request.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_http_server_closes_a_connection_that_sends_nothing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let at = listener.local_addr().unwrap();
        let limits = ConnectionLimits {
            max: None,
            per_sender: None,
            idle: None,
        };
        let _handle = serve_router(listener, None, axum::Router::new(), at, "a test", None, limits).unwrap();
        let mut silent = tokio::net::TcpStream::connect(at).await.unwrap();
        assert!(closed(&mut silent, HEADER_READ + Duration::from_secs(10)).await);
    }

    /// What the source says it holds is what its takers hold: a charge's bytes while it is taken, none once given
    /// back.
    #[test]
    fn a_receiver_holds_what_its_charges_take() {
        let shared = Arc::new(Shared::new(MemoryBank::new(0).open(1024)));
        let source = ReceiverSource {
            shared: shared.clone(),
            serving: None,
            _port: None,
        };
        assert_eq!(source.held_bytes(), Some(0));
        let mut charge = shared.account.growing_grant();
        assert!(charge.try_grow(300).unwrap());
        assert_eq!(source.held_bytes(), Some(300));
        assert!(resize(&mut charge, 100).unwrap());
        assert_eq!(source.held_bytes(), Some(100));
        drop(charge);
        assert_eq!(source.held_bytes(), Some(0));
    }

    /// An HTTP receiver whose requests are up to `max_request_bytes`.
    pub(super) fn http_config(max_request_bytes: usize) -> ReceiverConfig {
        ReceiverConfig {
            receiver: Receiver::Http(crate::io::settings::HttpReceiverConfig {
                path: "/".into(),
                framing: Framing::Object,
            }),
            listen: "127.0.0.1:0".parse().unwrap(),
            tokens: Vec::new(),
            max_request_bytes,
            answer_after_delivery: false,
            connections: ConnectionLimits::default(),
        }
    }

    #[test]
    fn a_receiver_keeps_at_most_the_inbox() {
        let inflate = crate::io::gzip::INFLATE_STATE_BYTES;
        let small = http_config(1 << 20);
        assert_eq!(reserve(&small), (1 << 20) + inflate);
        let large = http_config(4 * INBOX_BYTES);
        assert_eq!(reserve(&large), INBOX_BYTES + inflate);
    }

    /// A HEC receiver whose senders ask after their `ackId`s also keeps room for the most those IDs hold.
    #[test]
    fn a_hec_receiver_that_acknowledges_keeps_room_for_its_ids() {
        let hec = |acknowledging: &[&str]| ReceiverConfig {
            receiver: Receiver::Hec(crate::io::settings::HecReceiverConfig {
                acknowledging: acknowledging.iter().map(|t| t.to_string()).collect(),
                sourcetypes: BTreeMap::new(),
            }),
            ..http_config(1 << 20)
        };
        assert_eq!(reserve(&hec(&["acks"])), reserve(&hec(&[])) + hec::ACKS_HELD);
        let opened = |config: &ReceiverConfig| {
            Shared::opened(config, &MemoryBank::new(reserve(config)), Saved::new("".as_ref(), "r"))
        };
        let acks = opened(&hec(&["acks"]));
        assert_eq!(
            acks.acks.bytes(),
            hec::ACKS_HELD,
            "the receiver does not hold its ackIds' room from the start"
        );
        assert_eq!(
            acks.account.most(),
            reserve(&hec(&[])),
            "requests do not keep the reserve they had"
        );
        assert_eq!(opened(&hec(&[])).acks.bytes(), 0);
    }

    /// Admits `records` from a sender answered on receipt.
    fn admit_answered(shared: &Shared, (records, bytes): (Cutter, usize)) {
        let charge = shared.account.growing_grant();
        assert!(matches!(
            shared.admit(records, bytes, remote(), None, false, charge),
            Admitted::Now
        ));
    }

    /// For batches given up, the senders that wait are answered busy, and only the records nobody waits on are lost. What
    /// the inbox still has of a request answered busy goes too, since its sender sends it whole again.
    #[test]
    fn batches_given_up_lose_only_the_records_no_sender_waits_on() {
        let shared = Shared::default();
        let take = |batch, rows| shared.take(batch, rows, usize::MAX, Duration::from_secs(5));
        let Admitted::Later(mut waits) = admit(&shared, records(3)) else {
            panic!("its sender waits");
        };
        admit_answered(&shared, records(2));
        assert_eq!(take(1, 2).len(), 2, "part of the first request");
        assert_eq!(shared.give_up(&[(1, 2)]), 0, "its sender sends it again");
        assert_eq!(waits.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        assert_eq!(take(2, 10).len(), 2, "only the second request is left");
        assert_eq!(shared.give_up(&[(2, 2)]), 2);
        assert_eq!(shared.give_up(&[(2, 2)]), 0, "lost once");
        admit_answered(&shared, records(1));
        take(3, 10);
        shared.answer_done(&[3]);
        assert_eq!(shared.give_up(&[(3, 1)]), 0, "delivered");
        assert_eq!(shared.account.held(), 0);
    }

    /// Of what a receiver gives back, only the records no sender waits on are lost.
    #[test]
    fn a_receiver_that_gives_back_loses_only_the_records_no_sender_waits_on() {
        let shared = Shared::default();
        let Admitted::Later(mut waits) = admit(&shared, records(3)) else {
            panic!("its sender waits");
        };
        admit_answered(&shared, records(2));
        assert_eq!(shared.give_back(), 2);
        assert_eq!(waits.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        assert_eq!(shared.account.held(), 0);
        assert_eq!(shared.state.lock().queued_bytes, 0);
    }

    /// A receiver keeps the requests its reserve holds, whoever waits: only what it borrowed is another's to use.
    #[test]
    fn a_receiver_keeps_what_its_reserve_holds() {
        let alone = Shared::default();
        // The second's size: a thread's first chunk has no earlier one to size its room by.
        for _ in 0..2 {
            admit_answered(&alone, records(2));
        }
        let one = alone.state.lock().queued[1].bytes.bytes();
        let shared = Shared::new(MemoryBank::new(INBOX_BYTES).open(4 * one));
        for _ in 0..5 {
            admit_answered(&shared, records(2));
        }
        assert_eq!(shared.give_back(), 2, "the one request that borrowed");
        assert_eq!(shared.account.held(), 4 * one);
        assert_eq!(shared.state.lock().queued.len(), 4);
    }

    /// A batch given up in part loses only that part, and a later part adds to it.
    #[test]
    fn a_batch_given_up_in_part_loses_no_more_than_that_part() {
        let shared = Shared::default();
        admit_answered(&shared, records(5));
        assert_eq!(shared.take(1, 5, usize::MAX, Duration::from_secs(5)).len(), 5);
        assert_eq!(shared.give_up(&[(1, 1)]), 1);
        assert_eq!(shared.give_up(&[(1, 3), (1, 3)]), 4, "never more than it had");
        shared.answer_done(&[1]);
        assert!(shared.state.lock().unanswered.is_empty());
    }
}
