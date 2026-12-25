//! What bounds a connection to the leader while it waits on its client.
//!
//! A client holds a connection, and with it a task and a descriptor, from its TLS handshake until the server
//! closes it. The handshake itself is bounded by the acceptor. After it, only the timeouts set here bound the wait for
//! a request, and `BODY_IDLE` in `leader::api` bounds each pause in its body. [`Lingering`] bounds the wait for the
//! client to close. An idle HTTP/2 connection is pinged only when told how often. Without these, a client that sends
//! nothing is kept until the leader stops. At the process's descriptor limit, accepts fail: workers' heartbeats are
//! refused and nobody can sign in.

use std::net::SocketAddr;
use std::time::Duration;

use axum_server::Server;
use axum_server::accept::Accept;
use tokio::net::TcpStream;

use crate::io::connections::Lingering;

/// How often an HTTP/2 connection with nothing in flight is pinged.
const H2_PING: Duration = Duration::from_secs(30);

/// How long a ping may go unanswered before its connection is closed.
const H2_PING_TIMEOUT: Duration = Duration::from_secs(20);

/// `server`, bounded so that a client has `headers` to send its first request. Between requests, HTTP/1 has the same
/// limit, and HTTP/2 pings drop only a client that stops answering.
///
/// A connection lingers when it closes, so a client reads the answer to a request refused before its body was read.
pub fn bound<A>(server: Server<SocketAddr, A>, headers: Duration) -> Server<SocketAddr, Lingers<A>> {
    let mut server = crate::io::receiver::bound_wait(server.map(Lingers), headers);
    server
        .http_builder()
        .http2()
        .keep_alive_interval(H2_PING)
        .keep_alive_timeout(H2_PING_TIMEOUT);
    server
}

/// An HTTP server's acceptor that wraps each connection in [`Lingering`] before the inner acceptor gets it.
#[derive(Clone)]
pub struct Lingers<A>(A);

impl<A: Accept<Lingering<TcpStream>, S>, S> Accept<TcpStream, S> for Lingers<A> {
    type Stream = A::Stream;
    type Service = A::Service;
    type Future = A::Future;

    fn accept(&self, stream: TcpStream, service: S) -> Self::Future {
        self.0.accept(Lingering::new(stream), service)
    }
}
