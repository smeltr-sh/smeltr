//! Receivers that read a TCP connection or UDP datagrams rather than HTTP requests.

use super::super::raw::{Tapped, offer_closed};
use super::*;

/// How many bytes one read takes on a connection of a streaming receiver.
pub(in super::super) const READ_STEP: usize = 64 * 1024;

/// Serves `config`'s address as a receiver that streams: `handle` takes each connection, after `tls` where
/// it serves any, from a peer in `allow_from`; an empty `allow_from` admits every peer.
pub(super) fn open_streams<H, F>(
    config: &ReceiverConfig,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    shared: Arc<Shared>,
    allow_from: Vec<ipnetwork::IpNetwork>,
    handle: H,
) -> Result<Box<dyn Source>, IoError>
where
    H: Fn(Connection) -> F + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let runtime = receiver_runtime()?;
    let listener = TcpListener::from(bound(config.listens())?);
    let tls = match tls {
        Some(tls) => Some(server_tls(tls, secrets)?),
        None => None,
    };
    // `from_std` registers the socket with the runtime it is called in.
    let listener = {
        let _entered = runtime.enter();
        tokio::net::TcpListener::from_std(listener)
    }
    .map_err(|e| IoError::transient(format!("receiver could not serve {}: {e}", config.listen)))?;
    let task = runtime
        .spawn(serve_streams(listener, allow_from, config.connections, tls, shared.clone(), handle).in_current_span());
    Ok(Box::new(ReceiverSource {
        shared,
        serving: Some(Serving::Task(task)),
        _port: None,
    }))
}

/// Serves `config`'s address for a capture of it as sent, and nothing else: each connection is read to its end, after
/// TLS where `config` serves it, and each datagram taken, every read offered to the tap the caller attaches
/// (`Source::tap_raw`). Nothing is answered and nothing becomes a record: a sender that heard success would drop what
/// it sent, and this delivers nothing.
///
/// Binds the address afresh rather than taking a socket the supervisor handed over, so a port a deployment's receiver
/// holds is refused rather than split between the two.
pub fn open_raw(config: &ReceiverConfig, tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<Box<dyn Source>, IoError> {
    let listen = config.listens();
    let unserved = |e: std::io::Error| {
        IoError::transient(format!(
            "could not listen on {}: {e}. A receiver this worker runs may hold the port",
            named(listen)
        ))
    };
    let socket = bind_alone(listen).map_err(unserved)?;
    socket.set_nonblocking(true).map_err(unserved)?;
    let shared = Arc::new(Shared::default());
    let runtime = receiver_runtime()?;
    // `from_std` registers the socket with the runtime it is called in.
    let _entered = runtime.enter();
    let allow_from = match &config.receiver {
        Receiver::Socket(socket) => socket.allow_from.clone(),
        Receiver::Http(_)
        | Receiver::Hec(_)
        | Receiver::Otlp(_)
        | Receiver::Prometheus
        | Receiver::S2s(_)
        | Receiver::Elastic => Vec::new(),
    };
    let task = match listen.transport {
        Transport::Udp => {
            let socket = tokio::net::UdpSocket::from_std(socket.into()).map_err(unserved)?;
            let nothing = |_: &[u8], _| None;
            runtime.spawn(serve_datagrams(
                socket,
                allow_from,
                shared.clone(),
                MAX_DATAGRAM,
                nothing,
            ))
        }
        Transport::Tcp => {
            let tls = match tls {
                Some(tls) => Some(server_tls(tls, secrets)?),
                None => None,
            };
            let listener = tokio::net::TcpListener::from_std(socket.into()).map_err(unserved)?;
            let limits = config.connections;
            runtime
                .spawn(serve_streams(listener, allow_from, limits, tls, shared.clone(), read_to_end).in_current_span())
        }
    };
    Ok(Box::new(ReceiverSource {
        shared,
        serving: Some(Serving::Task(task)),
        _port: None,
    }))
}

/// Reads `connection` to its end and keeps none of it: each read is offered to the receiver's tap as it is read.
async fn read_to_end(mut connection: Connection) {
    use tokio::io::AsyncReadExt;
    let mut scratch = vec![0; READ_STEP];
    while connection.stream.read(&mut scratch).await.is_ok_and(|read| read > 0) {}
}

/// A connection's stream, over TLS or not.
pub(in super::super) trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// A sender's connection to a receiver that streams, as its handler gets it.
pub(in super::super) struct Connection {
    pub(in super::super) stream: Box<dyn Stream>,
    /// What admits the requests read from `stream`. Apart from it, so a handler may split the stream to read and
    /// write at once.
    pub(in super::super) inlet: Inlet,
}

/// What admits a connection's requests to its receiver's inbox.
#[derive(Clone)]
pub(in super::super) struct Inlet {
    /// The sender's address, which is each record's `__source.remote`.
    pub(in super::super) remote: Arc<str>,
    shared: Arc<Shared>,
}

impl Inlet {
    /// Offers a request this connection read, whose `bytes` it took of what the connection held (`Held::part`),
    /// waiting while the source is blocked. `waits` says the sender waits to hear it delivered, and sends it again if it
    /// is not. `Closed` ends the connection.
    pub(in super::super) fn admit(
        &self,
        records: Cutter,
        bytes: MemoryGrant,
        waits: bool,
    ) -> impl Future<Output = Result<oneshot::Receiver<()>, Closed>> + Send + 'static {
        // Holds no borrow, so a handler awaits it while its stream is split and written elsewhere.
        let (shared, remote) = (self.shared.clone(), self.remote.clone());
        async move { shared.admit_waiting(records, bytes, remote, waits).await }
    }

    /// What the connection holds between requests, taken of the receiver's account.
    pub(in super::super) fn held(&self) -> Held {
        Held {
            grant: self.shared.account.growing_grant(),
            shared: self.shared.clone(),
            remote: self.remote.clone(),
        }
    }
}

/// What one connection of a receiver that streams holds: its partial frames and events, its buffers, and room for what
/// its next step adds. Taken of the receiver's account before the connection reads, and given back when dropped.
pub(in super::super) struct Held {
    grant: GrowingGrant,
    shared: Arc<Shared>,
    /// The connection's sender, named when what it holds can never fit.
    remote: Arc<str>,
}

impl Held {
    /// Holds `bytes` in all: what the connection holds and what its next step may add, so it reads only into room it
    /// took. Waits while the receiver has no room for them, so a full receiver stops reading and the sender's window
    /// fills.
    pub(in super::super) async fn hold(&mut self, bytes: usize) -> Result<(), Closed> {
        let Some(more) = bytes.checked_sub(self.grant.bytes()) else {
            drop(self.grant.split(self.grant.bytes() - bytes));
            return Ok(());
        };
        let mut waited = false;
        loop {
            // Enabled before it looks, so a stop between the look and the wait still wakes it.
            let mut room = std::pin::pin!(self.shared.room.notified());
            room.as_mut().enable();
            if self.shared.state.lock().closed {
                return Err(Closed);
            }
            match self.grant.try_grow(more) {
                Ok(true) => return Ok(()),
                // A connection whose next step this worker could never hold ends rather than wait for room that never
                // comes.
                Err(too_large) => {
                    tracing::warn!(
                        name: "connection_too_large",
                        target: "sources",
                        sender = %self.remote,
                        "a connection is closed: what it holds and its next read need {} bytes, and the receiver \
                         holds at most {}",
                        too_large.bytes,
                        too_large.most
                    );
                    return Err(Closed);
                }
                Ok(false) => {}
            }
            if !waited {
                self.shared.note_full();
                waited = true;
            }
            tokio::select! {
                grown = self.grant.grow(more) => match grown {
                    Ok(()) => return Ok(()),
                    // Past the reserve it never waits holding borrowed bytes (`memory_bank`, rule 5).
                    Err(crate::memory_bank::Refused::NoRoom { .. }) => {
                        tracing::warn!(
                            name: "connection_no_room",
                            target: "sources",
                            sender = %self.remote,
                            "a connection is closed: not enough memory for its next read"
                        );
                        return Err(Closed);
                    }
                    Err(crate::memory_bank::Refused::TooLarge(_)) => {}
                },
                () = room => {}
            }
        }
    }

    /// Holds only `bytes`, what the connection has allocated while it waits to read, and lets go of the reserve's turn,
    /// so an idle connection does not keep another connection from growing.
    pub(in super::super) async fn waits(&mut self, bytes: usize) -> Result<(), Closed> {
        self.hold(bytes).await?;
        self.grant.release_turn();
        Ok(())
    }

    /// `bytes` of what it holds, which pass to the records it admits.
    pub(in super::super) fn part(&mut self, bytes: usize) -> MemoryGrant {
        self.grant.split(bytes.min(self.grant.bytes()))
    }
}

#[cfg(test)]
impl Held {
    /// Held for a receiver of its own, which nothing else fills.
    pub(in super::super) fn alone() -> Held {
        let shared = Arc::new(Shared::default());
        Held {
            grant: shared.account.growing_grant(),
            shared,
            remote: Arc::from("alone"),
        }
    }
}

/// The largest datagram UDP carries.
const MAX_DATAGRAM: usize = u16::MAX as usize;

/// Serves `socket` for a receiver that takes datagrams from the senders `allow_from` admits: `cut` makes a datagram
/// the records it holds, or `None` for one it refuses. Nothing slows a sender of datagrams, so one that arrives while the inbox has no room, or
/// the source is blocked, is dropped and counted. A datagram larger than `max` and a line end reaches `cut` as
/// `max + 3` bytes, so `cut` tells it from one of `max` bytes and a CRLF.
/// Runs until dropped.
pub(super) async fn serve_datagrams<C>(
    socket: tokio::net::UdpSocket,
    allow_from: Vec<ipnetwork::IpNetwork>,
    shared: Arc<Shared>,
    max: usize,
    cut: C,
) where
    C: Fn(&[u8], std::net::IpAddr) -> Option<Cutter> + Send + 'static,
{
    // Windows refuses a datagram larger than the buffer (WSAEMSGSIZE) where Linux cuts it, so the buffer holds any
    // datagram and it is cut here.
    let mut buffer = vec![0; MAX_DATAGRAM];
    let keep = max.min(MAX_DATAGRAM) + 3;
    let mut failing = crate::logs::Relog::default();
    loop {
        let (length, peer) = match socket.recv_from(&mut buffer).await {
            Ok((length, peer)) => (length.min(keep), peer),
            Err(e) => {
                if let Some(error) = failing.fail_due(e.to_string()) {
                    tracing::warn!(
                        name: "receiver_datagram_failed", target: "sources",
                        error,
                        "a receiver could not read a datagram"
                    );
                }
                continue;
            }
        };
        let peer = peer.ip().to_canonical();
        let admitted = admits(&allow_from, peer);
        if !admitted {
            tracing::trace!(
                name: "refused", target: "sources",
                sender = %peer,
                "a datagram is dropped: its address is in none of the receiver's allowFrom networks"
            );
        }
        if shared.watching() {
            let why = (!admitted).then(|| refused(peer));
            shared.offer(RawRead {
                remote: &peer.to_string(),
                transport: Transport::Udp,
                tls: false,
                bytes: if admitted { &buffer[..length] } else { &[] },
                closed: why.as_deref(),
            });
        }
        if !admitted {
            continue;
        }
        let Some(records) = cut(&buffer[..length], peer) else {
            continue;
        };
        shared.admit_datagram(records, length, peer);
    }
}

/// What a datagram held in the inbox costs beyond its body: its request, its buffers, its address and its answer. A
/// sender of datagrams waits on nothing, so without it a flood of small ones holds far more than the inbox allows.
const DATAGRAM_COST: usize = 512;

impl Shared {
    /// Offers a datagram of `length` bytes from `peer`, or drops and counts it when the inbox has no room.
    fn admit_datagram(&self, records: Cutter, length: usize, peer: std::net::IpAddr) {
        // Nothing waits on delivery: there is no one to tell.
        let charge = self.account.growing_grant();
        let remote = Arc::from(peer.to_string());
        if let Admitted::Busy | Admitted::TooLarge =
            self.admit(records, length + DATAGRAM_COST, remote, None, false, charge)
        {
            self.dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// Serves `listener` for a receiver whose protocol streams over a connection held open: each connection from a
/// sender `allow_from` admits, under `tls` when given, is a task of its own that `handle` runs. A sender from
/// elsewhere is closed before its TLS handshake, so it is shown nothing; so is a connection `limits` leave no room
/// for. `limits` also say which held connection to close ([`connections`]). A connection that fails to arrive or to
/// complete its handshake ends alone. Runs until dropped, which ends every connection it holds.
pub(super) async fn serve_streams<H, F>(
    listener: tokio::net::TcpListener,
    allow_from: Vec<ipnetwork::IpNetwork>,
    limits: ConnectionLimits,
    tls: Option<rustls::ServerConfig>,
    shared: Arc<Shared>,
    handle: H,
) where
    H: Fn(Connection) -> F + Send + Sync + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let tls = tls.map(|config| tokio_rustls::TlsAcceptor::from(Arc::new(config)));
    let handle = Arc::new(handle);
    let mut tasks = tokio::task::JoinSet::new();
    let mut accepting = crate::logs::Relog::default();
    let open = Connections::new(limits);
    let mut said = Said::of(&open);
    let idle_check = open.lock().idle_check();
    let mut idle = idle_check.map(tokio::time::interval);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            Some(_) = tasks.join_next() => continue,
            _ = async { idle.as_mut()?.tick().await; Some(()) }, if idle.is_some() => {
                said.close_idle(&open);
                continue;
            }
        };
        let (tcp, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(e) => {
                if let Some(error) = accepting.fail_due(e.to_string()) {
                    tracing::warn!(
                        name: "receiver_accept_failed", target: "sources",
                        error,
                        "a receiver could not accept a connection"
                    );
                }
                // Out of descriptors, accepting again at once fails again at once.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        // A dual-stack socket sees an IPv4 sender as `::ffff:a.b.c.d`; it is named as the IPv4 address it is.
        let peer = peer.ip().to_canonical();
        let remote: Arc<str> = Arc::from(peer.to_string());
        if !admits(&allow_from, peer) {
            tracing::trace!(
                name: "refused", target: "sources",
                sender = %peer,
                "a connection is closed: its address is in none of the receiver's allowFrom networks"
            );
            offer_closed(&*shared, &remote, tls.is_some(), &refused(peer));
            continue;
        }
        let place = match said.admit(&open, peer) {
            Ok(place) => place,
            Err(refusal) => {
                if shared.watching() {
                    offer_closed(&*shared, &remote, tls.is_some(), &refusal.to_string());
                }
                continue;
            }
        };
        let (tls, shared, handle) = (tls.clone(), shared.clone(), handle.clone());
        let tcp = Marked::new(tcp, &place, &open);
        let abort = tasks.spawn(
            async move {
                let (inner, tls): (Box<dyn Stream>, bool) = match tls {
                    None => (Box::new(tcp), false),
                    Some(tls) => match handshake(&tls, tcp).await {
                        Ok(stream) => (Box::new(stream), true),
                        Err(e) => {
                            tracing::trace!(
                                name: "receiver_handshake_failed", target: "sources",
                                sender = %peer,
                                error = %e,
                                "a sender's TLS handshake failed"
                            );
                            offer_closed(&*shared, &remote, true, &format!("TLS handshake failed: {e}"));
                            return;
                        }
                    },
                };
                let stream = Box::new(Tapped {
                    inner,
                    tap: Some(shared.clone() as Arc<dyn RawTap>),
                    remote: remote.clone(),
                    tls,
                });
                handle(Connection {
                    stream,
                    inlet: Inlet { remote, shared },
                })
                .await;
            }
            .in_current_span(),
        );
        open.lock().started(place.id, abort);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::{BATCH, answered, lines, remote, taken};
    use super::*;

    /// A connection takes the receiver's reserve first while no other connection holds it, then borrows past it, so
    /// one connection always reads on whatever the others hold.
    #[tokio::test]
    async fn a_connection_reads_on_into_the_receivers_reserve_or_borrowed_room() {
        let shared = Arc::new(Shared::new(MemoryBank::new(150).open(50)));
        let inlet = Inlet {
            remote: remote(),
            shared: shared.clone(),
        };
        let mut first = inlet.held();
        first.hold(80).await.unwrap();
        let mut second = inlet.held();
        second.hold(40).await.unwrap();
        assert_eq!(
            shared.account.held(),
            120,
            "the first takes the reserve and borrows past it; the second borrows"
        );

        let mut third = inlet.held();
        let waiting = tokio::time::timeout(Duration::from_millis(50), third.hold(40)).await;
        assert!(
            waiting.is_err(),
            "too little to borrow, and another connection holds the reserve"
        );
        assert_eq!(shared.full.load(std::sync::atomic::Ordering::Relaxed), 1);

        drop(first);
        third.hold(40).await.unwrap();
        drop(second);
        drop(third);
        assert_eq!(shared.account.held(), 0);
    }

    /// A connection that needs more than the receiver's reserve and finds no room past it is closed and does not
    /// wait holding what it borrowed (`memory_bank`, rule 5).
    #[tokio::test]
    async fn a_connection_past_its_receivers_reserve_with_no_room_closes() {
        let bank = MemoryBank::new(150);
        let shared = Arc::new(Shared::new(bank.open(50)));
        let inlet = Inlet {
            remote: remote(),
            shared: shared.clone(),
        };
        let _elsewhere = bank
            .open(0)
            .try_take(100)
            .unwrap()
            .expect("another source borrows all there is");
        let mut connection = inlet.held();
        connection.hold(50).await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(5), connection.hold(51)).await;
        assert!(matches!(closed, Ok(Err(Closed))), "it is closed at once");
    }

    /// A connection that goes back to waiting on its sender holds only what it has allocated, and lets go of the
    /// reserve's turn, so the next connection grows into the reserve instead of borrowing.
    #[tokio::test]
    async fn an_idle_connection_lets_the_reserve_go() {
        let bank = MemoryBank::new(150);
        let shared = Arc::new(Shared::new(bank.open(50)));
        let inlet = Inlet {
            remote: remote(),
            shared: shared.clone(),
        };
        let mut idle = inlet.held();
        idle.hold(30).await.unwrap();
        idle.waits(10).await.unwrap();
        assert_eq!(shared.account.held(), 10);
        let mut next = inlet.held();
        next.hold(30).await.unwrap();
        assert_eq!(
            bank.borrowed(),
            0,
            "the reserve's turn was let go, and 40 of it is left"
        );
    }

    /// A connection whose next step is more than its receiver could ever hold ends, rather than wait.
    #[tokio::test]
    async fn a_connection_past_what_its_receiver_could_hold_ends() {
        let shared = Arc::new(Shared::new(MemoryBank::new(150).open(50)));
        let inlet = Inlet {
            remote: remote(),
            shared,
        };
        assert!(matches!(inlet.held().hold(151).await, Err(Closed)));
    }

    /// A datagram is charged what it holds, not only its body, so a flood of one-byte datagrams fills the inbox.
    #[test]
    fn small_datagrams_fill_the_inbox_by_what_each_holds() {
        let shared = Shared::default();
        let peer = "10.0.0.1".parse().unwrap();
        // The first datagram's batch sets the room the next builder reserves, so the second datagram shows what each
        // datagram holds.
        shared.admit_datagram(lines(b"x".to_vec()), 1, peer);
        let first = shared.state.lock().queued_bytes;
        shared.admit_datagram(lines(b"x".to_vec()), 1, peer);
        let each = shared.state.lock().queued_bytes - first;
        assert!(each > DATAGRAM_COST, "{each}");
        let held = 1 + (INBOX_BYTES - first) / each;
        for _ in 2..held + 10 {
            shared.admit_datagram(lines(b"x".to_vec()), 1, peer);
        }
        assert_eq!(shared.state.lock().queued.len(), held);
        assert_eq!(shared.dropped.load(std::sync::atomic::Ordering::Relaxed), 10);
    }

    /// What `shared` holds once it holds `n` records, taken on a thread of its own since a take blocks.
    async fn take_all(shared: &Arc<Shared>, n: usize) -> Vec<SourceRecord> {
        let shared = shared.clone();
        tokio::task::spawn_blocking(move || {
            let mut taken = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(10);
            while taken.len() < n && Instant::now() < deadline {
                taken.extend(shared.take(BATCH, n - taken.len(), 1 << 20, Duration::from_millis(50)));
            }
            taken
        })
        .await
        .unwrap()
    }

    /// Serves a receiver that streams whose handler admits each read as lines and writes `ok` once they are
    /// delivered.
    fn serve_lines(tls: Option<rustls::ServerConfig>) -> (SocketAddr, Arc<Shared>) {
        serve_lines_within(tls, ConnectionLimits::default())
    }

    /// [`serve_lines`], holding connections to `limits`.
    fn serve_lines_within(tls: Option<rustls::ServerConfig>, limits: ConnectionLimits) -> (SocketAddr, Arc<Shared>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let at = listener.local_addr().unwrap();
        let shared = Arc::new(Shared::default());
        tokio::spawn(serve_streams(
            tokio::net::TcpListener::from_std(listener).unwrap(),
            Vec::new(),
            limits,
            tls,
            shared.clone(),
            |mut c: Connection| async move {
                let mut read = vec![0; 1024];
                let mut held = c.inlet.held();
                while let Ok(n @ 1..) = c.stream.read(&mut read).await {
                    let request = lines(read[..n].to_vec());
                    if held.hold(n).await.is_err() {
                        return;
                    }
                    let Ok(delivered) = c.inlet.admit(request, held.part(n), true).await else {
                        return;
                    };
                    if delivered.await.is_err() || c.stream.write_all(b"ok").await.is_err() {
                        return;
                    }
                }
            },
        ));
        (at, shared)
    }

    /// Whether the receiver closes `sender`'s connection within `within`. It reads and discards any answer the receiver
    /// sends first.
    pub(in super::super) async fn closed(sender: &mut tokio::net::TcpStream, within: Duration) -> bool {
        use tokio::io::AsyncReadExt;
        let mut read = [0; 16];
        let ends = async { while let Ok(1..) = sender.read(&mut read).await {} };
        tokio::time::timeout(within, ends).await.is_ok()
    }

    /// At its cap, with no connection idle long enough to give way, a receiver closes the new one and serves the
    /// ones it holds. Its idle timeout closes a connection that sends nothing while the receiver waits on it, which
    /// makes room. It never closes a connection whose records wait on delivery: the receiver is not reading from it, so
    /// the sender is not idle.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_receiver_holds_its_connections_to_its_limits() {
        use tokio::io::AsyncWriteExt;
        let limits = ConnectionLimits {
            max: Some(1),
            per_sender: None,
            idle: Some(Duration::from_secs(1)),
        };
        let (at, shared) = serve_lines_within(None, limits);
        let mut held = tokio::net::TcpStream::connect(at).await.unwrap();
        held.write_all(b"a\n").await.unwrap();
        assert_eq!(take_all(&shared, 1).await.len(), 1);
        let mut refused = tokio::net::TcpStream::connect(at).await.unwrap();
        assert!(
            closed(&mut refused, Duration::from_secs(5)).await,
            "a connection past the cap is closed"
        );
        assert!(
            !closed(&mut held, Duration::from_secs(2)).await,
            "a connection waiting on its delivery is not idle"
        );

        shared.answer_done(&[BATCH]);
        assert!(
            closed(&mut held, Duration::from_secs(5)).await,
            "a connection idle 1 second is closed"
        );
        let mut next = tokio::net::TcpStream::connect(at).await.unwrap();
        next.write_all(b"b\n").await.unwrap();
        let taken = take_all(&shared, 1).await;
        assert_eq!(
            taken.iter().map(|q| q.bytes().unwrap().to_vec()).collect::<Vec<_>>(),
            [b"b".to_vec()]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_streamed_request_is_admitted_and_answered_once_committed() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (at, shared) = serve_lines(None);
        let mut sender = tokio::net::TcpStream::connect(at).await.unwrap();
        sender.write_all(b"a\nb\n").await.unwrap();
        let taken = take_all(&shared, 2).await;
        assert_eq!(
            taken.iter().map(|q| q.bytes().unwrap().to_vec()).collect::<Vec<_>>(),
            [b"a".to_vec(), b"b".to_vec()]
        );
        assert_eq!(taken[0].text("__source.remote").as_deref(), Some("127.0.0.1"));

        let mut answer = [0; 2];
        let early = tokio::time::timeout(Duration::from_millis(100), sender.read_exact(&mut answer)).await;
        assert!(early.is_err(), "nothing is answered before it is committed");
        shared.answer_done(&[BATCH]);
        sender.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"ok");
    }

    /// A stream cannot be told busy, so its request, whose bytes its connection already took, waits while the source
    /// is blocked.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_streamed_request_waits_while_the_source_is_blocked() {
        let shared = Arc::new(Shared::default());
        let mut source = ReceiverSource {
            shared: shared.clone(),
            serving: None,
            _port: None,
        };
        source.block().unwrap();
        let waiting = tokio::spawn({
            let shared = shared.clone();
            async move {
                let request = lines(b"b\n".to_vec());
                shared.admit_waiting(request, taken(&shared, 2), remote(), true).await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waiting.is_finished(), "the source is blocked");
        source.release().unwrap();
        assert!(waiting.await.unwrap().is_ok());
        assert_eq!(take_all(&shared, 1).await[0].bytes(), Some(&b"b"[..]));
        assert_eq!(shared.account.held(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_streamed_request_waiting_is_refused_once_the_receiver_closes() {
        let shared = Arc::new(Shared::default());
        shared.state.lock().blocked = true;
        let waiting = tokio::spawn({
            let shared = shared.clone();
            async move {
                let request = lines(b"a\n".to_vec());
                shared.admit_waiting(request, taken(&shared, 2), remote(), true).await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        shared.close();
        assert!(matches!(waiting.await.unwrap(), Err(Closed)));
        let empty = lines(Vec::new());
        let mut now = shared
            .admit_waiting(empty, taken(&shared, 1), remote(), true)
            .await
            .unwrap();
        assert!(answered(&mut now), "a request of no records is answered at once");
        assert_eq!(shared.account.held(), 0, "what each took is given back");
    }

    /// One connection's failed handshake ends that connection, and the next sender is served.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_handshake_ends_only_its_own_connection() {
        use std::io::{Read, Write};

        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let mut secrets = HeldSecrets::default();
        secrets.take([crate::heartbeat::SecretDelivery {
            name: "receiver".into(),
            version: 1,
            value: key.serialize_pem(),
            chain: Some(certificate.pem()),
        }]);
        let serving = crate::io::settings::Tls {
            of: "source \"receiver\"".into(),
            certificate: Some("receiver".into()),
            authorities: None,
            trust_public: true,
            side: crate::io::trust::Side::Server,
            senders: Default::default(),
        };
        let tls = server_tls(&serving, &secrets).unwrap();
        assert!(tls.alpn_protocols.is_empty(), "a stream offers no application protocol");
        let (at, shared) = serve_lines(Some(tls));

        let mut plain = tokio::net::TcpStream::connect(at).await.unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut plain, b"not a handshake\n")
            .await
            .unwrap();

        let der = certificate.der().clone();
        let sent = std::thread::spawn(move || {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(der).unwrap();
            let config = rustls::ClientConfig::builder_with_provider(crate::crypto::in_use())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let connection = rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, std::net::TcpStream::connect(at).unwrap());
            stream.write_all(b"over tls\n").unwrap();
            let mut answer = [0; 2];
            stream.read_exact(&mut answer).unwrap();
            answer
        });
        let taken = take_all(&shared, 1).await;
        assert_eq!(taken[0].bytes(), Some(&b"over tls"[..]));
        shared.answer_done(&[BATCH]);
        assert_eq!(
            &tokio::task::spawn_blocking(move || sent.join().unwrap()).await.unwrap(),
            b"ok"
        );
    }
}
