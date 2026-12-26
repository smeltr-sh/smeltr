//! What the receiver fuzzers share: how a receiver listens and under what TLS, the authorities and certificates every
//! receiver and sender here is under, the receiver built as a source, one HTTP request to it as a client of each kind,
//! the commit of what it took, alone or as it drains the source, and the watch for a panic on its threads.
//!
//! Each fuzzer keeps its settings beyond these, its requests, its checks and its live half.

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;
use smeltr::core::error::ExceptionKind;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{ConnectionLimits, Receiver, ReceiverConfig, SecretRef, SourceConfig, SourceKind};
use smeltr::io::{Source, SourceRecord};
use smeltr::plan::fields::SourceMeta;

use crate::certs::{self, Authority, Issued};
use crate::harness::docker::Hook;
use crate::harness::fake::{Batches, poll};
use crate::harness::fuzz::Rng;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Tls {
    None,
    /// Under a certificate: TLS, any sender.
    Served,
    /// Under a certificate with authorities: a sender's certificate must chain to them.
    Vouched,
    /// Under a certificate naming its senders by fingerprint, with no authorities: a sender's certificate must be one
    /// of them, whoever issued it.
    Pinned,
    /// As `Vouched`, and a sender's certificate must also be issued to a host it names.
    Named,
    /// As `Named`, naming only hosts no sender here is issued to, so it admits none.
    Misnamed,
}

impl Tls {
    /// Every one, in the order coverage names them.
    pub const ALL: [Tls; 6] = [
        Tls::None,
        Tls::Served,
        Tls::Vouched,
        Tls::Pinned,
        Tls::Named,
        Tls::Misnamed,
    ];

    /// Whether a sender must present a certificate the receiver checks, and is refused in the handshake otherwise.
    pub fn checks_sender(self) -> bool {
        matches!(self, Tls::Vouched | Tls::Pinned | Tls::Named | Tls::Misnamed)
    }

    /// Whether the handshake admits a sender presenting `presents`.
    pub fn admits(self, presents: Presents) -> bool {
        match self {
            Tls::None | Tls::Served => true,
            Tls::Vouched | Tls::Pinned | Tls::Named => presents == Presents::Trusted,
            Tls::Misnamed => false,
        }
    }
}

/// The certificate a sender over TLS presents.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Presents {
    Nothing,
    /// One the receiver's authorities issued.
    Trusted,
    /// One another authority issued.
    Stranger,
}

// -- the certificates ---------------------------------------------------------------------------------------------

/// The authorities, and the identities under them, every receiver and sender here shares.
pub struct Pki {
    pub authority: Authority,
    /// The receiver's certificate, for `localhost` and the name a container reaches the host by.
    pub server: Issued,
    /// The certificate a trusted sender presents.
    pub sender: Issued,
    /// The certificate a stranger presents: one another authority issued.
    pub stranger: Issued,
    clients: [Arc<rustls::ClientConfig>; 3],
}

impl Pki {
    pub fn new() -> Pki {
        let authority = Authority::new("fuzz authority");
        let server = authority.issue("localhost", vec!["localhost".into(), "host.docker.internal".into()]);
        let sender = authority.issue("sender", vec!["sender".into()]);
        let stranger = Authority::new("stranger authority").issue("sender", vec!["sender".into()]);
        let clients = [
            Arc::new(client_config(&authority.pem, None)),
            Arc::new(client_config(&authority.pem, Some(&sender))),
            Arc::new(client_config(&authority.pem, Some(&stranger))),
        ];
        Pki {
            authority,
            server,
            sender,
            stranger,
            clients,
        }
    }

    /// What a receiver under `tls` names its senders by. Pinned, the trusted sender by SHA-1 and the receiver's own
    /// certificate, which no sender presents, by SHA-256; named, a host in a domain no sender is issued to and the
    /// trusted sender's host; misnamed, only hosts no sender is issued to.
    pub fn senders(&self, tls: Tls) -> smeltr::io::settings::Senders {
        use smeltr::io::senders::{Fingerprint, Hash};

        let der = |issued: &Issued| certs::certificates(&issued.certificate).remove(0);
        match tls {
            Tls::Pinned => smeltr::io::settings::Senders {
                fingerprints: vec![
                    Fingerprint::of(Hash::Sha1, &der(&self.sender)),
                    Fingerprint::of(Hash::Sha256, &der(&self.server)),
                ],
                names: Vec::new(),
            },
            Tls::Named => smeltr::io::settings::Senders {
                fingerprints: Vec::new(),
                names: vec!["*.example.com".into(), "sender".into()],
            },
            Tls::Misnamed => smeltr::io::settings::Senders {
                fingerprints: Vec::new(),
                names: vec!["*.example.com".into(), "other".into()],
            },
            Tls::None | Tls::Served | Tls::Vouched => Default::default(),
        }
    }

    /// A TLS client trusting the authority and presenting `presents`.
    pub fn client(&self, presents: Presents) -> Arc<rustls::ClientConfig> {
        self.clients[presents as usize].clone()
    }

    /// The same, speaking `alpn`.
    pub fn client_speaking(&self, presents: Presents, alpn: &[u8]) -> rustls::ClientConfig {
        let issued = match presents {
            Presents::Nothing => None,
            Presents::Trusted => Some(&self.sender),
            Presents::Stranger => Some(&self.stranger),
        };
        let mut config = client_config(&self.authority.pem, issued);
        config.alpn_protocols = vec![alpn.to_vec()];
        config
    }
}

/// A client trusting the authority whose PEM is `authority`, presenting `issued` where there is one.
pub fn client_config(authority: &str, issued: Option<&Issued>) -> rustls::ClientConfig {
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::pem::PemObject;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certs::certificates(authority).remove(0)).unwrap();
    let builder = rustls::ClientConfig::builder_with_provider(smeltr::crypto::in_use())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    match issued {
        Some(issued) => builder
            .with_client_auth_cert(
                certs::certificates(&issued.certificate),
                PrivateKeyDer::from_pem_slice(issued.key.as_bytes()).unwrap(),
            )
            .unwrap(),
        None => builder.with_no_client_auth(),
    }
}

// -- how a receiver listens ---------------------------------------------------------------------------------------

/// Whether this host has IPv6 loopback.
pub fn ipv6() -> bool {
    std::net::TcpListener::bind("[::1]:0").is_ok()
}

/// The addresses a receiver may listen on, by name, for a coverage list.
pub fn listen_names(ipv6: bool) -> impl Iterator<Item = &'static str> {
    ["0.0.0.0", "::", "127.0.0.1"].into_iter().chain(ipv6.then_some("::1"))
}

/// Where a receiver listens, and where a sender reaches it: every address of the host, of either family. `[::]` takes
/// IPv4 senders too, or is `0.0.0.0` without IPv6.
pub fn random_addresses(rng: &mut Rng, ipv6: bool) -> (IpAddr, IpAddr) {
    let loopback = |v6: bool| -> IpAddr {
        match v6 {
            true => Ipv6Addr::LOCALHOST.into(),
            false => Ipv4Addr::LOCALHOST.into(),
        }
    };
    match rng.below(4) {
        0 => (Ipv4Addr::UNSPECIFIED.into(), loopback(false)),
        1 => (Ipv6Addr::UNSPECIFIED.into(), loopback(false)),
        2 if ipv6 => (loopback(true), loopback(true)),
        _ => (loopback(false), loopback(false)),
    }
}

/// No TLS half the time, else served or vouched.
pub fn random_tls(rng: &mut Rng) -> Tls {
    *rng.pick(&[Tls::None, Tls::None, Tls::Served, Tls::Vouched])
}

/// `tls`, except where it is `Vouched`: then one of the ways of checking senders, drawn for `seed`. The offline
/// fuzzers take it after their settings. It draws from its own stream, so it changes no other draw.
pub fn random_check(seed: u64, tls: Tls) -> Tls {
    let check = *Rng::seeded(seed ^ 0x5e4d_e7c6).pick(&[Tls::Vouched, Tls::Pinned, Tls::Named, Tls::Misnamed]);
    if tls == Tls::Vouched { check } else { tls }
}

/// Up to three of what `token` draws, and at least one unless a sender's certificate admits it alone.
pub fn random_tokens<T>(rng: &mut Rng, tls: Tls, mut token: impl FnMut(&mut Rng, usize) -> T) -> Vec<T> {
    (0..rng.below(3) + usize::from(!tls.checks_sender()))
        .map(|i| token(rng, i))
        .collect()
}

/// A request limit from the least a save takes, up to a kibibyte doubled one short of `doublings` times: most limits
/// take most requests, so most reach what the receiver makes of their bodies.
pub fn random_limit(rng: &mut Rng, doublings: usize) -> usize {
    match rng.chance(4) {
        true => 1024 + rng.below(2048),
        false => (1024 << rng.below(doublings)) + rng.below(1024),
    }
}

// -- the receiver -------------------------------------------------------------------------------------------------

/// `receiver` opened on `listen`, under `tls` with `pki`'s certificate, holding `tokens` for the senders named
/// `{sender}0`, `{sender}1` and on, and taking requests up to `max_request_bytes`.
pub fn build(
    receiver: Receiver,
    listen: SocketAddr,
    tls: Tls,
    tokens: &[String],
    sender: &str,
    max_request_bytes: usize,
    pki: &Pki,
) -> Box<dyn Source> {
    let (config, secrets) = configured(receiver, listen, tls, tokens, sender, max_request_bytes, pki);
    super::opened(config, &secrets)
}

// -- the connection limits ----------------------------------------------------------------------------------------

/// What [`random_connection_limits`] gives, each the coverage label of a limit it tries.
pub const CONNECTION_LIMITS: &[&str] = &[
    "the default connection limits",
    "a small maxConnections",
    "a small maxConnectionsPerSender",
    "an idleTimeoutSecs",
];

/// How long [`holds_to_limits`] watches for further closes once a connection over the cap is closed.
const CLOSES_SETTLE: Duration = Duration::from_millis(300);

/// The idle timeout [`random_connection_limits`] gives.
const IDLE_TIMEOUT: Duration = Duration::from_secs(1);

/// Connection limits for a fuzzer's receiver, and which of [`CONNECTION_LIMITS`] they try: mostly the default, else a
/// cap small enough to fill, or a short idle timeout. Each leaves room for a sender that connects once at a time.
pub fn random_connection_limits(rng: &mut Rng) -> (ConnectionLimits, &'static str) {
    let small = 3 + rng.below(4);
    let limits = match rng.below(8) {
        0 => ConnectionLimits {
            max: Some(small),
            ..ConnectionLimits::default()
        },
        1 => ConnectionLimits {
            per_sender: Some(small),
            ..ConnectionLimits::default()
        },
        2 => ConnectionLimits {
            idle: Some(IDLE_TIMEOUT),
            ..ConnectionLimits::default()
        },
        _ => return (ConnectionLimits::default(), CONNECTION_LIMITS[0]),
    };
    let label = match (limits.max, limits.per_sender, limits.idle) {
        (Some(_), _, _) => CONNECTION_LIMITS[1],
        (_, Some(_), _) => CONNECTION_LIMITS[2],
        _ => CONNECTION_LIMITS[3],
    };
    (limits, label)
}

/// Whether the receiver at `connect` holds its connections to `limits`, as [`random_connection_limits`] gives them:
/// under a small cap, of one more connection than the cap, all sending nothing, it closes some and keeps some; under
/// an idle timeout, it closes a connection that sends nothing once it has idled that long, and not before.
pub fn holds_to_limits(connect: SocketAddr, limits: &ConnectionLimits) -> Result<(), String> {
    let closed = |stream: &mut TcpStream, within: Duration| {
        stream.set_read_timeout(Some(within)).unwrap();
        !matches!(stream.read(&mut [0; 1]), Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut))
    };
    if let Some(cap) = limits.per_sender.or(limits.max) {
        // The sender may hold a connection of its own: one the fuzzer opened for a request and the receiver has not
        // yet seen end. So with one more than the cap, at least one is closed and at least one kept, whichever the
        // receiver admitted first.
        let mut opened: Vec<TcpStream> = (0..=cap).map(|_| TcpStream::connect(connect).unwrap()).collect();
        // A cap comes with no idle timeout, so only the cap closes one.
        let mut count_closed = || {
            opened
                .iter_mut()
                .map(|c| closed(c, Duration::from_millis(1)))
                .filter(|&c| c)
                .count()
        };
        crate::harness::wait_for(
            &format!("one of {} connections to close, one more than a cap of {cap}", cap + 1),
            Duration::from_secs(10),
            || Some(count_closed()).filter(|&n| n > 0),
        )?;
        // Then long enough for a receiver that closes them all to have closed the rest.
        std::thread::sleep(CLOSES_SETTLE);
        if count_closed() == cap + 1 {
            return Err(format!("all {} connections were closed, under a cap of {cap}", cap + 1));
        }
    }
    if let Some(idle) = limits.idle {
        let mut quiet = TcpStream::connect(connect).unwrap();
        if closed(&mut quiet, idle / 2) {
            return Err(format!("a connection was closed before it idled {idle:?}"));
        }
        if !closed(&mut quiet, idle * 3) {
            return Err(format!("a connection idle past {idle:?} was kept"));
        }
    }
    Ok(())
}

/// What [`build`] opens, for a caller that changes it first, and the secrets it is opened with.
pub fn configured(
    receiver: Receiver,
    listen: SocketAddr,
    tls: Tls,
    tokens: &[String],
    sender: &str,
    max_request_bytes: usize,
    pki: &Pki,
) -> (SourceConfig, HeldSecrets) {
    let mut secrets = HeldSecrets::default();
    let stored: Vec<_> = (tokens.iter().enumerate())
        .map(|(i, token)| (format!("token{i}"), 1, token.clone()))
        .collect();
    secrets.set_stored(stored);
    secrets.take([smeltr::heartbeat::SecretDelivery {
        name: "receiver".into(),
        version: 1,
        value: pki.server.key.clone(),
        chain: Some(pki.server.certificate.clone()),
    }]);
    let tls = (tls != Tls::None).then(|| smeltr::io::settings::Tls {
        of: "source \"receiver\"".into(),
        certificate: Some("receiver".into()),
        authorities: matches!(tls, Tls::Vouched | Tls::Named | Tls::Misnamed).then(|| pki.authority.pem.clone()),
        trust_public: false,
        side: smeltr::io::trust::Side::Server,
        senders: pki.senders(tls),
    });
    let config = ReceiverConfig {
        receiver,
        listen,
        tokens: (0..tokens.len())
            .map(|i| {
                let reference = SecretRef::LeaderStored {
                    name: format!("token{i}"),
                    version: 1,
                };
                (format!("{sender}{i}"), reference)
            })
            .collect(),
        max_request_bytes,
        answer_after_delivery: true,
        connections: Default::default(),
    };
    let config = SourceConfig {
        tls,
        ..crate::harness::source(SourceKind::Receiver(config))
    };
    (config, secrets)
}

/// The receiver settings of `config`, which [`configured`] made a receiver.
pub fn receiver_of(config: &mut SourceConfig) -> &mut ReceiverConfig {
    let SourceKind::Receiver(receiver) = &mut config.kind else {
        unreachable!("configured only makes a receiver")
    };
    receiver
}

/// At least `n` records polled from `source`, waiting up to ten seconds for them.
pub fn poll_until(source: &mut Box<dyn Source>, n: usize) -> Batches {
    poll_rows(source, n, 100)
}

/// At least `n` records polled from `source`, at most `max_rows` a batch, waiting up to ten seconds for them.
pub fn poll_rows(source: &mut Box<dyn Source>, n: usize, max_rows: usize) -> Batches {
    let mut polled = Batches::default();
    let deadline = Instant::now() + Duration::from_secs(10);
    // Each poll waits for records itself, so nothing waits between two.
    while polled.len() < n {
        assert!(Instant::now() < deadline, "only {} records arrived", polled.len());
        polled.extend(poll(source.as_mut(), max_rows, 1 << 20, Duration::from_millis(100)).unwrap());
    }
    polled
}

/// At least `n` records of `meta`'s receiver, decoded on transform from the requests polled from `source`, waiting up
/// to ten seconds for them, with the batches that hold their requests.
pub fn poll_decoded(source: &mut Box<dyn Source>, meta: &SourceMeta, n: usize) -> Batches {
    let mut polled = Batches::default();
    let deadline = Instant::now() + Duration::from_secs(10);
    while polled.len() < n {
        assert!(Instant::now() < deadline, "only {} records arrived", polled.len());
        let requests = poll(source.as_mut(), 100, 1 << 20, Duration::from_millis(100)).unwrap();
        let records = decoded(meta, &requests);
        polled.extend(Batches {
            ids: requests.ids,
            records,
        });
    }
    polled
}

/// The records `payloads`, requests of `meta`'s receiver, decode into on transform.
pub fn decoded(meta: &SourceMeta, payloads: &[SourceRecord]) -> Vec<SourceRecord> {
    let mut pool = smeltr::core::buffer::BufferPool::new();
    meta.decode_requests(payloads, &mut pool)
        .map_or_else(Vec::new, |(records, ..)| records)
}

/// Why the next request polled from `source`, of `meta`'s receiver, does not decode on transform, once committed.
pub fn undecoded(source: &mut Box<dyn Source>, meta: &SourceMeta) -> String {
    let payloads = poll_until(source, 1);
    let mut pool = smeltr::core::buffer::BufferPool::new();
    let decoded = meta.decode(&payloads, None::<&[&str]>, None, None, &mut pool);
    let why =
        (decoded.noted.iter()).find_map(|(_, _, kind, why)| (*kind == ExceptionKind::Unparsable).then(|| why.clone()));
    decoded.batch.reclaim(&mut pool);
    commit(source, &payloads);
    why.flatten().expect("a request that does not decode")
}

/// Whether a receiver has panicked. A panic on a receiver's threads drops a connection and fails no test by itself.
pub struct Panics {
    seen: Arc<AtomicBool>,
    _hook: Hook,
}

impl Panics {
    /// Watches every receiver in this process until dropped.
    pub fn watch() -> Panics {
        let seen = Arc::new(AtomicBool::new(false));
        let panicked = seen.clone();
        let hook = Hook::set(Box::new(move |info| {
            if std::thread::current().name() == Some("smeltr-receiver") {
                panicked.store(true, Ordering::Relaxed);
            }
            eprintln!("{info}");
        }));
        Panics { seen, _hook: hook }
    }

    /// Forgets the panics so far, so the next is the next seed's.
    pub fn forget(&self) {
        self.seen.store(false, Ordering::Relaxed);
    }

    /// `Err` once a receiver has panicked.
    pub fn none(&self) -> Result<(), String> {
        match self.seen.load(Ordering::Relaxed) {
            true => Err("the receiver panicked".to_string()),
            false => Ok(()),
        }
    }
}

/// The bytes of the records a receiver of type `kind` reading `format` took, or an error naming the first not recorded
/// as sent to one from `remote`.
pub fn read_back(records: &[SourceRecord], kind: &str, format: &str, remote: &str) -> Result<Vec<Vec<u8>>, String> {
    let objects = SourceMeta::of_kind(kind).unwrap().objects(records, Some(format));
    (records.iter().zip(objects))
        .map(|(r, object)| {
            let text = |key: &str| object.get(key).and_then(Value::as_str).map(str::to_string);
            if text("remote").as_deref() != Some(remote) || text("type").as_deref() != Some(kind) {
                return Err(format!("a record filed as from another: {object:?}"));
            }
            Ok(r.bytes().unwrap().to_vec())
        })
        .collect()
}

/// Commits every batch of `polled`.
pub fn commit(source: &mut Box<dyn Source>, polled: &Batches) {
    source.commit(&polled.ids).unwrap();
}

/// When a receiver answers a request, as [`answer_of`] gives it: once its records are delivered, or once they are in
/// its inbox, the default.
pub const ANSWERS: &[&str] = &["answer after delivery", "answer on receipt"];

/// Whether seed `seed`'s receiver answers after delivery, and which of [`ANSWERS`] that is. By the seed, not a draw,
/// so the seeds' other draws stay as they were.
pub fn answer_of(seed: u64) -> (bool, &'static str) {
    let after_delivery = seed.is_multiple_of(2);
    (after_delivery, ANSWERS[usize::from(!after_delivery)])
}

/// Polls `source` while `sender` runs and once after it ends, hands `take` each batch, and answers what `sender`
/// returned. A receiver that answers after delivery has each batch committed once taken, since its sender waits on
/// that. One that answers on receipt has nothing committed until its sender has ended, so a request that waited on a
/// commit leaves the sender waiting past `within`.
pub fn take_while_sending<T>(
    source: &mut Box<dyn Source>,
    sender: std::thread::JoinHandle<T>,
    after_delivery: bool,
    within: Duration,
    mut take: impl FnMut(&Batches) -> Result<(), String>,
) -> Result<T, String> {
    let deadline = Instant::now() + within;
    let mut held = Vec::new();
    loop {
        let ended = sender.is_finished();
        if !ended && Instant::now() > deadline {
            return Err("the sender is still waiting".into());
        }
        // Once more after the sender ends, longer, for what its last request left.
        let wait = Duration::from_millis(if ended { 50 } else { 10 });
        let batch = poll(source.as_mut(), 10_000, 1 << 26, wait).unwrap();
        take(&batch)?;
        if after_delivery {
            commit(source, &batch);
        } else {
            held.push(batch);
        }
        if ended {
            break;
        }
    }
    for batch in &held {
        commit(source, batch);
    }
    Ok(sender.join().unwrap())
}

/// Polls `source`, waiting up to `wait` each time, and commits each batch once `take` has read it. `take` answers
/// whether all that must arrive has. Once that has held without a break for `settle`, so a record sent twice shows
/// too, it answers `true`; when `deadline` passes first, `false`.
pub fn drain(
    source: &mut Box<dyn Source>,
    wait: Duration,
    settle: Duration,
    deadline: Instant,
    mut take: impl FnMut(&[SourceRecord]) -> Result<bool, String>,
) -> Result<bool, String> {
    let mut since: Option<Instant> = None;
    loop {
        let batch = poll(source.as_mut(), 10_000, 1 << 26, wait).unwrap();
        let done = take(&batch)?;
        commit(source, &batch);
        since = match done {
            true => since.or(Some(Instant::now())),
            false => None,
        };
        if since.is_some_and(|at| at.elapsed() >= settle) {
            return Ok(true);
        }
        if Instant::now() > deadline {
            return Ok(false);
        }
    }
}

// -- one request --------------------------------------------------------------------------------------------------

/// One HTTP request as a sender writes it.
pub struct Request<'a> {
    pub method: &'a str,
    pub path: &'a str,
    /// Header lines, each ending in CRLF.
    pub headers: &'a [u8],
    pub body: &'a [u8],
    /// Sent in chunks, its length undeclared.
    pub chunked: bool,
    pub presents: Presents,
}

/// What a receiver answered: its status, or 0 where it closed the connection without answering, its head, lowercase,
/// and its body.
#[derive(Debug, PartialEq)]
pub struct Answer {
    pub status: u16,
    pub head: String,
    pub body: String,
    /// What failed the exchange, where the sender's write or read did: a timeout or a reset, apart from a close.
    pub failed: Option<std::io::ErrorKind>,
}

/// Whether `answer`, to the `i`th of requests sent one after another, is a refusal at a cap of `limits`: the
/// connection closed with nothing said, and no read timed out waiting for a word. A connection the sender has closed
/// holds its place until the receiver's task for it reads the close, so a sender at its cap may be refused though it
/// closed every connection before.
pub fn refused_at_cap(limits: &ConnectionLimits, i: usize, answer: &Answer) -> bool {
    let timed_out = matches!(
        answer.failed,
        Some(std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock)
    );
    limits.per_sender.or(limits.max).is_some_and(|cap| i >= cap)
        && answer.status == 0
        && answer.head.is_empty()
        && !timed_out
}

/// `request` over a new connection to `at`, under TLS where `tls` says. A body larger than fits in the sockets'
/// buffers is sent only once the receiver asks for it with `100 Continue`, so an answer given before the body is read
/// reaches the sender rather than being lost to the reset of a connection closed with the body unread.
pub fn exchange(at: SocketAddr, tls: Tls, pki: &Pki, request: &Request) -> Answer {
    let tcp = TcpStream::connect(at).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    if tls == Tls::None {
        return http(tcp, request);
    }
    let config = pki.client(request.presents);
    let connection = rustls::ClientConnection::new(config, "localhost".try_into().unwrap()).unwrap();
    http(rustls::StreamOwned::new(connection, tcp), request)
}

/// Long enough for a reset on loopback to have reached the sender.
const RESET_ARRIVED: Duration = Duration::from_millis(200);

/// A request of `head`, whose two-byte body is sent once the server has refused it, over a new connection to `at`,
/// under TLS where there is some. Returns the refusal. The connection must then end cleanly: a server that closes with
/// the body unread resets it, and a reset discards the refusal on Windows.
pub fn refused_before_its_body(at: SocketAddr, tls: Option<Arc<rustls::ClientConfig>>, head: &str) -> String {
    let mut tcp = TcpStream::connect(at).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut over: Box<dyn ReadWrite> = match tls {
        None => Box::new(tcp.try_clone().unwrap()),
        Some(config) => {
            let connection = rustls::ClientConnection::new(config, "localhost".try_into().unwrap()).unwrap();
            Box::new(rustls::StreamOwned::new(connection, tcp.try_clone().unwrap()))
        }
    };
    write!(over, "{head}Content-Length: 2\r\nConnection: close\r\n\r\n").unwrap();
    let mut refusal = String::new();
    over.read_to_string(&mut refusal).unwrap();

    over.write_all(b"{}").unwrap();
    std::thread::sleep(RESET_ARRIVED);
    tcp.shutdown(std::net::Shutdown::Write)
        .expect("the connection is not reset");
    assert_eq!(tcp.read(&mut [0; 16]).map_err(|e| e.kind()), Ok(0));
    refusal
}

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

/// `request` over `stream`, and what came back.
pub fn http(mut stream: impl Read + Write, request: &Request) -> Answer {
    let expect = request.body.len() > 16 * 1024;
    let mut head = format!("{} {} HTTP/1.1\r\nHost: receiver\r\n", request.method, request.path).into_bytes();
    head.extend(request.headers);
    if expect {
        head.extend(b"Expect: 100-continue\r\n");
    }
    let body = match request.chunked {
        true => {
            head.extend(b"Transfer-Encoding: chunked\r\n");
            let mut chunks = Vec::new();
            for chunk in request.body.chunks(4096) {
                chunks.extend(format!("{:x}\r\n", chunk.len()).bytes());
                chunks.extend(chunk);
                chunks.extend(b"\r\n");
            }
            chunks.extend(b"0\r\n\r\n");
            chunks
        }
        false => {
            head.extend(format!("Content-Length: {}\r\n", request.body.len()).bytes());
            request.body.to_vec()
        }
    };
    head.extend(b"Connection: close\r\n\r\n");
    let mut answer = Vec::new();
    let mut failed = None;
    // Notes the first write or read that failed, and answers whether `r` succeeded. A close is no failure: only
    // `read_exact` meets it as `UnexpectedEof`.
    let mut note = |r: std::io::Result<()>| {
        let ok = r.is_ok();
        failed = failed.or(r
            .err()
            .map(|e| e.kind())
            .filter(|k| *k != std::io::ErrorKind::UnexpectedEof));
        ok
    };
    if note(stream.write_all(&head)) {
        if expect {
            // The interim answer, or the final one given before the body is read.
            let mut byte = [0];
            while !answer.ends_with(b"\r\n\r\n") && note(stream.read_exact(&mut byte)) {
                answer.push(byte[0]);
            }
            if answer.starts_with(b"HTTP/1.1 100") {
                answer.clear();
                note(stream.write_all(&body));
            }
        } else {
            note(stream.write_all(&body));
        }
        note(stream.flush());
        note(stream.read_to_end(&mut answer).map(drop));
    }
    let answer = String::from_utf8_lossy(&answer).to_string();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap_or((&answer, ""));
    Answer {
        status: answer.get(9..12).and_then(|s| s.parse().ok()).unwrap_or(0),
        head: head.to_ascii_lowercase(),
        body: body.to_string(),
        failed,
    }
}
