//! What the receiver fuzzers share: how a receiver listens and under what TLS, the authorities and certificates every
//! receiver and sender here is under, the receiver built as a source, one HTTP request to it as a client of each kind,
//! and the commit of what it took, alone or as it drains the source.
//!
//! Each fuzzer keeps its settings beyond these, its requests, its checks and its live half.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use smeltr::core::error::ExceptionKind;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{ConnectionLimits, Receiver, ReceiverConfig, SecretRef, SourceConfig, SourceKind};
use smeltr::io::{Source, SourceRecord, build_source};
use smeltr::plan::fields::SourceMeta;

use crate::certs::{self, Authority, Issued};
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
            Arc::new(client_config(&authority, None)),
            Arc::new(client_config(&authority, Some(&sender))),
            Arc::new(client_config(&authority, Some(&stranger))),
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
        let mut config = client_config(&self.authority, issued);
        config.alpn_protocols = vec![alpn.to_vec()];
        config
    }
}

/// A client trusting `authority`, presenting `issued` where there is one.
fn client_config(authority: &Authority, issued: Option<&Issued>) -> rustls::ClientConfig {
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::pem::PemObject;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certs::certificates(&authority.pem).remove(0)).unwrap();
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

/// How many of its latest ports a process keeps locked. A test binds a port right after it picks it, long before it
/// picks this many more, and a bound port is refused to others by the bind itself.
pub const HELD_PORTS: usize = 64;

/// The lock files of the latest [`HELD_PORTS`] ports this process picked, oldest first. A poisoned lock still holds
/// its files, so it is taken as it is.
static PICKED: Mutex<VecDeque<std::fs::File>> = Mutex::new(VecDeque::new());

/// The file whose lock claims `port` for one test process.
pub fn port_lock(port: u16) -> std::path::PathBuf {
    std::env::temp_dir().join("smeltr-test-ports").join(port.to_string())
}

/// Whether this process now holds `port`'s lock, which no other process holds.
fn claim(port: u16) -> bool {
    let path = port_lock(port);
    let _ = std::fs::create_dir_all(path.parent().expect("a directory"));
    let Ok(file) = std::fs::File::create(path) else {
        return false;
    };
    if file.try_lock().is_err() {
        return false;
    }
    let mut picked = PICKED.lock().unwrap_or_else(PoisonError::into_inner);
    if picked.len() == HELD_PORTS {
        picked.pop_front();
    }
    picked.push_back(file);
    true
}

/// A port nothing holds at `at`, for TCP or UDP. It lies below the ports the OS hands out for port 0 (from 32768 on
/// Linux, from 49152 on macOS and Windows), so a test that asks the OS for a port cannot take it before this one is
/// bound. This process holds its lock until it exits, so no other test process picks it before it is bound.
pub fn free_port(at: IpAddr) -> u16 {
    static CALLS: AtomicU64 = AtomicU64::new(0);
    // Not a fuzz seed: tests running side by side must not draw the same ports.
    let clock = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64;
    let mut rng = Rng::seeded(clock ^ u64::from(std::process::id()) ^ CALLS.fetch_add(1, Ordering::Relaxed));
    loop {
        let port = 20_000 + rng.below(12_768) as u16;
        if claim(port)
            && std::net::TcpListener::bind((at, port)).is_ok()
            && std::net::UdpSocket::bind((at, port)).is_ok()
        {
            return port;
        }
    }
}

/// [`free_port`] on the IPv4 loopback address.
pub fn free_loopback() -> SocketAddr {
    let at = Ipv4Addr::LOCALHOST.into();
    SocketAddr::new(at, free_port(at))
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
    opened(config, &secrets)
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

/// `config` opened with `secrets`, its sources' bank that of a worker whose memory is unknown.
pub fn opened(config: SourceConfig, secrets: &HeldSecrets) -> Box<dyn Source> {
    let registry = Arc::new(smeltr::metrics::Metrics::new());
    let subjects = Arc::new(smeltr::metrics::Subjects::default());
    build_source(
        &config,
        &registry,
        &subjects,
        secrets,
        &smeltr::memory_bank::MemoryBank::new(smeltr::io::receiver::INBOX_BYTES),
        &super::ledgers(),
    )
    .expect("opens")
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
    // Notes the first write or read that failed, and answers whether `r` succeeded.
    let mut note = |r: std::io::Result<()>| {
        let ok = r.is_ok();
        failed = failed.or(r.err().map(|e| e.kind()));
        ok
    };
    if note(stream.write_all(&head)) {
        if expect {
            // The interim answer, or the final one given before the body is read.
            let mut byte = [0];
            while !answer.ends_with(b"\r\n\r\n") && stream.read_exact(&mut byte).is_ok() {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// How long the sender waits on a receiver that never answers.
    const WAITED: Duration = Duration::from_millis(200);

    /// A receiver that reads a request's head and then closes is told apart from one that holds the connection
    /// unanswered.
    #[test]
    fn an_answer_names_a_read_that_timed_out_apart_from_a_close() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = listener.local_addr().unwrap();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let receiver = std::thread::spawn(move || {
            let read_head = |stream: &mut TcpStream| {
                let mut head = Vec::new();
                let mut byte = [0];
                while !head.ends_with(b"\r\n\r\n") && stream.read_exact(&mut byte).is_ok() {
                    head.push(byte[0]);
                }
            };
            read_head(&mut listener.accept().unwrap().0);
            let (mut silent, _) = listener.accept().unwrap();
            read_head(&mut silent);
            let _ = held.recv();
        });
        let request = Request {
            method: "GET",
            path: "/",
            headers: b"",
            body: b"",
            chunked: false,
            presents: Presents::Nothing,
        };

        let closed = http(TcpStream::connect(at).unwrap(), &request);
        let silent = TcpStream::connect(at).unwrap();
        silent.set_read_timeout(Some(WAITED)).unwrap();
        let unanswered = http(silent, &request);
        release.send(()).unwrap();
        receiver.join().unwrap();

        assert_eq!((closed.status, closed.failed), (0, None));
        assert_eq!(unanswered.status, 0);
        assert!(
            matches!(
                unanswered.failed,
                Some(std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)
            ),
            "{:?}",
            unanswered.failed
        );
    }
}
