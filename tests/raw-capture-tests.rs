//! What a receiver is sent, as sent: each read of a sender's connection, after TLS, and each datagram, offered to the
//! receiver's tap before it frames any of it; and a listener that a capture opens on a receiver's address, which
//! answers nothing.

use smeltr::sync::Mutex;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use smeltr::io::framing::Framing;
use smeltr::io::raw::{RawRead, RawTap};
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    HttpReceiverConfig, Receiver, ReceiverConfig, SocketReceiverConfig, SourceConfig, SourceKind, Tls, Transport,
};
use smeltr::io::{Source, build_source};

use crate::certs::Authority;
use crate::harness::receiver::free_loopback;

/// One thing a tap was offered, owned.
#[derive(Clone, Debug)]
struct Offered {
    remote: String,
    transport: Transport,
    tls: bool,
    bytes: Vec<u8>,
    closed: Option<String>,
}

/// A tap that is always watching and keeps everything it is offered.
#[derive(Default)]
struct Kept(Mutex<Vec<Offered>>);

impl RawTap for Kept {
    fn watching(&self) -> bool {
        true
    }

    fn offer(&self, read: RawRead<'_>) {
        self.0.lock().push(Offered {
            remote: read.remote.to_string(),
            transport: read.transport,
            tls: read.tls,
            bytes: read.bytes.to_vec(),
            closed: read.closed.map(str::to_string),
        });
    }
}

impl Kept {
    /// What it was offered once `done` holds of it, waiting up to ten seconds.
    fn until(&self, done: impl Fn(&[Offered]) -> bool) -> Vec<Offered> {
        crate::harness::wait_for("the awaited bytes to be offered", Duration::from_secs(10), || {
            let offered = self.0.lock().clone();
            done(&offered).then_some(offered)
        })
        .unwrap_or_else(|late| panic!("{late}: {:?}", self.0.lock()))
    }

    /// Every byte it was offered, in order.
    fn bytes(offered: &[Offered]) -> Vec<u8> {
        offered.iter().flat_map(|o| o.bytes.clone()).collect()
    }
}

fn syslog(listen: SocketAddr, transport: Transport, allow_from: &[&str], tls: Option<Tls>) -> SourceConfig {
    let receiver = ReceiverConfig {
        receiver: Receiver::Socket(SocketReceiverConfig {
            framing: smeltr::io::framing::Framing::Syslog(None),
            allow_from: allow_from.iter().map(|n| n.parse().unwrap()).collect(),
            transport,
        }),
        listen,
        tokens: Vec::new(),
        max_request_bytes: 1 << 16,
        answer_after_delivery: false,
        connections: Default::default(),
    };
    SourceConfig {
        tls,
        ..crate::harness::source(SourceKind::Receiver(receiver))
    }
}

fn http(listen: SocketAddr) -> SourceConfig {
    crate::harness::source(SourceKind::Receiver(ReceiverConfig {
        receiver: Receiver::Http(HttpReceiverConfig {
            path: "/ingest".into(),
            framing: Framing::Lines,
        }),
        listen,
        tokens: Vec::new(),
        max_request_bytes: 1 << 16,
        answer_after_delivery: false,
        connections: Default::default(),
    }))
}

/// `config` opened as a deployment opens it.
fn deployed(config: &SourceConfig, secrets: &HeldSecrets) -> Result<Box<dyn Source>, smeltr::io::IoError> {
    let registry = Arc::new(smeltr::metrics::Metrics::new());
    let subjects = Arc::new(smeltr::metrics::Subjects::default());
    build_source(
        config,
        &registry,
        &subjects,
        secrets,
        &smeltr::memory_bank::MemoryBank::new(0),
        &crate::harness::ledgers(),
    )
}

/// `config` opened as a deployment opens it, tapped by what is returned beside it.
fn tapped(config: SourceConfig, secrets: &HeldSecrets) -> (Box<dyn Source>, Arc<Kept>) {
    let mut source = deployed(&config, secrets).expect("opens");
    let kept = Arc::new(Kept::default());
    source.tap_raw(kept.clone());
    (source, kept)
}

/// The listener a capture opens for `config`.
fn open_raw(config: &SourceConfig, secrets: &HeldSecrets) -> Result<Box<dyn Source>, smeltr::io::IoError> {
    let SourceKind::Receiver(receiver) = &config.kind else {
        panic!("{config:?} is not a receiver")
    };
    smeltr::io::receiver::open_raw(receiver, config.tls.as_ref(), secrets)
}

/// A TLS certificate for `localhost` under `authority`, held as the secret a [`Tls`] named "receiver" reads.
fn served_by(authority: &Authority) -> (Tls, HeldSecrets) {
    crate::certs::install_provider();
    let served = authority.issue("receiver", vec!["localhost".to_string()]);
    let mut secrets = HeldSecrets::default();
    secrets.take([smeltr::heartbeat::SecretDelivery {
        name: "receiver".into(),
        version: 1,
        value: served.key,
        chain: Some(served.certificate),
    }]);
    let tls = Tls {
        of: "source \"receiver\"".into(),
        certificate: Some("receiver".into()),
        authorities: None,
        trust_public: false,
        side: smeltr::io::trust::Side::Server,
        senders: Default::default(),
    };
    (tls, secrets)
}

/// What a sender writes is offered as it was written, however little of it frames as syslog.
#[test]
fn a_receiver_offers_what_a_sender_writes_before_it_frames_any_of_it() {
    let at = free_loopback();
    let (_source, kept) = tapped(syslog(at, Transport::Tcp, &[], None), &HeldSecrets::default());
    let sent = b"no frame here\0\xff\xfe binary too";
    let mut sender = TcpStream::connect(at).unwrap();
    sender.write_all(sent).unwrap();
    let offered = kept.until(|o| Kept::bytes(o).len() >= sent.len());
    assert_eq!(Kept::bytes(&offered), sent);
    let first = &offered[0];
    assert_eq!(
        (
            first.remote.as_str(),
            first.transport,
            first.tls,
            first.closed.as_deref()
        ),
        ("127.0.0.1", Transport::Tcp, false, None)
    );
}

#[test]
fn a_datagram_is_offered_whole() {
    let at = free_loopback();
    let (_source, kept) = tapped(syslog(at, Transport::Udp, &[], None), &HeldSecrets::default());
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.send_to(b"<34>one datagram", at).unwrap();
    let offered = kept.until(|o| !o.is_empty());
    assert_eq!(offered[0].bytes, b"<34>one datagram");
    assert_eq!(offered[0].transport, Transport::Udp);
}

/// A sender its allowFrom refuses is closed unread, and offered as refused, naming it.
#[test]
fn a_refused_sender_is_offered_as_closed() {
    let at = free_loopback();
    let (_source, kept) = tapped(
        syslog(at, Transport::Tcp, &["10.0.0.0/8"], None),
        &HeldSecrets::default(),
    );
    let _sender = TcpStream::connect(at).unwrap();
    let offered = kept.until(|o| !o.is_empty());
    assert!(offered[0].bytes.is_empty());
    let why = offered[0].closed.as_deref().unwrap_or_default();
    assert!(why.contains("127.0.0.1") && why.contains("allowFrom"), "{why}");
}

/// A datagram from a sender its allowFrom refuses is offered without its bytes, as refused and from whom.
#[test]
fn a_refused_datagram_is_offered_without_its_bytes() {
    let at = free_loopback();
    let (_source, kept) = tapped(
        syslog(at, Transport::Udp, &["10.0.0.0/8"], None),
        &HeldSecrets::default(),
    );
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.send_to(b"<34>refused", at).unwrap();
    let offered = kept.until(|o| !o.is_empty());
    assert!(offered[0].bytes.is_empty());
    assert_eq!(
        (offered[0].remote.as_str(), offered[0].transport),
        ("127.0.0.1", Transport::Udp)
    );
    let why = offered[0].closed.as_deref().unwrap_or_default();
    assert!(why.contains("127.0.0.1") && why.contains("allowFrom"), "{why}");
}

/// A sender that does not speak TLS to a receiver that does fails its handshake, and that is offered with why.
#[test]
fn a_failed_handshake_is_offered_as_closed() {
    let at = free_loopback();
    let (tls, secrets) = served_by(&Authority::new("raw capture tests"));
    let (_source, kept) = tapped(syslog(at, Transport::Tcp, &[], Some(tls)), &secrets);
    let mut sender = TcpStream::connect(at).unwrap();
    sender.write_all(b"<34>plain text where TLS was wanted\n").unwrap();
    let offered = kept.until(|o| !o.is_empty());
    assert!(offered[0].tls);
    let why = offered[0].closed.as_deref().unwrap_or_default();
    assert!(why.starts_with("TLS handshake failed"), "{why}");
}

/// An HTTP receiver offers the request as the sender wrote it: its line, its headers and its body.
#[test]
fn an_http_receiver_offers_the_request_as_written() {
    let at = free_loopback();
    let (_source, kept) = tapped(http(at), &HeldSecrets::default());
    let request = b"POST /ingest HTTP/1.1\r\nHost: receiver\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello";
    let mut sender = TcpStream::connect(at).unwrap();
    sender.write_all(request).unwrap();
    let offered = kept.until(|o| Kept::bytes(o).len() >= request.len());
    assert_eq!(Kept::bytes(&offered), request);
}

/// The listener a capture opens reads what a sender writes and answers nothing, so the sender keeps it.
#[test]
fn a_capture_listener_offers_what_arrives_and_answers_nothing() {
    let at = free_loopback();
    let mut source = open_raw(&http(at), &HeldSecrets::default()).expect("listens");
    let kept = Arc::new(Kept::default());
    source.tap_raw(kept.clone());
    let request = b"POST /ingest HTTP/1.1\r\nHost: receiver\r\nContent-Length: 2\r\n\r\nhi";
    let mut sender = TcpStream::connect(at).unwrap();
    sender.write_all(request).unwrap();
    let offered = kept.until(|o| Kept::bytes(o).len() >= request.len());
    assert_eq!(Kept::bytes(&offered), request);
    sender.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
    let answered = sender.read(&mut [0; 1]);
    assert!(
        matches!(&answered, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut),
        "the sender was answered: {answered:?}"
    );
    assert!(
        crate::harness::fake::poll(source.as_mut(), 100, 1 << 20, Duration::from_millis(50))
            .unwrap()
            .is_empty(),
        "it made records"
    );
}

/// A capture's listener never shares the port a receiver serves, over UDP as over TCP.
#[test]
fn a_capture_listener_is_refused_a_port_a_receiver_holds() {
    for transport in [Transport::Tcp, Transport::Udp] {
        let at = free_loopback();
        let config = syslog(at, transport, &[], None);
        let (_source, _kept) = tapped(config.clone(), &HeldSecrets::default());
        let refused = open_raw(&config, &HeldSecrets::default());
        assert!(refused.is_err(), "{transport:?} was shared");
    }
}

/// A capture ends while a sender is still connected, so the worker closes the connection first and the kernel keeps
/// the port for a minute. The next capture opens the port all the same, and so does the receiver itself.
#[test]
fn a_port_a_capture_left_opens_again() {
    let at = free_loopback();
    let config = syslog(at, Transport::Tcp, &["127.0.0.1"], None);
    let limit = Duration::from_secs(10);
    for open in [open_raw, open_raw, deployed] {
        // Waited for, since a capture that ends closes its listener on another thread, but for less than the minute.
        let mut source = crate::harness::wait_for("the port to open", limit, || {
            open(&config, &HeldSecrets::default()).ok()
        })
        .unwrap();
        let kept = Arc::new(Kept::default());
        source.tap_raw(kept.clone());
        let mut sender = TcpStream::connect(at).unwrap();
        sender.set_read_timeout(Some(limit)).unwrap();
        sender.write_all(b"hi").unwrap();
        kept.until(|o| Kept::bytes(o) == b"hi");
        drop(source);
        assert_eq!(sender.read(&mut [0; 1]).unwrap(), 0, "the worker closes first");
    }
}
