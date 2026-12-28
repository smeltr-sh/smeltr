//! What a receiver is sent, as sent: each read of a sender's connection, after TLS, and each datagram, offered to the
//! receiver's tap before it frames any of it; and a listener that a capture opens on a receiver's address, which
//! answers nothing.

use smeltr::sync::Mutex;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use smeltr::io::Source;
use smeltr::io::framing::Framing;
use smeltr::io::raw::{RawRead, RawTap};
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    HttpReceiverConfig, Receiver, ReceiverConfig, SocketReceiverConfig, SourceConfig, SourceKind, Tls, Transport,
};

use crate::certs::Authority;
use crate::harness::port::free_loopback;
use crate::harness::receiver::{client_config, poll_until};

/// One thing a tap was offered, owned.
#[derive(Clone, Debug)]
struct Offered {
    remote: String,
    transport: Transport,
    tls: bool,
    bytes: Vec<u8>,
    closed: Option<String>,
}

/// A tap that keeps what it is offered, and watches until it has kept `most`, or always when it names none.
#[derive(Default)]
struct Kept {
    offered: Mutex<Vec<Offered>>,
    most: Option<usize>,
}

impl RawTap for Kept {
    fn watching(&self) -> bool {
        self.most.is_none_or(|most| self.offered.lock().len() < most)
    }

    fn offer(&self, read: RawRead<'_>) {
        self.offered.lock().push(Offered {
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
            let offered = self.offered.lock().clone();
            done(&offered).then_some(offered)
        })
        .unwrap_or_else(|late| panic!("{late}: {:?}", self.offered.lock()))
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
    crate::harness::open_source(config, secrets, smeltr::io::receiver::INBOX_BYTES)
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

/// A blocked `source` offers its tap each log `sender` still sends, and delivers every one once released.
fn offers_what_arrives_while_blocked((mut source, kept): (Box<dyn Source>, Arc<Kept>), mut sender: impl Write) {
    source.block().unwrap();
    let logs: Vec<String> = (0..5).map(|i| format!("<13>log {i}")).collect();
    let mut sent = Vec::new();
    for log in &logs {
        let line = format!("{log}\n");
        sender.write_all(line.as_bytes()).unwrap();
        sender.flush().unwrap();
        sent.extend(line.into_bytes());
        kept.until(|o| Kept::bytes(o) == sent);
    }
    let supplied = crate::harness::fake::poll(source.as_mut(), 100, 1 << 20, Duration::ZERO).unwrap();
    assert!(supplied.is_empty(), "a blocked source supplies nothing");
    source.release().unwrap();
    let delivered = poll_until(&mut source, logs.len()).records;
    let delivered: Vec<_> = delivered.iter().map(|r| r.bytes().unwrap()).collect();
    assert_eq!(delivered, logs.iter().map(String::as_bytes).collect::<Vec<_>>());
}

#[test]
fn a_blocked_receiver_offers_what_arrives_over_tcp() {
    let at = free_loopback();
    let source = tapped(syslog(at, Transport::Tcp, &[], None), &HeldSecrets::default());
    offers_what_arrives_while_blocked(source, TcpStream::connect(at).unwrap());
}

#[test]
fn a_blocked_receiver_offers_what_arrives_over_tls() {
    let at = free_loopback();
    let authority = Authority::new("raw capture tests");
    let (tls, secrets) = served_by(&authority);
    let source = tapped(syslog(at, Transport::Tcp, &[], Some(tls)), &secrets);
    let client = Arc::new(client_config(&authority.pem, None));
    let connection = rustls::ClientConnection::new(client, "localhost".try_into().unwrap()).unwrap();
    let sender = rustls::StreamOwned::new(connection, TcpStream::connect(at).unwrap());
    offers_what_arrives_while_blocked(source, sender);
}

/// How long a blocked receiver is watched for reading on, longer than it takes to look for a capture.
const READS_NO_MORE: Duration = Duration::from_millis(1500);

/// A blocked receiver stops reading once its capture is full, so what it holds is bounded by what the capture takes.
/// The read that fills the capture is offered before it is admitted, so it waits with its connection.
#[test]
fn a_blocked_receiver_stops_reading_once_its_capture_is_full() {
    let at = free_loopback();
    let config = syslog(at, Transport::Tcp, &[], None);
    let mut source = deployed(&config, &HeldSecrets::default()).expect("opens");
    let kept = Arc::new(Kept {
        most: Some(1),
        ..Default::default()
    });
    source.tap_raw(kept.clone());
    source.block().unwrap();
    let mut sender = TcpStream::connect(at).unwrap();
    sender.write_all(b"<13>first\n").unwrap();
    kept.until(|o| !o.is_empty());
    std::thread::sleep(READS_NO_MORE);
    let held = source.held_bytes();
    sender.write_all(&b"<13>later\n".repeat(100)).unwrap();
    std::thread::sleep(READS_NO_MORE);
    assert_eq!(source.held_bytes(), held, "it read on");
    source.release().unwrap();
    assert_eq!(poll_until(&mut source, 101).len(), 101, "nothing sent is lost");
}
