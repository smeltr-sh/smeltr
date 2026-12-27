//! Opening the sockets receivers listen on, and handing them from one runtime to the next across a deploy.

use super::*;

/// The environment a supervisor names the sockets it hands a runtime in: `address=fd` pairs, comma-separated.
#[cfg(unix)]
pub(crate) const SOCKETS_ENV: &str = "SMELTR_RECEIVER_SOCKETS";

/// The sockets this process's supervisor handed it, by what each listens on.
pub(super) fn inherited() -> &'static Mutex<HashMap<Listen, socket2::Socket>> {
    static INHERITED: OnceLock<Mutex<HashMap<Listen, socket2::Socket>>> = OnceLock::new();
    INHERITED.get_or_init(Default::default)
}

/// A UDP socket's name in [`SOCKETS_ENV`] is its address after this. A TCP socket's is its address alone.
const UDP_PREFIX: &str = "udp:";

/// `listen` as [`SOCKETS_ENV`] names it.
pub(super) fn named(listen: Listen) -> String {
    match listen.transport {
        Transport::Tcp => listen.address.to_string(),
        Transport::Udp => format!("{UDP_PREFIX}{}", listen.address),
    }
}

/// What [`named`] names.
#[cfg(unix)]
fn unnamed(name: &str) -> Option<Listen> {
    let (transport, address) = match name.strip_prefix(UDP_PREFIX) {
        Some(address) => (Transport::Udp, address),
        None => (Transport::Tcp, name),
    };
    Some(Listen {
        transport,
        address: address.parse().ok()?,
    })
}

/// Take the sockets this process's supervisor handed it ([`SOCKETS_ENV`]). A runtime calls this first, before it
/// starts any process of its own, which would otherwise inherit them too. A pair that does not name a listening
/// socket on its address is left alone, and that receiver binds its own.
pub(crate) fn adopt_inherited() {
    #[cfg(unix)]
    {
        use std::os::fd::FromRawFd;

        let Ok(named) = std::env::var(SOCKETS_ENV) else { return };
        let mut held = inherited().lock();
        for pair in named.split(',').filter(|p| !p.is_empty()) {
            let Some((name, fd)) = pair.rsplit_once('=') else {
                continue;
            };
            let (Some(listen), Ok(fd)) = (unnamed(name), fd.parse::<i32>()) else {
                continue;
            };
            // SAFETY: `fcntl` on any integer is defined; -1 answers a number that is no open descriptor.
            if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1 {
                continue;
            }
            // SAFETY: the descriptor is open (above), and this process owns it from here: the supervisor handed it
            // over for this, and nothing else in this process knows its number. A descriptor that is not this
            // receiver's socket is handed back below, unclosed.
            let socket = std::mem::ManuallyDrop::new(unsafe { socket2::Socket::from_raw_fd(fd) });
            let bound = socket.local_addr().ok().and_then(|a| a.as_socket());
            if !bound.is_some_and(|bound| serves(bound, listen.address))
                || !socket.r#type().is_ok_and(|t| t == socket_type(listen.transport))
            {
                continue;
            }
            // SAFETY: as above. Closed on exec again, so nothing this process starts holds the port.
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
            held.insert(listen, std::mem::ManuallyDrop::into_inner(socket));
        }
    }
}

/// Whether a socket bound to `bound` serves `address`: the same address, or `0.0.0.0` standing in for `[::]` on a
/// host without IPv6 ([`bind`]). It vets a descriptor handed over by number, which could name any socket, before a
/// receiver serves it. Unix only, as the handover is ([`Sockets`]).
#[cfg(unix)]
fn serves(bound: SocketAddr, address: SocketAddr) -> bool {
    bound == address
        || (address.ip() == std::net::Ipv6Addr::UNSPECIFIED
            && bound == SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), address.port()))
}

/// A socket on `listen`, non-blocking: a copy of the one the supervisor handed over, or one of its own.
pub(super) fn socket(listen: Listen) -> std::io::Result<socket2::Socket> {
    let socket = match inherited().lock().get(&listen) {
        Some(handed) => {
            // Starts listening again if `refuse_senders` stopped it.
            if listen.transport == Transport::Tcp {
                handed.listen(BACKLOG)?;
            }
            handed.try_clone()?
        }
        None => bind(listen)?,
    };
    socket.set_nonblocking(true)?;
    Ok(socket)
}

/// How many connections the kernel queues for a receiver that has not taken them yet.
const BACKLOG: i32 = 1024;

/// Binds `listen` with `SO_REUSEADDR` on unix, so a port a stopped process held a moment ago binds again.
/// `[::]` is every address of the host, so it is bound dual-stack, taking IPv4 senders as well; on a host without
/// IPv6, it binds `0.0.0.0` instead.
pub fn bind(listen: Listen) -> std::io::Result<socket2::Socket> {
    bind_reusing(listen, cfg!(unix))
}

/// Binds `listen` so that no socket shares it. On unix, TCP sets `SO_REUSEADDR`, so a port that was left a moment ago
/// binds again, and a port that is listened on is still refused. UDP leaves it unset, because it would split the
/// port's datagrams between two sockets.
pub(super) fn bind_alone(listen: Listen) -> std::io::Result<socket2::Socket> {
    bind_reusing(listen, cfg!(unix) && listen.transport == Transport::Tcp)
}

fn bind_reusing(listen: Listen, reuse: bool) -> std::io::Result<socket2::Socket> {
    let address = listen.address;
    let every_v6 = address.ip() == std::net::Ipv6Addr::UNSPECIFIED;
    match bind_one(listen.transport, address, every_v6, reuse) {
        Err(e) if every_v6 && no_ipv6(&e) => bind_one(
            listen.transport,
            SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), address.port()),
            false,
            reuse,
        ),
        bound => bound,
    }
}

fn bind_one(
    transport: Transport,
    address: SocketAddr,
    dual_stack: bool,
    reuse: bool,
) -> std::io::Result<socket2::Socket> {
    let protocol = match transport {
        Transport::Tcp => socket2::Protocol::TCP,
        Transport::Udp => socket2::Protocol::UDP,
    };
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(address),
        socket_type(transport),
        Some(protocol),
    )?;
    if reuse {
        socket.set_reuse_address(true)?;
    }
    if dual_stack {
        socket.set_only_v6(false)?;
    }
    socket.bind(&address.into())?;
    if transport == Transport::Tcp {
        socket.listen(BACKLOG)?;
    }
    Ok(socket)
}

fn socket_type(transport: Transport) -> socket2::Type {
    match transport {
        Transport::Tcp => socket2::Type::STREAM,
        Transport::Udp => socket2::Type::DGRAM,
    }
}

/// Whether `e` says this host has no IPv6: the kernel has it turned off, or no address to bind.
fn no_ipv6(e: &std::io::Error) -> bool {
    #[cfg(unix)]
    if e.raw_os_error() == Some(libc::EAFNOSUPPORT) {
        return true;
    }
    e.kind() == std::io::ErrorKind::AddrNotAvailable
}

/// The sockets a supervisor holds for its receivers, kept across the runtimes it starts. While one runtime stops and
/// the next starts, a sender's connection, or datagram, waits in the kernel's queue on the socket held here, until
/// that queue is full. The supervisor's own restart closes them, and senders are refused until it binds again.
///
/// Unix only: a runtime inherits a held socket as an open descriptor, kept open across exec in `pre_exec` and named
/// in [`SOCKETS_ENV`]. On Windows `std` offers no way to hand a child process a socket, so there each runtime binds
/// its own, and a sender that connects while one runtime is replaced is refused and sends again.
#[derive(Default)]
pub(crate) struct Sockets {
    held: HashMap<Listen, socket2::Socket>,
}

impl Sockets {
    /// Bind everything in `wanted` not already held. One that will not bind is left to the runtime, whose own bind
    /// says why.
    pub(crate) fn hold(&mut self, wanted: &[Listen]) {
        if !cfg!(unix) {
            return;
        }
        for &listen in wanted {
            if self.held.contains_key(&listen) {
                continue;
            }
            match bind(listen) {
                Ok(socket) => {
                    self.held.insert(listen, socket);
                }
                Err(e) => tracing::warn!(
                    name: "receiver_not_bound", target: "sources",
                    listen = %named(listen),
                    error = %e,
                    "the worker could not hold a receiver's address across deploys; the runtime will try it itself"
                ),
            }
        }
    }

    /// Close every socket `wanted` no longer names.
    pub(crate) fn keep_only(&mut self, wanted: &[Listen]) {
        self.held.retain(|listen, _| wanted.contains(listen));
    }

    /// Refuse new senders at every held address, and close its socket. A runtime that has not ended shares that
    /// socket, so closing it here alone would leave it listening. A TCP socket is therefore stopped first. Only Linux
    /// is known to stop a listening socket this way.
    pub(crate) fn refuse_senders(&mut self) {
        for (listen, socket) in self.held.drain() {
            if listen.transport == Transport::Tcp {
                let _ = socket.shutdown(std::net::Shutdown::Read);
            }
        }
    }

    /// Each held socket, as [`SOCKETS_ENV`] names it, and its descriptor, for a runtime about to be started.
    #[cfg(unix)]
    pub(crate) fn handed(&self, listens: &[Listen]) -> (String, Vec<i32>) {
        use std::os::fd::AsRawFd;
        let pairs: Vec<(Listen, i32)> = (self.held.iter())
            .filter(|(l, _)| listens.contains(l))
            .map(|(l, s)| (*l, s.as_raw_fd()))
            .collect();
        let named = pairs
            .iter()
            .map(|(l, fd)| format!("{}={fd}", named(*l)))
            .collect::<Vec<_>>()
            .join(",");
        (named, pairs.into_iter().map(|(_, fd)| fd).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::http_config;
    use super::*;
    use crate::port::free_loopback;

    #[test]
    fn a_held_socket_is_kept_until_its_address_is_dropped() {
        let mut sockets = Sockets::default();
        let address = free_loopback();
        let tcp = Listen {
            transport: Transport::Tcp,
            address,
        };
        let udp = Listen {
            transport: Transport::Udp,
            address,
        };
        sockets.hold(&[tcp, udp]);
        if cfg!(unix) {
            assert!(sockets.held.contains_key(&tcp) && sockets.held.contains_key(&udp));
            assert!(TcpListener::bind(address).is_err(), "the supervisor holds it");
            assert!(
                std::net::UdpSocket::bind(address).is_err(),
                "the supervisor holds UDP on it too"
            );
        }
        #[cfg(unix)]
        {
            assert_eq!(sockets.handed(&[tcp, udp]).1.len(), 2);
            assert_eq!(
                sockets.handed(&[udp]).0,
                format!("udp:{address}={}", sockets.handed(&[udp]).1[0]),
                "a UDP socket is named apart from TCP on the same port"
            );
            assert!(
                sockets.handed(&[]).1.is_empty(),
                "a runtime is handed only what its target serves"
            );
        }
        sockets.keep_only(&[udp]);
        assert!(!sockets.held.contains_key(&tcp));
        sockets.keep_only(&[]);
        assert!(sockets.held.is_empty());
    }

    /// A runtime that has not ended keeps its copy of a socket. A sender is refused all the same, and the address binds
    /// again once that copy is closed.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_sender_is_refused_while_a_runtime_still_has_the_socket() {
        let listen = Listen {
            transport: Transport::Tcp,
            address: free_loopback(),
        };
        let mut sockets = Sockets::default();
        sockets.hold(&[listen]);
        let runtimes = sockets.held[&listen].try_clone().expect("a second copy");
        std::net::TcpStream::connect(listen.address).expect("a held socket takes connections");

        sockets.refuse_senders();
        let refused = std::net::TcpStream::connect(listen.address).map_err(|e| e.kind());
        assert_eq!(refused.err(), Some(std::io::ErrorKind::ConnectionRefused));

        drop(runtimes);
        sockets.hold(&[listen]);
        std::net::TcpStream::connect(listen.address).expect("the address is held again");
    }

    /// A receiver that cannot open refuses TCP senders and keeps UDP datagrams, and takes both once it opens.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_handed_socket_that_refused_senders_serves_them_again() {
        let http = http_config(1024);
        let syslog = ReceiverConfig {
            receiver: Receiver::Socket(crate::io::settings::SocketReceiverConfig {
                transport: Transport::Udp,
                ..Default::default()
            }),
            ..http.clone()
        };
        let address = free_loopback();
        let receivers = [http, syslog].map(|receiver| ReceiverConfig {
            listen: address,
            ..receiver
        });
        let [tcp, udp] = receivers.each_ref().map(ReceiverConfig::listens);
        assert_eq!((tcp.transport, udp.transport), (Transport::Tcp, Transport::Udp));
        for receiver in &receivers {
            inherited()
                .lock()
                .insert(receiver.listens(), bind(receiver.listens()).unwrap());
            refuse_senders(receiver);
        }
        assert!(std::net::TcpStream::connect(address).is_err());
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        sender.send_to(b"kept", address).unwrap();

        let _listening = socket(tcp).unwrap();
        assert!(std::net::TcpStream::connect(address).is_ok());
        let datagrams = std::net::UdpSocket::from(socket(udp).unwrap());
        let mut taken = [0; 8];
        assert_eq!(datagrams.recv(&mut taken).unwrap(), 4);
        inherited().lock().retain(|listen, _| listen.address != address);
    }

    #[cfg(unix)]
    #[test]
    fn a_handed_socket_is_named_by_its_transport_and_address() {
        for name in ["[::]:514", "udp:[::]:514", "udp:10.0.0.5:6514"] {
            assert_eq!(named(unnamed(name).unwrap()), name);
        }
        assert_eq!(unnamed("udp:[::]:514").unwrap().transport, Transport::Udp);
        assert_eq!(unnamed("[::]:514").unwrap().transport, Transport::Tcp);
        assert!(unnamed("tcp:[::]:514").is_none(), "only UDP is prefixed");
    }

    #[cfg(unix)]
    #[test]
    fn a_socket_that_fell_back_to_ipv4_still_serves_every_address() {
        let every: SocketAddr = "[::]:8080".parse().unwrap();
        assert!(serves(every, every));
        assert!(serves("0.0.0.0:8080".parse().unwrap(), every));
        assert!(!serves("0.0.0.0:8081".parse().unwrap(), every));
        assert!(!serves("0.0.0.0:8080".parse().unwrap(), "[::1]:8080".parse().unwrap()));
        assert!(!serves("127.0.0.1:8080".parse().unwrap(), every));
    }
}
