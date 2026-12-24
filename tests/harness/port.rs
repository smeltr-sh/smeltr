//! The free ports tests listen on.
//!
//! Test-only and std-only: the crate's unit tests compile this file too.

use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use super::fuzz::Rng;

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
