//! A real sender in a container on the host's network, which tails a file of lines and sends them to a receiver under
//! test, and the check that each line arrives exactly once.
//!
//! Each fuzzer keeps the sender's configuration, how its records carry a line, and what its log says of a failure.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use smeltr::io::{Source, SourceRecord};

use crate::harness::docker::{Container, Hook, Scratch, container_logs, share};
use crate::harness::fuzz::Rng;
use crate::harness::receiver::{self, Pki, Tls};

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
}

/// Moves a receiver that listens on `listen` and is sent to at `connect` to where a sender on the host's network
/// reaches it: over IPv4, by the name its certificate is for.
pub fn reach_over_ipv4(listen: &mut SocketAddr, connect: &mut SocketAddr) {
    *connect = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), connect.port());
    if !listen.ip().is_unspecified() {
        *listen = *connect;
    }
}

/// Up to `most` lines, each naming itself and ending in no space, which the collector trims.
pub fn random_lines(rng: &mut Rng, seed: u64, most: usize) -> Vec<String> {
    (0..1 + rng.below(most))
        .map(|i| format!("line {seed}-{i} {} été \"q\" \\", "x".repeat(rng.below(200))))
        .collect()
}

/// `lines` as the file a sender tails.
pub fn log_of(lines: &[String]) -> String {
    lines.iter().map(|line| format!("{line}\n")).collect()
}

/// How a sender starts: the file it reads its configuration from, and what `docker run` takes from the image on, with
/// any option before it.
pub struct Launch {
    pub config: Option<(&'static str, String)>,
    pub run: Vec<String>,
}

impl Launch {
    /// Fluent Bit, tailing `app.log` with `input` added to that input's settings, and sending as `output` says, over
    /// TLS where `tls` says.
    pub fn fluent_bit(image: &str, input: &str, output: &str, tls: Tls) -> Launch {
        let verify = match tls {
            Tls::None => "",
            _ => "    TLS On\n    TLS.Verify On\n    TLS.CA_File /smeltr/ca.pem\n    TLS.Vhost localhost\n",
        };
        let present = match tls.checks_sender() {
            true => "    TLS.Crt_File /smeltr/sender.pem\n    TLS.Key_File /smeltr/sender-key.pem\n",
            false => "",
        };
        let config = format!(
            "[SERVICE]\n    Flush 1\n    Grace 1\n    Log_Level info\n    Parsers_File /fluent-bit/etc/parsers.conf\n\
             [INPUT]\n    Name tail\n    Path /smeltr/app.log\n    Read_from_Head On\n{input}{output}{verify}{present}"
        );
        Launch {
            config: Some(("fluent-bit.conf", config)),
            run: [image, "/fluent-bit/bin/fluent-bit", "-c", "/smeltr/fluent-bit.conf"]
                .map(String::from)
                .to_vec(),
        }
    }

    /// The OpenTelemetry Collector under `config`.
    pub fn collector(image: &str, config: String) -> Launch {
        Launch {
            config: Some(("collector.yaml", config)),
            run: [image, "--config", "/smeltr/collector.yaml"].map(String::from).to_vec(),
        }
    }
}

/// A running sender. Its container and files are removed when dropped.
pub struct RealSender {
    pub container: Container,
    _files: Scratch,
}

impl RealSender {
    /// Starts container `name`, which finds in `/smeltr` the file `app.log` holding `log`, the authority and a client
    /// certificate of `pki`, and the configuration `launch` names.
    pub fn start(name: &str, pki: &Pki, log: &str, launch: &Launch) -> Result<RealSender, String> {
        let name = format!("smeltr-{name}-{}", std::process::id());
        let files = Scratch(std::env::temp_dir().join(&name));
        let dir = &files.0;
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("app.log"), log).unwrap();
        std::fs::write(dir.join("ca.pem"), &pki.authority.pem).unwrap();
        std::fs::write(dir.join("sender.pem"), &pki.sender.certificate).unwrap();
        std::fs::write(dir.join("sender-key.pem"), &pki.sender.key).unwrap();
        if let Some((file, config)) = &launch.config {
            std::fs::write(dir.join(file), config).unwrap();
        }
        share(dir);
        let started = Command::new("docker")
            .args(["run", "-d", "--network", "host", "--name", &name, "-v"])
            .arg(format!("{}:/smeltr:ro", dir.display()))
            .args(&launch.run)
            .output()
            .expect("docker runs");
        // A run that fails may still have created its container.
        let sender = RealSender {
            container: Container(name),
            _files: files,
        };
        if !started.status.success() {
            return Err(format!("docker run: {}", String::from_utf8_lossy(&started.stderr)));
        }
        Ok(sender)
    }

    /// Takes from `source` until each of `lines` has arrived, and a little longer for any sent again. `read` answers
    /// the lines a batch carries. Why they did not each arrive once, or `Ok`.
    pub fn delivers_each_once(
        &self,
        lines: &[String],
        source: &mut Box<dyn Source>,
        panics: &Panics,
        mut read: impl FnMut(&[SourceRecord]) -> Result<Vec<String>, String>,
    ) -> Result<(), String> {
        let mut arrived: BTreeMap<String, usize> = BTreeMap::new();
        let take = |batch: &[SourceRecord]| {
            for line in read(batch)? {
                if !lines.contains(&line) {
                    return Err(format!("{line:?} is no line the sender read"));
                }
                *arrived.entry(line).or_default() += 1;
            }
            if panics.seen.load(Ordering::Relaxed) {
                return Err("the receiver panicked".to_string());
            }
            Ok(arrived.len() == lines.len())
        };
        let (wait, settle) = (Duration::from_millis(200), Duration::from_secs(3));
        let deadline = Instant::now() + Duration::from_secs(90);
        if !receiver::drain(source, wait, settle, deadline, take)? {
            let logs = container_logs(&self.container.0);
            return Err(format!("{} of {} lines arrived\n{logs}", arrived.len(), lines.len()));
        }
        match arrived.iter().find(|(_, times)| **times > 1) {
            Some((line, times)) => Err(format!("{line:?} arrived {times} times")),
            None => Ok(()),
        }
    }

    /// Fails with the sender's log when it holds any of `failures`.
    pub fn logged_none_of(&self, failures: &[&str]) -> Result<(), String> {
        let logs = container_logs(&self.container.0);
        match failures.iter().any(|failure| logs.contains(failure)) {
            true => Err(format!("the sender logged a failure:\n{logs}")),
            false => Ok(()),
        }
    }
}
