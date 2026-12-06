//! What an HTTP-like destination's senders hold while their requests are in flight, measured as the resident memory
//! they take against a service that reads each request whole and never answers. Linux only: memory is read from
//! `/proc/self/status`, which is this test's alone because nextest runs each test in a process of its own.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use smeltr::config_file::load_str;
use smeltr::io::OwnedRecord;
use smeltr::io::http::{Protocol, Sent};
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::DestinationKind;
use smeltr::plan::config::Payload;

const SENDERS: usize = 4;
const REQUEST: usize = 16 << 20;
/// Long enough for every request to arrive on a busy machine.
const ARRIVE_WITHIN: Duration = Duration::from_secs(120);

fn kib(field: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("Linux");
    let line = status.lines().find(|l| l.starts_with(field)).expect(field);
    line.split_whitespace()
        .nth(1)
        .and_then(|n| n.parse().ok())
        .expect("a number")
}

/// A service at the returned address that reads each request whole, counts it, and never answers.
fn holding() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let read = Arc::new(AtomicUsize::new(0));
    let counted = read.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let counted = counted.clone();
            std::thread::spawn(move || {
                let mut r = BufReader::new(stream.unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap() == 0 {
                        return;
                    }
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut left = length;
                let mut buf = [0u8; 64 << 10];
                while left > 0 {
                    let n = r.read(&mut buf[..left.min(64 << 10)]).unwrap();
                    assert!(n > 0, "the request ended early");
                    left -= n;
                }
                counted.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(3600));
            });
        }
    });
    (url, read)
}

/// Printable bytes that gzip barely shrinks.
fn noise(len: usize, seed: &mut u64) -> String {
    (0..len)
        .map(|_| {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            (b'a' + (*seed % 26) as u8) as char
        })
        .collect()
}

/// Sends rows made by `row` to the destination `destination` describes for a service's address, as `SENDERS`
/// requests of about `REQUEST` bytes, and checks that what each sender holds once all are in flight, at the peak, is
/// no more than the worker counts it at.
fn holds_what_it_is_counted_at(destination: impl Fn(&str) -> String, row: impl Fn(&mut u64) -> String) {
    let (url, read) = holding();
    let json = format!(
        r#"{{"version":{},"sources":[{{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"}}],
        "destinations":[{}],"pipelines":[{{"id":"p","name":"p","steps":[]}}],
        "routes":[{{"id":"r","source":"s","pipeline":"p","deliver":[{{"to":["d"]}}]}}]}}"#,
        smeltr::config_file::CURRENT_VERSION,
        destination(&url)
    );
    let system = load_str(&json).unwrap_or_else(|e| panic!("{e:?}"));
    let destination = &system.topology.destinations[0];
    let kind = &destination.kind;
    let metrics = smeltr::metrics::MetricsHandle::new(Arc::new(smeltr::metrics::Metrics::new()), "test");
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("hec".to_string(), 1, "token".to_string())]);
    let d =
        smeltr::io::build_destination(destination, &crate::harness::queue_account(), metrics, &secrets, None).unwrap();
    let mut seed = 0x9e37_79b9_7f4a_7c15;
    let mut rows = Vec::new();
    let mut bytes = 0;
    // Short of filling every request, so the rows make no more requests than there are senders.
    while bytes < SENDERS * REQUEST * 9 / 10 {
        let document = row(&mut seed);
        rows.push(match kind.payload() {
            payload @ (Payload::Otlp { .. } | Payload::RemoteWrite) => crate::harness::encoded(&payload, &document),
            payload => OwnedRecord {
                value: document.into_bytes(),
                payload,
                ..OwnedRecord::default()
            },
        });
        bytes += counted_at(kind, rows.last().expect("a row was pushed"));
    }
    // The rows are egress's, counted in the destination's buffer.
    // Pages freed while the rows were made would be taken again unseen, so the send is measured from none.
    assert!(
        smeltr::core::buffer::purge_freed(),
        "the allocator hands back what was freed"
    );
    let before = kib("VmRSS:");
    std::fs::write("/proc/self/clear_refs", "5").expect("the peak resets");
    d.send(1, &rows).unwrap();
    let deadline = Instant::now() + ARRIVE_WITHIN;
    while read.load(Ordering::SeqCst) < SENDERS {
        assert!(
            Instant::now() < deadline,
            "{} of {SENDERS} requests arrived",
            read.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let each = (kib("VmHWM:").saturating_sub(before) << 10) / SENDERS;
    // Each sender's own bytes, and its request's share of the copies that its rows' delivery unit takes with them.
    let copies = d
        .sending_cost()
        .expect("a destination that sends requests counts their copies")(&rows);
    let counted = smeltr::worker::SENDER_BYTES + copies / SENDERS;
    println!("each sender held {} MiB, counted at {} MiB", each >> 20, counted >> 20);
    assert!(
        each <= counted,
        "each sender held {} MiB, counted at {} MiB",
        each >> 20,
        counted >> 20
    );
}

/// What `row` adds to a request of `kind`, as the destination counts it toward `maxRequestBytes`: for OTLP and
/// Prometheus remote_write more than its bytes, which a request of small rows would otherwise outgrow.
fn counted_at(kind: &DestinationKind, row: &OwnedRecord) -> usize {
    match kind {
        DestinationKind::Prometheus(p) => {
            let protocol = smeltr::io::remote_write::RemoteWrite::new(p);
            protocol.size(&protocol.item(Sent::of(row)).expect("a sample"), None)
        }
        DestinationKind::Otlp(o) => {
            let protocol = smeltr::io::otlp::export::Otlp::new(o);
            protocol.size(&protocol.item(Sent::of(row)).expect("a record"), None)
        }
        _ => row.value.len(),
    }
}

fn sized(url: &str, kind: &str, extra: &str) -> String {
    let field = if kind == "elasticsearch" {
        "maxBulkBytes"
    } else {
        "maxRequestBytes"
    };
    format!(r#"{{"id":"d","type":"{kind}","url":"{url}","{field}":{REQUEST},"inFlight":{SENDERS}{extra}}}"#)
}

#[test]
fn an_http_sender() {
    holds_what_it_is_counted_at(
        |u| sized(u, "http", r#","compression":"none""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(4000, s)),
    );
}

#[test]
fn an_http_sender_gzipping() {
    holds_what_it_is_counted_at(
        |u| sized(u, "http", r#","compression":"gzip""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(4000, s)),
    );
}

#[test]
fn an_http_sender_gzipping_small_rows() {
    holds_what_it_is_counted_at(
        |u| sized(u, "http", r#","compression":"gzip""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(8, s)),
    );
}

#[test]
fn an_elasticsearch_sender() {
    holds_what_it_is_counted_at(
        |u| sized(u, "elasticsearch", r#","defaultIndex":"i""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(4000, s)),
    );
}

#[test]
fn an_elasticsearch_sender_of_small_documents() {
    holds_what_it_is_counted_at(
        |u| sized(u, "elasticsearch", r#","defaultIndex":"i""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(8, s)),
    );
}

/// Under a long index, each small document's action line is most of what it holds.
#[test]
fn an_elasticsearch_sender_of_small_documents_under_a_long_index() {
    holds_what_it_is_counted_at(
        |u| sized(u, "elasticsearch", r#","defaultIndex":"logs-application-2026.12.06""#),
        |s| format!(r#"{{"m":"{}"}}"#, noise(8, s)),
    );
}

#[test]
fn a_splunk_hec_sender() {
    holds_what_it_is_counted_at(
        |u| sized(u, "splunkHec", r#","token":{"secret":"hec","version":1}"#),
        |s| format!(r#"{{"_raw":"{}"}}"#, noise(4000, s)),
    );
}

#[test]
fn a_splunk_hec_sender_of_many_small_fields() {
    holds_what_it_is_counted_at(
        |u| sized(u, "splunkHec", r#","token":{"secret":"hec","version":1}"#),
        |s| {
            let fields: Vec<String> = (0..20).map(|i| format!(r#""f{i}":"{}""#, noise(2, s))).collect();
            format!(r#"{{"_raw":"x",{}}}"#, fields.join(","))
        },
    );
}

#[test]
fn an_otlp_sender() {
    holds_what_it_is_counted_at(
        |u| sized(u, "otlp", r#","compression":"gzip""#),
        |s| format!(r#"{{"body":"{}"}}"#, noise(4000, s)),
    );
}

#[test]
fn a_prometheus_sender() {
    holds_what_it_is_counted_at(
        |u| sized(u, "prometheus", ""),
        |s| {
            format!(
                r#"{{"time":"2026-10-11T18:00:00Z","name":"m","value":1,"attributes":{{"l":"{}"}}}}"#,
                noise(4000, s)
            )
        },
    );
}

#[test]
fn an_otlp_sender_of_small_records() {
    holds_what_it_is_counted_at(
        |u| sized(u, "otlp", r#","compression":"gzip""#),
        |s| {
            let attributes: Vec<String> = (0..10).map(|i| format!(r#""a{i}":"{}""#, noise(2, s))).collect();
            format!(
                r#"{{"body":"{}","attributes":{{{}}}}}"#,
                noise(8, s),
                attributes.join(",")
            )
        },
    );
}

#[test]
fn a_prometheus_sender_of_small_samples() {
    holds_what_it_is_counted_at(
        |u| sized(u, "prometheus", ""),
        |s| {
            format!(
                r#"{{"time":"2026-10-11T18:00:00Z","name":"m","value":1,"attributes":{{"l":"{}"}}}}"#,
                noise(8, s)
            )
        },
    );
}
