//! The demo fleet's logs, from the reference generators (`tests/reference/demo.rs`): live traffic into Kafka, the
//! samples a staged fleet saves, and the lookup tables its pipelines join on.
//!
//! ```text
//! demo-traffic [scale]                    # every stream into Kafka until killed; scale multiplies every rate
//! demo-traffic sample <stream> <n> <seed> # n lines of a stream at the samples' instant, one per line
//! demo-traffic tables                     # the lookup tables, as JSON
//! demo-traffic fingerprint                # a digest of what the generators make (`reference::demo::fingerprint`)
//! demo-traffic history <registry.db>      # a week of the fleet's throughput before what it has read so far
//! ```
//!
//! `SMELTR_DEMO_KAFKA` names the brokers, `localhost:19092` (`tests/live/compose.live.yaml`'s) when unset.
//! `SMELTR_DEMO_DOWN` names streams, separated by commas, whose sender went down. `topic` sends nothing;
//! `topic/n` sends through n relays, one of them down, so it loses every nth record.
//! `tools/screenshots` runs it.

#[allow(dead_code)]
#[path = "../tests/certs/mod.rs"]
mod certs;
#[allow(dead_code)]
#[path = "../tests/harness/mod.rs"]
mod harness;
#[allow(dead_code)]
#[path = "../tests/panos/mod.rs"]
mod panos;
#[allow(dead_code)]
#[path = "../tests/reference/mod.rs"]
mod reference;

use std::f64::consts::TAU;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, BaseRecord};
use reference::demo::{self, STREAMS, Stream};
use reference::{Clock, mix};
use smeltr::leader::series::{RegistryStore, Swing, Tier};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["tables"] => println!("{}", demo::tables()),
        ["fingerprint"] => println!("{}", demo::fingerprint()),
        ["history", registry] => history(std::path::Path::new(registry)),
        ["sample", topic, n, seed] => {
            for line in demo::sample(stream(topic), number(n), number(seed)) {
                println!("{line}");
            }
        }
        [] => traffic(1.0),
        [scale] => traffic(scale.parse().unwrap_or_else(|_| usage())),
        _ => usage(),
    }
}

fn usage() -> ! {
    eprintln!(
        "usage: demo-traffic [scale] | sample <stream> <n> <seed> | tables | fingerprint | history <registry.db>"
    );
    std::process::exit(2)
}

fn number(s: &str) -> u64 {
    s.parse().unwrap_or_else(|_| usage())
}

fn stream(topic: &str) -> &'static Stream {
    STREAMS.iter().find(|s| s.topic == topic).unwrap_or_else(|| {
        let topics: Vec<_> = STREAMS.iter().map(|s| s.topic).collect();
        eprintln!("no stream {topic}: one of {}", topics.join(", "));
        std::process::exit(2)
    })
}

fn now() -> Clock {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is past 1970");
    Clock::at(t.as_secs() as i64, t.subsec_nanos())
}

/// Every stream into Kafka, a tenth of a second at a time, until killed. Each rate drifts on a slow wave of its
/// own, so the charts move.
fn traffic(scale: f64) {
    let brokers = std::env::var("SMELTR_DEMO_KAFKA").unwrap_or_else(|_| "localhost:19092".to_string());
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("linger.ms", "50")
        .set("compression.type", "lz4")
        .set("queue.buffering.max.messages", "500000")
        .create()
        .expect("a Kafka producer");
    const TICK: Duration = Duration::from_millis(100);
    let start = Instant::now();
    // Each run starts its records where no earlier run's are, so a restart sends new ones.
    let first = now().unix as u64 * 10_000;
    let mut next = vec![first; STREAMS.len()];
    let mut debt = vec![0.0; STREAMS.len()];
    let down = std::env::var("SMELTR_DEMO_DOWN").unwrap_or_default();
    // Each down stream, and the share of its records that still arrive: one relay of n lost.
    let down: Vec<(&str, u64)> = down
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| match t.split_once('/') {
            Some((topic, n)) => (topic, number(n).max(2)),
            None => (t, 1),
        })
        .collect();
    for (topic, _) in &down {
        stream(topic);
    }
    let (mut sent, mut reported) = (0u64, start);
    loop {
        let tick = Instant::now();
        let t = start.elapsed().as_secs_f64();
        let at = now();
        for (k, s) in STREAMS.iter().enumerate() {
            let lost = down.iter().find(|(t, _)| *t == s.topic).map(|&(_, n)| n);
            if lost == Some(1) {
                continue;
            }
            let wave = 1.0 + 0.25 * (TAU * t / s.period + s.phase).sin();
            // A jitter of ±15% on each tick's share.
            let jitter = 0.85 + 0.3 * (mix(next[k] ^ 0x7177) % 1_000) as f64 / 1_000.0;
            debt[k] += s.rate * scale * wave * TICK.as_secs_f64() * jitter;
            let trouble = (s.trouble)(t as u64);
            while debt[k] >= 1.0 {
                debt[k] -= 1.0;
                let i = next[k];
                next[k] += 1;
                if lost.is_some_and(|n| i.is_multiple_of(n)) {
                    continue;
                }
                let mut line = (s.record)(i, &at, trouble);
                // Now and then an access line is cut short in transit: it fails to parse and takes the DLQ path.
                if s.topic == "web.nginx.access" && mix(i ^ 0xC07).is_multiple_of(250) {
                    line.truncate(line.len() / 4 + (mix(i) % (line.len() as u64 / 4 + 1)) as usize);
                }
                send(&producer, s.topic, &line);
                sent += 1;
            }
        }
        producer.poll(Duration::ZERO);
        if reported.elapsed() > Duration::from_secs(30) {
            println!("{} sent {sent}", at.hms());
            reported = Instant::now();
        }
        std::thread::sleep(TICK.saturating_sub(tick.elapsed()));
    }
}

/// Sends `line`, waiting for room while the producer's queue is full.
fn send(producer: &BaseProducer, topic: &str, line: &str) {
    let mut record = BaseRecord::<(), str>::to(topic).payload(line);
    loop {
        match producer.send(record) {
            Ok(()) => return,
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                producer.poll(Duration::from_millis(50));
                record = back;
            }
            Err((e, _)) => panic!("sending to {topic}: {e}"),
        }
    }
}

/// The counters the fleet's throughput charts and each source's expected band are drawn from.
const THROUGHPUT: &[&str] = &[
    ROWS_READ,
    "smeltr_bytes_polled_total",
    "smeltr_rows_sent_total",
    "smeltr_rows_delivered_total",
    "smeltr_bytes_delivered_total",
    "smeltr_rows_unmatched_total",
    "smeltr_route_matched_total",
    "smeltr_rows_dropped_total",
    "smeltr_rows_errored_total",
];

/// How far back the history goes: the week a source's expected band learns from, and the day before it that its
/// oldest windows reach into.
const HISTORY_MS: i64 = 8 * 86_400_000;

/// Writes into a staged leader's registry the throughput its fleet would have had over the last [`HISTORY_MS`]: each
/// series of [`THROUGHPUT`] as it has read since it started, played back on a loop up to its first point, so the history
/// carries the same waves and jitter the live streams do. On top of the loop is a daily curve that is at its mean now
/// and a level for each earlier day, the same for every series, so what a destination was sent stays in step with
/// what its sources read. Each bucket is the width the registry keeps at its age, so a chart of any range is as
/// smooth as a fleet that ran all week.
fn history(registry: &std::path::Path) {
    let store = RegistryStore::open(registry).expect("the leader's registry");
    let now = now().unix * 1_000;
    const DAY: f64 = 86_400_000.0;
    // Each earlier day runs up to 12% above or below the live one, blended into the next, as a real fleet's days
    // differ: the spread at an hour across days is what sets each source's band.
    let level = |d: u64| {
        if d == 0 {
            1.0
        } else {
            0.88 + 0.24 * (mix(d.wrapping_mul(0x9e37)) % 1_000) as f64 / 1_000.0
        }
    };
    // The live one's own: a day's curve, at its mean now, and the day's level.
    let shape = |at: i64| {
        let curve = 1.0 + 0.3 * (TAU * (at - now) as f64 / DAY).sin();
        let days = (now - at) as f64 / DAY;
        let blend = 0.5 - 0.5 * (std::f64::consts::PI * days.fract()).cos();
        curve * (level(days as u64) * (1.0 - blend) + level(days as u64 + 1) * blend)
    };
    let mut written = 0;
    // Each source's loops, one per subject that read it, for the swings below.
    let mut sources = std::collections::BTreeMap::<(String, String), Vec<Loop>>::new();
    for metric in THROUGHPUT {
        let tiers = [Tier::TenSeconds, Tier::OneMinute];
        let fine = store.series_since_at(metric, &tiers, 0).expect("the series");
        let mut subjects = std::collections::BTreeMap::<String, Vec<Read>>::new();
        for (tier, series) in tiers.iter().zip(fine) {
            for (subject, points) in series {
                subjects
                    .entry(subject)
                    .or_default()
                    .extend(points.into_iter().map(|(at, rows)| Read {
                        at,
                        width: tier.bucket_ms(),
                        rows,
                    }));
            }
        }
        for (subject, reads) in subjects {
            let Some(played) = Loop::of(reads, now) else {
                continue;
            };
            let mut at = played.first;
            while at > now - HISTORY_MS {
                // The tier a bucket this old is kept in, so the history is written as the leader would keep it.
                let width = Tier::ALL
                    .into_iter()
                    .find(|tier| tier.retention_ms() >= now - at)
                    .unwrap_or(Tier::OneHour)
                    .bucket_ms();
                at -= width;
                let delta = (played.between(at, at + width) * shape(at)).round();
                if delta > 0.0 {
                    write(|| store.record_delta(metric, &subject, at, delta));
                    written += 1;
                }
            }
            if *metric == ROWS_READ
                && let Some(source) = source_of(&subject)
            {
                sources.entry(source).or_default().push(played);
            }
        }
    }
    // How far each source's rate swung in each five-minute bucket of the history, as the leader records it from its
    // ten-second points while it still holds them: the loops are those points, played back.
    let five = Tier::FiveMinutes.bucket_ms();
    let mut swings = Vec::new();
    for ((group, source), loops) in sources {
        let began = loops.iter().map(|l| l.first).min().expect("a source has a loop");
        let mut bucket = Tier::FiveMinutes.align(now - HISTORY_MS);
        while bucket + five <= began {
            for tier in [Tier::TenSeconds, Tier::OneMinute] {
                let step = tier.bucket_ms();
                let mut rates: Vec<f64> = (bucket..bucket + five)
                    .step_by(step as usize)
                    .map(|at| {
                        let rows: f64 = loops.iter().map(|l| l.between(at, at + step)).sum();
                        rows * shape(at) * 1000.0 / step as f64
                    })
                    .collect();
                let (low, high) = smeltr::leader::throughput::swing(&mut rates);
                swings.push(Swing {
                    group: group.clone(),
                    source: source.clone(),
                    width_ms: step,
                    bucket_ms: bucket,
                    low,
                    high,
                });
            }
            bucket += five;
        }
    }
    write(|| store.record_swings(&swings));
    write(|| store.maintain(now));
    println!("{written} buckets of history, {} swings", swings.len());
}

/// The rows read metric, which a source's band is learned from.
const ROWS_READ: &str = "smeltr_rows_polled_total";

/// The group and source a subject of [`ROWS_READ`] names.
fn source_of(subject: &str) -> Option<(String, String)> {
    let labels: Vec<(String, String)> = serde_json::from_str(subject).ok()?;
    let get = |name: &str| labels.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone());
    Some((get("group")?, get("source")?))
}

/// One bucket a series holds: what was read from `at` for `width` milliseconds.
struct Read {
    at: i64,
    width: i64,
    rows: f64,
}

/// What one series read, from `first` for `span` milliseconds, repeated before and after it.
struct Loop {
    first: i64,
    span: i64,
    /// Each bucket's start relative to `first`, its width, and what was read before it began.
    reads: Vec<(i64, i64, f64)>,
    total: f64,
}

impl Loop {
    /// `reads` without the first bucket, which the series started part way into, and the one still filling at
    /// `now`; `None` when that leaves nothing.
    fn of(mut reads: Vec<Read>, now: i64) -> Option<Loop> {
        reads.sort_by_key(|r| r.at);
        reads.retain(|r| r.at + r.width <= now);
        let whole = reads.get(1..).filter(|r| !r.is_empty())?;
        let first = whole[0].at;
        let mut total = 0.0;
        let reads: Vec<_> = whole
            .iter()
            .map(|r| {
                let before = total;
                total += r.rows;
                (r.at - first, r.width, before)
            })
            .collect();
        let last = whole.last().expect("not empty");
        Some(Loop {
            first,
            span: last.at + last.width - first,
            reads,
            total,
        })
    }

    /// What the loop read between `from` and `to`.
    fn between(&self, from: i64, to: i64) -> f64 {
        self.upto(to) - self.upto(from)
    }

    /// What the loop read from `first` up to `t`, negative before it; a bucket read evenly through its width, and
    /// nothing read in a gap between buckets.
    fn upto(&self, t: i64) -> f64 {
        let off = t - self.first;
        let (laps, into) = (off.div_euclid(self.span), off.rem_euclid(self.span));
        let i = self.reads.partition_point(|r| r.0 <= into).saturating_sub(1);
        let (at, width, before) = self.reads[i];
        let rows = self.reads.get(i + 1).map_or(self.total, |r| r.2) - before;
        let part = ((into - at) as f64 / width as f64).min(1.0);
        laps as f64 * self.total + before + rows * part
    }
}

/// Runs a write to the registry, again while the leader's own write holds it. The leader keeps running: its sign-in
/// sessions live in memory, and a restart would end the recorder's. Any other error ends the run.
fn write(mut attempt: impl FnMut() -> Result<(), smeltr::leader::store::StoreError>) {
    for _ in 0..50 {
        match attempt() {
            Ok(()) => return,
            // SQLITE_BUSY ("database is locked") and SQLITE_LOCKED ("database table is locked"), which `StoreError`
            // carries only as their message.
            Err(e) if e.message.contains("is locked") => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => panic!("writing to the registry: {e}"),
        }
    }
    attempt().expect("a write to the registry");
}
