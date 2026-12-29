//! Each source and each destination timed alone through a deployed worker, over the link `bench/network` describes
//! and over none: `just connector-speed`. A source row reads what the harness seeded into the source's service and
//! delivers it to a sink on this host; a destination row takes what the harness sends a receiver on this host and
//! writes it to the destination's service. Only the leg under test crosses the shaped link, and the harness's own
//! ends take whatever the worker gives them, so a row measures the worker and the link, and the peer when it is the
//! one that saturates.
//!
//! ```mermaid
//! flowchart LR
//!   subgraph source row
//!     svc1[(service)] -- shaped link --> w1[worker] -- loopback --> sink
//!   end
//!   subgraph destination row
//!     sender -- loopback --> w2[worker] -- shaped link --> svc2[(service)]
//!   end
//! ```
//!
//! The worker is the shipped binary, a leader with its worker inside, deployed through its repository as an
//! administrator deploys. It runs as on a cloud host of one core: the whole worker on both hardware threads of the
//! first core, as on a c8i of 2 vCPUs (c8i, an AWS instance type with 2 GiB of memory for each vCPU), with one
//! transform thread for each hardware thread and the c8i's memory for each. The harness and the services share the
//! cores that remain. `BENCH_THREADS=2,4,8` runs each row on each count of hardware threads, in whole cores, so a
//! row that stops gaining names, under Bound by, what keeps the worker from its cores; the cores left to everything
//! else are those the largest count leaves. With more than one thread count, each row's records per thread-second must
//! stay within `SCALING_WITHIN` of the same connector's at its fewest threads, until something outside the worker
//! saturates ([`table::unscaled`]).
#![cfg(target_os = "linux")]

mod certs;
mod clock;
mod engines;
#[allow(dead_code)]
mod harness;
#[allow(dead_code)]
mod live;
#[allow(dead_code)]
mod panos;
#[allow(dead_code)]
mod reference;
mod table;

use std::io::{Read, Write};
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use clock::{Gauge, Paced, Ran, Speed, Sweep, ran_out_at};
use engines::results;
use harness::port::{free_loopback, free_port};
use harness::s2s::{Forwarder, V4};
use table::{Ended, Run, Subject};

/// One source or destination, as a row of the table.
struct Case {
    name: &'static str,
    /// The `tests/live/compose.live.yaml` services it uses, whose CPU is the peer's. A run pauses every other service
    /// until the run ends.
    services: &'static [&'static str],
    leg: Leg,
}

enum Leg {
    /// Seeds `rows` records of the corpus where the source reads them, under a name unique to this run, and returns
    /// the source's declaration and the corpus record it reads first. `None` when its service is not configured.
    Source(fn(run: &str, rows: u64) -> Option<(Value, u64)>),
    /// Grows the table `name` to at least `rows` rows. Returns the declaration of a source that reads it, and the
    /// number of rows it then has. The table is kept, and every run of that source reads it. `None` when its service is
    /// not configured.
    TableSource(fn(name: &str, rows: u64) -> Option<(Value, u64)>),
    /// Seeds a table under a name unique to this run, each row with its line in a column of its own rather than in
    /// `_raw`, and returns the declaration of a source that reads it in laps, so it never runs out.
    SqlSource(fn(run: &str, laps: &sql::Laps) -> Option<Value>),
    /// The destination's declaration, writing under a name unique to this run. `None` when its service is not
    /// configured.
    Destination(fn(run: &str) -> Option<Value>),
    /// A `Destination` fed the corpus's lines as they came, with no pipeline: each record is its `_raw`.
    LineDestination(fn(run: &str) -> Option<Value>),
    /// A `Destination` of metric records, which the Prometheus receiver feeds.
    MetricsDestination(fn(run: &str) -> Option<Value>),
    /// A receiver on this host, and how the harness sends it the corpus across the link.
    Receiver(Receiver, Sending),
}

/// How the harness sends a receiver the corpus.
enum Sending {
    /// Requests whose records each have their line in `_raw`.
    Requests(Push),
    /// Requests whose records are of the protocol's own shape, with no `_raw`.
    Records(Push),
    /// Syslog lines on connections held open.
    Syslog,
    /// Forwarders' connections held open, whose records each have their line in `_raw`.
    Forwarders(Push),
}

const CASES: &[Case] = &[
    Case {
        name: "kafka source",
        services: &["kafka", "kafka-2"],
        leg: Leg::Source(kafka::source),
    },
    Case {
        name: "s3 list source",
        services: &["seaweedfs"],
        leg: Leg::Source(s3::list_source),
    },
    Case {
        name: "s3 sqs source",
        services: &["objects", "seaweedfs", "elasticmq"],
        leg: Leg::Source(s3::sqs_source),
    },
    Case {
        name: "gcs list source",
        services: &["fake-gcs-bulk"],
        leg: Leg::Source(gcs::list_source),
    },
    Case {
        name: "gcs pubsub source",
        services: &["fake-gcs-bulk", "pubsub"],
        leg: Leg::Source(gcs::pubsub_source),
    },
    Case {
        name: "azure blob list source",
        services: &["azurite"],
        leg: Leg::Source(azure::list_source),
    },
    Case {
        name: "azure blob queue source",
        services: &["azurite"],
        leg: Leg::Source(azure::queue_source),
    },
    Case {
        name: "sftp source",
        services: &["sftp"],
        leg: Leg::Source(sftp::source),
    },
    Case {
        name: "postgres source",
        services: &["postgres"],
        leg: Leg::SqlSource(sql::postgres),
    },
    Case {
        name: "mysql source",
        services: &["mysql"],
        leg: Leg::SqlSource(sql::mysql),
    },
    Case {
        name: "mariadb source",
        services: &["mariadb"],
        leg: Leg::SqlSource(sql::mariadb),
    },
    Case {
        name: "delta source",
        services: &["trino", "polaris", "seaweedfs"],
        leg: Leg::TableSource(tables::delta),
    },
    Case {
        name: "iceberg source",
        services: &["trino", "polaris", "seaweedfs"],
        leg: Leg::TableSource(tables::iceberg),
    },
    Case {
        name: "http receiver",
        services: &[],
        leg: Leg::Receiver(receivers::http, Sending::Requests(receivers::HTTP)),
    },
    Case {
        name: "hec receiver",
        services: &[],
        leg: Leg::Receiver(receivers::hec, Sending::Requests(receivers::HEC)),
    },
    Case {
        name: "s2s receiver",
        services: &[],
        leg: Leg::Receiver(receivers::s2s, Sending::Forwarders(receivers::S2S)),
    },
    Case {
        name: "elastic receiver",
        services: &[],
        leg: Leg::Receiver(receivers::elastic, Sending::Requests(receivers::ELASTIC)),
    },
    Case {
        name: "otlp receiver",
        services: &[],
        leg: Leg::Receiver(receivers::otlp, Sending::Records(receivers::OTLP)),
    },
    Case {
        name: "prometheus receiver",
        services: &[],
        leg: Leg::Receiver(receivers::prometheus, Sending::Records(receivers::PROMETHEUS)),
    },
    Case {
        name: "syslog receiver",
        services: &[],
        leg: Leg::Receiver(receivers::syslog, Sending::Syslog),
    },
    Case {
        name: "kafka destination",
        services: &["kafka", "kafka-2"],
        leg: Leg::Destination(kafka::destination),
    },
    Case {
        name: "elasticsearch destination",
        services: &["elasticsearch", "elasticsearch-2"],
        leg: Leg::Destination(elastic::destination),
    },
    Case {
        name: "splunk hec destination",
        services: &["splunk"],
        // Each line is sent as its event, as it came, as the engine benchmark's HEC row sends it: json_app's record
        // would go as indexed fields, which a single Splunk indexes too unsteadily to time.
        leg: Leg::LineDestination(splunk::hec),
    },
    Case {
        name: "http destination",
        services: &["splunk"],
        leg: Leg::Destination(splunk::http),
    },
    Case {
        name: "s3 destination",
        services: &["seaweedfs"],
        leg: Leg::Destination(s3::destination),
    },
    Case {
        name: "gcs destination",
        services: &["fake-gcs-bulk"],
        leg: Leg::Destination(gcs::destination),
    },
    Case {
        name: "azure blob destination",
        services: &["azurite"],
        leg: Leg::Destination(azure::destination),
    },
    Case {
        name: "sftp destination",
        services: &["sftp"],
        leg: Leg::Destination(sftp::destination),
    },
    Case {
        name: "iceberg destination",
        services: &["polaris", "seaweedfs"],
        leg: Leg::Destination(s3::iceberg),
    },
    Case {
        name: "delta destination",
        services: &["seaweedfs"],
        leg: Leg::Destination(s3::delta),
    },
    Case {
        name: "postgres destination",
        services: &["postgres"],
        leg: Leg::Destination(sql::postgres_destination),
    },
    Case {
        name: "otlp destination",
        services: &["otel-collector"],
        leg: Leg::Destination(otlp),
    },
    Case {
        name: "remote write destination",
        services: &["prometheus"],
        leg: Leg::MetricsDestination(remote_write),
    },
];

/// The records a row moves before its clock starts: the worker's start, its first connection and its heap's growth
/// are not what it sustains.
fn warm(rows: u64) -> u64 {
    rows / 10
}

/// How long a row may move nothing before it is given up.
const PATIENCE: Duration = Duration::from_secs(120);

/// Record `i` of the corpus: one line of a service's JSON log.
fn line(i: u64) -> String {
    (reference::json_app::PIPELINE.line)(i)
}

/// Returns the mean size in bytes of the records `line` makes, over the records each check sends.
fn mean_bytes(line: Line) -> f64 {
    let bytes: usize = (0..engines::CHECK_ROWS).map(|i| line(i).len()).sum();
    bytes as f64 / engines::CHECK_ROWS as f64
}

/// What a row's worker runs between its source and its destination.
struct Pipeline {
    steps: Value,
    /// Records it delivers for each record it reads.
    kept: f64,
}

/// Returns the pipeline a row's worker runs: `json_app` over records that hold a line of the corpus in `_raw`, the
/// first of them `first`, or pass-through for `None`. `kept` is measured over the `rows` records from `first`.
fn pipeline(first: Option<u64>, rows: u64) -> Pipeline {
    let Some(first) = first else {
        return Pipeline {
            steps: json!([]),
            kept: 1.0,
        };
    };
    let w = (engines::WORKLOADS.iter())
        .find(|w| w.name == "json_app")
        .expect("the json_app workload");
    Pipeline {
        steps: (w.steps)(),
        kept: engines::kept(w, first, rows) as f64 / rows as f64,
    }
}

/// A row of the corpus's lines runs json_app and counts the debug lines it drops among the records it reads. A row of
/// other records passes every one through, and every one is delivered.
#[test]
fn a_row_of_lines_runs_json_app_and_counts_what_it_drops() {
    let lines = pipeline(Some(0), 10_000);
    assert_ne!(lines.steps, json!([]), "a row of lines ran no pipeline");
    assert!(
        lines.kept > 0.8 && lines.kept < 0.95,
        "json_app kept {} of the corpus, not the lines above debug",
        lines.kept
    );
    let later = pipeline(Some(7_000), 1_000);
    let above_debug = (7_000..8_000).filter(|&i| serde_json::from_str::<Value>(&line(i)).unwrap()["level"] != "debug");
    let (kept, read) = ((later.kept * 1_000.0).round() as usize, above_debug.count());
    assert_eq!(
        kept, read,
        "json_app kept {kept} of 1000 records read, not the {read} above debug"
    );
    let other = pipeline(None, 10_000);
    assert_eq!(other.steps, json!([]), "a row of other records ran a pipeline");
    assert!(other.kept == 1.0, "a pass-through dropped records");
}

/// A process runs until it exits, and not after, reaped or not.
#[test]
fn running_ends_when_a_process_exits() {
    assert!(running(std::process::id()));
    let mut child = Command::new("true").spawn().unwrap();
    let pid = child.id();
    harness::wait::wait_until("true to exit", Duration::from_secs(10), || !running(pid));
    child.wait().unwrap();
    assert!(!running(pid), "a reaped process runs");
}

/// A worker that exited fails its row with what its console says, rather than leaving its row to wait for records.
#[test]
#[should_panic(expected = "exited-worker: the worker exited: smeltr: refusing to start")]
fn check_fails_once_the_worker_exits() {
    let data_dir = repo().join("target/connector-speed/exited-worker");
    std::fs::create_dir_all(&data_dir).unwrap();
    let console = "smeltr: refusing to start -- the metrics endpoint could not listen";
    std::fs::write(data_dir.join("console.log"), console).unwrap();
    let mut process = Command::new("true");
    std::os::unix::process::CommandExt::process_group(&mut process, 0);
    let process = process.spawn().unwrap();
    let pid = process.id();
    let worker = Smeltr {
        process,
        data_dir,
        rest: Vec::new(),
        transform: Vec::new(),
        metrics: 0,
    };
    harness::wait::wait_until("true to exit", Duration::from_secs(10), || !running(pid));
    worker.check("exited-worker");
}

/// The Splunk HEC destination's row sends each line as it came, with no pipeline, so no member is an indexed field.
#[test]
fn the_splunk_hec_row_sends_each_line_as_it_came() {
    let hec = CASES
        .iter()
        .find(|c| c.name == "splunk hec destination")
        .expect("the HEC destination's row");
    assert!(
        matches!(hec.leg, Leg::LineDestination(_)),
        "the HEC destination's row runs json_app"
    );
}

/// The files put, once decompressed, are the corpus's first records in order, each once, under the names returned.
#[test]
fn put_files_puts_the_corpus_once_in_order() {
    let rows = 3 * FILE_ROWS + 7;
    let put = std::sync::Mutex::new(Vec::new());
    let names = put_files(rows, |name, body| put.lock().unwrap().push((name.to_string(), body)));
    let mut put = put.into_inner().unwrap();
    put.sort();
    assert_eq!(
        names,
        [
            "000000.ndjson.zst",
            "000001.ndjson.zst",
            "000002.ndjson.zst",
            "000003.ndjson.zst"
        ]
    );
    assert_eq!(
        put.iter().map(|p| p.0.clone()).collect::<Vec<_>>(),
        names,
        "a file was not put once"
    );
    let lines: String = put
        .into_iter()
        .map(|p| String::from_utf8(zstd::decode_all(&p.1[..]).unwrap()).unwrap())
        .collect();
    let corpus: String = (0..rows).map(|i| line(i) + "\n").collect();
    assert!(
        lines == corpus,
        "the files do not hold the corpus's first {rows} records in order"
    );
}

#[test]
#[ignore = "run by `just connector-speed`"]
fn speed() {
    stop_dead_harnesses();
    let me = std::process::id().to_string();
    let _stopping = on_stop(move || stop_harnesses(|harness| harness == me));
    let per_core = engines::cores_by_cpu()[0].len();
    // Unset, a sweep runs one core's threads, each order of the thread counts once.
    let sweep = Sweep::from_env(per_core, vec![per_core], 2);
    let cores = Cores::of(engines::cores_by_cpu(), *sweep.threads.iter().max().unwrap());
    cores.confine(0);
    let only = std::env::var("CONNECTOR").ok();
    let cases: Vec<&Case> = CASES
        .iter()
        .filter(|c| only.as_deref().is_none_or(|o| c.name.contains(o)))
        .collect();
    let passes: &[Link] = match std::env::var("CONNECTOR_LINK").as_deref() {
        Err(_) | Ok("bare") => &[Link::Bare],
        Ok("shaped") => &[Link::Shaped],
        Ok("both") => &[Link::Shaped, Link::Bare],
        Ok(other) => panic!("CONNECTOR_LINK is bare, shaped or both, not {other}"),
    };
    // Bare again however the run ends: the live tests share these services.
    let _bare = BareAfter;
    let used: Vec<&str> = cases.iter().flat_map(|c| c.services).copied().collect();
    let _pinned = Pinned::off(&cores, &used);
    let mut runs: Vec<Run> = Vec::new();
    let hosts = results::hosts(&[]);
    // A connector row publishes no files.
    let write = |complete: bool, runs: &[Run]| {
        results::write(&results::collect(complete, &hosts, &[], &[], runs, &[], |_| {
            Default::default()
        }))
    };
    let linked: Vec<Vec<(&Case, Link)>> = (cases.iter())
        .map(|&c| passes.iter().map(|&l| (c, l)).collect())
        .collect();
    sweep.run(
        &linked,
        |(case, link), n, round| {
            let name = case.name.replace(' ', "-");
            format!("cs-{name}-{}-{n}t-{round}-{}", link.label(), std::process::id())
        },
        |_, records| records,
        |(case, link), run, records, n| {
            link.apply();
            let removing = on_stop({
                let (services, run) = (case.services, run.to_string());
                move || remove(services, &run)
            });
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                time_row(case, run, records, link, &cores.with(n))
            }));
            drop(removing);
            try_remove(case.services, run);
            // A row whose service is not running has no speed.
            match ran.map_err(|panic| panic_message(&panic))? {
                Some(Ran::Timed(m)) => Ok(Ran::Timed(Some(m))),
                Some(Ran::RanOut { sustained }) => Ok(Ran::RanOut { sustained }),
                None => Ok(Ran::Timed(None)),
            }
        },
        // A row that fails is a row of the table, and the rows after it still run.
        |(case, link), threads, result| {
            let subject = Subject {
                engine: "smeltr",
                ran: format!("{} {}", case.name, link.label()),
                ceiling: None,
            };
            let ended = match result {
                Ok(Some(m)) => Ended::Measured(m),
                Ok(None) => Ended::Skipped,
                Err(why) => Ended::Failed(why),
            };
            if let Ended::Measured(m) = &ended {
                let share = table::of_fewest(&runs, &subject, m) * 100.0;
                println!(
                    "{:<24} {:<6} {threads}t {share:>4.0}% {}",
                    case.name,
                    link.label(),
                    m.row()
                );
            }
            runs.push(Run {
                subject,
                threads,
                ended,
            });
            write(false, &runs);
        },
    );
    println!("\n{}", table::markdown(&runs));
    write(true, &runs);
    println!("results: {}", results::path().display());
    let failed = table::failed(&runs);
    assert_eq!(failed, 0, "{failed} rows failed; the table says which and why");
    let unscaled = table::unscaled(&runs);
    assert!(unscaled.is_empty(), "rows that did not scale:\n{}", unscaled.join("\n"));
}

/// What a panic said, as `panic!` formats it.
fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

/// First unpauses what a killed run left paused, then pauses every live service that no row of the run uses, and keeps
/// every other live container off the transform cores. A paused service keeps its data and uses no CPU. When it is
/// dropped, it unpauses the services and gives each container back the CPUs it had, because the live tests share these
/// services. When a signal stops the harness, the services are unpaused but the containers keep the CPUs the run gave
/// them.
struct Pinned {
    had: Vec<(String, String)>,
    paused: Vec<String>,
    _unpause: OnStop,
}

impl Pinned {
    fn off(cores: &Cores, used: &[&str]) -> Pinned {
        // A run killed outright never unpauses its services, and a row cannot use a paused one.
        let left: Vec<String> = compose(&["ps", "--services", "--status", "paused"])
            .split_whitespace()
            .map(String::from)
            .collect();
        each("unpause", &left);
        let paused: Vec<String> = (compose(&["ps", "--services"]).split_whitespace())
            .filter(|service| !used.contains(service))
            .map(String::from)
            .collect();
        // Registered before the services pause, so a signal while they pause still unpauses them.
        let _unpause = on_stop({
            let paused = paused.clone();
            move || each("unpause", &paused)
        });
        each("pause", &paused);
        let ids: Vec<String> = compose(&["ps", "-q"]).split_whitespace().map(String::from).collect();
        let had = ids.into_iter().map(|id| {
            let out = Command::new("docker")
                .args(["inspect", "-f", "{{.HostConfig.CpusetCpus}}", &id])
                .output()
                .expect("docker runs");
            (id, String::from_utf8(out.stdout).unwrap().trim().to_string())
        });
        let pinned = Pinned {
            had: had.collect(),
            paused,
            _unpause,
        };
        for (id, _) in &pinned.had {
            assert!(
                cpuset(id, &cores.rest_list()),
                "could not keep container {id} off the transform cores"
            );
        }
        pinned
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        // Docker reads an empty set as every CPU, so one the container never had is given back as all of them.
        let all = std::fs::read_to_string("/sys/devices/system/cpu/online").expect("online CPUs");
        for (id, cpus) in &self.had {
            if !cpuset(id, if cpus.is_empty() { all.trim() } else { cpus }) {
                eprintln!("could not give container {id} back its CPUs");
            }
        }
        each("unpause", &self.paused);
    }
}

/// Runs `docker compose <verb>` for `services`, if there are any. It reports a failure instead of panicking, because it
/// runs while a run unwinds.
fn each(verb: &str, services: &[String]) {
    if services.is_empty() {
        return;
    }
    let done = Command::new("docker")
        .args(["compose", "-f", "tests/live/compose.live.yaml", verb])
        .args(services)
        .current_dir(repo())
        .stdout(Stdio::null())
        .status();
    if !done.is_ok_and(|s| s.success()) {
        eprintln!("could not {verb} {}", services.join(" "));
    }
}

/// Puts container `id` on `cpus`; whether it took.
fn cpuset(id: &str, cpus: &str) -> bool {
    Command::new("docker")
        .args(["update", "--cpuset-cpus", cpus, id])
        .stdout(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Takes the link away when dropped.
struct BareAfter;

impl Drop for BareAfter {
    fn drop(&mut self) {
        let _ = Command::new(repo().join("bench/bench-network.sh"))
            .args(["off", "tests/live/compose.live.yaml"])
            .current_dir(repo())
            .status();
    }
}

/// What a row cost while it was timed.
#[derive(Default)]
struct Measured {
    /// The engine timed.
    engine: &'static str,
    /// Records read while it was timed.
    rows: u64,
    /// Records delivered while it was timed.
    delivered_while_timed: u64,
    /// From the start of its warm-up to the start of its timing.
    warm: Duration,
    /// The bytes the harness put in for the records read while it was timed.
    bytes_in: u64,
    /// The bytes the harness received while it was timed; `None` when the output went where the harness does not
    /// count it.
    bytes_out: Option<u64>,
    wall: Duration,
    /// Hardware threads the engine ran on.
    threads: usize,
    /// CPU seconds the engine used.
    cpu: f64,
    /// The most memory the engine held, from its start.
    peak: u64,
    /// CPU seconds of the transform threads, together.
    transform: f64,
    /// The worker's busiest other thread, and its CPU seconds.
    busiest: (String, f64),
    /// The service the peer's busiest thread runs in, and its CPU seconds.
    peer: (&'static str, f64),
    /// CPU seconds of the peer's containers together, processes that came and went included: a peer that spreads its
    /// work over many short-lived processes saturates no one thread.
    service: f64,
    /// How busy the cores everything but the transform shares were, the harness's own work included: near 100%, the
    /// host, not the worker, set the row's speed.
    rest: f64,
    /// How busy the transform cores were: near 100%, the worker used every core it was given.
    cores: f64,
    /// Records delivered in the whole run, for an engine whose sender stops: all that the pipeline makes of the records
    /// the engine took.
    delivered: u64,
    /// How many times smaller the engine's gzip made what it delivered; `None` when it does not gzip it.
    compression: Option<f64>,
}

impl Paced for Measured {
    fn speed(&self) -> Option<Speed> {
        Some(Speed {
            rate: self.rows_per_sec(),
            warm: self.warm,
        })
    }
}

/// A row whose service is not running gives no speed.
impl Paced for Option<Measured> {
    fn speed(&self) -> Option<Speed> {
        self.as_ref().and_then(Paced::speed)
    }
}

impl Measured {
    fn rows_per_sec(&self) -> f64 {
        self.rows as f64 / self.wall.as_secs_f64()
    }

    /// Returns the records moved for each second of each hardware thread the worker runs on; time the worker spends
    /// waiting lowers it.
    fn records_per_thread_sec(&self) -> f64 {
        self.rows_per_sec() / self.threads as f64
    }

    /// True when the peer or the harness's cores saturated, whether or not the worker did too.
    fn outside(&self) -> bool {
        self.shares().2 >= 0.9 || self.rest >= 0.9
    }

    /// Cores' worth of CPU the engine used.
    fn cpu_cores(&self) -> f64 {
        self.cpu / self.wall.as_secs_f64()
    }

    /// Returns the share of its hardware threads the engine's CPU filled, from 0 to 1, for an engine on a host whose
    /// idle time this host cannot read.
    fn cpu_share(&self) -> f64 {
        self.cpu_cores() / self.threads as f64
    }

    /// Cores' worth of CPU the peer used.
    fn service_cores(&self) -> f64 {
        self.service / self.wall.as_secs_f64()
    }

    fn mb_in_per_sec(&self) -> f64 {
        self.bytes_in as f64 / self.wall.as_secs_f64() / 1e6
    }

    fn mb_out_per_sec(&self) -> Option<f64> {
        (self.bytes_out).map(|b| b as f64 / self.wall.as_secs_f64() / 1e6)
    }

    /// A share of one core, for each of a transform thread on average, the busiest other thread and the peer.
    fn shares(&self) -> (f64, f64, f64) {
        let w = self.wall.as_secs_f64();
        (
            self.transform / w / self.threads as f64,
            self.busiest.1 / w,
            self.peer.1 / w,
        )
    }

    /// What saturated: the transform threads, another thread of the worker or the peer, at nine tenths of a core or
    /// more; else the cores the harness shares, or the worker's own, at nine tenths busy. None is `waits`: the row
    /// waits on round trips, polls, acknowledgements or a lock.
    fn bound(&self) -> String {
        let (t, b, p) = self.shares();
        if t >= 0.9 {
            format!("{} transform", self.engine)
        } else if b >= 0.9 {
            format!("{} {}", self.engine, self.busiest.0.trim_start_matches("smeltr-"))
        } else if p >= 0.9 {
            format!("{} thread", self.peer.0)
        } else if self.rest >= 0.9 {
            "harness cores".into()
        } else if self.cores >= 0.9 {
            format!("{} cores", self.engine)
        } else {
            "nothing saturated".into()
        }
    }

    fn row(&self) -> String {
        format!(
            "{:>9.0} rows/s {:>7.1} MB/s {:>9.0} records/thread-s {:>5.1} service cores  bound: {}",
            self.rows_per_sec(),
            self.mb_in_per_sec(),
            self.records_per_thread_sec(),
            self.service_cores(),
            self.bound()
        )
    }
}

/// Whether the services sit behind `bench/network`'s link or none.
#[derive(Clone, Copy, PartialEq)]
enum Link {
    Shaped,
    Bare,
}

impl Link {
    fn label(self) -> &'static str {
        match self {
            Link::Shaped => "shaped",
            Link::Bare => "bare",
        }
    }

    fn apply(self) {
        let state = match self {
            Link::Shaped => "on",
            Link::Bare => "off",
        };
        shape(&[state, "tests/live/compose.live.yaml"]);
    }
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// `docker compose -f tests/live/compose.live.yaml ARGS`, and what it printed.
fn compose(args: &[&str]) -> String {
    let out = Command::new("docker")
        .args(["compose", "-f", "tests/live/compose.live.yaml"])
        .args(args)
        .current_dir(repo())
        .output()
        .expect("docker runs");
    assert!(
        out.status.success(),
        "docker compose {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A container. One the harness started is removed, with its volumes, when dropped: NiFi's image keeps its repositories
/// in volumes of their own.
struct Container {
    id: String,
    /// What it runs, as the Bound by column names it.
    service: &'static str,
    /// The Docker it runs on: another host's (`engine_host`), or this one's.
    host: Option<String>,
    /// The harness started it, rather than `just live-up`.
    started: bool,
}

impl Drop for Container {
    fn drop(&mut self) {
        if !self.started {
            return;
        }
        let _ = engines::docker(self.host.as_deref())
            .args(["rm", "-f", "-v", &self.id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

impl Container {
    /// Runs `docker`, returning the container it started.
    fn run(mut docker: Command, run: &str, host: Option<&str>, service: &'static str) -> Container {
        let out = docker.output().expect("docker runs");
        assert!(
            out.status.success(),
            "{run}: the container did not start: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Container {
            id: String::from_utf8(out.stdout).unwrap().trim().to_string(),
            service,
            host: host.map(str::to_string),
            started: true,
        }
    }

    /// Panics with the end of the container's log once it has stopped.
    fn check(&self, what: &str) {
        let out = engines::docker(self.host.as_deref())
            .args([
                "inspect",
                "-f",
                "{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}",
                &self.id,
            ])
            .output()
            .expect("docker runs");
        let state = String::from_utf8_lossy(&out.stdout);
        let state: Vec<&str> = state.split_whitespace().collect();
        if state.first() != Some(&"true") {
            let why = match state[..] {
                [_, "true", _] => "out of memory".to_string(),
                [_, _, code] => format!("exit {code}"),
                _ => "gone".to_string(),
            };
            panic!("{what}: the container stopped ({why}): {}", self.log_tail());
        }
    }

    fn log_tail(&self) -> String {
        let out = engines::docker(self.host.as_deref())
            .args(["logs", "--tail", "20", &self.id])
            .output()
            .expect("docker runs");
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr)
    }

    /// The number `script` prints, run by the container's shell.
    fn number(&self, script: &str) -> u64 {
        let out = engines::docker(self.host.as_deref())
            .args(["exec", &self.id, "sh", "-c", script])
            .output()
            .expect("docker runs");
        let text = String::from_utf8_lossy(&out.stdout);
        text.trim()
            .parse()
            .unwrap_or_else(|_| panic!("{script} printed {text:?}, not a number"))
    }

    /// What the engine in this container has used, each thread named as its process names it. A container on
    /// another host shows no threads.
    fn used(&self) -> Used<String> {
        let (cpu, peak) = self.usage();
        let threads = match self.host {
            Some(_) => Vec::new(),
            None => (cgroup_threads(&self.id).into_iter())
                .map(|(tid, cpu)| {
                    let name = std::fs::read_to_string(format!("/proc/{tid}/comm")).unwrap_or_default();
                    (tid, name.trim().to_string(), cpu)
                })
                .collect(),
        };
        Used { threads, cpu, peak }
    }

    /// CPU seconds and the most memory the container has used, as its cgroup counts them.
    fn usage(&self) -> (f64, u64) {
        if let Some(host) = &self.host {
            // Another host's cgroups, read from inside the container, whose own they are.
            let out = engines::docker(Some(host))
                .args([
                    "exec",
                    &self.id,
                    "cat",
                    "/sys/fs/cgroup/cpu.stat",
                    "/sys/fs/cgroup/memory.peak",
                ])
                .output()
                .expect("docker runs");
            let text = String::from_utf8_lossy(&out.stdout);
            let usec: f64 = text
                .lines()
                .find_map(|l| l.strip_prefix("usage_usec "))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0.0);
            let peak = text.lines().last().and_then(|l| l.trim().parse().ok()).unwrap_or(0);
            return (usec / 1e6, peak);
        }
        // cgroup v2 under systemd, then v1.
        let peak = [
            format!("/sys/fs/cgroup/system.slice/docker-{}.scope/memory.peak", self.id),
            format!("/sys/fs/cgroup/memory/docker/{}/memory.max_usage_in_bytes", self.id),
        ]
        .iter()
        .find_map(|p| std::fs::read_to_string(p).ok()?.trim().parse().ok())
        .unwrap_or(0);
        (cgroup_cpu(&self.id), peak)
    }
}

/// Returns the containers `just live-up` runs for `services`; the harness leaves them running.
fn containers(services: &[&'static str]) -> Vec<Container> {
    services
        .iter()
        .flat_map(|&service| {
            let ids: Vec<Container> = (compose(&["ps", "-q", service]).split_whitespace())
                .map(|id| Container {
                    id: id.to_string(),
                    service,
                    host: None,
                    started: false,
                })
                .collect();
            assert!(!ids.is_empty(), "{service} is not running: `just live-up` starts it");
            ids
        })
        .collect()
}

/// Returns the CPU seconds container `id` has used, from its cgroup, which counts every process that ran in it,
/// those that have exited too.
fn cgroup_cpu(id: &str) -> f64 {
    // cgroup v2 under systemd, then v1.
    let v2 = format!("/sys/fs/cgroup/system.slice/docker-{id}.scope/cpu.stat");
    if let Ok(stat) = std::fs::read_to_string(&v2) {
        let usec: f64 = stat
            .lines()
            .find_map(|l| l.strip_prefix("usage_usec "))
            .and_then(|v| v.trim().parse().ok())
            .expect("cpu.stat holds usage_usec");
        return usec / 1e6;
    }
    let v1 = format!("/sys/fs/cgroup/cpuacct/docker/{id}/cpuacct.usage");
    let nsec: f64 = std::fs::read_to_string(&v1)
        .unwrap_or_else(|_| {
            panic!(
                "no cgroup for container {id} at {v2} or {v1}. Docker Desktop runs containers in a VM of its \
                 own, out of this host's sight: use Docker Engine on this host"
            )
        })
        .trim()
        .parse()
        .unwrap();
    nsec / 1e9
}

/// Returns every thread in container `id`, each with the CPU seconds it has used.
fn cgroup_threads(id: &str) -> Vec<(i32, f64)> {
    // The cgroups `cgroup_cpu` reads: v2 under systemd, and v1 when there is no v2.
    let tids = std::fs::read_to_string(format!("/sys/fs/cgroup/system.slice/docker-{id}.scope/cgroup.threads"))
        .or_else(|_| std::fs::read_to_string(format!("/sys/fs/cgroup/cpuacct/docker/{id}/tasks")))
        .unwrap_or_else(|_| panic!("no cgroup for container {id}: run Docker Engine on this machine"));
    (tids.lines().filter_map(|t| t.parse().ok()))
        // `/proc/{tid}/stat` would give the whole process's CPU for the thread that leads it.
        .map(|tid: i32| (tid, stat_cpu(&format!("{tid}/task/{tid}"))))
        .collect()
}

/// Returns the thread in `now` that used the most CPU seconds since `before`, as its service and those seconds, or
/// `("", 0.0)` when `now` is empty; a thread missing from `before` counts all the CPU seconds it has used.
fn busiest_since(before: &[(i32, &'static str, f64)], now: &[(i32, &'static str, f64)]) -> (&'static str, f64) {
    (now.iter())
        .map(|&(tid, service, cpu)| (service, cpu - before.iter().find(|t| t.0 == tid).map_or(0.0, |t| t.2)))
        .fold(("", 0.0), |most, t| if t.1 > most.1 { t } else { most })
}

/// The worker's cores, and the cores the harness and the services share.
#[derive(Clone)]
struct Cores {
    /// Every hardware thread of the worker's cores, one transform thread for each. The whole worker runs on these, as
    /// on a host with that many.
    transform: Vec<usize>,
    rest: Vec<usize>,
}

impl Cores {
    /// Returns the first cores of `cores`, each as the list of its hardware threads, that together hold `threads`
    /// hardware threads. Panics when no first whole cores hold exactly that many.
    fn of(cores: Vec<Vec<usize>>, threads: usize) -> Cores {
        let mut cores = cores.into_iter();
        let mut transform = Vec::new();
        while transform.len() < threads
            && let Some(core) = cores.next()
        {
            transform.extend(core);
        }
        assert_eq!(
            transform.len(),
            threads,
            "the first whole cores of this host do not hold exactly {threads} hardware threads"
        );
        let rest: Vec<usize> = cores.flatten().collect();
        assert!(
            !rest.is_empty(),
            "{threads} transform threads leave nothing for the rest"
        );
        Cores { transform, rest }
    }

    /// Returns these cores with the transform hardware threads cut to the first `threads`, in whole cores. The other
    /// fields stay as they are.
    fn with(&self, threads: usize) -> Cores {
        Cores {
            transform: self.transform[..threads].to_vec(),
            rest: self.rest.clone(),
        }
    }

    fn rest_list(&self) -> String {
        self.rest.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(",")
    }

    /// Puts thread `tid` (0 for this one) on the cores everything but the transform shares. What it starts inherits
    /// them.
    fn confine(&self, tid: i32) {
        set_affinity(tid, &self.rest);
    }
}

/// `0-3,5`: the CPUs it names.
fn cpu_list(s: &str) -> Vec<usize> {
    s.trim()
        .split(',')
        .flat_map(|part| match part.split_once('-') {
            Some((a, b)) => (a.parse().unwrap()..=b.parse().unwrap()).collect::<Vec<usize>>(),
            None => vec![part.parse().unwrap()],
        })
        .collect()
}

fn set_affinity(tid: i32, cpus: &[usize]) {
    // SAFETY: `set` is a zeroed `cpu_set_t` with only the given bits set, as `sched_setaffinity` reads it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for &c in cpus {
            libc::CPU_SET(c, &mut set);
        }
        assert_eq!(
            libc::sched_setaffinity(tid, size_of::<libc::cpu_set_t>(), &set),
            0,
            "pin thread {tid} to {cpus:?}"
        );
    }
}

/// Seconds `cpus` have been idle, together, from `/proc/stat`.
fn idle(cpus: &[usize]) -> f64 {
    // SAFETY: `sysconf` reads a constant.
    let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    let stat = std::fs::read_to_string("/proc/stat").expect("/proc/stat");
    let ticks: u64 = stat
        .lines()
        .filter_map(|l| {
            let mut fields = l.split(' ');
            let cpu: usize = fields.next()?.strip_prefix("cpu")?.parse().ok()?;
            // idle and iowait, the 4th and 5th.
            cpus.contains(&cpu)
                .then(|| fields.skip(3).take(2).map(|t| t.parse::<u64>().unwrap()).sum::<u64>())
        })
        .sum();
    ticks as f64 / tick
}

/// CPU seconds of `/proc/{path}/stat`'s process or thread, or 0 once it is gone.
fn stat_cpu(path: &str) -> f64 {
    // SAFETY: `sysconf` reads a constant.
    let tick = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{path}/stat")) else {
        return 0.0;
    };
    // utime and stime, the 14th and 15th fields; the 2nd, the command, may hold spaces and ends at the last `)`.
    let rest = &stat[stat.rfind(')').unwrap() + 2..];
    let ticks: u64 = rest
        .split(' ')
        .skip(11)
        .take(2)
        .map(|t| t.parse::<u64>().unwrap())
        .sum();
    ticks as f64 / tick
}

/// Each thread of process `pid`: its id, its name and its CPU seconds.
fn threads(pid: u32) -> Vec<(i32, String, f64)> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    tasks
        .flatten()
        .filter_map(|t| {
            let tid: i32 = t.file_name().to_str()?.parse().ok()?;
            let name = std::fs::read_to_string(format!("/proc/{pid}/task/{tid}/comm")).ok()?;
            Some((tid, name.trim().to_string(), stat_cpu(&format!("{pid}/task/{tid}"))))
        })
        .collect()
}

/// The transform thread's name, as `comm` holds it: fifteen bytes of `smeltr-transform-0`.
const TRANSFORM_THREAD: &str = "smeltr-transfor";

/// What an engine or its peer has used: its threads, each with its id, its name and its CPU seconds; its CPU seconds in
/// all; and the most memory it has held.
#[derive(Default)]
struct Used<Name> {
    threads: Vec<(i32, Name, f64)>,
    cpu: f64,
    peak: u64,
}

impl Used<String> {
    /// Returns what process `pid` has used, or nothing when the process does not exist.
    fn process(pid: Option<u32>) -> Used<String> {
        let Some(pid) = pid else {
            return Used::default();
        };
        // `VmHWM`, the most memory the process has held, in kB.
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
        let peak_kb: u64 = (status.lines().find_map(|l| l.strip_prefix("VmHWM:")))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
            .unwrap_or(0);
        Used {
            threads: threads(pid),
            cpu: stat_cpu(&pid.to_string()),
            peak: peak_kb * 1024,
        }
    }
}

impl Used<&'static str> {
    /// What the peer's containers have used, each thread under the name of its service. A container on another host
    /// shows no threads.
    fn containers(peer: &[Container]) -> Used<&'static str> {
        let threads = (peer.iter().filter(|c| c.host.is_none()))
            .flat_map(|c| {
                cgroup_threads(&c.id)
                    .into_iter()
                    .map(|(tid, cpu)| (tid, c.service, cpu))
            })
            .collect();
        Used {
            threads,
            cpu: peer.iter().map(|c| c.usage().0).sum(),
            peak: 0,
        }
    }
}

/// A snapshot of what the engine and the peer have used.
struct Usage {
    at: Instant,
    threads: Vec<(i32, String, f64)>,
    cpu: f64,
    peak: u64,
    peer: Vec<(i32, &'static str, f64)>,
    service: f64,
    /// Seconds the cores everything but the transform shares have been idle, together.
    rest_idle: f64,
    rest_cores: usize,
    /// Seconds the transform cores have been idle, together.
    transform_idle: f64,
    transform_cores: usize,
}

impl Usage {
    /// Returns what `engine`, running on `transform`, and `peer` have used, and how long the cores of `transform` and of
    /// `rest` (the cores the harness and the services share) have been idle.
    fn now(engine: Used<String>, peer: Used<&'static str>, transform: &[usize], rest: &[usize]) -> Usage {
        Usage {
            at: Instant::now(),
            threads: engine.threads,
            cpu: engine.cpu,
            peak: engine.peak,
            peer: peer.threads,
            service: peer.cpu,
            rest_idle: idle(rest),
            rest_cores: rest.len(),
            transform_idle: idle(transform),
            transform_cores: transform.len(),
        }
    }

    /// Returns what was used from `before` to now, while `rows` records were read and `delivered_while_timed` records
    /// delivered, after a warm-up of `warm`, with `bytes_in` put in and `bytes_out` received.
    fn since(
        &self,
        before: &Usage,
        rows: u64,
        delivered_while_timed: u64,
        bytes_in: u64,
        bytes_out: Option<u64>,
        warm: Duration,
    ) -> Measured {
        let used = |tid: i32, now: f64| now - before.threads.iter().find(|t| t.0 == tid).map_or(0.0, |t| t.2);
        let transform = self
            .threads
            .iter()
            .filter(|t| t.1 == TRANSFORM_THREAD)
            .map(|t| used(t.0, t.2))
            .sum();
        let busiest = self
            .threads
            .iter()
            .filter(|t| t.1 != TRANSFORM_THREAD)
            .map(|t| (t.1.clone(), used(t.0, t.2)))
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .unwrap_or_default();
        Measured {
            rows,
            delivered_while_timed,
            warm,
            bytes_in,
            bytes_out,
            wall: self.at - before.at,
            threads: self.transform_cores,
            cpu: self.cpu - before.cpu,
            peak: self.peak,
            transform,
            busiest,
            peer: busiest_since(&before.peer, &self.peer),
            service: self.service - before.service,
            rest: 1.0
                - (self.rest_idle - before.rest_idle) / (self.at - before.at).as_secs_f64() / self.rest_cores as f64,
            cores: 1.0
                - (self.transform_idle - before.transform_idle)
                    / (self.at - before.at).as_secs_f64()
                    / self.transform_cores as f64,
            engine: "",
            delivered: 0,
            compression: None,
        }
    }
}

/// The worker's memory for each hardware thread it runs on: a c8i's for each vCPU.
const MEMORY_PER_THREAD: u64 = 2 << 30;

/// The least free disk a run runs with. Engines and peers that spill to disk slow as it fills, so a run with less
/// would measure the disk.
const LEAST_FREE_DISK: u64 = 5_000_000_000;

/// The bytes free on the fuller of the disks holding `target/`, where data is bind-mounted, and Docker's storage,
/// where the containers' layers and volumes are.
fn free_disk() -> u64 {
    static DOCKER: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    let docker = DOCKER.get_or_init(|| {
        let out = Command::new("docker")
            .args(["info", "-f", "{{.DockerRootDir}}"])
            .output()
            .ok()?;
        Some(String::from_utf8(out.stdout).ok()?.trim().to_string()).filter(|d| !d.is_empty())
    });
    let free = |path: &std::path::Path| {
        let out = Command::new("df")
            .args(["-B1", "--output=avail"])
            .arg(path)
            .output()
            .ok()?;
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .nth(1)?
            .trim()
            .parse::<u64>()
            .ok()
    };
    let target = Some(repo().join("target")).filter(|t| t.exists()).unwrap_or_else(repo);
    let target = free(&target).unwrap_or_else(|| panic!("df could not report the free bytes of {}", target.display()));
    // Docker's root may be out of this user's reach, as it is under a rootless or remote daemon.
    docker
        .as_deref()
        .and_then(|d| free(d.as_ref()))
        .map_or(target, |d| d.min(target))
}

/// Fails, naming `what`, when the disk is nearly full.
fn enough_disk(what: &str) {
    let free = free_disk();
    assert!(
        free >= LEAST_FREE_DISK,
        "{what}: only {:.1} GB of disk free, under the {} GB a run needs",
        free as f64 / 1e9,
        LEAST_FREE_DISK / 1_000_000_000
    );
}

/// Waits until `count` reaches `want`, failing once it has not moved for `PATIENCE` or the disk is nearly full.
fn wait_for(what: &str, want: u64, count: impl Fn() -> u64, mut each: impl FnMut()) {
    let (mut last, mut moved) = (count(), Instant::now());
    let mut checked = Instant::now() - Duration::from_secs(1);
    loop {
        if checked.elapsed() >= Duration::from_secs(1) {
            enough_disk(what);
            checked = Instant::now();
        }
        let n = count();
        if n >= want {
            return;
        }
        if n != last {
            (last, moved) = (n, Instant::now());
        }
        assert!(
            moved.elapsed() < PATIENCE,
            "{what}: stuck at {n} of {want} for {PATIENCE:?}"
        );
        each();
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Times `case` as `run` on `cores`, a finite input holding `rows` records; none when its service is not running.
fn time_row(case: &'static Case, run: &str, rows: u64, link: Link, cores: &Cores) -> Option<Ran<Measured>> {
    match case.leg {
        Leg::Source(seed) => {
            seed(run, rows).map(|(decl, first)| time_source(run, decl, Some(first), rows, rows, case, cores))
        }
        Leg::TableSource(seed) => {
            seed(tables::CORPUS, rows).map(|(decl, holds)| time_source(run, decl, None, holds, rows, case, cores))
        }
        Leg::SqlSource(seed) => {
            seed(run, &sql::LAPS).map(|decl| time_source(run, decl, None, u64::MAX, rows, case, cores))
        }
        Leg::Destination(declare) | Leg::LineDestination(declare) => declare(run).map(|decl| {
            let feed = (receivers::http as Receiver, &receivers::HTTP);
            let first = matches!(case.leg, Leg::Destination(_)).then_some(0);
            time_destination(run, decl, feed, pipeline(first, rows).steps, rows, case, cores)
        }),
        Leg::MetricsDestination(declare) => declare(run).map(|decl| {
            let feed = (receivers::prometheus as Receiver, &receivers::PROMETHEUS);
            time_destination(run, decl, feed, pipeline(None, rows).steps, rows, case, cores)
        }),
        Leg::Receiver(declare, ref sending) => Some(time_receiver(run, declare, sending, rows, link, cores)),
    }
}

/// What the harness's end of a row counts.
struct Counts<'a> {
    /// Records delivered so far.
    records: &'a dyn Fn() -> u64,
    /// The bytes the harness has put in so far.
    bytes_in: &'a dyn Fn() -> u64,
    /// The bytes the harness has received so far, when it counts them.
    bytes_out: Option<&'a dyn Fn() -> u64>,
    /// Records delivered for each record read.
    kept: f64,
    /// For a sender that must be refused while it is timed, the requests refused so far: a sender never refused set
    /// the row's speed.
    refused: Option<&'a dyn Fn() -> u64>,
}

/// Times `run` on the one clock ([`clock::clock`]) by `counts`: a finite input has run out once `most` records are
/// delivered, and a destination that writes a file each `stepped` is timed from commit to commit.
fn timed(
    run: &str,
    worker: &Smeltr,
    peer: &[Container],
    rows: u64,
    most: u64,
    counts: &Counts,
    stepped: Option<Duration>,
) -> Ran<Measured> {
    let gauge = Gauge {
        count: counts.records,
        kept: counts.kept,
        most,
        stepped,
        held: Some(&|| worker.held()),
    };
    let refused = || counts.refused.map_or(0, |r| r());
    let c = clock::clock(run, warm(rows), &gauge, &mut || worker.check(run), || {
        let usage = Usage::now(
            Used::process(worker.runtime()),
            Used::containers(peer),
            &worker.transform,
            &worker.rest,
        );
        let bytes = ((counts.bytes_in)(), counts.bytes_out.map(|b| b()));
        (usage, bytes, refused())
    });
    if c.ran_out {
        return Ran::RanOut {
            sustained: ran_out_at(c.sustained, (counts.records)() as f64, c.began.elapsed()),
        };
    }
    if let Some(swung) = &c.swung {
        panic!("{}", swung.why(run));
    }
    assert!(c.records > 0, "{run} timed no records");
    assert!(
        counts.refused.is_none() || c.to.2 > c.from.2,
        "{run}: the receiver took every request, so the requests in flight set its speed"
    );
    // A row's speed counts the records read. json_app drops some, so the records delivered are divided by `kept` to
    // give the records read.
    let read = (c.records as f64 / counts.kept).round() as u64;
    Ran::Timed(Measured {
        engine: "smeltr",
        ..c.to.0.since(
            &c.from.0,
            read,
            c.records,
            c.to.1.0 - c.from.1.0,
            c.to.1.1.zip(c.from.1.1).map(|(to, from)| to - from),
            c.warm,
        )
    })
}

/// Reads what `decl` seeded, `seeded` records, and delivers it to a sink on this host. `first` is the corpus record it
/// reads first, `None` for a table's rows, which have no `_raw`.
fn time_source(
    run: &str,
    decl: Value,
    first: Option<u64>,
    seeded: u64,
    rows: u64,
    case: &Case,
    cores: &Cores,
) -> Ran<Measured> {
    let sink = Sink::start();
    let pipeline = pipeline(first, rows);
    let worker = Smeltr::start(run, cores);
    worker.deploy(
        decl,
        json!({"id": "out", "type": "http", "url": format!("http://127.0.0.1:{}/", sink.port)}),
        pipeline.steps,
    );
    let peer = containers(case.services);
    let line_bytes = mean_bytes(line);
    let counts = Counts {
        records: &|| sink.rows(),
        // The lines seeded for the records read.
        bytes_in: &|| (sink.rows() as f64 / pipeline.kept * line_bytes) as u64,
        bytes_out: Some(&|| sink.bytes()),
        kept: pipeline.kept,
        refused: None,
    };
    let most = (seeded as f64 * pipeline.kept).round() as u64;
    timed(run, &worker, &peer, rows, most, &counts, None)
}

/// Requests in flight to a file destination: more rows than it writes in `FILE_SECS`, since it answers a file's rows
/// only when it commits the file.
const FILE_SENDERS: usize = 1024;

/// Sends the corpus to `feed`, a receiver on this host, over and over, and writes it to `decl` through a pipeline of
/// `steps`. A destination that answers rows only when it commits its files is timed from one commit to a later one, so
/// the clock spans whole intervals: timed from a request, it would count the wait for a commit.
fn time_destination(
    run: &str,
    decl: Value,
    feed: (Receiver, &Push),
    steps: Value,
    rows: u64,
    case: &Case,
    cores: &Cores,
) -> Ran<Measured> {
    let (receiver, push) = feed;
    let files = decl.get("fileIntervalSecs").is_some();
    let port = free_loopback().port();
    let worker = Smeltr::start(run, cores);
    // The sender counts the records it sent that were answered, so a pipeline that drops some does not change the
    // count.
    worker.deploy(receiver(port), decl, steps);
    worker.wait_for_receiver(run, port);
    let peer = containers(case.services);
    let url = format!("http://127.0.0.1:{port}{}", push.path);
    let bodies = bodies(push, line);
    let send = |senders, from, to| Sender::start(&url, push, line, &bodies, senders, from, to);
    // Pushed, the input never runs out. A file destination answers a file's requests only when it commits the file,
    // so it is sent more than it writes in an interval.
    let (senders, stepped) = if files {
        (FILE_SENDERS, Some(Duration::from_secs(FILE_SECS)))
    } else {
        (SENDERS, None)
    };
    let sender = send(senders, 0, u64::MAX / 2);
    let busy = || sender.busy();
    let counts = Counts {
        records: &|| sender.acked(),
        bytes_in: &|| sender.bytes(),
        bytes_out: None,
        kept: 1.0,
        refused: files.then_some(&busy),
    };
    timed(run, &worker, &peer, rows, u64::MAX, &counts, stepped)
}

/// Sends the corpus through a relay to a receiver on this host and delivers it to a sink on this host.
fn time_receiver(
    run: &str,
    declare: Receiver,
    sending: &Sending,
    rows: u64,
    link: Link,
    cores: &Cores,
) -> Ran<Measured> {
    let sink = Sink::start();
    let port = free_loopback().port();
    // A syslog record is the whole message, not a line in `_raw`.
    let in_raw = matches!(sending, Sending::Requests(_) | Sending::Forwarders(_));
    let pipeline = pipeline(in_raw.then_some(0), rows);
    let worker = Smeltr::start(run, cores);
    worker.deploy(
        declare(port),
        json!({"id": "out", "type": "http", "url": format!("http://127.0.0.1:{}/", sink.port)}),
        pipeline.steps,
    );
    worker.wait_for_receiver(run, port);
    let relay = Relay::start(port, link, cores);
    let peer = std::slice::from_ref(&relay.container);
    // Requests and forwarders' events are pushed and never run out; a stream of syslog lines has `rows`.
    let (sender, most) = match sending {
        Sending::Requests(push) | Sending::Records(push) => (
            Some(Sender::start(
                &format!("http://127.0.0.1:{}{}", relay.port, push.path),
                push,
                line,
                &bodies(push, line),
                SENDERS,
                0,
                u64::MAX / 2,
            )),
            u64::MAX,
        ),
        Sending::Syslog => {
            stream_syslog(relay.port, 0, rows);
            (None, rows)
        }
        Sending::Forwarders(push) => {
            stream_s2s(relay.port, &bodies(push, line), usize::MAX);
            (None, u64::MAX)
        }
    };
    let streamed_bytes = mean_bytes(if in_raw { line } else { syslog_line });
    let counts = Counts {
        records: &|| sink.rows(),
        // A stream counts the lines for the records read.
        bytes_in: &|| match &sender {
            Some(sender) => sender.bytes(),
            None => (sink.rows() as f64 / pipeline.kept * streamed_bytes) as u64,
        },
        bytes_out: Some(&|| sink.bytes()),
        kept: pipeline.kept,
        refused: None,
    };
    timed(run, &worker, peer, rows, most, &counts, None)
}

/// A container that relays connections from a port on this host to a receiver on this host, so a sender here
/// reaches the receiver across the link. Removed when dropped.
struct Relay {
    container: Container,
    port: u16,
}

impl Relay {
    fn start(to: u16, link: Link, cores: &Cores) -> Relay {
        let mut docker = Command::new("docker");
        docker
            .args(["run", "-d", "--rm", "--add-host", "host.docker.internal:host-gateway"])
            .args(["--label", &harness_label()])
            .args([
                "--cpuset-cpus",
                &cores.rest_list(),
                "-p",
                "127.0.0.1::9000",
                &network_image(),
            ])
            .args([
                "socat",
                "TCP-LISTEN:9000,fork,reuseaddr",
                &format!("TCP:host.docker.internal:{to}"),
            ]);
        let container = Container::run(docker, "the relay", None, "relay");
        let mapped = Command::new("docker")
            .args(["port", &container.id, "9000"])
            .output()
            .expect("docker runs");
        let port = String::from_utf8(mapped.stdout)
            .unwrap()
            .lines()
            .find_map(|l| l.rsplit_once(':').and_then(|(_, p)| p.trim().parse().ok()))
            .expect("the relay's port");
        // Docker takes connections before the relay does, and resets them. One that stays open has reached `to`.
        let deadline = Instant::now() + PATIENCE;
        while !stays_open(port) {
            container.check("the relay");
            assert!(Instant::now() < deadline, "the relay never took a connection");
            std::thread::sleep(Duration::from_millis(100));
        }
        if link == Link::Shaped {
            shape(&["on", &format!("inside:{}", container.id)]);
        }
        Relay { container, port }
    }
}

/// Whether a connection to `port` is still open a quarter of a second after it is made.
fn stays_open(port: u16) -> bool {
    let Ok(mut stream) = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)) else {
        return false;
    };
    stream.set_read_timeout(Some(Duration::from_millis(250))).unwrap();
    matches!(stream.read(&mut [0]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
}

/// `bench/bench-network.sh ARGS`.
fn shape(args: &[&str]) {
    let status = Command::new(repo().join("bench/bench-network.sh"))
        .args(args)
        .current_dir(repo())
        .status()
        .expect("bench/bench-network.sh runs");
    assert!(status.success(), "bench/bench-network.sh {} failed", args.join(" "));
}

/// The image that shapes links and relays, built when it is not.
fn network_image() -> String {
    let out = Command::new(repo().join("bench/bench-network.sh"))
        .arg("image")
        .current_dir(repo())
        .output()
        .expect("bench/bench-network.sh runs");
    assert!(
        out.status.success(),
        "the network image: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// The worker-local credentials the declarations name, as the worker's environment holds them.
pub const SECRETS: &[(&str, &str)] = &[
    ("SM_RECEIVER_TOKEN", RECEIVER_TOKEN),
    ("SM_AWS_ID", "test"),
    ("SM_AWS_KEY", "test"),
    (
        "SM_GCS_KEY",
        r#"{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true}"#,
    ),
    ("SM_POLARIS_SECRET", live::iceberg::POLARIS_ROOT.1),
    ("SM_AZ_KEY", azure::KEY),
    ("SM_SFTP_PW", "smeltr-live-1"),
    ("SM_SQL_PW", "smeltr-live-1"),
    ("SM_HEC_TOKEN", splunk::TOKEN),
    ("SM_HEC_AUTH", splunk::AUTHORIZATION),
    ("SM_ENTRA_SECRET", engines::entra::SECRET),
];

/// What the sender presents to the receiver.
const RECEIVER_TOKEN: &str = "connector-speed";

/// The shipped binary as a leader with its worker inside, alone in a directory of its own. Killed, with its runtime,
/// when dropped.
struct Smeltr {
    process: Child,
    data_dir: PathBuf,
    /// The cores everything but the transform shares.
    rest: Vec<usize>,
    transform: Vec<usize>,
    /// The port at which the worker serves its metrics.
    metrics: u16,
}

impl Smeltr {
    fn start(run: &str, cores: &Cores) -> Smeltr {
        use std::os::unix::process::CommandExt;
        let data_dir = repo().join("target/connector-speed").join(run);
        let _ = std::fs::remove_dir_all(&data_dir);
        std::fs::create_dir_all(&data_dir).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_smeltr"));
        let worker = cores.transform.clone();
        // The worker's metrics endpoint listens on every address, and on IPv4's alone where the host has no IPv6, so
        // the port is checked on IPv4's every address, which every host has.
        let metrics = free_port(Ipv4Addr::UNSPECIFIED.into());
        // SAFETY: between fork and exec it makes two system calls, on memory made before the fork.
        unsafe {
            command.pre_exec(move || {
                set_affinity(0, &worker);
                // The leader dies with the harness, which a signal can stop before it drops the leader: with the thread
                // that starts it, so the thread that holds it starts it.
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            })
        };
        let process = command
            .env("SMELTR_LEADER_ENABLED", "1")
            .env("SMELTR_WORKER_ENABLED", "1")
            .env("SMELTR_WORKER_GROUP", "standalone")
            .env("SMELTR_LEADER_DATA_DIR", &data_dir)
            .env("SMELTR_GUI_BIND", "127.0.0.1")
            .env("SMELTR_GUI_PORT", free_loopback().port().to_string())
            .env("SMELTR_WORKER_THREAD_LIMIT", cores.transform.len().to_string())
            .env(
                "SMELTR_WORKER_MEMORY",
                (MEMORY_PER_THREAD * cores.transform.len() as u64).to_string(),
            )
            .env("SMELTR_WORKER_HEARTBEAT_INTERVAL_MS", "500")
            .env("SMELTR_WORKER_METRICS_ENDPOINT_ENABLED", "1")
            .env("SMELTR_WORKER_METRICS_ENDPOINT_PORT", metrics.to_string())
            .env(HARNESS_ENV, std::process::id().to_string())
            .envs(SECRETS.iter().copied())
            // A `smeltr.toml` in the directory it starts in would configure it.
            .current_dir(&data_dir)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(data_dir.join("console.log")).unwrap())
            .process_group(0)
            .spawn()
            .expect("spawn smeltr");
        // Made before the wait, so a leader that never starts is still stopped when dropped.
        let smeltr = Smeltr {
            process,
            data_dir,
            rest: cores.rest.clone(),
            transform: cores.transform.clone(),
            metrics,
        };
        let ca = smeltr.data_dir.join("tls").join("ca.pem");
        // A fresh leader starts in under a second. On eqdesktop one took 33 seconds to open its stores, so the
        // deadline is 120 seconds.
        let deadline = Instant::now() + Duration::from_secs(120);
        while !ca.exists() {
            smeltr.check(run);
            assert!(Instant::now() < deadline, "{run}: the leader never started");
            std::thread::sleep(Duration::from_millis(100));
        }
        smeltr
    }

    /// Deploys `source` routed through a pipeline of `steps` to `destination`, as approving a change does.
    fn deploy(&self, source: Value, destination: Value, steps: Value) {
        deploy(&self.data_dir, source, destination, "p", steps, &[], &[]);
    }

    /// Waits until the receiver on `port` takes connections. Its supervisor binds the port before the runtime serves
    /// it, so a sender's first requests may wait in the kernel's queue or be answered busy: both are retried.
    fn wait_for_receiver(&self, run: &str, port: u16) {
        let deadline = Instant::now() + PATIENCE;
        while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            self.check(run);
            assert!(Instant::now() < deadline, "{run}: the receiver never listened");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The bytes the worker's sources hold, and the size of their memory bank, as its metrics last reported them.
    fn held(&self) -> (u64, u64) {
        let (_, metrics) = call("GET", &format!("http://127.0.0.1:{}/metrics", self.metrics), &[], "");
        (
            sum("smeltr_source_held_bytes", &metrics),
            sum("smeltr_source_shared_memory_budget_bytes", &metrics),
        )
    }

    /// Panics with the worker's reason when it refuses the deployment or has exited.
    fn check(&self, run: &str) {
        let console = std::fs::read_to_string(self.data_dir.join("console.log")).unwrap_or_default();
        if let Some(refused) = console
            .lines()
            .find(|l| l.contains("does not load") || l.contains("source error") && l.contains("pipeline "))
        {
            panic!("{run}: the worker refused the deployment: {refused}");
        }
        assert!(running(self.process.id()), "{run}: the worker exited: {console}");
    }

    /// The process running the deployment, once there is one.
    fn runtime(&self) -> Option<u32> {
        children_of(self.process.id()).into_iter().find(|child| {
            std::fs::read(format!("/proc/{child}/environ"))
                .is_ok_and(|env| env.split(|b| *b == 0).any(|e| e == b"SMELTR_RUNTIME_CHILD=1"))
        })
    }
}

impl Drop for Smeltr {
    fn drop(&mut self) {
        // The runtime leads a group of its own: left alone, it drains on into the next row. Found before the leader
        // dies, which would leave it nobody's child; killed after, so the leader starts no other.
        let runtime = self.runtime();
        // SAFETY: signals the process group `start` made, which holds only this leader and what it started.
        unsafe { libc::kill(-(self.process.id() as i32), libc::SIGKILL) };
        let _ = self.process.wait();
        if let Some(runtime) = runtime {
            // SAFETY: signals the group the runtime leads, which holds only it and what it started.
            unsafe { libc::kill(-(runtime as i32), libc::SIGKILL) };
            while running(runtime) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        // Kept after a failure: its console says why.
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.data_dir);
        }
    }
}

/// Deploys to the leader in `data_dir` `source` routed through the pipeline `pipeline` of `steps` to `destination`, as
/// approving a change does. The pipeline reads `tables`, over `lookups`, each file by its name under `lookups/`. Each
/// configuration file it commits is also written under `data_dir/deployed/`, as committed, for a reader to load into a
/// smeltr of their own.
fn deploy(
    data_dir: &std::path::Path,
    source: Value,
    destination: Value,
    pipeline: &str,
    steps: Value,
    tables: &[Value],
    lookups: &[(&str, Vec<u8>)],
) {
    use smeltr::leader::git;
    let repo = git::repo_path(data_dir);
    let parent = git::main_head(&repo).expect("main has a commit");
    let file = |path: &str, content: Vec<u8>| git::FileEdit {
        path: format!("groups/standalone/{path}"),
        content: Some(content),
    };
    let deployed = data_dir.join("deployed");
    let text = |path: &str, content: Value| {
        let content = serde_json::to_string_pretty(&content).unwrap();
        std::fs::create_dir_all(deployed.join(path).parent().unwrap()).unwrap();
        std::fs::write(deployed.join(path), &content).unwrap();
        file(path, content.into_bytes())
    };
    let mut edits = vec![
        text("system.json", json!({"version": 1})),
        text("sources.json", json!([source])),
        text("destinations.json", json!([destination])),
        text("lookup-tables.json", json!(tables)),
        text(
            &format!("pipelines/{}.json", smeltr::config_file::slugify(pipeline)),
            json!({"id": pipeline, "name": pipeline, "steps": steps}),
        ),
        text(
            "routes.json",
            json!([{"id": "r", "source": "in", "pipeline": pipeline, "deliver": [{"to": ["out"]}]}]),
        ),
    ];
    // A commit names a lookup file by a pointer to the bytes, which the leader's store holds, as an upload leaves them.
    for (name, contents) in lookups {
        let mut stored = smeltr::lookup::store::Incoming::new(&repo).expect("the lookup store");
        std::io::Write::write_all(&mut stored, contents).expect("the lookup file stored");
        let pointer = stored.finish(None).expect("the lookup file named");
        edits.push(file(&format!("lookups/{name}"), pointer.text().into_bytes()));
    }
    let actor = smeltr::leader::store::Actor::system();
    let git::Committed::At(commit) =
        git::commit_edits(&repo, "main", &parent, Some(&parent), &edits, "connector speed", &actor)
            .expect("the commit")
    else {
        panic!("the commit did not land");
    };
    git::deploy_commit(data_dir, &commit, &actor).expect("the deploy");
}

/// Names, in the environment of each smeltr a harness starts and of the runtime it starts in turn, the harness's process.
const HARNESS_ENV: &str = "SMELTR_SPEED_HARNESS";

/// The label on every container the harness starts. Its value is the harness's host and process id, so a later run on
/// that host can find the containers of a harness that is no longer alive.
const HARNESS_LABEL: &str = "smeltr.speed.harness";

/// The start of every `HARNESS_LABEL` value a harness on this host writes: the host's name and a `/`.
fn this_host() -> String {
    let name = std::fs::read_to_string("/proc/sys/kernel/hostname").expect("the host has a name");
    format!("{}/", name.trim())
}

/// Returns `HARNESS_LABEL` and this harness's value for it, as `docker run --label` takes them.
fn harness_label() -> String {
    format!("{HARNESS_LABEL}={}{}", this_host(), std::process::id())
}

/// Stops what the harnesses that `gone` accepts left behind; `gone` is given a harness's process id. It stops their
/// smeltrs on this host, and removes their containers, with their volumes, on this host's Docker and the engine host's.
/// A harness stopped by a signal drops nothing it holds, and a runtime outlives its leader, so what is left running
/// would take cores and memory from the next run's measurements.
fn stop_harnesses(gone: impl Fn(&str) -> bool) {
    stop_processes(&gone);
    remove_containers(&gone);
}

/// Stops what every harness that is no longer alive left behind.
fn stop_dead_harnesses() {
    stop_harnesses(|pid| !std::path::Path::new("/proc").join(pid).exists());
}

/// Stops every leader and runtime whose `HARNESS_ENV` names a harness that `gone` accepts.
fn stop_processes(gone: &impl Fn(&str) -> bool) {
    let tag = format!("{HARNESS_ENV}=");
    let harness = |pid: u32| {
        let env = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
        let named = env.split(|b| *b == 0).find_map(|e| e.strip_prefix(tag.as_bytes()))?;
        Some(String::from_utf8_lossy(named).into_owned())
    };
    for pid in processes() {
        if harness(pid).is_some_and(|h| gone(&h)) {
            // SAFETY: signals one process that carries the name of a harness `gone` names, so a smeltr it started.
            // A pid is at most `pid_max`, 2^22, so it fits.
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        }
    }
}

/// Removes, with their volumes, the containers on this host's Docker and the engine host's whose harness is a process
/// on this host that `gone` accepts.
fn remove_containers(gone: &impl Fn(&str) -> bool) {
    let here = this_host();
    let mut hosts = vec![None, engines::engine_host()];
    hosts.dedup();
    for host in hosts {
        let out = engines::docker(host.as_deref())
            .args(["ps", "-a", "--filter", &format!("label={HARNESS_LABEL}")])
            .args(["--format", &format!("{{{{.ID}}}} {{{{.Label \"{HARNESS_LABEL}\"}}}}")])
            .output()
            .expect("docker runs");
        assert!(
            out.status.success(),
            "listing the harness's containers: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let listing = String::from_utf8(out.stdout).unwrap();
        let dead: Vec<&str> = listing
            .lines()
            .filter_map(|line| line.split_once(' '))
            .filter_map(|(id, harness)| Some((id, harness.strip_prefix(&here)?)))
            .filter(|(_, pid)| gone(pid))
            .map(|(id, _)| id)
            .collect();
        if !dead.is_empty() {
            let _ = engines::docker(host.as_deref())
                .args(["rm", "-f", "-v"])
                .args(&dead)
                .stdout(Stdio::null())
                .status();
        }
    }
}

/// What a harness has made that outlives it, undone when a signal stops the harness, which drops nothing it holds. A
/// panic while the list is held leaves it whole, so a poisoned lock still guards good data.
type Undo = Box<dyn Fn() + Send>;
static ON_STOP: std::sync::Mutex<Vec<(u64, Undo)>> = std::sync::Mutex::new(Vec::new());

/// Has `undo` run if a signal stops the harness before the returned guard is dropped.
fn on_stop(undo: impl Fn() + Send + 'static) -> OnStop {
    static HANDLER: std::sync::Once = std::sync::Once::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    HANDLER.call_once(|| {
        ctrlc::set_handler(|| {
            let undos = ON_STOP.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            // In the order given: a harness stops its processes before a row removes what they write to.
            for (_, undo) in undos.iter() {
                // One that fails leaves the rest to run, and the harness still exits.
                if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(undo)) {
                    println!("could not undo what the stopped run left: {}", panic_message(&panic));
                }
            }
            // 128 plus SIGINT's number, as a shell reports a program it interrupted.
            std::process::exit(130);
        })
        .expect("no other signal handler in the harness");
    });
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let mut undos = ON_STOP.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    undos.push((id, Box::new(undo)));
    OnStop(id)
}

/// An entry of `on_stop`'s list, taken out when dropped.
struct OnStop(u64);

impl Drop for OnStop {
    fn drop(&mut self) {
        let mut undos = ON_STOP.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        undos.retain(|(id, _)| *id != self.0);
    }
}

/// Every process on this host.
fn processes() -> Vec<u32> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    (entries.flatten())
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .collect()
}

/// Whether process `pid` runs: neither gone nor dead and waiting to be reaped.
fn running(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .is_ok_and(|stat| stat.rsplit(')').next().and_then(|r| r.split_whitespace().next()) != Some("Z"))
}

fn children_of(pid: u32) -> Vec<u32> {
    (processes().into_iter())
        .filter(|p| {
            std::fs::read_to_string(format!("/proc/{p}/stat")).is_ok_and(|stat| {
                stat.rsplit(')').next().and_then(|rest| rest.split_whitespace().nth(1)) == Some(&pid.to_string())
            })
        })
        .collect()
}

/// Takes what the worker's HTTP destination sends, counts it and answers at once.
struct Sink {
    port: u16,
    rows: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
    /// The bytes of the gzipped requests, as they were sent and once decompressed.
    gzipped: Arc<[AtomicU64; 2]>,
    /// Every document that arrived, when started `keeping`.
    kept: Option<Arc<std::sync::Mutex<Vec<Value>>>>,
    /// Stops the server, and its threads with it, when the sink is dropped.
    _stop: tokio::sync::oneshot::Sender<()>,
}

/// Where an engine reaches what the harness serves: `HARNESS_ADDRESS`, this host's address on the network the
/// engine's host shares with it, or loopback.
fn harness_address() -> String {
    std::env::var("HARNESS_ADDRESS").unwrap_or_else(|_| "127.0.0.1".into())
}

impl Sink {
    fn start() -> Sink {
        Sink::with(None)
    }

    /// A sink that also keeps every document, to be checked.
    fn keeping() -> Sink {
        Sink::with(Some(Arc::default()))
    }

    fn with(kept: Option<Arc<std::sync::Mutex<Vec<Value>>>>) -> Sink {
        let listener = std::net::TcpListener::bind((harness_address().as_str(), 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (rows, bytes) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let gzipped: Arc<[AtomicU64; 2]> = Arc::default();
        let (r, b, k, g) = (rows.clone(), bytes.clone(), kept.clone(), gzipped.clone());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        std::thread::spawn(move || {
            // As many as the harness's cores: a sink short of threads would set the speed of the row.
            let threads = std::thread::available_parallelism().map_or(2, |n| n.get());
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                listener.set_nonblocking(true).unwrap();
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let app = axum::Router::new().fallback(
                    move |uri: axum::http::Uri, headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                        let (r, b, k, g) = (r.clone(), b.clone(), k.clone(), g.clone());
                        async move {
                            let gzipped = headers.get("content-encoding").is_some_and(|e| e == "gzip");
                            let body = if gzipped {
                                let mut plain = Vec::new();
                                flate2::read::GzDecoder::new(&body[..]).read_to_end(&mut plain).unwrap();
                                g[0].fetch_add(body.len() as u64, Ordering::Relaxed);
                                g[1].fetch_add(plain.len() as u64, Ordering::Relaxed);
                                axum::body::Bytes::from(plain)
                            } else {
                                body
                            };
                            let (docs, answer) = Sink::take(uri.path(), &body);
                            r.fetch_add(docs.len() as u64, Ordering::Relaxed);
                            b.fetch_add(body.len() as u64, Ordering::Relaxed);
                            if let Some(k) = k {
                                k.lock().unwrap().extend(docs.into_iter().map(Doc::value));
                            }
                            (axum::http::StatusCode::OK, answer)
                        }
                    },
                );
                // Engines batch up to megabytes a request.
                let app = app.layer(axum::extract::DefaultBodyLimit::disable());
                axum::serve(listener, app)
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
                    .unwrap();
            });
        });
        Sink {
            port,
            rows,
            bytes,
            gzipped,
            kept,
            _stop: stop,
        }
    }

    fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }

    /// The documents a request to `path` carries, and the answer the protocol it speaks wants: an Elasticsearch bulk
    /// request's, a HEC event request's, a remote write's or an OTLP logs export's, or else a body of lines or a JSON
    /// array of documents.
    fn take<'b>(path: &str, body: &'b [u8]) -> (Vec<Doc<'b>>, String) {
        let lines = || body.split(|c| *c == b'\n').filter(|l| !l.is_empty());
        if path.ends_with("/_bulk") {
            // An action, then its document. Every action is answered as done.
            let docs: Vec<Doc> = lines().skip(1).step_by(2).map(Doc::Json).collect();
            let items = vec![r#"{"create":{"status":201}}"#; docs.len()].join(",");
            return (docs, format!(r#"{{"took":1,"errors":false,"items":[{items}]}}"#));
        }
        if path.ends_with("/api/v1/write") {
            let request = snap::raw::Decoder::new().decompress_vec(body).unwrap_or_default();
            return (
                protobuf::samples(&request).into_iter().map(Doc::Value).collect(),
                String::new(),
            );
        }
        if path == "/v1/logs" {
            return (
                protobuf::log_bodies(body).into_iter().map(Doc::Json).collect(),
                "{}".into(),
            );
        }
        if path == "/services/collector/event" {
            let envelopes = serde_json::Deserializer::from_slice(body).into_iter::<Value>();
            let docs = envelopes
                // The check reads an event sent as text as the JSON it holds, so a line and its parsed object compare as the
                // same record.
                .map(|e| match e.map_or(Value::Null, |mut e| e["event"].take()) {
                    Value::String(text) => Doc::Value(serde_json::from_str(&text).unwrap_or(Value::String(text))),
                    event => Doc::Value(event),
                })
                .collect();
            // Indexer acknowledgement, which every engine's HEC destination asks for by default: each request gets an
            // id, and the acknowledgement endpoint then says when its records are indexed.
            static ACK_ID: AtomicU64 = AtomicU64::new(0);
            let id = ACK_ID.fetch_add(1, Ordering::Relaxed);
            return (docs, format!(r#"{{"text":"Success","code":0,"ackId":{id}}}"#));
        }
        if path == "/services/collector/ack" {
            let asked: Value = serde_json::from_slice(body).unwrap_or_default();
            let acks: serde_json::Map<String, Value> = (asked["acks"].as_array().into_iter().flatten())
                .map(|id| (id.to_string(), Value::Bool(true)))
                .collect();
            return (Vec::new(), json!({"acks": acks}).to_string());
        }
        // A JSON array of documents, or a body of lines, the last with or without its newline.
        let docs = if body.first() == Some(&b'[') {
            serde_json::from_slice::<Vec<&serde_json::value::RawValue>>(body)
                .map(|docs| docs.into_iter().map(|d| Doc::Json(d.get().as_bytes())).collect())
                .unwrap_or_default()
        } else {
            lines().map(Doc::Json).collect()
        };
        (docs, String::new())
    }

    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// How many times smaller gzip made the requests that came gzipped, or `None` when none came gzipped.
    fn compression(&self) -> Option<f64> {
        let [sent, plain] = &*self.gzipped;
        let sent = sent.load(Ordering::Relaxed);
        (sent > 0).then(|| plain.load(Ordering::Relaxed) as f64 / sent as f64)
    }
}

/// What the sink reads of the protobuf requests it takes.
mod protobuf {
    use super::*;

    /// The fields of a message: its number, and its value, a length-delimited field's bytes or a number's bits.
    fn fields(mut buf: &[u8]) -> impl Iterator<Item = (u64, &[u8], u64)> {
        fn varint(buf: &mut &[u8]) -> Option<u64> {
            let mut v = 0u64;
            for shift in (0..64).step_by(7) {
                let (&b, rest) = buf.split_first()?;
                *buf = rest;
                v |= u64::from(b & 0x7f) << shift;
                if b < 0x80 {
                    return Some(v);
                }
            }
            None
        }
        std::iter::from_fn(move || {
            let key = varint(&mut buf)?;
            let (number, wire) = (key >> 3, key & 7);
            match wire {
                0 => Some((number, &[][..], varint(&mut buf)?)),
                1 | 5 => {
                    let n = if wire == 1 { 8 } else { 4 };
                    let (bits, rest) = buf.split_at_checked(n)?;
                    buf = rest;
                    let mut b = [0u8; 8];
                    b[..n].copy_from_slice(bits);
                    Some((number, &[][..], u64::from_le_bytes(b)))
                }
                2 => {
                    let n = varint(&mut buf)? as usize;
                    let (bytes, rest) = buf.split_at_checked(n)?;
                    buf = rest;
                    Some((number, bytes, 0))
                }
                _ => None,
            }
        })
    }

    fn each(buf: &[u8], number: u64) -> impl Iterator<Item = &[u8]> {
        fields(buf).filter(move |f| f.0 == number).map(|f| f.1)
    }

    /// A remote write 1.0 request's samples, each as `In::sent` writes one: a series is field 1, its labels field 1
    /// (a name 1, a value 2) and its samples field 2 (a double 1, milliseconds 2).
    pub fn samples(request: &[u8]) -> Vec<Value> {
        let mut out = Vec::new();
        for series in each(request, 1) {
            let mut labels = serde_json::Map::new();
            let mut name = Value::Null;
            for label in each(series, 1) {
                let text = |n| String::from_utf8_lossy(each(label, n).next().unwrap_or_default()).into_owned();
                match text(1).as_str() {
                    "__name__" => name = Value::String(text(2)),
                    key => {
                        labels.insert(key.to_string(), Value::String(text(2)));
                    }
                }
            }
            for sample in each(series, 2) {
                let number = |n| fields(sample).find(|f| f.0 == n).map_or(0, |f| f.2);
                out.push(
                    json!({"name": name, "labels": labels, "value": f64::from_bits(number(1)),
                                "time": engines::utc_millis(number(2))}),
                );
            }
        }
        out
    }

    /// An OTLP logs export's records' bodies, each a string: the request's resources are field 1, their scopes field
    /// 2, their records field 2, a record's body field 5 and a string value's text field 1.
    pub fn log_bodies(request: &[u8]) -> Vec<&[u8]> {
        each(request, 1)
            .flat_map(|resource| each(resource, 2))
            .flat_map(|scope| each(scope, 2))
            .flat_map(|record| each(record, 5).flat_map(|body| each(body, 1)))
            .collect()
    }
}

/// A document a sink took: its text, or what the protocol carrying it already parsed.
enum Doc<'b> {
    Json(&'b [u8]),
    Value(Value),
}

impl Doc<'_> {
    /// The document, its text kept as text where it is not JSON.
    fn value(self) -> Value {
        match self {
            Doc::Json(d) => {
                serde_json::from_slice(d).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(d).into_owned()))
            }
            Doc::Value(v) => v,
        }
    }
}

/// Requests in flight to the receiver. A receiver answers each only once its rows are delivered, so the rows they
/// carry bound what reaches the destination in a round trip: 64 held a Kafka destination 200ms away to half of what
/// it carries.
const SENDERS: usize = 256;

/// Forwarders sending to the S2S receiver at once.
const FORWARDERS: usize = 64;

/// Records in one request, 2,000 unless `ENGINE_PER_REQUEST` says otherwise.
fn per_request() -> u64 {
    static N: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("ENGINE_PER_REQUEST").map_or(2000, |v| v.parse().expect("ENGINE_PER_REQUEST is a number"))
    })
}

/// The bodies a `Sender` cycles through: enough that the 1:1 check covers 128,000 records whatever their size.
fn bodies_count() -> u64 {
    (128_000 / per_request()).max(64)
}

/// The request bodies a `Sender` reuses, built before any clock starts: what is measured is the receiver, not the
/// harness.
fn bodies(push: &Push, line: Line) -> Arc<Vec<Vec<u8>>> {
    Arc::new(
        (0..bodies_count())
            .map(|b| (push.body)(line, b * per_request(), per_request()))
            .collect(),
    )
}

/// Posts the corpus to a receiver on this host from its threads, each request answered once the destination has its
/// records. Its threads stop when it is dropped.
struct Sender {
    acked: Arc<AtomicU64>,
    /// Requests answered, by the body each sent: what the receiver took, record for record.
    sent: Arc<Vec<AtomicU64>>,
    /// Threads still sending.
    live: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
    /// Requests answered busy: the receiver had more than it could take.
    busy: Arc<AtomicU64>,
    stop: Arc<std::sync::atomic::AtomicBool>,
}

impl Sender {
    /// Sends records `from..to` of the corpus `line` makes to `url`, as `bodies` holds them, `senders` requests at once.
    fn start(
        url: &str,
        push: &Push,
        line: Line,
        bodies: &Arc<Vec<Vec<u8>>>,
        senders: usize,
        from: u64,
        to: u64,
    ) -> Sender {
        let build = push.body;
        let next = Arc::new(AtomicU64::new(from));
        let (acked, bytes) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let sent: Arc<Vec<AtomicU64>> = Arc::new(bodies.iter().map(|_| AtomicU64::new(0)).collect());
        let busy = Arc::new(AtomicU64::new(0));
        let authorization = push.authorization.replace("{}", RECEIVER_TOKEN);
        let said = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let live = Arc::new(AtomicU64::new(senders as u64));
        for _ in 0..senders {
            let live = live.clone();
            let (bodies, next, acked, sent, bytes, busy, said, stop) = (
                bodies.clone(),
                next.clone(),
                acked.clone(),
                sent.clone(),
                bytes.clone(),
                busy.clone(),
                said.clone(),
                stop.clone(),
            );
            let (url, authorization, headers) = (url.to_string(), authorization.clone(), push.headers);
            std::thread::spawn(move || {
                /// Counts the thread out however it returns.
                struct Out(Arc<AtomicU64>);
                impl Drop for Out {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::Relaxed);
                    }
                }
                let _out = Out(live);
                let agent = agent();
                loop {
                    let at = next.fetch_add(per_request(), Ordering::Relaxed);
                    if at >= to || stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let count = per_request().min(to - at);
                    // A short last request is built for its own records, so it sends no more than it is credited.
                    let short;
                    let which = (at / per_request()) as usize % bodies.len();
                    let body = if count == per_request() {
                        &bodies[which]
                    } else {
                        short = build(line, at, count);
                        &short
                    };
                    // Busy is the receiver's backpressure: ask again when it says, as a sender does, or later each
                    // time it says nothing. Asked sooner, a full receiver spends its time refusing.
                    let mut backoff = Duration::from_millis(5);
                    loop {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        let mut request = agent.post(&url).header("authorization", &authorization);
                        for (name, value) in headers {
                            request = request.header(*name, *value);
                        }
                        let mut wait = Duration::from_millis(5);
                        match request.send(&body[..]) {
                            Ok(mut r) if r.status().is_success() => {
                                let _ = r.body_mut().as_reader().read_to_end(&mut Vec::new());
                                break;
                            }
                            // 429 is the Elasticsearch receiver's busy.
                            Ok(r) if r.status() == 503 || r.status() == 429 => {
                                busy.fetch_add(1, Ordering::Relaxed);
                                let after = r
                                    .headers()
                                    .get("retry-after")
                                    .and_then(|v| v.to_str().ok()?.parse().ok());
                                wait = after.map_or(backoff, Duration::from_secs);
                                backoff = (backoff * 2).min(Duration::from_secs(1));
                            }
                            // Said once: a refusal that is not busy will not pass on its own.
                            Ok(mut r) if !said.swap(true, Ordering::Relaxed) => {
                                let text = r.body_mut().read_to_string().unwrap_or_default();
                                eprintln!("{url} answered {}: {text}", r.status());
                            }
                            _ => {}
                        }
                        std::thread::sleep(wait);
                    }
                    acked.fetch_add(count, Ordering::Relaxed);
                    if count == per_request() {
                        sent[which].fetch_add(1, Ordering::Relaxed);
                    }
                    bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
                }
            });
        }
        Sender {
            acked,
            sent,
            live,
            bytes,
            busy,
            stop,
        }
    }

    fn acked(&self) -> u64 {
        self.acked.load(Ordering::Relaxed)
    }

    /// Requests answered for each body.
    fn sent(&self) -> Vec<u64> {
        self.sent.iter().map(|n| n.load(Ordering::Relaxed)).collect()
    }

    /// Threads still sending: none once `stop` has been called and every request in flight is answered.
    fn running(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
    }

    /// Stops sending: no request starts after this, though those in flight may still be answered.
    fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    fn busy(&self) -> u64 {
        self.busy.load(Ordering::Relaxed)
    }

    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Writes records `from..to` as syslog lines over connections it holds open to `port`. A stream has no answer, so
/// what arrives is counted where it lands.
fn stream_syslog(port: u16, from: u64, to: u64) {
    let next = Arc::new(AtomicU64::new(from));
    for _ in 0..4 {
        let next = next.clone();
        std::thread::spawn(move || {
            use std::io::Write;
            let mut socket = std::io::BufWriter::with_capacity(
                1 << 20,
                std::net::TcpStream::connect(("127.0.0.1", port)).expect("the relay"),
            );
            loop {
                let at = next.fetch_add(per_request(), Ordering::Relaxed);
                if at >= to {
                    let _ = socket.flush();
                    return;
                }
                for i in at..(at + per_request()).min(to) {
                    if socket.write_all((syslog_line(i) + "\n").as_bytes()).is_err() {
                        return;
                    }
                }
            }
        });
    }
}

/// Connects `FORWARDERS` forwarders to `port`. Each sends `count` of `bodies`, starting at its own and going round them,
/// without acks, a forwarder's default. Panics when one cannot connect. A forwarder stops early when its connection
/// closes.
fn stream_s2s(port: u16, bodies: &Arc<Vec<Vec<u8>>>, count: usize) {
    for forwarder in 0..FORWARDERS {
        let mut to = Forwarder::connect((Ipv4Addr::LOCALHOST, port).into());
        to.open(false, false);
        to.info(Some(RECEIVER_TOKEN), false);
        let bodies = bodies.clone();
        std::thread::spawn(move || {
            let mut opening = V4::default();
            opening.timezone().channel(
                1,
                "source::/var/log/app.log",
                &format!("host::host-{forwarder}"),
                "sourcetype::app",
            );
            let events = bodies.iter().cycle().skip(forwarder).take(count);
            for body in std::iter::once(&opening.0).chain(events) {
                if to.stream.write_all(body).is_err() {
                    return;
                }
            }
        });
    }
}

/// Record `i` of the corpus as a syslog message (RFC 5424) carries it.
fn syslog_line(i: u64) -> String {
    format!(
        "<134>1 2026-10-01T00:00:00.000Z host-{} app - - - {}",
        i % 1000,
        line(i)
    )
}

/// Calls [`remove`] and prints why it failed, so the rows after this one still run.
fn try_remove(services: &[&str], run: &str) {
    if let Err(panic) = std::panic::catch_unwind(|| remove(services, run)) {
        println!("{run}: could not remove what it made: {}", panic_message(&panic));
    }
}

/// Deletes what the row `run` left in `services`, however the row ended. Each service names what it makes for `run`.
fn remove(services: &[&str], run: &str) {
    let name = named(run);
    let table = underscored(run);
    for service in services {
        match *service {
            "kafka" => exec(
                "kafka",
                &[
                    "/opt/kafka/bin/kafka-topics.sh",
                    "--bootstrap-server",
                    "localhost:19092",
                    "--delete",
                    "--if-exists",
                    "--topic",
                    run,
                ],
                b"",
            ),
            "elasticmq" => engines::announced::delete_queue(run),
            "seaweedfs" => {
                if let Some(at) = live::seaweedfs(&name) {
                    remove_bucket(&at, run);
                }
            }
            "polaris" => {
                if let Some(polaris) = live::iceberg::polaris(&name) {
                    let path = live::iceberg::table_path(&[ICEBERG_NAMESPACE.to_string()], &table);
                    polaris.call("DELETE", &format!("{path}?purgeRequested=true"), Value::Null);
                }
            }
            "fake-gcs-bulk" => {
                if let Some(at) = live::gcs(&name) {
                    gcs::remove(&at, run);
                }
            }
            "pubsub" => {
                if let Some(pubsub) = live::pubsub(&name) {
                    call(
                        "DELETE",
                        &format!("{pubsub}/v1/projects/smeltr/subscriptions/{run}"),
                        &[],
                        "",
                    );
                    call("DELETE", &format!("{pubsub}/v1/projects/smeltr/topics/{run}"), &[], "");
                }
            }
            "azurite" => {
                if let Some(at) = live::azure(&name) {
                    call(
                        "DELETE",
                        &format!("{at}/{run}?restype=container&{}", azure::SAS),
                        &[],
                        "",
                    );
                }
                if let Some(queues) = live::azure_queue(&name) {
                    call("DELETE", &format!("{queues}/{run}?{}", azure::SAS), &[], "");
                }
            }
            "sftp" => exec("sftp", &["rm", "-rf", &format!("/home/smeltr/upload/{run}")], b""),
            "postgres" => exec(
                "postgres",
                &[
                    "psql",
                    "-q",
                    "-U",
                    "smeltr",
                    "-d",
                    "smeltr",
                    "-c",
                    &format!("DROP TABLE IF EXISTS {table}; DROP FUNCTION IF EXISTS {table}"),
                ],
                b"",
            ),
            client @ ("mysql" | "mariadb") => exec(
                client,
                &[
                    client,
                    "-usmeltr",
                    "-psmeltr-live-1",
                    "smeltr",
                    "-e",
                    &format!("DROP TABLE IF EXISTS {table}"),
                ],
                b"",
            ),
            "elasticsearch" => {
                if let Some(url) = live::elastic(&name) {
                    call("DELETE", &format!("{url}/{run}"), &[], "");
                }
            }
            "splunk" => {
                if let Some(splunk) = live::splunk(&name) {
                    let url = format!("{}/services/data/indexes/{run}", splunk.api);
                    call("DELETE", &url, &[("authorization", &splunk::admin(&splunk))], "");
                }
            }
            "prometheus" => {
                if let Some(url) = remote_write_url(run) {
                    let api = url.trim_end_matches("/write");
                    ok(
                        "POST",
                        &format!("{api}/admin/tsdb/delete_series?match%5B%5D=connector_speed_requests_total"),
                        &[],
                        "",
                    );
                    ok("POST", &format!("{api}/admin/tsdb/clean_tombstones"), &[], "");
                }
            }
            // The Collector keeps nothing.
            "otel-collector" => {}
            // A second node of a cluster: the first node's arm removes what the run made, so these have nothing of
            // their own to remove.
            "kafka-2" | "elasticsearch-2" => {}
            // It passes requests on to SeaweedFS and ElasticMQ, whose arms remove what the run made there.
            "objects" => {}
            // Each table it fills is in Polaris or SeaweedFS, whose arms remove it. Its record of a Delta table's place
            // is its own.
            "trino" => {
                if let Some(trino) = live::trino(&name) {
                    live::trino_query(
                        &trino,
                        &format!("DROP TABLE IF EXISTS delta.{}.{table}", tables::SCHEMA),
                    )
                    .unwrap();
                }
            }
            other => panic!("no cleanup for {other}: add an arm to `remove`"),
        }
    }
}

/// The namespace that holds the Iceberg destination's tables, one for each run.
const ICEBERG_NAMESPACE: &str = "connector_speed";

/// The test's own name for a skip message.
fn named(run: &str) -> String {
    format!("connector-speed {run}")
}

mod kafka {
    use super::*;

    /// Has the source read the last `rows` records of the one corpus topic, which grows to the most any row reads, so
    /// records are seeded once rather than for each row.
    pub fn source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let brokers = live::kafka(&named(run))?;
        let broker = engines::Broker::attach(&brokers, containers(&["kafka", "kafka-2"]));
        let topic = engines::Corpus::Input(rows).topic(engines::APP_LOG);
        broker.create(&topic);
        // The brokers keep their logs in memory, which the records the topic lacks must fit. An empty topic gives no
        // size of a record, and the first row's are few.
        let holds = broker.holds(&topic);
        if holds > 0 {
            broker.fits(run, engines::APP_LOG, rows.saturating_sub(holds), 1.0);
        }
        let first = broker.tail(&topic, run, rows, engines::APP_LOG);
        Some((
            json!({"id": "in", "type": "kafka", "brokers": brokers, "topics": [topic], "groupId": run}),
            first,
        ))
    }

    /// Returns a destination that writes to a topic of its own, made with as many partitions as the source's corpus
    /// topic, so that a row's threads are not all held to the throughput of one partition.
    pub fn destination(run: &str) -> Option<Value> {
        let brokers = live::kafka(&named(run))?;
        engines::Broker::attach(&brokers, containers(&["kafka", "kafka-2"])).create(run);
        Some(json!({"id": "out", "type": "kafka", "brokers": brokers, "defaultTopic": run}))
    }
}

/// The OTLP destination, sending logs to an OpenTelemetry Collector that discards them.
fn otlp(run: &str) -> Option<Value> {
    let collector = live::service(
        &named(run),
        "OTEL_COLLECTOR_TEST_ENDPOINT",
        "an OpenTelemetry Collector (`just live-up`)",
    )?;
    Some(json!({"id": "out", "type": "otlp", "url": collector}))
}

/// Returns Prometheus's remote write URL, the same for every row, or `None` when no Prometheus runs, which skips the
/// row.
fn remote_write_url(run: &str) -> Option<String> {
    live::service(
        &named(run),
        "REMOTE_WRITE_TEST_URL",
        "a Prometheus taking remote write (`just live-up`)",
    )
}

/// The remote write destination, sending to Prometheus.
fn remote_write(run: &str) -> Option<Value> {
    let url = remote_write_url(run)?;
    Some(json!({"id": "out", "type": "prometheus", "url": url}))
}

/// How long a destination that writes files keeps one open: the least it may. A destination answers a file's rows
/// when it commits the file, so the harness keeps an interval's rows in flight (`FILE_SENDERS`): the shorter the
/// interval, the fewer.
const FILE_SECS: u64 = 5;

/// Records in each file an object source reads: a log file's worth.
const FILE_ROWS: u64 = 5_000;

/// Returns the name of file `f`: its position in the corpus.
fn file_name(f: u64) -> String {
    format!("{f:06}.ndjson.zst")
}

/// Returns file `f` of the corpus's first `rows` records, as lines compressed with zstd at level 3. A file is made when
/// it is put, because the whole corpus of a row at eight threads is more than this host's memory holds. Compressed,
/// a row's corpus at 2 threads fits in the store's page cache on this host; read from the store's disk, a row would
/// time the disk.
fn file(rows: u64, f: u64) -> Vec<u8> {
    let lines: String = (f * FILE_ROWS..((f + 1) * FILE_ROWS).min(rows))
        .map(|i| line(i) + "\n")
        .collect();
    zstd::bulk::compress(lines.as_bytes(), 3).expect("zstd compresses a file in memory")
}

/// Puts each file of the corpus's first `rows` records with `put`, by its name, and returns the names in order.
fn put_files(rows: u64, put: impl Fn(&str, Vec<u8>) + Sync) -> Vec<String> {
    let files = 0..rows.div_ceil(FILE_ROWS);
    engines::every_file(files.clone(), |f| put(&file_name(f), file(rows, f)));
    files.map(file_name).collect()
}

/// Returns the sum of every series of the gauge `name`, read from the worker's metrics in Prometheus's text format.
/// Returns 0 when there is no such series.
fn sum(name: &str, metrics: &str) -> u64 {
    (metrics.lines())
        .filter(|l| l.strip_prefix(name).is_some_and(|rest| rest.starts_with(['{', ' '])))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        // A sum of whole numbers is exact in an f64 below 2^53 bytes, which no machine's memory reaches.
        .sum::<f64>() as u64
}

/// What the harness sends a request with. A request gives up after `PATIENCE`, so a service that stops answering fails
/// its row rather than holding the run.
fn agent() -> ureq::Agent {
    let config = ureq::Agent::config_builder().http_status_as_error(false);
    config.timeout_global(Some(PATIENCE)).build().into()
}

/// One request, and its status and body. A thread's requests to a service share a connection: a closed connection holds
/// its port for a minute, and a corpus is more files than the host has ports.
fn call(method: &str, url: &str, headers: &[(&str, &str)], body: impl Into<Vec<u8>>) -> (u16, String) {
    thread_local!(static AGENT: ureq::Agent = agent());
    let mut request = ureq::http::Request::builder().method(method).uri(url);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let mut response = AGENT
        .with(|agent| agent.run(request.body(body.into()).unwrap()))
        .unwrap_or_else(|e| panic!("{method} {url}: {e}"));
    let status = response.status().as_u16();
    // A reply is read whole, however long: a bucket's listing outgrows ureq's default cap, and a truncated listing would
    // hide objects.
    let body = (response.body_mut().with_config().limit(u64::MAX).read_to_string())
        .unwrap_or_else(|e| panic!("{method} {url}: {status}, and the body could not be read: {e}"));
    (status, body)
}

/// How long a deleted bucket must stay gone. SeaweedFS recreated 2 of 88 destination buckets half a millisecond after
/// their delete.
const STAYS_DELETED: Duration = Duration::from_millis(100);

/// Deletes `bucket`, and deletes it again each time it comes back.
fn remove_bucket(at: &str, bucket: &str) {
    harness::wait::wait_until(&format!("{bucket} to stay deleted"), PATIENCE, || {
        call("DELETE", &format!("{at}/{bucket}"), &[], "");
        std::thread::sleep(STAYS_DELETED);
        call("HEAD", &format!("{at}/{bucket}"), &[], "").0 == 404
    });
}

/// `call`, which must succeed.
fn ok(method: &str, url: &str, headers: &[(&str, &str)], body: impl Into<Vec<u8>>) -> String {
    let (status, text) = call(method, url, headers, body);
    assert!((200..300).contains(&status), "{method} {url}: {status} {text}");
    text
}

/// `docker compose exec` of `command` in `service`, given `input`.
fn exec(service: &str, command: &[&str], input: &[u8]) {
    exec_with(service, command, |stdin| stdin.write_all(input));
}

/// Runs `command` in `service` with `docker compose exec`, feeding it what `input` writes.
fn exec_with(
    service: &str,
    command: &[&str],
    input: impl FnOnce(&mut std::process::ChildStdin) -> std::io::Result<()>,
) {
    let mut child = Command::new("docker")
        .args(["compose", "-f", "tests/live/compose.live.yaml", "exec", "-T", service])
        .args(command)
        .current_dir(repo())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .expect("docker runs");
    // A command that fails stops reading: its status says why, not the broken pipe.
    let _ = input(&mut child.stdin.take().unwrap());
    let status = child.wait().expect("docker exits");
    assert!(status.success(), "{service}: {} failed", command.join(" "));
}

/// `run` as a name that may not hold a hyphen.
fn underscored(run: &str) -> String {
    run.replace('-', "_")
}

mod s3 {
    use super::*;
    use engines::announced;

    fn keys(at: &str) -> Value {
        json!({"region": "us-east-1", "endpoint": at, "accessKeyId": "SM_AWS_ID", "secretAccessKey": "SM_AWS_KEY"})
    }

    /// `decl` with the keys and endpoint every S3 declaration carries.
    pub fn with_keys(mut decl: Value, at: &str) -> Value {
        decl.as_object_mut()
            .unwrap()
            .extend(keys(at).as_object().unwrap().clone());
        decl
    }

    fn put(at: &str, bucket: &str, rows: u64) -> Vec<String> {
        put_files(rows, |key, body| {
            ok("PUT", &format!("{at}/{bucket}/{key}"), &[], body);
        })
    }

    /// An `s3List` source reading a bucket that holds the corpus.
    pub fn list_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::seaweedfs(&named(run))?;
        live::bucket(&at, run);
        put(&at, run, rows);
        let decl = json!({"id": "in", "type": "s3List", "bucket": run, "pollIntervalSecs": 1});
        Some((with_keys(decl, &at), 0))
    }

    /// An `s3Sqs` source reading a bucket that holds the corpus, from a queue that announces each file.
    pub fn sqs_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::seaweedfs(&named(run))?;
        live::bucket(&at, run);
        let queue = announced::queue(run);
        announced::announce(&queue, run, &put(&at, run, rows));
        let decl = json!({"id": "in", "type": "s3Sqs", "queueUrl": queue});
        Some((with_keys(decl, announced::URL), 0))
    }

    pub fn destination(run: &str) -> Option<Value> {
        let at = live::seaweedfs(&named(run))?;
        live::bucket(&at, run);
        Some(with_keys(
            json!({"id": "out", "type": "s3", "bucket": run, "fileIntervalSecs": FILE_SECS}),
            &at,
        ))
    }

    pub fn iceberg(run: &str) -> Option<Value> {
        let polaris = live::iceberg::polaris(&named(run))?;
        polaris.make_namespace(&[ICEBERG_NAMESPACE.to_string()]);
        Some(with_keys(
            json!({"id": "out", "type": "iceberg", "catalog": polaris.uri(), "warehouse": live::iceberg::WAREHOUSE,
                   "clientId": live::iceberg::POLARIS_ROOT.0, "clientSecret": "SM_POLARIS_SECRET",
                   "scope": live::iceberg::POLARIS_SCOPE, "namespace": ICEBERG_NAMESPACE,
                   "table": underscored(run), "fileIntervalSecs": FILE_SECS}),
            &polaris.s3,
        ))
    }

    pub fn delta(run: &str) -> Option<Value> {
        let at = live::seaweedfs(&named(run))?;
        live::bucket(&at, run);
        Some(with_keys(
            json!({"id": "out", "type": "delta", "location": format!("s3://{run}/table"),
                   "fileIntervalSecs": FILE_SECS}),
            &at,
        ))
    }
}

mod gcs {
    use super::*;

    const KEY: &str = "SM_GCS_KEY";

    fn bucket(at: &str, bucket: &str) {
        ok(
            "POST",
            &format!("{at}/storage/v1/b?project=smeltr"),
            &[("content-type", "application/json")],
            json!({"name": bucket}).to_string(),
        );
    }

    /// Deletes the objects in `bucket`, then `bucket`, because the emulator deletes only an empty bucket.
    pub fn remove(at: &str, bucket: &str) {
        loop {
            let (_, listed) = call("GET", &format!("{at}/storage/v1/b/{bucket}/o"), &[], "");
            let listed: Value =
                serde_json::from_str(&listed).unwrap_or_else(|e| panic!("the listing of {bucket} is not JSON: {e}"));
            let Some(objects) = listed["items"].as_array().filter(|o| !o.is_empty()) else {
                break;
            };
            for object in objects {
                let key = object["name"].as_str().expect("an object's name");
                ok(
                    "DELETE",
                    &format!("{at}/storage/v1/b/{bucket}/o/{}", smeltr::io::http::percent_encode(key)),
                    &[],
                    "",
                );
            }
        }
        call("DELETE", &format!("{at}/storage/v1/b/{bucket}"), &[], "");
    }

    /// Puts the corpus's first `rows` records in `bucket`, each file under its name as the key, and returns the
    /// keys.
    fn put(at: &str, bucket: &str, rows: u64) -> Vec<String> {
        put_files(rows, |key, body| {
            ok(
                "POST",
                &format!("{at}/upload/storage/v1/b/{bucket}/o?uploadType=media&name={key}"),
                &[("content-type", "application/zstd")],
                body,
            );
        })
    }

    pub fn list_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::gcs(&named(run))?;
        bucket(&at, run);
        put(&at, run, rows);
        Some((
            json!({"id": "in", "type": "gcsList", "bucket": run, "endpoint": at, "serviceAccountKey": KEY,
                    "pollIntervalSecs": 1}),
            0,
        ))
    }

    pub fn pubsub_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::gcs(&named(run))?;
        let pubsub = live::pubsub(&named(run))?;
        let project = format!("{pubsub}/v1/projects/smeltr");
        let json_type = [("content-type", "application/json")];
        ok("PUT", &format!("{project}/topics/{run}"), &json_type, "{}");
        ok(
            "PUT",
            &format!("{project}/subscriptions/{run}"),
            &json_type,
            json!({"topic": format!("projects/smeltr/topics/{run}")}).to_string(),
        );
        bucket(&at, run);
        for key in put(&at, run, rows) {
            // `e30=` is `{}`: the notification's attributes carry all it says.
            let message = json!({"data": "e30=", "attributes": {"eventType": "OBJECT_FINALIZE",
                "payloadFormat": "NONE", "bucketId": run, "objectId": key,
                "notificationConfig": "projects/_/buckets/b/notificationConfigs/1"}});
            ok(
                "POST",
                &format!("{project}/topics/{run}:publish"),
                &json_type,
                json!({"messages": [message]}).to_string(),
            );
        }
        Some((
            json!({"id": "in", "type": "gcsPubSub", "subscription": format!("projects/smeltr/subscriptions/{run}"),
                    "pubsubEndpoint": pubsub, "endpoint": at, "serviceAccountKey": KEY}),
            0,
        ))
    }

    pub fn destination(run: &str) -> Option<Value> {
        let at = live::gcs(&named(run))?;
        bucket(&at, run);
        // Each file under one of `io::files`' 8 MiB parts, so it goes up in one request: the emulator refuses a
        // multipart upload (https://github.com/fsouza/fake-gcs-server/issues/852).
        Some(
            json!({"id": "out", "type": "gcs", "bucket": run, "endpoint": at, "serviceAccountKey": KEY,
                    "fileIntervalSecs": FILE_SECS, "maxObjectBytes": "4 MiB"}),
        )
    }
}

mod azure {
    use super::*;

    /// Azurite's published key for `devstoreaccount1`.
    pub const KEY: &str = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    /// A signature for every service and permission of the account, signed with `KEY`, for the harness's own
    /// requests.
    pub const SAS: &str = "sv=2021-08-06&ss=bq&srt=sco&sp=racwdlup&se=2099-01-01T00%3A00%3A00Z&spr=https%2Chttp&\
                       sig=%2BMnHWtCOrvDBlW0BOdq7P%2BNdl9UZ3hedCH6rBnGFXq0%3D";

    fn container(at: &str, container: &str) {
        ok(
            "PUT",
            &format!("{at}/{container}?restype=container&{SAS}"),
            &[],
            Vec::new(),
        );
    }

    /// Puts the corpus's first `rows` records in `container`, each file under its name as the key, and returns the
    /// keys.
    fn put(at: &str, container: &str, rows: u64) -> Vec<String> {
        put_files(rows, |key, body| {
            ok(
                "PUT",
                &format!("{at}/{container}/{key}?{SAS}"),
                &[("x-ms-blob-type", "BlockBlob")],
                body,
            );
        })
    }

    fn decl(at: &str, mut fields: Value) -> Value {
        let common = json!({"account": "devstoreaccount1", "endpoint": at, "accessKey": "SM_AZ_KEY"});
        fields
            .as_object_mut()
            .unwrap()
            .extend(common.as_object().unwrap().clone());
        fields
    }

    pub fn list_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::azure(&named(run))?;
        container(&at, run);
        put(&at, run, rows);
        let list = json!({"id": "in", "type": "azureBlobList", "container": run, "pollIntervalSecs": 1});
        Some((decl(&at, list), 0))
    }

    pub fn queue_source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let at = live::azure(&named(run))?;
        let queues = live::azure_queue(&named(run))?;
        let queue = format!("{queues}/{run}");
        ok("PUT", &format!("{queue}?{SAS}"), &[], Vec::new());
        container(&at, run);
        for key in put(&at, run, rows) {
            let event = json!({"eventType": "Microsoft.Storage.BlobCreated", "subject": "/blobServices/default",
                "id": key, "data": {"api": "PutBlob", "url": format!("{at}/{run}/{key}"), "blobType": "BlockBlob"}});
            let text = event
                .to_string()
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            ok(
                "POST",
                &format!("{queue}/messages?{SAS}"),
                &[],
                format!("<QueueMessage><MessageText>{text}</MessageText></QueueMessage>"),
            );
        }
        Some((
            decl(&at, json!({"id": "in", "type": "azureBlobQueue", "queueUrl": queue})),
            0,
        ))
    }

    pub fn destination(run: &str) -> Option<Value> {
        let at = live::azure(&named(run))?;
        container(&at, run);
        Some(decl(
            &at,
            json!({"id": "out", "type": "azureBlob", "container": run, "fileIntervalSecs": FILE_SECS}),
        ))
    }
}

mod sftp {
    use super::*;

    /// The server's own key, which `tests/live/compose.live.yaml` fixes.
    const HOST_KEY: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICtrmFhIzNfZykft0qVM01An049uIALQomfg4Iag8jK5 smeltr live sftp host";

    /// Makes `upload/{run}`, owned by the user the worker signs in as.
    fn directory(run: &str) -> String {
        let dir = format!("/home/smeltr/upload/{run}");
        exec(
            "sftp",
            &["sh", "-c", &format!("mkdir -p {dir} && chown 1001 {dir}")],
            b"",
        );
        dir
    }

    fn decl(run: &str, id: &str, kind: &str) -> Option<Value> {
        let (host, port) = live::sftp(&named(run))?;
        Some(
            json!({"id": id, "type": kind, "directory": format!("upload/{run}"), "host": host, "port": port,
                    "username": "smeltr", "password": "SM_SFTP_PW", "hostKey": HOST_KEY}),
        )
    }

    pub fn source(run: &str, rows: u64) -> Option<(Value, u64)> {
        let mut decl = decl(run, "in", "sftp")?;
        let dir = directory(run);
        // One tar of every file through one exec, because an exec for each file seeded 1.3 files a second.
        exec_with("sftp", &["tar", "-x", "-C", &dir], |tar| {
            for f in 0..rows.div_ceil(FILE_ROWS) {
                let body = file(rows, f);
                tar.write_all(&tar_header(&file_name(f), body.len()))?;
                tar.write_all(&body)?;
                tar.write_all(&vec![0; body.len().next_multiple_of(512) - body.len()])?;
            }
            tar.write_all(&[0; 1024])
        });
        decl["pollIntervalSecs"] = json!(1);
        Some((decl, 0))
    }

    /// The ustar header of the file `name` of `size` bytes, owned by the user the worker signs in as. Tar extracting as
    /// root keeps the owner the header gives, so the worker can read the file.
    fn tar_header(name: &str, size: usize) -> [u8; 512] {
        let mut header = [0; 512];
        let mut put = |at: usize, field: &[u8]| header[at..at + field.len()].copy_from_slice(field);
        put(0, name.as_bytes());
        put(100, b"0000644\0");
        put(108, b"0001751\0");
        put(116, b"0001751\0");
        put(124, format!("{size:011o}\0").as_bytes());
        put(136, b"00000000000\0");
        put(148, b"        ");
        put(156, b"0");
        put(257, b"ustar\0");
        put(263, b"00");
        let sum: u32 = header.iter().map(|&b| u32::from(b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        header
    }

    /// GNU tar extracts the files that `tar_header` writes headers for, and each comes back with its name and bytes.
    #[test]
    fn tar_extracts_what_tar_header_heads() {
        let dir = std::env::temp_dir().join(format!("sftp-tar-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut tar = Command::new("tar")
            .arg("-x")
            .arg("-C")
            .arg(&dir)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = tar.stdin.take().unwrap();
        let files = [
            ("000000.ndjson", b"{\"a\":1}\n".to_vec()),
            ("000001.ndjson", vec![b'x'; 1000]),
        ];
        for (name, body) in &files {
            stdin.write_all(&tar_header(name, body.len())).unwrap();
            stdin.write_all(body).unwrap();
            stdin
                .write_all(&vec![0; body.len().next_multiple_of(512) - body.len()])
                .unwrap();
        }
        stdin.write_all(&[0; 1024]).unwrap();
        drop(stdin);
        assert!(tar.wait().unwrap().success());
        for (name, body) in &files {
            assert_eq!(&std::fs::read(dir.join(name)).unwrap(), body);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    pub fn destination(run: &str) -> Option<Value> {
        let mut decl = decl(run, "out", "sftp")?;
        directory(run);
        decl["fileIntervalSecs"] = json!(FILE_SECS);
        Some(decl)
    }
}

/// Deploys the source `seed` declares for a run of `case`, with no pipeline, waits until `rows` records arrive, and
/// returns what arrived. `None` when its service is not configured.
fn delivered(case: &Case, rows: u64, seed: impl FnOnce(&str) -> Option<Value>) -> Option<Vec<Value>> {
    let run = format!("cs-test-{}-{}", case.name.replace(' ', "-"), std::process::id());
    let source = seed(&run)?;
    let sink = Sink::keeping();
    let cores = engines::cores_by_cpu();
    let threads = cores[0].len();
    let worker = Smeltr::start(&run, &Cores::of(cores, threads));
    worker.deploy(
        source,
        json!({"id": "out", "type": "http", "url": format!("http://127.0.0.1:{}/", sink.port)}),
        json!([]),
    );
    wait_for(&run, rows, || sink.rows(), || worker.check(&run));
    drop(worker);
    try_remove(case.services, &run);
    let kept = std::mem::take(&mut *sink.kept.as_ref().unwrap().lock().unwrap());
    Some(kept)
}

/// The S3 SQS row's source reads each record of the corpus that the row seeds, once.
#[test]
fn the_s3_sqs_row_reads_each_record_it_seeds_once() {
    let rows = FILE_ROWS + 7;
    let case = CASES.iter().find(|c| c.name == "s3 sqs source").unwrap();
    let Some(kept) = delivered(case, rows, |run| Some(s3::sqs_source(run, rows)?.0)) else {
        return;
    };
    let mut read: Vec<&str> = kept.iter().map(|row| row["_raw"].as_str().unwrap()).collect();
    let mut want: Vec<String> = (0..rows).map(line).collect();
    read.sort_unstable();
    want.sort_unstable();
    assert!(read == want, "the source did not read each record once");
}

/// A table gives each of its rows once after it has grown, and after Trino forgot a table whose files are still there.
#[test]
fn a_grown_table_gives_each_row_once() {
    let rows = 2 * tables::LINES + 7;
    for case in CASES {
        let Leg::TableSource(seed) = case.leg else { continue };
        let Some(kept) = delivered(case, rows, |run| {
            seed(run, 1)?;
            // Dropping a Delta table made at a location leaves its files.
            let catalog = case.name.split(' ').next().unwrap();
            let drop = format!("DROP TABLE {catalog}.{}.{}", tables::SCHEMA, underscored(run));
            live::trino_query(&live::trino(&named(run))?, &drop).expect("the table is dropped");
            seed(run, rows / 2)?;
            assert_eq!(seed(run, rows)?.1, rows, "{} did not grow", case.name);
            let (decl, holds) = seed(run, 1)?;
            assert_eq!(holds, rows, "{} lost rows", case.name);
            Some(decl)
        }) else {
            continue;
        };
        // A row's line follows a hash and a space.
        let mut read: Vec<(u64, &str)> = (kept.iter())
            .map(|row| (row["id"].as_u64().unwrap(), &row["line"].as_str().unwrap()[33..]))
            .collect();
        read.sort_unstable();
        let lines: Vec<String> = (0..tables::LINES).map(line).collect();
        let want: Vec<(u64, &str)> = (0..rows)
            .map(|id| (id, lines[(id % tables::LINES) as usize].as_str()))
            .collect();
        assert!(read == want, "{} did not give each row once", case.name);
    }
}

/// Forwarders that each send one body deliver every line once, whichever chunk holds it.
#[test]
fn forwarders_send_the_corpus_s_lines() {
    let case = CASES.iter().find(|c| c.name == "s2s receiver").unwrap();
    let port = free_loopback().port();
    let rows = FORWARDERS as u64 * per_request();
    let bodies: Vec<Vec<u8>> = (0..FORWARDERS as u64)
        .map(|b| (receivers::S2S.body)(line, b * per_request(), per_request()))
        .collect();
    let kept = delivered(case, rows, |_| {
        // The forwarders connect once the receiver listens.
        std::thread::spawn(move || {
            let deadline = Instant::now() + PATIENCE;
            while std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_err() {
                assert!(Instant::now() < deadline, "the receiver never listened");
                std::thread::sleep(Duration::from_millis(100));
            }
            stream_s2s(port, &Arc::new(bodies), 1);
        });
        Some(receivers::s2s(port))
    })
    .unwrap();
    let mut arrived: Vec<&str> = kept.iter().map(|row| row["_raw"].as_str().unwrap()).collect();
    let mut sent: Vec<String> = (0..rows).map(line).collect();
    arrived.sort_unstable();
    sent.sort_unstable();
    assert!(arrived == sent, "the lines did not each arrive once");
}

mod sql {
    use super::*;

    /// Runs the SQL given after it as the owner of the database, and fails when it fails.
    const PSQL: &[&str] = &[
        "psql",
        "-q",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "smeltr",
        "-d",
        "smeltr",
        "-c",
    ];

    /// A table read in laps.
    pub struct Laps {
        /// The most rows a poll reads.
        batch: u64,
        /// How many polls read the table once. The table holds a whole number of them, so the last poll of a lap is
        /// full and the next starts at once.
        polls: u64,
    }

    impl Laps {
        fn rows(&self) -> u64 {
            self.batch * self.polls
        }
    }

    /// A benchmark row's table: 1 million rows, read by a source's default `batch`.
    pub const LAPS: Laps = Laps {
        batch: 100_000,
        polls: 10,
    };

    /// Reads the table by its primary key, over and over: the row after the last is the first, one `lap` on, so the
    /// position grows for as long as the source reads. Each poll is an index lookup, so the source, not the database,
    /// sets the speed this benchmark row measures. `lap` is a time because a source reading by an integer notes the
    /// largest value and reads no further, so each lap would end in an empty poll and a wait.
    fn decl(kind: &str, host: String, port: u16, table: &str, laps: &Laps) -> Value {
        let last = laps.rows() - 1;
        json!({"id": "in", "type": kind, "host": host, "port": port, "database": "smeltr", "user": "smeltr_reader",
               "password": "SM_SQL_PW", "tls": "disable",
               "query": format!(
                   "SELECT CASE WHEN :last.id = {last} THEN :last.lap + INTERVAL '1' SECOND \
                    ELSE COALESCE(:last.lap, TIMESTAMP '2026-10-01 00:00:00') END AS lap, id, at, line \
                    FROM {table} WHERE id > CASE WHEN :last.id < {last} THEN :last.id ELSE -1 END"
               ),
               "mode": {"type": "incrementing", "position": ["lap", "id"], "start": "beginning",
                        "settleSecs": 0},
               // `at` follows from `id`, a millisecond apart from the first of October.
               "fields": [{"name": "lap", "type": "datetime"}, {"name": "id", "type": "i64"},
                          {"name": "at", "type": "datetime"}, {"name": "line", "type": "str"}],
               "batch": laps.batch, "pollIntervalSecs": 1})
    }

    /// Creates a table in `service` with `create` and fills it by `load`, which reads an `id` and a `line` for each of
    /// its rows. `client` is a command that runs the SQL given after it.
    fn seed(service: &str, client: &[&str], create: &str, load: &str, laps: &Laps) {
        exec(service, &[client, &[create]].concat(), b"");
        exec_with(service, &[client, &[load]].concat(), |stdin| {
            let mut out = std::io::BufWriter::new(stdin);
            for i in 0..laps.rows() {
                // COPY's text format, and LOAD DATA's: a backslash escapes, a tab would end the field and a newline the
                // row.
                let escaped = line(i).replace('\\', "\\\\").replace('\t', "\\t").replace('\n', "\\n");
                writeln!(out, "{i}\t{escaped}")?;
            }
            out.flush()
        });
    }

    pub fn postgres(run: &str, laps: &Laps) -> Option<Value> {
        let (host, port) = live::postgres(&named(run))?;
        let table = underscored(run);
        seed(
            "postgres",
            PSQL,
            // An unlogged table loads faster than a logged one.
            &format!(
                "CREATE UNLOGGED TABLE {table} (id bigint PRIMARY KEY, \
                 at timestamp GENERATED ALWAYS AS (timestamp '2026-10-01 00:00:00' + id * interval '1 millisecond') \
                 STORED, line text NOT NULL); GRANT SELECT ON {table} TO smeltr_reader"
            ),
            // PostgreSQL plans each poll from the statistics of the last ANALYZE. Statistics from before or during the load
            // can make it sort the whole table for every poll.
            &format!("COPY {table} (id, line) FROM STDIN; ANALYZE {table}"),
            laps,
        );
        Some(decl("postgres", host, port, &table, laps))
    }

    /// A destination writing json_app's record to a table that keeps no row, so the benchmark does not time PostgreSQL's
    /// disk.
    pub fn postgres_destination(run: &str) -> Option<Value> {
        let (host, port) = live::postgres(&named(run))?;
        let table = underscored(run);
        let create = format!(
            "CREATE TABLE {table} (\"@timestamp\" timestamptz, _raw text, message jsonb, event jsonb, log jsonb, \
             labels jsonb, error jsonb, \"user\" jsonb, latency_ms double precision, smeltr jsonb, rest jsonb); \
             CREATE FUNCTION {table}() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'; \
             CREATE TRIGGER discard BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION {table}()"
        );
        exec("postgres", &[PSQL, &[&create]].concat(), b"");
        Some(
            json!({"id": "out", "type": "postgres", "host": host, "port": port, "database": "smeltr",
                    "user": "smeltr", "password": "SM_SQL_PW", "tls": "disable", "table": table}),
        )
    }

    /// MySQL and MariaDB share their SQL. Neither needs a GRANT: `smeltr_reader` already has SELECT on the whole
    /// database.
    fn mysql_like(service: &str, client: &str, host: String, port: u16, run: &str, laps: &Laps) -> Value {
        let table = underscored(run);
        seed(
            service,
            &[
                client,
                "--local-infile=1",
                "-usmeltr",
                "-psmeltr-live-1",
                "smeltr",
                "-e",
            ],
            &format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, \
                 at DATETIME(6) GENERATED ALWAYS AS ('2026-10-01' + INTERVAL id * 1000 MICROSECOND) STORED, \
                 line TEXT NOT NULL)"
            ),
            &format!("LOAD DATA LOCAL INFILE '/dev/stdin' INTO TABLE {table} CHARACTER SET utf8mb4 (id, line)"),
            laps,
        );
        decl("mysql", host, port, &table, laps)
    }

    pub fn mysql(run: &str, laps: &Laps) -> Option<Value> {
        let (host, port) = live::mysql(&named(run))?;
        Some(mysql_like("mysql", "mysql", host, port, run, laps))
    }

    pub fn mariadb(run: &str, laps: &Laps) -> Option<Value> {
        let (host, port) = live::mariadb(&named(run))?;
        Some(mysql_like("mariadb", "mariadb", host, port, run, laps))
    }

    /// Every row of the first laps arrives once, so a benchmark never measures a source that skips rows or reads them
    /// again.
    #[test]
    fn a_table_read_in_laps_gives_each_row_once_a_lap() {
        let laps = Laps { batch: 100, polls: 10 };
        for case in CASES {
            let Leg::SqlSource(seed) = case.leg else { continue };
            // Requests arrive in any order, so this waits for more laps than it checks.
            let checked = 3 * laps.rows();
            let Some(kept) = delivered(case, 2 * checked, |run| seed(run, &laps)) else {
                continue;
            };
            let mut read: Vec<(&str, u64)> = (kept.iter())
                .map(|row| (row["lap"].as_str().unwrap(), row["id"].as_u64().unwrap()))
                .collect();
            read.sort_unstable();
            read.truncate(checked as usize);
            assert!(
                (read.into_iter().map(|(_, id)| id)).eq((0..checked).map(|row| row % laps.rows())),
                "{}: a lap skipped or repeated rows",
                case.name
            );
        }
    }
}

/// Delta and Iceberg tables, which Trino fills.
mod tables {
    use super::*;

    /// The table every run reads.
    pub const CORPUS: &str = "cs-corpus";

    /// Trino's schema of the Delta tables.
    pub const SCHEMA: &str = "connector_speed";

    /// The corpus lines a table repeats, kept few enough to fit in one query.
    pub const LINES: u64 = 1_000;

    /// Grows the table `name` of `schema` to at least `rows` rows, and returns the number of rows it then has. Its
    /// files are at `at`, a bucket and a path. A row is an `id`, an `at` that follows from it, and a `line` that starts
    /// with a hash of it. Without the hash, the repeated lines compress so well that a file holds millions of rows.
    /// `with` and the session set Trino's target file size to 16 MB, so that every thread has files to read.
    fn grow(name: &str, schema: &str, at: &str, with: &str, rows: u64) -> Option<u64> {
        let trino = live::trino(&named(name))?;
        let ask =
            |sql: &str| live::trino_query_with(&trino, "delta.target_max_file_size=16MB", sql).expect("Trino answers");
        let name = underscored(name);
        let table = format!("{schema}.{name}");
        if ask(&format!("SHOW TABLES FROM {schema} LIKE '{name}'")).is_empty() {
            // SeaweedFS keeps its files when its container is made again, and Trino and Polaris forget their tables.
            // Trino does not create a table at a location that has files.
            exec(
                "seaweedfs",
                &["weed", "shell"],
                format!("fs.rm -rf /buckets/{at}\n").as_bytes(),
            );
            ask(&format!(
                "CREATE TABLE {table} WITH (location = 's3://{at}'{with}) AS {} WITH NO DATA",
                select(0, 0)
            ));
        }
        let holds = ask(&format!("SELECT count(*) FROM {table}"))[0][0]
            .as_u64()
            .expect("a count");
        if holds < rows {
            ask(&format!("INSERT INTO {table} {}", select(holds, rows)));
        }
        Some(holds.max(rows))
    }

    /// The query that makes the rows with an `id` from `from` until `to`.
    fn select(from: u64, to: u64) -> String {
        let lines: Vec<String> = (0..LINES)
            .map(|i| format!("({i}, '{}')", line(i).replace('\'', "\'\'")))
            .collect();
        // A sequence holds at most 10,000 numbers, so two of them count the repeats.
        format!(
            "SELECT id, timestamp '2026-10-01 00:00:00.000 UTC' + id * interval '0.001' second AS at, \
                    to_hex(md5(to_utf8(cast(id AS varchar)))) || ' ' || line AS line \
             FROM (SELECT (a * 1000 + b) * {LINES} + i AS id, line \
                   FROM UNNEST(sequence({}, {})) AS a(a) CROSS JOIN UNNEST(sequence(0, 999)) AS b(b) \
                   CROSS JOIN (VALUES {}) AS lines(i, line)) \
             WHERE id >= {from} AND id < {to}",
            from / (1_000 * LINES),
            to / (1_000 * LINES),
            lines.join(", ")
        )
    }

    /// `decl` with what every table source here declares.
    fn source(mut decl: Value) -> Value {
        decl["id"] = "in".into();
        decl["pollIntervalSecs"] = 1.into();
        decl["fields"] = json!([{"name": "id", "type": "i64"}, {"name": "at", "type": "datetime"},
                                {"name": "line", "type": "str"}]);
        decl
    }

    pub fn delta(name: &str, rows: u64) -> Option<(Value, u64)> {
        let trino = live::trino(&named(name))?;
        let s3 = live::seaweedfs(&named(name))?;
        live::bucket(&s3, name);
        let schema = format!("delta.{SCHEMA}");
        live::trino_query(&trino, &format!("CREATE SCHEMA IF NOT EXISTS {schema}")).expect("a schema");
        let at = format!("{name}/table");
        let holds = grow(name, &schema, &at, "", rows)?;
        let decl = source(json!({"type": "delta", "location": format!("s3://{at}")}));
        Some((s3::with_keys(decl, &s3), holds))
    }

    pub fn iceberg(name: &str, rows: u64) -> Option<(Value, u64)> {
        let polaris = live::iceberg::polaris(&named(name))?;
        let namespace = [ICEBERG_NAMESPACE.to_string()];
        polaris.make_namespace(&namespace);
        let at = format!("{}/{ICEBERG_NAMESPACE}/{name}", live::iceberg::BUCKET);
        let with = ", target_max_file_size = '16MB'";
        let holds = grow(name, &format!("iceberg.{ICEBERG_NAMESPACE}"), &at, with, rows)?;
        let mut decl = source(polaris.source(live::iceberg::POLARIS_ROOT.0, &namespace, &underscored(name)));
        decl["clientSecret"] = "SM_POLARIS_SECRET".into();
        Some((s3::with_keys(decl, &polaris.s3), holds))
    }
}

mod elastic {
    use super::*;

    pub fn destination(run: &str) -> Option<Value> {
        let url = live::elastic(&named(run))?;
        Some(json!({"id": "out", "type": "elasticsearch", "url": url, "defaultIndex": run}))
    }
}

mod splunk {
    use super::*;

    /// The token `tests/live/compose.live.yaml` gives HEC, with indexer acknowledgement off.
    pub const TOKEN: &str = "00000000-0000-0000-0000-000000000001";

    /// `TOKEN` as the HTTP destination presents it.
    pub const AUTHORIZATION: &str = "Splunk 00000000-0000-0000-0000-000000000001";

    /// Returns the `Authorization` header value for Splunk's management API.
    pub fn admin(splunk: &live::Splunk) -> String {
        use base64::Engine;
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(&splunk.auth)
        )
    }

    /// Makes the index named `run`, which the row writes to and `remove` deletes. Panics if the management API refuses.
    fn index(splunk: &live::Splunk, run: &str) {
        let admin = admin(splunk);
        let headers = [
            ("authorization", admin.as_str()),
            ("content-type", "application/x-www-form-urlencoded"),
        ];
        ok(
            "POST",
            &format!("{}/services/data/indexes", splunk.api),
            &headers,
            index_form(run),
        );
    }

    /// The form that makes the index named `run`. With Splunk's default of 6 concurrent splunk-optimize processes,
    /// a row's hot bucket gathered tsidx files faster than they were merged, and Splunk paused the index for up to 7 s
    /// at a time, which made a timing invalid. With 16, no pause in a row lasted longer than 1.4 s.
    fn index_form(run: &str) -> String {
        format!("name={run}&maxConcurrentOptimizes=16")
    }

    /// A row's index is made with more concurrent optimizes than Splunk's default, so that merging its tsidx files
    /// keeps up with the row.
    #[test]
    fn a_row_index_runs_more_optimizes_than_the_default() {
        assert_eq!(index_form("cs-x"), "name=cs-x&maxConcurrentOptimizes=16");
    }

    pub fn hec(run: &str) -> Option<Value> {
        let splunk = live::splunk(&named(run))?;
        index(&splunk, run);
        Some(
            json!({"id": "out", "type": "splunkHec", "url": splunk.hec, "token": "SM_HEC_TOKEN",
                    "acknowledgement": "receipt", "index": run}),
        )
    }

    /// The HTTP destination, posting lines to HEC's raw endpoint.
    pub fn http(run: &str) -> Option<Value> {
        let splunk = live::splunk(&named(run))?;
        index(&splunk, run);
        Some(json!({"id": "out", "type": "http",
                    "url": format!("{}/services/collector/raw?index={run}&sourcetype=connector:speed", splunk.hec),
                    "credentials": {"Authorization": "SM_HEC_AUTH"}}))
    }
}

/// How the harness sends a receiver a corpus: requests of `PER_REQUEST` records to `path`, each built by `body` of
/// the corpus's records `line` makes.
struct Push {
    path: &'static str,
    /// The `Authorization` header, with `RECEIVER_TOKEN` where `{}` stands.
    authorization: &'static str,
    headers: &'static [(&'static str, &'static str)],
    body: fn(line: Line, first: u64, count: u64) -> Vec<u8>,
}

/// A corpus's record of each index, as its text.
type Line = fn(u64) -> String;

/// The receiver's declaration on `port`, admitting `RECEIVER_TOKEN`.
type Receiver = fn(port: u16) -> Value;

mod receivers {
    use super::*;

    /// Lines in one chunk of a file: under the 64 KB a universal forwarder reads at once.
    const CHUNK_LINES: usize = 190;

    fn tokens() -> Value {
        json!({"bench": "SM_RECEIVER_TOKEN"})
    }

    pub fn http(port: u16) -> Value {
        json!({"id": "in", "type": "httpReceiver", "port": port, "framing": "lines", "tokens": tokens()})
    }

    pub const HTTP: Push = Push {
        path: "/",
        authorization: "Bearer {}",
        headers: &[],
        body: lines,
    };

    pub fn hec(port: u16) -> Value {
        json!({"id": "in", "type": "hecReceiver", "port": port, "tokens": {"bench": {"token": "SM_RECEIVER_TOKEN"}}})
    }

    /// The event endpoint, as Splunk's logging libraries and forwarders post to it: an envelope for each record, its
    /// event the record's line.
    pub const HEC: Push = Push {
        path: "/services/collector/event",
        authorization: "Splunk {}",
        headers: &[],
        body: |line, first, count| {
            (first..first + count)
                .flat_map(|i| {
                    json!({"event": line(i), "time": 1_790_000_000 + i / 1000})
                        .to_string()
                        .into_bytes()
                })
                .collect()
        },
    };

    pub fn s2s(port: u16) -> Value {
        json!({"id": "in", "type": "s2sReceiver", "port": port, "tokens": tokens()})
    }

    /// A v4 stream of events, each a chunk of a file's lines on channel 1, as large as a universal forwarder reads.
    pub const S2S: Push = Push {
        path: "",
        authorization: "",
        headers: &[],
        body: |line, first, count| {
            let mut events = V4::default();
            for from in (first..first + count).step_by(CHUNK_LINES) {
                let to = (from + CHUNK_LINES as u64).min(first + count);
                events.chunk(1, from, &lines(line, from, to - from), false);
            }
            events.0
        },
    };

    pub fn elastic(port: u16) -> Value {
        json!({"id": "in", "type": "elasticReceiver", "port": port, "tokens": tokens()})
    }

    pub const ELASTIC: Push = Push {
        path: "/logs/_bulk",
        authorization: "Bearer {}",
        headers: &[("content-type", "application/x-ndjson")],
        body: |line, first, count| {
            (first..first + count)
                .flat_map(|i| format!("{{\"create\":{{}}}}\n{}\n", line(i)).into_bytes())
                .collect()
        },
    };

    pub fn otlp(port: u16) -> Value {
        json!({"id": "in", "type": "otlpReceiver", "port": port, "tokens": tokens()})
    }

    /// Protobuf, as an OpenTelemetry exporter sends by default: an `ExportLogsServiceRequest` of one resource and
    /// one scope, each record's body its line. Its field 1 is the resource's logs, whose field 2 is the scope's, whose
    /// field 2 is a record: its time field 1, its body field 5, a string value's field 1.
    pub const OTLP: Push = Push {
        path: "/v1/logs",
        authorization: "Bearer {}",
        headers: &[("content-type", "application/x-protobuf")],
        body: |line, first, count| {
            let mut scope = Vec::new();
            for i in first..first + count {
                let mut record = Vec::new();
                varint(&mut record, 1 << 3 | 1);
                record.extend_from_slice(&((1_790_000_000_000 + i) * 1_000_000).to_le_bytes());
                let mut body = Vec::new();
                field(&mut body, 1, line(i).as_bytes());
                field(&mut record, 5, &body);
                field(&mut scope, 2, &record);
            }
            let mut resource = Vec::new();
            field(&mut resource, 2, &scope);
            let mut request = Vec::new();
            field(&mut request, 1, &resource);
            request
        },
    };

    pub fn prometheus(port: u16) -> Value {
        json!({"id": "in", "type": "prometheusReceiver", "port": port, "tokens": tokens()})
    }

    pub const PROMETHEUS: Push = Push {
        path: "/api/v1/write",
        authorization: "Bearer {}",
        headers: &[
            ("content-type", "application/x-protobuf"),
            ("content-encoding", "snappy"),
            ("x-prometheus-remote-write-version", "0.1.0"),
        ],
        body: remote_write,
    };

    fn lines(line: Line, first: u64, count: u64) -> Vec<u8> {
        (first..first + count)
            .flat_map(|i| (line(i) + "\n").into_bytes())
            .collect()
    }

    fn varint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push(v as u8 | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    /// A protobuf field of length-delimited `bytes`.
    fn field(out: &mut Vec<u8>, number: u64, bytes: &[u8]) {
        varint(out, number << 3 | 2);
        varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }

    /// A remote write 1.0 `WriteRequest` of `count` series, a sample each, snappy-compressed. Its protobuf written
    /// out by hand: field 1 of a request is a series, whose field 1 is a label and field 2 a sample. A sample is made
    /// of its index, not of a corpus's records.
    fn remote_write(_line: Line, first: u64, count: u64) -> Vec<u8> {
        fn label(name: &str, value: &str) -> Vec<u8> {
            let mut l = Vec::new();
            field(&mut l, 1, name.as_bytes());
            field(&mut l, 2, value.as_bytes());
            l
        }
        let mut request = Vec::new();
        for i in first..first + count {
            let mut series = Vec::new();
            field(&mut series, 1, &label("__name__", "connector_speed_requests_total"));
            field(&mut series, 1, &label("instance", &format!("host-{}", i % 1000)));
            field(&mut series, 1, &label("path", &format!("/api/v{}/items", i % 7)));
            let mut sample = Vec::new();
            // A double, field 1; the time in milliseconds, field 2.
            sample.push(1 << 3 | 1);
            sample.extend_from_slice(&(i as f64).to_le_bytes());
            varint(&mut sample, 2 << 3);
            varint(&mut sample, 1_790_000_000_000 + i);
            field(&mut series, 2, &sample);
            field(&mut request, 1, &series);
        }
        snap::raw::Encoder::new().compress_vec(&request).expect("snappy")
    }

    pub fn syslog(port: u16) -> Value {
        json!({"id": "in", "type": "socketReceiver", "framing": "syslog", "port": port, "allowFrom": ["0.0.0.0/0"]})
    }
}

/// A row's worker gets whole cores, both hardware threads of each, and everything else gets the cores that remain.
#[test]
fn the_worker_gets_both_hardware_threads_of_whole_cores() {
    let cores = Cores::of(vec![vec![0, 4], vec![1, 5], vec![2, 6], vec![3, 7]], 4);
    assert_eq!(
        (cores.transform.as_slice(), cores.rest.as_slice()),
        ([0, 4, 1, 5].as_slice(), [2, 6, 3, 7].as_slice())
    );
    assert_eq!(cores.with(2).transform, [0, 4]);
}

/// The peer saturates when its busiest thread does, not when its threads together reach one core.
#[test]
fn the_peer_is_its_busiest_thread_since_the_row_began() {
    let before = [(1, "a", 5.0), (2, "b", 1.0)];
    assert_eq!(
        busiest_since(&before, &[(1, "a", 6.0), (2, "b", 3.0), (3, "a", 1.5)]),
        ("b", 2.0)
    );
    assert_eq!(busiest_since(&before, &[(1, "a", 6.0), (3, "a", 2.5)]), ("a", 2.5));
}

/// Bound by names whose resource ran out, at nine tenths of a core or of the cores, in the order `bound` checks them;
/// Service cores counts every process the peer ran, those that exited included.
#[test]
fn a_row_names_whose_resource_ran_out() {
    let at = |transform: f64, busiest: f64, peer: f64, rest: f64, cores: f64| Measured {
        rows: 1_000_000,
        warm: Duration::ZERO,
        bytes_in: 0,
        wall: Duration::from_secs(10),
        threads: 1,
        transform,
        busiest: ("smeltr-kafka-re".into(), busiest),
        peer: ("postgres", peer),
        service: 15.0,
        rest,
        cores,
        engine: "smeltr",
        ..Measured::default()
    };
    assert_eq!(at(9.0, 9.0, 9.0, 1.0, 1.0).bound(), "smeltr transform");
    assert_eq!(at(0.0, 9.0, 9.0, 1.0, 1.0).bound(), "smeltr kafka-re");
    assert_eq!(at(0.0, 0.0, 9.0, 1.0, 1.0).bound(), "postgres thread");
    assert_eq!(at(0.0, 0.0, 0.0, 0.9, 1.0).bound(), "harness cores");
    assert_eq!(at(0.0, 0.0, 0.0, 0.0, 0.9).bound(), "smeltr cores");
    let vector = Measured {
        engine: "vector",
        ..at(0.0, 0.0, 0.0, 0.0, 0.9)
    };
    let named = vector.bound();
    assert_eq!(
        named, "vector cores",
        "an engine row did not name its own engine: {named}"
    );
    // An engine on another host whose CPU filled nine tenths of its threads' seconds.
    let remote = Measured {
        cpu: 9.0,
        ..at(0.0, 0.0, 0.0, 0.0, 0.0)
    };
    let share = remote.cpu_share();
    assert_eq!(
        share, 0.9,
        "an engine that used 9 of 10 thread-seconds showed {share} of its threads, not 0.9"
    );
    assert_eq!(Measured { cores: share, ..remote }.bound(), "smeltr cores");
    let waited = at(0.0, 0.0, 8.9, 0.0, 0.0);
    assert_eq!(waited.bound(), "nothing saturated");
    assert!(
        table::markdown(&[Run {
            subject: Subject {
                engine: "smeltr",
                ran: "postgres source bare".into(),
                ceiling: None
            },
            threads: 1,
            ended: Ended::Measured(waited)
        }])
        .contains("| 1.5 | 0% |  | nothing saturated |"),
        "a row shows the cores the service used"
    );
}

/// A process's use is its threads by name, its CPU seconds and the most memory it held; a process that does not exist
/// used nothing.
#[test]
fn a_process_used_its_threads_cpu_and_memory() {
    let me = Used::process(Some(std::process::id()));
    assert!(!me.threads.is_empty(), "a running process showed no threads");
    assert!(me.peak > 0, "a running process showed no memory");
    let none = Used::process(None);
    assert!(
        none.threads.is_empty() && none.cpu == 0.0 && none.peak == 0,
        "a process that does not exist showed some use"
    );
}

/// A row's peer is the CPU of the services it names, so each must be a service `just live-up` runs. A run stops every
/// service no row names, so a row must name each service that the services it names depend on.
#[test]
fn every_row_names_services_live_up_runs_and_what_they_depend_on() {
    let compose = std::fs::read_to_string(repo().join("tests/live/compose.live.yaml")).expect("the compose file");
    let compose = &yaml_rust2::YamlLoader::load_from_str(&compose).expect("YAML")[0]["services"];
    for case in CASES {
        for service in case.services {
            assert!(!compose[*service].is_badvalue(), "{}: no service {service}", case.name);
            let depends = &compose[*service]["depends_on"];
            let on: Vec<&str> = match (depends.as_vec(), depends.as_hash()) {
                (Some(list), _) => list.iter().filter_map(|d| d.as_str()).collect(),
                (_, Some(map)) => map.keys().filter_map(|d| d.as_str()).collect(),
                _ => Vec::new(),
            };
            for needed in on {
                assert!(
                    case.services.contains(&needed),
                    "{}: {service} depends on {needed}, which it does not name",
                    case.name
                );
            }
        }
    }
}

/// Each container the harness starts, a relay included, carries its harness's label, so removing a harness's
/// containers removes it too.
#[test]
#[ignore = "needs Docker"]
fn a_relay_is_removed_with_its_harness_s_containers() {
    // The relay keeps a connection open only while the address it forwards to accepts one.
    let to = std::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    let relay = Relay::start(
        to.local_addr().unwrap().port(),
        Link::Bare,
        &Cores::of(engines::cores_by_cpu(), 1),
    );
    remove_containers(&|harness| harness == std::process::id().to_string());
    let out = Command::new("docker")
        .args(["ps", "-aq", "--filter", &format!("id={}", relay.container.id)])
        .output()
        .expect("docker runs");
    assert!(out.stdout.is_empty(), "the relay outlived its harness's containers");
}

/// A process that names a harness no longer alive is stopped; one that names a live harness is left running.
#[test]
fn a_run_stops_what_dead_harnesses_left_running() {
    let mut gone = Command::new("true").spawn().unwrap();
    gone.wait().unwrap();
    let start = |harness: u32| {
        Command::new("sleep")
            .arg("60")
            .env(HARNESS_ENV, harness.to_string())
            .spawn()
            .unwrap()
    };
    let (mut orphan, mut live) = (start(gone.id()), start(std::process::id()));
    let deadline = Instant::now() + Duration::from_secs(5);
    while orphan.try_wait().unwrap().is_none() {
        // Linux can show a process that has just started with no environment yet, so one look may miss it.
        stop_processes(&|harness| harness == gone.id().to_string());
        assert!(Instant::now() < deadline, "the dead harness's process still runs");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        live.try_wait().unwrap().is_none(),
        "the live harness's process was stopped"
    );
    live.kill().unwrap();
    live.wait().unwrap();
}

/// What `on_stop` is given stays listed until its guard is dropped.
#[test]
fn an_undo_is_listed_until_its_guard_is_dropped() {
    let listed = || ON_STOP.lock().unwrap_or_else(std::sync::PoisonError::into_inner).len();
    let before = listed();
    let guard = on_stop(|| {});
    assert_eq!(listed(), before + 1);
    drop(guard);
    assert_eq!(listed(), before);
}

#[test]
fn a_request_to_a_service_gives_up_after_patience() {
    assert_eq!(agent().config().timeouts().global, Some(PATIENCE));
}

#[test]
fn a_reply_longer_than_ureqs_default_cap_is_read_whole() {
    use std::io::{Read, Write};
    // A reply larger than the 10 MB that ureq reads by default, as a large bucket's listing is.
    const LONG: usize = 11 * 1024 * 1024;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0; 1024];
        let _ = stream.read(&mut request).unwrap();
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {LONG}\r\nconnection: close\r\n\r\n");
        stream.write_all(head.as_bytes()).unwrap();
        stream.write_all(&vec![b'x'; LONG]).unwrap();
    });
    let (status, body) = call("GET", &url, &[], "");
    server.join().unwrap();
    assert_eq!((status, body.len()), (200, LONG));
}

/// The server takes one connection and then stops listening, so a second connection would be refused.
#[test]
fn a_threads_requests_share_a_connection() {
    use std::io::BufRead;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        drop(listener);
        let mut requests = std::io::BufReader::new(stream.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            while line != "\r\n" {
                line.clear();
                assert_ne!(requests.read_line(&mut line).unwrap(), 0, "the connection closed");
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
                .unwrap();
        }
    });
    for _ in 0..2 {
        assert_eq!(call("GET", &url, &[], ""), (200, "ok".to_string()));
    }
    server.join().unwrap();
}

/// A gauge is summed over its series from the worker's metrics, and other gauges are left out, even one whose name
/// begins with `name`.
#[test]
fn a_gauge_is_summed_over_its_series_from_the_workers_metrics() {
    let metrics = "# TYPE smeltr_source_held_bytes gauge\n\
                   smeltr_source_held_bytes{source=\"in\"} 4294967296\n\
                   smeltr_source_held_bytes{source=\"other\"} 1024\n\
                   smeltr_source_held_bytes_peak 9\n\
                   smeltr_source_lane_bytes{source=\"in\"} 7\n\
                   smeltr_source_shared_memory_budget_bytes 1900000000\n";
    assert_eq!(sum("smeltr_source_held_bytes", metrics), 4_294_968_320);
    assert_eq!(sum("smeltr_source_shared_memory_budget_bytes", metrics), 1_900_000_000);
}

#[test]
fn a_bucket_that_comes_back_after_its_delete_is_deleted_again() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", listener.local_addr().unwrap());
    // Answers that the bucket is still there until it has been deleted twice, and returns how many deletes it took.
    let server = std::thread::spawn(move || {
        let mut deletes = 0;
        loop {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 1024];
            let read = stream.read(&mut request).unwrap();
            let status = match &request[..read] {
                r if r.starts_with(b"DELETE") => {
                    deletes += 1;
                    204
                }
                _ if deletes < 2 => 200,
                _ => 404,
            };
            write!(
                stream,
                "HTTP/1.1 {status} -\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            )
            .unwrap();
            if status == 404 {
                return deletes;
            }
        }
    });
    remove_bucket(&at, "returning");
    assert_eq!(server.join().unwrap(), 2);
}
