//! A sweep's results as one file, `target/benchmarks/results.json`, for a reader to check every number against what
//! ran: the commit and settings, both hosts, each engine's image, the harness's ceilings, and for each row its check,
//! every round it was timed and the files `publish` kept of it.

use std::collections::BTreeMap;

use serde::Serialize;

use super::*;

/// Where the sweep's results are written.
pub fn path() -> PathBuf {
    repo().join("target/benchmarks/results.json")
}

#[derive(Serialize)]
pub struct Results<'a> {
    /// Whether every run of the sweep ran.
    complete: bool,
    /// The commit the harness and smeltr were built from.
    commit: String,
    /// Whether the checkout differed from `commit` in a file git tracks.
    changed: bool,
    /// When the sweep ended, in seconds since the Unix epoch.
    finished_unix_s: u64,
    /// Every `ENGINE…` variable the sweep ran with.
    settings: BTreeMap<String, String>,
    threads_per_core: usize,
    engine_host: Host,
    harness_host: Host,
    kafka_image: &'static str,
    engines: Vec<Image>,
    ceilings: Vec<Ceiling<'a>>,
    pipelines: Vec<Pipeline>,
    rows: Vec<Row<'a>>,
}

/// What a host is, as its Docker and its kernel say.
#[derive(Serialize, Default, Clone, PartialEq, Debug)]
pub struct Host {
    /// The machine's product name, such as an EC2 instance type.
    machine: Option<String>,
    cpu: Option<String>,
    threads: Option<u64>,
    memory_bytes: Option<u64>,
    kernel: Option<String>,
    os: Option<String>,
    docker: Option<String>,
}

#[derive(Serialize)]
struct Image {
    engine: &'static str,
    image: &'static str,
}

#[derive(Serialize)]
struct Ceiling<'a> {
    input: &'static str,
    pipeline: &'a str,
    records_per_sec: f64,
}

#[derive(Serialize)]
struct Pipeline {
    name: &'static str,
    /// The mean size of the corpus's records, over those each check sends.
    record_bytes: f64,
}

/// One subject, at every thread count.
#[derive(Serialize, Debug)]
struct Row<'a> {
    engine: &'static str,
    ran: &'a str,
    /// Why its output failed the check, which leaves it untimed.
    check_failed: Option<&'a str>,
    runs: Vec<Run<'a>>,
    /// What `publish` kept of its check, each file by its name.
    published: BTreeMap<String, String>,
}

#[derive(Serialize, Debug)]
struct Run<'a> {
    threads: usize,
    round: usize,
    #[serde(flatten)]
    timed: Option<Timed>,
    failed: Option<&'a str>,
    /// The row's service was not running.
    skipped: bool,
}

/// What a run measured, as the file names it.
#[derive(Serialize, Debug, PartialEq)]
struct Timed {
    records_per_sec: f64,
    mb_in_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    mb_out_per_sec: Option<f64>,
    /// Cores the engine used, on average.
    cores_used: f64,
    peak_bytes: u64,
    /// Cores the service at the other end used, on average.
    service_cores: f64,
    /// The share of the harness's cores that were busy, from 0 to 1.
    harness_busy: f64,
    /// Records delivered while the clock ran.
    delivered_while_timed: u64,
    seconds: f64,
    delivered: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    compression_ratio: Option<f64>,
    bound_by: String,
}

impl From<&Measured> for Timed {
    fn from(m: &Measured) -> Timed {
        Timed {
            records_per_sec: m.rows_per_sec(),
            mb_in_per_sec: m.mb_in_per_sec(),
            mb_out_per_sec: m.mb_out_per_sec(),
            cores_used: m.cpu_cores(),
            peak_bytes: m.peak,
            service_cores: m.service_cores(),
            harness_busy: m.rest,
            delivered_while_timed: m.delivered_while_timed,
            seconds: m.wall.as_secs_f64(),
            delivered: m.delivered,
            compression_ratio: m.compression,
            bound_by: m.bound(),
        }
    }
}

/// The sweep's results. `timed` holds each round's runs in the order they ran, so a row's runs at one thread count
/// are its rounds in order.
/// Writes `results` to [`path`].
pub fn write(results: &Results) {
    // Through a file beside it and a rename, so a sweep stopped mid-write leaves the last results whole.
    let partial = path().with_extension("json.partial");
    std::fs::create_dir_all(partial.parent().expect("a directory")).unwrap();
    std::fs::write(&partial, serde_json::to_string_pretty(results).unwrap()).unwrap();
    std::fs::rename(partial, path()).unwrap();
}

/// The engine's host and the harness's, read once a sweep, after the engines' images are on the engine's host.
pub fn hosts(engines: &[Engine]) -> (Host, Host) {
    let harness_host = this_host();
    let engine_host = match (engine_host(), engines.first()) {
        (Some(remote), Some(e)) => host_through(&remote, e.image()),
        _ => harness_host.clone(),
    };
    (engine_host, harness_host)
}

/// The sweep's results so far: `complete` once every run has run, so a sweep stopped early still leaves what it
/// measured.
pub fn collect<'a>(
    complete: bool,
    (engine_host, harness_host): &(Host, Host),
    engines: &[Engine],
    cases: &[Case],
    runs: &'a [table::Run],
    ceilings: &'a [(In, &str, f64)],
    published: impl Fn(&Subject) -> BTreeMap<String, String>,
) -> Results<'a> {
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(repo())
            .args(args)
            .output()
            .expect("git runs");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    Results {
        complete,
        commit: git(&["rev-parse", "HEAD"]),
        changed: !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty(),
        finished_unix_s: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        settings: (std::env::vars())
            .filter(|(k, _)| k.starts_with("ENGINE") || k.starts_with("BENCH"))
            .collect(),
        threads_per_core: threads_per_core(),
        engine_host: engine_host.clone(),
        harness_host: harness_host.clone(),
        kafka_image: KAFKA_IMAGE,
        engines: (engines.iter())
            .map(|e| Image {
                engine: e.label(),
                image: e.image(),
            })
            .collect(),
        ceilings: by_pipeline(cases, ceilings),
        pipelines: pipelines(cases),
        rows: rows(runs, published),
    }
}

/// The harness's ceiling for each case: measured once for each input and corpus, so pipelines over one corpus share it.
fn by_pipeline<'a>(cases: &[Case], ceilings: &[(In, &str, f64)]) -> Vec<Ceiling<'a>> {
    (cases.iter())
        .filter_map(|&(w, t)| {
            let &(input, _, records_per_sec) = ceilings.iter().find(|c| (c.0, c.1) == (t.from, w.records.name))?;
            Some(Ceiling {
                input: input.label(),
                pipeline: w.name,
                records_per_sec,
            })
        })
        .collect()
}

fn pipelines(cases: &[Case]) -> Vec<Pipeline> {
    let mut out: Vec<Pipeline> = Vec::new();
    for &(w, _) in cases {
        if out.iter().all(|p| p.name != w.name) {
            out.push(Pipeline {
                name: w.name,
                record_bytes: w.records.record_bytes(),
            });
        }
    }
    out
}

/// A row for each subject, in the order they first ran, its runs by thread count and then round. A row that failed
/// its check has no runs.
fn rows<'a>(runs: &'a [table::Run], published: impl Fn(&Subject) -> BTreeMap<String, String>) -> Vec<Row<'a>> {
    let mut subjects: Vec<&Subject> = Vec::new();
    for r in runs {
        if !subjects.contains(&&r.subject) {
            subjects.push(&r.subject);
        }
    }
    (subjects.into_iter())
        .map(|subject| {
            let mine: Vec<&table::Run> = runs.iter().filter(|r| r.subject == *subject).collect();
            let check_failed = mine.iter().find_map(|r| match &r.ended {
                Ended::CheckFailed(why) => Some(why.as_str()),
                _ => None,
            });
            let timed: Vec<&&table::Run> = (mine.iter())
                .filter(|r| !matches!(r.ended, Ended::CheckFailed(_)))
                .collect();
            let mut counts: Vec<usize> = timed.iter().map(|r| r.threads).collect();
            counts.sort_unstable();
            counts.dedup();
            let runs = (counts.iter())
                .flat_map(|&n| {
                    (timed.iter().filter(move |r| r.threads == n))
                        .enumerate()
                        .map(move |(round, r)| Run {
                            threads: n,
                            round,
                            timed: match &r.ended {
                                Ended::Measured(m) => Some(Timed::from(m)),
                                _ => None,
                            },
                            failed: match &r.ended {
                                Ended::Failed(why) => Some(why.as_str()),
                                _ => None,
                            },
                            skipped: matches!(r.ended, Ended::Skipped),
                        })
                })
                .collect();
            Row {
                engine: subject.engine,
                ran: &subject.ran,
                check_failed,
                runs,
                // A row that failed its check published nothing this sweep; what its directory holds is older.
                published: check_failed.map_or_else(|| published(subject), |_| BTreeMap::new()),
            }
        })
        .collect()
}

/// Every file in `dir`, by its name. A file that is not text is left out: none that `publish` keeps is.
pub(crate) fn published(dir: &std::path::Path) -> BTreeMap<String, String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    (entries.flatten())
        .filter_map(|e| {
            let text = std::fs::read_to_string(e.path()).ok()?;
            Some((e.file_name().to_string_lossy().into_owned(), text))
        })
        .collect()
}

/// This host, read from its own files and its Docker.
fn this_host() -> Host {
    let read = |path: &str| std::fs::read_to_string(path).ok();
    Host {
        machine: read("/sys/devices/virtual/dmi/id/product_name").map(|s| s.trim().to_string()),
        cpu: read("/proc/cpuinfo").as_deref().and_then(cpu_model),
        ..docker_info(None)
    }
}

/// The host `docker` reaches, its files read in a container of `image`, which that host holds once a row has run.
fn host_through(docker_host: &str, image: &str) -> Host {
    let cat = |path: &str| {
        let out = docker(Some(docker_host))
            .args(["run", "--rm", "--entrypoint", "cat", image, path])
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    };
    Host {
        machine: cat("/sys/devices/virtual/dmi/id/product_name").map(|s| s.trim().to_string()),
        cpu: cat("/proc/cpuinfo").as_deref().and_then(cpu_model),
        ..docker_info(Some(docker_host))
    }
}

/// What `docker info` says of the host it reaches.
fn docker_info(docker_host: Option<&str>) -> Host {
    let info: Value = docker(docker_host)
        .args(["info", "--format", "{{json .}}"])
        .output()
        .ok()
        .and_then(|o| serde_json::from_slice(&o.stdout).ok())
        .unwrap_or_default();
    let text = |k: &str| info[k].as_str().map(str::to_string);
    Host {
        threads: info["NCPU"].as_u64(),
        memory_bytes: info["MemTotal"].as_u64(),
        kernel: text("KernelVersion"),
        os: text("OperatingSystem"),
        docker: text("ServerVersion"),
        ..Host::default()
    }
}

/// The first processor's model name in `/proc/cpuinfo`.
fn cpu_model(cpuinfo: &str) -> Option<String> {
    cpuinfo
        .lines()
        .find_map(|l| l.strip_prefix("model name")?.split_once(':'))
        .map(|(_, name)| name.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run of `records_per_sec` over two seconds.
    fn timed(records_per_sec: f64) -> Measured {
        Measured {
            engine: "smeltr",
            rows: (records_per_sec * 2.0) as u64,
            delivered_while_timed: 1_000,
            wall: Duration::from_secs(2),
            warm: Duration::from_secs(20),
            cpu: 3.0,
            peak: 1_000_000,
            service: 1.0,
            rest: 0.25,
            delivered: 3_000,
            ..Measured::default()
        }
    }

    #[test]
    fn cpu_model_reads_the_first_processor() {
        let info = "processor\t: 0\nvendor_id\t: GenuineIntel\nmodel name\t: Intel(R) Xeon(R) 6975P-C\n\n\
                    processor\t: 1\nmodel name\t: other\n";
        assert_eq!(cpu_model(info).as_deref(), Some("Intel(R) Xeon(R) 6975P-C"));
        assert_eq!(cpu_model("processor\t: 0\n"), None);
    }

    fn subject(engine: &'static str) -> Subject {
        Subject {
            engine,
            ran: "json_app http".into(),
            ceiling: None,
        }
    }

    fn ran(engine: &'static str, threads: usize, ended: Ended) -> table::Run {
        table::Run {
            subject: subject(engine),
            threads,
            ended,
        }
    }

    #[test]
    fn a_row_holds_every_round_at_every_thread_count_in_order() {
        // Two rounds over 2 and 4 threads, the second round running the counts the other way.
        let ran = vec![
            ran("smeltr", 2, Ended::Measured(timed(10.0))),
            ran("smeltr", 4, Ended::Measured(timed(20.0))),
            ran("smeltr", 4, Ended::Failed("the broker died".to_string())),
            ran("smeltr", 2, Ended::Measured(timed(11.0))),
        ];
        let rows = rows(&ran, |_| BTreeMap::new());
        let runs: Vec<_> = (rows[0].runs.iter())
            .map(|r| {
                (
                    r.threads,
                    r.round,
                    r.timed.as_ref().map(|t| t.records_per_sec),
                    r.failed,
                )
            })
            .collect();
        assert_eq!(
            runs,
            [
                (2, 0, Some(10.0), None),
                (2, 1, Some(11.0), None),
                (4, 0, Some(20.0), None),
                (4, 1, None, Some("the broker died")),
            ]
        );
        assert_eq!(rows[0].check_failed, None);
    }

    #[test]
    fn a_row_that_failed_its_check_says_why_and_has_no_runs() {
        let refused = vec![ran("vector", 2, Ended::CheckFailed("3 documents, want 4".to_string()))];
        let stale = |_: &Subject| BTreeMap::from([("vector.json".to_string(), "{}".to_string())]);
        let rows = rows(&refused, stale);
        assert_eq!(rows[0].check_failed, Some("3 documents, want 4"));
        assert!(rows[0].runs.is_empty());
        assert!(
            rows[0].published.is_empty(),
            "an older sweep's files are not this row's"
        );
    }

    #[test]
    fn a_run_serializes_its_measurements_beside_its_place() {
        let t = timed(10.0);
        let run = Run {
            threads: 4,
            round: 1,
            timed: Some(Timed::from(&t)),
            failed: None,
            skipped: false,
        };
        assert_eq!(
            serde_json::to_value(&run).unwrap(),
            json!({
                "threads": 4, "round": 1, "failed": null, "skipped": false,
                "records_per_sec": 10.0, "mb_in_per_sec": 0.0, "cores_used": 1.5, "peak_bytes": 1_000_000,
                "service_cores": 0.5, "harness_busy": 0.25,
                "delivered_while_timed": 1_000, "seconds": 2.0, "delivered": 3_000, "bound_by": "nothing saturated",
            })
        );
    }

    #[test]
    fn published_reads_every_text_file_by_name() {
        let dir = std::env::temp_dir().join(format!("engine-results-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("vector.json"), "{}").unwrap();
        std::fs::write(dir.join("sent.ndjson"), "{\"a\":1}\n").unwrap();
        std::fs::write(dir.join("binary"), [0xff, 0xfe, 0x00]).unwrap();
        let files = published(&dir);
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(
            files,
            BTreeMap::from([
                ("sent.ndjson".to_string(), "{\"a\":1}\n".to_string()),
                ("vector.json".to_string(), "{}".to_string()),
            ])
        );
        assert!(published(&dir).is_empty(), "a row never checked publishes nothing");
    }

    #[test]
    fn a_ceiling_is_named_for_each_pipeline_over_its_corpus_and_input() {
        let t = TRANSPORTS[0];
        let over: Vec<&Workload> = WORKLOADS
            .iter()
            .filter(|w| w.records.name == WORKLOADS[1].records.name)
            .collect();
        let cases: Vec<Case> = over.iter().map(|&w| (w, t)).collect();
        let measured = [
            (t.from, WORKLOADS[1].records.name, 9.0),
            (t.from, "another corpus", 1.0),
        ];
        let named: Vec<_> = (by_pipeline(&cases, &measured).iter())
            .map(|c| (c.input, c.pipeline, c.records_per_sec))
            .collect();
        let want: Vec<_> = over.iter().map(|w| (t.from.label(), w.name, 9.0)).collect();
        assert_eq!(named, want);
        assert_ne!(
            WORKLOADS[1].records.name, WORKLOADS[1].name,
            "a corpus is named apart from its pipelines"
        );
    }
}
