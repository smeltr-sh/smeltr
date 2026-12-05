//! Smeltr beside the open-source engines that do its work, each timed on the same cores, the same memory and the
//! same records: `just engine-speed`. Every engine runs in a container of the same shape. It takes the corpus either
//! over HTTP, pushed by the harness's sender, or from a Kafka topic it pulls, and it delivers what its pipeline makes
//! the same way: to the harness's sink, or to a topic of its own. A row is one engine running one pipeline over one
//! transport on a number of cores.
//!
//! ```mermaid
//! flowchart LR
//!   sender -- HTTP --> e1[engine] -- HTTP --> sink
//!   t1[(input topic)] -- Kafka --> e2[engine] -- Kafka --> t2[(output topic)]
//! ```
//!
//! Each engine's pipelines are in this directory and its transports below, each tuned as the engine's own
//! documentation tunes it for throughput, so its maintainers can read what ran and say what they would change. Before
//! any row is timed, each engine's output for the first records of the corpus is checked against what the pipeline
//! must make: a row is only a row when every engine does the same work.

use super::*;

/// What `just engine-speed` compares. Each runs the image named here, pinned so a rerun runs the same.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Engine {
    /// The `dist` binary, in `smeltr/Dockerfile`'s image: the distribution it was built on.
    Smeltr,
    /// The Apache-2.0 distribution, without X-Pack.
    Logstash,
    Vector,
    /// Mapping in a processor of its own, packaged as a NAR, as a NiFi shop builds one.
    Nifi,
    /// Mapping in a Groovy script, as stock NiFi does with no code of its own.
    NifiGroovy,
}

const ENGINES: [Engine; 5] = [
    Engine::Smeltr,
    Engine::Logstash,
    Engine::Vector,
    Engine::Nifi,
    Engine::NifiGroovy,
];

impl Engine {
    fn label(self) -> &'static str {
        match self {
            Engine::Smeltr => "smeltr",
            Engine::Logstash => "logstash",
            Engine::Vector => "vector",
            Engine::Nifi => "nifi",
            Engine::NifiGroovy => "nifi-groovy",
        }
    }

    fn image(self) -> &'static str {
        match self {
            Engine::Smeltr => "smeltr-engine-speed",
            Engine::Logstash => "docker.elastic.co/logstash/logstash-oss:9.5.6",
            Engine::Vector => "timberio/vector:0.62.0-debian",
            Engine::Nifi | Engine::NifiGroovy => "apache/nifi:2.12.0",
        }
    }

    /// The JVM engines' heap: half the container's memory, as their documentation advises, and for Logstash no more than
    /// 8 GB, the most Elastic advises.
    fn heap(self, gb: u64) -> String {
        let half = gb * 1024 / 2;
        match self {
            Engine::Logstash => format!("{}m", half.min(LOGSTASH_HEAP_MB)),
            _ => format!("{half}m"),
        }
    }

    /// `tests/engines/{engine}/{pipeline}.{extension}`, when the pipeline needs one for this engine.
    fn pipeline(self, w: &Workload, extension: &str) -> Option<String> {
        let dir = match self {
            Engine::NifiGroovy => "nifi",
            _ => self.label(),
        };
        let path = repo()
            .join("tests/engines")
            .join(dir)
            .join(format!("{}.{extension}", w.name));
        std::fs::read_to_string(path).ok()
    }

    /// Whether the engine runs `w` over `t`: NiFi's Groovy row only where it maps, since it forwards as NiFi does;
    /// another source or destination only where both engines have it, smeltr and Vector.
    fn runs(self, w: &Workload, t: Transport) -> bool {
        (w.over)(t)
            && (self != Engine::NifiGroovy || self.pipeline(w, "groovy").is_some())
            && (t.shared() || matches!(self, Engine::Smeltr | Engine::Vector))
    }
}

/// Where an engine takes records: HTTP and Kafka for every engine, and each other source smeltr and Vector share.
#[derive(Clone, Copy, PartialEq, Debug)]
enum In {
    /// Pushed by the harness's sender, each request answered by the engine.
    Http,
    /// Pulled from the topic the harness seeded, on the broker the run starts.
    Kafka,
    /// Splunk's HTTP Event Collector, its raw endpoint taking lines.
    Hec,
    /// OpenTelemetry logs over HTTP, a record the body of each.
    Otlp,
    /// Prometheus remote write, a record each sample.
    Prometheus,
    /// Syslog lines over TCP, on connections held open.
    Syslog,
    /// Pulled from gzipped objects of lines in S3, each announced on an SQS queue of the run's own.
    S3Sqs,
}

impl In {
    fn label(self) -> &'static str {
        match self {
            In::Http => "http",
            In::Kafka => "kafka",
            In::Hec => "hec",
            In::Otlp => "otlp",
            In::Prometheus => "prometheus",
            In::Syslog => "syslog",
            In::S3Sqs => "s3-sqs",
        }
    }

    /// How the harness sends a receiver the corpus, for each engine its own path and credentials; `None` for a
    /// stream of lines rather than requests.
    fn push(self, engine: Engine) -> Option<Push> {
        let push = match self {
            In::Http => {
                let (path, authorization) = match engine {
                    Engine::Smeltr => ("/", "Bearer {}"),
                    Engine::Logstash | Engine::Vector => ("/", BASIC),
                    Engine::Nifi | Engine::NifiGroovy => ("/in", "Bearer {}"),
                };
                Push {
                    path,
                    authorization,
                    headers: &[("content-encoding", "gzip")],
                    body: |line, first, count| gzipped(&(receivers::HTTP.body)(line, first, count)),
                }
            }
            In::Hec => receivers::HEC,
            In::Otlp => receivers::OTLP,
            // Vector serves remote write at its root.
            In::Prometheus if engine == Engine::Vector => Push {
                path: "/",
                authorization: BASIC,
                ..receivers::PROMETHEUS
            },
            In::Prometheus => receivers::PROMETHEUS,
            In::Kafka | In::Syslog | In::S3Sqs => return None,
        };
        Some(push)
    }

    /// What a row that forwards delivers of record `i` of `records`, sent this way: the record as it was sent.
    fn sent(self, i: u64, records: Records) -> Value {
        match self {
            In::Syslog => Value::String(syslog_line(i)),
            In::Prometheus => json!({
                "name": "connector_speed_requests_total",
                "labels": {"instance": format!("host-{}", i % 1000), "path": format!("/api/v{}/items", i % 7)},
                "value": i as f64,
                "time": utc_millis(1_790_000_000_000 + i),
            }),
            In::Http | In::Kafka | In::Hec | In::Otlp | In::S3Sqs if records.json => {
                serde_json::from_str(&(records.line)(i)).unwrap()
            }
            In::Http | In::Kafka | In::Hec | In::Otlp | In::S3Sqs => Value::String((records.line)(i)),
        }
    }

    /// An engine's document in the form `sent` writes it. Smeltr and Vector each write a sample as JSON of their own.
    fn normal(self, doc: Value) -> Value {
        if self != In::Prometheus {
            return doc;
        }
        let labels = ["labels", "attributes", "tags"].iter().find_map(|k| doc.get(*k));
        // Vector reads a sample as a gauge, or as a counter where its name says it counts.
        let value = ["/value", "/gauge/value", "/counter/value"]
            .iter()
            .find_map(|p| doc.pointer(p));
        let time = doc.get("time").or_else(|| doc.get("timestamp"));
        json!({
            "name": doc["name"],
            "labels": labels,
            "value": value,
            "time": time.and_then(Value::as_str).map(instant),
        })
    }
}

/// Where an engine delivers records.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Out {
    /// To the harness's sink.
    Http,
    /// To a topic of the run's own, on the broker the run starts.
    Kafka,
    /// Bulk requests, to the harness's sink speaking Elasticsearch's bulk API.
    Elasticsearch,
    /// HEC event requests, to the harness's sink speaking Splunk's HTTP Event Collector.
    SplunkHec,
    /// Remote write, to the harness's sink.
    Prometheus,
    /// OpenTelemetry logs over HTTP, to the harness's sink.
    Otlp,
    /// Logs Ingestion API requests, to the harness's sink, signed in at the harness's stand-in for Entra ID.
    LogAnalytics,
    /// Objects, to an S3 the harness starts.
    S3,
    /// Blobs, to an Azure Blob Storage emulator the harness starts.
    AzureBlob,
}

impl Out {
    fn label(self) -> &'static str {
        match self {
            Out::Http => "http",
            Out::Kafka => "kafka",
            Out::Elasticsearch => "elasticsearch",
            Out::SplunkHec => "splunk-hec",
            Out::Prometheus => "prometheus",
            Out::Otlp => "otlp",
            Out::LogAnalytics => "log-analytics",
            Out::S3 => "s3",
            Out::AzureBlob => "azure-blob",
        }
    }
}

/// How records reach an engine and leave it. Each source and each destination is timed alone, HTTP its other end: the
/// leg every engine runs fastest, so the leg under test sets the row's speed.
#[derive(Clone, Copy, PartialEq, Debug)]
struct Transport {
    from: In,
    to: Out,
}

const TRANSPORTS: &[Transport] = &[
    Transport {
        from: In::Http,
        to: Out::Http,
    },
    Transport {
        from: In::Kafka,
        to: Out::Kafka,
    },
    Transport {
        from: In::Kafka,
        to: Out::Http,
    },
    Transport {
        from: In::Http,
        to: Out::Kafka,
    },
    Transport {
        from: In::Hec,
        to: Out::Http,
    },
    Transport {
        from: In::Otlp,
        to: Out::Http,
    },
    Transport {
        from: In::Prometheus,
        to: Out::Http,
    },
    Transport {
        from: In::Syslog,
        to: Out::Http,
    },
    Transport {
        from: In::S3Sqs,
        to: Out::Http,
    },
    Transport {
        from: In::Http,
        to: Out::Elasticsearch,
    },
    Transport {
        from: In::Http,
        to: Out::SplunkHec,
    },
    Transport {
        from: In::Http,
        to: Out::LogAnalytics,
    },
    Transport {
        from: In::Http,
        to: Out::S3,
    },
    // Not GCS: its emulator refuses the multipart uploads smeltr writes an object of more than one part with.
    Transport {
        from: In::Http,
        to: Out::AzureBlob,
    },
    // Only samples leave as samples, and only OpenTelemetry's records as its records.
    Transport {
        from: In::Prometheus,
        to: Out::Prometheus,
    },
    Transport {
        from: In::Otlp,
        to: Out::Otlp,
    },
];

impl Transport {
    /// `http` and `kafka` for the transports every engine runs, and `prometheus` and `otlp`, both legs one protocol;
    /// otherwise the leg under test, `hec-in` or `s3-out`.
    fn label(self) -> String {
        match (self.from, self.to) {
            (In::Http, Out::Http) => "http".into(),
            (In::Kafka, Out::Kafka) => "kafka".into(),
            (from, Out::Http) => format!("{}-in", from.label()),
            (from, to) if from.label() == to.label() => from.label().into(),
            (_, to) => format!("{}-out", to.label()),
        }
    }

    fn kafka(self) -> bool {
        self.from == In::Kafka || self.to == Out::Kafka
    }

    /// Whether every engine has both legs: Logstash and NiFi are timed over HTTP and Kafka alone.
    fn shared(self) -> bool {
        matches!((self.from, self.to), (In::Http, Out::Http) | (In::Kafka, Out::Kafka))
    }
}

/// Where one engine takes its records and delivers them.
struct Ends {
    take: Take,
    give: Give,
}

impl Ends {
    /// Where it delivers, when to the harness's sink.
    fn give_to(&self) -> Option<Out> {
        match self.give {
            Give::Sink { to, .. } => Some(to),
            Give::Kafka { .. } | Give::Store(_) => None,
        }
    }

    fn from(&self) -> In {
        match self.take {
            Take::Listen { from, .. } => from,
            Take::Kafka { .. } => In::Kafka,
            Take::Queue { .. } => In::S3Sqs,
        }
    }
}

enum Take {
    /// A listener on `port`, taking what `from` sends it.
    Listen { port: u16, from: In },
    Kafka {
        brokers: String,
        topic: String,
        group: String,
    },
    /// The queue at `queue`, announcing objects in the S3 at `url`, both on LocalStack.
    Queue { url: String, queue: String },
}

enum Give {
    /// The harness's sink at `url`, speaking `to`'s protocol.
    Sink {
        url: String,
        to: Out,
    },
    /// An object store the run started.
    Store(stores::Store),
    Kafka {
        brokers: String,
        topic: String,
    },
}

/// How many documents a pipeline makes of record `line`: none when it drops the record, more than one when it
/// unrolls it.
type Documents = fn(line: &str) -> u64;

/// A corpus: the records a workload's input is made of, record `i` as `line` makes it.
#[derive(Clone, Copy)]
struct Records {
    /// Names its topics.
    name: &'static str,
    line: Line,
    /// Each record is a JSON object, which an engine may read as JSON as it takes it, rather than as text.
    json: bool,
}

impl Records {
    /// The mean size in bytes of its records, as a source reads them, over the records each check sends.
    fn record_bytes(self) -> f64 {
        let bytes: usize = (0..CHECK_ROWS).map(|i| (self.line)(i).len()).sum();
        bytes as f64 / CHECK_ROWS as f64
    }
}

/// A service's JSON log, as `tests/reference/json_app.rs` makes it.
const APP_LOG: Records = Records {
    name: "app",
    line,
    json: true,
};

/// Suricata's EVE events, as `tests/reference/suricata.rs` makes them.
const EVE: Records = Records {
    name: "eve",
    line: reference::suricata::line,
    json: true,
};

/// Fluent Bit's Kubernetes container logs, as `tests/reference/k8s.rs` makes them.
const K8S: Records = Records {
    name: "k8s",
    line: reference::k8s::line,
    json: true,
};

/// CloudTrail's deliveries, each many events, as `tests/reference/cloudtrail.rs` makes them.
const CLOUDTRAIL: Records = Records {
    name: "cloudtrail",
    line: reference::cloudtrail::line,
    json: true,
};

/// FortiGate's key-value syslog, as `tests/reference/fortigate.rs` makes it.
const FORTIGATE: Records = Records {
    name: "fortigate",
    line: reference::fortigate::line,
    json: false,
};

/// Cisco ASA's syslog, as `tests/reference/asa.rs` makes it.
const ASA: Records = Records {
    name: "asa",
    line: reference::asa::line,
    json: false,
};

/// PAN-OS's TRAFFIC syslog, as `tests/panos` makes it.
const PANOS: Records = Records {
    name: "panos",
    line: panos::line,
    json: false,
};

/// nginx's access log, as `tests/reference/nginx.rs` makes it.
const NGINX: Records = Records {
    name: "nginx",
    line: reference::nginx::line,
    json: false,
};

/// One pipeline, as each engine runs it.
struct Workload {
    name: &'static str,
    records: Records,
    /// Smeltr's steps for it.
    steps: fn() -> Value,
    /// The lookup files it reads, each by its name under `lookups/`, and smeltr's tables over them.
    lookups: fn() -> Vec<(&'static str, Vec<u8>)>,
    tables: fn() -> Vec<Value>,
    documents: Documents,
    /// An engine's document, with what no two engines write alike, or no two runs, made alike.
    normal: fn(Value) -> Value,
    /// Each record leaves as it came: every engine sends the bytes it read, wrapped in nothing of its own.
    forwards: bool,
    /// Whether it runs over `t`.
    over: fn(t: Transport) -> bool,
}

const WORKLOADS: &[Workload] = &[
    Workload {
        name: "passthrough",
        records: APP_LOG,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || json!([]),
        documents: |_| 1,
        normal: |doc| doc,
        forwards: true,
        // And each source delivering to the sink, each protocol of its own records to itself, and each store of lines.
        over: |t| !matches!(t.to, Out::Elasticsearch | Out::LogAnalytics),
    },
    Workload {
        name: "json",
        records: APP_LOG,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || {
            json!([{"id": "parse", "type": "parser", "input": "_raw", "kind": {"type": "json"}},
                   {"id": "unraw", "type": "eval", "assignments": [{"target": "_raw", "expr": "null"}]}])
        },
        documents: |_| 1,
        normal: |doc| doc,
        forwards: false,
        // Elasticsearch, a document each record, taken from the sender.
        over: |t| t.to == Out::Elasticsearch,
    },
    Workload {
        name: "json_timed",
        records: APP_LOG,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || {
            json!([{"id": "parse", "type": "parser", "input": "_raw", "kind": {"type": "json"}},
                   {"id": "unraw", "type": "eval", "assignments": [{"target": "_raw", "expr": "null"},
                                                                  {"target": "TimeGenerated", "expr": "now()"}]}])
        },
        documents: |_| 1,
        // The time each was taken, which no two runs share: an instant is all that is checked of it.
        normal: |mut doc| {
            let at = doc.get("TimeGenerated").and_then(Value::as_str);
            if at.is_some_and(|at| at.len() >= 20 && at.ends_with('Z')) {
                doc.as_object_mut().unwrap().remove("TimeGenerated");
            }
            doc
        },
        forwards: false,
        // Log Analytics, each document stamped with the time it was taken, as a table's rows must be and as Vector's
        // sink stamps them.
        over: |t| t.to == Out::LogAnalytics,
    },
    Workload {
        name: "json_app",
        records: APP_LOG,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || {
            let bundle: Value = serde_json::from_str(&(reference::json_app::PIPELINE.bundle)()).unwrap();
            bundle["pipelines"][0]["steps"].clone()
        },
        // Its debug records are dropped.
        documents: |line| u64::from(serde_json::from_str::<Value>(line).unwrap()["level"] != "debug"),
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "suricata",
        records: EVE,
        lookups: reference::suricata::files,
        tables: reference::suricata::tables,
        steps: || Value::Array(reference::suricata::steps()),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "k8s",
        records: K8S,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || Value::Array(reference::k8s::steps()),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "asa",
        records: ASA,
        lookups: reference::asa::files,
        tables: reference::asa::tables,
        steps: || Value::Array(reference::asa::steps()),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "cloudtrail",
        records: CLOUDTRAIL,
        lookups: Vec::new,
        tables: Vec::new,
        steps: || Value::Array(reference::cloudtrail::steps()),
        // A document for each of a delivery's events.
        documents: |line| {
            let delivery: Value = serde_json::from_str(line).unwrap();
            delivery["Records"].as_array().map_or(0, |r| r.len() as u64)
        },
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "fortigate",
        records: FORTIGATE,
        lookups: reference::fortigate::files,
        tables: reference::fortigate::tables,
        steps: || Value::Array(reference::fortigate::steps()),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "panos",
        records: PANOS,
        lookups: panos::files,
        tables: panos::tables,
        steps: || Value::Array(panos::steps(panos::Stage::Ecs)),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
    Workload {
        name: "nginx",
        records: NGINX,
        lookups: reference::nginx::files,
        tables: reference::nginx::tables,
        steps: || Value::Array(reference::nginx::steps()),
        documents: |_| 1,
        normal: alike,
        forwards: false,
        over: Transport::shared,
    },
];

/// `doc` with each instant ECS names written as `instant` writes it, and without its null fields or empty objects:
/// smeltr writes neither, and a search engine indexes no field for either.
fn alike(mut doc: Value) -> Value {
    fn without_empties(v: &mut Value) {
        match v {
            Value::Object(fields) => {
                fields.values_mut().for_each(without_empties);
                fields.retain(|_, f| !f.is_null() && f.as_object().is_none_or(|o| !o.is_empty()));
            }
            Value::Array(items) => items.iter_mut().for_each(without_empties),
            _ => {}
        }
    }
    for path in ["/@timestamp", "/event/start", "/event/end"] {
        if let Some(at) = doc.pointer_mut(path) {
            *at = Value::String(instant(at.as_str().unwrap_or_default()));
        }
    }
    without_empties(&mut doc);
    doc
}

/// `2026-10-01T00:00:01.727000Z` and `2026-10-01T00:00:01.727+00:00` alike as `2026-10-01T00:00:01.727Z`: the engines
/// write a UTC instant each in its own way. To the microsecond, which is what smeltr's datetime holds; the others keep
/// nanoseconds. Any other instant is returned as it is, so it differs from what is wanted.
fn instant(at: &str) -> String {
    let Some(zone) = ["Z", "+00:00", "-00:00"].into_iter().find(|z| at.ends_with(z)) else {
        return at.to_string();
    };
    let at = &at[..at.len() - zone.len()];
    let (seconds, rest) = at.split_at(at.len().min(19));
    let fraction = match rest.strip_prefix('.') {
        Some(f) if f.chars().all(|c| c.is_ascii_digit()) => f[..f.len().min(6)].trim_end_matches('0'),
        None if rest.is_empty() => "",
        _ => return at.to_string(),
    };
    match fraction {
        "" => format!("{seconds}Z"),
        f => format!("{seconds}.{f}Z"),
    }
}

/// `millis` after the Unix epoch as a UTC instant, `2026-09-21T14:13:20.001Z`, as `instant` writes one.
pub fn utc_millis(millis: u64) -> String {
    let (secs, ms) = (millis / 1000, millis % 1000);
    let (days, day) = ((secs / 86_400) as i64, secs % 86_400);
    // Howard Hinnant's days-to-civil.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let at = format!(
        "{y}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{ms:03}Z",
        day / 3600,
        day / 60 % 60,
        day % 60
    );
    instant(&at)
}

/// `value` with every object's keys in order, as text: two documents are the same when these are.
fn canonical(value: &Value) -> String {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Object(o) => {
                let mut pairs: Vec<(&String, &Value)> = o.iter().collect();
                pairs.sort_by_key(|p| p.0);
                Value::Object(pairs.into_iter().map(|(k, v)| (k.clone(), sorted(v))).collect())
            }
            Value::Array(a) => Value::Array(a.iter().map(sorted).collect()),
            v => v.clone(),
        }
    }
    sorted(value).to_string()
}

/// The physical cores each row gives an engine, from the hardware threads `ENGINE_THREADS` names: whole cores, so
/// each count is a multiple of a core's threads.
fn core_counts() -> Vec<usize> {
    let per_core = threads_per_core();
    std::env::var("ENGINE_THREADS").map_or(vec![1, 2], |t| {
        t.split(',')
            .map(|n| {
                let n: usize = n.trim().parse().expect("ENGINE_THREADS is a list of numbers");
                assert!(
                    n > 0 && n.is_multiple_of(per_core),
                    "ENGINE_THREADS: {n} is not whole cores of {per_core} threads"
                );
                n / per_core
            })
            .collect()
    })
}

/// How many hardware threads each physical core of the engine host has.
fn threads_per_core() -> usize {
    engine_cores()[0].len()
}

/// The online CPUs of each physical core, its hyperthreads together. A row gives an engine whole cores, so every
/// engine has the same hyperthreads, and none shares a core with the harness.
/// Every online hardware thread. The harness's setup runs on all of them, since no engine is running during setup.
fn every_cpu() -> Vec<usize> {
    cpu_list(&std::fs::read_to_string("/sys/devices/system/cpu/online").expect("online CPUs"))
}

fn cores_by_cpu() -> Vec<Vec<usize>> {
    let cpu = |path: &str| std::fs::read_to_string(format!("/sys/devices/system/cpu/{path}")).ok();
    cores_of(&cpu("online").expect("online CPUs"), |n| {
        cpu(&format!("cpu{n}/topology/thread_siblings_list"))
    })
}

/// The cores engines run on: those of `ENGINE_DOCKER_HOST`, read by a container run there, or those of this host when
/// it is unset.
fn engine_cores() -> Vec<Vec<usize>> {
    static CORES: std::sync::OnceLock<Vec<Vec<usize>>> = std::sync::OnceLock::new();
    CORES
        .get_or_init(|| {
            let Some(host) = engine_host() else {
                return cores_by_cpu();
            };
            // Each line is either `online <list>` or `<cpu> <siblings>`: a CPU's number, then the CPUs that share its
            // core.
            let out = docker(Some(&host))
                .args(["run", "--rm", "--entrypoint", "sh", KAFKA_IMAGE, "-c"])
                .arg(
                    "cd /sys/devices/system/cpu && echo online $(cat online) && \
                     for c in cpu[0-9]*; do echo ${c#cpu} $(cat $c/topology/thread_siblings_list); done",
                )
                .output()
                .expect("docker runs");
            assert!(
                out.status.success(),
                "the engine host's CPUs: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let text = String::from_utf8(out.stdout).expect("CPU lists are text");
            let field = |key: &str| {
                text.lines()
                    .find_map(|l| l.split_once(' ').filter(|(k, _)| *k == key).map(|(_, v)| v.to_string()))
            };
            cores_of(&field("online").expect("the engine host's online CPUs"), |n| {
                field(&n.to_string())
            })
        })
        .clone()
}

/// Physical cores, each as the list of its hyperthreads' CPU numbers, from the `online` CPU list and each CPU's
/// `thread_siblings_list`.
fn cores_of(online: &str, siblings_of: impl Fn(usize) -> Option<String>) -> Vec<Vec<usize>> {
    let online = cpu_list(online);
    let mut cores: Vec<Vec<usize>> = Vec::new();
    for &cpu in &online {
        if cores.iter().any(|c| c.contains(&cpu)) {
            continue;
        }
        let siblings = siblings_of(cpu).map_or_else(|| vec![cpu], |s| cpu_list(&s));
        cores.push(siblings.into_iter().filter(|c| online.contains(c)).collect());
    }
    cores
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).map_or(default, |v| v.parse().unwrap_or_else(|_| panic!("{name} is not {v}")))
}

/// How many records the corpus a run shares holds, `FINITE` times over: the Kafka topic [`Broker::ceiling`] reads as
/// fast as the brokers allow, and the S3 bucket.
fn rows() -> u64 {
    env_or("ENGINE_ROWS", 2_000_000)
}

/// Seconds a run is timed for: a run times as many records as the engine's last run of the same case, scaled to its
/// cores, delivered in that time.
const TIMED_SECS: f64 = 30.0;

/// Records the first run of a case and an engine times, with no run before it to foretell its speed: few enough that
/// the slowest engine, Logstash's cloudtrail on two threads at 4,200 records a second, is timed for more than
/// `SHORT_SECS` seconds. An engine faster than 5,000 records a second is timed for fewer, and runs again on its own
/// speed.
const FIRST_ROWS: u64 = 100_000;

/// The records a run on `cores` times: `TIMED_SECS` of what the engine's last run of the case made, scaled to these
/// cores. A run from S3 times at most `rows()`, all the bucket holds.
fn rows_for(timed: &[(Case, Engine, usize, Result<Timed, String>)], case: Case, engine: Engine, cores: usize) -> u64 {
    let last = timed.iter().rev().find_map(|t| match &t.3 {
        Ok(r) if same(t.0, case) && t.1 == engine => Some(r.rows_per_sec * cores as f64 / t.2 as f64),
        _ => None,
    });
    sized(case, last.map_or(FIRST_ROWS, |speed| (speed * TIMED_SECS) as u64))
}

/// The records a run times: `rows`, but never fewer than the check sends, and from S3 never more than the bucket holds.
fn sized(case: Case, rows: u64) -> u64 {
    let rows = rows.max(CHECK_ROWS);
    if case.1.from == In::S3Sqs {
        rows.min(self::rows())
    } else {
        rows
    }
}

/// The last run's `result`, which fails naming `run` if it timed no records, since no speed can be read from it, or if
/// it swung ([`swung`]), since its speed was not one speed.
fn counted(run: &str, result: Result<Timed, String>) -> Result<Timed, String> {
    result.and_then(|r| match (r.documents, &r.swung) {
        (0, _) => Err(format!(
            "{run} timed no records: the engine delivered them all while it warmed, so no speed can be read from it"
        )),
        (_, Some(s)) => Err(format!(
            "{run} is invalid: its timed slice {} ran at {:.0} records/s, {:.0}% of the median slice's {:.0} records/s",
            s.slice,
            s.speed,
            s.speed / s.median * 100.0,
            s.median
        )),
        _ => Ok(r),
    })
}

/// How many times its records a short run runs again on when its speed gives no more records than it had. Its engine
/// then delivered so many of them while it warmed that the speed it timed is not the engine's.
const AGAIN_GROWS: u64 = 10;

/// The fewest seconds a run may be timed for. A shorter one was sized from a speed that did not foretell its own: a
/// case's first run, or a run that sped up by more than its cores scale.
const SHORT_SECS: f64 = 20.0;

/// How many records a run times again when its `timed` was under `SHORT_SECS`: `TIMED_SECS` of its own speed, when
/// that is more than the `rows` it had, and otherwise `AGAIN_GROWS` times `rows`. A run whose input ran short before
/// its engine's speed was steady runs again instead of on 30 seconds of its speed, however long it was timed: on as
/// many records as its speed gives a warm-up of `MOST_WARM_SECS`, and no fewer than `AGAIN_UNSTEADY` times `rows`.
fn again(timed: &Timed, case: Case, rows: u64) -> Option<u64> {
    // A run that swung is invalid as it ran: another would hide it.
    if timed.swung.is_some() {
        return None;
    }
    let speed = (timed.rows_per_sec * TIMED_SECS) as u64;
    let more = if !timed.warmed {
        // A finite input holds `FINITE - 1` times the rows a run times, for the warm-up.
        let warm = timed.rows_per_sec * MOST_WARM_SECS as f64 / (FINITE - 1) as f64;
        (warm as u64).max(rows.saturating_mul(AGAIN_UNSTEADY))
    } else if timed.seconds < SHORT_SECS {
        if speed > rows {
            speed
        } else {
            rows.saturating_mul(AGAIN_GROWS)
        }
    } else {
        return None;
    };
    Some(sized(case, more)).filter(|&more| more > rows)
}

/// The multiple of its records that a run whose input ran short before its engine's speed was steady runs again on.
const AGAIN_UNSTEADY: u64 = 2;

/// The multiple of its `rows` of records that a run over `transport` adds to the brokers' logs, counting its output as
/// `grows` times its records' bytes, when the corpus's input topic holds `holds` records. A run from Kafka reads the
/// last `FINITE` times its `rows` records of that topic, adding the records it lacks, and delivers output for every
/// record it reads. A run from elsewhere delivers output for its warm-up, as many records as its rows' speed gives in
/// `MOST_WARM_SECS`, and for its rows.
fn adds(transport: Transport, rows: u64, holds: u64, grows: f64) -> f64 {
    let (seeded, taken) = match transport.from {
        In::Kafka => (
            (FINITE * rows).saturating_sub(holds) as f64 / rows as f64,
            FINITE as f64,
        ),
        _ => (0.0, 1.0 + MOST_WARM_SECS as f64 / TIMED_SECS),
    };
    seeded + if transport.to == Out::Kafka { taken * grows } else { 0.0 }
}

/// Each engine warms for at least this many seconds, and for a tenth of its rows if that takes longer: the JVM engines
/// compile their hot paths as they run.
const WARM_SECS: u64 = 20;

/// After `WARM_SECS`, an engine warms on until its last `STEADY_WINDOWS` windows of `STEADY_SECS` each deliver within
/// `STEADY_WITHIN` of the first of them and the last within `STEADY_CLIMB` of it, or for `MOST_WARM_SECS` in all: a JVM engine on few cores compiles while it
/// competes for them, and is still speeding up long after `WARM_SECS`. Two windows alone agree on a plateau the
/// engine later leaves: Logstash on 2 threads delivered 7.9k and 8.0k records/s, then 15k. Three windows alone pass
/// a slow climb: NiFi on 2 threads delivered 46.9k, 48.4k and 49.1k, then timed 55.2k.
const STEADY_SECS: f64 = 5.0;
const STEADY_WINDOWS: usize = 3;
const STEADY_WITHIN: f64 = 0.05;
const STEADY_CLIMB: f64 = 0.02;
const MOST_WARM_SECS: u64 = 120;

/// Whether the last `STEADY_WINDOWS` of `speeds`, each the speed of one `STEADY_SECS` window, are all within
/// `STEADY_WITHIN` of the first of them, and the last is within `STEADY_CLIMB` of it.
fn steady(speeds: &[f64]) -> bool {
    let Some(last) = speeds.len().checked_sub(STEADY_WINDOWS).map(|from| &speeds[from..]) else {
        return false;
    };
    let within = |s: &f64, share: f64| (s - last[0]).abs() <= share * last[0];
    last[0] > 0.0
        && last.iter().all(|s| within(s, STEADY_WITHIN))
        && last.last().is_some_and(|s| within(s, STEADY_CLIMB))
}

/// A run is timed in slices of this many seconds, and is invalid when one is more than `SLICE_WITHIN` above or below
/// the median slice: a stall or a swing would otherwise only lower the run's average. A slice spans two `STORE_SECS`,
/// so each writer of an object destination writes into it twice, or once or three times where a write falls on
/// its edge.
const SLICE_SECS: f64 = 2.0 * STORE_SECS as f64;
const SLICE_WITHIN: f64 = 0.2;

/// A timed slice past `SLICE_WITHIN` of the median slice.
#[derive(Clone, Debug, PartialEq)]
struct Swung {
    /// Which slice of the timed run, from 1.
    slice: usize,
    /// Its speed and the median slice's, in input records a second.
    speed: f64,
    median: f64,
}

/// The slice of `slices`, each a timed slice's speed, furthest from their median, if it is past `SLICE_WITHIN` of it.
fn swung(slices: &[f64]) -> Option<Swung> {
    let mut sorted = slices.to_vec();
    sorted.sort_by(f64::total_cmp);
    let median = *sorted.get(sorted.len() / 2)?;
    let off = |s: f64| (s - median).abs() / median;
    let (i, &speed) = slices
        .iter()
        .enumerate()
        .max_by(|a, b| off(*a.1).total_cmp(&off(*b.1)))?;
    (median > 0.0 && off(speed) > SLICE_WITHIN).then_some(Swung {
        slice: i + 1,
        speed,
        median,
    })
}

/// The zstd level of every Kafka producer: the seeded input, the ceiling and each engine's Kafka destination. 3 is the
/// Kafka Java client's default, and Logstash's Kafka output has no setting that changes it.
const ZSTD_LEVEL: u8 = 3;

/// `body` gzipped at the gzip library's default level, as the harness sends every engine's HTTP listener its records:
/// each engine compresses what it posts with gzip at its own default level.
fn gzipped(body: &[u8]) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, body).expect("a Vec takes every byte");
    gz.finish().expect("a Vec takes every byte")
}

/// Seconds an engine keeps adding to an object before it writes it: smeltr's file interval, Vector's batch timeout.
const STORE_SECS: u64 = 5;

/// The longest a run may take, its warm-up, timing and delivering what it took. The slowest takes a few minutes; one
/// that takes this long is failing.
const RUN_LIMIT: Duration = Duration::from_secs(20 * 60);

/// Records the check sends each engine.
const CHECK_ROWS: u64 = 20_000;

/// The broker every Kafka row runs against.
const KAFKA_IMAGE: &str = "apache/kafka:4.4.0";

/// The password the sender presents to engines that take a user and password, as `BASIC` carries it.
const PASSWORD: &str = RECEIVER_TOKEN;

/// `bench:connector-speed`, as basic authentication sends it.
const BASIC: &str = "Basic YmVuY2g6Y29ubmVjdG9yLXNwZWVk";

/// A container the harness started. Removed, with its volumes, when dropped: NiFi's image keeps its repositories in
/// volumes of their own.
struct Container {
    id: String,
    /// The Docker it runs on: another host's (`engine_host`), or this one's.
    host: Option<String>,
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = docker(self.host.as_deref())
            .args(["rm", "-f", "-v", &self.id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

impl Container {
    /// Runs `docker`, returning the container it started.
    fn run(mut docker: Command, run: &str, host: Option<&str>) -> Container {
        let out = docker.output().expect("docker runs");
        assert!(
            out.status.success(),
            "{run}: the container did not start: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Container {
            id: String::from_utf8(out.stdout).unwrap().trim().to_string(),
            host: host.map(str::to_string),
        }
    }

    /// Panics with the end of the container's log once it has stopped.
    fn check(&self, what: &str) {
        let out = docker(self.host.as_deref())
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
        let out = docker(self.host.as_deref())
            .args(["logs", "--tail", "20", &self.id])
            .output()
            .expect("docker runs");
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr)
    }

    /// The number `script` prints, run by the container's shell.
    fn number(&self, script: &str) -> u64 {
        let out = docker(self.host.as_deref())
            .args(["exec", &self.id, "sh", "-c", script])
            .output()
            .expect("docker runs");
        let text = String::from_utf8_lossy(&out.stdout);
        text.trim()
            .parse()
            .unwrap_or_else(|_| panic!("{script} printed {text:?}, not a number"))
    }

    /// CPU seconds and the most memory the container has used, as its cgroup counts them.
    fn usage(&self) -> (f64, u64) {
        if let Some(host) = &self.host {
            // Another host's cgroups, read from inside the container, whose own they are.
            let out = docker(Some(host))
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
        (containers_cpu(std::slice::from_ref(&self.id)), peak)
    }
}

/// The Docker engines run on, from `ENGINE_DOCKER_HOST` (such as `tcp://10.0.0.5:2375`): another host, so an engine
/// has a host of its own and its rows cross a real network. That host must see the harness's checkout at the same
/// path, since an engine's files are bind-mounted. Its cores are the ones [`engine_cores`] reads there.
/// Unset, it is this host.
fn engine_host() -> Option<String> {
    std::env::var("ENGINE_DOCKER_HOST").ok()
}

/// Where the harness reaches an engine: its host's address, or loopback.
fn engine_address() -> String {
    engine_host().map_or("127.0.0.1".into(), |h| {
        let h = h.rsplit("://").next().unwrap();
        h.rsplit_once(':').map_or(h, |(a, _)| a).to_string()
    })
}

/// `docker`, speaking to `host`'s Docker, or this host's.
fn docker(host: Option<&str>) -> Command {
    let mut docker = Command::new("docker");
    if let Some(host) = host {
        docker.args(["-H", host]);
    }
    docker
}

/// The label on every container the harness starts. Its value is the harness's host and process id, so a later run on
/// that host can find the containers of a harness that is no longer alive.
const HARNESS_LABEL: &str = "smeltr.engine-speed.harness";

/// The start of every `HARNESS_LABEL` value a harness on this host writes: the host's name and a `/`.
fn this_host() -> String {
    let name = std::fs::read_to_string("/proc/sys/kernel/hostname").expect("the host has a name");
    format!("{}/", name.trim())
}

/// A container on `host`'s Docker, on `cpus` with `gb` of memory and the host's network.
fn container(host: Option<&str>, run: &str, cpus: &[usize], gb: u64) -> Command {
    let mut docker = docker(host);
    let list: Vec<String> = cpus.iter().map(|c| c.to_string()).collect();
    docker.args([
        "run",
        "-d",
        "--name",
        run,
        "--label",
        &format!("{HARNESS_LABEL}={}{}", this_host(), std::process::id()),
        "--network",
        "host",
        "--cpuset-cpus",
        &list.join(","),
        "--memory",
        &format!("{gb}g"),
        "--memory-swap",
        &format!("{gb}g"),
    ]);
    docker
}

/// Removes, with their volumes, the containers on this host's Docker and the engine host's whose harness ran on this
/// host and is no longer alive. A harness stopped by a signal never drops its containers, and a broker left running
/// takes memory and cores from the next run's measurements.
fn remove_dead_harnesses() {
    let here = this_host();
    let mut hosts = vec![None, engine_host()];
    hosts.dedup();
    for host in hosts {
        let out = docker(host.as_deref())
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
            .filter(|(_, pid)| !std::path::Path::new("/proc").join(pid).exists())
            .map(|(id, _)| id)
            .collect();
        if !dead.is_empty() {
            let _ = docker(host.as_deref())
                .args(["rm", "-f", "-v"])
                .args(&dead)
                .stdout(Stdio::null())
                .status();
        }
    }
}

/// The Kafka cluster every Kafka row shares, on the harness's cores: `ENGINE_BROKERS` brokers (1 unless set), the
/// first also its controller. Their logs are in memory, so a row measures the engine, not the disk, and their CPU is
/// reported beside each row's.
struct Broker {
    containers: Vec<Container>,
    brokers: String,
    runtime: tokio::runtime::Runtime,
}

/// Partitions in every topic: `ENGINE_PARTITIONS`, or at least as many as the hyperthreads the most cores a row gives
/// an engine have, so each consumer thread can have its own, and never fewer than 16.
fn partitions() -> i32 {
    let (cores, most) = (engine_cores(), *core_counts().iter().max().unwrap());
    env_or(
        "ENGINE_PARTITIONS",
        cores[..most.min(cores.len())].concat().len().max(16) as i32,
    )
}

impl Broker {
    /// Starts the cluster, its brokers sharing `ENGINE_BROKER_MEMORY_GB` of memory, and returns once every broker
    /// has joined it, so a topic's partitions spread over them all.
    fn start(run: &str, cpus: &[usize]) -> Broker {
        let count = env_or("ENGINE_BROKERS", 1usize).max(1);
        let (ports, controller): (Vec<u16>, u16) = ((0..count).map(|_| free_port()).collect(), free_port());
        let gb = (env_or("ENGINE_BROKER_MEMORY_GB", 8u64) / count as u64).max(3);
        let at = harness_address();
        let containers = ports
            .iter()
            .enumerate()
            .map(|(i, port)| {
                let (node, name) = (i + 1, format!("{run}-{}", i + 1));
                let mut docker = container(None, &name, cpus, gb);
                docker.args([
                    "--tmpfs",
                    &format!("/var/lib/kafka/data:size={}g,uid=1000", gb.saturating_sub(2).max(1)),
                ]);
                docker.args(["-e", &format!("KAFKA_NODE_ID={node}")]);
                // The first broker is the controller too, which the others reach over the host's loopback.
                if node == 1 {
                    docker.args(["-e", "KAFKA_PROCESS_ROLES=broker,controller"]).args([
                        "-e",
                        &format!("KAFKA_LISTENERS=PLAINTEXT://{at}:{port},CONTROLLER://127.0.0.1:{controller}"),
                    ]);
                } else {
                    docker
                        .args(["-e", "KAFKA_PROCESS_ROLES=broker"])
                        .args(["-e", &format!("KAFKA_LISTENERS=PLAINTEXT://{at}:{port}")]);
                }
                docker
                    .args(["-e", &format!("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{at}:{port}")])
                    .args([
                        "-e",
                        &format!("KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:{controller}"),
                    ])
                    .args(["-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER"])
                    .args([
                        "-e",
                        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                    ])
                    // The brokers keep Kafka's default initial rebalance delay, 3 s: consumers that join within it
                    // of the first are assigned their partitions together, not one rebalance after another while
                    // they read.
                    .args(["-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1"])
                    .args([
                        "-e",
                        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                        "-e",
                        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                    ])
                    .args([
                        "-e",
                        "KAFKA_LOG_DIRS=/var/lib/kafka/data",
                        "-e",
                        "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
                    ])
                    .args(["-e", &format!("KAFKA_NUM_PARTITIONS={}", partitions())])
                    // A deleted output topic frees its tmpfs at once rather than a minute later, by when the next
                    // run's output would fill it.
                    .args(["-e", "KAFKA_LOG_SEGMENT_DELETE_DELAY_MS=0"])
                    // Kafka's own 100 KiB receive buffer caps each connection, at about half a LAN producer's rate
                    // and a tenth of it 80 ms away; -1 lets the OS size both buffers to the path.
                    .args([
                        "-e",
                        "KAFKA_SOCKET_RECEIVE_BUFFER_BYTES=-1",
                        "-e",
                        "KAFKA_SOCKET_SEND_BUFFER_BYTES=-1",
                    ])
                    .arg(KAFKA_IMAGE);
                Container::run(docker, &name, None)
            })
            .collect();
        let broker = Broker {
            containers,
            brokers: ports.iter().map(|p| format!("{at}:{p}")).collect::<Vec<_>>().join(","),
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
        };
        let deadline = Instant::now() + PATIENCE;
        let joined = || {
            broker
                .admin()
                .inner()
                .fetch_metadata(None, Duration::from_secs(1))
                .is_ok_and(|m| m.brokers().len() == count)
        };
        while !joined() {
            broker.check(run);
            assert!(Instant::now() < deadline, "{run}: not every broker joined");
            std::thread::sleep(Duration::from_millis(200));
        }
        broker
    }

    /// Panics with a broker's log once it has stopped.
    fn check(&self, what: &str) {
        for container in &self.containers {
            container.check(what);
        }
    }

    /// CPU seconds the brokers have used.
    fn cpu(&self) -> f64 {
        self.containers.iter().map(|c| c.usage().0).sum()
    }

    fn admin(&self) -> rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext> {
        rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("a Kafka admin client")
    }

    fn create(&self, topic: &str) {
        use rdkafka::admin::{AdminOptions, NewTopic, TopicReplication};
        let admin = self.admin();
        let made = self.runtime.block_on(admin.create_topics(
            &[NewTopic::new(topic, partitions(), TopicReplication::Fixed(1))],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(30))),
        ));
        for result in made.expect("the broker answers") {
            result.unwrap_or_else(|(t, e)| panic!("topic {t}: {e}"));
        }
    }

    /// Panics, naming `run`, unless its topics fit the brokers' in-memory logs: `adds` times its `rows` of `records`,
    /// each taking as much of the logs as a record of the corpus's shared topic does. A broker whose log is full stops,
    /// and every run after it fails.
    fn fits(&self, run: &str, records: Records, rows: u64, adds: f64) {
        let log = "/var/lib/kafka/data";
        let shared = Corpus::Input(self::rows()).topic(records);
        let holds = self.holds(&shared);
        let held: u64 = (self.containers.iter())
            .map(|c| {
                c.number(&format!(
                    "du -sk {log}/{shared}-* | awk '{{k += $1}} END {{print k + 0}}'"
                ))
            })
            .sum();
        let per_record = (held * 1024) as f64 / holds as f64;
        let need = (rows as f64 * per_record * adds) as u64;
        // Partitions spread evenly, so the busiest broker holds the partition count divided by the brokers, rounded up.
        let (parts, count) = (partitions() as u64, self.containers.len() as u64);
        let busiest = need / parts * parts.div_ceil(count);
        let free = (self.containers.iter())
            .map(|c| c.number(&format!("df -k {log} | awk 'NR == 2 {{print $4}}'")) * 1024)
            .min()
            .expect("a broker");
        assert!(
            busiest <= free,
            "{run}: the topics of its {rows} records need {need} bytes of the brokers' logs, {busiest} on the \
             busiest broker, which has {free} free; give the brokers more memory with ENGINE_BROKER_MEMORY_GB"
        );
    }

    fn delete(&self, topic: &str) {
        let admin = self.admin();
        let _ = self
            .runtime
            .block_on(admin.delete_topics(&[topic], &rdkafka::admin::AdminOptions::new()));
    }

    /// Writes the records of `records` numbered in `rows` to `topic`, on one thread for each hardware thread, since
    /// making the records is most of the work. Record `i` goes to partition `i` modulo the partition count, and each
    /// thread writes whole partitions, so a partition holds its records in the order of their numbers.
    fn seed(&self, topic: &str, rows: std::ops::Range<u64>, records: Records) {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let partitions = partitions();
        let cpus = every_cpu();
        let writers = cpus.len().min(partitions as usize);
        std::thread::scope(|scope| {
            for writer in 0..writers {
                let (cpus, rows) = (&cpus, rows.clone());
                scope.spawn(move || {
                    set_affinity(0, cpus);
                    let producer: BaseProducer = rdkafka::ClientConfig::new()
                        .set("bootstrap.servers", &self.brokers)
                        .set("linger.ms", "20")
                        .set("queue.buffering.max.messages", "1000000")
                        .set("compression.type", "zstd")
                        .set("compression.level", ZSTD_LEVEL.to_string())
                        .create()
                        .expect("a Kafka producer");
                    // Spread evenly, so no partition is left to drain alone at the end.
                    let partition_of = |i: u64| (i % partitions as u64) as i32;
                    for i in rows.filter(|&i| partition_of(i) as usize % writers == writer) {
                        let line = (records.line)(i);
                        let mut record = BaseRecord::<(), String>::to(topic)
                            .payload(&line)
                            .partition(partition_of(i));
                        loop {
                            match producer.send(record) {
                                Ok(()) => break,
                                Err((_, r)) => {
                                    producer.poll(Duration::from_millis(50));
                                    record = r;
                                }
                            }
                        }
                        producer.poll(Duration::ZERO);
                    }
                    producer
                        .flush(Duration::from_secs(120))
                        .expect("the corpus reaches the broker");
                });
            }
        });
    }

    /// Has `group` start at the last `rows` records of `topic`, which holds `records` from record 0, and returns the
    /// number of the first of them. The records the topic lacks are added first. Each partition's offset is committed
    /// for `group`, so an engine in `group` reads from there to the topic's end.
    fn tail(&self, topic: &str, group: &str, rows: u64, records: Records) -> u64 {
        use rdkafka::consumer::{CommitMode, Consumer};
        use rdkafka::types::RDKafkaErrorCode::{CoordinatorLoadInProgress, CoordinatorNotAvailable, NotCoordinator};
        let holds = self.holds(topic);
        if holds < rows {
            self.seed(topic, holds..rows, records);
        }
        let first = holds.max(rows) - rows;
        let consumer: rdkafka::consumer::BaseConsumer = rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()
            .expect("a Kafka consumer");
        let parts = partitions() as u64;
        let mut starts = rdkafka::TopicPartitionList::new();
        for p in 0..parts {
            // How many of the records before `first` partition `p` holds: `first` divided by `parts`, rounded down,
            // plus one when `p` is below the remainder.
            let offset = first / parts + u64::from(p < first % parts);
            let offset = i64::try_from(offset).expect("a topic holds fewer than 2^63 records");
            starts
                .add_partition_offset(topic, p as i32, rdkafka::Offset::Offset(offset))
                .expect("a partition of the topic");
        }
        // A group's coordinator may still be moving or loading just after the brokers start, and Kafka marks the
        // errors this gives as retriable: the commit is tried again until the deadline.
        let committed = || match consumer.commit(&starts, CommitMode::Sync) {
            Ok(()) => Some(Ok(())),
            Err(e)
                if matches!(
                    e.rdkafka_error_code(),
                    Some(NotCoordinator | CoordinatorLoadInProgress | CoordinatorNotAvailable)
                ) =>
            {
                None
            }
            Err(e) => Some(Err(e)),
        };
        crate::harness::wait_for(&format!("{group}'s offsets in {topic} committed"), PATIENCE, committed)
            .unwrap_or_else(|why| panic!("{why}"))
            .unwrap_or_else(|e| panic!("{group}: its offsets in {topic} could not be committed: {e}"));
        first
    }

    fn consumer(&self) -> rdkafka::consumer::BaseConsumer {
        rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", "engine-speed-harness")
            .set("enable.auto.commit", "false")
            .create()
            .expect("a Kafka consumer")
    }

    /// The records in `topic`: the sum of every partition's end offset. Panics when an end cannot be read, since a
    /// count short of what the topic holds would give new records numbers already used.
    fn holds(&self, topic: &str) -> u64 {
        use rdkafka::consumer::Consumer;
        let consumer = self.consumer();
        (0..partitions())
            .map(|p| {
                let (_, high) = consumer
                    .fetch_watermarks(topic, p, Duration::from_secs(10))
                    .unwrap_or_else(|e| panic!("{topic}: partition {p}'s end could not be read: {e}"));
                u64::try_from(high).expect("an end offset is never negative")
            })
            .sum()
    }

    /// Records in `topic`, every partition's end added up.
    fn count(&self, consumer: &rdkafka::consumer::BaseConsumer, topic: &str) -> u64 {
        use rdkafka::consumer::Consumer;
        (0..partitions())
            .map(|p| {
                consumer
                    .fetch_watermarks(topic, p, Duration::from_secs(10))
                    .map_or(0, |(_, high)| high as u64)
            })
            .sum()
    }

    /// The most records a second the broker on the `rest` cores passes from `from` to another topic: what a stand-in
    /// for an engine on the `apart` cores moves, over how busy that left `rest`. The stand-in does nothing else: a
    /// consumer and a producer for each of its hyperthreads, every write acknowledged as the engines' are, `from` read
    /// again from its start whenever it runs out.
    fn ceiling(&self, from: &str, apart: &[usize], rest: &[usize]) -> f64 {
        use rdkafka::consumer::Consumer;
        use rdkafka::error::KafkaError;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        use rdkafka::{Message, Offset, TopicPartitionList};
        let to = format!("{from}-ceiling");
        self.create(&to);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Its threads keep the cores of the thread that starts them.
        set_affinity(0, apart);
        let n = apart.len();
        let threads: Vec<_> = (0..n as i32)
            .map(|k| {
                let (brokers, from, to, stop) = (self.brokers.clone(), from.to_string(), to.clone(), stop.clone());
                std::thread::spawn(move || {
                    let consumer: rdkafka::consumer::BaseConsumer = rdkafka::ClientConfig::new()
                        .set("bootstrap.servers", &brokers)
                        .set("group.id", "engine-speed-ceiling")
                        .set("enable.partition.eof", "true")
                        .create()
                        .expect("a Kafka consumer");
                    let mut mine = TopicPartitionList::new();
                    for p in (k..partitions()).step_by(n) {
                        mine.add_partition_offset(&from, p, Offset::Beginning).unwrap();
                    }
                    consumer.assign(&mine).expect("the assignment");
                    let producer: BaseProducer = rdkafka::ClientConfig::new()
                        .set("bootstrap.servers", &brokers)
                        .set("acks", "all")
                        .set("compression.type", "zstd")
                        .set("compression.level", ZSTD_LEVEL.to_string())
                        .create()
                        .expect("a Kafka producer");
                    while !stop.load(Ordering::Relaxed) {
                        match consumer.poll(Duration::from_millis(100)) {
                            Some(Ok(m)) => {
                                let mut record =
                                    BaseRecord::<(), [u8]>::to(&to).payload(m.payload().unwrap_or_default());
                                while let Err((_, r)) = producer.send(record) {
                                    producer.poll(Duration::from_millis(10));
                                    record = r;
                                }
                                producer.poll(Duration::ZERO);
                            }
                            Some(Err(KafkaError::PartitionEOF(p))) => {
                                let _ = consumer.seek(&from, p, Offset::Beginning, Duration::from_secs(10));
                            }
                            _ => {}
                        }
                    }
                    let _ = producer.flush(Duration::from_secs(10));
                })
            })
            .collect();
        set_affinity(0, rest);
        let consumer = self.consumer();
        // Bounded by records too: what it writes stays on the broker's tmpfs until the topic goes.
        let (rate, busy) = window(|| self.count(&consumer, &to), 4_000_000, rest);
        stop.store(true, Ordering::Relaxed);
        for t in threads {
            let _ = t.join();
        }
        self.delete(&to);
        // The stand-in pays librdkafka's cost for each record, as an engine does, so it may be slower than the broker.
        rate / busy.max(0.01)
    }

    /// Every record in `topic`, which holds `count` of them, as documents.
    fn read(&self, topic: &str, count: u64) -> Vec<Value> {
        use rdkafka::Message;
        use rdkafka::consumer::Consumer;
        let consumer = self.consumer();
        let mut assignment = rdkafka::TopicPartitionList::new();
        for p in 0..partitions() {
            assignment
                .add_partition_offset(topic, p, rdkafka::Offset::Beginning)
                .unwrap();
        }
        consumer.assign(&assignment).expect("the assignment");
        let mut docs = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while (docs.len() as u64) < count {
            assert!(Instant::now() < deadline, "{topic}: read {} of {count}", docs.len());
            if let Some(Ok(m)) = consumer.poll(Duration::from_millis(500)) {
                docs.push(
                    m.payload()
                        .and_then(|p| serde_json::from_slice(p).ok())
                        .unwrap_or(Value::Null),
                );
            }
        }
        docs
    }
}

/// An engine running in its container, taking records at `ends`.
struct Running {
    container: Container,
    /// Where the sender posts, and how, to a receiver that takes requests.
    push: Option<(String, Push)>,
}

/// Where every engine's container holds the workload's lookup files.
const LOOKUPS: &str = "/etc/engine/lookups";

/// The most heap Elastic advises Logstash be given.
const LOGSTASH_HEAP_MB: u64 = 8 * 1024;
/// The least memory a container is given, so that half of it is the least heap Elastic advises Logstash be given.
const LEAST_MEMORY_GB: u64 = 8;

/// Starts `engine` running `workload` on `cpus` between `ends`, and waits until it takes records.
fn start(engine: Engine, w: &Workload, run: &str, cpus: &[usize], ends: &Ends) -> Running {
    let gb = env_or("ENGINE_MEMORY_GB", LEAST_MEMORY_GB);
    assert!(
        gb >= LEAST_MEMORY_GB,
        "ENGINE_MEMORY_GB is {gb}: each engine needs at least {LEAST_MEMORY_GB}"
    );
    let cores = cpus.len();
    let dir = repo().join("target/engine-speed").join(run);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // NiFi serves its API on a port of its own.
    let api_port = free_port();
    let host = engine_host();
    let mut docker = container(host.as_deref(), run, cpus, gb);
    // The same files for every engine, mounted where its pipeline reads them.
    let lookups = (w.lookups)();
    if !lookups.is_empty() {
        std::fs::create_dir_all(dir.join("lookups")).unwrap();
        for (name, contents) in &lookups {
            std::fs::write(dir.join("lookups").join(name), contents).unwrap();
        }
        docker.args(["-v", &format!("{}:{LOOKUPS}:ro", dir.join("lookups").display())]);
    }
    match engine {
        Engine::Smeltr => {
            // SAFETY: neither reads anything but this process's own credentials.
            let user = unsafe { format!("{}:{}", libc::getuid(), libc::getgid()) };
            let dir_s = dir.to_str().unwrap();
            docker
                .args(["--user", &user, "-w", dir_s, "-v", &format!("{dir_s}:{dir_s}")])
                .args([
                    "-v",
                    &format!("{}:/usr/local/bin/smeltr:ro", env!("CARGO_BIN_EXE_smeltr")),
                ])
                .args([
                    "-e",
                    "HOME=/tmp",
                    "-e",
                    "SMELTR_LEADER_ENABLED=1",
                    "-e",
                    "SMELTR_WORKER_ENABLED=1",
                ])
                .args([
                    "-e",
                    "SMELTR_WORKER_GROUP=standalone",
                    "-e",
                    &format!("SMELTR_LEADER_DATA_DIR={dir_s}"),
                ])
                .args([
                    "-e",
                    "SMELTR_GUI_BIND=127.0.0.1",
                    "-e",
                    &format!("SMELTR_GUI_PORT={}", free_port()),
                ])
                .args(SECRETS.iter().flat_map(|(k, v)| ["-e".to_string(), format!("{k}={v}")]))
                .args([engine.image(), "/usr/local/bin/smeltr"]);
        }
        Engine::Logstash => {
            std::fs::create_dir_all(dir.join("pipeline")).unwrap();
            std::fs::write(dir.join("pipeline/p.conf"), logstash::pipeline(w, ends, cores)).unwrap();
            std::fs::write(dir.join("logstash.yml"), logstash::SETTINGS).unwrap();
            docker
                .args([
                    "-v",
                    &format!("{}:/usr/share/logstash/pipeline:ro", dir.join("pipeline").display()),
                ])
                .args([
                    "-v",
                    &format!(
                        "{}:/usr/share/logstash/config/logstash.yml:ro",
                        dir.join("logstash.yml").display()
                    ),
                ])
                .args(["-e", &format!("LS_JAVA_OPTS=-Xms{0} -Xmx{0}", engine.heap(gb))])
                .arg(engine.image());
        }
        Engine::Vector => {
            std::fs::write(dir.join("vector.json"), vector::config(w, ends).to_string()).unwrap();
            if ends.give_to() == Some(Out::LogAnalytics) {
                // Its Azure client signs in only over HTTPS, so at the stand-in's TLS port, under its certificate.
                let entra = entra::Entra::get();
                docker
                    .args([
                        "-v",
                        &format!("{}:/etc/engine/entra.pem:ro", entra.certificate.display()),
                    ])
                    .args(["-e", "SSL_CERT_FILE=/etc/engine/entra.pem"])
                    .args(["-e", &format!("AZURE_AUTHORITY_HOST={}", entra.tls())]);
            }
            docker
                .args([
                    "-v",
                    &format!("{}:/etc/engine/vector.json:ro", dir.join("vector.json").display()),
                ])
                .args([engine.image(), "--config", "/etc/engine/vector.json", "--threads"])
                .arg(cores.to_string());
        }
        Engine::Nifi | Engine::NifiGroovy => {
            if engine == Engine::Nifi {
                docker.args([
                    "-v",
                    &format!(
                        "{}:/opt/nifi/nifi-current/nar_extensions/bench.nar:ro",
                        nifi::nar().display()
                    ),
                ]);
            }
            docker
                .args(["-e", &format!("NIFI_WEB_HTTPS_PORT={api_port}")])
                .args(["-e", &format!("NIFI_WEB_HTTPS_HOST={}", engine_address())])
                .args(["-e", "SINGLE_USER_CREDENTIALS_USERNAME=bench"])
                .args(["-e", &format!("SINGLE_USER_CREDENTIALS_PASSWORD={}", nifi::PASSWORD)])
                .args(["-e", &format!("NIFI_JVM_HEAP_INIT={}", engine.heap(gb))])
                .args(["-e", &format!("NIFI_JVM_HEAP_MAX={}", engine.heap(gb))])
                .arg(engine.image());
        }
    }
    // What the engine runs with, published with the row (`publish`).
    let args: Vec<_> = docker.get_args().map(|a| a.to_string_lossy().into_owned()).collect();
    std::fs::write(dir.join("docker-run.txt"), format!("docker {}\n", args.join(" "))).unwrap();
    let container = Container::run(docker, run, host.as_deref());
    match engine {
        Engine::Smeltr => {
            let ca = dir.join("tls").join("ca.pem");
            let deadline = Instant::now() + PATIENCE;
            while !ca.exists() {
                container.check(run);
                assert!(Instant::now() < deadline, "{run}: the leader never started");
                std::thread::sleep(Duration::from_millis(100));
            }
            let source = match &ends.take {
                Take::Listen { port, from } => match from {
                    In::Http => receivers::http(*port),
                    In::Hec => receivers::hec(*port),
                    In::Otlp => receivers::otlp(*port),
                    In::Prometheus => receivers::prometheus(*port),
                    In::Syslog => receivers::syslog(*port),
                    In::Kafka | In::S3Sqs => unreachable!("{from:?} is pulled"),
                },
                Take::Kafka { brokers, topic, group } => {
                    json!({"id": "in", "type": "kafka", "brokers": brokers, "topics": [topic], "groupId": group})
                }
                Take::Queue { url, queue } => json!({"id": "in", "type": "s3Sqs", "queueUrl": queue,
                        "region": "us-east-1", "endpoint": url, "accessKeyId": "SM_AWS_ID",
                        "secretAccessKey": "SM_AWS_KEY"}),
            };
            let mut destination = match &ends.give {
                Give::Sink { url, to } => match to {
                    Out::Http => json!({"id": "out", "type": "http", "url": format!("{url}/"), "compression": "gzip"}),
                    Out::Elasticsearch => {
                        json!({"id": "out", "type": "elasticsearch", "url": url, "defaultIndex": "bench"})
                    }
                    Out::SplunkHec => json!({"id": "out", "type": "splunkHec", "url": url, "token": "SM_HEC_TOKEN",
                            "index": "main"}),
                    Out::Prometheus => json!({"id": "out", "type": "prometheus", "url": format!("{url}/api/v1/write")}),
                    Out::Otlp => json!({"id": "out", "type": "otlp", "url": url}),
                    Out::LogAnalytics => json!({"id": "out", "type": "logAnalytics", "endpoint": url,
                            "ruleId": entra::RULE, "stream": entra::STREAM, "tenantId": entra::TENANT,
                            "clientId": entra::CLIENT, "clientSecret": "SM_ENTRA_SECRET",
                            "authEndpoint": entra::Entra::get().plain()}),
                    Out::Kafka | Out::S3 | Out::AzureBlob => unreachable!("{to:?} is no sink"),
                },
                Give::Kafka { brokers, topic } => {
                    json!({"id": "out", "type": "kafka", "brokers": brokers, "defaultTopic": topic,
                           "compression": "zstd", "compressionLevel": ZSTD_LEVEL})
                }
                Give::Store(store) => {
                    // Its files are finished as often as Vector's batches, so neither holds the run's last records
                    // for the minutes each holds them by default.
                    let common = json!({"id": "out", "fileIntervalSecs": STORE_SECS});
                    let mut d = match store.to {
                        Out::S3 => json!({"type": "s3", "bucket": store.bucket, "region": "us-east-1",
                                "endpoint": store.url, "accessKeyId": "SM_AWS_ID", "secretAccessKey": "SM_AWS_KEY"}),
                        _ => json!({"type": "azureBlob", "container": store.bucket, "account": stores::ACCOUNT,
                                "endpoint": store.url, "accessKey": "SM_AZ_KEY"}),
                    };
                    d.as_object_mut().unwrap().extend(common.as_object().unwrap().clone());
                    d
                }
            };
            if w.forwards
                && matches!(
                    ends.give,
                    Give::Kafka { .. } | Give::Sink { to: Out::Http, .. } | Give::Store(_)
                )
            {
                match ends.from() {
                    // A sample is a record of fields, which only JSON writes.
                    In::Prometheus => {}
                    In::Otlp => {
                        destination["format"] = json!("text");
                        destination["field"] = json!("body");
                    }
                    _ => destination["format"] = json!("text"),
                }
                // Each record was read as one line, so it holds no line break for `refuse` to refuse, and it is sent as it
                // came; with `escape` its backslashes would be doubled.
                if destination["format"] == "text" && !matches!(ends.give, Give::Kafka { .. }) {
                    destination["newlines"] = json!("refuse");
                }
            }
            deploy(&dir, source, destination, w.name, (w.steps)(), &(w.tables)(), &lookups);
        }
        Engine::Nifi | Engine::NifiGroovy => nifi::build(&container, run, api_port, ends, w, cores, engine),
        Engine::Logstash | Engine::Vector => {}
    }
    let push = match ends.take {
        Take::Listen { port, from } => {
            let deadline = Instant::now() + PATIENCE;
            let at = engine_address();
            while std::net::TcpStream::connect((at.as_str(), port)).is_err() {
                container.check(run);
                assert!(
                    Instant::now() < deadline,
                    "{run}: the engine never listened: {}",
                    container.log_tail()
                );
                std::thread::sleep(Duration::from_millis(200));
            }
            from.push(engine)
                .map(|push| (format!("http://{at}:{port}{}", push.path), push))
        }
        Take::Kafka { .. } | Take::Queue { .. } => None,
    };
    Running { container, push }
}

mod results;

/// Logstash's pipeline and settings, as its performance tuning guide sets them for throughput.
mod logstash {
    use super::*;

    /// The transport's input, the pipeline's filters, and the transport's output.
    pub fn pipeline(w: &Workload, ends: &Ends, cores: usize) -> String {
        let mut filter = Engine::Logstash.pipeline(w, "conf").unwrap_or_default();
        let (input, output) = match (&ends.take, &ends.give) {
            (
                Take::Listen { port, from: In::Http },
                Give::Sink {
                    url: sink,
                    to: Out::Http,
                },
            ) => {
                // Every request is lines, whatever its content type says. Logstash posts many events to a request
                // only as a JSON array of them, so a record it forwards is read as the JSON it is, and leaves
                // without the fields the input adds. Those go at the top level, apart from the record's own `http`.
                let codec = if w.forwards {
                    filter =
                        "filter { mutate { remove_field => [\"@timestamp\", \"@version\", \"headers\", \"host\"] } }"
                            .to_string();
                    "json_lines ecs_compatibility => disabled"
                } else {
                    "line"
                };
                // Up to 1,024 requests wait, more than the sender's 256 open: at the default 200, Logstash answers the
                // rest busy, and the sender backs off.
                (
                    format!(
                        "http {{ port => {port} user => \"bench\" password => \"{PASSWORD}\" codec => {codec} \
                         additional_codecs => {{}} max_pending_requests => 1024 }}"
                    ),
                    format!(
                        "http {{ url => \"{sink}\" http_method => \"post\" format => \"json_batch\" \
                         http_compression => true }}"
                    ),
                )
            }
            // A consumer thread for each core, up to the number of partitions it reads. Every replica acknowledges
            // a write (`acks=all`), as the other engines' producers ask.
            (Take::Kafka { brokers, topic, group }, Give::Kafka { topic: to, .. }) => {
                let codec = if w.forwards {
                    "plain { format => \"%{message}\" }"
                } else {
                    "json"
                };
                (
                    format!(
                        "kafka {{ bootstrap_servers => \"{brokers}\" topics => [\"{topic}\"] group_id => \"{group}\" \
                         auto_offset_reset => \"earliest\" consumer_threads => {cores} }}"
                    ),
                    format!(
                        "kafka {{ bootstrap_servers => \"{brokers}\" topic_id => \"{to}\" codec => {codec} \
                         acks => \"all\" compression_type => \"zstd\" }}"
                    ),
                )
            }
            _ => panic!("Logstash runs HTTP and Kafka alone"),
        };
        format!("input {{ {input} }}\n{filter}\noutput {{ {output} }}\n")
    }

    /// Batches larger than the default 125, as Elastic's tuning guide advises.
    pub const SETTINGS: &str = "pipeline.batch.size: 1000\n";
}

/// Vector's configuration, as JSON, which Vector reads as it reads YAML.
mod vector {
    use super::*;

    /// The transport's source, the pipeline's remap when it has one, and the transport's sink. The HTTP source answers
    /// on receipt, as the other engines' listeners do; the Kafka sink acknowledges delivery, so the source commits
    /// what was delivered, as smeltr does.
    pub fn config(w: &Workload, ends: &Ends) -> Value {
        let remap = Engine::Vector.pipeline(w, "vrl");
        // A pipeline that reads the record parses it as it arrives; one that forwards it sends the line it read.
        let codec = if w.records.json && !w.forwards { "json" } else { "bytes" };
        let encoding = if w.forwards && ends.from() != In::Prometheus {
            "text"
        } else {
            "json"
        };
        let address = |port: &u16| format!("0.0.0.0:{port}");
        let basic = json!({"strategy": "basic", "username": "bench", "password": PASSWORD});
        let source = match &ends.take {
            Take::Listen { port, from } => match from {
                In::Http => json!({"type": "http_server", "address": address(port), "auth": basic,
                       "framing": {"method": "newline_delimited"}, "decoding": {"codec": codec}}),
                // Acknowledgements are off, so the collector answers on receipt, as smeltr's does.
                In::Hec => json!({"type": "splunk_hec", "address": address(port), "valid_tokens": [RECEIVER_TOKEN]}),
                // Its gRPC listener is required, and idle. Its sink encodes only what the source keeps whole, so a
                // request it forwards it keeps as one event, as its documentation does.
                In::Otlp => {
                    let mut source = json!({"type": "opentelemetry", "http": {"address": address(port)},
                        "grpc": {"address": address(&free_port())}});
                    if ends.give_to() == Some(Out::Otlp) {
                        source["decoding"] = json!({"codec": "otlp", "signal_types": ["logs"]});
                    }
                    source
                }
                In::Prometheus => json!({"type": "prometheus_remote_write", "address": address(port), "auth": basic}),
                // Its socket source, since smeltr's syslog receiver takes each message whole, as the socket source
                // does, and its syslog source would parse them.
                In::Syslog => json!({"type": "socket", "mode": "tcp", "address": address(port),
                       "framing": {"method": "newline_delimited"}, "decoding": {"codec": "bytes"}}),
                In::Kafka | In::S3Sqs => unreachable!("{from:?} is pulled"),
            },
            Take::Kafka { brokers, topic, group } => {
                json!({"type": "kafka", "bootstrap_servers": brokers, "group_id": group, "topics": [topic],
                       "auto_offset_reset": "earliest", "decoding": {"codec": codec}})
            }
            // Each object's lines, ungzipped as its name says.
            Take::Queue { url, queue } => json!({"type": "aws_s3", "region": "us-east-1", "endpoint": url,
                   "auth": {"access_key_id": "test", "secret_access_key": "test"},
                   "sqs": {"queue_url": queue},
                   "decoding": {"codec": codec}}),
        };
        let sink = match &ends.give {
            Give::Sink { url, to } => match to {
                Out::Http => json!({"type": "http", "uri": format!("{url}/"), "encoding": {"codec": encoding},
                       "framing": {"method": "newline_delimited"}, "compression": "gzip",
                       "batch": {"max_bytes": 10_000_000}}),
                // The sink is no cluster to ask its version or health.
                Out::Elasticsearch => json!({"type": "elasticsearch", "endpoints": [url], "api_version": "v8",
                       "mode": "bulk", "bulk": {"index": "bench", "action": "create"},
                       "healthcheck": {"enabled": false}}),
                Out::SplunkHec => json!({"type": "splunk_hec_logs", "endpoint": url, "default_token": RECEIVER_TOKEN,
                       "index": "main", "encoding": {"codec": encoding}, "healthcheck": {"enabled": false}}),
                Out::Prometheus => json!({"type": "prometheus_remote_write", "endpoint": format!("{url}/api/v1/write"),
                       "healthcheck": {"enabled": false}}),
                Out::Otlp => {
                    json!({"type": "opentelemetry", "protocol": {"type": "http", "uri": format!("{url}/v1/logs"),
                       "method": "post", "encoding": {"codec": "otlp"}}})
                }
                Out::LogAnalytics => json!({"type": "azure_logs_ingestion", "endpoint": url,
                       "dcr_immutable_id": entra::RULE, "stream_name": entra::STREAM,
                       "auth": {"azure_credential_kind": "client_secret_credential", "azure_tenant_id": entra::TENANT,
                                "azure_client_id": entra::CLIENT, "azure_client_secret": entra::SECRET}}),
                Out::Kafka | Out::S3 | Out::AzureBlob => unreachable!("{to:?} is no sink"),
            },
            Give::Kafka { brokers, topic } => {
                json!({"type": "kafka", "bootstrap_servers": brokers, "topic": topic, "encoding": {"codec": encoding},
                       "acknowledgements": {"enabled": true}, "compression": "zstd",
                       "librdkafka_options": {"compression.level": ZSTD_LEVEL.to_string()}})
            }
            // Both its batches and smeltr's files end every `STORE_SECS`, and are gzipped, as both do by default.
            Give::Store(store) => {
                let common = json!({"encoding": {"codec": "text"}, "framing": {"method": "newline_delimited"},
                       "batch": {"timeout_secs": STORE_SECS}, "healthcheck": {"enabled": false}});
                let mut sink = match store.to {
                    Out::S3 => json!({"type": "aws_s3", "bucket": store.bucket, "region": "us-east-1",
                           "endpoint": store.url, "auth": {"access_key_id": "test", "secret_access_key": "test"}}),
                    _ => json!({"type": "azure_blob", "container_name": store.bucket,
                           "connection_string": format!("DefaultEndpointsProtocol=http;AccountName={0};AccountKey={1};\
                                BlobEndpoint={2};", stores::ACCOUNT, azure::KEY, store.url)}),
                };
                sink.as_object_mut()
                    .unwrap()
                    .extend(common.as_object().unwrap().clone());
                sink
            }
        };
        // Vector's default, its legacy namespace, adds `source_type`, `path` and `timestamp` to each event, which a
        // destination writing each event as a JSON document sends: there the beta `log_namespace` keeps what the source
        // knows of an event apart from it, as smeltr keeps it, so the documents match the other engines' 1:1.
        let json_documents = matches!(
            ends.give_to(),
            Some(Out::Elasticsearch | Out::SplunkHec | Out::LogAnalytics)
        );
        // Its Kafka source writes the message's time to `timestamp` there, over a record's own field of that name.
        let stamped = ends.from() == In::Kafka
            && serde_json::from_str::<Value>(&(w.records.line)(0)).is_ok_and(|r| r.get("timestamp").is_some());
        let mut config = json!({
            "data_dir": "/tmp",
            "schema": {"log_namespace": json_documents || stamped},
            "sources": {"in": source},
            "sinks": {"out": sink},
        });
        // The pipeline's lookup tables, each over a file of `LOOKUPS`.
        if let Some(tables) = Engine::Vector.pipeline(w, "tables.json") {
            config["enrichment_tables"] = serde_json::from_str(&tables).expect("Vector's tables are JSON");
        }
        config["sinks"]["out"]["inputs"] = match remap {
            Some(vrl) => {
                config["transforms"] =
                    json!({"pipeline": {"type": "remap", "inputs": ["in"], "drop_on_abort": true, "source": vrl}});
                json!(["pipeline"])
            }
            // The OpenTelemetry source puts its logs, metrics and traces each on an output of its own.
            None if ends.from() == In::Otlp => json!(["in.logs"]),
            None => json!(["in"]),
        };
        // An announcement is deleted once what it announced is delivered, as smeltr deletes it.
        if let Take::Queue { .. } = ends.take {
            config["sinks"]["out"]["acknowledgements"] = json!({"enabled": true});
        }
        config
    }
}

impl Ends {
    /// `transport`'s ends for `run`: what it takes of `corpus` of `records` when it pulls, and what it gives to `sink`
    /// or to a topic of its own, which this makes.
    fn new(
        transport: Transport,
        run: &str,
        sink: &Sink,
        services: &Services,
        (corpus, records): (Corpus, Records),
        rest: &[usize],
    ) -> Ends {
        let broker = services.broker.as_ref();
        let take = match transport.from {
            In::Http | In::Hec | In::Otlp | In::Prometheus | In::Syslog => Take::Listen {
                port: free_port(),
                from: transport.from,
            },
            In::Kafka => Take::Kafka {
                brokers: broker.expect("a broker").brokers.clone(),
                topic: corpus.topic(records),
                group: run.into(),
            },
            In::S3Sqs => {
                let objects = services.objects.as_ref().expect("objects");
                Take::Queue {
                    url: objects.url.clone(),
                    queue: objects.announce(run, corpus.rows()),
                }
            }
        };
        let give = match transport.to {
            Out::Http | Out::Elasticsearch | Out::SplunkHec | Out::Prometheus | Out::Otlp | Out::LogAnalytics => {
                Give::Sink {
                    url: format!("http://{}:{}", harness_address(), sink.port),
                    to: transport.to,
                }
            }
            Out::S3 | Out::AzureBlob => Give::Store(stores::Store::start(transport.to, run, rest)),
            Out::Kafka => {
                let broker = broker.expect("a broker");
                broker.create(&format!("{run}-out"));
                Give::Kafka {
                    brokers: broker.brokers.clone(),
                    topic: format!("{run}-out"),
                }
            }
        };
        Ends { take, give }
    }
}

/// What an engine delivered where `give` says, counted and read as the harness's other end counts and reads it.
struct Delivered<'a> {
    give: &'a Give,
    sink: &'a Sink,
    broker: Option<&'a Broker>,
    consumer: Option<rdkafka::consumer::BaseConsumer>,
}

impl<'a> Delivered<'a> {
    fn new(give: &'a Give, sink: &'a Sink, broker: Option<&'a Broker>) -> Delivered<'a> {
        let consumer = matches!(give, Give::Kafka { .. }).then(|| broker.expect("a broker").consumer());
        Delivered {
            give,
            sink,
            broker,
            consumer,
        }
    }

    fn count(&self) -> u64 {
        match self.give {
            Give::Sink { .. } => self.sink.rows(),
            Give::Kafka { topic, .. } => self.broker.unwrap().count(self.consumer.as_ref().unwrap(), topic),
            Give::Store(store) => store.count(),
        }
    }

    /// Every document delivered, from a sink that keeps them.
    fn read(&self) -> Vec<Value> {
        match self.give {
            Give::Sink { .. } => self.sink.kept.as_ref().unwrap().lock().unwrap().drain(..).collect(),
            Give::Kafka { topic, .. } => self.broker.unwrap().read(topic, self.count()),
            Give::Store(store) => store.read(),
        }
    }

    /// How many times smaller gzip made what the engine delivered, or `None` when it delivered nothing gzipped.
    fn compression(&self) -> Option<f64> {
        match self.give {
            Give::Sink { .. } => self.sink.compression(),
            Give::Kafka { .. } => None,
            Give::Store(store) => store.compression(),
        }
    }

    /// How long to wait between counts: a broker or a store is asked over the network, and a store's objects are
    /// read whole.
    fn pause(&self) -> Duration {
        match self.give {
            Give::Sink { .. } => Duration::ZERO,
            Give::Kafka { .. } => Duration::from_millis(50),
            Give::Store(_) => Duration::from_secs(1),
        }
    }
}

impl Drop for Delivered<'_> {
    fn drop(&mut self) {
        if let Give::Kafka { topic, .. } = self.give {
            self.broker.unwrap().delete(topic);
        }
    }
}

/// The documents `engine` makes of the first `CHECK_ROWS` records of the corpus, sent over `transport`.
fn made(
    engine: Engine,
    w: &Workload,
    run: &str,
    cpus: &[usize],
    rest: &[usize],
    transport: Transport,
    services: &Services,
) -> Vec<Value> {
    let want = kept(w, 0, CHECK_ROWS);
    let sink = Sink::keeping();
    let ends = Ends::new(transport, run, &sink, services, (Corpus::Check, w.records), rest);
    let delivered = Delivered::new(&ends.give, &sink, services.broker.as_ref());
    let running = start(engine, w, run, cpus, &ends);
    let _sender = running.push.as_ref().map(|(url, push)| {
        let line = w.records.line;
        Sender::start(url, push, line, &bodies(push, line), SENDERS, 0, CHECK_ROWS)
    });
    if let Take::Listen { port, from: In::Syslog } = ends.take {
        stream_syslog(port, 0, CHECK_ROWS);
    }
    let mut polls = 0;
    wait_for(
        &format!("{run} check"),
        want,
        || delivered.count(),
        || {
            polls += 1;
            if polls % 200 == 0 {
                running.container.check(run);
            }
            std::thread::sleep(delivered.pause());
        },
    );
    // Late extras would show here.
    std::thread::sleep(Duration::from_secs(1));
    delivered.read()
}

/// What a run that pulls reads: the first `CHECK_ROWS` records to be checked, or `FINITE` times the rows to be timed.
#[derive(Clone, Copy)]
enum Corpus {
    Check,
    Input(u64),
}

impl Corpus {
    /// The topic that holds it of `records`.
    fn topic(self, records: Records) -> String {
        match self {
            Corpus::Check => format!("{CHECK_TOPIC}-{}", records.name),
            Corpus::Input(_) => format!("{INPUT_TOPIC}-{}", records.name),
        }
    }

    fn rows(self) -> u64 {
        match self {
            Corpus::Check => CHECK_ROWS,
            Corpus::Input(rows) => FINITE * rows,
        }
    }
}

/// The services the runs that pull read from, each started when a case needs it, on the harness's cores.
struct Services {
    broker: Option<Broker>,
    objects: Option<announced::Objects>,
}

/// The topics every Kafka check reads, one for each corpus, seeded with its first `CHECK_ROWS` records.
const CHECK_TOPIC: &str = "engine-speed-check";

/// The topics timed Kafka runs read, one for each corpus: seeded with `FINITE` times `rows()` records for the harness's
/// ceiling, and grown to the most any run reads, each run reading its end (`Broker::tail`).
const INPUT_TOPIC: &str = "engine-speed-input";

/// How many rows' worth of records a finite input holds, the input topic or a stream of syslog lines: enough for the
/// warm-up and the timed rows of the fastest engine.
const FINITE: u64 = 2;

/// The documents every engine must make of the first `CHECK_ROWS` records sent over `transport`: the records as sent,
/// when `w` forwards them, and otherwise the documents smeltr makes of them in `run`. Smeltr's pipeline is the one
/// `tests/reference` checks.
fn wanted(
    w: &Workload,
    run: &str,
    cpus: &[usize],
    rest: &[usize],
    transport: Transport,
    services: &Services,
) -> Vec<Value> {
    if w.forwards {
        return (0..CHECK_ROWS).map(|i| transport.from.sent(i, w.records)).collect();
    }
    let made = made(Engine::Smeltr, w, run, cpus, rest, transport, services);
    let want = kept(w, 0, CHECK_ROWS);
    assert_eq!(
        made.len() as u64,
        want,
        "{run}: smeltr made {} documents, want {want}",
        made.len()
    );
    made
}

/// Panics unless `made`, the documents `engine` made of the first `CHECK_ROWS` records in `run`, are those `want`
/// holds, no more and no fewer, in any order.
fn check(engine: Engine, w: &Workload, run: &str, transport: Transport, made: &[Value], want: &[Value]) {
    let canonical_of = |docs: &[Value]| {
        let mut docs: Vec<String> = (docs.iter())
            .map(|d| canonical(&transport.from.normal((w.normal)(d.clone()))))
            .collect();
        docs.sort_unstable();
        docs
    };
    let (got, need) = (canonical_of(made), canonical_of(want));
    if got != need {
        let missing = need.iter().find(|n| got.binary_search(n).is_err());
        let extra = got.iter().find(|g| need.binary_search(g).is_err());
        panic!(
            "{run}: {} documents, want {}. First missing: {}. First unexpected: {}",
            got.len(),
            need.len(),
            missing.map_or("none", String::as_str),
            extra.map_or("none", String::as_str)
        );
    }
    publish(engine, w, run, transport, made, want);
}

/// How many documents the pipeline of `w` makes of records `from..from + n`, counted on one thread for each hardware
/// thread, since making each record is most of the work.
fn kept(w: &Workload, from: u64, n: u64) -> u64 {
    let cpus = every_cpu();
    let each = n.div_ceil(cpus.len() as u64).max(1);
    std::thread::scope(|scope| {
        let counts: Vec<_> = (from..from + n)
            .step_by(usize::try_from(each).expect("a part of the corpus fits a usize"))
            .map(|start| {
                let end = (start + each).min(from + n);
                let cpus = &cpus;
                scope.spawn(move || {
                    set_affinity(0, cpus);
                    (start..end).map(|i| (w.documents)(&(w.records.line)(i))).sum::<u64>()
                })
            })
            .collect();
        counts.into_iter().map(|c| c.join().expect("a counting thread")).sum()
    })
}

/// How many of the records sent and the documents made a row publishes.
const SAMPLE: usize = 20;

/// Keeps what `engine` ran with for the row of `w` over `transport`, which `run` checked and found `made` right:
/// its container's arguments, its configuration as the engine read it, smeltr's as it was deployed, the lookup files,
/// the first records sent, the first documents every engine must make of them, `want`, and the first `made`, under
/// `target/engine-speed/published/{pipeline}/{transport}/{engine}`.
fn publish(engine: Engine, w: &Workload, run: &str, transport: Transport, made: &[Value], want: &[Value]) {
    let from = repo().join("target/engine-speed").join(run);
    let to = published_dir(w, transport, engine);
    let _ = std::fs::remove_dir_all(&to);
    std::fs::create_dir_all(&to).unwrap();
    let pipeline = format!("deployed/pipelines/{}.json", smeltr::config_file::slugify(w.name));
    let files = [
        "docker-run.txt",
        "deployed/sources.json",
        "deployed/destinations.json",
        "deployed/lookup-tables.json",
        pipeline.as_str(),
        "deployed/routes.json",
        "vector.json",
        "logstash.yml",
        "pipeline/p.conf",
        "nifi-flow.jsonl",
    ];
    for file in files.iter().filter(|f| from.join(f).exists()) {
        std::fs::copy(from.join(file), to.join(file.replace('/', "-"))).unwrap();
    }
    // The lookup files every engine read, for a reader to load beside the configuration.
    if let Ok(lookups) = std::fs::read_dir(from.join("lookups")) {
        std::fs::create_dir_all(to.join("lookups")).unwrap();
        for file in lookups.flatten() {
            std::fs::copy(file.path(), to.join("lookups").join(file.file_name())).unwrap();
        }
    }
    let lines = |docs: &mut dyn Iterator<Item = Value>| docs.map(|d| d.to_string() + "\n").collect::<String>();
    let sent = lines(&mut (0..SAMPLE as u64).map(|i| transport.from.sent(i, w.records)));
    std::fs::write(to.join("sent.ndjson"), sent).unwrap();
    std::fs::write(
        to.join("expected.ndjson"),
        lines(&mut want.iter().take(SAMPLE).cloned()),
    )
    .unwrap();
    std::fs::write(to.join("made.ndjson"), lines(&mut made.iter().take(SAMPLE).cloned())).unwrap();
}

/// Where `publish` keeps what an engine ran with for the row of `w` over `transport`.
fn published_dir(w: &Workload, transport: Transport, engine: Engine) -> PathBuf {
    (repo().join("target/engine-speed/published"))
        .join(w.name)
        .join(transport.label())
        .join(engine.label())
}

/// What a row cost, between the end of its warm-up and its last record.
#[derive(Clone, Debug, Default, serde::Serialize)]
struct Timed {
    /// Input records a second.
    #[serde(rename = "records_per_sec")]
    rows_per_sec: f64,
    /// Cores the container used, on average.
    #[serde(rename = "threads_used")]
    cpu: f64,
    /// The most memory the container held, from its start.
    #[serde(rename = "peak_bytes")]
    peak: u64,
    /// Cores the service at the other end used, on average: the broker under Kafka, or a store.
    #[serde(rename = "service_cores")]
    broker: f64,
    /// How busy the harness's cores were, the broker's included: near 100%, the harness, not the engine, set the
    /// row's speed.
    #[serde(rename = "harness_busy")]
    harness: f64,
    /// Documents delivered while the clock ran.
    documents: u64,
    /// How long the clock ran.
    seconds: f64,
    /// Whether the engine's speed was steady when the clock started, rather than its input running short first.
    #[serde(skip)]
    warmed: bool,
    /// The timed slice whose speed was furthest from the median slice's, past `SLICE_WITHIN` of it.
    #[serde(skip)]
    swung: Option<Swung>,
    /// Documents delivered in the whole run, each once: every one the pipeline makes of the records the engine took.
    delivered: u64,
    /// How many times smaller the engine's gzip, at its default level, made what it delivered; `None` when it does not
    /// gzip it.
    #[serde(rename = "compression_ratio", skip_serializing_if = "Option::is_none")]
    compression: Option<f64>,
}

/// A row faster than this share of the harness's ceiling ([`ceiling`]) may be the harness's speed rather than the
/// engine's, so it is reported as harness-bound instead of as the engine's.
const HEADROOM: f64 = 0.7;

/// How fast `count` grows while a stand-in for an engine takes input, after a second's warm-up, and how busy that
/// keeps the harness's `rest` cores. The window closes after five seconds or `most` more records, whichever is first,
/// so a stand-in that keeps what it delivers holds no more than that.
fn window(count: impl Fn() -> u64, most: u64, rest: &[usize]) -> (f64, f64) {
    std::thread::sleep(Duration::from_secs(1));
    let (from, at, idle_before) = (count(), Instant::now(), idle(rest));
    while at.elapsed() < Duration::from_secs(5) && count() < from.saturating_add(most) {
        std::thread::sleep(Duration::from_millis(100));
    }
    let wall = at.elapsed().as_secs_f64();
    let busy = 1.0 - (idle(rest) - idle_before) / wall / rest.len() as f64;
    ((count() - from) as f64 / wall, busy)
}

/// The most input records a second the harness can send `push`'s way on its `rest` cores. Its sender posts to its
/// own sink, which answers at once from the `apart` cores, so what `rest` spends is the sending alone, as in a row,
/// where the engine answers each request and posts what it makes in batches. A request costs the sink what it costs
/// an engine, so the sink may be slower than the sender: the ceiling is the rate it reaches over how busy that left
/// `rest`, the rate with every one of them busy.
fn http_ceiling(push: &Push, records: Records, apart: &[usize], rest: &[usize]) -> f64 {
    // The sink's threads keep the cores of the thread that starts them.
    set_affinity(0, apart);
    let sink = Sink::start();
    set_affinity(0, rest);
    let senders = env_or("ENGINE_SENDERS", SENDERS);
    let sender = Sender::start(
        &format!("http://{}:{}{}", harness_address(), sink.port, push.path),
        push,
        records.line,
        &bodies(push, records.line),
        senders,
        0,
        u64::MAX / 2,
    );
    let (rate, busy) = window(|| sink.rows(), u64::MAX, rest);
    sender.stop();
    while sender.running() > 0 {
        std::thread::sleep(Duration::from_millis(10));
    }
    rate / busy.max(0.01)
}

/// The most syslog records a second the harness streams on its cores: to a listener on the `apart` cores that counts
/// the lines and drops them.
fn syslog_ceiling(apart: &[usize], rest: &[usize]) -> f64 {
    use std::io::Read;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (lines, stop) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    // Its threads keep the cores of the thread that starts them.
    set_affinity(0, apart);
    let (l, s) = (lines.clone(), stop.clone());
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            if s.load(Ordering::Relaxed) {
                return;
            }
            let Ok(mut socket) = socket else { continue };
            let (l, s) = (l.clone(), s.clone());
            std::thread::spawn(move || {
                let mut buf = vec![0; 1 << 20];
                while !s.load(Ordering::Relaxed) {
                    match socket.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => l.fetch_add(memchr::memchr_iter(b'\n', &buf[..n]).count() as u64, Ordering::Relaxed),
                    };
                }
            });
        }
    });
    set_affinity(0, rest);
    // Ends once the listener closes its connections.
    stream_syslog(port, 0, u64::MAX / 2);
    let (rate, _) = window(|| lines.load(Ordering::Relaxed), u64::MAX, rest);
    stop.store(true, Ordering::Relaxed);
    // Wakes the listener to see it.
    let _ = std::net::TcpStream::connect(("127.0.0.1", port));
    rate
}

/// Times `rows` records of `engine` running `case`'s workload over its transport on `cpus`, the harness on `rest`.
fn time(
    engine: Engine,
    (w, transport): Case,
    run: &str,
    cpus: &[usize],
    rest: &[usize],
    services: &Services,
    rows: u64,
) -> Timed {
    let broker = services.broker.as_ref();
    // Every run from Kafka reads the end of the corpus's one input topic, which grows to the most any run reads, so
    // records are seeded once rather than for each run.
    let first = match transport.from {
        In::Kafka => {
            (broker.expect("a broker")).tail(&Corpus::Input(rows).topic(w.records), run, FINITE * rows, w.records)
        }
        _ => 0,
    };
    // Under HTTP the sender cycles through its bodies; under Kafka the engine reads the seeded topic.
    let kept_of = |from: u64, n: u64| kept(w, from, n);
    let keeps = |n: u64| kept_of(0, n) as f64 / n as f64;
    let sink = Sink::start();
    let ends = Ends::new(transport, run, &sink, services, (Corpus::Input(rows), w.records), rest);
    let delivered = Delivered::new(&ends.give, &sink, broker);
    // A stream of lines, like a topic, is as long as a topic is seeded.
    let (kept, most) = match ends.take {
        Take::Listen { from: In::Syslog, .. } | Take::Kafka { .. } | Take::Queue { .. } => {
            let kept = kept_of(first, FINITE * rows);
            (kept as f64 / (FINITE * rows) as f64, kept)
        }
        Take::Listen { .. } => (keeps(bodies_count() * per_request()), u64::MAX),
    };
    let running = start(engine, w, run, cpus, &ends);
    let sender = running.push.as_ref().map(|(url, push)| {
        Sender::start(
            url,
            push,
            w.records.line,
            &bodies(push, w.records.line),
            env_or("ENGINE_SENDERS", SENDERS),
            0,
            u64::MAX / 2,
        )
    });
    if let Take::Listen { port, from: In::Syslog } = ends.take {
        stream_syslog(port, 0, FINITE * rows);
    }
    let count = || delivered.count();
    let began = Instant::now();
    let mut polls = 0;
    let mut each = || {
        polls += 1;
        // A destination that keeps failing still moves a few records, so no stall shows it.
        assert!(began.elapsed() < RUN_LIMIT, "{run}: not done in {RUN_LIMIT:?}");
        if polls % 200 == 0 {
            running.container.check(run);
            if let Some(b) = broker {
                b.check("the broker");
            }
        }
        std::thread::sleep(delivered.pause());
    };
    let window = (rows as f64 * kept) as u64;
    wait_for(
        &format!("{run} warming"),
        (warm(rows) as f64 * kept) as u64,
        count,
        &mut each,
    );
    // A finite input ends the warm-up once no more than the run's rows are left, steady or not.
    let left = || count() + window < most;
    let mut speeds: Vec<f64> = Vec::new();
    let warmed = loop {
        if began.elapsed() >= Duration::from_secs(WARM_SECS) && steady(&speeds) {
            break true;
        }
        if began.elapsed() >= Duration::from_secs(MOST_WARM_SECS) {
            break true;
        }
        let (from, at) = (count(), Instant::now());
        while at.elapsed().as_secs_f64() < STEADY_SECS && left() {
            std::thread::sleep(Duration::from_millis(100));
            each();
        }
        if !left() {
            break false;
        }
        speeds.push((count() - from) as f64 / at.elapsed().as_secs_f64());
    };
    // The service at the other end, the broker or the store, whose cores the harness's are.
    let peer = |b: Option<&Broker>| match (&ends.take, &ends.give) {
        (_, Give::Store(store)) => store.container.usage().0,
        (Take::Queue { .. }, _) => services.objects.as_ref().unwrap().container.usage().0,
        _ => b.map_or(0.0, Broker::cpu),
    };
    let (at, docs, (cpu, _), b_cpu, idle_before) = (
        Instant::now(),
        count(),
        running.container.usage(),
        peer(broker),
        idle(rest),
    );
    let mut slices: Vec<f64> = Vec::new();
    let mut slice = (docs, Instant::now());
    let sliced = |slices: &mut Vec<f64>, slice: &mut (u64, Instant)| {
        let n = count();
        slices.push((n - slice.0) as f64 / kept / slice.1.elapsed().as_secs_f64());
        *slice = (n, Instant::now());
    };
    wait_for(run, (docs + window).min(most), count, || {
        each();
        if slice.1.elapsed().as_secs_f64() >= SLICE_SECS {
            sliced(&mut slices, &mut slice);
        }
    });
    // The last slice counts once it spans a `STORE_SECS`, the step in which an object destination's count moves.
    if slice.1.elapsed().as_secs_f64() >= STORE_SECS as f64 {
        sliced(&mut slices, &mut slice);
    }
    let wall = at.elapsed().as_secs_f64();
    let (docs, (cpu_after, peak)) = (count() - docs, running.container.usage());
    let mut timed = Timed {
        rows_per_sec: docs as f64 / kept / wall,
        cpu: (cpu_after - cpu) / wall,
        peak,
        broker: (peer(broker) - b_cpu) / wall,
        harness: 1.0 - (idle(rest) - idle_before) / wall / rest.len() as f64,
        documents: docs,
        seconds: wall,
        warmed,
        swung: swung(&slices),
        delivered: 0,
        compression: None,
    };
    // Every record the engine took is delivered once: the count holds no loss and no duplicate.
    let want = match &sender {
        Some(sender) => {
            sender.stop();
            let in_body: Vec<u64> = (0..bodies_count())
                .map(|b| kept_of(b * per_request(), per_request()))
                .collect();
            // Every request in flight when it stopped is answered, or the engine never answers it.
            let stopped = Instant::now();
            while sender.running() > 0 {
                assert!(stopped.elapsed() < PATIENCE, "{run}: a request was never answered");
                each();
                std::thread::sleep(Duration::from_millis(100));
            }
            sender.sent().iter().zip(&in_body).map(|(n, k)| n * k).sum::<u64>()
        }
        None => most,
    };
    wait_for(&format!("{run} delivering the rest"), want, count, &mut each);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(count(), want, "{run}: records delivered, against records taken");
    timed.delivered = want;
    timed.compression = delivered.compression();
    timed
}

/// One row: which pipeline, over which transport.
type Case<'a> = (&'a Workload, Transport);

#[test]
#[ignore = "run by `just engine-speed`"]
fn speed() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    {
        use base64::Engine as _;
        assert_eq!(
            BASIC,
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("bench:{PASSWORD}"))
            )
        );
    }
    remove_dead_harnesses();
    let counts = core_counts();
    let cores = engine_cores();
    let most = *counts.iter().max().unwrap();
    // An engine on a host of its own may have all of it; on this one, the harness keeps what it does not have.
    let remote = engine_host().is_some();
    assert!(
        most < cores.len() || remote && most == cores.len(),
        "{} threads for the engine leave none for the harness",
        most * threads_per_core()
    );
    let on = |n: usize| cores[..n].concat();
    let rest = if remote {
        cores_by_cpu().concat()
    } else {
        cores[most..].concat()
    };
    // The sender, the sink and the broker run on the cores the engines do not.
    set_affinity(0, &rest);
    let only = |var: &str, name: &str| {
        std::env::var(var)
            .ok()
            .is_none_or(|o| o.split(',').any(|o| o.trim() == name))
    };
    let engines: Vec<Engine> = ENGINES.into_iter().filter(|e| only("ENGINES", e.label())).collect();
    let transports: Vec<Transport> = TRANSPORTS
        .iter()
        .copied()
        .filter(|t| only("ENGINE_TRANSPORTS", &t.label()))
        .collect();
    let cases: Vec<Case> = WORKLOADS
        .iter()
        .filter(|w| only("ENGINE_PIPELINES", w.name))
        .flat_map(|w| transports.iter().filter(|t| (w.over)(**t)).map(move |&t| (w, t)))
        .collect();
    // Every engine of a pipeline that maps must make smeltr's documents, so smeltr's image is built for those too.
    if engines.contains(&Engine::Smeltr) || cases.iter().any(|(w, _)| !w.forwards) {
        let out = docker(engine_host().as_deref())
            .args(["build", "-q", "-t", Engine::Smeltr.image()])
            .arg(repo().join("tests/engines/smeltr"))
            .output()
            .expect("docker runs");
        assert!(
            out.status.success(),
            "smeltr's image: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let rounds = env_or("ENGINE_ROUNDS", 3usize);
    let id = std::process::id();
    let broker = cases.iter().any(|c| c.1.kafka()).then(|| {
        let broker = Broker::start(&format!("es-broker-{id}"), &rest);
        let mut seeded: Vec<&str> = Vec::new();
        for (w, _) in cases.iter().filter(|c| c.1.kafka()) {
            if seeded.contains(&w.records.name) {
                continue;
            }
            seeded.push(w.records.name);
            for (corpus, rows) in [(Corpus::Check, CHECK_ROWS), (Corpus::Input(rows()), FINITE * rows())] {
                let topic = corpus.topic(w.records);
                broker.create(&topic);
                broker.seed(&topic, 0..rows, w.records);
            }
        }
        broker
    });
    let objects = cases
        .iter()
        .filter(|c| c.1.from == In::S3Sqs)
        .map(|c| c.0.records)
        .next()
        .map(|records| {
            assert!(
                (cases.iter()).all(|c| c.1.from != In::S3Sqs || c.0.records.name == records.name),
                "the bucket holds one corpus"
            );
            announced::Objects::start(&format!("es-objects-{id}"), &rest, records)
        });
    let services = Services { broker, objects };

    // Each way input is pushed, of each corpus, before any engine runs. The sink takes every engine's body for one
    // alike.
    let mut ceilings: Vec<(In, &str, f64)> = Vec::new();
    // Each stand-in for an engine on the cores the engines will have; with the engine on a host of its own, it shares
    // the harness's, and the ceiling is lower than it is.
    let apart = if remote { rest.clone() } else { on(most) };
    for &(w, t) in &cases {
        if ceilings.iter().any(|c| (c.0, c.1) == (t.from, w.records.name)) {
            continue;
        }
        let c = match (t.from, engines.iter().find_map(|&e| t.from.push(e))) {
            (_, Some(push)) => Some(http_ceiling(&push, w.records, &apart, &rest)),
            (In::Syslog, None) => Some(syslog_ceiling(&apart, &rest)),
            (In::Kafka, None) => {
                (services.broker.as_ref()).map(|b| b.ceiling(&Corpus::Input(rows()).topic(w.records), &apart, &rest))
            }
            (In::S3Sqs, None) => services.objects.as_ref().map(|o| o.ceiling(&apart, &rest)),
            _ => None,
        };
        if let Some(c) = c {
            println!(
                "{:<12} {:<6} {:<9} harness ceiling {c:>9.0} records/s",
                w.records.name,
                t.from.label(),
                ""
            );
            ceilings.push((t.from, w.records.name, c));
        }
    }
    let ceiling_of = |w: &Workload, t: Transport| {
        (ceilings.iter())
            .find(|c| (c.0, c.1) == (t.from, w.records.name))
            .map(|c| c.2)
    };

    // Checked once each, on the fewest cores: an engine that makes other documents is not timed. Every engine must
    // make what smeltr makes, so smeltr runs first, and when it cannot, no engine is checked.
    let mut refused: Vec<(Case, Engine, String)> = Vec::new();
    // The bytes of output each case makes for each byte of its records, so a Kafka run knows what its output takes of
    // the brokers before it starts.
    let mut grows: Vec<(Case, f64)> = Vec::new();
    let fewest = on(*counts.iter().min().unwrap());
    let check_run =
        |w: &Workload, t: Transport, e: Engine| format!("es-check-{}-{}-{}-{id}", w.name, t.label(), e.label());
    for &(w, t) in &cases {
        let want = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wanted(w, &check_run(w, t, Engine::Smeltr), &fewest, &rest, t, &services)
        }))
        .map_err(|p| {
            format!(
                "smeltr's documents, which every engine must make: {}",
                panic_message(&p)
            )
        });
        if let Ok(want) = &want {
            let made: usize = want.iter().map(|d| d.to_string().len()).sum();
            grows.push(((w, t), made as f64 / (CHECK_ROWS as f64 * w.records.record_bytes())));
        }
        for &e in engines.iter().filter(|e| e.runs(w, t)) {
            let run = check_run(w, t, e);
            let checked = want.as_ref().map_err(Clone::clone).and_then(|want| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // Smeltr's own were made making `want`.
                    let made = if e == Engine::Smeltr && !w.forwards {
                        want.clone()
                    } else {
                        made(e, w, &run, &fewest, &rest, t, &services)
                    };
                    check(e, w, &run, t, &made, want)
                }))
                .map_err(|p| panic_message(&p))
            });
            if let Err(why) = checked {
                println!("{:<12} {:<6} {:<9} check failed: {why}", w.name, t.label(), e.label());
                refused.push(((w, t), e, why));
            } else {
                println!("{:<12} {:<6} {:<9} check passed", w.name, t.label(), e.label());
            }
        }
    }

    let hosts = results::hosts(&engines);
    let mut timed: Vec<(Case, Engine, usize, Result<Timed, String>)> = Vec::new();
    for round in 0..rounds {
        // Each round starts with another engine and runs the core counts the other way, so a host that slows as it
        // warms costs every engine alike.
        let mut order = engines.clone();
        order.rotate_left(round % engines.len().max(1));
        let mut cores = counts.clone();
        if round % 2 == 1 {
            cores.reverse();
        }
        for &(w, t) in &cases {
            for &n in &cores {
                for &e in order.iter().filter(|e| e.runs(w, t)) {
                    if refused.iter().any(|r| same(r.0, (w, t)) && r.1 == e) {
                        continue;
                    }
                    let named = format!("es-{}-{}-{}-{n}c-{round}-{id}", w.name, t.label(), e.label());
                    let mut rows = rows_for(&timed, (w, t), e, n);
                    let mut tries = 0;
                    let result = loop {
                        // Each run has a group of its own, a rerun included: the last run's engine was stopped
                        // without leaving its group, and Kafka refuses a commit to a group that still has members.
                        let run = if tries == 0 {
                            named.clone()
                        } else {
                            format!("{named}-{tries}")
                        };
                        tries += 1;
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            if let (Some(broker), true) = (&services.broker, t.kafka()) {
                                let grown = grows.iter().find(|g| same(g.0, (w, t))).map_or(1.0, |g| g.1);
                                let holds = broker.holds(&Corpus::Input(rows).topic(w.records));
                                broker.fits(&run, w.records, rows, adds(t, rows, holds, grown));
                            }
                            time(e, (w, t), &run, &on(n), &rest, &services, rows)
                        }))
                        .map_err(|p| panic_message(&p));
                        match result.as_ref().ok().and_then(|r| Some((r, again(r, (w, t), rows)?))) {
                            Some((r, more)) => {
                                println!(
                                    "{:<12} {:<6} {:<9} {:>2} threads timed {:.1} s of {rows} records, again on {more}",
                                    w.name,
                                    t.label(),
                                    e.label(),
                                    n * threads_per_core(),
                                    r.seconds
                                );
                                rows = more;
                            }
                            None => break counted(&run, result),
                        }
                    };
                    match &result {
                        Ok(r) => println!(
                            "{:<12} {:<6} {:<9} {:>2} threads {:>9.0} records/s {:>6.0} MB/s in  cpu {:>5.2}  peak {:>6.0} MB  \
                             service {:>5.2}  harness {:>3.0}%{}{}",
                            w.name,
                            t.label(),
                            e.label(),
                            n * threads_per_core(),
                            r.rows_per_sec,
                            r.rows_per_sec * w.records.record_bytes() / 1e6,
                            r.cpu,
                            r.peak as f64 / 1e6,
                            r.broker,
                            r.harness * 100.0,
                            ceiling_of(w, t).map_or(String::new(), |c| format!(
                                "  of ceiling {:>3.0}%",
                                r.rows_per_sec / c * 100.0
                            )),
                            r.compression.map_or(String::new(), |c| format!("  gzip {c:.1}x"))
                        ),
                        Err(why) => println!(
                            "{:<12} {:<6} {:<9} {:>2} threads failed: {why}",
                            w.name,
                            t.label(),
                            e.label(),
                            n * threads_per_core()
                        ),
                    }
                    timed.push(((w, t), e, n, result));
                    results::write(&results::collect(
                        false, &hosts, &engines, &cases, &timed, &refused, &ceilings,
                    ));
                }
            }
        }
    }
    println!("\n{}", table(&cases, &engines, &counts, &timed, &refused, &ceilings));
    results::write(&results::collect(
        true, &hosts, &engines, &cases, &timed, &refused, &ceilings,
    ));
    println!("results: {}", results::path().display());
    let failed = timed.iter().filter(|t| t.3.is_err()).count() + refused.len();
    assert_eq!(
        failed, 0,
        "{failed} rows or checks failed; the table says which and why"
    );
}

fn same(a: Case, b: Case) -> bool {
    a.0.name == b.0.name && a.1 == b.1
}

/// One row for each pipeline, transport, engine and core count: the median of its rounds, and their spread.
fn table(
    cases: &[Case],
    engines: &[Engine],
    counts: &[usize],
    timed: &[(Case, Engine, usize, Result<Timed, String>)],
    refused: &[(Case, Engine, String)],
    ceilings: &[(In, &str, f64)],
) -> String {
    let mut out = String::from(
        "| Pipeline | Transport | Engine | Threads | records/s | Input MB/s | Spread | records/s per thread used | Threads used | \
         Peak memory | Service cores | Harness busy | Of harness ceiling |\n|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n",
    );
    let one_line = |why: &str| why.replace('|', "/").replace('\n', " ");
    for &case in cases {
        let (w, t) = case;
        for &n in counts {
            for &e in engines {
                let head = format!(
                    "| {} | {} | {} | {} |",
                    w.name,
                    t.label(),
                    e.label(),
                    n * threads_per_core()
                );
                if let Some((_, _, why)) = refused.iter().find(|r| same(r.0, case) && r.1 == e) {
                    out.push_str(&format!("{head} check failed: {} | | | | | | | | |\n", one_line(why)));
                    continue;
                }
                let runs: Vec<&Result<Timed, String>> = timed
                    .iter()
                    .filter(|r| same(r.0, case) && r.1 == e && r.2 == n)
                    .map(|r| &r.3)
                    .collect();
                if let Some(Err(why)) = runs.iter().find(|r| r.is_err()) {
                    out.push_str(&format!("{head} failed: {} | | | | | | | | |\n", one_line(why)));
                    continue;
                }
                let mut ok: Vec<&Timed> = runs.iter().filter_map(|r| r.as_ref().ok()).collect();
                if ok.is_empty() {
                    continue;
                }
                ok.sort_by(|a, b| a.rows_per_sec.total_cmp(&b.rows_per_sec));
                let median = ok[ok.len() / 2];
                let spread = (ok[ok.len() - 1].rows_per_sec - ok[0].rows_per_sec) / median.rows_per_sec;
                let broker = if t.kafka() || matches!(t.to, Out::S3 | Out::AzureBlob) || t.from == In::S3Sqs {
                    format!("{:.2}", median.broker)
                } else {
                    String::new()
                };
                // A harness-bound row says so where its speed would be: it is not the engine's.
                let share = ceilings
                    .iter()
                    .find(|c| (c.0, c.1) == (t.from, w.records.name))
                    .map(|c| median.rows_per_sec / c.2);
                let speed = match share {
                    Some(s) if s > HEADROOM => format!("harness-bound, {:.0}", median.rows_per_sec),
                    _ => format!("{:.0}", median.rows_per_sec),
                };
                let share = share.map_or(String::new(), |s| format!("{:.0}%", s * 100.0));
                out.push_str(&format!(
                    "{head} {speed} | {:.0} | {:.0}% | {:.0} | {:.2} | {:.0} MB | {broker} | {:.0}% | {share} |\n",
                    median.rows_per_sec * w.records.record_bytes() / 1e6,
                    spread * 100.0,
                    median.rows_per_sec / median.cpu,
                    median.cpu,
                    median.peak as f64 / 1e6,
                    median.harness * 100.0
                ));
            }
        }
    }
    out
}

/// NiFi takes its flow from its REST API, so the harness builds it there: the transport's consumer, the pipeline's
/// record transform when it has one, and the transport's producer, each as NiFi's documentation tunes it for
/// throughput.
mod nifi {
    use super::*;

    /// The single user NiFi's image starts with, which the API needs a token for. NiFi wants twelve characters.
    pub const PASSWORD: &str = "connector-speed-bench";

    /// How long a processor that supports batching runs each task, committing its flowfiles together: the run
    /// duration NiFi's tuning guidance sets for throughput
    /// (<https://docs.cloudera.com/cfm/2.1.4/nifi-tuning/topics/cfm-tuning-run-duration.html>).
    const BATCHING: Duration = Duration::from_millis(25);

    struct Api {
        base: String,
        token: String,
        agent: ureq::Agent,
        root: String,
        /// Each change made to the flow, one a line, published with the row (`publish`).
        log: PathBuf,
    }

    impl Api {
        fn call(&self, method: &str, path: &str, body: Option<Value>) -> Value {
            let mut request = ureq::http::Request::builder()
                .method(method)
                .uri(format!("{}{path}", self.base))
                .header("authorization", format!("Bearer {}", self.token));
            if method != "GET" {
                let line = json!({"method": method, "path": path, "body": &body}).to_string() + "\n";
                let mut log = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.log)
                    .unwrap();
                std::io::Write::write_all(&mut log, line.as_bytes()).unwrap();
            }
            let body = match body {
                Some(b) => {
                    request = request.header("content-type", "application/json");
                    b.to_string().into_bytes()
                }
                None => Vec::new(),
            };
            let mut response = self
                .agent
                .run(request.body(body).unwrap())
                .unwrap_or_else(|e| panic!("NiFi {method} {path}: {e}"));
            let status = response.status().as_u16();
            let text = response.body_mut().read_to_string().unwrap_or_default();
            assert!((200..300).contains(&status), "NiFi {method} {path}: {status} {text}");
            serde_json::from_str(&text).unwrap_or(Value::Null)
        }

        /// A controller service of `kind`, enabled.
        fn service(&self, kind: &str, properties: Value) -> String {
            let s = self.call(
                "POST",
                &format!("/process-groups/{}/controller-services", self.root),
                Some(json!({"revision": {"version": 0}, "component": {"type": kind, "properties": properties}})),
            );
            let id = s["id"].as_str().unwrap().to_string();
            self.call(
                "PUT",
                &format!("/controller-services/{id}/run-status"),
                Some(json!({"revision": s["revision"], "state": "ENABLED"})),
            );
            id
        }

        /// A processor of `kind`, its relationships in `ended` going nowhere, running `tasks` at once.
        fn processor(&self, kind: &str, properties: Value, ended: &[&str], tasks: usize) -> String {
            self.processor_running(kind, properties, ended, tasks, Duration::ZERO)
        }

        /// A processor as [`Api::processor`] adds one, that keeps each task running for `run` and commits what it
        /// did in that time at once: NiFi's run duration, for a processor that supports batching.
        fn processor_running(
            &self,
            kind: &str,
            properties: Value,
            ended: &[&str],
            tasks: usize,
            run: Duration,
        ) -> String {
            let p = self.call(
                "POST",
                &format!("/process-groups/{}/processors", self.root),
                Some(json!({"revision": {"version": 0}, "component": {
                    "type": kind,
                    "config": {
                        "properties": properties,
                        "autoTerminatedRelationships": ended,
                        "concurrentlySchedulableTaskCount": tasks,
                        "runDurationMillis": run.as_millis(),
                    },
                }})),
            );
            p["id"].as_str().unwrap().to_string()
        }

        fn connect(&self, from: &str, to: &str, relationships: &[&str]) {
            self.call(
                "POST",
                &format!("/process-groups/{}/connections", self.root),
                Some(json!({"revision": {"version": 0}, "component": {
                    "source": {"id": from, "groupId": self.root, "type": "PROCESSOR"},
                    "destination": {"id": to, "groupId": self.root, "type": "PROCESSOR"},
                    "selectedRelationships": relationships,
                }})),
            );
        }
    }

    /// `nifi/nar`'s NAR, built once a run by Maven in its own container, its downloads kept in a volume.
    pub fn nar() -> PathBuf {
        static NAR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
        NAR.get_or_init(|| {
            let dir = repo().join("target/engine-speed/nar");
            let _ = std::fs::remove_dir_all(&dir);
            let copied = Command::new("cp")
                .arg("-r")
                .arg(repo().join("tests/engines/nifi/nar"))
                .arg(&dir)
                .status()
                .unwrap();
            assert!(copied.success(), "could not copy the NAR's sources");
            let owner = {
                use std::os::unix::fs::MetadataExt;
                let sources = std::fs::metadata(&dir).unwrap();
                format!("{}:{}", sources.uid(), sources.gid())
            };
            let built = Command::new("docker")
                .args([
                    "run",
                    "--rm",
                    "--network",
                    "host",
                    "-v",
                    "smeltr-engine-speed-m2:/root/.m2",
                    "-v",
                ])
                .arg(format!("{}:/nar", dir.display()))
                .args(["-w", "/nar", "maven:3.9.11-eclipse-temurin-21", "sh", "-c"])
                // Leaves the build owned by whoever runs the harness, so the next run can clear it.
                .arg(format!("mvn -q -B package && chown -R {owner} /nar"))
                .status()
                .unwrap();
            assert!(built.success(), "Maven could not build the NAR");
            dir.join("nar/target/bench-nar-1.0.nar")
        })
        .clone()
    }

    /// Builds `w`'s flow between `ends` in the NiFi whose API is on `api_port`, and starts it.
    pub fn build(
        container: &Container,
        run: &str,
        api_port: u16,
        ends: &Ends,
        w: &Workload,
        cores: usize,
        engine: Engine,
    ) {
        // NiFi's certificate is its own, for `localhost` and its host's name.
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .provider(ureq::tls::TlsProvider::Rustls)
                    .disable_verification(true)
                    .build(),
            )
            .build()
            .into();
        // Reached by a name its certificate holds: NiFi refuses a connection to any other name.
        let host = engine_host().map_or("localhost".into(), |h| {
            let name = docker(Some(&h))
                .args(["info", "--format", "{{.Name}}"])
                .output()
                .unwrap();
            String::from_utf8(name.stdout).unwrap().trim().to_string()
        });
        let base = format!("https://{host}:{api_port}/nifi-api");
        let deadline = Instant::now() + PATIENCE;
        let token = loop {
            container.check(run);
            assert!(Instant::now() < deadline, "{run}: NiFi never served its API");
            let request = ureq::http::Request::builder()
                .method("POST")
                .uri(format!("{base}/access/token"))
                .header("content-type", "application/x-www-form-urlencoded")
                .body(format!("username=bench&password={PASSWORD}").into_bytes())
                .unwrap();
            if let Ok(mut r) = agent.run(request)
                && r.status().is_success()
            {
                break r.body_mut().read_to_string().unwrap();
            }
            std::thread::sleep(Duration::from_secs(1));
        };
        let mut api = Api {
            base,
            token,
            agent,
            root: String::new(),
            log: repo().join("target/engine-speed").join(run).join("nifi-flow.jsonl"),
        };
        api.root = api.call("GET", "/flow/process-groups/root", None)["processGroupFlow"]["id"]
            .as_str()
            .unwrap()
            .to_string();
        // Four threads a core, the most the administration guide advises: the producer waits on its destination.
        let config = api.call("GET", "/controller/config", None);
        api.call(
            "PUT",
            "/controller/config",
            Some(json!({"revision": config["revision"], "component": {"maxTimerDrivenThreadCount": 4 * cores}})),
        );
        // A flowfile holds many records, a line each, as a request body does.
        let (consume, produce) = match (&ends.take, &ends.give) {
            (
                Take::Listen { port, from: In::Http },
                Give::Sink {
                    url: sink,
                    to: Out::Http,
                },
            ) => (
                api.processor(
                    "org.apache.nifi.processors.standard.ListenHTTP",
                    json!({"Listening Port": port.to_string(), "Base Path": "in"}),
                    &[],
                    1,
                ),
                // A producer spends its task waiting on the answer, so it runs more than the cores: eight tasks a
                // hyperthread, past which it took no more on one core.
                api.processor_running(
                    "org.apache.nifi.processors.standard.InvokeHTTP",
                    json!({"HTTP Method": "POST", "HTTP URL": sink, "Request Content-Encoding": "GZIP"}),
                    &["Original", "Response"],
                    8 * cores,
                    BATCHING,
                ),
            ),
            (
                Take::Kafka {
                    brokers,
                    topic: from,
                    group,
                },
                Give::Kafka { topic: to, .. },
            ) => {
                // Its producer batches at the Kafka client's defaults: NiFi refuses any producer setting here, because it
                // cannot load the client's ProducerConfig to validate one.
                let kafka = api.service(
                    "org.apache.nifi.kafka.service.Kafka3ConnectionService",
                    json!({"bootstrap.servers": brokers, "security.protocol": "PLAINTEXT"}),
                );
                (
                    api.processor(
                        "org.apache.nifi.kafka.processors.ConsumeKafka",
                        json!({"Kafka Connection Service": kafka, "Group ID": group, "Topics": from,
                               "auto.offset.reset": "earliest", "Processing Strategy": "DEMARCATOR",
                               "Message Demarcator": "\n"}),
                        &[],
                        cores,
                    ),
                    // Without transactions, as the other engines produce.
                    api.processor(
                        "org.apache.nifi.kafka.processors.PublishKafka",
                        json!({"Kafka Connection Service": kafka, "Topic Name": to, "Message Demarcator": "\n",
                               "Transactions Enabled": "false", "compression.type": "zstd"}),
                        &["success"],
                        2 * cores,
                    ),
                )
            }
            _ => panic!("NiFi runs HTTP and Kafka alone"),
        };
        // What the producer could not deliver it tries again, as the other engines retry, rather than lose it.
        let failed: &[&str] = match ends.give {
            Give::Sink { .. } => &["Retry", "No Retry", "Failure"],
            Give::Kafka { .. } => &["failure"],
            Give::Store(_) => unreachable!("NiFi runs HTTP and Kafka alone"),
        };
        api.connect(&produce, &produce, failed);
        // A schema read once beats inferring one from each flowfile, as the record readers' documentation says. It
        // names only the fields the mapping reads: the rest leave at the reader.
        let records = |api: &Api| {
            let schema = Engine::Nifi.pipeline(w, "avsc").expect("the records' schema");
            let reader = api.service(
                "org.apache.nifi.json.JsonTreeReader",
                json!({"Schema Access Strategy": "schema-text-property", "Schema Text": schema}),
            );
            let writer = api.service(
                "org.apache.nifi.json.JsonRecordSetWriter",
                json!({"Schema Write Strategy": "no-schema", "Output Grouping": "output-oneline",
                       "Suppress Null Values": "always-suppress"}),
            );
            (reader, writer)
        };
        let transform = match engine {
            Engine::NifiGroovy => {
                let script = Engine::Nifi.pipeline(w, "groovy").expect("the Groovy row's script");
                let (reader, writer) = records(&api);
                Some(api.processor(
                    "org.apache.nifi.processors.script.ScriptedTransformRecord",
                    json!({"Record Reader": reader, "Record Writer": writer, "Script Engine": "Groovy",
                           "Script Body": script}),
                    &["failure"],
                    cores,
                ))
            }
            // The same mapping, in `nifi/nar`'s processor that `nifi/{pipeline}.json` names, with its properties.
            // One that reads records takes them through the reader and writer over the pipeline's schema.
            _ => Engine::Nifi.pipeline(w, "json").map(|p| {
                let p: Value = serde_json::from_str(&p).expect("a NiFi processor in JSON");
                let mut properties = p["properties"].clone();
                if p["records"] == true {
                    let (reader, writer) = records(&api);
                    properties["Record Reader"] = json!(reader);
                    properties["Record Writer"] = json!(writer);
                }
                api.processor_running(
                    p["type"].as_str().expect("a processor type"),
                    properties,
                    &["failure"],
                    cores,
                    BATCHING,
                )
            }),
        };
        match transform {
            Some(transform) => {
                api.connect(&consume, &transform, &["success"]);
                api.connect(&transform, &produce, &["success"]);
            }
            None => api.connect(&consume, &produce, &["success"]),
        }
        let root = api.root.clone();
        api.call(
            "PUT",
            &format!("/flow/process-groups/{root}"),
            Some(json!({"id": root, "state": "RUNNING"})),
        );
    }
}

/// A stand-in for Entra ID's token endpoint, which hands every client secret the same token: in plain HTTP on
/// loopback for smeltr, and in HTTPS under a certificate of its own for Vector, whose Azure client signs in over
/// nothing else. Each engine signs in once a run, so neither leg sets its speed.
pub mod entra {
    use super::*;
    use std::io::Write;
    use std::sync::OnceLock;

    pub const TENANT: &str = "bench";
    pub const CLIENT: &str = "bench";
    pub const SECRET: &str = "bench";
    pub const RULE: &str = "dcr-00000000000000000000000000000000";
    pub const STREAM: &str = "Custom-Bench";

    pub struct Entra {
        plain: u16,
        tls: u16,
        /// The certificate it serves HTTPS under, for a client to trust.
        pub certificate: PathBuf,
    }

    impl Entra {
        /// The one stand-in, started on first use.
        pub fn get() -> &'static Entra {
            static ENTRA: OnceLock<Entra> = OnceLock::new();
            ENTRA.get_or_init(Entra::start)
        }

        fn start() -> Entra {
            let signed = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
            let certificate = std::env::temp_dir().join(format!("engine-speed-entra-{}.pem", std::process::id()));
            std::fs::write(&certificate, signed.cert.pem()).unwrap();
            let config = Arc::new(
                rustls::ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(
                        vec![signed.cert.der().clone()],
                        rustls::pki_types::PrivateKeyDer::Pkcs8(signed.signing_key.serialize_der().into()),
                    )
                    .unwrap(),
            );
            let plain = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let tls = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let ports = (plain.local_addr().unwrap().port(), tls.local_addr().unwrap().port());
            std::thread::spawn(move || {
                for stream in plain.incoming().flatten() {
                    std::thread::spawn(move || answer(stream));
                }
            });
            std::thread::spawn(move || {
                for stream in tls.incoming().flatten() {
                    let connection = rustls::ServerConnection::new(config.clone()).unwrap();
                    std::thread::spawn(move || answer(rustls::StreamOwned::new(connection, stream)));
                }
            });
            Entra {
                plain: ports.0,
                tls: ports.1,
                certificate,
            }
        }

        pub fn plain(&self) -> String {
            format!("http://127.0.0.1:{}", self.plain)
        }

        pub fn tls(&self) -> String {
            format!("https://localhost:{}", self.tls)
        }
    }

    /// Reads each request on `stream` and answers it with a token good for an hour.
    fn answer(stream: impl Read + Write) {
        let mut stream = std::io::BufReader::new(stream);
        let body = json!({"token_type": "Bearer", "expires_in": 3600, "ext_expires_in": 3600, "access_token": "bench"})
            .to_string();
        loop {
            let mut length = 0;
            loop {
                let mut line = String::new();
                if std::io::BufRead::read_line(&mut stream, &mut line).unwrap_or(0) == 0 {
                    return;
                }
                let lower = line.to_ascii_lowercase();
                if let Some(n) = lower.strip_prefix("content-length:") {
                    length = n.trim().parse().unwrap_or(0);
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut form = vec![0; length];
            if stream.read_exact(&mut form).is_err() {
                return;
            }
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
            let stream = stream.get_mut();
            if stream.write_all(reply.as_bytes()).and_then(|_| stream.flush()).is_err() {
                return;
            }
        }
    }
}

/// The corpus as gzipped objects of `FILE_ROWS` lines each in LocalStack's S3, and for each run an SQS queue of its
/// own announcing them, as a bucket announces what lands in it. LocalStack, since Vector reaches S3 and SQS at one
/// endpoint.
mod announced {
    use super::*;

    pub struct Objects {
        pub container: Container,
        /// Where an engine reaches S3 and SQS.
        pub url: String,
    }

    const BUCKET: &str = "bench-in";

    impl Objects {
        /// Starts LocalStack on `cpus` and puts `records` in its bucket.
        pub fn start(name: &str, cpus: &[usize], records: Records) -> Objects {
            assert_eq!(CHECK_ROWS % FILE_ROWS, 0, "a check reads whole objects");
            let port = free_port();
            let mut docker = container(None, name, cpus, env_or("ENGINE_BROKER_MEMORY_GB", 8));
            // A temporary file for each upload in flight: Docker's default of 1024 refuses puts.
            docker
                .args(["--ulimit", "nofile=16384:16384"])
                .args(["-e", "SERVICES=s3,sqs", "-e", "SQS_ENDPOINT_STRATEGY=off"])
                .args(["-e", &format!("GATEWAY_LISTEN=127.0.0.1:{port}")])
                .args(["-e", &format!("LOCALSTACK_HOST=127.0.0.1:{port}")])
                .arg("localstack/localstack:4.9");
            let objects = Objects {
                container: Container::run(docker, "the objects", None),
                url: format!("http://127.0.0.1:{port}"),
            };
            let deadline = Instant::now() + PATIENCE;
            while stores::fetch("PUT", &format!("{}/{BUCKET}", objects.url), &[], Vec::new()).is_none() {
                objects.container.check("the objects");
                assert!(Instant::now() < deadline, "LocalStack never made its bucket");
                std::thread::sleep(Duration::from_millis(500));
            }
            // On one thread for each hardware thread, since making and compressing the records is most of the work.
            let files = (FINITE * rows()).div_ceil(FILE_ROWS);
            let cpus = every_cpu();
            let writers = cpus.len() as u64;
            std::thread::scope(|scope| {
                for writer in 0..writers {
                    let (objects, cpus) = (&objects, &cpus);
                    scope.spawn(move || {
                        set_affinity(0, cpus);
                        for f in (writer..files).step_by(usize::try_from(writers).expect("a count of threads fits")) {
                            let lines: String = (f * FILE_ROWS..(f + 1) * FILE_ROWS)
                                .map(|i| (records.line)(i) + "\n")
                                .collect();
                            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                            std::io::Write::write_all(&mut gz, lines.as_bytes()).unwrap();
                            let url = format!("{}/{BUCKET}/{}", objects.url, key(f));
                            stores::fetch("PUT", &url, &[], gz.finish().unwrap()).expect("LocalStack takes the corpus");
                        }
                    });
                }
            });
            objects
        }

        /// A queue named for `run`, announcing the objects of the first `rows` records; its URL.
        pub fn announce(&self, run: &str, rows: u64) -> String {
            let created = self.sqs("CreateQueue", json!({"QueueName": run}));
            let queue = created["QueueUrl"]
                .as_str()
                .expect("CreateQueue answers its URL")
                .to_string();
            let objects: Vec<u64> = (0..rows.div_ceil(FILE_ROWS)).collect();
            for ten in objects.chunks(10) {
                let entries: Vec<Value> = ten
                    .iter()
                    .map(|&f| {
                        let event = json!({"Records": [{"eventVersion": "2.1", "eventSource": "aws:s3",
                            "awsRegion": "us-east-1", "eventTime": "2026-11-21T00:00:00.000Z",
                            "eventName": "ObjectCreated:Put",
                            "s3": {"s3SchemaVersion": "1.0",
                                   "bucket": {"name": BUCKET, "arn": format!("arn:aws:s3:::{BUCKET}")},
                                   "object": {"key": key(f), "sequencer": format!("{f:016X}")}}}]});
                        json!({"Id": f.to_string(), "MessageBody": event.to_string()})
                    })
                    .collect();
                let sent = self.sqs("SendMessageBatch", json!({"QueueUrl": queue, "Entries": entries}));
                assert!(
                    sent.get("Failed")
                        .is_none_or(|f| f.as_array().is_some_and(Vec::is_empty)),
                    "{sent}"
                );
            }
            queue
        }

        /// The most records a second LocalStack hands out as an engine asks: a stand-in for one on the `apart` cores
        /// that takes the announcements of its own queue, fetches each object and deletes the announcement, eight at a
        /// time for each of its hyperthreads, and does nothing with what it fetched.
        pub fn ceiling(&self, apart: &[usize], rest: &[usize]) -> f64 {
            let queue = self.announce("engine-speed-ceiling", FINITE * rows());
            let (fetched, stop) = (
                Arc::new(AtomicU64::new(0)),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
            );
            // Its threads keep the cores of the thread that starts them.
            set_affinity(0, apart);
            let rate = std::thread::scope(|scope| {
                for _ in 0..apart.len() * 8 {
                    let (queue, fetched, stop) = (&queue, &fetched, &stop);
                    scope.spawn(move || {
                        while !stop.load(Ordering::Relaxed) {
                            let got = self.sqs(
                                "ReceiveMessage",
                                json!({"QueueUrl": queue, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 1}),
                            );
                            let mut done = Vec::new();
                            for m in got["Messages"].as_array().into_iter().flatten() {
                                let event: Value = serde_json::from_str(m["Body"].as_str().unwrap_or("{}")).unwrap();
                                let key = event["Records"][0]["s3"]["object"]["key"].as_str().unwrap_or_default();
                                if stores::fetch("GET", &format!("{}/{BUCKET}/{key}", self.url), &[], Vec::new())
                                    .is_some()
                                {
                                    fetched.fetch_add(FILE_ROWS, Ordering::Relaxed);
                                }
                                done.push(json!({"Id": done.len().to_string(), "ReceiptHandle": m["ReceiptHandle"]}));
                            }
                            if !done.is_empty() {
                                self.sqs("DeleteMessageBatch", json!({"QueueUrl": queue, "Entries": done}));
                            }
                        }
                    });
                }
                set_affinity(0, rest);
                let (rate, _) = window(|| fetched.load(Ordering::Relaxed), u64::MAX, rest);
                stop.store(true, Ordering::Relaxed);
                rate
            });
            // Once every reader is done with it.
            self.sqs("DeleteQueue", json!({"QueueUrl": queue}));
            rate
        }

        fn sqs(&self, action: &str, body: Value) -> Value {
            let target = format!("AmazonSQS.{action}");
            let headers = [
                ("x-amz-target", target.as_str()),
                ("content-type", "application/x-amz-json-1.0"),
            ];
            let answer = stores::fetch("POST", &self.url, &headers, body.to_string().into_bytes())
                .unwrap_or_else(|| panic!("SQS answers {action}"));
            serde_json::from_slice(&answer).unwrap()
        }
    }

    fn key(f: u64) -> String {
        format!("{f:06}.ndjson.gz")
    }
}

/// The object stores the harness starts for a run, each on the harness's cores, keeping what it is given in memory,
/// and how the harness reads back what an engine wrote there.
mod stores {
    use super::*;

    pub struct Store {
        pub container: Container,
        pub to: Out,
        /// Where an engine reaches it: an S3 endpoint, or an Azure account's address.
        pub url: String,
        /// The bucket, or the container, the engine writes to.
        pub bucket: String,
        /// The objects counted, and the records in them.
        counted: std::sync::Mutex<(std::collections::HashSet<String>, u64)>,
        /// The bytes of the objects counted, as stored and once decompressed.
        gzipped: [AtomicU64; 2],
    }

    /// Azure's account in its emulator.
    pub const ACCOUNT: &str = "devstoreaccount1";

    impl Store {
        /// Starts `to`'s store for `run` on `cpus`, and makes its bucket.
        pub fn start(to: Out, run: &str, cpus: &[usize]) -> Store {
            let port = free_port();
            let mut docker = container(
                None,
                &format!("{run}-store"),
                cpus,
                env_or("ENGINE_BROKER_MEMORY_GB", 8),
            );
            let url = match to {
                // SeaweedFS serves S3 from every core it has, where LocalStack serves it from about one. With no
                // identities configured it takes any request, signed or not.
                Out::S3 => {
                    // Its master, volume and filer take ports of their own, and gRPC ports 10000 above each.
                    let low = || loop {
                        let p = free_port();
                        if p < 55_000 {
                            break p;
                        }
                    };
                    let port = low();
                    docker.args(["--tmpfs", "/data"]).args([
                        "chrislusf/seaweedfs:4.52",
                        "server",
                        "-s3",
                        "-dir=/data",
                        "-ip=127.0.0.1",
                        "-ip.bind=127.0.0.1",
                    ]);
                    docker.arg(format!("-s3.port={port}"));
                    for flag in ["-master.port", "-volume.port", "-filer.port"] {
                        docker.arg(format!("{flag}={}", low()));
                    }
                    format!("http://127.0.0.1:{port}")
                }
                Out::AzureBlob => {
                    docker.args([
                        "mcr.microsoft.com/azure-storage/azurite:3.35.0",
                        "azurite-blob",
                        "--blobHost",
                        "127.0.0.1",
                        "--blobPort",
                        &port.to_string(),
                        "--inMemoryPersistence",
                        "--skipApiVersionCheck",
                    ]);
                    format!("http://127.0.0.1:{port}/{ACCOUNT}")
                }
                _ => unreachable!("{to:?} is no store"),
            };
            let store = Store {
                container: Container::run(docker, &format!("{run}: the store"), None),
                to,
                url,
                bucket: "bench".into(),
                counted: Default::default(),
                gzipped: Default::default(),
            };
            let deadline = Instant::now() + PATIENCE;
            loop {
                store.container.check("the store");
                let made = match to {
                    Out::S3 => fetch("PUT", &format!("{}/{}", store.url, store.bucket), &[], Vec::new()),
                    _ => fetch(
                        "PUT",
                        &format!("{}/{}?restype=container&{}", store.url, store.bucket, azure::SAS),
                        &[],
                        Vec::new(),
                    ),
                };
                if made.is_some() {
                    break;
                }
                assert!(Instant::now() < deadline, "{run}: the store never made its bucket");
                std::thread::sleep(Duration::from_millis(500));
            }
            store
        }

        /// Every object's name.
        fn names(&self) -> Vec<String> {
            let mut names = Vec::new();
            let mut next = String::new();
            loop {
                let page = match self.to {
                    Out::S3 => {
                        let token = if next.is_empty() {
                            String::new()
                        } else {
                            format!("&continuation-token={}", encode(&next))
                        };
                        fetch(
                            "GET",
                            &format!("{}/{}?list-type=2{token}", self.url, self.bucket),
                            &[],
                            Vec::new(),
                        )
                    }
                    _ => fetch(
                        "GET",
                        &format!(
                            "{}/{}?restype=container&comp=list&marker={}&{}",
                            self.url,
                            self.bucket,
                            encode(&next),
                            azure::SAS
                        ),
                        &[],
                        Vec::new(),
                    ),
                }
                .expect("the store lists its objects");
                let page = String::from_utf8_lossy(&page).into_owned();
                next = match self.to {
                    Out::S3 => {
                        names.extend(tags(&page, "Key"));
                        tags(&page, "NextContinuationToken")
                            .into_iter()
                            .next()
                            .unwrap_or_default()
                    }
                    _ => {
                        names.extend(tags(&page, "Name"));
                        tags(&page, "NextMarker").into_iter().next().unwrap_or_default()
                    }
                };
                if next.is_empty() {
                    return names;
                }
            }
        }

        /// Object `name`'s lines once decompressed, and its bytes as stored. Every engine gzips what it writes to the
        /// store, at its default level.
        fn lines(&self, name: &str) -> (Vec<u8>, usize) {
            let url = match self.to {
                Out::S3 => format!("{}/{}/{name}", self.url, self.bucket),
                _ => format!("{}/{}/{name}?{}", self.url, self.bucket, azure::SAS),
            };
            let (body, _) =
                fetched("GET", &url, &[], Vec::new()).unwrap_or_else(|| panic!("the store does not give {name}"));
            assert!(body.starts_with(&[0x1f, 0x8b]), "{name} is not gzipped");
            let mut lines = Vec::new();
            flate2::read::MultiGzDecoder::new(body.as_slice())
                .read_to_end(&mut lines)
                .expect("gzip");
            (lines, body.len())
        }

        /// Records in the objects written so far: each object is read once, when it is first listed.
        pub fn count(&self) -> u64 {
            let names = self.names();
            let mut counted = self.counted.lock().unwrap();
            for name in names {
                if !counted.0.contains(&name) {
                    let (lines, stored) = self.lines(&name);
                    self.gzipped[0].fetch_add(stored as u64, Ordering::Relaxed);
                    self.gzipped[1].fetch_add(lines.len() as u64, Ordering::Relaxed);
                    counted.1 += lines.iter().filter(|&&b| b == b'\n').count() as u64;
                    counted.0.insert(name);
                }
            }
            counted.1
        }

        /// How many times smaller gzip made the objects counted, or `None` before any object was counted.
        pub fn compression(&self) -> Option<f64> {
            let [stored, plain] = &self.gzipped;
            let stored = stored.load(Ordering::Relaxed);
            (stored > 0).then(|| plain.load(Ordering::Relaxed) as f64 / stored as f64)
        }

        /// Every record written, each line read as JSON, or as its text where it is not.
        pub fn read(&self) -> Vec<Value> {
            let mut docs = Vec::new();
            for name in self.names() {
                let (lines, _) = self.lines(&name);
                docs.extend(lines.split(|&b| b == b'\n').filter(|l| !l.is_empty()).map(|l| {
                    serde_json::from_slice(l).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(l).into_owned()))
                }));
            }
            docs
        }
    }

    /// The text of each `<tag>` in `xml`.
    fn tags(xml: &str, tag: &str) -> Vec<String> {
        let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
        xml.split(&open)
            .skip(1)
            .filter_map(|s| s.split_once(&close).map(|(t, _)| t.replace("&amp;", "&")))
            .collect()
    }

    fn encode(s: &str) -> String {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
                _ => format!("%{b:02X}"),
            })
            .collect()
    }

    /// The body of a request that succeeded, or `None`.
    pub fn fetch(method: &str, url: &str, headers: &[(&str, &str)], body: Vec<u8>) -> Option<Vec<u8>> {
        fetched(method, url, headers, body).map(|f| f.0)
    }

    fn fetched(method: &str, url: &str, headers: &[(&str, &str)], body: Vec<u8>) -> Option<(Vec<u8>, bool)> {
        // reqwest, built without its decompression, leaves a gzipped body and its header as they came.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let client = reqwest::Client::builder().timeout(PATIENCE).build().unwrap();
            let mut request = client.request(method.parse().unwrap(), url).body(body);
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            let response = request.send().await.ok()?;
            let ok = response.status().is_success() || response.status().as_u16() == 409;
            let gzipped = response.headers().get("content-encoding").is_some_and(|e| e == "gzip");
            let body = response.bytes().await.ok()?.to_vec();
            ok.then_some((body, gzipped))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Logstash's heap is half its container's memory, and no more than the 8 GB Elastic advises; NiFi's is half its
    /// container's memory.
    #[test]
    fn a_jvm_engine_has_half_its_container_and_logstash_no_more_than_8_gb() {
        assert_eq!(Engine::Logstash.heap(LEAST_MEMORY_GB), "4096m");
        assert_eq!(Engine::Logstash.heap(32), "8192m");
        assert_eq!(Engine::Nifi.heap(32), "16384m");
    }

    /// The sink gives each HEC request an `ackId`, and says every id it is asked about is indexed.
    #[test]
    fn the_sink_acknowledges_each_hec_request_as_indexed() {
        let id = |answer: &str| {
            serde_json::from_str::<Value>(answer).unwrap()["ackId"]
                .as_u64()
                .expect("an ackId")
        };
        let (docs, first) = Sink::take("/services/collector/event", br#"{"event":"a"}{"event":"b"}"#);
        assert_eq!(docs.len(), 2);
        let (_, second) = Sink::take("/services/collector/event", br#"{"event":"c"}"#);
        let (first, second) = (id(&first), id(&second));
        assert_ne!(first, second);
        let asked = format!(r#"{{"acks":[{first},{second}]}}"#);
        let (docs, acks) = Sink::take("/services/collector/ack", asked.as_bytes());
        assert!(docs.is_empty());
        assert_eq!(
            serde_json::from_str::<Value>(&acks).unwrap(),
            json!({"acks": {first.to_string(): true, second.to_string(): true}})
        );
    }

    /// The sink measures how much smaller gzip made the requests that came gzipped, and measures nothing when none came
    /// gzipped.
    #[test]
    fn the_sink_measures_the_gzip_ratio_of_what_it_takes() {
        let sink = Sink::start();
        let url = format!("http://{}:{}/", harness_address(), sink.port);
        assert!(stores::fetch("POST", &url, &[], b"{}\n".to_vec()).is_some());
        assert_eq!(sink.compression(), None);
        let plain = "{\"n\":1}\n".repeat(10_000);
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut gz, plain.as_bytes()).unwrap();
        let gzipped = gz.finish().unwrap();
        let ratio = plain.len() as f64 / gzipped.len() as f64;
        assert!(stores::fetch("POST", &url, &[("content-encoding", "gzip")], gzipped).is_some());
        assert_eq!(sink.compression(), Some(ratio));
    }

    /// A run times `TIMED_SECS` of what the engine's last run of its case made, scaled to its cores, and the first
    /// `FIRST_ROWS`; a run from S3 times at most `rows()`.
    #[test]
    fn a_row_times_what_its_engine_made_in_timed_secs_at_its_last_row() {
        let (one, other) = ((&WORKLOADS[0], TRANSPORTS[0]), (&WORKLOADS[1], TRANSPORTS[0]));
        let at = |speed: f64| Timed {
            rows_per_sec: speed,
            cpu: 0.0,
            peak: 0,
            broker: 0.0,
            harness: 0.0,
            documents: 0,
            seconds: 0.0,
            warmed: true,
            swung: None,
            delivered: 0,
            compression: None,
        };
        let first = FIRST_ROWS;
        assert_eq!(rows_for(&[], one, Engine::Smeltr, 2), first);
        let slow = 1_000.0;
        let timed = vec![
            (one, Engine::Logstash, 2, Ok(at(slow))),
            (one, Engine::Smeltr, 2, Err("failed".into())),
            (other, Engine::Logstash, 2, Ok(at(slow * 10.0))),
        ];
        assert_eq!(
            rows_for(&timed, one, Engine::Logstash, 4),
            (slow * 2.0 * TIMED_SECS) as u64
        );
        assert_eq!(rows_for(&timed, one, Engine::Smeltr, 4), first);
        let fast = rows() as f64; // records a second
        let s3 = *TRANSPORTS.iter().find(|t| t.from == In::S3Sqs).unwrap();
        let timed = vec![
            (one, Engine::Smeltr, 2, Ok(at(fast))),
            ((one.0, s3), Engine::Smeltr, 2, Ok(at(fast))),
        ];
        assert_eq!(rows_for(&timed, one, Engine::Smeltr, 2), (fast * TIMED_SECS) as u64);
        assert_eq!(rows_for(&timed, (one.0, s3), Engine::Smeltr, 2), rows());
    }

    /// A timed run swung when one slice is past `SLICE_WITHIN` of the median slice, whether it stalled, climbed or
    /// jumped; such a run is invalid and is not run again.
    #[test]
    fn a_run_with_a_slice_past_slice_within_of_the_median_is_invalid() {
        assert_eq!(swung(&[1_000.0, 1_100.0, 900.0, 1_050.0]), None);
        assert_eq!(
            swung(&[1_000.0, 30.0, 1_020.0]),
            Some(Swung {
                slice: 2,
                speed: 30.0,
                median: 1_000.0
            })
        );
        assert_eq!(swung(&[900.0, 1_000.0, 1_280.0]).map(|s| s.slice), Some(3));
        assert_eq!(swung(&[]), None);
        assert_eq!(swung(&[0.0, 0.0, 0.0]), None);
        let run = Timed {
            rows_per_sec: 1_000.0,
            documents: 30_000,
            seconds: 30.0,
            swung: swung(&[1_000.0, 30.0, 1_020.0]),
            ..Default::default()
        };
        // Not warmed, which alone would run it again.
        assert_eq!(
            again(&run, (&WORKLOADS[0], TRANSPORTS[0]), 1_000),
            None,
            "a run that swung is not run again"
        );
        let why = counted("r", Ok(run)).unwrap_err();
        assert!(
            why.contains("r is invalid: its timed slice 2 ran at 30 records/s"),
            "{why}"
        );
    }

    /// Speeds are steady when each of the last `STEADY_WINDOWS` is within `STEADY_WITHIN` of the first of them and the
    /// last within `STEADY_CLIMB` of it; fewer speeds than that, or a first speed of zero, are never steady.
    #[test]
    fn an_engine_is_warm_once_its_last_windows_deliver_within_steady_within_of_the_first() {
        assert!(steady(&[5_000.0, 10_000.0, 10_400.0, 10_100.0]));
        assert!(!steady(&[10_000.0, 10_400.0]));
        assert!(!steady(&[7_900.0, 8_000.0, 9_000.0]));
        assert!(!steady(&[46_900.0, 48_400.0, 49_100.0]));
        assert!(!steady(&[0.0, 0.0, 0.0]));
    }

    /// A run whose input ran short before its engine's speed was steady runs again, however long it was timed, on
    /// enough records to warm for `MOST_WARM_SECS` at the speed it timed, and on at least `AGAIN_UNSTEADY` times its
    /// records; one reading from S3 is not given more records than the bucket holds.
    #[test]
    fn a_run_whose_input_ran_short_while_it_warmed_runs_again_on_more() {
        let one = (&WORKLOADS[0], TRANSPORTS[0]);
        let s3 = (&WORKLOADS[0], *TRANSPORTS.iter().find(|t| t.from == In::S3Sqs).unwrap());
        let unsteady = Timed {
            rows_per_sec: 10_000.0,
            documents: 300_000,
            seconds: 30.0,
            ..Default::default()
        };
        let warm = (10_000.0 * MOST_WARM_SECS as f64 / (FINITE - 1) as f64) as u64;
        assert_eq!(again(&unsteady, one, 300_000), Some(warm));
        assert_eq!(again(&unsteady, one, warm), Some(warm * AGAIN_UNSTEADY));
        assert_eq!(again(&unsteady, s3, rows()), None);
        assert_eq!(
            again(
                &Timed {
                    warmed: true,
                    ..unsteady
                },
                one,
                300_000
            ),
            None
        );
    }

    /// A run timed for less than `SHORT_SECS` runs again on `TIMED_SECS` of its own speed; one timed long enough, or
    /// one from S3 that already took all the bucket holds, does not.
    #[test]
    fn a_row_timed_too_briefly_runs_again_on_its_own_speed() {
        let one = (&WORKLOADS[0], TRANSPORTS[0]);
        let s3 = (&WORKLOADS[0], *TRANSPORTS.iter().find(|t| t.from == In::S3Sqs).unwrap());
        let ran = |speed: f64, seconds: f64| Timed {
            rows_per_sec: speed,
            cpu: 0.0,
            peak: 0,
            broker: 0.0,
            harness: 0.0,
            documents: (speed * seconds) as u64,
            seconds,
            warmed: true,
            swung: None,
            delivered: 0,
            compression: None,
        };
        let fast = 500_000.0;
        assert_eq!(
            again(&ran(fast, 2.0), one, FIRST_ROWS),
            Some((fast * TIMED_SECS) as u64)
        );
        assert_eq!(again(&ran(fast, SHORT_SECS), one, FIRST_ROWS), None);
        // A run whose engine delivered every record while it warmed timed none, and runs again on more records.
        let untimed = Timed {
            documents: 0,
            ..ran(0.0, 0.1)
        };
        assert_eq!(again(&untimed, one, FIRST_ROWS), Some(FIRST_ROWS * AGAIN_GROWS));
        // A run whose engine delivered most records while it warmed timed a speed that gives no more records than it
        // had, and is repeated on more records too.
        let drained = Timed {
            documents: 1_030,
            ..ran(15_900.0, 0.065)
        };
        assert_eq!(again(&drained, one, 536_000), Some(536_000 * AGAIN_GROWS));
        assert_eq!(again(&untimed, s3, rows()), None);
        let why = counted("es-test-untimed", Ok(untimed)).expect_err("a run that timed no records fails");
        assert!(why.starts_with("es-test-untimed timed no records"), "{why}");
        assert!(counted("es-test-timed", Ok(ran(fast, 2.0))).is_ok());
        assert_eq!(again(&ran(fast, 2.0), s3, rows()), None);
    }

    /// A run from Kafka adds the records the input topic lacks of those it reads, and output for every record it reads;
    /// a run from elsewhere adds output for its warm-up and its rows; a run to elsewhere adds no output.
    #[test]
    fn a_run_adds_its_seeded_input_and_its_kafka_output_to_the_brokers() {
        let over = |from, to| Transport { from, to };
        let (few, finite, warmed) = (1_000, FINITE as f64, 1.0 + MOST_WARM_SECS as f64 / TIMED_SECS);
        let (empty, half, full) = (0, FINITE * few / 2, FINITE * few);
        assert_eq!(
            adds(over(In::Kafka, Out::Kafka), few, empty, 0.5),
            finite + finite * 0.5
        );
        assert_eq!(
            adds(over(In::Kafka, Out::Kafka), few, half, 0.5),
            finite / 2.0 + finite * 0.5
        );
        assert_eq!(adds(over(In::Kafka, Out::Kafka), few, full, 0.5), finite * 0.5);
        assert_eq!(adds(over(In::Kafka, Out::Http), few, empty, 0.5), finite);
        assert_eq!(adds(over(In::Kafka, Out::Http), few, full, 0.5), 0.0);
        assert_eq!(adds(over(In::Http, Out::Kafka), few, empty, 0.5), warmed * 0.5);
        assert_eq!(adds(over(In::Http, Out::Http), few, empty, 0.5), 0.0);
    }

    /// A host's cores are groups of hyperthreads, as each CPU's siblings list names them, and only CPUs that are online
    /// count.
    #[test]
    fn cores_are_the_online_cpus_grouped_by_their_siblings() {
        let siblings = |n: usize| Some(format!("{},{}", n % 4, n % 4 + 4));
        assert_eq!(
            cores_of("0-7", siblings),
            vec![vec![0, 4], vec![1, 5], vec![2, 6], vec![3, 7]]
        );
        assert_eq!(cores_of("0-3,5", siblings), vec![vec![0], vec![1, 5], vec![2], vec![3]]);
        assert_eq!(
            cores_of("0-1", |_| None),
            vec![vec![0], vec![1]],
            "a CPU with no siblings list is a core"
        );
    }

    /// Counted on many threads, the documents a pipeline makes are those one thread counts, over a range that starts
    /// past 0 and splits unevenly.
    #[test]
    fn the_documents_counted_on_many_threads_are_those_one_thread_counts() {
        let w = WORKLOADS
            .iter()
            .find(|w| w.name == "json_app")
            .expect("the json_app workload");
        let (from, n) = (7, 10_003);
        let one = (from..from + n)
            .map(|i| (w.documents)(&(w.records.line)(i)))
            .sum::<u64>();
        assert!(
            one > 0,
            "the pipeline makes some documents, so the comparison counts something"
        );
        assert_eq!(kept(w, from, n), one);
    }

    #[test]
    fn a_run_removes_the_containers_of_dead_harnesses_on_its_host_only() {
        let mut gone = Command::new("true").spawn().unwrap();
        let dead = gone.id();
        gone.wait().unwrap();
        let start = |name: &str, harness: &str| {
            let mut docker = docker(None);
            docker
                .args([
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--label",
                    &format!("{HARNESS_LABEL}={harness}"),
                ])
                .args(["--entrypoint", "sleep", KAFKA_IMAGE, "600"]);
            Container::run(docker, name, None)
        };
        let id = std::process::id();
        let name = |what: &str| format!("es-test-{what}-{id}");
        let (dead_name, live_name, elsewhere_name) = (name("dead"), name("live"), name("elsewhere"));
        let _dead = start(&dead_name, &format!("{}{dead}", this_host()));
        let _live = start(&live_name, &format!("{}{id}", this_host()));
        let _elsewhere = start(&elsewhere_name, &format!("another-host/{dead}"));
        remove_dead_harnesses();
        let exists = |name: &str| {
            docker(None)
                .args(["inspect", name])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        };
        assert!(!exists(&dead_name), "a dead harness's container was not removed");
        assert!(exists(&live_name), "a live harness's container was removed");
        assert!(
            exists(&elsewhere_name),
            "a container of a harness on another host was removed"
        );
    }

    /// A run whose topics fit the brokers' logs passes, and one whose topics do not fails before it seeds, naming the
    /// run and what it needs.
    #[test]
    fn a_row_whose_topics_overflow_the_brokers_logs_fails_before_it_seeds() {
        let records = Records {
            name: "fits",
            line: |i| format!("{{\"n\":{i},\"pad\":\"{}\"}}", "x".repeat(64)),
            json: true,
        };
        let cpus: Vec<usize> = cores_by_cpu().concat();
        let broker = Broker::start(&format!("es-test-fits-{}", std::process::id()), &cpus);
        let shared = Corpus::Input(rows()).topic(records);
        broker.create(&shared);
        broker.seed(&shared, 0..FINITE * rows(), records);
        broker.fits("es-test-fits-small", records, 1_000, 3.0);
        let overflow = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            broker.fits("es-test-fits-huge", records, u64::MAX / 4, 3.0)
        }))
        .expect_err("no log holds that many records");
        let why = panic_message(&overflow);
        assert!(
            why.starts_with("es-test-fits-huge: the topics of its") && why.contains("free"),
            "{why}"
        );
    }

    #[test]
    fn a_seeded_partition_holds_its_records_in_the_order_of_their_numbers() {
        use rdkafka::Message;
        use rdkafka::consumer::Consumer;
        const ROWS: u64 = 5_000;
        let records = Records {
            name: "seed-order",
            line: |i| i.to_string(),
            json: false,
        };
        let cpus: Vec<usize> = cores_by_cpu().concat();
        let broker = Broker::start(&format!("es-test-seed-{}", std::process::id()), &cpus);
        let topic = "es-test-seed-order";
        broker.create(topic);
        broker.seed(topic, 0..ROWS, records);
        let consumer = broker.consumer();
        let mut assignment = rdkafka::TopicPartitionList::new();
        for p in 0..partitions() {
            assignment
                .add_partition_offset(topic, p, rdkafka::Offset::Beginning)
                .unwrap();
        }
        consumer.assign(&assignment).unwrap();
        let mut read: Vec<Vec<u64>> = vec![Vec::new(); partitions() as usize];
        let mut total = 0;
        crate::harness::wait_until("every seeded record read back", Duration::from_secs(60), || {
            while let Some(Ok(m)) = consumer.poll(Duration::from_millis(100)) {
                let i = std::str::from_utf8(m.payload().unwrap()).unwrap().parse().unwrap();
                read[m.partition() as usize].push(i);
                total += 1;
            }
            total >= ROWS
        });
        for (p, got) in read.iter().enumerate() {
            let want: Vec<u64> = (0..ROWS).filter(|i| i % partitions() as u64 == p as u64).collect();
            assert_eq!(got, &want, "partition {p}");
        }
    }

    /// A group started at the tail of a topic reads exactly its last records to the end, and a tail longer than the
    /// topic adds the records it lacks first.
    #[test]
    fn a_group_started_at_a_tail_reads_the_last_records_of_the_topic() {
        use rdkafka::Message;
        use rdkafka::consumer::Consumer;
        let records = Records {
            name: "tail",
            line: |i| i.to_string(),
            json: false,
        };
        let cpus: Vec<usize> = cores_by_cpu().concat();
        let broker = Broker::start(&format!("es-test-tail-{}", std::process::id()), &cpus);
        let topic = "es-test-tail";
        broker.create(topic);
        broker.seed(topic, 0..1_000, records);
        let read = |group: &str| {
            let consumer: rdkafka::consumer::BaseConsumer = rdkafka::ClientConfig::new()
                .set("bootstrap.servers", &broker.brokers)
                .set("group.id", group)
                .set("enable.auto.commit", "false")
                .set("enable.partition.eof", "true")
                .create()
                .unwrap();
            consumer.subscribe(&[topic]).unwrap();
            let (mut got, mut ended) = (Vec::new(), std::collections::HashSet::new());
            crate::harness::wait_until("every partition read to its end", Duration::from_secs(60), || {
                while let Some(m) = consumer.poll(Duration::from_millis(100)) {
                    match m {
                        Ok(m) => got.push(
                            std::str::from_utf8(m.payload().unwrap())
                                .unwrap()
                                .parse::<u64>()
                                .unwrap(),
                        ),
                        Err(rdkafka::error::KafkaError::PartitionEOF(p)) => {
                            ended.insert(p);
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
                ended.len() == partitions() as usize
            });
            got.sort_unstable();
            got
        };
        assert_eq!(broker.tail(topic, "es-test-tail-short", 300, records), 700);
        assert_eq!(read("es-test-tail-short"), (700..1_000).collect::<Vec<_>>());
        assert_eq!(broker.tail(topic, "es-test-tail-long", 1_500, records), 0);
        assert_eq!(broker.holds(topic), 1_500);
        assert_eq!(read("es-test-tail-long"), (0..1_500).collect::<Vec<_>>());
    }

    /// A null field or an empty object reads as an absent one, at any depth; a null in an array stays, since it holds
    /// a place.
    #[test]
    fn a_null_field_or_an_empty_object_reads_as_an_absent_one() {
        let doc = json!({"a": null, "b": {"c": null, "d": 1}, "e": [null, {"f": null}], "g": {"h": {}}});
        assert_eq!(alike(doc), json!({"b": {"d": 1}, "e": [null, {}]}));
    }

    /// Every engine's way of writing one UTC instant reads alike, to the microsecond.
    #[test]
    fn an_instant_reads_alike_to_the_microsecond() {
        for at in [
            "2026-10-01T00:00:01.963606Z",
            "2026-10-01T00:00:01.963606035Z",
            "2026-10-01T00:00:01.9636060+00:00",
        ] {
            assert_eq!(instant(at), "2026-10-01T00:00:01.963606Z", "{at}");
        }
        assert_eq!(instant("2026-10-01T00:00:01.000000Z"), "2026-10-01T00:00:01Z");
        assert_eq!(instant("2026-10-01T00:00:01+01:00"), "2026-10-01T00:00:01+01:00");
    }

    /// Each workload counts as many documents as its pipeline makes in smeltr, so a timed row waits for them all.
    #[test]
    fn a_workload_counts_the_documents_its_pipeline_makes() {
        const ROWS: u64 = 2_000;
        for w in WORKLOADS.iter().filter(|w| !w.forwards) {
            for (name, contents) in (w.lookups)() {
                crate::reference::lookup_file(name, &contents);
            }
            let steps = (w.steps)().as_array().expect("steps").clone();
            let bundle = crate::reference::bundle(steps, (w.tables)());
            let (run, _) = crate::reference::run(&bundle, w.records.line, ROWS, 500, 0);
            // The run counts what follows its warm-up batch.
            assert_eq!(run.docs, kept(w, ROWS - run.rows, run.rows), "{}", w.name);
        }
    }
}
