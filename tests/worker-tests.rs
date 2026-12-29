//! The control-plane loop end to end: the built binary as leader (TLS, its
//! own authority) and as a worker subprocess -- enrollment, heartbeat, a
//! git-fetched bundle, real Kafka records. Needs `KAFKA_TEST_BROKERS`.

use smeltr::core::id::DestId;
use std::io::BufRead;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use smeltr::io::kafka::KafkaSource;
use smeltr::io::settings::{
    DestinationConfig, DestinationKind, KafkaDestinationConfig, KafkaSourceConfig, StartPosition,
};
use smeltr::io::{Destination, OutgoingRecord, OwnedRecord};
use smeltr::leader::AppState;
use smeltr::leader::api::ungated_router;
use smeltr::leader::registry::Registry;
use smeltr::leader::store::Store;

/// Hands `rows` over as one batch and waits until it is acknowledged.
fn hand(dest: &mut dyn Destination, rows: &[OutgoingRecord<'_>]) {
    let rows: Vec<OwnedRecord> = rows.iter().map(OwnedRecord::from).collect();
    dest.send(0, &rows).unwrap();
    crate::harness::fake::answered(dest, 1).unwrap();
}

/// A destination reports librdkafka's statistics through a handle; these tests do not read them.
fn kafka_metrics() -> smeltr::metrics::MetricsHandle {
    smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "test")
}

use crate::harness::port::{free_loopback, free_port};
use crate::harness::{wait_for, wait_until};
use crate::live;

/// A few heartbeats: long enough for a worker to have acted on what its leader last told it.
const A_FEW_BEATS: Duration = Duration::from_secs(5);

fn live_brokers(test_name: &str) -> Option<String> {
    live::kafka(test_name)
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos}")
}

/// How many leaders may bootstrap at once, as in `gate-tests`: each creates its first account with a
/// deliberately expensive Argon2id hash, and these tests run a worker subprocess alongside every one of them.
/// Enough at the same time and the slowest misses its deadline for no reason but the others.
const CONCURRENT_STARTS: usize = 2;

static STARTS_FREE: smeltr::sync::Mutex<usize> = smeltr::sync::Mutex::new(CONCURRENT_STARTS);
static A_START_FINISHED: smeltr::sync::Condvar = smeltr::sync::Condvar::new();

/// Held while a leader is bootstrapping. Dropping it lets the next one begin.
struct StartPermit;

impl StartPermit {
    fn acquire() -> StartPermit {
        let mut free = STARTS_FREE.lock();
        while *free == 0 {
            free = A_START_FINISHED.wait(free);
        }
        *free -= 1;
        StartPermit
    }
}

impl Drop for StartPermit {
    fn drop(&mut self) {
        *STARTS_FREE.lock() += 1;
        A_START_FINISHED.notify_one();
    }
}

/// Sign in as the administrator the leader bootstrapped itself with, and choose a password, since a session
/// holding one it did not choose may do nothing else. Returns the cookie an operator route takes.
///
/// The one-time password is on the console, which is the only place it is ever written.
fn operator_session(agent: &ureq::Agent, base: &str, console: &Arc<smeltr::sync::Mutex<String>>) -> String {
    install_crypto_provider();
    let _permit = StartPermit::acquire();
    // A minute, as `gate-tests` gives it. Thirty seconds is tight for an Argon2id bootstrap on a machine already
    // running the rest of the suite, and a leader that needs longer than a minute is telling you something.
    let within = Duration::from_secs(60);
    let password = wait_for("the leader to print its one-time password", within, || {
        let said = console.lock().clone();
        let (_, rest) = said.split_once("one-time password:")?;
        Some(rest.lines().next().unwrap().trim().to_string())
    })
    .unwrap_or_else(|late| panic!("{late}:\n{}", console.lock()));

    // The password is printed before the socket is bound -- the console says the leader got that far, not that it
    // is reachable -- so the first request below would race it. A connection is the readiness signal, as it is in
    // `gate-tests`.
    let address = base.trim_start_matches("http://").trim_start_matches("https://");
    wait_until("the leader to listen after printing its password", within, || {
        std::net::TcpStream::connect(address).is_ok()
    });

    let sign_in = |password: &str| -> (String, String) {
        let body = serde_json::json!({ "username": "admin", "password": password }).to_string();
        let response = agent
            .post(format!("{base}/api/auth/login"))
            .header("origin", base)
            .header("content-type", "application/json")
            .send(&body)
            .expect("the login call was answered");
        let cookie = response
            .headers()
            .get("set-cookie")
            .expect("a session cookie")
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let dto: serde_json::Value = response.into_body().read_json().unwrap();
        (cookie, dto["csrf"].as_str().expect("a csrf token").to_string())
    };

    let (cookie, csrf) = sign_in(&password);
    let chosen = "a perfectly ordinary passphrase";
    let body = serde_json::json!({
        "username": "admin",
        "newPassword": chosen,
    })
    .to_string();
    agent
        .put(format!("{base}/api/auth/password"))
        .header("origin", base)
        .header("cookie", &cookie)
        .header("x-smeltr-csrf", &csrf)
        .header("content-type", "application/json")
        .send(&body)
        .expect("the password change was answered");
    sign_in(chosen).0
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(unique(&format!("smeltr-worker-test-{name}")));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Same shape as `tests/leader-tests.rs`'s own `start_leader_tls` --
/// duplicated rather than shared, since each `tests/*.rs` file compiles as
/// its own independent crate. Returns the leader's base URL and its
/// certificate authority's PEM bytes, exactly what a worker's bootstrap
/// config would be handed out of band.
fn start_leader_tls() -> (
    String,
    Vec<u8>,
    std::path::PathBuf,
    axum_server::Handle<std::net::SocketAddr>,
) {
    install_crypto_provider();

    let data_dir = temp_dir("leader-data");
    let returned_data_dir = data_dir.clone();
    crate::harness::leader_tls::listing(&data_dir.join("tls"));
    let materials = smeltr::leader::tls::ensure(
        &data_dir.join("tls"),
        vec!["localhost".to_string(), "127.0.0.1".to_string()],
        Duration::from_secs(60 * 60),
        &[],
    )
    .expect("an authority and a certificate it signed");
    let socket = smeltr::leader::tls::socket(&data_dir.join("tls")).unwrap();
    let ca_pem = materials.ca_pem.clone();
    let returned_ca_pem = ca_pem.clone();

    // The caller's way to stop this leader. `axum_server` holds its own clone, so a caller that never shuts down can
    // drop theirs; without one, a test that means to take the leader away only stops talking to it.
    let handle = axum_server::Handle::new();
    let server_handle = handle.clone();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let store = Store::open(
                std::path::Path::new(":memory:"),
                &temp_dir("leader-key").join("sealing.key"),
            )
            .unwrap();
            let state = AppState {
                store: Arc::new(store),
                registry: Arc::new(Registry::default()),
                throughput: Default::default(),
                captures: Arc::new(smeltr::leader::capture::Captures::default()),
                entitlements: Arc::new(smeltr::leader::Entitlements::default()),
                verify_limiter: Arc::new(smeltr::leader::VerifyLimiter::default()),
                expiries: Default::default(),
                deploy_checks: Default::default(),
                data_dir,
                origin_hosts: Vec::new(),
                remote: Default::default(),
                updates: Default::default(),
                alerts: Default::default(),
                directives: Default::default(),
                log_levels: Default::default(),
            };
            let tls = axum_server::tls_rustls::RustlsConfig::from_config(socket.server_config().unwrap());
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            tx.send(addr.port()).unwrap();
            axum_server::tls_rustls::from_tcp_rustls(listener, tls)
                .unwrap()
                .handle(server_handle)
                .serve(ungated_router(state).into_make_service())
                .await
                .unwrap();
        });
    });
    let port = rx.recv().expect("leader thread reports its bound port");
    (
        format!("https://127.0.0.1:{port}"),
        returned_ca_pem,
        returned_data_dir,
        handle,
    )
}

/// What `main` installs before anything else, for the agents this test process builds itself. Every test asks,
/// since which one runs first is the harness's choice.
fn install_crypto_provider() {
    static INSTALL_CRYPTO_PROVIDER: Once = Once::new();
    INSTALL_CRYPTO_PROVIDER.call_once(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("install rustls crypto provider");
    });
}

/// Blocks until nothing answers on `port`, so a test that took its leader away is testing that rather than a race
/// against a listener still winding down.
fn wait_until_port_refuses(port: u16, within: Duration) {
    let addr: std::net::SocketAddr = ([127, 0, 0, 1], port).into();
    wait_until(
        &format!("port {port} to refuse connections, the leader having been shut down"),
        within,
        || std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_err(),
    );
}

/// The leader is on this host, which a proxy in the test's environment cannot reach, so the agent takes none.
fn admin_agent(ca_pem: &[u8]) -> ureq::Agent {
    install_crypto_provider();
    let roots = vec![
        ureq::tls::Certificate::from_pem(ca_pem)
            .expect("the leader's authority")
            .to_owned(),
    ];
    let tls = ureq::tls::TlsConfig::builder()
        .root_certs(ureq::tls::RootCerts::Specific(std::sync::Arc::new(roots)))
        .build();
    let config = ureq::Agent::config_builder()
        .timeout_global(Some(smeltr::heartbeat::REQUEST_BUDGET))
        .tls_config(tls)
        .proxy(None);
    ureq::Agent::new_with_config(config.build())
}

/// Builds a `config_file::bundle` zip with one real Kafka source (reading
/// `input_topic`) routed straight through to one real Kafka destination
/// (writing `output_topic`) -- no parsing, a pure passthrough, since this
/// test only cares whether records make the whole round trip, not what
/// the pipeline does to them.
fn passthrough_bundle(
    brokers: &str,
    input_topic: &str,
    output_topic: &str,
    group_id: &str,
) -> smeltr::config_file::FileConfig {
    let json = serde_json::json!({
        "version": 1,
        "sources": [{
            "id": "in",
            "type": "kafka",
            "brokers": brokers,
            "topics": [input_topic],
            "groupId": group_id,
        }],
        "destinations": [{
            "id": "out",
            "type": "kafka",
            "brokers": brokers,
            "defaultTopic": output_topic,
        }],
        "pipelines": [{
            "id": "passthrough",
            "name": "Passthrough",
            "steps": [],
        }],
        "routes": [{
            "id": "route",
            "source": "in",
            "condition": null,
            "pipeline": "passthrough",

            "deliver": [{"to": ["out"]}],
        }],
    })
    .to_string();
    smeltr::config_file::load_str(&json).expect("test bundle JSON is valid");
    serde_json::from_str(&json).expect("test bundle JSON parses")
}

/// Land a bundle on `main` for one group and deploy it, as approving a change does. A group is the files under `groups/<id>/`, so this also creates the group.
fn deploy_to_group(data_dir: &std::path::Path, group_id: &str, file: &smeltr::config_file::FileConfig) -> String {
    let repo = smeltr::leader::git::repo_path(data_dir);
    smeltr::leader::git::init_bare_repo(&repo).expect("a repository");
    smeltr::leader::git::ensure_main_commit(&repo).expect("main");
    let parent = smeltr::leader::git::main_head(&repo).expect("main's head");
    let edits: Vec<smeltr::leader::git::FileEdit> = smeltr::config_file::bundle_files(file)
        .expect("the bundle's files")
        .into_iter()
        .map(|(path, content)| smeltr::leader::git::FileEdit {
            path: format!("groups/{group_id}/{path}"),
            content: Some(content),
        })
        .collect();
    match smeltr::leader::git::commit_edits(
        &repo,
        "main",
        &parent,
        Some(&parent),
        &edits,
        &format!("deploy {group_id}"),
        &smeltr::leader::store::Actor::system(),
    )
    .expect("commit")
    {
        smeltr::leader::git::Committed::At(commit) => {
            smeltr::leader::git::deploy_commit(data_dir, &commit, &smeltr::leader::store::Actor::system())
                .expect("deploy");
            commit
        }
        other => panic!(
            "the deploy did not land: {}",
            match other {
                smeltr::leader::git::Committed::Unchanged => "nothing changed",
                _ => "main moved",
            }
        ),
    }
}

/// The commit a worker in `workers`, an answer of `/api/workers`, reports running.
fn commit_reported(workers: &serde_json::Value) -> Option<String> {
    (crate::harness::threads(workers).iter()).find_map(|t| t["commit"].as_str().map(str::to_string))
}

/// The most memory the supervisor's process may use, as a worker in `workers`, an answer of `/api/workers`, reports it.
fn supervisor_memory_part(workers: &serde_json::Value) -> Option<f64> {
    let supervisor = serde_json::json!(["part", "supervisor"]);
    (crate::harness::threads(workers).iter())
        .flat_map(|t| t["metrics"].as_array().into_iter().flatten())
        .find(|m| {
            m["metric"] == "smeltr_memory_part_bytes"
                && m["labels"]
                    .as_array()
                    .is_some_and(|labels| labels.contains(&supervisor))
        })
        .and_then(|m| m["value"]["value"].as_f64())
}

/// Whether a worker of the leader at `base` reports running `commit`.
fn runs(agent: &ureq::Agent, base: &str, commit: &str) -> bool {
    let Some(workers) = agent
        .get(format!("{base}/api/workers"))
        .call()
        .ok()
        .and_then(|mut resp| resp.body_mut().read_json::<serde_json::Value>().ok())
    else {
        return false;
    };
    (crate::harness::threads(&workers).iter())
        .any(|t| t["commit"].as_str() == Some(commit) && t["supervising"]["phase"].as_str() == Some("running"))
}

fn drain_at_least(source: &mut KafkaSource, want: usize, overall_budget: Duration) -> Vec<smeltr::io::SourceRecord> {
    let deadline = Instant::now() + overall_budget;
    let mut out = Vec::new();
    while out.len() < want && Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let batch = crate::harness::fake::poll(source, want - out.len(), 10_000_000, remaining).unwrap();
        out.extend(batch);
    }
    out
}

/// `smeltr-leader --standalone`: one real `smeltr-leader` subprocess
/// (`[leader] enabled` and `[worker] enabled`, the actual built binary) with its own
/// embedded worker, no second process at all -- an admin deploys a
/// bundle exactly as they would against any other leader, and the
/// embedded worker picks it up over the same real HTTP(S)+git path an
/// external worker uses.
///
/// The group is the leader's own, and standalone startup has already seeded it (design doc, Control plane: a worker
/// names a
/// group and the leader has one for it to name) -- deploying below fills it in, the same as an admin deploying to
/// any other group.
#[test]
fn standalone_leader_runs_its_own_embedded_worker() {
    let Some(brokers) = live_brokers("standalone_leader_runs_its_own_embedded_worker") else {
        return;
    };

    let data_dir = temp_dir("standalone-data");
    let port = free_loopback().port();

    let mut leader = Command::new(env!("CARGO_BIN_EXE_smeltr"))
        .env("SMELTR_LEADER_ENABLED", "1")
        .env("SMELTR_WORKER_ENABLED", "1")
        .env("SMELTR_WORKER_GROUP", "standalone")
        .env("SMELTR_LEADER_DATA_DIR", &data_dir)
        .env("SMELTR_GUI_PORT", port.to_string())
        // `smeltr` looks for a `smeltr.toml` in its *working directory*
        // (`startup_config::find_config_file`), and a test inherits the
        // cwd it was launched from -- the repo root, where a developer's
        // own gitignored `smeltr.toml` may well be sitting. That file
        // would silently reconfigure this subprocess (a `tls = false` in
        // it, say, means the `ca.pem` wait below never succeeds and this
        // test times out for reasons found nowhere in this file). Running
        // it from its own empty data dir means the test sees only the
        // configuration it sets explicitly, on any machine.
        .current_dir(&data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr --standalone");

    let ca_path = data_dir.join("tls").join("ca.pem");
    wait_until("the leader to create its authority", Duration::from_secs(10), || {
        ca_path.exists()
    });
    let ca_pem = std::fs::read(&ca_path).expect("leader created its authority in time");
    let base = format!("https://127.0.0.1:{port}");
    let agent = admin_agent(&ca_pem);

    // The group the leader's own worker was told to run, seeded into `main`'s first commit at startup (design doc,
    // Control plane). Deploying below puts a configuration in it.
    let group_id = "standalone";

    // Polled, not called once: `ca.pem` existing does not mean the server is listening. `setup_leader` writes
    // the TLS files, opens the store and spawns the embedded worker, and only then binds the port -- so there is a
    // window where the file the loop above waits for is there and a connection is still refused. The sibling
    // standalone test polls for the same reason.
    // Any answer will do: an operator route refuses a client with no session, and refusing it is answering.
    wait_until("the leader to answer", Duration::from_secs(20), || {
        matches!(
            agent.get(format!("{base}/api/workers")).call(),
            Ok(_) | Err(ureq::Error::StatusCode(_))
        )
    });

    let input_topic = unique("standalone-in");
    let output_topic = unique("standalone-out");
    let kafka_group = unique("standalone-group");
    let bundle = passthrough_bundle(&brokers, &input_topic, &output_topic, &kafka_group);
    deploy_to_group(&data_dir, group_id, &bundle);

    let mut dest = smeltr::io::kafka::KafkaDestination::new(
        &DestinationConfig {
            id: DestId::new(0),
            ..crate::harness::destination(DestinationKind::Kafka(KafkaDestinationConfig {
                payload: smeltr::plan::config::Payload::Record,
                compression: smeltr::io::settings::Compression::None,
                delivery: smeltr::io::settings::KafkaDelivery::Acks(smeltr::io::settings::Acks::All),
                brokers: brokers.clone(),
                default_topic: input_topic,
                service: smeltr::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }))
        },
        crate::harness::tick::QUEUE_BYTES,
        kafka_metrics(),
        &Default::default(),
        None,
    )
    .unwrap();
    hand(&mut dest, &[OutgoingRecord::new(b"hello-from-standalone-mode")]);

    let mut verify_source = KafkaSource::new(
        &KafkaSourceConfig {
            service: smeltr::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers,
            topics: vec![output_topic],
            group_id: unique("standalone-verify"),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        },
        None,
        &Default::default(),
    )
    .unwrap();
    // The worker reads from the earliest offset, so the record waits for it to pick up the new commit, and this
    // wait covers that too.
    let records = drain_at_least(&mut verify_source, 1, Duration::from_secs(30));

    let _ = leader.kill();
    let output = leader.wait_with_output();
    if records.is_empty()
        && let Ok(output) = output
    {
        eprintln!(
            "smeltr --standalone stdout:\n{}",
            String::from_utf8_lossy(&output.stdout)
        );
        eprintln!(
            "smeltr --standalone stderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    assert_eq!(
        records.len(),
        1,
        "the embedded standalone worker should have forwarded exactly one record"
    );
    let output_text = String::from_utf8_lossy(records[0].bytes().unwrap());
    assert!(
        output_text.contains("hello-from-standalone-mode"),
        "unexpected output: {output_text}"
    );
}

/// Check in before running (design doc, Control plane): a worker runs nothing until a leader has answered a
/// heartbeat, whatever
/// its local clone holds. The clone buys speed, not independence -- a worker back after time away must not move
/// production data through the configuration it last held, and the leader is the only thing that can say what to run
/// now. Proven here for real: enroll and run a worker against a live leader, kill both, then start a fresh worker
/// process (same `state_dir`, same now-dead `SMELTR_LEADER_URL`) and confirm it forwards nothing.
#[test]
fn a_restarted_worker_runs_nothing_until_the_leader_answers() {
    let Some(brokers) = live_brokers("a_restarted_worker_runs_nothing_until_the_leader_answers") else {
        return;
    };

    let (base, ca_pem, data_dir, leader) = start_leader_tls();
    let agent = admin_agent(&ca_pem);

    let group_id = "offline-test";
    let input_topic = unique("offline-test-in");
    let output_topic = unique("offline-test-out");
    let kafka_group = unique("offline-test-group");
    let bundle = passthrough_bundle(&brokers, &input_topic, &output_topic, &kafka_group);
    deploy_to_group(&data_dir, group_id, &bundle);

    let code: serde_json::Value = agent
        .post(format!("{base}/api/enrollment-codes"))
        .send_json(serde_json::json!({}))
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap();
    let enroll_code = code["code"]["value"].as_str().unwrap();

    let ca_path = temp_dir("offline-worker-ca").join("leader-ca.pem");
    std::fs::write(&ca_path, &ca_pem).unwrap();
    let state_dir = temp_dir("offline-worker-state");

    let spawn_worker = |enroll_code: Option<&str>| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_smeltr"));
        cmd.env("SMELTR_WORKER_ENABLED", "1")
            .env("SMELTR_LEADER_URL", &base)
            .env("SMELTR_LEADER_CA", ca_path.to_str().unwrap())
            .env("SMELTR_WORKER_GROUP", group_id)
            .env("SMELTR_WORKER_STATE_DIR", state_dir.to_str().unwrap())
            .env("SMELTR_WORKER_THREAD_LIMIT", "1")
            // Isolated from any `smeltr.toml` in the cwd this test
            // inherited -- see the leader spawn above for why.
            .current_dir(&state_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(code) = enroll_code {
            cmd.env("SMELTR_WORKER_ENROLLMENT_CODE", code);
        }
        cmd.spawn().expect("spawn smeltr in its worker role")
    };

    // First run: enrolls for real, fetches the bundle, and persists its
    // credential + git clone under `state_dir` -- proving the round trip
    // works at all before we ever pull the leader out from under it.
    let mut worker = spawn_worker(Some(enroll_code));

    let mut dest = smeltr::io::kafka::KafkaDestination::new(
        &DestinationConfig {
            id: DestId::new(0),
            ..crate::harness::destination(DestinationKind::Kafka(KafkaDestinationConfig {
                payload: smeltr::plan::config::Payload::Record,
                compression: smeltr::io::settings::Compression::None,
                delivery: smeltr::io::settings::KafkaDelivery::Acks(smeltr::io::settings::Acks::All),
                brokers: brokers.clone(),
                default_topic: input_topic.clone(),
                service: smeltr::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }))
        },
        crate::harness::tick::QUEUE_BYTES,
        kafka_metrics(),
        &Default::default(),
        None,
    )
    .unwrap();
    hand(&mut dest, &[OutgoingRecord::new(b"hello-before-leader-goes-away")]);

    let mut verify_source = KafkaSource::new(
        &KafkaSourceConfig {
            service: smeltr::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: brokers.clone(),
            topics: vec![output_topic.clone()],
            group_id: unique("offline-verify"),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        },
        None,
        &Default::default(),
    )
    .unwrap();
    // The worker reads from the earliest offset, so the record waits for it to enroll and deploy, and this wait
    // covers that too.
    let first_records = drain_at_least(&mut verify_source, 1, Duration::from_secs(30));
    assert_eq!(
        first_records.len(),
        1,
        "first run should have forwarded exactly one record before the leader goes away"
    );

    // Now take both processes down -- the leader for good, the worker
    // just so its *restart* is what we're testing, not merely a still
    // running process that never lost its in-memory deployment.
    let _ = worker.kill();
    let _ = worker.wait();

    // The leader goes away for real. Dropping the client only stops this test talking to it; the leader runs on a
    // thread of its own, and a worker that can still reach it is not the worker this test is about.
    drop(agent);
    leader.shutdown();
    let port = base
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok())
        .expect("the leader's base URL ends in its port");
    wait_until_port_refuses(port, Duration::from_secs(10));

    // Restart the worker, same `state_dir`, no enrollment code this time
    // (it already has a persisted credential) and pointed at the exact
    // same `SMELTR_LEADER_URL`, which is now unreachable. Its clone still
    // holds the bundle it ran a moment ago, which is exactly the state
    // that must not be enough to start on.
    let mut worker = spawn_worker(None);
    std::thread::sleep(A_FEW_BEATS);

    hand(&mut dest, &[OutgoingRecord::new(b"hello-after-leader-is-gone")]);

    // Nothing should come out. The window is generous on purpose: a worker that was going to start from its cache
    // would have done so within a second, and the first worker's consumer group is not even involved, since nothing
    // is consuming.
    let leaked = drain_at_least(&mut verify_source, 1, Duration::from_secs(20));

    let _ = worker.kill();
    let output = worker.wait_with_output();
    let mut said = String::new();
    if let Ok(output) = output {
        said = String::from_utf8_lossy(&output.stdout).into_owned();
        if !leaked.is_empty() {
            eprintln!("worker stdout:\n{said}");
            eprintln!("worker stderr:\n{}", String::from_utf8_lossy(&output.stderr));
        }
    }

    let seen: Vec<String> = leaked
        .iter()
        .map(|r| String::from_utf8_lossy(r.bytes().unwrap()).into_owned())
        .collect();
    assert!(
        !seen.iter().any(|r| r.contains("hello-after-leader-is-gone")),
        "a worker whose leader never answered must forward nothing; saw {seen:?}"
    );
    assert!(
        !said.contains("redeploying to commit"),
        "and it should not have deployed anything; said: {said}"
    );
}

/// Soft revocation (`leader::mod`'s own doc: "a revoked credential blocks
/// new... but never forcibly stops an already-running worker"): revoking
/// a worker's credential makes its *next* heartbeat fail (401, proven
/// already in `tests/leader-tests.rs`), but a worker that's already
/// running keeps right on processing records -- forcibly stopping a
/// specific worker process is the infrastructure control plane's job,
/// not this leader's.
#[test]
fn a_revoked_worker_keeps_processing_records_after_revocation() {
    let Some(brokers) = live_brokers("a_revoked_worker_keeps_processing_records_after_revocation") else {
        return;
    };

    let (base, ca_pem, data_dir, _leader) = start_leader_tls();
    let agent = admin_agent(&ca_pem);

    let group_id = "revoke-test";
    let input_topic = unique("revoke-test-in");
    let output_topic = unique("revoke-test-out");
    let kafka_group = unique("revoke-test-group");
    let bundle = passthrough_bundle(&brokers, &input_topic, &output_topic, &kafka_group);
    let deployed = deploy_to_group(&data_dir, group_id, &bundle);

    let code: serde_json::Value = agent
        .post(format!("{base}/api/enrollment-codes"))
        .send_json(serde_json::json!({}))
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap();
    let enroll_code = code["code"]["value"].as_str().unwrap();

    let ca_path = temp_dir("revoke-worker-ca").join("leader-ca.pem");
    std::fs::write(&ca_path, &ca_pem).unwrap();
    let state_dir = temp_dir("revoke-worker-state");

    let mut child = Command::new(env!("CARGO_BIN_EXE_smeltr"))
        .env("SMELTR_WORKER_ENABLED", "1")
        .env("SMELTR_LEADER_URL", &base)
        .env("SMELTR_LEADER_CA", ca_path.to_str().unwrap())
        .env("SMELTR_WORKER_GROUP", group_id)
        .env("SMELTR_WORKER_ENROLLMENT_CODE", enroll_code)
        .env("SMELTR_WORKER_STATE_DIR", state_dir.to_str().unwrap())
        .env("SMELTR_WORKER_THREAD_LIMIT", "1")
        // Isolated from any `smeltr.toml` in the cwd this test
        // inherited -- see the leader spawn above for why. `smeltr` runs
        // as a worker here purely because SMELTR_LEADER_URL is set.
        .current_dir(&state_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr in its worker role");

    wait_until("the worker to run the deployed commit", Duration::from_secs(30), || {
        runs(&agent, &base, &deployed)
    });

    // The worker persists its own generated id under `state_dir` on its
    // very first run -- the same id it enrolled and now heartbeats with,
    // and the one the leader's revoke endpoint takes.
    let worker_id = std::fs::read_to_string(state_dir.join("worker_id"))
        .expect("worker persisted its own id")
        .trim()
        .to_string();

    let revoked: serde_json::Value = agent
        .post(format!("{base}/api/workers/{worker_id}/revoke"))
        .send_json(serde_json::json!({}))
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap();
    assert_eq!(revoked["ok"], true, "{revoked:?}");

    // Long enough for several heartbeats to fail with 401, which takes the same "unreachable" path as the worker's
    // own offline handling.
    std::thread::sleep(A_FEW_BEATS);

    let mut dest = smeltr::io::kafka::KafkaDestination::new(
        &DestinationConfig {
            id: DestId::new(0),
            ..crate::harness::destination(DestinationKind::Kafka(KafkaDestinationConfig {
                payload: smeltr::plan::config::Payload::Record,
                compression: smeltr::io::settings::Compression::None,
                delivery: smeltr::io::settings::KafkaDelivery::Acks(smeltr::io::settings::Acks::All),
                brokers: brokers.clone(),
                default_topic: input_topic,
                service: smeltr::io::settings::KafkaService::Kafka,
                props: Default::default(),
                avro: None,
            }))
        },
        crate::harness::tick::QUEUE_BYTES,
        kafka_metrics(),
        &Default::default(),
        None,
    )
    .unwrap();
    hand(&mut dest, &[OutgoingRecord::new(b"hello-after-revocation")]);

    let mut verify_source = KafkaSource::new(
        &KafkaSourceConfig {
            service: smeltr::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers,
            topics: vec![output_topic],
            group_id: unique("revoke-verify"),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        },
        None,
        &Default::default(),
    )
    .unwrap();
    let records = drain_at_least(&mut verify_source, 1, Duration::from_secs(20));

    let _ = child.kill();
    let output = child.wait_with_output();
    if records.is_empty()
        && let Ok(output) = output
    {
        eprintln!("worker stdout:\n{}", String::from_utf8_lossy(&output.stdout));
        eprintln!("worker stderr:\n{}", String::from_utf8_lossy(&output.stderr));
    }

    assert_eq!(
        records.len(),
        1,
        "a revoked worker's already-running process should keep forwarding records"
    );
    let output_text = String::from_utf8_lossy(records[0].bytes().unwrap());
    assert!(
        output_text.contains("hello-after-revocation"),
        "unexpected output: {output_text}"
    );
}

/// The all-in-one deployment: one process, leader *and* worker, coming up
/// with nothing configured.
///
/// There is no seeding step to test any more -- the embedded worker gets
/// its configuration from git like every other worker, and serving a group
/// is not creating one: a group exists only once `main` holds a subtree
/// for it (design doc, Control plane), which nobody has approved yet on a fresh
/// standalone process. What startup owes the embedded worker is a way in
/// -- the repository and an enrollment code it mints for itself -- so it
/// enrolls and heartbeats, and runs nothing until an admin deploys a
/// change for "standalone", which is a state and not a failure.
///
/// Needs no broker, since nothing is deployed.
#[test]
fn standalone_enrolls_its_own_worker() {
    let data_dir = temp_dir("standalone-seed");
    let port = free_loopback().port();

    let mut leader = Command::new(env!("CARGO_BIN_EXE_smeltr"))
        .env("SMELTR_LEADER_ENABLED", "1")
        .env("SMELTR_WORKER_ENABLED", "1")
        .env("SMELTR_WORKER_GROUP", "standalone")
        .env("SMELTR_LEADER_DATA_DIR", &data_dir)
        .env("SMELTR_GUI_PORT", port.to_string())
        // Same reasoning as the test above: run from an empty directory so
        // a developer's own `smeltr.toml` can't reconfigure this process.
        .current_dir(&data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr --standalone");

    // Drained on a thread of its own: the console carries the one-time password this leader bootstrapped with,
    // and a pipe nobody reads eventually blocks the process writing to it.
    let console = Arc::new(smeltr::sync::Mutex::new(String::new()));
    let sink = console.clone();
    let pipe = leader.stderr.take().expect("stderr is piped");
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
            let mut held = sink.lock();
            held.push_str(&line);
            held.push('\n');
        }
    });

    let ca_path = data_dir.join("tls").join("ca.pem");
    wait_until("the leader to create its authority", Duration::from_secs(20), || {
        ca_path.exists()
    });
    let ca_pem = std::fs::read(&ca_path).expect("leader created its authority in time");
    let agent = admin_agent(&ca_pem);
    let base = format!("https://127.0.0.1:{port}");

    // The fleet view is an operator route, so this reads it the way an operator would: as the administrator the
    // leader bootstrapped itself with, having chosen a password of its own first.
    let session = operator_session(&agent, &base, &console);

    let read = |path: &str| -> Option<serde_json::Value> {
        let mut resp = agent
            .get(format!("{base}{path}"))
            .header("cookie", &session)
            .call()
            .ok()?;
        resp.body_mut().read_json::<serde_json::Value>().ok()
    };
    // Poll: the embedded worker's enrollment happens during startup, concurrently with the server beginning to
    // listen, so enrollment is the one signal to wait on.
    let ready = wait_for("the embedded worker to enroll", Duration::from_secs(20), || {
        read("/api/workers")
            .is_some_and(|w| w["workers"].as_array().is_some_and(|w| !w.is_empty()))
            .then_some(())
    })
    .ok()
    .and_then(|()| read("/api/worker-groups?branch=main"));

    let _ = leader.kill();
    let _ = leader.wait();
    if ready.is_none() {
        eprintln!("smeltr --standalone console:\n{}", console.lock());
    }
    let ready = ready.expect("the standalone process should enroll its embedded worker");
    // A fresh install is a fleet that runs: the group its worker was told to serve is on `main` before any change is
    // deployed, so the first thing this leader reports is not a warning about itself (design doc, Control plane).
    let groups = ready["groups"].as_array().expect("groups is a list");
    let console = console.lock();
    assert_eq!(groups.len(), 1, "one seeded group and nothing else: {ready}\n{console}");
    assert_eq!(groups[0]["id"], "standalone", "the group the worker named: {ready}");
    assert_eq!(groups[0]["deployed"], true, "seeded onto main, not pending: {ready}");
}

/// Discovery and deployment reach `main` on schedules of their own, with no broker involved.
///
/// The commit on a heartbeat is the worker's own answer to what it is running, and it can only give one by having
/// fetched `main` and deployed what it found. Since those are three separate threads now, a worker reporting a
/// commit is the three of them having agreed without any of them waiting on the others.
///
/// The deployment counts the leader in the memory of the supervisor's process, which they share.
#[test]
fn a_worker_discovers_main_and_reports_the_commit_it_deployed() {
    let data_dir = temp_dir("standalone-discovers");
    let port = free_loopback().port();

    let mut leader = Command::new(env!("CARGO_BIN_EXE_smeltr"))
        .env("SMELTR_LEADER_ENABLED", "1")
        .env("SMELTR_WORKER_ENABLED", "1")
        .env("SMELTR_WORKER_GROUP", "standalone")
        .env("SMELTR_LEADER_DATA_DIR", &data_dir)
        .env("SMELTR_GUI_PORT", port.to_string())
        .current_dir(&data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr standalone");

    let console = Arc::new(smeltr::sync::Mutex::new(String::new()));
    let sink = console.clone();
    let pipe = leader.stderr.take().expect("stderr is piped");
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
            let mut held = sink.lock();
            held.push_str(&line);
            held.push('\n');
        }
    });

    // The authority, not the certificate it signed: a leader reissues its certificate at every start, and what a
    // client is given out of band is what that certificate chains to.
    let ca_path = data_dir.join("tls").join("ca.pem");
    wait_until("the leader to create its authority", Duration::from_secs(20), || {
        ca_path.exists()
    });
    let ca_pem = std::fs::read(&ca_path).expect("leader generated its authority in time");
    let agent = admin_agent(&ca_pem);
    let base = format!("https://127.0.0.1:{port}");
    let session = operator_session(&agent, &base, &console);

    let mut last_seen = serde_json::Value::Null;
    let read = |path: &str| -> Option<serde_json::Value> {
        let mut resp = agent
            .get(format!("{base}{path}"))
            .header("cookie", &session)
            .call()
            .ok()?;
        resp.body_mut().read_json::<serde_json::Value>().ok()
    };
    let reported = wait_for(
        "the worker to report the commit it deployed",
        Duration::from_secs(30),
        || {
            let parsed = read("/api/workers")?;
            last_seen = parsed.clone();
            let commit = commit_reported(&parsed)?;
            let deployed = read("/api/main/history?limit=1").unwrap_or_default();
            Some((
                commit,
                deployed["deployed"].as_str().unwrap_or_default().to_string(),
                supervisor_memory_part(&parsed)?,
            ))
        },
    )
    .ok();

    let _ = leader.kill();
    let _ = leader.wait();
    if reported.is_none() {
        eprintln!("last /api/workers: {last_seen:#}");
        eprintln!("smeltr standalone console:\n{}", console.lock());
    }
    let (commit, deployed, supervisor) =
        reported.expect("the worker should fetch main and report the commit it deployed");
    assert!(
        supervisor > smeltr::worker::BASELINE_BYTES as f64,
        "the leader is counted in its process: {supervisor}"
    );
    assert_eq!(commit.len(), 40, "a full commit id, not a ref name: {commit}");
    // What the worker says it runs is what the leader says `main` holds: discovery found it and the deployment
    // took it, on two schedules neither of which is the one that heartbeats.
    assert_eq!(commit, deployed, "the worker converged on the commit `main` points at");
}

/// Children of `pid`, by the parent id in `/proc`.
#[cfg(unix)]
fn children_of(pid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return out;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
            continue;
        };
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{name}/stat"))
            && let Some(ppid) = stat.rsplit(')').next().and_then(|rest| rest.split_whitespace().nth(1))
            && ppid.parse::<u32>() == Ok(pid)
        {
            out.push(name);
        }
    }
    out
}

/// The runtime process under `pid`, which is the one carrying the marker that selected that role.
#[cfg(unix)]
fn runtime_child_of(pid: u32) -> Option<u32> {
    children_of(pid).into_iter().find(|child| {
        std::fs::read(format!("/proc/{child}/environ"))
            .is_ok_and(|env| env.split(|b| *b == 0).any(|entry| entry == b"SMELTR_RUNTIME_CHILD=1"))
    })
}

/// The runtime process under `pid`: its one child that runs `smeltr.exe`. The unix lookup uses a marker in the
/// child's environment; this lookup does not read it.
#[cfg(windows)]
fn runtime_child_of(pid: u32) -> Option<u32> {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW, TH32CS_SNAPPROCESS,
    };
    // SAFETY: a process snapshot takes no process id, and an invalid handle is checked.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return None;
    }
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let mut found = None;
    // SAFETY: a live snapshot handle, and an entry whose `dwSize` names its own size.
    let mut more = unsafe { Process32FirstW(snapshot, &mut entry) } != 0;
    while more {
        let name = &entry.szExeFile[..entry
            .szExeFile
            .iter()
            .position(|c| *c == 0)
            .unwrap_or(entry.szExeFile.len())];
        if entry.th32ParentProcessID == pid && String::from_utf16_lossy(name).eq_ignore_ascii_case("smeltr.exe") {
            found = Some(entry.th32ProcessID);
            break;
        }
        // SAFETY: as above.
        more = unsafe { Process32NextW(snapshot, &mut entry) } != 0;
    }
    // SAFETY: opened above and closed once.
    unsafe { CloseHandle(snapshot) };
    found
}

/// Ends `pid` with no chance to drain: nothing it can catch, nothing its supervisor can ask for.
#[cfg(unix)]
fn kill_outright(pid: u32) {
    // SAFETY: `kill` takes a process id and a signal, and touches no memory of ours.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
}

/// Ends `pid` with no chance to drain: nothing it can catch, nothing its supervisor can ask for.
#[cfg(windows)]
fn kill_outright(pid: u32) {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_TERMINATE, TerminateProcess};
    // SAFETY: a handle opened here, checked for null, and closed once.
    unsafe {
        let process = OpenProcess(PROCESS_TERMINATE, 0, pid);
        if !process.is_null() {
            TerminateProcess(process, 1);
            CloseHandle(process);
        }
    }
}

/// An all-in-one process -- a leader and the worker inside it -- and what a test needs to watch it.
struct Standalone {
    process: std::process::Child,
    data_dir: std::path::PathBuf,
    console: Arc<smeltr::sync::Mutex<String>>,
    agent: ureq::Agent,
    base: String,
    session: String,
}

/// Where a standalone's leader listens, and the host each side reaches it by.
struct Reach {
    /// `SMELTR_GUI_BIND`.
    bind: &'static str,
    /// The host its own worker calls its leader by, written into `SMELTR_LEADER_URL`; `None` leaves it unset.
    worker: Option<&'static str>,
    /// The host this test calls its leader by.
    test: &'static str,
    /// `SMELTR_WORKER_LISTEN_ADDRESS`, where its worker's receivers listen; `None` leaves it unset.
    receivers: Option<&'static str>,
    /// Whether the leader's and worker's roles, `bind` and the port are written to `smeltr.toml` rather than set in the
    /// environment.
    in_file: bool,
    /// `HTTPS_PROXY`; `None` leaves it unset.
    proxy: Option<&'static str>,
}

impl Reach {
    const LOOPBACK: Reach = Reach {
        bind: "127.0.0.1",
        worker: None,
        test: "127.0.0.1",
        receivers: None,
        in_file: false,
        proxy: None,
    };
}

impl Standalone {
    /// Starts one on loopback, and signs in to it as its administrator.
    fn start(name: &str) -> Standalone {
        Standalone::start_reaching(name, &Reach::LOOPBACK)
    }

    /// Starts one where `reach` says, and signs in to it as its administrator.
    fn start_reaching(name: &str, reach: &Reach) -> Standalone {
        Standalone::start_from(name, reach, Path::new(env!("CARGO_BIN_EXE_smeltr")))
    }

    /// Starts `binary` where `reach` says: its worker starts its runtimes from that file.
    fn start_from(name: &str, reach: &Reach, binary: &Path) -> Standalone {
        install_crypto_provider();
        let data_dir = temp_dir(name);
        let port = free_port(reach.bind.parse().unwrap());

        let mut command = Command::new(binary);
        if let Some(host) = reach.worker {
            command.env("SMELTR_LEADER_URL", format!("https://{host}:{port}"));
        }
        match reach.receivers {
            Some(address) => command.env("SMELTR_WORKER_LISTEN_ADDRESS", address),
            None => command.env_remove("SMELTR_WORKER_LISTEN_ADDRESS"),
        };
        if reach.in_file {
            let toml = format!(
                "[leader]\nenabled = true\n[leader.http]\nbind = \"{}\"\nport = {port}\n[worker]\nenabled = true\n",
                reach.bind
            );
            std::fs::write(data_dir.join("smeltr.toml"), toml).unwrap();
            for var in [
                "SMELTR_LEADER_ENABLED",
                "SMELTR_WORKER_ENABLED",
                "SMELTR_GUI_BIND",
                "SMELTR_GUI_PORT",
            ] {
                command.env_remove(var);
            }
        } else {
            command
                .env("SMELTR_LEADER_ENABLED", "1")
                .env("SMELTR_WORKER_ENABLED", "1")
                .env("SMELTR_GUI_BIND", reach.bind)
                .env("SMELTR_GUI_PORT", port.to_string());
        }
        for var in [
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "NO_PROXY",
            "no_proxy",
        ] {
            command.env_remove(var);
        }
        if let Some(proxy) = reach.proxy {
            command.env("HTTPS_PROXY", proxy);
        }
        let mut process = command
            .env("SMELTR_WORKER_GROUP", "standalone")
            .env("SMELTR_LEADER_DATA_DIR", &data_dir)
            .env_remove("SMELTR_CONFIG_FILE")
            .current_dir(&data_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn smeltr standalone");

        let console = Arc::new(smeltr::sync::Mutex::new(String::new()));
        let sink = console.clone();
        let pipe = process.stderr.take().expect("stderr is piped");
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
                let mut held = sink.lock();
                held.push_str(&line);
                held.push('\n');
            }
        });

        // The authority, not the certificate it signed: a leader reissues its certificate at every start, and what a
        // client is given out of band is what that certificate chains to.
        let ca_path = data_dir.join("tls").join("ca.pem");
        wait_until("the leader to create its authority", Duration::from_secs(20), || {
            ca_path.exists()
        });
        let ca_pem = std::fs::read(&ca_path).expect("leader generated its authority in time");
        let agent = admin_agent(&ca_pem);
        let base = format!("https://{}:{port}", reach.test);
        let session = operator_session(&agent, &base, &console);
        Standalone {
            process,
            data_dir,
            console,
            agent,
            base,
            session,
        }
    }

    /// Deploys `sources` to its group, each routed unchanged to one HTTP destination at `intake`.
    fn deploy(&self, sources: &[String], intake: &str) -> Result<(), String> {
        let repo = smeltr::leader::git::repo_path(&self.data_dir);
        let parent = smeltr::leader::git::main_head(&repo).ok_or("main has no commit")?;
        let file = |path: &str, content: String| smeltr::leader::git::FileEdit {
            path: format!("groups/standalone/{path}"),
            content: Some(content.into_bytes()),
        };
        let routes: Vec<serde_json::Value> = sources
            .iter()
            .map(|source| {
                let id = serde_json::from_str::<serde_json::Value>(source).unwrap()["id"].clone();
                serde_json::json!({"id": format!("r-{}", id.as_str().unwrap()), "source": id, "pipeline": "p",
                                   "deliver": [{"to": ["d"]}]})
            })
            .collect();
        let edits = [
            file("system.json", r#"{"version":1}"#.into()),
            file("sources.json", format!("[{}]", sources.join(","))),
            file(
                "destinations.json",
                format!(r#"[{{"id":"d","type":"http","url":"{intake}"}}]"#),
            ),
            file("pipelines/p.json", r#"{"id":"p","name":"p","steps":[]}"#.into()),
            file("routes.json", serde_json::Value::from(routes).to_string()),
        ];
        let actor = smeltr::leader::store::Actor::system();
        let smeltr::leader::git::Committed::At(commit) =
            smeltr::leader::git::commit_edits(&repo, "main", &parent, Some(&parent), &edits, "sources", &actor)
                .map_err(|e| e.to_string())?
        else {
            return Err("the commit did not land".to_string());
        };
        smeltr::leader::git::deploy_commit(&self.data_dir, &commit, &actor)
            .map(drop)
            .map_err(|e| e.to_string())
    }

    /// The incarnation its worker reports, once it reports one at all.
    fn incarnation(&self) -> Option<u64> {
        self.worker()?["supervising"]["incarnation"].as_u64()
    }

    /// What its worker last reported, once it has reported a runtime.
    fn worker(&self) -> Option<serde_json::Value> {
        let mut resp = self
            .agent
            .get(format!("{}/api/workers", self.base))
            .header("cookie", &self.session)
            .call()
            .ok()?;
        let parsed: serde_json::Value = resp.body_mut().read_json().ok()?;
        (crate::harness::threads(&parsed).into_iter()).find(|t| t["supervising"]["incarnation"].is_u64())
    }

    /// The incarnation its worker reports running, and the process running it, once both are there.
    fn running_runtime(&self, within: Duration) -> Option<(u64, u32)> {
        wait_for("the worker to report a running runtime", within, || {
            Some((self.incarnation()?, runtime_child_of(self.process.id())?))
        })
        .ok()
    }

    fn said(&self) -> String {
        self.console.lock().clone()
    }

    /// Ends it, whatever state the test left it in, and panics with its console when `outcome` is a failure.
    fn finish(mut self, outcome: Result<(), String>) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        if let Err(why) = outcome {
            panic!("{why}\nsmeltr standalone console:\n{}", self.said());
        }
    }
}

/// A runtime dying is recovered from without touching the worker, and in all-in-one without touching the leader.
///
/// The runtime is killed outright rather than asked, which is the shape every unrecoverable stall ends in: the
/// supervisor notices a process that is gone, starts another, and says so on its next beat. The leader is in this
/// same process, so it answering afterward is the other half of what is being asserted.
#[test]
fn a_runtime_that_dies_is_replaced_without_restarting_the_worker_or_the_leader() {
    let standalone = Standalone::start("runtime-recovers");
    let outcome = (|| {
        let (first, doomed) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;

        // Killed outright: no drain, no acknowledgment, nothing the supervisor can ask for.
        kill_outright(doomed);

        // The leader is in this process too, and it just answered.
        wait_for(
            "the worker to replace the runtime it lost",
            Duration::from_secs(60),
            || standalone.incarnation().is_some_and(|now| now > first).then_some(()),
        )
        .map_err(|late| format!("{late} (still incarnation {first})"))
    })();
    standalone.finish(outcome);
}

/// A leader whose role and address are set in `smeltr.toml` alone is never reached through a proxy: its own worker
/// calls it directly at that address, though `HTTPS_PROXY` names a proxy. The address is not loopback, as a loopback
/// address is never proxied whatever the leader's settings.
#[test]
fn a_leader_set_in_its_config_file_is_never_reached_through_a_proxy() {
    // An address of this host that is not loopback, found without sending anything.
    let probe = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
    let address = probe
        .connect("198.51.100.1:9")
        .and_then(|()| probe.local_addr())
        .map(|a| a.ip());
    let Ok(address) = address
        .map_err(drop)
        .and_then(|ip| if ip.is_loopback() { Err(()) } else { Ok(ip) })
    else {
        eprintln!("a_leader_set_in_its_config_file_is_never_reached_through_a_proxy: skipped, no address but loopback");
        return;
    };
    let address: &'static str = Box::leak(address.to_string().into_boxed_str());
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxied = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let url: &'static str = Box::leak(format!("http://{}", proxy.local_addr().unwrap()).into_boxed_str());
    let counted = proxied.clone();
    // Every request counts but a release's check for a newer one, which reaches smeltr.sh through the proxy.
    std::thread::spawn(move || {
        for stream in proxy.incoming().map_while(Result::ok) {
            let mut request = String::new();
            let _ = std::io::BufReader::new(stream).read_line(&mut request);
            if !request.starts_with("CONNECT smeltr.sh:") {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    });
    let reach = Reach {
        bind: address,
        test: address,
        in_file: true,
        proxy: Some(url),
        ..Reach::LOOPBACK
    };
    let standalone = Standalone::start_reaching("config-file-no-proxy", &reach);
    let outcome = standalone
        .running_runtime(Duration::from_secs(40))
        .ok_or_else(|| "the worker never reported a running runtime".to_string())
        .and_then(|_| match proxied.load(std::sync::atomic::Ordering::SeqCst) {
            0 => Ok(()),
            n => Err(format!("{n} connection(s) went through the proxy")),
        });
    standalone.finish(outcome);
}

/// A start that fails is tried again, so a failure that passes costs one more start and the worker runs the new
/// commit.
#[test]
#[cfg(unix)]
fn a_commit_that_fails_to_start_once_is_started_again() {
    use std::os::unix::fs::PermissionsExt;
    // A copy, so that this test can stop the worker from starting a runtime.
    let dir = temp_dir("starts-again-binary");
    std::fs::create_dir_all(&dir).unwrap();
    let binary = dir.join("smeltr");
    std::fs::copy(env!("CARGO_BIN_EXE_smeltr"), &binary).unwrap();
    let standalone = Standalone::start_from("starts-again", &Reach::LOOPBACK, &binary);
    let outcome = (|| {
        let (first, _) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        let before = standalone.worker().ok_or("no worker")?["commit"].clone();

        let mode =
            |bits| std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(bits)).map_err(|e| e.to_string());
        mode(0o600)?;
        standalone.deploy(
            &[r#"{"id":"m","type":"metrics","bucketSeconds":1}"#.to_string()],
            "http://127.0.0.1:1",
        )?;

        wait_for("a start to fail", Duration::from_secs(60), || {
            standalone
                .console
                .lock()
                .contains(" ERROR processes not_started")
                .then_some(())
        })
        .map_err(|late| format!("{late}:\n{}", standalone.console.lock()))?;
        mode(0o755)?;

        wait_for("the worker to run the new commit", Duration::from_secs(60), || {
            standalone.worker().filter(|w| {
                w["commit"].is_string()
                    && w["commit"] != before
                    && w["supervising"]["incarnation"].as_u64().is_some_and(|n| n > first + 1)
                    && w["supervising"]["phase"].as_str() == Some("running")
            })
        })
        .map(|_| ())
        .map_err(|late| format!("{late}: {:#?}", standalone.worker()))
    })();
    standalone.finish(outcome);
}

/// A worker that cannot start a runtime runs nothing, and says so at error: nothing it is set up to do is done until
/// someone acts.
#[test]
#[cfg(unix)]
fn a_worker_that_cannot_start_a_runtime_says_so_at_error() {
    // A copy, so that removing it leaves the worker no file to start a runtime from.
    let binary = temp_dir("runtime-gone-binary");
    std::fs::create_dir_all(&binary).unwrap();
    let binary = binary.join("smeltr");
    std::fs::copy(env!("CARGO_BIN_EXE_smeltr"), &binary).unwrap();
    let standalone = Standalone::start_from("runtime-gone", &Reach::LOOPBACK, &binary);
    let outcome = (|| {
        standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        std::fs::remove_file(&binary).map_err(|e| e.to_string())?;
        standalone.deploy(
            &[r#"{"id":"m","type":"metrics","bucketSeconds":1}"#.to_string()],
            "http://127.0.0.1:1",
        )?;
        wait_for("the worker to say it runs nothing", Duration::from_secs(60), || {
            standalone
                .console
                .lock()
                .contains(" ERROR processes not_started")
                .then_some(())
        })
        .map_err(|late| format!("{late}:\n{}", standalone.console.lock()))
    })();
    standalone.finish(outcome);
}

/// SIGTERM ends a worker's runtime before it ends the worker: the drain, the last commit and the leave from each
/// consumer group all happen while the supervisor waits.
///
/// A supervisor that went first left its runtime to find out from a closed pipe. In a container the supervisor is
/// the first process, and its exit takes every other process in the container with it, so that runtime got no
/// drain at all.
#[test]
#[cfg(unix)]
fn a_signaled_worker_stops_its_runtime_before_it_exits() {
    let mut standalone = Standalone::start("signaled-worker");
    let outcome = (|| {
        let (_, runtime) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;

        // SAFETY: `kill` takes two numbers and reads no memory of this process's.
        unsafe { libc::kill(standalone.process.id() as libc::pid_t, libc::SIGTERM) };

        let status = wait_for("the worker to exit on SIGTERM", Duration::from_secs(60), || {
            standalone.process.try_wait().ok().flatten()
        })?;
        // Asked with signal 0, which delivers nothing: a runtime still there -- an orphan draining alone, or one
        // nobody reaped -- answers it.
        // SAFETY: `kill` takes two numbers and reads no memory of this process's.
        if unsafe { libc::kill(runtime as libc::pid_t, 0) } == 0 {
            return Err(format!("the runtime ({runtime}) outlived the worker that ran it"));
        }
        if !status.success() {
            return Err(format!("the worker exited {status} on SIGTERM"));
        }
        if !standalone.said().contains("processes stopped_for_exit") {
            return Err("the worker never said its runtime had stopped".to_string());
        }
        Ok(())
    })();
    standalone.finish(outcome);
}

/// A runtime signaled on its own drains as its supervisor's `Stop` would have it, and is replaced like any runtime
/// that ended. A service manager that signals every process in a unit, as systemd does by default, reaches the
/// runtime this way before its supervisor has asked it anything.
#[test]
#[cfg(unix)]
fn a_signaled_runtime_drains_and_is_replaced() {
    let standalone = Standalone::start("signaled-runtime");
    let outcome = (|| {
        let (first, runtime) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;

        // SAFETY: `kill` takes two numbers and reads no memory of this process's.
        unsafe { libc::kill(runtime as libc::pid_t, libc::SIGTERM) };

        wait_for(
            "the worker to replace the signaled runtime",
            Duration::from_secs(60),
            || standalone.incarnation().is_some_and(|now| now > first).then_some(()),
        )
        .map_err(|late| format!("{late} (still incarnation {first})"))?;
        if standalone.said().contains("processes stopping_on_signal") {
            Ok(())
        } else {
            Err("the runtime ended on SIGTERM without draining".to_string())
        }
    })();
    standalone.finish(outcome);
}

/// A service on `ip` that takes every POST, keeps its body, and answers 200, on as many connections as it is sent.
fn collector(ip: &str) -> (String, Arc<smeltr::sync::Mutex<Vec<String>>>) {
    answering(ip, "200 OK")
}

/// As [`collector`], answering each POST `status`.
fn answering(ip: &str, status: &'static str) -> (String, Arc<smeltr::sync::Mutex<Vec<String>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind((ip.parse::<std::net::IpAddr>().unwrap(), 0)).unwrap();
    let url = format!("http://{}/intake", listener.local_addr().unwrap());
    let bodies = Arc::new(smeltr::sync::Mutex::new(Vec::new()));
    let kept = bodies.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let kept = kept.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut length = 0usize;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            length = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    kept.lock().push(String::from_utf8_lossy(&body).to_string());
                    if reader
                        .get_mut()
                        .write_all(format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n").as_bytes())
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (url, bodies)
}

/// One POST to a receiver, its status code. `None` when the connection was refused or cut off.
fn post(at: std::net::SocketAddr, token: &str, body: &str) -> Option<u16> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(at).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(90))).unwrap();
    write!(
        stream,
        "POST / HTTP/1.1\r\nHost: r\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    answer.get(9..12)?.parse().ok()
}

/// A receiver's port outlives the runtime serving it: a sender that connects while no runtime runs waits in the
/// queue of the socket the supervisor holds, and the runtime that replaces the lost one answers it.
#[cfg(unix)]
#[test]
fn a_receiver_answers_a_request_sent_while_its_runtime_was_being_replaced() {
    // The worker's address, so the socket the supervisor holds is the one its setting names.
    let reach = Reach {
        receivers: Some("127.0.0.1"),
        ..Reach::LOOPBACK
    };
    let standalone = Standalone::start_reaching("receiver-handover", &reach);
    let outcome = (|| {
        let (empty, _) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        let (intake, bodies) = collector("127.0.0.1");
        let at = free_loopback();
        // The token is a variable the worker already has, so the test needs no secret of its own.
        standalone.deploy(
            &[format!(
                // Answered after delivery, so a runtime killed after answering has lost nothing it answered for.
                r#"{{"id":"hook","type":"httpReceiver","port":{},"answerAfterDelivery":true,
                     "tokens":{{"t":"SMELTR_WORKER_GROUP"}}}}"#,
                at.port()
            )],
            &intake,
        )?;

        wait_for("the receiver to answer", Duration::from_secs(60), || {
            (post(at, "standalone", "before") == Some(200)).then_some(())
        })
        .map_err(|late| format!("{late}: {:#?}", standalone.worker()))?;
        if std::net::TcpListener::bind("[::1]:0").is_ok() {
            let elsewhere = std::net::SocketAddr::new(std::net::Ipv6Addr::LOCALHOST.into(), at.port());
            if let Some(status) = post(elsewhere, "standalone", "elsewhere") {
                return Err(format!(
                    "the receiver answered {status} off the worker's listen address"
                ));
            }
        }

        // The receiver answers before its runtime reports itself ready, so the one killed is the one the worker
        // reports running the receiver.
        let (first, runtime) = wait_for(
            "the worker to report the receiver's runtime",
            Duration::from_secs(30),
            || {
                let now = standalone.incarnation().filter(|&i| i > empty)?;
                Some((now, runtime_child_of(standalone.process.id())?))
            },
        )?;
        kill_outright(runtime);
        wait_for("the killed runtime to be gone", Duration::from_secs(10), || {
            (runtime_child_of(standalone.process.id()) != Some(runtime)).then_some(())
        })?;
        // Sent with no runtime running: it connects, and waits.
        let answered = post(at, "standalone", "during");
        if answered != Some(200) {
            return Err(format!("a request sent between runtimes was answered {answered:?}"));
        }
        // The killed runtime was gone before the request was sent, so the one that answered is its replacement;
        // the leader hears of it on the worker's next beat.
        wait_for(
            &format!("the worker to report a runtime after incarnation {first}"),
            Duration::from_secs(30),
            || standalone.incarnation().is_some_and(|now| now > first).then_some(()),
        )?;
        let delivered = bodies.lock().join("\n");
        if !delivered.contains("before") || !delivered.contains("during") {
            return Err(format!("the destination took {delivered:?}"));
        }
        Ok(())
    })();
    standalone.finish(outcome);
}

/// While a receiver cannot open, a sender is refused rather than left waiting on the socket the supervisor holds. Once
/// a deployed fix lets the receiver open, it answers on that port.
#[cfg(target_os = "linux")]
#[test]
fn a_receiver_that_cannot_open_refuses_senders_until_it_opens() {
    let reach = Reach {
        receivers: Some("127.0.0.1"),
        ..Reach::LOOPBACK
    };
    let standalone = Standalone::start_reaching("receiver-closed", &reach);
    let outcome = (|| {
        let (before, _) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        let (intake, _) = collector("127.0.0.1");
        let at = free_loopback();
        let receiver = |token: &str| {
            format!(
                r#"{{"id":"hook","type":"httpReceiver","port":{},"tokens":{{"t":"{token}"}}}}"#,
                at.port()
            )
        };

        standalone.deploy(&[receiver("SMELTR_TEST_UNSET")], &intake)?;
        wait_for("the worker to run the deployment", Duration::from_secs(60), || {
            standalone.incarnation().is_some_and(|now| now > before).then_some(())
        })?;
        wait_for("a sender to be refused", Duration::from_secs(10), || {
            std::net::TcpStream::connect(at).is_err().then_some(())
        })?;

        standalone.deploy(&[receiver("SMELTR_WORKER_GROUP")], &intake)?;
        wait_for("the receiver to answer", Duration::from_secs(60), || {
            (post(at, "standalone", "after") == Some(200)).then_some(())
        })
    })();
    standalone.finish(outcome);
}

/// A new version of a certificate a receiver serves, which the receiver could not serve, is refused by the leader, so
/// the running deployment keeps serving the version it started with.
#[cfg(unix)]
#[test]
fn a_certificate_version_the_receiver_could_not_serve_is_refused_and_it_keeps_running() {
    let reach = Reach {
        receivers: Some("127.0.0.1"),
        ..Reach::LOOPBACK
    };
    let standalone = Standalone::start_reaching("renewal-refused", &reach);
    let outcome = (|| {
        let (empty, _) = standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        let issued = |purpose: rcgen::ExtendedKeyUsagePurpose| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
            params.extended_key_usages = vec![purpose];
            let cert = params.self_signed(&key).unwrap();
            serde_json::json!({"certificate": cert.pem(), "privateKey": key.serialize_pem()})
        };
        // A write carries its session's CSRF token, which only signing in answers.
        let mut signed_in = standalone
            .agent
            .post(format!("{}/api/auth/login", standalone.base))
            .header("origin", &standalone.base)
            .send_json(serde_json::json!({"username": "admin", "password": "a perfectly ordinary passphrase"}))
            .map_err(|e| e.to_string())?;
        let cookie = signed_in
            .headers()
            .get("set-cookie")
            .and_then(|c| c.to_str().ok())
            .and_then(|c| c.split(';').next())
            .ok_or("no session cookie")?
            .to_string();
        let answer: serde_json::Value = signed_in.body_mut().read_json().map_err(|e| e.to_string())?;
        let csrf = answer["csrf"].as_str().ok_or("no csrf token")?.to_string();
        let send = |method: &str, path: &str, body: serde_json::Value| -> Result<serde_json::Value, String> {
            let url = format!("{}{path}", standalone.base);
            let request = match method {
                "POST" => standalone.agent.post(&url),
                _ => standalone.agent.put(&url),
            };
            request
                .header("origin", &standalone.base)
                .header("cookie", &cookie)
                .header("x-smeltr-csrf", &csrf)
                .config()
                .http_status_as_error(false)
                .build()
                .send_json(body)
                .and_then(|mut answer| answer.body_mut().read_json::<serde_json::Value>())
                .map_err(|e| format!("{method} {path}: {e}"))
        };
        let mut first = issued(rcgen::ExtendedKeyUsagePurpose::ServerAuth);
        first["kind"] = "supplied".into();
        first["name"] = "rx".into();
        let added = send("POST", "/api/certificates", first)?;
        if added["ok"] != true {
            return Err(format!("the first version was refused: {added}"));
        }

        let (intake, _) = collector("127.0.0.1");
        let at = free_loopback();
        standalone.deploy(
            &[format!(
                r#"{{"id":"hook","type":"httpReceiver","port":{},"certificate":"rx",
                     "tokens":{{"t":"SMELTR_WORKER_GROUP"}}}}"#,
                at.port()
            )],
            &intake,
        )?;
        let serving = wait_for("the receiver to start", Duration::from_secs(60), || {
            let w = standalone.worker()?;
            let incarnation = w["supervising"]["incarnation"].as_u64()?;
            (w["supervising"]["phase"].as_str() == Some("running") && incarnation > empty).then_some(incarnation)
        })
        .map_err(|late| format!("{late}: {:#?}", standalone.worker()))?;

        let refused = send(
            "PUT",
            "/api/certificates/rx",
            issued(rcgen::ExtendedKeyUsagePurpose::ClientAuth),
        )?;
        if refused["ok"] != false
            || !refused
                .to_string()
                .contains("usable as a server certificate, and this version is not")
        {
            return Err(format!(
                "a version the receiver could not serve should be refused: {refused}"
            ));
        }
        std::thread::sleep(A_FEW_BEATS);
        let worker = standalone.worker().ok_or("the worker stopped reporting")?;
        if worker["supervising"]["incarnation"].as_u64() != Some(serving)
            || worker["supervising"]["phase"].as_str() != Some("running")
        {
            return Err(format!("the deployment should still be the one that ran: {worker:#}"));
        }
        if std::net::TcpStream::connect(at).is_err() {
            return Err("the receiver stopped listening".to_string());
        }
        Ok(())
    })();
    standalone.finish(outcome);
}

/// A service on `ip` that answers every request with `body`.
fn steady(ip: &str, body: &'static str) -> std::net::SocketAddr {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind((ip.parse::<std::net::IpAddr>().unwrap(), 0)).unwrap();
    let at = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 0) && line != "\r\n" {
                line.clear();
            }
            let _ = write!(
                reader.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    at
}

/// Whether this host can listen on IPv6 loopback. A test that needs it says it was skipped when not.
fn has_ipv6(test: &str) -> bool {
    let has = std::net::TcpListener::bind("[::1]:0").is_ok();
    if !has {
        eprintln!("{test}: skipped, this host has no IPv6");
    }
    has
}

/// A worker reaches its leader as `reach` says, pulls from a service on `pull`, takes a push from each of `push`
/// on its receiver's default address, and delivers what it read to a service on `sink`.
fn a_worker_pulls_and_is_pushed_to(name: &str, reach: &Reach, pull: &str, sink: &str, push: &[&str]) {
    let standalone = Standalone::start_reaching(name, reach);
    let outcome = (|| {
        standalone
            .running_runtime(Duration::from_secs(40))
            .ok_or("the worker never reported a running runtime")?;
        let (intake, bodies) = collector(sink);
        let pulled = steady(pull, "pulled\n");
        let port = free_loopback().port();
        // No `SMELTR_WORKER_LISTEN_ADDRESS`: the worker's own default is what is under test.
        standalone.deploy(
            &[
                format!(r#"{{"id":"pulled","type":"httpApi","url":"http://{pulled}/","framing":"lines","pollIntervalSecs":1}}"#),
                format!(
                    r#"{{"id":"pushed","type":"httpReceiver","port":{port},"framing":"lines",
                         "tokens":{{"t":"SMELTR_WORKER_GROUP"}}}}"#
                ),
            ],
            &intake,
        )?;

        for from in push {
            let at = std::net::SocketAddr::new(from.parse().unwrap(), port);
            wait_for(
                &format!("the receiver to answer over {from}"),
                Duration::from_secs(60),
                || (post(at, "standalone", &format!("pushed over {from}\n")) == Some(200)).then_some(()),
            )
            .map_err(|late| format!("{late}: {:#?}", standalone.worker()))?;
        }
        wait_for(
            "the destination to take what was pulled and pushed",
            Duration::from_secs(30),
            || {
                let delivered = bodies.lock().join("\n");
                (delivered.contains("pulled")
                    && push
                        .iter()
                        .all(|from| delivered.contains(&format!("pushed over {from}"))))
                .then_some(())
            },
        )
        .map_err(|late| format!("{late}: it took {:?}", bodies.lock().join("\n")))
    })();
    standalone.finish(outcome);
}

#[test]
fn a_worker_pulls_and_is_pushed_to_over_ipv4() {
    a_worker_pulls_and_is_pushed_to("ipv4", &Reach::LOOPBACK, "127.0.0.1", "127.0.0.1", &["127.0.0.1"]);
}

/// The leader listens on `[::]`: the test reaches it over IPv4 and its worker over IPv6, and the receiver takes both.
#[test]
fn a_worker_pulls_and_is_pushed_to_dual_stack() {
    if !has_ipv6("dual_stack") {
        return;
    }
    let reach = Reach {
        bind: "::",
        worker: Some("[::1]"),
        test: "127.0.0.1",
        ..Reach::LOOPBACK
    };
    a_worker_pulls_and_is_pushed_to("dual", &reach, "::1", "127.0.0.1", &["127.0.0.1", "::1"]);
}

/// Every address is IPv6: the leader, what the worker pulls from and delivers to, and its receiver's sender.
#[test]
fn a_worker_pulls_and_is_pushed_to_over_ipv6() {
    if !has_ipv6("over_ipv6") {
        return;
    }
    let reach = Reach {
        bind: "::1",
        worker: None,
        test: "[::1]",
        ..Reach::LOOPBACK
    };
    a_worker_pulls_and_is_pushed_to("ipv6", &reach, "::1", "::1", &["::1"]);
}

/// A leader that does not listen on `127.0.0.1` is still where its own worker, told nothing, calls it.
#[test]
fn a_worker_told_nothing_reaches_a_leader_off_127_0_0_1() {
    // Linux answers on all of 127.0.0.0/8; a host that does not has nothing to test here.
    if std::net::TcpListener::bind("127.0.0.2:0").is_err() {
        eprintln!("off_127_0_0_1: skipped, this host does not listen on 127.0.0.2");
        return;
    }
    let reach = Reach {
        bind: "127.0.0.2",
        worker: None,
        test: "127.0.0.2",
        ..Reach::LOOPBACK
    };
    a_worker_pulls_and_is_pushed_to("off-loopback-one", &reach, "127.0.0.1", "127.0.0.1", &["127.0.0.1"]);
}

/// A worker-only process, not an all-in-one one: `SMELTR_LEADER_ENABLED` is unset, so nothing in this process ever
/// reaches `run_leader`'s startup. Every other TLS-over-HTTPS worker test in this file sets both roles and so
/// runs the leader's own startup path in the same process, which installs rustls's process-wide crypto provider --
/// masking a worker-only process that never does. This is the one process where a worker's fetch over HTTPS
/// really is the first thing in the process asking rustls to build a TLS client.
#[test]
fn a_standalone_worker_fetches_over_https_with_no_leader_role_in_its_own_process() {
    let (base, ca_pem, data_dir, _leader) = start_leader_tls();
    let agent = admin_agent(&ca_pem);

    let group_id = "https-fetch-only";
    let bundle: smeltr::config_file::FileConfig = serde_json::from_str(r#"{"version":1}"#).expect("an empty bundle");
    let deployed = deploy_to_group(&data_dir, group_id, &bundle);

    let code: serde_json::Value = agent
        .post(format!("{base}/api/enrollment-codes"))
        .send_json(serde_json::json!({}))
        .expect("minting an enrollment code succeeds")
        .body_mut()
        .read_json()
        .expect("valid JSON");
    let enroll_code = code["code"]["value"].as_str().expect("ok implies an enrollment code");

    let ca_path = temp_dir("https-only-ca").join("leader-ca.pem");
    std::fs::write(&ca_path, &ca_pem).unwrap();
    let state_dir = temp_dir("https-only-state");

    let mut worker = Command::new(env!("CARGO_BIN_EXE_smeltr"))
        .env("SMELTR_WORKER_ENABLED", "1")
        .env("SMELTR_LEADER_URL", &base)
        .env("SMELTR_LEADER_CA", ca_path.to_str().unwrap())
        .env("SMELTR_WORKER_GROUP", group_id)
        .env("SMELTR_WORKER_ENROLLMENT_CODE", enroll_code)
        .env("SMELTR_WORKER_STATE_DIR", state_dir.to_str().unwrap())
        .env("SMELTR_WORKER_THREAD_LIMIT", "1")
        .current_dir(&state_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr in its worker role, with no leader role in this process");

    let console = Arc::new(smeltr::sync::Mutex::new(String::new()));
    let sink = console.clone();
    let pipe = worker.stderr.take().expect("stderr is piped");
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
            let mut held = sink.lock();
            held.push_str(&line);
            held.push('\n');
        }
    });

    let reported = || -> Option<String> {
        let mut resp = agent.get(format!("{base}/api/workers")).call().ok()?;
        let parsed: serde_json::Value = resp.body_mut().read_json().ok()?;
        commit_reported(&parsed)
    };

    let commit = wait_for("the worker to report a commit", Duration::from_secs(45), || {
        reported().or_else(|| {
            if let Ok(Some(status)) = worker.try_wait() {
                panic!(
                    "the worker process exited early with {status:?}.\nworker console:\n{}",
                    console.lock()
                );
            }
            None
        })
    })
    .ok();

    let last_workers = agent
        .get(format!("{base}/api/workers"))
        .call()
        .ok()
        .and_then(|mut r| r.body_mut().read_json::<serde_json::Value>().ok());
    let _ = worker.kill();
    let _ = worker.wait();
    let Some(commit) = commit else {
        panic!(
            "the worker never reported a commit -- its fetch over HTTPS never landed.\nlast /api/workers: \
             {last_workers:#?}\nworker console:\n{}",
            console.lock()
        );
    };
    assert_eq!(
        commit, deployed,
        "the worker's own HTTPS fetch, in a process where nothing else touches rustls first, still lands the \
         commit the leader deployed"
    );
}

/// A TCP syslog receiver, whose senders hear nothing of what became of what they sent.
struct Unacknowledged {
    standalone: Standalone,
    at: std::net::SocketAddr,
}

impl Unacknowledged {
    /// One in a process of its own named `name`, delivering to `intake`.
    fn start(name: &str, intake: &str) -> Unacknowledged {
        let reach = Reach {
            receivers: Some("127.0.0.1"),
            ..Reach::LOOPBACK
        };
        let receiver = Unacknowledged {
            standalone: Standalone::start_reaching(name, &reach),
            at: free_loopback(),
        };
        let started = (receiver.standalone.running_runtime(Duration::from_secs(40)))
            .ok_or("no runtime".to_string())
            .and_then(|_| receiver.redeploy(&[receiver.source("sys")], intake));
        match started {
            Ok(()) => receiver,
            Err(e) => {
                receiver.standalone.finish(Err(e));
                unreachable!("finish panics on a failure")
            }
        }
    }

    /// Its source, under `id`.
    fn source(&self, id: &str) -> String {
        serde_json::json!({"id": id, "type": "syslogReceiver", "port": self.at.port(), "transport": "tcp",
                           "allowFrom": ["127.0.0.0/8"]})
        .to_string()
    }

    /// Deploys `sources` delivering to `intake`, and returns once a new runtime runs them.
    fn redeploy(&self, sources: &[String], intake: &str) -> Result<(), String> {
        let before = self.standalone.incarnation().unwrap_or(0);
        self.standalone.deploy(sources, intake)?;
        wait_for("the redeploy", Duration::from_secs(120), || {
            self.standalone.incarnation().filter(|n| *n > before)
        })
        .map(drop)
    }

    /// Sends records numbered from 0 until `most` are sent, or until the receiver has read nothing for some seconds.
    /// Returns how many were sent whole.
    fn send(&self, most: usize) -> Result<usize, String> {
        use std::io::Write;
        let mut sender = wait_for("the receiver", Duration::from_secs(60), || {
            std::net::TcpStream::connect(self.at).ok()
        })?;
        sender.set_write_timeout(Some(Duration::from_secs(8))).unwrap();
        let sent = (0..most).take_while(|n| {
            let record = format!("<13>rec-{n}-end {}\n", "x".repeat(200));
            sender.write_all(record.as_bytes()).is_ok()
        });
        Ok(sent.count())
    }
}

/// The numbers of the records in `bodies`, in order, each as often as it arrived.
fn numbers(bodies: &smeltr::sync::Mutex<Vec<String>>) -> Vec<usize> {
    let bodies = bodies.lock();
    let mut numbers: Vec<usize> = (bodies.iter())
        .flat_map(|body| body.split("rec-").skip(1))
        .filter_map(|record| record.split("-end").next()?.parse().ok())
        .collect();
    numbers.sort_unstable();
    numbers
}

/// How long a runtime is given to read what a test sent it and find its destination takes none of it.
const BLOCKS_WITHIN: Duration = Duration::from_secs(5);

/// Sends `most` records to a receiver whose destination `blocked` takes none, deploys one that does, and returns how
/// many were sent and which of them arrived.
fn sent_through_a_redeploy(name: &str, blocked: &str, most: usize) -> (usize, Vec<usize>) {
    let receiver = Unacknowledged::start(name, blocked);
    let (good, bodies) = collector("127.0.0.1");
    let mut sent = 0;
    let outcome = (|| {
        sent = receiver.send(most)?;
        std::thread::sleep(BLOCKS_WITHIN);
        receiver.redeploy(&[receiver.source("sys")], &good)?;
        let read_back = "took back the records its last runtime had not delivered";
        wait_for("the records read back", Duration::from_secs(60), || {
            receiver.standalone.said().contains(read_back).then_some(())
        })?;
        // Everything read back is delivered once nothing more arrives.
        let mut arrived = 0;
        wait_for("the records delivered", Duration::from_secs(60), || {
            std::thread::sleep(Duration::from_secs(2));
            let now = numbers(&bodies).len();
            (now > 0 && std::mem::replace(&mut arrived, now) == now).then_some(())
        })
    })();
    receiver.standalone.finish(outcome);
    (sent, numbers(&bodies))
}

/// Records a receiver answered for reach the destination a new deployment names, when the one before refused them.
#[test]
fn records_a_destination_refused_survive_the_redeploy_that_replaces_it() {
    let (refuses, _) = answering("127.0.0.1", "400 Bad Request");
    let (sent, arrived) = sent_through_a_redeploy("undelivered-refused", &refuses, 1000);
    assert_eq!(sent, 1000);
    assert!(arrived.into_iter().eq(0..sent), "every record sent");
}

/// The same when the destination cannot be reached.
#[test]
fn records_for_a_destination_that_is_down_survive_the_redeploy_that_replaces_it() {
    let (sent, arrived) = sent_through_a_redeploy("undelivered-down", "http://127.0.0.1:9/intake", 1000);
    assert_eq!(sent, 1000);
    assert!(arrived.into_iter().eq(0..sent), "every record sent");
}

/// A blocked receiver that holds all it has room for keeps all of it. What its operating system had received and it had
/// not read is lost with its connections, so what arrives is every record up to one.
#[test]
fn a_full_receivers_records_survive_a_redeploy() {
    let (refuses, _) = answering("127.0.0.1", "400 Bad Request");
    let (sent, arrived) = sent_through_a_redeploy("undelivered-full", &refuses, usize::MAX);
    let through = arrived.len();
    eprintln!("sent {sent}, arrived {through}");
    assert!(through > 1000 && through <= sent);
    assert!(
        arrived.into_iter().eq(0..through),
        "no record is missing between two that arrived"
    );
}

/// A receiver whose settings a deployment gets wrong keeps its saved records until a later deployment corrects the
/// settings.
#[test]
fn records_survive_a_deployment_that_refuses_their_receivers_settings() {
    let (refuses, _) = answering("127.0.0.1", "400 Bad Request");
    let receiver = Unacknowledged::start("undelivered-settings", &refuses);
    let (good, bodies) = collector("127.0.0.1");
    let outcome = (|| {
        receiver.send(10)?;
        std::thread::sleep(BLOCKS_WITHIN);
        let mut wrong: serde_json::Value = serde_json::from_str(&receiver.source("sys")).unwrap();
        wrong["idleTimeoutSecs"] = 0.into();
        receiver.redeploy(&[wrong.to_string()], &good)?;
        receiver.redeploy(&[receiver.source("sys")], &good)?;
        wait_for("the records delivered", Duration::from_secs(60), || {
            numbers(&bodies).into_iter().eq(0..10).then_some(())
        })
    })();
    receiver.standalone.finish(outcome);
}

/// A receiver removed, or replaced by another type of source, before its records were delivered loses them, and says
/// so.
#[test]
fn a_removed_receivers_records_are_counted_lost() {
    let (refuses, _) = answering("127.0.0.1", "400 Bad Request");
    let receiver = Unacknowledged::start("undelivered-removed", &refuses);
    let (good, bodies) = collector("127.0.0.1");
    let outcome = (|| {
        let metrics = r#"{"id":"sys","type":"metrics","bucketSeconds":1}"#.to_string();
        for (losses, instead) in [receiver.source("other"), metrics].into_iter().enumerate() {
            receiver.send(10)?;
            std::thread::sleep(BLOCKS_WITHIN);
            receiver.redeploy(&[instead], &good)?;
            wait_for("the loss logged", Duration::from_secs(30), || {
                let said = receiver.standalone.said();
                let lost = said.matches("a receiver was removed before its undelivered records were delivered");
                (lost.count() > losses).then_some(())
            })?;
            receiver.redeploy(&[receiver.source("sys")], &refuses)?;
        }
        // The source comes back: nothing of what it held before does.
        receiver.redeploy(&[receiver.source("sys")], &good)?;
        std::thread::sleep(BLOCKS_WITHIN);
        match numbers(&bodies).len() {
            0 => Ok(()),
            n => Err(format!("{n} records of a removed source arrived")),
        }
    })();
    receiver.standalone.finish(outcome);
}
