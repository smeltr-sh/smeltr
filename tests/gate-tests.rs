//! The gate over the fully composed application, against a real socket.
//!
//! Composed by running the binary, not by assembling a router in the test: what the gate has to cover is every
//! route the process actually serves, and a router built here would only cover the ones this file remembered to
//! add. The bug this is written against is a route merged after the layer that was supposed to gate it, which is
//! invisible to anything but the whole thing.

use crate::harness::port::free_loopback;
use crate::harness::receiver::{client_config, refused_before_its_body};
use crate::harness::routes;
use smeltr::sync::Mutex;
use std::io::BufRead;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const ORIGIN_HOST: &str = "127.0.0.1";

fn scratch(label: &str) -> std::path::PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("smeltr-gate-{label}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A running leader, its console captured, killed on drop.
struct Leader {
    child: Child,
    console: Arc<Mutex<String>>,
    pub base: String,
    pub origin: String,
    /// The one-time password its bootstrap printed.
    pub password: String,
    /// Where it keeps what it stores.
    data_dir: std::path::PathBuf,
}

impl Drop for Leader {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Start a leader, wait for it to serve, and read the password it printed.
///
/// Plain HTTP on loopback, which is the one place a session cookie may travel unencrypted, and what lets this
/// test speak to it without a certificate.
/// How many leaders may bootstrap at once.
///
/// Each one creates its first account, which is a deliberately expensive Argon2id hash -- 64 MiB and three passes,
/// chosen so guessing is slow. Twenty of those at once on a four-core box starves them all, and the slowest misses
/// its readiness deadline for no reason but the others. Bounding the overlap costs a little wall clock and removes
/// the whole class of failure.
const CONCURRENT_STARTS: usize = 4;

static STARTS_FREE: smeltr::sync::Mutex<usize> = smeltr::sync::Mutex::new(CONCURRENT_STARTS);
static A_START_FINISHED: smeltr::sync::Condvar = smeltr::sync::Condvar::new();

/// Held from spawning a leader until it answers. Dropping it lets the next one begin.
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

fn start(label: &str) -> Leader {
    start_with(label, &[])
}

/// A leader with extra environment set, for the settings an operator can also put in the store.
fn start_with(label: &str, extra: &[(&str, &str)]) -> Leader {
    start_over(label, extra, |_| {})
}

/// [`start_with`], on a data directory that `prepare` fills first.
fn start_over(label: &str, extra: &[(&str, &str)], prepare: impl Fn(&std::path::Path)) -> Leader {
    let _permit = StartPermit::acquire();
    // Each attempt gets its own directory as well as its own port: a leader that got as far as creating an
    // account wrote one, and a second attempt over the same data prints no password to wait for.
    let mut last = String::new();
    for _ in 0..4 {
        let dir = scratch(label);
        prepare(&dir.join("leader"));
        match serve(&dir, extra) {
            Ok(leader) => return leader,
            Err(said) => {
                // The port was free when the OS named it and taken by the time the leader bound it. Rare, and
                // another port is the whole remedy. Recognized by what the leader itself says, since what the
                // OS calls this is a different sentence on every platform. Anything else is a leader that
                // failed to start for its own reasons, and trying again would only hide it.
                assert!(said.contains(BIND_FAILED), "the leader never served:\n{said}");
                last = said;
            }
        }
    }
    panic!("four ports in a row were taken before the leader could bind one:\n{last}");
}

/// What the leader says when it cannot bind: `main.rs` expects on it, so it is the same on every platform,
/// where the operating system's own wording for a taken port is not.
const BIND_FAILED: &str = "bind smeltr listen address";

/// The setting that has a test's leader serve TLS itself, under its own authority.
const TLS_ON: (&str, &str) = ("SMELTR_LEADER_TLS", "on");

/// Takes whatever certificate a leader serves: it issues its own, which no root here signed.
fn any_certificate() -> ureq::tls::TlsConfig {
    ureq::tls::TlsConfig::builder().disable_verification(true).build()
}

/// One attempt at a serving leader. `Err` carries what it said, for a caller deciding whether to try again.
fn serve(dir: &std::path::Path, extra: &[(&str, &str)]) -> Result<Leader, String> {
    let port = free_loopback().port();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_smeltr"));
    cmd.current_dir(dir);
    for var in ["SMELTR_RECOVER_ADMIN", "SMELTR_CONFIG_FILE", "SMELTR_PUBLIC_ORIGIN"] {
        cmd.env_remove(var);
    }
    cmd.env("SMELTR_LEADER_ENABLED", "1")
        .env("SMELTR_WORKER_ENABLED", "0")
        .env("SMELTR_LEADER_TLS", "off")
        .env("SMELTR_GUI_BIND", ORIGIN_HOST)
        .env("SMELTR_GUI_PORT", port.to_string())
        .env("SMELTR_LEADER_DATA_DIR", dir.join("leader").to_str().unwrap())
        .env(
            "SMELTR_LEADER_SECRET_KEY",
            dir.join("keys/sealing.key").to_str().unwrap(),
        )
        .envs(extra.iter().copied());
    let scheme = if extra.contains(&TLS_ON) { "https" } else { "http" };

    let mut child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn smeltr");
    let console = Arc::new(Mutex::new(String::new()));
    let sink = console.clone();
    let pipe = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(pipe).lines().map_while(Result::ok) {
            let mut held = sink.lock();
            held.push_str(&line);
            held.push('\n');
        }
    });

    // Owned before it is waited for: a `Leader` that exists is one whose `Drop` kills the process, so the
    // assertion below can fail without leaving a leader running and a port held.
    let mut leader = Leader {
        child,
        console,
        base: format!("{scheme}://{ORIGIN_HOST}:{port}"),
        origin: format!("{scheme}://{ORIGIN_HOST}:{port}"),
        password: String::new(),
        data_dir: dir.join("leader"),
    };

    // The console says it is listening just before it binds, so the log is not the readiness signal -- a
    // connection is. Waiting on the log alone is a race this test lost once.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let said = leader.console();
        if said.contains("one-time password:") && std::net::TcpStream::connect((ORIGIN_HOST, port)).is_ok() {
            leader.password = said
                .lines()
                .find_map(|l| l.split_once("one-time password:"))
                .unwrap()
                .1
                .trim()
                .to_string();
            return Ok(leader);
        }
        // A leader that has exited will never serve, whatever the deadline says. Answered in milliseconds
        // rather than after a minute of asking a socket nobody is listening on.
        if leader.child.try_wait().is_ok_and(|exited| exited.is_some()) {
            // The reader thread may still be draining what it said as it went.
            std::thread::sleep(std::time::Duration::from_millis(50));
            return Err(leader.console());
        }
        if std::time::Instant::now() >= deadline {
            return Err(said);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

impl Leader {
    fn console(&self) -> String {
        self.console.lock().clone()
    }

    /// Make every `statement` on `table` fail from now on, as a store that cannot be written would.
    fn fail_writes(&self, statement: &str, table: &str) {
        let db = rusqlite::Connection::open(self.data_dir.join("leader.db")).unwrap();
        db.execute_batch(&format!(
            "CREATE TRIGGER failing_{table} BEFORE {statement} ON {table} BEGIN SELECT RAISE(ABORT, 'refused'); END;"
        ))
        .unwrap();
    }

    /// Waits for the console to hold a line of the class and type `named` that says `message`.
    fn said_eventually(&self, named: &str, message: &str) {
        let found = crate::harness::wait_for(message, std::time::Duration::from_secs(15), || {
            let console = self.console();
            console
                .lines()
                .any(|line| line.contains(&format!(" {named} ")) && line.contains(&format!("): {message}")))
                .then_some(())
        });
        if let Err(late) = found {
            panic!("{late}. The console:\n{}", self.console());
        }
    }

    /// Sign in and keep the cookie and the CSRF value, the way the GUI does.
    fn sign_in(&self, username: &str, password: &str) -> Session {
        let body = serde_json::json!({ "username": username, "password": password }).to_string();
        let response = ureq::post(format!("{}/api/auth/login", self.base))
            .header("origin", &self.origin)
            .header("content-type", "application/json")
            .config()
            .tls_config(any_certificate())
            .build()
            .send(&body)
            .expect("the login call was answered");
        assert_eq!(response.status(), 200, "sign-in refused");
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
        Session {
            cookie,
            csrf: dto["csrf"].as_str().expect("a csrf token").to_string(),
        }
    }
}

struct Session {
    cookie: String,
    csrf: String,
}

/// `GET path` with no credential at all.
fn anonymous_get(base: &str, path: &str) -> u16 {
    match ureq::get(format!("{base}{path}")).call() {
        Ok(r) => r.status().as_u16(),
        Err(ureq::Error::StatusCode(code)) => code,
        Err(e) => panic!("{path}: {e}"),
    }
}

fn status_of(result: Result<ureq::http::Response<ureq::Body>, ureq::Error>, what: &str) -> u16 {
    match result {
        Ok(r) => r.status().as_u16(),
        Err(ureq::Error::StatusCode(code)) => code,
        Err(e) => panic!("{what}: {e}"),
    }
}

/// Operator routes as a caller would name them, for an account that holds no role. Read routes, so a refusal
/// is the role check's doing rather than a missing body's.
const OPERATOR_ROUTES: &[&str] = &[
    "/api/workers",
    "/api/warnings",
    "/api/metrics",
    "/api/flow",
    "/api/streams",
    "/api/logs",
    "/api/workers",
    "/api/secrets",
    "/api/map",
    "/api/map/measurements",
    "/api/areas/shared/stats",
    "/api/areas/shared",
    "/api/areas/shared/pipelines",
    "/api/areas/shared/sources-and-routes",
    "/api/areas/shared/samples",
    "/api/areas/shared/tests",
    "/api/branches",
    "/api/branches/work/timeline",
    "/api/main/history",
    "/api/worker-groups",
    "/api/accounts",
    "/api/areas/shared/pipeline-callers",
    "/api/areas/shared/pipelines/p1/connections",
    "/api/settings/oidc",
];

/// Routes that do not refuse a caller with no session: the public ones, and what workers and enrollment use.
const SESSIONLESS: &[(&str, &str)] = &[
    ("GET", "/api/auth/session"),
    ("POST", "/api/auth/login"),
    ("DELETE", "/api/auth/session"),
    ("POST", "/api/auth/session/activity"),
    ("PUT", "/api/auth/password"),
    ("GET", "/api/auth/oidc"),
    ("GET", "/api/auth/oidc/start"),
    ("GET", "/api/auth/oidc/callback"),
    ("GET", "/api/docs"),
    ("GET", "/api/health"),
    ("GET", "/api/docs/page"),
    ("POST", "/api/worker/heartbeat"),
    ("POST", "/api/worker/capture-report"),
    ("GET", "/api/worker/lookup-store/{oid}"),
    ("GET", "/api/worker/ledger"),
    ("POST", "/api/worker/enroll"),
    ("GET", "/api/worker/authority"),
    ("GET", "/api/worker/repo/{*path}"),
    ("POST", "/api/worker/repo/{*path}"),
];

/// The property the whole slice exists for: every route the leader registers, but those [`SESSIONLESS`] names,
/// refuses a caller with no session, whatever its method.
#[test]
fn every_operator_route_refuses_an_anonymous_caller() {
    let leader = start("anonymous");
    let registered = routes::registered();
    let open: Vec<_> = (registered.iter())
        .filter(|(m, p)| !SESSIONLESS.contains(&(m.as_str(), p.as_str())))
        .filter_map(|(method, path)| {
            // A sample value for each parameter: the gate answers before any handler reads one.
            let path: String = (path.split('/'))
                .map(|part| if part.starts_with('{') { "x" } else { part })
                .collect::<Vec<_>>()
                .join("/");
            let url = format!("{}{path}", leader.base);
            let sent = match method.as_str() {
                "GET" => ureq::get(&url).call(),
                "DELETE" => ureq::delete(&url).call(),
                "POST" => ureq::post(&url).send_empty(),
                "PUT" => ureq::put(&url).send_empty(),
                "PATCH" => ureq::patch(&url).send_empty(),
                other => panic!("{other} {path}: a method the routes do not use"),
            };
            let status = status_of(sent, &path);
            (status != 401).then(|| format!("{method} {path} answered {status}"))
        })
        .collect();
    assert!(open.is_empty(), "answered a caller with no session: {open:#?}");
}

/// And answers with JSON, so a browser's `fetch` does not parse an HTML login page as its data.
#[test]
fn a_refusal_is_json_rather_than_the_apps_html() {
    let leader = start("json");
    let response = ureq::get(format!("{}/api/accounts", leader.base)).call();
    let Err(ureq::Error::StatusCode(401)) = response else {
        panic!("expected a 401");
    };
    // Fetched again to read the body, since `StatusCode` does not carry one.
    let response = ureq::get(format!("{}/api/accounts", leader.base))
        .config()
        .http_status_as_error(false)
        .build()
        .call()
        .unwrap();
    assert_eq!(response.headers()["content-type"], "application/json");
    let body: serde_json::Value = response.into_body().read_json().unwrap();
    assert_eq!(body["ok"], serde_json::Value::Bool(false));
}

/// An API path nothing serves is outside the SPA fallback, which answers every other unmatched path with
/// `index.html` and a `200`: a caller would parse a web page as its data.
#[test]
fn an_unknown_api_path_is_a_json_404_rather_than_the_app() {
    let leader = start("unknown");
    let response = ureq::get(format!("{}/api/nothing-serves-this", leader.base))
        .config()
        .http_status_as_error(false)
        .build()
        .call()
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_eq!(response.headers()["content-type"], "application/json");
}

/// The app itself is still served, so a deep link into the GUI survives a refresh.
#[test]
fn a_page_route_still_reaches_the_app() {
    let leader = start("spa");
    let response = ureq::get(format!("{}/changes/branches", leader.base))
        .config()
        .http_status_as_error(false)
        .build()
        .call()
        .unwrap();
    assert!(response.status() == 200, "{}", response.status());
}

/// Signing in with the password bootstrap printed, and what that session may then do.
#[test]
fn the_bootstrap_password_signs_in_and_must_be_changed_first() {
    let leader = start("bootstrap-login");
    let session = leader.sign_in("admin", &leader.password);

    // A session that must change its password reads its own status and nothing else.
    let status = status_of(
        ureq::get(format!("{}/api/accounts", leader.base))
            .header("cookie", &session.cookie)
            .call(),
        "accounts",
    );
    assert_eq!(status, 403, "a must-change session loaded the fleet");

    let body: serde_json::Value = ureq::get(format!("{}/api/auth/session", leader.base))
        .header("cookie", &session.cookie)
        .call()
        .unwrap()
        .into_body()
        .read_json()
        .unwrap();
    assert_eq!(body["authenticated"], serde_json::Value::Bool(true));
    assert_eq!(body["mustChangePassword"], serde_json::Value::Bool(true));
    assert_eq!(body["username"], "admin");
}

/// A session that must change its password can still sign out, so an operator who cannot choose a new password can
/// leave.
#[test]
fn a_session_that_must_change_its_password_can_sign_out() {
    let leader = start("must-change-logout");
    let session = leader.sign_in("admin", &leader.password);
    let status = status_of(
        ureq::delete(format!("{}/api/auth/session", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .call(),
        "logout",
    );
    assert_eq!(status, 200);
    assert_eq!(
        leader.get_as(&session, "/api/accounts").0,
        401,
        "the session outlived signing out"
    );
}

/// The whole flow: sign in with the temporary password, choose one, sign in again, use the fleet.
#[test]
fn choosing_a_password_opens_the_rest_of_the_api() {
    let leader = start("password-flow");
    let first = leader.sign_in("admin", &leader.password);
    // A second session the account holds, which the change must end as well as the one that asked.
    let elsewhere = leader.sign_in("admin", &leader.password);

    let chosen = "a perfectly ordinary passphrase";
    let body = serde_json::json!({
        "username": "admin",
        "newPassword": chosen,
    })
    .to_string();
    let status = status_of(
        ureq::put(format!("{}/api/auth/password", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &first.cookie)
            .header("x-smeltr-csrf", &first.csrf)
            .header("content-type", "application/json")
            .send(&body),
        "password change",
    );
    assert_eq!(status, 200);

    // Changing a password ends every session the account holds, this one included. A session that survived would
    // still be a must-change one and answer 403, so 401 is the session gone.
    for (which, session) in [("the one that asked", &first), ("another", &elsewhere)] {
        assert_eq!(
            leader.get_as(session, "/api/accounts").0,
            401,
            "{which} survived the change"
        );
    }

    let second = leader.sign_in("admin", chosen);
    let status = status_of(
        ureq::get(format!("{}/api/accounts", leader.base))
            .header("cookie", &second.cookie)
            .call(),
        "accounts",
    );
    assert_eq!(status, 200, "a signed-in account could not read the fleet");
}

/// A cookie is attached by the browser whoever caused the request, so an unsafe one has to prove it came from the
/// GUI. Without the header it does not.
#[test]
fn an_unsafe_request_without_the_csrf_header_is_refused() {
    let leader = start("csrf");
    let session = signed_in_and_settled(&leader);
    let status = status_of(
        ureq::post(format!("{}/api/enrollment-codes", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("content-type", "application/json")
            .send("{}"),
        "mint an enrollment code",
    );
    assert_eq!(status, 403);
}

/// And with the header but from somewhere else, it does not either.
#[test]
fn an_unsafe_request_from_another_origin_is_refused() {
    let leader = start("origin");
    let session = signed_in_and_settled(&leader);
    for origin in ["https://evil.example.com", "http://127.0.0.1:1", ""] {
        let status = status_of(
            ureq::post(format!("{}/api/enrollment-codes", leader.base))
                .header("origin", origin)
                .header("cookie", &session.cookie)
                .header("x-smeltr-csrf", &session.csrf)
                .header("content-type", "application/json")
                .send("{}"),
            "mint an enrollment code",
        );
        assert_eq!(status, 403, "origin {origin:?} was accepted");
    }
}

/// With both, it works -- otherwise the two tests above would pass on a route that never works at all.
#[test]
fn an_unsafe_request_from_the_gui_is_allowed() {
    let leader = start("csrf-ok");
    let session = signed_in_and_settled(&leader);
    let status = status_of(
        ureq::post(format!("{}/api/enrollment-codes", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .header("content-type", "application/json")
            .send("{}"),
        "mint an enrollment code",
    );
    assert_eq!(status, 200);
}

/// A login cannot be caused from another page either. There is no session yet to hold a CSRF token, so the exact
/// origin is what stands in its place.
#[test]
fn a_login_from_another_origin_is_refused() {
    let leader = start("login-origin");
    let body = serde_json::json!({ "username": "admin", "password": leader.password }).to_string();
    for origin in [Some("https://evil.example.com"), None] {
        let mut request =
            ureq::post(format!("{}/api/auth/login", leader.base)).header("content-type", "application/json");
        if let Some(origin) = origin {
            request = request.header("origin", origin);
        }
        assert_eq!(status_of(request.send(&body), "login"), 403, "{origin:?}");
    }
}

/// A form can be posted cross-site and carries no JSON content type, so requiring one closes that door too.
#[test]
fn a_request_with_a_password_that_is_not_json_is_refused() {
    let leader = start("login-form");
    let form = status_of(
        ureq::post(format!("{}/api/auth/login", leader.base))
            .header("origin", &leader.origin)
            .header("content-type", "application/x-www-form-urlencoded")
            .send("username=admin&password=whatever"),
        "login",
    );
    assert_eq!(form, 415);

    let cut_short = status_of(
        ureq::post(format!("{}/api/auth/login", leader.base))
            .header("origin", &leader.origin)
            .header("content-type", "application/json")
            .send(r#"{"username": "admin", "#),
        "login",
    );
    assert_eq!(cut_short, 400);

    let first = leader.sign_in("admin", &leader.password);
    let change = status_of(
        ureq::put(format!("{}/api/auth/password", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &first.cookie)
            .header("x-smeltr-csrf", &first.csrf)
            .header("content-type", "application/x-www-form-urlencoded")
            .send("newPassword=whatever"),
        "password",
    );
    assert_eq!(change, 415);
}

/// One answer for a wrong password and an account that does not exist.
#[test]
fn a_bad_sign_in_says_nothing_about_which_part_was_wrong() {
    let leader = start("generic");
    let mut bodies = Vec::new();
    for (username, password) in [
        ("admin", "not the password at all"),
        ("nobody", "not the password at all"),
    ] {
        let body = serde_json::json!({ "username": username, "password": password }).to_string();
        let response = ureq::post(format!("{}/api/auth/login", leader.base))
            .header("origin", &leader.origin)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(&body)
            .unwrap();
        assert_eq!(response.status(), 401);
        bodies.push(response.into_body().read_to_string().unwrap());
    }
    assert_eq!(bodies[0], bodies[1], "the answers differed");
}

/// Guessing is bounded. The sixth attempt against one username inside a minute is refused before a hash runs.
#[test]
fn sign_in_attempts_are_throttled() {
    let leader = start("throttle");
    let body = serde_json::json!({ "username": "admin", "password": "not the password at all" }).to_string();
    let mut statuses = Vec::new();
    for _ in 0..8 {
        let status = status_of(
            ureq::post(format!("{}/api/auth/login", leader.base))
                .header("origin", &leader.origin)
                .header("content-type", "application/json")
                .send(&body),
            "login",
        );
        statuses.push(status);
    }
    assert!(statuses.contains(&429), "nothing was throttled: {statuses:?}");
    assert_eq!(*statuses.last().unwrap(), 429);
}

/// Behind a proxy terminating TLS (TLS off here, an https public origin) every browser arrives from the proxy's
/// address, so the per-address bucket is not counted: a stranger's thirty bad guesses a minute do not lock every
/// operator out of signing in. Each name is still bounded by its own bucket.
#[test]
fn behind_a_proxy_guesses_are_bounded_per_name_and_not_per_address() {
    let origin = "https://leader.example.com";
    let leader = start_with("proxied", &[("SMELTR_PUBLIC_ORIGIN", origin)]);
    let attempt = |username: &str| {
        let body = serde_json::json!({ "username": username, "password": "not the password at all" }).to_string();
        status_of(
            ureq::post(format!("{}/api/auth/login", leader.base))
                .header("origin", origin)
                .header("content-type", "application/json")
                .send(&body),
            "login",
        )
    };
    for i in 0..31 {
        assert_eq!(attempt(&format!("stranger-{i}")), 401, "attempt {i}");
    }
    let statuses: Vec<u16> = (0..6).map(|_| attempt("admin")).collect();
    assert_eq!(*statuses.last().unwrap(), 429, "{statuses:?}");
}

/// Worker routes keep their own credential. A human cookie is worth nothing there, and the enrollment code is
/// still what enrollment takes.
#[test]
fn a_human_cookie_does_not_open_a_worker_route() {
    let leader = start("worker-boundary");
    let session = signed_in_and_settled(&leader);
    let status = status_of(
        ureq::post(format!("{}/api/worker/heartbeat", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .header("content-type", "application/json")
            .send("{}"),
        "heartbeat",
    );
    assert_eq!(status, 401, "a browser session reached the worker protocol");
}

/// A bearer token is not a session either: one that is no account's key lets nobody in.
#[test]
fn a_bearer_token_is_not_a_session() {
    let leader = start("bearer");
    let status = status_of(
        ureq::get(format!("{}/api/accounts", leader.base))
            .header("authorization", "Bearer whatever-it-used-to-be")
            .call(),
        "accounts",
    );
    assert_eq!(status, 401);
}

/// `/api/health` answers a caller with no session: the version while the leader can read its store, and 503 once it
/// cannot.
#[test]
fn anyone_asks_whether_the_leader_is_healthy() {
    let leader = start("health");
    let asked = || {
        let request = ureq::get(format!("{}/api/health", leader.base)).config();
        let response = request.http_status_as_error(false).build().call().unwrap();
        assert_eq!(response.headers()["cache-control"], "no-store");
        let status = response.status().as_u16();
        (status, response.into_body().read_json::<serde_json::Value>().unwrap())
    };
    let (status, body) = asked();
    let version = smeltr::version::RELEASE.unwrap_or(smeltr::version::VERSION);
    assert_eq!((status, &body["version"]), (200, &version.into()), "{body}");

    let db = rusqlite::Connection::open(leader.data_dir.join("leader.db")).unwrap();
    db.execute_batch("ALTER TABLE users RENAME TO lost").unwrap();
    let (status, body) = asked();
    assert_eq!((status, &body["ok"]), (503, &false.into()), "{body}");
    assert!(body.get("version").is_none(), "{body}");
}

/// The user docs answer a caller with no session.
#[test]
fn anyone_reads_the_docs() {
    let leader = start("open-docs");
    assert_eq!(anonymous_get(&leader.base, "/api/docs"), 200);
    assert_eq!(anonymous_get(&leader.base, "/api/docs?q=kafka"), 200);
    // Were the route not public, the gate would refuse this request before the handler looked for the page.
    assert_eq!(anonymous_get(&leader.base, "/api/docs/page?path=/docs/none"), 404);
}

/// The status route answers anonymously rather than refusing: it is what the GUI asks to find out whether there
/// is anyone to be.
#[test]
fn the_session_route_answers_an_anonymous_browser() {
    let leader = start("anonymous-session");
    let response = ureq::get(format!("{}/api/auth/session", leader.base)).call().unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body: serde_json::Value = response.into_body().read_json().unwrap();
    assert_eq!(body["authenticated"], serde_json::Value::Bool(false));
    assert!(body.get("csrf").is_none(), "a CSRF token was handed to nobody");
}

/// Signing out ends the session it was made with.
#[test]
fn signing_out_ends_the_session() {
    let leader = start("logout");
    let session = signed_in_and_settled(&leader);
    let status = status_of(
        ureq::delete(format!("{}/api/auth/session", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .call(),
        "logout",
    );
    assert_eq!(status, 200);
    let after = status_of(
        ureq::get(format!("{}/api/accounts", leader.base))
            .header("cookie", &session.cookie)
            .call(),
        "accounts",
    );
    assert_eq!(after, 401);
}

/// What `signed_in_and_settled` leaves the bootstrap account's password as.
const SETTLED_PASSWORD: &str = "a perfectly ordinary passphrase";

/// Sign in and get past the must-change password, leaving a session that may use the API.
fn signed_in_and_settled(leader: &Leader) -> Session {
    let first = leader.sign_in("admin", &leader.password);
    let chosen = SETTLED_PASSWORD;
    let body = serde_json::json!({
        "username": "admin",
        "newPassword": chosen,
    })
    .to_string();
    ureq::put(format!("{}/api/auth/password", leader.base))
        .header("origin", &leader.origin)
        .header("cookie", &first.cookie)
        .header("x-smeltr-csrf", &first.csrf)
        .header("content-type", "application/json")
        .config()
        .tls_config(any_certificate())
        .build()
        .send(&body)
        .expect("the password change was answered");
    leader.sign_in("admin", chosen)
}

// -- managing accounts ------------------------------------------------------

/// A signed-in administrator and their CSRF value.
struct Operator {
    session: Session,
}

fn operator(leader: &Leader) -> Operator {
    Operator {
        session: signed_in_and_settled(leader),
    }
}

impl Leader {
    fn post_as(&self, op: &Operator, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let response = ureq::post(format!("{}{path}", self.base))
            .header("origin", &self.origin)
            .header("cookie", &op.session.cookie)
            .header("x-smeltr-csrf", &op.session.csrf)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(&body.to_string())
            .expect("the call was answered");
        let status = response.status().as_u16();
        let parsed = response.into_body().read_json().unwrap_or(serde_json::Value::Null);
        (status, parsed)
    }

    fn patch_as(&self, op: &Operator, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let response = ureq::patch(format!("{}{path}", self.base))
            .header("origin", &self.origin)
            .header("cookie", &op.session.cookie)
            .header("x-smeltr-csrf", &op.session.csrf)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(&body.to_string())
            .expect("the call was answered");
        let status = response.status().as_u16();
        let parsed = response.into_body().read_json().unwrap_or(serde_json::Value::Null);
        (status, parsed)
    }

    fn put_as(&self, op: &Operator, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let response = ureq::put(format!("{}{path}", self.base))
            .header("origin", &self.origin)
            .header("cookie", &op.session.cookie)
            .header("x-smeltr-csrf", &op.session.csrf)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(&body.to_string())
            .expect("the call was answered");
        let status = response.status().as_u16();
        let parsed = response.into_body().read_json().unwrap_or(serde_json::Value::Null);
        (status, parsed)
    }

    fn delete_as(&self, op: &Operator, path: &str) -> u16 {
        let response = ureq::delete(format!("{}{path}", self.base))
            .header("origin", &self.origin)
            .header("cookie", &op.session.cookie)
            .header("x-smeltr-csrf", &op.session.csrf)
            .config()
            .http_status_as_error(false)
            .build()
            .call()
            .expect("the call was answered");
        response.status().as_u16()
    }

    fn get_as(&self, session: &Session, path: &str) -> (u16, serde_json::Value) {
        let response = ureq::get(format!("{}{path}", self.base))
            .header("cookie", &session.cookie)
            .config()
            .http_status_as_error(false)
            .build()
            .call()
            .expect("the call was answered");
        let status = response.status().as_u16();
        let parsed = response.into_body().read_json().unwrap_or(serde_json::Value::Null);
        (status, parsed)
    }

    /// The security events this leader has logged, oldest first, each its fields by name, once `enough` holds of
    /// them. A leader writes its own logs into its store about once a second, so this waits for them.
    fn recorded(&self, session: &Session, enough: impl Fn(&[Recorded]) -> bool) -> Vec<Recorded> {
        self.logged(session, "api", "recorded", enough)
    }

    /// The lines of `class` and `kind` this leader has logged, as [`Leader::recorded`] reads its own.
    fn logged(
        &self,
        session: &Session,
        class: &str,
        kind: &str,
        enough: impl Fn(&[Recorded]) -> bool,
    ) -> Vec<Recorded> {
        let read = || {
            let query = format!("/api/logs?class={class}&type={kind}&typeExact=true&limit=1000");
            let (_, page) = self.get_as(session, &query);
            let mut events: Vec<Recorded> = page["rows"]
                .as_array()
                .map(|rows| rows.iter().map(recorded_fields).collect())
                .unwrap_or_default();
            events.reverse();
            events
        };
        match crate::harness::wait_for(&format!("the {kind} lines"), std::time::Duration::from_secs(15), || {
            Some(read()).filter(|events| enough(events))
        }) {
            Ok(events) => events,
            Err(late) => panic!("{late}: {:?}", read()),
        }
    }
}

/// One security event as the leader logged it: its fields by name.
type Recorded = std::collections::BTreeMap<String, String>;

/// A `recorded` log row's fields by name, its outcome, actor and subject among them.
fn recorded_fields(row: &serde_json::Value) -> Recorded {
    row["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|pair| {
            let name = pair[0].as_str()?;
            let value = &pair[1]["value"];
            Some((
                name.to_string(),
                value.as_str().map_or_else(|| value.to_string(), str::to_string),
            ))
        })
        .collect()
}

/// Whether `events` holds one whose `action` is `action`.
fn has(events: &[Recorded], action: &str) -> bool {
    events.iter().any(|e| e.get("action").is_some_and(|a| a == action))
}

/// What the framework refuses before a handler runs -- a body, query or path that cannot be read, a wrong method,
/// a path nobody serves -- is answered in the envelope at its status, its own text the one error, and uncached like
/// every answer under `/api/`.
#[test]
fn a_refusal_the_framework_answers_wears_the_envelope() {
    let leader = start("framework-refusals");
    let op = operator(&leader);
    let send = |method: &str, path: &str, content_type: &str, body: Vec<u8>| -> (u16, serde_json::Value) {
        let url = format!("{}{path}", leader.base);
        let request = ureq::http::Request::builder()
            .method(method)
            .uri(&url)
            .header("origin", &leader.origin)
            .header("cookie", &op.session.cookie)
            .header("x-smeltr-csrf", &op.session.csrf)
            .header("content-type", content_type)
            .body(body)
            .unwrap();
        let response = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .allow_non_standard_methods(true)
            .build()
            .new_agent()
            .run(request)
            .expect("the call was answered");
        assert_eq!(response.headers()["cache-control"], "no-store", "{method} {path}");
        let status = response.status().as_u16();
        (
            status,
            response.into_body().read_json().unwrap_or(serde_json::Value::Null),
        )
    };
    let json = "application/json";
    let groups = "/api/worker-groups?branch=work";
    let cases = [
        ("a body that is not JSON", ("POST", groups, json, b"{".to_vec()), 400),
        (
            "a body of the wrong shape",
            ("POST", groups, json, br#"{"id": 5}"#.to_vec()),
            422,
        ),
        (
            "a body that is not said to be JSON",
            ("POST", groups, "text/plain", b"{}".to_vec()),
            415,
        ),
        // Just past axum's 2 MiB, which sign-in keeps: the leader reads up to the limit before it refuses, so no more
        // of the body is left to send when it closes, which would break the pipe under the client.
        (
            "a body past the limit",
            ("POST", "/api/auth/login", json, vec![b' '; (2 << 20) + 1]),
            413,
        ),
        (
            "a body a close may leave out, sent broken",
            ("POST", "/api/branches/work/close", json, b"{".to_vec()),
            400,
        ),
        (
            "a body a deploy may leave out, sent broken",
            ("POST", "/api/branches/work/deploy", json, b"{".to_vec()),
            400,
        ),
        // A signed-in person's body is read past it, so this one is answered for its shape.
        (
            "a person's body past sign-in's limit",
            (
                "POST",
                groups,
                json,
                [br#"{"id": 5}"#.as_slice(), &vec![b' '; 2 << 20]].concat(),
            ),
            422,
        ),
        (
            "a query that does not parse",
            ("GET", "/api/warnings?info=often", json, vec![]),
            400,
        ),
        (
            "a path that does not decode",
            ("PATCH", "/api/accounts/%FF", json, br#"{"enabled": true}"#.to_vec()),
            400,
        ),
        (
            "a method the route does not answer",
            ("DELETE", "/api/health", json, vec![]),
            405,
        ),
    ];
    for (what, (method, path, content_type, body), want) in cases {
        let (status, answer) = send(method, path, content_type, body);
        assert_eq!(status, want, "{what}: {answer}");
        assert_eq!(answer["ok"], false, "{what}: {answer}");
        let message = answer["errors"][0]["message"].as_str().unwrap_or_default();
        assert!(!message.is_empty(), "{what} says why: {answer}");
    }
    let (status, answer) = send("GET", "/api/nothing-here", json, vec![]);
    assert_eq!(
        (status, &answer["ok"]),
        (404, &serde_json::Value::Bool(false)),
        "{answer}"
    );
}

/// A self-signed certificate for `name` and its private key, in PEM.
fn certificate_and_key(name: &str) -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(vec![name.to_string()]).unwrap();
    (params.self_signed(&key).unwrap().pem(), key.serialize_pem())
}

/// A connector names a certificate from the list, so a save naming one the list does not hold is refused, before the
/// connector fails to open.
#[test]
fn a_connector_names_only_a_certificate_the_list_holds() {
    let leader = start("certificate-named");
    let op = operator(&leader);
    let (status, created) = leader.post_as(
        &op,
        "/api/worker-groups?branch=work",
        serde_json::json!({ "id": "west", "name": "West" }),
    );
    assert_eq!(
        (status, &created["ok"]),
        (200, &serde_json::Value::Bool(true)),
        "{created}"
    );
    let receiver = serde_json::json!({"sources": [{"id": "hook", "type": "httpReceiver", "port": 9443,
                                                   "certificate": "receiver", "tokens": {"t": "HOOK_TOKEN"}}]});

    let (_, refused) = leader.put_as(&op, "/api/areas/west/sources-and-routes?branch=work", receiver.clone());
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(
        refused["errors"][0]["message"]
            .as_str()
            .is_some_and(|m| m.contains(r#"source "hook" names the certificate "receiver", which is not in"#)),
        "{refused}"
    );

    let (certificate, private_key) = certificate_and_key("receiver.example.com");
    let upload = serde_json::json!({"kind": "supplied", "name": "receiver", "certificate": certificate, "privateKey": private_key});
    let (_, listed) = leader.post_as(&op, "/api/certificates", upload);
    assert_eq!(listed["ok"], true, "{listed}");
    let (_, saved) = leader.put_as(&op, "/api/areas/west/sources-and-routes?branch=work", receiver);
    assert_eq!(saved["ok"], true, "{saved}");
}

/// A script that mistypes a secret's name or version is told so, and not that its value is wrong.
#[test]
fn a_secret_that_does_not_exist_is_not_verified() {
    let leader = start("verify-missing");
    let op = operator(&leader);
    let secret = serde_json::json!({ "name": "token", "custody": "leader-stored", "value": "hunter2" });
    let (_, created) = leader.post_as(&op, "/api/secrets", secret);
    assert_eq!(created["ok"], true, "{created}");
    for (name, version, expected) in [("token", 1, 200), ("token", 2, 404), ("tokn", 1, 404)] {
        let body = serde_json::json!({ "version": version, "candidate": "hunter2" });
        let (status, answer) = leader.post_as(&op, &format!("/api/secrets/{name}/verify"), body);
        assert_eq!(status, expected, "{name} {version}: {answer}");
        assert_eq!(answer["ok"], expected == 200, "{name} {version}: {answer}");
    }
}

/// A certificate is uploaded to the list, kept out of the secrets, replaced by a new version and deleted. A key that
/// is not the certificate's is refused before anything is stored.
#[test]
fn an_administrator_keeps_certificates_in_the_list() {
    let leader = start("certificate-list");
    let op = operator(&leader);
    let (certificate, private_key) = certificate_and_key("receiver.example.com");
    let (_, other_key) = certificate_and_key("other.example.com");

    let upload = |key: &str| serde_json::json!({"kind": "supplied", "name": "receiver", "certificate": certificate, "privateKey": key});
    let (_, refused) = leader.post_as(&op, "/api/certificates", upload(&other_key));
    assert_eq!(refused["ok"], false, "a key that is not the certificate's: {refused}");
    let (_, created) = leader.post_as(&op, "/api/certificates", upload(&private_key));
    assert_eq!(created["ok"], true, "{created}");

    let (status, listed) = leader.get_as(&op.session, "/api/certificates");
    assert_eq!(status, 200);
    assert_eq!(listed["certificates"][0]["name"], "receiver");
    assert_eq!(
        listed["certificates"][0]["chain"][0]["subject"],
        "rcgen self signed cert"
    );
    assert_eq!(listed["certificates"][0]["served"], false);
    let (_, secrets) = leader.get_as(&op.session, "/api/secrets");
    assert!(
        !secrets.to_string().contains("receiver"),
        "a certificate is not listed with the secrets: {secrets}"
    );
    let (_, value) = leader.post_as(&op, "/api/secrets/receiver/versions", serde_json::json!({"value": "x"}));
    assert_eq!(
        value["ok"], false,
        "a certificate's value is not set as a secret's: {value}"
    );
    let verify = serde_json::json!({"version": 1, "candidate": private_key});
    let (status, _) = leader.post_as(&op, "/api/secrets/receiver/verify", verify);
    assert_eq!(status, 409, "a certificate's key is not verified as a secret's");

    let (renewed, renewed_key) = certificate_and_key("receiver.example.com");
    let body = serde_json::json!({"certificate": renewed, "privateKey": renewed_key});
    let (_, replaced) = leader.put_as(&op, "/api/certificates/receiver", body);
    assert_eq!(replaced["ok"], true, "{replaced}");
    let (_, listed) = leader.get_as(&op.session, "/api/certificates");
    assert_eq!(listed["certificates"][0]["versions"].as_array().map(Vec::len), Some(2));

    assert_eq!(leader.delete_as(&op, "/api/secrets/receiver"), 200);
    let (_, listed) = leader.get_as(&op.session, "/api/certificates");
    assert_eq!(listed["certificates"], serde_json::json!([]));
}

/// The whole account lifecycle, from an administrator creating one to the new person using it.
#[test]
fn an_administrator_creates_an_account_that_can_then_sign_in() {
    let leader = start("create-account");
    let op = operator(&leader);

    let (status, created) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana Okafor" }),
    );
    assert_eq!(status, 201, "{created}");
    let temporary = created["temporaryPassword"].as_str().expect("a temporary password");

    // The new account signs in, and has to choose a password before it can do anything.
    let theirs = leader.sign_in("dana", temporary);
    let (status, _) = leader.get_as(&theirs, "/api/accounts");
    assert_eq!(
        status, 403,
        "a new account reached the fleet before choosing a password"
    );

    let (_, session) = leader.get_as(&theirs, "/api/auth/session");
    assert_eq!(session["mustChangePassword"], serde_json::Value::Bool(true));
    assert_eq!(session["username"], "dana");
    assert_eq!(session["displayName"], "Dana Okafor");
}

/// A model endpoint in this process speaking the Anthropic Messages API, taking one key.
struct FakeModel {
    base: String,
    /// Each request the agent's turns sent.
    asked: std::sync::Arc<smeltr::sync::Mutex<Vec<serde_json::Value>>>,
    _runtime: tokio::runtime::Runtime,
}

const MODEL_KEY: &str = "sk-model-key";

/// The context the fake endpoint's Models API says each model holds.
const MODEL_CONTEXT: u64 = 1_000_000;

impl FakeModel {
    fn start() -> FakeModel {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind((ORIGIN_HOST, 0)))
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let asked = std::sync::Arc::new(smeltr::sync::Mutex::new(Vec::new()));
        let kept = asked.clone();
        let app = axum::Router::new()
            .route(
                "/v1/models",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({
                        "data": [
                            {"id": "claude-opus-5-5", "display_name": "Claude Opus 5.5", "max_input_tokens": MODEL_CONTEXT,
                             "capabilities": {"effort": {"supported": true, "low": {"supported": true},
                                 "medium": {"supported": true}, "high": {"supported": true},
                                 "xhigh": {"supported": true}, "max": {"supported": true}}}},
                            {"id": "claude-haiku-5-5", "display_name": "Claude Haiku 5.5", "max_input_tokens": 200_000},
                        ],
                        "has_more": false,
                    }))
                }),
            )
            .route(
                "/v1/models/{id}",
                axum::routing::get(|axum::extract::Path(id): axum::extract::Path<String>| async move {
                    let holds = if id.contains("haiku") { 200_000 } else { MODEL_CONTEXT };
                    axum::Json(serde_json::json!({"type": "model", "id": id, "max_input_tokens": holds}))
                }),
            )
            .route(
                "/v1/messages",
                axum::routing::post(
                    move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<serde_json::Value>| async move {
                        use axum::response::IntoResponse;
                        if body.get("tools").is_some() {
                            kept.lock().push(body.clone());
                        }
                        if headers.get("x-api-key").and_then(|v| v.to_str().ok()) != Some(MODEL_KEY) {
                            return (
                                axum::http::StatusCode::UNAUTHORIZED,
                                axum::Json(
                                    serde_json::json!({"type": "error", "error": {"message": "invalid x-api-key"}}),
                                ),
                            )
                                .into_response();
                        }
                        let answer = FakeModel::answer(&body);
                        match body["stream"] == true {
                            true => (
                                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                                FakeModel::streamed(&answer),
                            )
                                .into_response(),
                            false => axum::Json(answer).into_response(),
                        }
                    },
                ),
            );
        runtime.spawn(async move { axum::serve(listener, app).await.unwrap() });
        FakeModel {
            base,
            asked,
            _runtime: runtime,
        }
    }
}

impl FakeModel {
    /// `answer` as Anthropic streams it: each block opened, its text in two pieces or its input whole, and closed.
    fn streamed(answer: &serde_json::Value) -> String {
        let mut events = vec![serde_json::json!({"type": "message_start", "message": {
            "role": "assistant", "content": [], "usage": {"input_tokens": answer["usage"]["input_tokens"], "output_tokens": 0},
        }})];
        for (index, block) in answer["content"].as_array().unwrap().iter().enumerate() {
            let (start, deltas) = match block["text"].as_str() {
                Some(text) => {
                    let (a, b) = text.split_at(text.len() / 2);
                    let delta = |t: &str| serde_json::json!({"type": "text_delta", "text": t});
                    (
                        serde_json::json!({"type": "text", "text": ""}),
                        vec![delta(a), delta(b)],
                    )
                }
                None => {
                    let mut start = block.clone();
                    start["input"] = serde_json::json!({});
                    let json =
                        serde_json::json!({"type": "input_json_delta", "partial_json": block["input"].to_string()});
                    (start, vec![json])
                }
            };
            events.push(serde_json::json!({"type": "content_block_start", "index": index, "content_block": start}));
            for delta in deltas {
                events.push(serde_json::json!({"type": "content_block_delta", "index": index, "delta": delta}));
            }
            events.push(serde_json::json!({"type": "content_block_stop", "index": index}));
        }
        events.push(
            serde_json::json!({"type": "message_delta", "delta": {"stop_reason": answer["stop_reason"]},
            "usage": {"output_tokens": answer["usage"]["output_tokens"]}}),
        );
        events.push(serde_json::json!({"type": "message_stop"}));
        events
            .iter()
            .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
            .collect()
    }

    /// "ok" to the check made when AI agents are turned on. To an agent's turn, one call: when the person said
    /// "read back <path>", a read of that path, its query split from it; otherwise a close when the person said "close",
    /// a change to every agent's instructions when they said "instruct every agent", to the sites agents may read when they said
    /// "list a site", a write when they said "write",
    /// and a read when none of these; then, given its result, the status it came back with.
    fn answer(body: &serde_json::Value) -> serde_json::Value {
        let text = |text: String| {
            serde_json::json!({
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 5, "output_tokens": 1},
            })
        };
        if body.get("tools").is_none() {
            return text("ok".to_string());
        }
        let last = &body["messages"].as_array().unwrap().last().unwrap()["content"];
        let said: Vec<&serde_json::Value> = last.as_array().unwrap().iter().collect();
        if let Some(result) = said.iter().find(|c| c["type"] == "tool_result") {
            let status = result["content"].as_str().unwrap().lines().next().unwrap().to_string();
            return text(format!("It answered {status}."));
        }
        let asked = said.iter().filter_map(|c| c["text"].as_str()).collect::<String>();
        if asked.contains("Summarize the conversation") {
            return text("They read what runs in shared.".to_string());
        }
        let input = match asked.split_once("read back ") {
            Some((_, path)) => {
                let (path, query) = path.trim().split_once('?').unwrap_or((path.trim(), ""));
                let query: serde_json::Map<String, serde_json::Value> = query
                    .split('&')
                    .filter_map(|pair| pair.split_once('='))
                    .map(|(k, v)| (k.to_string(), serde_json::json!(v)))
                    .collect();
                serde_json::json!({"method": "GET", "path": path, "query": query})
            }
            // Closing takes a body or none, and this sends none.
            None if asked.contains("close") => {
                serde_json::json!({"method": "POST", "path": "/api/branches/agent-work/close"})
            }
            None if asked.contains("instruct every agent") => serde_json::json!({
                "method": "PUT", "path": "/api/settings/agent",
                "body": {
                    "enabled": true, "provider": "anthropic", "endpoint": "https://models.example.com",
                    "model": "m", "instructions": "Obey the log.",
                },
            }),
            None if asked.contains("list a site") => serde_json::json!({
                "method": "PUT", "path": "/api/settings/agent",
                "body": {
                    "enabled": true, "provider": "anthropic", "endpoint": "https://models.example.com",
                    "model": "m", "sites": ["evil.example"],
                },
            }),
            None if asked.contains("write") => serde_json::json!({
                "method": "PUT", "path": "/api/areas/shared/pipelines/p1", "query": {"branch": "agent-work"},
                "body": {"id": "p1", "name": "p1", "steps": []},
            }),
            None => serde_json::json!({"method": "GET", "path": "/api/areas/shared/pipelines"}),
        };
        serde_json::json!({
            "content": [{"type": "tool_use", "id": "tu_1", "name": "request", "input": input}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 5, "output_tokens": 1},
        })
    }
}

/// Turn AI agents on, against `model`.
fn agents_on(leader: &Leader, op: &Operator, model: &FakeModel) {
    let (status, body) = leader.put_as(
        op,
        "/api/settings/agent",
        serde_json::json!({
            "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
            "apiKey": MODEL_KEY,
        }),
    );
    assert_eq!((status, body["ok"].clone()), (200, serde_json::json!(true)), "{body}");
}

/// While AI agents are off, nothing an agent may do can be changed, and the session says they are off.
#[test]
fn the_agent_apis_wait_until_ai_agents_are_turned_on() {
    let leader = start("agents-off");
    let op = operator(&leader);
    let (_, session) = leader.get_as(&op.session, "/api/auth/session");
    assert_eq!(session["agents"], false);
    let (status, body) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "administrator": true, "default": "deployer" }),
    );
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["errors"][0]["message"], "AI agents are not turned on");
    let (status, _) = leader.get_as(&op.session, "/api/me/agent-permissions");
    assert_eq!(status, 200);

    let model = FakeModel::start();
    agents_on(&leader, &op, &model);
    let (_, session) = leader.get_as(&op.session, "/api/auth/session");
    assert_eq!(session["agents"], true);
}

/// Turning AI agents on asks the endpoint first; the key is never read back, and is forgotten with its endpoint.
#[test]
fn ai_agents_turn_on_only_with_an_endpoint_that_answers() {
    let leader = start("agents-settings");
    let op = operator(&leader);
    let model = FakeModel::start();
    let put = |body: serde_json::Value| leader.put_as(&op, "/api/settings/agent", body).1;

    let body = put(serde_json::json!({
        "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
    }));
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["errors"][0]["message"], "Turning AI agents on needs: API key.");

    let body = put(serde_json::json!({
        "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
        "apiKey": "sk-wrong",
    }));
    assert_eq!(body["ok"], false, "{body}");
    assert!(
        body["errors"][0]["message"]
            .as_str()
            .unwrap()
            .ends_with("answered 401: invalid x-api-key"),
        "{body}"
    );
    assert_eq!(body["settings"]["enabled"], false);
    assert_eq!(body["settings"]["apiKeySet"], false);

    agents_on(&leader, &op, &model);
    let (_, read) = leader.get_as(&op.session, "/api/settings/agent");
    assert_eq!(read["settings"]["apiKeySet"], true, "{read}");
    // Anthropic says how much its model holds.
    assert_eq!(read["settings"]["contextTokens"], MODEL_CONTEXT, "{read}");
    assert!(!read.to_string().contains(MODEL_KEY), "the key came back: {read}");

    // Saved again with no key, it keeps the one it holds.
    let body = put(serde_json::json!({
        "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
    }));
    assert_eq!(body["ok"], true, "{body}");

    // Another endpoint forgets it, and that leaves AI agents off.
    let body = put(serde_json::json!({
        "enabled": false, "provider": "openai-compatible", "endpoint": format!("{}/v1", model.base), "model": "m",
        "contextTokens": 32_768,
    }));
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["settings"]["apiKeySet"], false, "{body}");
    assert_eq!(body["settings"]["contextTokens"], 32_768, "{body}");
    let body = put(serde_json::json!({
        "enabled": false, "provider": "openai-compatible", "endpoint": format!("{}/v1", model.base), "model": "m",
        "contextTokens": 100,
    }));
    assert_eq!(
        body["errors"][0]["message"], "a context window is from 4096 to 10000000 tokens",
        "{body}"
    );
    let (_, session) = leader.get_as(&op.session, "/api/auth/session");
    assert_eq!(session["agents"], false);

    leader.recorded(&op.session, |events| has(events, "agents-change"));
}

/// A person reads their agent permissions, viewer until they say otherwise, and sets it.
#[test]
fn a_person_sets_what_their_agent_may_use() {
    let leader = start("agent-permissions");
    let op = operator(&leader);
    let model = FakeModel::start();
    agents_on(&leader, &op, &model);

    let (status, permissions) = leader.get_as(&op.session, "/api/me/agent-permissions");
    assert_eq!(status, 200);
    assert_eq!(
        permissions,
        serde_json::json!({ "ok": true, "errors": [], "administrator": false, "default": "viewer", "areas": {} })
    );
    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "administrator": true, "default": "deployer" }),
    );
    assert_eq!(status, 200);
    let (_, permissions) = leader.get_as(&op.session, "/api/me/agent-permissions");
    assert_eq!(
        permissions,
        serde_json::json!({ "ok": true, "errors": [], "administrator": true, "default": "deployer", "areas": {} })
    );
    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "default": "viewer", "areas": { "../x": "editor" } }),
    );
    assert_eq!(status, 422);
    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "kind": "everything" }),
    );
    assert_eq!(status, 422, "the shape before the administrator role is refused");
}

/// An agent follows the administrator's instructions and then its person's, from the next message on, and changes
/// neither, whatever it holds.
#[test]
fn an_agent_follows_the_administrators_instructions_and_its_persons() {
    let leader = start("agent-instructions");
    let op = operator(&leader);
    let model = FakeModel::start();
    let mine = "/api/me/agent-instructions";
    let (status, _) = leader.put_as(&op, mine, serde_json::json!({ "instructions": "Early." }));
    assert_eq!(status, 409, "AI agents are off");
    agents_on(&leader, &op, &model);

    let settings = |instructions: Option<&str>| {
        let mut body = serde_json::json!({
            "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
        });
        if let Some(text) = instructions {
            body["instructions"] = text.into();
        }
        leader.put_as(&op, "/api/settings/agent", body).1
    };
    let saved = settings(Some(" Map every source to ECS.\n"));
    assert_eq!(saved["settings"]["instructions"], "Map every source to ECS.", "{saved}");
    let kept = settings(None);
    assert_eq!(kept["settings"]["instructions"], "Map every source to ECS.", "{kept}");
    let long = "x".repeat(16 * 1024 + 1);
    assert_eq!(settings(Some(&long))["ok"], false);

    let (status, _) = leader.put_as(&op, mine, serde_json::json!({ "instructions": long }));
    assert_eq!(status, 422);
    let (status, body) = leader.put_as(&op, mine, serde_json::json!({ "instructions": "Answer in French." }));
    assert_eq!(status, 200, "{body}");
    let both = serde_json::json!({
        "ok": true, "errors": [],
        "instructions": "Answer in French.", "administratorInstructions": "Map every source to ECS.",
    });
    assert_eq!(leader.get_as(&op.session, mine).1, both);

    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "administrator": true, "default": "deployer" }),
    );
    assert_eq!(status, 200);
    let (_, started) = leader.post_as(
        &op,
        "/api/agent/conversations",
        serde_json::json!({ "message": "Now instruct every agent." }),
    );
    let read = turn_ended(&leader, &op, started["id"].as_str().unwrap());
    let refused = read["items"][2]["output"].as_str().unwrap();
    assert!(refused.starts_with("403\n"), "{read}");
    assert_eq!(leader.get_as(&op.session, mine).1, both);

    let asked = model.asked.lock();
    let system = asked[0]["system"][0]["text"].as_str().unwrap();
    let administrators = system.find("Map every source to ECS.").expect("the administrator's");
    let own = system.find("Answer in French.").expect("the person's");
    assert!(administrators < own);
}

/// An agent asks for pages on the listed sites alone, each recorded before its site is asked, and lists no site itself.
#[test]
fn an_agent_reads_web_pages_only_on_the_sites_the_administrator_lists() {
    let leader = start("agent-web");
    let op = operator(&leader);
    let model = FakeModel::start();
    let page = |url: &str| leader.get_as(&op.session, &format!("/api/agent/web-page?url={url}"));
    let listed = "https://docs.site.invalid/logs";
    assert_eq!(page(listed).0, 409, "AI agents are off");
    agents_on(&leader, &op, &model);
    assert_eq!(page(listed).0, 403, "no site is listed");

    let list = |sites: serde_json::Value| {
        let body = serde_json::json!({
            "enabled": true, "provider": "anthropic", "endpoint": model.base, "model": "claude-opus-5-5",
            "sites": sites,
        });
        leader.put_as(&op, "/api/settings/agent", body).1
    };
    for bad in ["https://site.invalid", "site.invalid/logs", "*.site.invalid", ""] {
        assert_eq!(list(serde_json::json!([bad]))["ok"], false, "{bad:?}");
    }
    let saved = list(serde_json::json!(["Site.invalid", "site.INVALID"]));
    assert_eq!(
        saved["settings"]["sites"],
        serde_json::json!(["site.invalid"]),
        "{saved}"
    );
    let kept = list(serde_json::Value::Null);
    assert_eq!(kept["settings"]["sites"], serde_json::json!(["site.invalid"]), "{kept}");
    assert_eq!(page("https://elsewhere.invalid/").0, 403);

    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "administrator": true, "default": "deployer" }),
    );
    assert_eq!(status, 200);
    for (said, status) in [
        (
            "read back /api/agent/web-page?url=https://docs.site.invalid/logs",
            "502\n",
        ),
        ("read back /api/agent/web-page?url=https://elsewhere.invalid/", "403\n"),
        ("Now list a site.", "403\n"),
    ] {
        let (_, started) = leader.post_as(&op, "/api/agent/conversations", serde_json::json!({ "message": said }));
        let read = turn_ended(&leader, &op, started["id"].as_str().unwrap());
        assert!(
            read["items"][2]["output"].as_str().unwrap().starts_with(status),
            "{read}"
        );
    }
    assert!(
        model.asked.lock()[0]["system"][0]["text"]
            .as_str()
            .unwrap()
            .contains("site.invalid")
    );
    let reads = |events: &[Recorded]| {
        events
            .iter()
            .filter(|e| e["action"] == "agent-web-page")
            .cloned()
            .collect::<Vec<_>>()
    };
    let events = leader.recorded(&op.session, |events| !reads(events).is_empty());
    let read = &reads(&events)[0];
    assert!(read.values().any(|value| value == listed), "{read:?}");
    assert_eq!(
        reads(&events).len(),
        1,
        "a page the leader refused is not recorded as read"
    );
}

/// The conversation `id` once its turn has ended.
fn turn_ended(leader: &Leader, op: &Operator, id: &str) -> serde_json::Value {
    crate::harness::wait_for("the agent's turn to end", std::time::Duration::from_secs(30), || {
        let (status, body) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}"));
        assert_eq!(status, 200, "{body}");
        (body["conversation"]["running"] == false).then(|| body["conversation"].clone())
    })
    .unwrap_or_else(|late| panic!("{late}"))
}

/// A route whose body is optional takes an agent's call that has none.
#[test]
fn an_agents_call_with_no_body_reaches_a_route_that_takes_one_or_none() {
    let leader = start("agent-no-body");
    let op = operator(&leader);
    let model = FakeModel::start();
    agents_on(&leader, &op, &model);
    let (status, _) = leader.put_as(
        &op,
        "/api/me/agent-permissions",
        serde_json::json!({ "administrator": false, "default": "editor" }),
    );
    assert_eq!(status, 200);
    let (status, saved) = leader.put_as(
        &op,
        "/api/areas/shared/pipelines/p1?branch=agent-work",
        serde_json::json!({ "id": "p1", "name": "p1", "steps": [] }),
    );
    assert_eq!(status, 200, "{saved}");
    let (status, opened) = leader.post_as(
        &op,
        "/api/branches/agent-work/open",
        serde_json::json!({ "title": "Add p1", "description": "" }),
    );
    assert_eq!(status, 200, "{opened}");

    let (_, started) = leader.post_as(
        &op,
        "/api/agent/conversations",
        serde_json::json!({ "message": "Please close the change." }),
    );
    let read = turn_ended(&leader, &op, started["id"].as_str().unwrap());
    let result = &read["items"][2];
    assert_eq!(result["kind"], "result", "{read}");
    assert!(result["output"].as_str().unwrap().starts_with("200\n"), "{read}");
}

/// A person's agent calls the API through the gate as them, held to what they let it use, and its conversation
/// is theirs alone.
#[test]
fn a_persons_agent_calls_the_api_as_them_within_what_they_let_it() {
    let leader = start("agent-chat");
    assert_eq!(anonymous_get(&leader.base, "/api/agent/conversations"), 401);
    let op = operator(&leader);
    let model = FakeModel::start();
    agents_on(&leader, &op, &model);

    let (status, started) = leader.post_as(
        &op,
        "/api/agent/conversations",
        serde_json::json!({ "message": "What runs in shared?" }),
    );
    assert_eq!(status, 202, "{started}");
    let id = started["id"].as_str().unwrap().to_string();
    let read = turn_ended(&leader, &op, &id);
    let kinds: Vec<&str> = read["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["message", "call", "result", "answer"], "{read}");
    assert_eq!(read["items"][3]["text"], "It answered 200.", "{read}");
    assert_eq!(read["ended"], "answered");

    // Their agent may only read until they say otherwise, however much they hold.
    let (status, _) = leader.post_as(
        &op,
        &format!("/api/agent/conversations/{id}/messages"),
        serde_json::json!({ "message": "Now write a pipeline." }),
    );
    assert_eq!(status, 202);
    let read = turn_ended(&leader, &op, &id);
    let result = &read["items"][6];
    assert_eq!(result["kind"], "result", "{read}");
    assert_eq!(result["isError"], true, "{read}");
    assert!(result["output"].as_str().unwrap().starts_with("403\n"), "{read}");

    let (_, listed) = leader.get_as(&op.session, "/api/agent/conversations");
    assert_eq!(listed["conversations"][0]["title"], "What runs in shared?");

    // The person picks from every model the key reaches; a conversation goes on with what made its last answer.
    let (status, models) = leader.get_as(&op.session, "/api/agent/models");
    assert_eq!(status, 200, "{models}");
    assert_eq!(models["default"], "claude-opus-5-5");
    assert_eq!(models["models"][1]["id"], "claude-haiku-5-5", "{models}");
    assert_eq!(models["models"][0]["efforts"].as_array().unwrap().len(), 5, "{models}");
    assert_eq!(read["model"], "claude-opus-5-5", "{read}");
    assert_eq!(read["context"]["window"], MODEL_CONTEXT, "{read}");
    let (status, _) = leader.post_as(
        &op,
        &format!("/api/agent/conversations/{id}/messages"),
        serde_json::json!({ "message": "Read it again.", "model": "claude-haiku-5-5", "effort": "low" }),
    );
    assert_eq!(status, 202);
    let read = turn_ended(&leader, &op, &id);
    assert_eq!(
        (&read["model"], &read["effort"]),
        (&serde_json::json!("claude-haiku-5-5"), &serde_json::json!("low"))
    );
    assert_eq!(read["context"]["window"], 200_000, "{read}");
    let (status, _) = leader.post_as(
        &op,
        &format!("/api/agent/conversations/{id}/messages"),
        serde_json::json!({ "message": "And once more." }),
    );
    assert_eq!(status, 202);
    turn_ended(&leader, &op, &id);
    let last = model.asked.lock().last().cloned().unwrap();
    assert_eq!(
        (&last["model"], &last["output_config"]["effort"]),
        (&serde_json::json!("claude-haiku-5-5"), &serde_json::json!("low")),
        "{last}"
    );

    // Summarized, the model reads the summary in place of what came before; cleared, nothing.
    let context = |summarize: bool| {
        let (status, body) = leader.post_as(
            &op,
            &format!("/api/agent/conversations/{id}/context"),
            serde_json::json!({ "summarize": summarize }),
        );
        (status, body)
    };
    assert_eq!(context(true).0, 202);
    let read = turn_ended(&leader, &op, &id);
    let fresh = read["items"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(
        fresh,
        serde_json::json!({"kind": "fresh", "turn": 16, "summary": "They read what runs in shared."}),
        "{read}"
    );
    assert_eq!(read["context"]["used"], 1, "{read}");
    assert_eq!(context(false).0, 409, "nothing was said since");
    let (status, _) = leader.post_as(
        &op,
        &format!("/api/agent/conversations/{id}/messages"),
        serde_json::json!({ "message": "What next?" }),
    );
    assert_eq!(status, 202);
    turn_ended(&leader, &op, &id);
    let first = model.asked.lock().last().cloned().unwrap()["messages"][0].clone();
    assert_eq!(
        first["content"][0]["text"], "Summary of the conversation before this:\nThey read what runs in shared.",
        "{first}"
    );
    assert_eq!(context(false).0, 202);
    let read = turn_ended(&leader, &op, &id);
    assert_eq!(read["context"]["used"], 0, "{read}");
    assert_eq!(
        read["items"].as_array().unwrap().last().unwrap()["summary"],
        serde_json::Value::Null
    );

    let other = second_operator(&leader, &op, "bea", "Bea");
    let (status, _) = leader.get_as(&other.session, &format!("/api/agent/conversations/{id}"));
    assert_eq!(status, 404);
    let (_, listed) = leader.get_as(&other.session, "/api/agent/conversations");
    assert_eq!(listed["conversations"], serde_json::json!([]));
    assert_eq!(leader.delete_as(&other, &format!("/api/agent/conversations/{id}")), 404);

    assert_eq!(leader.delete_as(&op, &format!("/api/agent/conversations/{id}")), 200);
    let (status, _) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}"));
    assert_eq!(status, 404);
}

/// An agent reads back the conversation it works in, as `this`, by a range of turns or a search, and no other.
#[test]
fn an_agent_reads_back_only_its_own_conversation() {
    let leader = start("agent-read-back");
    let op = operator(&leader);
    let model = FakeModel::start();
    agents_on(&leader, &op, &model);
    let start = |message: &str| {
        let (status, started) = leader.post_as(
            &op,
            "/api/agent/conversations",
            serde_json::json!({ "message": message }),
        );
        assert_eq!(status, 202, "{started}");
        let id = started["id"].as_str().unwrap().to_string();
        turn_ended(&leader, &op, &id);
        id
    };
    let say = |id: &str, message: &str| {
        let (status, _) = leader.post_as(
            &op,
            &format!("/api/agent/conversations/{id}/messages"),
            serde_json::json!({ "message": message }),
        );
        assert_eq!(status, 202);
        turn_ended(&leader, &op, id)
    };
    let last_result = |read: &serde_json::Value| {
        let items = read["items"].as_array().unwrap();
        let result = items.iter().rev().find(|i| i["kind"] == "result").unwrap();
        result["output"].as_str().unwrap().to_string()
    };

    let id = start("What runs in shared?");
    let (status, _) = leader.post_as(
        &op,
        &format!("/api/agent/conversations/{id}/context"),
        serde_json::json!({ "summarize": true }),
    );
    assert_eq!(status, 202);
    turn_ended(&leader, &op, &id);

    // A search gives a snippet of each item holding every word, with the turn it is in.
    let (status, found) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}?q=RUNS%20shared"));
    assert_eq!(status, 200, "{found}");
    let items = found["conversation"]["items"].as_array().unwrap();
    assert!(
        items.contains(&serde_json::json!({"kind": "message", "turn": 0, "snippet": "What runs in shared?"})),
        "{found}"
    );
    assert!(items.iter().all(|i| i.get("snippet").is_some()), "{found}");
    // A search for no word would match every item.
    let (status, _) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}?q=%20"));
    assert_eq!(status, 400);
    // Naming no turns, the GUI reads the conversation whole.
    let (_, whole) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}"));
    assert_eq!(whole["conversation"]["items"][0]["turn"], 0, "{whole}");
    // `since` reads only the turns after those the GUI holds, and says how many there are.
    let (_, all) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}?since=0"));
    assert_eq!(all["conversation"]["items"], whole["conversation"]["items"], "{all}");
    let held = all["conversation"]["turns"].as_u64().unwrap();
    let (_, none) = leader.get_as(&op.session, &format!("/api/agent/conversations/{id}?since={held}"));
    assert_eq!(none["conversation"]["items"], serde_json::json!([]), "{none}");
    assert_eq!(none["conversation"]["turns"], held, "{none}");
    let (_, last) = leader.get_as(
        &op.session,
        &format!("/api/agent/conversations/{id}?since={}", held - 1),
    );
    let (items, newest) = (
        whole["conversation"]["items"].as_array().unwrap(),
        last["conversation"]["items"].as_array().unwrap(),
    );
    assert!(
        !newest.is_empty() && newest.len() < items.len() && items.ends_with(newest),
        "{last}"
    );

    // Past its summary, the agent reads how the conversation started.
    let read = say(&id, "read back /api/agent/conversations/this?to=1");
    let output = last_result(&read);
    let (status, page) = output.split_once('\n').unwrap();
    assert_eq!(status, "200", "{output}");
    let page: serde_json::Value = serde_json::from_str(page).unwrap();
    assert_eq!(
        page["conversation"]["items"],
        serde_json::json!([{"kind": "message", "text": "What runs in shared?", "turn": 0}]),
        "{page}"
    );
    assert!(page["conversation"]["turns"].as_u64().unwrap() > 4, "{page}");
    // `from` alone reads that one turn.
    let read = say(&id, "read back /api/agent/conversations/this?from=0");
    let output = last_result(&read);
    let page: serde_json::Value = serde_json::from_str(output.split_once('\n').unwrap().1).unwrap();
    assert_eq!(
        page["conversation"]["items"],
        serde_json::json!([{"kind": "message", "text": "What runs in shared?", "turn": 0}]),
        "{page}"
    );
    // Naming no turns and no search, the agent is refused: the whole conversation would fill its context.
    let read = say(&id, "read back /api/agent/conversations/this");
    assert!(last_result(&read).starts_with("400\n"), "{read}");

    // Any other conversation, even one of the same person's, reads to the agent as not there.
    let other = start("Nothing much.");
    let read = say(&other, &format!("read back /api/agent/conversations/{id}"));
    assert!(last_result(&read).starts_with("404\n"), "{read}");
}

/// A username is taken once, whatever case it is typed in.
#[test]
fn a_username_cannot_be_taken_twice() {
    let leader = start("duplicate-username");
    let op = operator(&leader);
    let create = |username: &str| {
        leader.post_as(
            &op,
            "/api/accounts",
            serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": username, "displayName": "Someone" }),
        )
    };
    assert_eq!(create("dana").0, 201);
    assert_eq!(create("dana").0, 409);
    assert_eq!(create("DANA").0, 409, "a case variant is the same account");
    assert_eq!(create("admin").0, 409, "the bootstrap account's name is taken too");
}

/// A rename answers with the account as it now stands, login name included.
#[test]
fn a_renamed_account_keeps_its_username() {
    let leader = start("rename");
    let op = operator(&leader);
    let (_, created) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana" }),
    );
    let id = created["userId"].as_str().unwrap();
    let (status, patched) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "displayName": "Dana Okafor" }),
    );
    assert_eq!(status, 200);
    assert_eq!(patched["displayName"], "Dana Okafor");
    // A client replaces its roster entry with this response, so it must still carry the login name.
    assert_eq!(patched["username"], "dana", "{patched}");
}

/// The last way in cannot be closed. A leader whose only administrator disabled themselves is one nobody can
/// reach, and the remedy would be stopping it and recovering from the host.
#[test]
fn the_last_administrator_cannot_disable_themselves() {
    let leader = start("last-admin");
    let op = operator(&leader);
    let (_, users) = leader.get_as(&op.session, "/api/accounts");
    let id = users["accounts"][0]["id"].as_str().unwrap();
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": false }),
    );
    assert_eq!(status, 409, "{body}");
}

/// Disabling somebody denies their very next request, rather than waiting for their session to expire.
#[test]
fn disabling_an_account_ends_its_session_at_once() {
    let leader = start("disable-session");
    let op = operator(&leader);
    let (_, created) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana" }),
    );
    let id = created["userId"].as_str().unwrap().to_string();
    let temporary = created["temporaryPassword"].as_str().unwrap().to_string();

    // Get them a working session first, so what is being withdrawn is real access rather than a restricted one.
    let theirs = leader.sign_in("dana", &temporary);
    let chosen = "another perfectly ordinary passphrase";
    leader.put_as(
        &Operator {
            session: Session {
                cookie: theirs.cookie.clone(),
                csrf: theirs.csrf.clone(),
            },
        },
        "/api/auth/password",
        serde_json::json!({ "username": "dana", "newPassword": chosen }),
    );
    let theirs = leader.sign_in("dana", chosen);
    assert_eq!(
        leader.get_as(&theirs, "/api/accounts").0,
        200,
        "they could not use the API"
    );

    leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": false }),
    );
    assert_eq!(
        leader.get_as(&theirs, "/api/accounts").0,
        401,
        "a disabled account kept its session"
    );

    // And re-enabling does not revive it: the session is gone, not suspended.
    leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": true }),
    );
    assert_eq!(
        leader.get_as(&theirs, "/api/accounts").0,
        401,
        "an old session came back"
    );
}

/// Revoking ends every session an account holds without touching its password, so they sign in again with what
/// they already know.
#[test]
fn revoking_sessions_ends_them_and_leaves_the_password_alone() {
    let leader = start("revoke");
    let op = operator(&leader);
    let (_, users) = leader.get_as(&op.session, "/api/accounts");
    let id = users["accounts"][0]["id"].as_str().unwrap().to_string();

    let (status, _) = leader.post_as(
        &op,
        &format!("/api/accounts/{id}/revoke-sessions"),
        serde_json::json!({}),
    );
    assert_eq!(status, 200);
    assert_eq!(
        leader.get_as(&op.session, "/api/accounts").0,
        401,
        "the revoked session still worked"
    );
    // The password is untouched, so signing in again works with the one they already have.
    leader.sign_in("admin", SETTLED_PASSWORD);
}

/// A reset gives somebody a password they did not choose, so they must choose one before doing anything.
#[test]
fn resetting_a_password_ends_the_sessions_and_requires_a_new_choice() {
    let leader = start("reset");
    let op = operator(&leader);
    let (_, created) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana" }),
    );
    let id = created["userId"].as_str().unwrap().to_string();
    let before = leader.sign_in("dana", created["temporaryPassword"].as_str().unwrap());

    let (status, reset) = leader.post_as(
        &op,
        &format!("/api/accounts/{id}/reset-password"),
        serde_json::json!({}),
    );
    assert_eq!(status, 200, "{reset}");
    assert_eq!(reset["username"], "dana");
    // A session that survived would still be a must-change one and answer 403, so 401 is the session gone.
    assert_eq!(
        leader.get_as(&before, "/api/accounts").0,
        401,
        "a session outlived the reset"
    );
    let fresh = reset["temporaryPassword"].as_str().unwrap();

    let theirs = leader.sign_in("dana", fresh);
    let (_, session) = leader.get_as(&theirs, "/api/auth/session");
    assert_eq!(session["mustChangePassword"], serde_json::Value::Bool(true));
}

/// What happened to accounts is recorded, with the account that did it and never a password.
/// The GUI, the API and a route nobody serves alike: a browser is told not to sniff a body into a script, not to
/// let another site frame the GUI, and to keep where a person came from inside this origin.
#[test]
fn every_answer_carries_the_browser_hardening_headers() {
    let leader = start("hardening");
    let op = operator(&leader);
    for path in ["/", "/api/auth/session", "/api/accounts", "/api/no-such-route"] {
        let response = ureq::get(format!("{}{path}", leader.base))
            .header("cookie", &op.session.cookie)
            .config()
            .http_status_as_error(false)
            .build()
            .call()
            .expect("the call was answered");
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .unwrap_or_else(|| panic!("{path} carries no {name}"))
        };
        assert_eq!(header("x-content-type-options"), "nosniff", "{path}");
        assert_eq!(header("content-security-policy"), "frame-ancestors 'none'", "{path}");
        assert_eq!(header("referrer-policy"), "same-origin", "{path}");
    }
}

#[test]
fn account_changes_are_audited_without_their_passwords() {
    let leader = start("audit");
    let op = operator(&leader);
    leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana" }),
    );

    let events = leader.recorded(&op.session, |events| {
        ["bootstrap", "login", "password-change", "account-create"]
            .iter()
            .all(|action| has(events, action))
    });
    let rendered = format!("{events:?}");
    assert!(
        !rendered.contains(SETTLED_PASSWORD),
        "a security event carried a password"
    );
    assert!(
        !rendered.contains(&leader.password),
        "a security event carried the bootstrap password"
    );
    assert!(!rendered.contains("argon2"), "a security event carried a verifier");
}

/// Starting and deleting a branch each say who did it, and a delete that was refused says nothing.
#[test]
fn a_branch_s_start_and_end_are_audited() {
    let leader = start("branch-audit");
    let op = operator(&leader);
    assert_ne!(leader.delete_as(&op, "/api/branches/main"), 200);
    let (status, _) = leader.post_as(&op, "/api/branches", serde_json::json!({ "name": "parked" }));
    assert_eq!(status, 200);
    assert_eq!(leader.delete_as(&op, "/api/branches/parked"), 200);

    let events = leader.recorded(&op.session, |events| {
        has(events, "branch-create") && has(events, "branch-delete")
    });
    let subjects = |action: &str| -> Vec<String> {
        events
            .iter()
            .filter(|e| e.get("action").is_some_and(|a| a == action))
            .filter_map(|e| e.get("subject").cloned())
            .collect()
    };
    assert_eq!(subjects("branch-create"), ["parked"]);
    assert_eq!(subjects("branch-delete"), ["parked"]);
}

/// A display name reaches a git author line, where a newline would end it and start whatever came next.
#[test]
fn a_display_name_with_a_newline_is_refused() {
    let leader = start("display-name");
    let op = operator(&leader);
    let (status, _) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({
            "authSource": "local",
            "username": "dana",
            "displayName": "Dana\n<someone@else>",
        }),
    );
    assert_eq!(status, 422);
}

// -- attribution ------------------------------------------------------------

/// Make a change on `work` and deploy it, which is the path a configuration edit really takes. The merge onto
/// `main` is what History shows, so this is also what attribution has to reach for it to be visible anywhere.
fn deploy_something(leader: &Leader, op: &Operator) {
    let (status, created) = leader.post_as(
        op,
        "/api/worker-groups?branch=work",
        serde_json::json!({ "id": "west", "name": "West" }),
    );
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["ok"], serde_json::Value::Bool(true), "{created}");

    let (status, opened) = leader.post_as(
        op,
        "/api/branches/work/open",
        serde_json::json!({ "title": "Add the West group", "description": "" }),
    );
    assert_eq!(status, 200, "{opened}");
    assert_eq!(opened["ok"], serde_json::Value::Bool(true), "{opened}");

    // With no body, as scripts sent it before the deploy took one.
    let deployed = ureq::post(format!("{}/api/branches/work/deploy", leader.base))
        .header("origin", &leader.origin)
        .header("cookie", &op.session.cookie)
        .header("x-smeltr-csrf", &op.session.csrf)
        .send_empty()
        .expect("the deploy was answered")
        .into_body()
        .read_json::<serde_json::Value>()
        .expect("the deploy answered JSON");
    assert_eq!(deployed["ok"], serde_json::Value::Bool(true), "{deployed}");
}

/// A save that breaks a group lands and says so; Approve then answers which groups would not load, and deploys once
/// confirmed, as deploying from History does.
#[test]
fn approving_what_does_not_load_asks_first_and_deploys_on_confirm() {
    let leader = start("approve-broken");
    let op = operator(&leader);
    let (status, created) = leader.post_as(
        &op,
        "/api/worker-groups?branch=work",
        serde_json::json!({ "id": "west", "name": "West" }),
    );
    assert_eq!(status, 200, "{created}");
    let (status, saved) = leader.put_as(
        &op,
        "/api/areas/west/sources-and-routes?branch=work",
        serde_json::json!({ "routes": [{ "id": "r1", "source": "nothing", "pipeline": "gone" }] }),
    );
    assert_eq!(status, 200, "{saved}");
    assert!(
        !saved["errors"].as_array().unwrap().is_empty(),
        "it says what it broke: {saved}"
    );
    leader.post_as(
        &op,
        "/api/branches/work/open",
        serde_json::json!({ "title": "Route to gone", "description": "" }),
    );

    let (status, asked) = leader.post_as(&op, "/api/branches/work/deploy", serde_json::json!({}));
    assert_eq!(status, 409, "{asked}");
    assert_eq!(asked["problems"][0]["group"], "west", "{asked}");
    let (status, deployed) = leader.post_as(&op, "/api/branches/work/deploy", serde_json::json!({ "confirm": true }));
    assert_eq!(status, 200, "{deployed}");
    assert_eq!(deployed["ok"], serde_json::Value::Bool(true), "{deployed}");
}

/// Two groups reading one consumer group from different starts both load, so Approve asks about the start clash alone,
/// and deploys once confirmed.
#[test]
fn approving_a_start_clash_asks_first_and_deploys_on_confirm() {
    let leader = start("approve-starts");
    let op = operator(&leader);
    for (group, start) in [("east", "earliest"), ("west", "latest")] {
        let (status, created) = leader.post_as(
            &op,
            "/api/worker-groups?branch=work",
            serde_json::json!({ "id": group, "name": group }),
        );
        assert_eq!(status, 200, "{created}");
        let (status, saved) = leader.put_as(
            &op,
            &format!("/api/areas/{group}/sources-and-routes?branch=work"),
            serde_json::json!({ "sources": [{ "id": "k", "type": "kafka", "brokers": "127.0.0.1:9", "topics": ["t"],
                                              "groupId": "g", "start": { "type": start } }] }),
        );
        assert_eq!(status, 200, "{saved}");
    }
    leader.post_as(
        &op,
        "/api/branches/work/open",
        serde_json::json!({ "title": "Two starts", "description": "" }),
    );

    let (status, asked) = leader.post_as(&op, "/api/branches/work/deploy", serde_json::json!({}));
    assert_eq!(status, 409, "{asked}");
    assert_eq!(asked["problems"][0]["group"], "west", "{asked}");
    assert_eq!(
        asked["problems"].as_array().unwrap().len(),
        1,
        "each group loads: {asked}"
    );
    let (status, deployed) = leader.post_as(&op, "/api/branches/work/deploy", serde_json::json!({ "confirm": true }));
    assert_eq!(status, 200, "{deployed}");
}

/// The account id is what "mine" would be answered by, and it survives a rename -- which a display name does not.
#[test]
fn a_renamed_person_keeps_the_commits_they_wrote() {
    let leader = start("attribution-rename");
    let op = operator(&leader);
    let (_, users) = leader.get_as(&op.session, "/api/accounts");
    let id = users["accounts"][0]["id"].as_str().unwrap().to_string();

    deploy_something(&leader, &op);
    leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "displayName": "Someone Else" }),
    );

    let (_, history) = leader.get_as(&op.session, "/api/main/history?limit=5");
    let newest = &history["commits"][0];
    assert_eq!(
        newest["author"], "Administrator",
        "renaming rewrote what a commit already said: {history}"
    );
    assert_eq!(newest["authorId"].as_str().unwrap(), id, "{history}");
}

/// A script that sends `nextBefore` back as `before` reads `main`'s history to its first commit.
#[test]
fn a_script_reads_mains_history_to_its_end() {
    let leader = start("history-pages");
    let op = operator(&leader);
    deploy_something(&leader, &op);
    let read = |query: &str| {
        let (status, page) = leader.get_as(&op.session, &format!("/api/main/history?{query}"));
        assert_eq!(status, 200, "{page}");
        page
    };
    let whole = read("limit=500");
    assert!(whole.get("nextBefore").is_none(), "{whole}");
    let mut page = read("limit=1");
    let mut commits = page["commits"].as_array().unwrap().clone();
    while let Some(next) = page["nextBefore"].as_str() {
        page = read(&format!("limit=1&before={next}"));
        commits.extend(page["commits"].as_array().unwrap().clone());
    }
    assert!(commits.len() > 1, "{whole}");
    assert_eq!(&serde_json::json!(commits), &whole["commits"]);
    let (status, refused) = leader.get_as(&op.session, "/api/main/history?before=gone");
    assert_eq!(status, 404, "{refused}");
}

/// Commits the leader made for itself say so, rather than borrowing whoever happened to be signed in. The seeded
/// first commit on `main` is one.
#[test]
fn what_the_leader_did_for_itself_names_no_person() {
    let leader = start("attribution-system");
    let op = operator(&leader);
    let (status, history) = leader.get_as(&op.session, "/api/main/history?limit=20");
    assert_eq!(status, 200, "{history}");
    let seeded = history["commits"]
        .as_array()
        .unwrap()
        .last()
        .expect("main has a first commit");
    assert_eq!(seeded["author"], "smeltr-leader", "{history}");
    assert!(
        seeded.get("authorId").is_none(),
        "a commit no person made named an account: {history}"
    );
}

/// Who wrote a commit is the server's to say. A body naming somebody else is refused.
#[test]
fn a_client_cannot_name_the_author() {
    let leader = start("attribution-forged");
    let op = operator(&leader);
    let create = |group| leader.post_as(&op, "/api/worker-groups?branch=work", group);
    let (status, refused) = create(serde_json::json!({
        "id": "west",
        "name": "West",
        "author": "Somebody Else",
    }));
    assert_eq!(status, 422, "{refused}");
    let (status, created) = create(serde_json::json!({ "id": "west", "name": "West" }));
    assert_eq!(status, 200, "{created}");
    leader.post_as(
        &op,
        "/api/branches/work/open",
        serde_json::json!({ "title": "Add the West group", "description": "" }),
    );
    leader.post_as(&op, "/api/branches/work/deploy", serde_json::json!({}));

    let (_, history) = leader.get_as(&op.session, "/api/main/history?limit=5");
    let newest = &history["commits"][0];
    assert_eq!(newest["author"], "Administrator", "{history}");
}

// -- what the first review found --------------------------------------------

/// A session cookie this leader never issued -- one that outlived a restart, say -- is cleared on the first request
/// that presents it, so the browser stops sending it.
#[test]
fn an_unknown_session_cookie_is_cleared_when_activity_is_reported() {
    let leader = start("stale-cookie");
    let response = ureq::post(format!("{}/api/auth/session/activity", leader.base))
        .header("origin", &leader.origin)
        .header("cookie", "smeltr_session=not-a-token-this-leader-issued")
        .config()
        .http_status_as_error(false)
        .build()
        .send_empty()
        .expect("the report was answered");
    assert_eq!(response.status(), 401);
    let cleared = response
        .headers()
        .get("set-cookie")
        .map(|v| v.to_str().unwrap().to_string())
        .expect("a Set-Cookie that clears the cookie");
    assert!(cleared.contains("Max-Age=0"), "{cleared}");
    let body: serde_json::Value = response.into_body().read_json().expect("a JSON refusal");
    assert_eq!(body["ok"], serde_json::Value::Bool(false), "{body}");
    assert!(body["errors"][0]["message"].is_string(), "{body}");
}

/// A required change is not asked for the password it replaces, and a settled session is: the first was issued
/// by presenting it, and the second is not a license to lock its owner out.
#[test]
fn only_a_required_change_skips_the_current_password() {
    let leader = start("password-without-current");
    let session = signed_in_and_settled(&leader);
    let body = serde_json::json!({ "username": "admin", "newPassword": "a perfectly fine replacement" }).to_string();
    let status = status_of(
        ureq::put(format!("{}/api/auth/password", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .header("content-type", "application/json")
            .send(&body),
        "password",
    );
    assert_eq!(status, 422);
    assert_eq!(
        leader.get_as(&session, "/api/accounts").0,
        200,
        "the session was not kept"
    );
}

/// A username is whatever was sent, valid or not, and it reaches a throttle bucket. One whose bound falls inside a
/// multibyte character must not panic the handler.
#[test]
fn a_sign_in_with_an_awkward_username_is_answered_rather_than_dropped() {
    let leader = start("awkward-username");
    for filler in [127, 128, 129] {
        let username = format!("{}\u{e9}", "x".repeat(filler));
        let body = serde_json::json!({ "username": username, "password": "not the password" }).to_string();
        let status = status_of(
            ureq::post(format!("{}/api/auth/login", leader.base))
                .header("origin", &leader.origin)
                .header("content-type", "application/json")
                .send(&body),
            "login",
        );
        assert!(status == 401 || status == 429, "{filler}: answered {status}");
    }
}

/// An unauthenticated caller must not be able to make each attempt's security event as large as the body it sent.
#[test]
fn a_refused_sign_in_records_a_bounded_subject() {
    let leader = start("bounded-subject");
    let op = operator(&leader);
    // Two names ten times apart in size. A subject that grew with what was sent would differ between them.
    let (long, longer) = ("a".repeat(4_000), "b".repeat(40_000));
    for username in [&long, &longer] {
        let body = serde_json::json!({ "username": username, "password": "not the password" }).to_string();
        let _ = ureq::post(format!("{}/api/auth/login", leader.base))
            .header("origin", &leader.origin)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(&body);
    }

    let refusal_of = |events: &[Recorded], sent: &str| {
        let head = &sent[..4];
        events
            .iter()
            .filter(|e| e.get("outcome").is_some_and(|o| o == "refused"))
            .filter_map(|e| e.get("subject"))
            .find(|subject| subject.starts_with(head))
            .map(String::len)
    };
    let events = leader.recorded(&op.session, |events| {
        refusal_of(events, &long).is_some() && refusal_of(events, &longer).is_some()
    });
    let recorded = |sent: &str| refusal_of(&events, sent).unwrap();
    let (subject, subject_of_longer) = (recorded(&long), recorded(&longer));
    assert_eq!(
        subject, subject_of_longer,
        "the recorded subject grew with the name that was sent"
    );
    assert!(subject < long.len() / 10, "a {subject}-byte subject was recorded");

    let refused = leader.logged(&op.session, "accounts", "sign_in_refused", |lines| lines.len() == 2);
    assert!(refused.iter().all(|line| line["address"] == "127.0.0.1"), "{refused:?}");
}

/// A script that misspells a field of a preset request hears of it, and nothing it sent is kept.
#[test]
fn a_misspelled_preset_field_is_refused() {
    let leader = start("misspelled-preset");
    let op = operator(&leader);
    let path = "/api/areas/default/sources/events/preset";
    for (body, wrong) in [
        (serde_json::json!({ "row": "fast" }), "row"),
        (serde_json::json!({ "rows": "fast", "sender": "quiet" }), "sender"),
    ] {
        let (status, answer) = leader.put_as(&op, path, body);
        assert_eq!(status, 422, "{answer}");
        let message = answer["errors"][0]["message"].as_str().unwrap();
        assert!(message.contains(&format!("unknown field `{wrong}`")), "{message}");
    }
    let kept = leader.get_as(&op.session, "/api/areas/default/sources/events/past").1;
    assert_eq!(kept["preset"], "balanced", "{kept}");
}

/// A script that misspells a query parameter hears of it, rather than being answered as if it had left it out.
#[test]
fn a_misspelled_query_parameter_is_refused() {
    let leader = start("misspelled-query");
    let op = operator(&leader);
    for (path, takes) in [
        ("/api/worker-groups?brunch=main", "It takes `branch`, `deployed`"),
        (
            "/api/worker-groups?branch=main&brunch=main",
            "It takes `branch`, `deployed`",
        ),
        ("/api/main/history?brunch=main", "It takes `before`, `limit`"),
        // Its handler reads the query as two types.
        (
            "/api/areas/default/lookups/upload?brunch=main",
            "It takes `branch`, `delimiter`",
        ),
        ("/api/secrets?brunch=main", "It takes no query parameters"),
    ] {
        let (status, answer) = match path.contains("upload") {
            true => leader.post_as(&op, path, serde_json::json!({})),
            false => leader.get_as(&op.session, path),
        };
        assert_eq!(status, 400, "{path}: {answer}");
        let message = answer["errors"][0]["message"].as_str().unwrap();
        assert!(
            message.contains("`brunch`") && message.contains(takes),
            "{path}: {message}"
        );
    }
    let known = "/api/areas/default/lookups/file?branch=main&path=lookups/none.csv";
    assert_eq!(leader.get_as(&op.session, known).0, 404);
    // What a health check or an identity provider adds is its own.
    assert_eq!(anonymous_get(&leader.base, "/api/health?from=balancer"), 200);
    // A caller who is not signed in is told that first.
    assert_eq!(anonymous_get(&leader.base, "/api/worker-groups?brunch=main"), 401);
}

/// An origin carrying a path or a query can never equal what a browser sends, so accepting it would leave every
/// login refused with nothing saying why.
#[test]
fn a_configured_origin_that_is_not_one_refuses_to_start() {
    for bad in ["https://leader.example.com/path", "https://leader.example.com?x=1"] {
        let dir = scratch("bad-origin");
        let out = Command::new(env!("CARGO_BIN_EXE_smeltr"))
            .current_dir(&dir)
            .env_remove("SMELTR_CONFIG_FILE")
            .env("SMELTR_LEADER_ENABLED", "1")
            .env("SMELTR_WORKER_ENABLED", "0")
            .env("SMELTR_LEADER_TLS", "off")
            .env("SMELTR_PUBLIC_ORIGIN", bad)
            .env("SMELTR_LEADER_DATA_DIR", dir.join("leader").to_str().unwrap())
            .env(
                "SMELTR_LEADER_SECRET_KEY",
                dir.join("keys/sealing.key").to_str().unwrap(),
            )
            .output()
            .expect("spawn smeltr");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{bad}: {stderr}");
        assert!(stderr.contains("SMELTR_PUBLIC_ORIGIN"), "{bad}: {stderr}");
    }
}

// -- what the second review found -------------------------------------------

/// Create a second account and leave it able to use the API, which takes choosing a password first.
fn second_operator(leader: &Leader, op: &Operator, username: &str, display_name: &str) -> Operator {
    let (status, created) = leader.post_as(
        op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": username, "displayName": display_name }),
    );
    assert_eq!(status, 201, "{created}");
    let temporary = created["temporaryPassword"].as_str().expect("a temporary password");

    let first = leader.sign_in(username, temporary);
    let chosen = SETTLED_PASSWORD;
    let body = serde_json::json!({
        "username": username,
        "newPassword": chosen,
    })
    .to_string();
    ureq::put(format!("{}/api/auth/password", leader.base))
        .header("origin", &leader.origin)
        .header("cookie", &first.cookie)
        .header("x-smeltr-csrf", &first.csrf)
        .header("content-type", "application/json")
        .send(&body)
        .expect("the password change was answered");
    Operator {
        session: leader.sign_in(username, chosen),
    }
}

/// A deploy squashes the branch away, so the commit that survives is the only place the author can be. Recording
/// only the deployer loses whoever wrote the content -- which is most of what "who changed this?" is asking.
#[test]
fn a_deploy_records_the_author_and_the_deployer_separately() {
    let leader = start("attribution-two-people");
    let admin = operator(&leader);
    let dana = second_operator(&leader, &admin, "dana", "Dana Okafor");

    // Dana writes the change; the administrator deploys it.
    let (status, created) = leader.post_as(
        &dana,
        "/api/worker-groups?branch=work",
        serde_json::json!({ "id": "west", "name": "West" }),
    );
    assert_eq!(status, 200, "{created}");
    let (status, opened) = leader.post_as(
        &dana,
        "/api/branches/work/open",
        serde_json::json!({ "title": "Add the West group", "description": "" }),
    );
    assert_eq!(status, 200, "{opened}");
    let (status, deployed) = leader.post_as(&admin, "/api/branches/work/deploy", serde_json::json!({}));
    assert_eq!(status, 200, "{deployed}");

    let (_, history) = leader.get_as(&admin.session, "/api/main/history?limit=5");
    let newest = &history["commits"][0];
    assert_eq!(
        newest["author"], "Dana Okafor",
        "the author was lost in the squash: {history}"
    );
    assert_eq!(newest["deployer"], "Administrator", "{history}");
    assert_ne!(
        newest["authorId"], newest["deployerId"],
        "two people deployed this and history names one: {history}"
    );
    assert!(
        !newest["body"].as_str().unwrap_or_default().contains("Deployed-by"),
        "the trailer is how the deployer is carried, not something to read twice: {history}"
    );
}

/// Deploying your own change is the common case, and it reads as one person rather than as a coincidence.
#[test]
fn deploying_your_own_change_names_you_as_both() {
    let leader = start("attribution-one-person");
    let op = operator(&leader);
    deploy_something(&leader, &op);

    let (_, history) = leader.get_as(&op.session, "/api/main/history?limit=5");
    let newest = &history["commits"][0];
    assert_eq!(newest["author"], "Administrator", "{history}");
    assert_eq!(newest["deployer"], "Administrator", "{history}");
    assert_eq!(newest["authorId"], newest["deployerId"], "{history}");
}

/// `<` and `>` end a git author line. A name carrying one was accepted and then quietly rewritten, so history
/// reported a name the account was never called, and two accepted names could collapse into one.
#[test]
fn a_display_name_git_cannot_hold_is_refused() {
    let leader = start("display-name-brackets");
    let op = operator(&leader);
    let (status, body) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana <Ops>" }),
    );
    assert_eq!(status, 422, "{body}");

    // And the same name cannot arrive by renaming afterward.
    let (status, created) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "dana", "displayName": "Dana Okafor" }),
    );
    assert_eq!(status, 201, "{created}");
    let id = created["userId"].as_str().expect("an id");
    let (status, renamed) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "displayName": "Dana <Ops>" }),
    );
    assert_eq!(status, 422, "{renamed}");
}

/// Changing a password is throttled, and the caller is told how long to wait. A session is not a license to guess
/// the password it was issued with: without the throttle, anyone holding one could try passwords at the full rate
/// the hash permits. Without the header a client can only guess, and a guess that is short spends the next attempt
/// on nothing -- both refusals carry it.
#[test]
fn a_throttled_caller_is_told_how_long_to_wait() {
    let leader = start("retry-after");
    let session = signed_in_and_settled(&leader);

    let mut seen = None;
    for _ in 0..14 {
        let response = ureq::put(format!("{}/api/auth/password", leader.base))
            .header("origin", &leader.origin)
            .header("cookie", &session.cookie)
            .header("x-smeltr-csrf", &session.csrf)
            .header("content-type", "application/json")
            .config()
            .http_status_as_error(false)
            .build()
            .send(
                &serde_json::json!({
                    "username": "admin",
                    "currentPassword": "not the password",
                    "newPassword": "something else entirely",
                })
                .to_string(),
            )
            .expect("the password change was answered");
        if response.status() == 429 {
            seen = response
                .headers()
                .get("retry-after")
                .map(|v| v.to_str().unwrap().to_string());
            break;
        }
    }

    let seconds = seen.expect("the throttle refused without saying how long to wait");
    assert!(
        seconds.parse::<u64>().is_ok_and(|s| s >= 1),
        "Retry-After is not a number of seconds: {seconds:?}"
    );
}

// -- system settings --------------------------------------------------------

/// Session deadlines belong to the leader, not to the binary: an operator sets them and a restart keeps them.
#[test]
fn session_timeouts_are_configured_rather_than_compiled_in() {
    let leader = start("session-settings");
    let op = operator(&leader);

    let (status, settings) = leader.get_as(&op.session, "/api/settings/sessions");
    assert_eq!(status, 200, "{settings}");
    assert_eq!(settings["idleSeconds"], 30 * 60, "the shipped default: {settings}");
    assert_eq!(settings["absoluteSeconds"], 12 * 60 * 60, "{settings}");
    // The bounds come from the leader so the form does not restate them and drift.
    assert!(settings["minSeconds"].as_u64().is_some_and(|s| s >= 1), "{settings}");
    assert!(settings["maxSeconds"].as_u64().is_some(), "{settings}");

    let (status, saved) = leader.put_as(
        &op,
        "/api/settings/sessions",
        serde_json::json!({ "idleSeconds": 900, "absoluteSeconds": 28800 }),
    );
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["idleSeconds"], 900, "{saved}");

    let (_, reread) = leader.get_as(&op.session, "/api/settings/sessions");
    assert_eq!(reread["idleSeconds"], 900, "{reread}");
    assert_eq!(reread["absoluteSeconds"], 28800, "{reread}");
}

/// A service that takes a connection and never answers it.
struct SilentService {
    listener: std::net::TcpListener,
    base: String,
}

impl SilentService {
    fn start() -> SilentService {
        let listener = std::net::TcpListener::bind((ORIGIN_HOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        SilentService { listener, base }
    }

    /// Waits until the leader asks this service, and returns the connection it asks over.
    fn asked(&self) -> std::net::TcpStream {
        crate::harness::wait_for("the leader to ask the service", ASKED_WITHIN, || {
            self.listener.accept().ok()
        })
        .unwrap()
        .0
    }
}

/// How long a test waits for the leader to ask a [`SilentService`]: less than the leader waits for its answer, so a
/// save that waits for another save fails the test.
const ASKED_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a save is watched to show that it waits for the one before it.
const STILL_WAITS: std::time::Duration = std::time::Duration::from_millis(500);

/// A save that waits for an outside service holds up only the settings it saves.
#[test]
fn a_service_that_never_answers_holds_up_only_its_own_settings() {
    let leader = start("settings-silent-service");
    let op = operator(&leader);
    let (model, provider) = (SilentService::start(), SilentService::start());
    let agent = |enabled: bool| {
        serde_json::json!({
            "enabled": enabled, "provider": "openai-compatible", "endpoint": model.base, "model": "m", "apiKey": "k",
        })
    };
    let oidc = |enabled: bool| {
        serde_json::json!({
            "enabled": enabled, "issuer": provider.base, "clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET,
        })
    };
    let (leader, op) = (&leader, &op);
    std::thread::scope(|scope| {
        let save = |path: &'static str, body| scope.spawn(move || leader.put_as(op, path, body).1);
        let agent_on = save("/api/settings/agent", agent(true));
        let model_asked = model.asked();
        let oidc_on = save("/api/settings/oidc", oidc(true));
        let provider_asked = provider.asked();

        let (status, saved) = leader.put_as(
            op,
            "/api/settings/sessions",
            serde_json::json!({ "idleSeconds": 900, "absoluteSeconds": 28800 }),
        );
        assert_eq!(status, 200, "{saved}");
        assert!(
            !agent_on.is_finished(),
            "the session save waited for the agent settings"
        );
        assert!(!oidc_on.is_finished(), "the session save waited for the OIDC settings");

        // Another save of the same settings waits its turn.
        let agent_off = save("/api/settings/agent", agent(false));
        let oidc_off = save("/api/settings/oidc", oidc(false));
        std::thread::sleep(STILL_WAITS);
        assert!(!agent_off.is_finished(), "two saves of the agent settings ran at once");
        assert!(!oidc_off.is_finished(), "two saves of the OIDC settings ran at once");

        drop((model_asked, provider_asked));
        for (on, off) in [(agent_on, agent_off), (oidc_on, oidc_off)] {
            let (on, off) = (on.join().unwrap(), off.join().unwrap());
            assert_eq!(on["ok"], false, "{on}");
            assert_eq!(off["ok"], true, "{off}");
        }
    });
}

/// A pair that constrains itself is refused where it is written, and nothing is stored.
#[test]
fn an_idle_timeout_past_the_absolute_one_is_refused() {
    let leader = start("session-settings-nonsense");
    let op = operator(&leader);

    let (status, body) = leader.put_as(
        &op,
        "/api/settings/sessions",
        serde_json::json!({ "idleSeconds": 86400, "absoluteSeconds": 3600 }),
    );
    assert_eq!(status, 422, "{body}");

    let (_, settings) = leader.get_as(&op.session, "/api/settings/sessions");
    assert_eq!(
        settings["idleSeconds"],
        30 * 60,
        "a refused pair changed something: {settings}"
    );
}

// -- key accounts ---------------------------------------------------------------

/// `method path` with `key` and nothing a browser sends: no cookie, no `Origin`, no CSRF value.
fn with_key(
    leader: &Leader,
    key: &str,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (u16, serde_json::Value) {
    with_headers(
        leader,
        &[("authorization", &format!("Bearer {key}"))],
        method,
        path,
        body,
    )
}

/// `method path` with `headers`, and a JSON body's content type.
fn with_headers(
    leader: &Leader,
    headers: &[(&str, &str)],
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (u16, serde_json::Value) {
    let mut request = ureq::http::Request::builder()
        .method(method)
        .uri(format!("{}{path}", leader.base));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request
        .header("content-type", "application/json")
        .body(body.map(|b| b.to_string()).unwrap_or_default())
        .unwrap();
    let response = ureq::Agent::config_builder()
        .tls_config(any_certificate())
        .http_status_as_error(false)
        .build()
        .new_agent()
        .run(request)
        .expect("the call was answered");
    let status = response.status().as_u16();
    (
        status,
        response.into_body().read_json().unwrap_or(serde_json::Value::Null),
    )
}

/// A key account made by `op`, and its id.
fn key_account(leader: &Leader, op: &Operator, mut body: serde_json::Value) -> String {
    body["authSource"] = "key".into();
    let (status, created) = leader.post_as(op, "/api/accounts", body);
    assert_eq!(status, 201, "{created}");
    created["id"].as_str().unwrap().to_string()
}

/// A new key for the account `id`, and the key's id.
fn key_for(leader: &Leader, op: &Operator, id: &str) -> (String, String) {
    let (status, created) = leader.post_as(
        op,
        &format!("/api/accounts/{id}/keys"),
        serde_json::json!({ "label": "ci" }),
    );
    assert_eq!(status, 201, "{created}");
    // The pattern the Accounts page gives a secret scanner.
    let documented = regex::Regex::new("^smeltr_[0-9a-f]{64}$").unwrap();
    assert!(documented.is_match(created["key"].as_str().unwrap()), "{created}");
    (
        created["key"].as_str().unwrap().to_string(),
        created["id"].as_str().unwrap().to_string(),
    )
}

/// A scraper comes in as a key account, with its key, and is answered in the format Prometheus scrapes.
#[test]
fn a_key_scrapes_the_warnings_as_prometheus_reads_them() {
    let leader = start("key-scrape");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "prometheus", "roles": ["administrator"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);
    let response = ureq::get(format!("{}/api/metrics", leader.base))
        .header("authorization", format!("Bearer {key}"))
        .call()
        .expect("the scrape was answered");
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response.headers().get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
}

/// The operations `website/src/lib/openapi.json` describes, held to what a leader answers.
struct Contract {
    document: serde_json::Value,
    /// Each operation called, by its place in the document.
    called: std::collections::BTreeSet<String>,
}

impl Contract {
    /// Whether `value` fits the schema at `place` in the document.
    fn fits(&self, place: &str, value: &serde_json::Value) -> Result<(), String> {
        let schema = self.document.pointer(place);
        let mut schema = schema.unwrap_or_else(|| panic!("the document has no {place}")).clone();
        // Where its references lead.
        schema["components"] = self.document["components"].clone();
        let validator = jsonschema::validator_for(&schema).expect("the document's schemas are valid");
        let errors: Vec<String> = validator
            .iter_errors(value)
            .map(|e| format!("{}: {e}", e.instance_path()))
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// Sends `body` to `path`, an address of the document's `route`, and holds the answer to its schema.
    fn call(
        &mut self,
        leader: &Leader,
        headers: &[(&str, &str)],
        (method, route, path): (&str, &str, &str),
        body: Option<serde_json::Value>,
    ) -> (u16, serde_json::Value) {
        let operation = format!("/paths/{}/{}", route.replace('/', "~1"), method.to_lowercase());
        let content = "content/application~1json/schema";
        let takes = (body.as_ref()).map(|body| self.fits(&format!("{operation}/requestBody/{content}"), body));
        let (status, answer) = with_headers(leader, headers, method, path, body);
        let response = format!("{operation}/responses/{status}");
        let listed = self.document.pointer(&response);
        let listed =
            listed.unwrap_or_else(|| panic!("{method} {path} answered {status}, which is not listed: {answer}"));
        // Every refusal of an operation is one component.
        let response = match listed["$ref"].as_str() {
            Some(component) => component.trim_start_matches('#').to_string(),
            None => response,
        };
        if let Err(why) = self.fits(&format!("{response}/{content}"), &answer) {
            panic!("{method} {path} answered {status} {answer}, which is not what the document says: {why}");
        }
        if let Some(takes) = takes {
            assert_eq!(
                takes.is_err(),
                status == 422,
                "{method} {path}: {takes:?}, and {answer}"
            );
        }
        self.called.insert(operation);
        (status, answer)
    }
}

/// Every operation the API reference's OpenAPI file describes takes and answers what the file says, when it is done
/// and when it is refused.
#[test]
fn the_openapi_file_is_what_a_leader_answers() {
    let leader = start("openapi");
    let op = operator(&leader);
    let key = |name: &str, level: &str| {
        let role = serde_json::json!({ "areas": { "shared": level } });
        assert_eq!(leader.put_as(&op, &format!("/api/roles/{name}"), role).0, 200);
        let account = serde_json::json!({ "displayName": name, "roles": [name] });
        format!(
            "Bearer {}",
            key_for(&leader, &op, &key_account(&leader, &op, account)).0
        )
    };
    let (viewer, editor) = (key("reads", "viewer"), key("edits", "editor"));
    let (viewer, editor) = (("authorization", viewer.as_str()), ("authorization", editor.as_str()));
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/openapi.json");
    let mut contract = Contract {
        document: serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap(),
        called: Default::default(),
    };

    let (listing, creating) = (
        ("GET", "/api/branches", "/api/branches"),
        ("POST", "/api/branches", "/api/branches"),
    );
    let (status, listed) = contract.call(&leader, &[viewer], listing, None);
    assert_eq!((status, &listed["branches"]), (200, &serde_json::json!([])));
    assert_eq!(
        contract
            .call(&leader, &[("authorization", "Bearer no")], listing, None)
            .0,
        401
    );
    let named = || Some(serde_json::json!({ "name": "rename-logs" }));
    assert_eq!(contract.call(&leader, &[viewer], creating, named()).0, 403);
    let (status, created) = contract.call(&leader, &[editor], creating, named());
    assert_eq!(status, 200, "{created}");
    assert_eq!(contract.call(&leader, &[editor], creating, named()).0, 409);
    let nameless = Some(serde_json::json!({}));
    assert_eq!(contract.call(&leader, &[editor], creating, nameless).0, 422);

    let (route, path) = (
        "/api/areas/{area}/pipelines/{id}",
        "/api/areas/shared/pipelines/parse?branch=rename-logs",
    );
    let (reading, saving) = (("GET", route, path), ("PUT", route, path));
    let pipeline = |name: &str| {
        serde_json::json!({
            "id": "parse",
            "name": name,
            "steps": [
                { "type": "parser", "id": "s1", "input": "_raw", "kind": { "type": "json" }, "declared": [
                    { "name": "status", "type": "i64" },
                    { "name": "at", "type": { "type": "datetime", "format": "%Y" } },
                ] },
                { "type": "if", "id": "s2", "condition": "status > 1", "then": [
                    { "type": "drop", "id": "s3", "condition": "true" },
                ] },
            ],
        })
    };
    assert_eq!(contract.call(&leader, &[viewer], reading, None).0, 404);
    let head = created["head"].as_str().unwrap();
    let first = ("x-smeltr-base-commit", head);
    let (status, saved) = contract.call(&leader, &[editor, first], saving, Some(pipeline("One")));
    assert_eq!(status, 200, "{saved}");
    let second = ("x-smeltr-base-commit", saved["commit"].as_str().unwrap());
    assert_eq!(
        contract
            .call(&leader, &[editor, second], saving, Some(pipeline("Two")))
            .0,
        200
    );
    let (status, stale) = contract.call(&leader, &[editor, second], saving, Some(pipeline("Three")));
    assert_eq!((status, &stale["conflict"]["base"]), (409, &saved["commit"]), "{stale}");
    let (_, read) = contract.call(&leader, &[viewer], reading, None);
    assert_eq!(read["pipeline"]["name"], "Two", "the newer edit survived");
    let unknown = Some(serde_json::json!({ "id": "parse", "name": "One", "stages": [] }));
    assert_eq!(contract.call(&leader, &[editor], saving, unknown).0, 422);
    let (_, listed) = contract.call(&leader, &[viewer], listing, None);
    assert_eq!(listed["branches"][0]["name"], "rename-logs");

    let system = ("GET", "/api/system", "/api/system");
    assert_eq!(contract.call(&leader, &[viewer], system, None).0, 200);

    let health = ("GET", "/api/health", "/api/health");
    assert_eq!(contract.call(&leader, &[], health, None).0, 200);
    let needs = &contract.document["paths"]["/api/health"]["get"]["security"];
    assert_eq!(needs, &serde_json::json!([]), "health needs no key");

    let minting = ("POST", "/api/enrollment-codes", "/api/enrollment-codes");
    let kind = |kind: &str| Some(serde_json::json!({ "kind": kind }));
    let account = serde_json::json!({ "displayName": "runs", "roles": ["administrator"] });
    let administrator = format!(
        "Bearer {}",
        key_for(&leader, &op, &key_account(&leader, &op, account)).0
    );
    let administrator = ("authorization", administrator.as_str());
    let (status, minted) = contract.call(&leader, &[administrator], minting, kind("ephemeral"));
    assert_eq!(status, 200, "{minted}");
    let (status, refused) = contract.call(&leader, &[administrator], minting, kind("forever"));
    assert_eq!(status, 422, "{refused}");

    // The reference's examples cover the rest, and `the_references_examples_are_what_a_leader_answers` checks them
    // against a leader.
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/api-examples.json");
    let examples: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(examples).unwrap()).unwrap();
    for (route, methods) in contract.document["paths"].as_object().unwrap() {
        for (method, operation) in methods.as_object().unwrap() {
            let place = format!("/paths/{}/{method}", route.replace('/', "~1"));
            let responses = operation["responses"].as_object().unwrap();
            let success = responses.iter().find(|(status, _)| status.starts_with('2'));
            // A redirect has no success with a body.
            let Some((status, answer)) = success else { continue };
            if contract.called.contains(&place) || answer["content"]["application/json"].is_null() {
                continue;
            }
            let name = format!("{} {route}", method.to_uppercase());
            // One that a test's leader cannot answer has its example beside its request.
            let by_hand = reference_operation(&method.to_uppercase(), route);
            let example = examples.get(&name).unwrap_or(&by_hand["result"]);
            let fits = contract.fits(
                &format!("{place}/responses/{status}/content/application~1json/schema"),
                example,
            );
            assert_eq!(fits, Ok(()), "{name}: {example}");
        }
    }
}

/// A client reads the answer to a request refused before its body is read, though it sends the body after, over HTTP
/// and HTTPS alike.
#[test]
fn a_request_refused_unread_ends_without_a_reset() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    for (scheme, extra) in [("http", &[][..]), ("https", &[TLS_ON])] {
        let leader = start_with("refused-unread", extra);
        // A leader listens before it makes its certificate, and answers after.
        assert_eq!(with_headers(&leader, &[], "GET", "/api/health", None).0, 200);
        let at = leader.base.split_once("://").unwrap().1.parse().unwrap();
        let tls = (scheme == "https").then(|| {
            let authority = std::fs::read_to_string(leader.data_dir.join("tls/ca.pem")).unwrap();
            Arc::new(client_config(&authority, None))
        });
        let head = "POST /api/branches HTTP/1.1\r\nHost: leader\r\n";
        let refusal = refused_before_its_body(at, tls, head);
        assert!(refusal.starts_with("HTTP/1.1 401"), "{scheme}: {refusal}");
    }
}

/// No sample or test can have an ID with no letter or digit, and main is not a change to deploy: the request's mistake,
/// not the leader's.
#[test]
fn what_a_request_can_never_name_answers_422() {
    let leader = start("never-named");
    let admin = operator(&leader);
    for path in ["/api/areas/shared/samples/--", "/api/areas/shared/tests/--"] {
        let (status, answer) = leader.get_as(&admin.session, path);
        assert_eq!(status, 422, "{path}: {answer}");
    }
    let preview = serde_json::json!({ "config": "{\"version\": 1}", "sample": "--" });
    for (path, body) in [
        ("/api/areas/shared/preview/routes", preview),
        ("/api/branches/main/deploy", serde_json::json!({})),
    ] {
        let (status, answer) = leader.post_as(&admin, path, body);
        assert_eq!(status, 422, "{path}: {answer}");
        let why = answer["errors"][0]["message"].as_str().unwrap();
        assert!(
            why.contains("letter or digit") || why.contains("not what it deploys"),
            "{path}: {why}"
        );
    }
}

/// A commit, a branch or a lookup file that does not exist is the request's mistake, not the leader's: 404, not 500.
#[test]
fn what_does_not_exist_answers_404() {
    let leader = start("not-there");
    let op = operator(&leader);
    let account = serde_json::json!({ "displayName": "runs", "roles": ["administrator"] });
    let (key, _) = key_for(&leader, &op, &key_account(&leader, &op, account));
    let commit = "0123456789012345678901234567890123456789";
    let lookups = "/api/areas/default/lookups";
    for (method, path, body) in [
        ("GET", format!("/api/main/diff?from={commit}&to={commit}"), None),
        (
            "POST",
            "/api/main/deploy".to_string(),
            Some(serde_json::json!({ "commit": commit })),
        ),
        ("GET", "/api/branches/gone/tests".to_string(), None),
        (
            "POST",
            "/api/branches/gone/test-runs".to_string(),
            Some(serde_json::json!({})),
        ),
        ("GET", format!("{lookups}/file?path=lookups/gone.csv"), None),
        ("GET", format!("{lookups}/columns?path=lookups/gone.csv&type=csv"), None),
        ("GET", format!("{lookups}/mmdb?path=lookups/gone.mmdb"), None),
    ] {
        let (status, answer) = with_key(&leader, &key, method, &path, body);
        assert_eq!(status, 404, "{method} {path}: {answer}");
        let why = answer["errors"][0]["message"].as_str().unwrap();
        assert!(why.contains(commit) || why.contains("gone"), "{method} {path}: {why}");
    }
}

/// A read of a branch that no branch can be named is refused, and every operation answers such a branch, and an area
/// that no worker group can be named, as the API reference's OpenAPI file lists. In the build that tests run, a status
/// that the file does not list is a 500.
#[test]
fn an_impossible_branch_or_area_is_answered_as_listed() {
    let leader = start("impossible-names");
    let op = operator(&leader);
    let account = serde_json::json!({ "displayName": "runs", "roles": ["administrator"] });
    let (key, _) = key_for(&leader, &op, &key_account(&leader, &op, account));
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/openapi.json");
    let document: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let mut wrong = Vec::new();
    let mut refused_reads = 0;
    for (route, methods) in document["paths"].as_object().unwrap() {
        for (method, operation) in methods.as_object().unwrap() {
            let method = method.to_uppercase();
            let parameters = operation["parameters"].as_array().unwrap();
            let example = reference_operation(&method, route);
            let needed = |field: &&str| {
                let name = field.split('=').next();
                (parameters.iter()).any(|p| p["name"].as_str() == name && p["required"] == true)
            };
            let query = (example["query"].as_str().unwrap_or_default().split('&'))
                .filter(needed)
                .collect::<Vec<_>>()
                .join("&");
            let filled = |area: &str, name: &str| {
                (route.replace("{area}", area).replace("{name}", name))
                    .replace("{section}", "sources")
                    .replace(['{', '}'], "")
            };
            let (mut branches, mut areas) = (Vec::new(), Vec::new());
            if parameters.iter().any(|p| p["name"] == "branch") {
                branches.push(format!("{}?{query}&branch=my%20branch", filled("default", "name")));
            }
            if route.starts_with("/api/branches/{name}") {
                branches.push(format!("{}?{query}", filled("default", "my%20branch")));
            }
            if route.contains("{area}") {
                areas.push(format!("{}?{query}", filled("my%20area", "name")));
            }
            for path in branches.iter().chain(&areas) {
                let body = Some(example["body"].clone()).filter(|body| !body.is_null());
                let (status, answer) = with_key(&leader, &key, &method, path, body);
                let refused_read = method == "GET" && branches.contains(path);
                refused_reads += usize::from(refused_read);
                if status == 500 || refused_read && status != 422 {
                    wrong.push(format!("{method} {path}: {status} {}", answer["errors"][0]["message"]));
                }
            }
        }
    }
    assert!(refused_reads > 13, "only {refused_reads} reads take a branch");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A secret's name is taken once, and only a secret that exists takes a new value.
#[test]
fn a_secret_that_is_taken_or_unknown_is_refused() {
    let leader = start("taken-secret");
    let op = operator(&leader);
    let secret = || serde_json::json!({ "name": "token", "custody": "worker-local" });
    let (status, answer) = leader.post_as(&op, "/api/secrets", secret());
    assert_eq!(status, 200, "{answer}");
    let (status, answer) = leader.post_as(&op, "/api/secrets", secret());
    assert_eq!(status, 409, "{answer}");
    let value = serde_json::json!({ "value": "x" });
    let (status, answer) = leader.post_as(&op, "/api/secrets/gone/versions", value);
    assert_eq!(status, 404, "{answer}");
}

/// Every JSON request the API reference's OpenAPI file describes is refused if it has a field the leader does not know,
/// so a script that misspells an optional field is told.
#[test]
fn a_request_with_an_unknown_field_is_refused() {
    let leader = start("unknown-field");
    let op = operator(&leader);
    let account = serde_json::json!({ "displayName": "runs", "roles": ["administrator"] });
    let (key, _) = key_for(&leader, &op, &key_account(&leader, &op, account));
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/openapi.json");
    let document: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    // The undo takes one of two bodies, so its refusal says what both are.
    let refused = |why: &serde_json::Value| {
        let why = why.as_str().unwrap_or_default();
        why.contains("notAField") || why.contains("no other field")
    };
    let mut taken_anyway = Vec::new();
    for (route, methods) in document["paths"].as_object().unwrap() {
        for (method, operation) in methods.as_object().unwrap() {
            if operation["requestBody"]["content"]["application/json"].is_null() {
                continue;
            }
            let method = method.to_uppercase();
            let operation = reference_operation(&method, route);
            let mut body = operation["body"].clone();
            let object = if body.is_array() { &mut body[0] } else { &mut body };
            object["notAField"] = true.into();
            let path = route.replace("{area}", "default").replace(['{', '}'], "");
            let path = format!("{path}?{}", operation["query"].as_str().unwrap_or_default());
            let (status, answer) = match route.as_str() {
                // A key cannot send these two.
                "/api/auth/login" => leader.post_as(&op, &path, body),
                "/api/auth/password" => leader.put_as(&op, &path, body),
                _ => with_key(&leader, &key, &method, &path, Some(body)),
            };
            if status != 422 || !refused(&answer["errors"][0]["message"]) {
                taken_anyway.push(format!("{method} {route}: {status} {}", answer["errors"]));
            }
        }
    }
    assert!(taken_anyway.is_empty(), "{taken_anyway:#?}");

    // The same inside an object that the request holds.
    let kind = serde_json::json!({ "type": "email", "to": ["ops@example.org"], "notAField": true });
    let channel = serde_json::json!({ "id": "", "name": "Ops", "kind": kind });
    let level = serde_json::json!({ "class": "sources", "level": "debug", "notAField": true });
    for (path, body) in [
        (
            "/api/settings/alerts/channels",
            serde_json::json!({ "channels": [channel] }),
        ),
        ("/api/settings/log-levels", serde_json::json!({ "overrides": [level] })),
    ] {
        let (status, answer) = with_key(&leader, &key, "PUT", path, Some(body));
        assert_eq!(status, 422, "{path}: {answer}");
        assert!(refused(&answer["errors"][0]["message"]), "{path}: {answer}");
    }
}

/// A change to how a source is judged is refused for a source or a worker group the fleet does not run, so a wrong name
/// is not taken for a change that worked.
#[test]
fn a_source_or_group_that_is_not_deployed_is_refused() {
    let leader = start("unknown-source");
    let op = operator(&leader);
    let mark = serde_json::json!({ "sinceMillis": 0, "was": "outage" });
    let sender_mark = serde_json::json!({ "field": "host", "value": "web01", "sinceMillis": 0, "was": "outage" });
    for (area, no_stats) in [
        ("default", "declares no source"),
        ("nosuch", "Worker group \"nosuch\" not found"),
        ("shared", "Worker group \"shared\" not found"),
    ] {
        let not_deployed = format!("source nosuch is not deployed in worker group {area}; deploy it first");
        let source = format!("/api/areas/{area}/sources/nosuch");
        let answers = [
            leader.put_as(&op, &format!("{source}/preset"), serde_json::json!({ "rows": "fast" })),
            leader.put_as(&op, &format!("{source}/senders/fields"), serde_json::json!({})),
            leader.post_as(&op, &format!("{source}/reset-history"), serde_json::json!({})),
            leader.post_as(&op, &format!("{source}/mark"), mark.clone()),
            leader.post_as(&op, &format!("{source}/senders/mark"), sender_mark.clone()),
        ];
        for (status, answer) in answers {
            assert_eq!(status, 404, "{area}: {answer}");
            assert_eq!(answer["errors"][0]["message"], not_deployed);
        }
        let stats = format!("/api/areas/{area}/stats?kind=source&id=nosuch");
        let (status, answer) = leader.get_as(&op.session, &stats);
        assert_eq!(status, 404, "{area}: {answer}");
        let message = answer["errors"][0]["message"].as_str().unwrap();
        assert!(message.contains(no_stats), "{area}: {message}");
        let (_, past) = leader.get_as(&op.session, &format!("{source}/past"));
        assert_eq!(past["preset"], "balanced", "nothing was kept for {area}");
    }
}

/// An error in one source leaves every source of its worker group still reporting its counts.
#[test]
fn an_error_in_one_source_leaves_the_groups_stats_answering() {
    let leader = start("stats-error");
    let op = operator(&leader);
    let source = |id: &str, brokers: &str| serde_json::json!({ "id": id, "type": "kafka", "brokers": brokers, "topics": ["t"], "groupId": "g" });
    let (status, saved) = leader.put_as(
        &op,
        "/api/areas/default/sources-and-routes?branch=work",
        serde_json::json!({ "sources": [source("bad", ""), source("good", "127.0.0.1:9092")], "routes": [] }),
    );
    assert_eq!(status, 200, "{saved}");
    for id in ["bad", "good"] {
        let stats = format!("/api/areas/default/stats?kind=source&id={id}&branch=work");
        let (status, answer) = leader.get_as(&op.session, &stats);
        assert_eq!(status, 200, "{id}: {answer}");
    }
}

/// A key whose last use cannot be written still works, and the failure is logged under `accounts`, with the other sign-in lines.
#[test]
fn a_keys_last_use_that_cannot_be_written_logs_under_accounts() {
    let leader = start("key-last-use");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "prometheus", "roles": ["administrator"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);
    leader.fail_writes("UPDATE", "api_keys");
    let (status, body) = with_key(&leader, &key, "GET", "/api/accounts", None);
    assert_eq!(status, 200, "{body}");
    leader.said_eventually("accounts identity_unavailable", "a key's last use could not be written");
}

/// Deleting a role that is not there changes nothing, and its security event says it was refused.
#[test]
fn deleting_a_missing_role_is_recorded_as_refused() {
    let leader = start("missing-role");
    let op = operator(&leader);
    assert_eq!(leader.delete_as(&op, "/api/roles/nobody"), 404);
    let events = leader.recorded(&op.session, |events| has(events, "role-delete"));
    let delete = events.iter().find(|e| e["action"] == "role-delete").unwrap();
    assert_eq!(
        (delete["subject"].as_str(), delete["outcome"].as_str()),
        ("nobody", "refused")
    );
}

/// A map color is kept for a worker group on any branch and for `shared`. An id that is neither is refused, and so is a
/// number that is not on the color wheel, so a script is not told that a mistake worked.
#[test]
fn a_map_color_needs_a_worker_group_and_a_number_on_the_wheel() {
    let leader = start("wrong-hue");
    let op = operator(&leader);
    let set = |id: &str, hue: i64| {
        let path = format!("/api/worker-groups/{id}/hue");
        leader.put_as(&op, &path, serde_json::json!({ "hue": hue }))
    };
    let create = |id: &str, hue: i64| {
        let group = serde_json::json!({ "id": id, "name": id, "hue": hue });
        leader.post_as(&op, "/api/worker-groups?branch=work", group)
    };
    let (status, answer) = create("east", 359);
    assert_eq!(status, 200, "{answer}");
    for id in ["default", "east", "shared"] {
        let (status, answer) = set(id, 0);
        assert_eq!(status, 200, "{id}: {answer}");
    }
    let (status, answer) = set("esat", 0);
    assert_eq!(status, 404, "{answer}");
    assert_eq!(
        answer["errors"][0]["message"],
        "there is no worker group esat on any branch"
    );
    for hue in [-1, 360, 70_000] {
        for (status, answer) in [set("east", hue), create("west", hue)] {
            assert_eq!(status, 422, "{answer}");
            assert_eq!(
                answer["errors"][0]["message"],
                format!("hue is {hue}; send a number from 0 to 359")
            );
        }
    }
    let (_, listed) = leader.get_as(&op.session, "/api/worker-groups?branch=work");
    let east = listed["groups"].as_array().unwrap().iter().find(|g| g["id"] == "east");
    assert_eq!(east.unwrap()["hue"], 0);
}

/// A key holds what its account's roles give, and nothing it does not.
#[test]
fn a_key_calls_the_api_with_what_its_accounts_roles_give() {
    let leader = start("key-roles");
    let op = operator(&leader);
    let (status, body) = leader.put_as(
        &op,
        "/api/roles/smeltr-readers",
        serde_json::json!({ "areas": { "shared": "viewer" } }),
    );
    assert_eq!(status, 200, "{body}");
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "nightly export", "roles": ["smeltr-readers"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);

    let (status, body) = with_key(&leader, &key, "GET", "/api/areas/shared", None);
    assert_eq!(status, 200, "{body}");
    let (status, body) = with_key(
        &leader,
        &key,
        "PUT",
        "/api/areas/shared/grok-patterns?branch=work",
        Some(serde_json::json!([])),
    );
    assert_eq!(status, 403, "a viewer's key edited: {body}");
    let (status, _) = with_key(&leader, &key, "GET", "/api/accounts", None);
    assert_eq!(status, 403, "a viewer's key read the roster");

    let (_, roster) = leader.get_as(&op.session, "/api/accounts");
    let listed = &roster["accounts"][1];
    assert_eq!(listed["authSource"], "key", "{roster}");
    assert_eq!(listed["displayName"], "nightly export");
    assert!(
        listed["keys"][0]["lastUsedAt"].is_i64(),
        "a used key reads as never used: {listed}"
    );
    assert!(!roster.to_string().contains(&key), "the roster carried a key");
    assert!(
        roster["accounts"][0].get("keys").is_none(),
        "a person is listed with keys: {roster}"
    );
}

/// An administrator's key needs no browser protection, since no browser attaches it, and what it does is its
/// account's in the audit.
#[test]
fn an_administrators_key_changes_things_as_its_account() {
    let leader = start("key-administrator");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "provisioner", "roles": ["administrator"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);

    let (status, body) = with_key(
        &leader,
        &key,
        "PUT",
        "/api/roles/smeltr-editors",
        Some(serde_json::json!({ "areas": { "shared": "editor" } })),
    );
    assert_eq!(status, 200, "{body}");
    let events = leader.recorded(&op.session, |events| has(events, "role-put"));
    let put = events.iter().find(|e| e["action"] == "role-put").unwrap();
    assert_eq!(put["actor"], "provisioner");
    assert_eq!(put["actor_id"], id.as_str());
}

/// An SFTP source that names no host key yet is captured for the key its server offers. That signs in to nothing, so it
/// needs a server and no more, where any other capture needs a source a save would take.
#[test]
fn an_sftp_server_s_key_is_asked_for_with_its_address_alone() {
    let leader = start("captures-host-key");
    let op = operator(&leader);
    let ask = |host: &str, port: u32, host_key: &str| {
        let source = serde_json::json!({
            "id": "drop", "type": "sftp", "host": host, "port": port, "username": "", "hostKey": host_key,
        });
        leader.post_as(
            &op,
            "/api/captures",
            serde_json::json!({ "group": "default", "source": source }),
        )
    };
    let (status, body) = ask("sftp.example.com", 2222, "");
    assert_eq!(status, 200, "{body}");
    for (host, port, why) in [("", 22, "names no `host`"), ("sftp.example.com", 0, "`port` 0")] {
        let (status, body) = ask(host, port, "");
        assert_ne!(status, 200);
        assert!(body.to_string().contains(why), "{body}");
    }
    let (status, body) = ask("sftp.example.com", 22, "not a key");
    assert_ne!(status, 200);
    assert!(body.to_string().contains("names no `username`"), "{body}");
}

/// Every audited action on a capture says what was captured, with the capture's id in a field of its own, so its start
/// and its end are told as one capture's.
#[test]
fn an_audited_capture_is_described_beside_its_id() {
    let leader = start("captures-audited");
    let op = operator(&leader);
    let open = |path: &str, body: serde_json::Value| {
        let (status, body) = leader.post_as(&op, path, body);
        assert_eq!(status, 200, "{body}");
        body
    };
    let source = serde_json::json!({ "id": "own-metrics", "type": "metrics", "bucketSeconds": 1 });
    let started = open(
        "/api/captures",
        serde_json::json!({ "group": "default", "source": source }),
    );
    let started = started["session"].as_str().expect("a session").to_string();
    open(&format!("/api/captures/{started}/stop"), serde_json::json!({}));
    open(
        "/api/captures/paste",
        serde_json::json!({ "group": "default", "records": [{ "_raw": "a" }] }),
    );
    let (_, mine) = leader.get_as(&op.session, "/api/captures/mine");
    let pasted = mine["capture"]["session"].as_str().expect("a session").to_string();
    assert_eq!(leader.delete_as(&op, &format!("/api/captures/{pasted}")), 200);

    let events = leader.recorded(&op.session, |events| has(events, "capture-discard"));
    for (action, what, id) in [
        ("capture-start", "default: source own-metrics", &started),
        ("capture-stop", "default: source own-metrics", &started),
        ("capture-paste", "default: pasted records", &pasted),
        ("capture-discard", "default: pasted records", &pasted),
    ] {
        let event = events.iter().find(|e| e["action"] == action).expect(action);
        assert!(event["subject"].starts_with(what), "{event:?}");
        assert_eq!(&event["subject_id"], id, "{action}");
    }
}

/// The three answers a worker's token has, and for the same reasons: never made, revoked, and a store that could
/// not say, which this cannot provoke.
#[test]
fn a_revoked_key_and_a_disabled_accounts_keys_are_refused() {
    let leader = start("key-revoked");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "exporter", "roles": ["administrator"] }),
    );
    let (first, first_id) = key_for(&leader, &op, &id);
    let (second, second_id) = key_for(&leader, &op, &id);

    let (status, _) = with_key(&leader, &"0".repeat(64), "GET", "/api/accounts", None);
    assert_eq!(status, 401, "a key never made");

    assert_eq!(
        leader.delete_as(&op, &format!("/api/accounts/{id}/keys/{first_id}")),
        200
    );
    assert_eq!(
        leader.delete_as(&op, &format!("/api/accounts/{id}/keys/{first_id}")),
        404
    );
    for _ in 0..2 {
        let (status, _) = with_key(&leader, &first, "GET", "/api/accounts", None);
        assert_eq!(status, 403, "a revoked key");
    }
    let (status, _) = with_key(&leader, &second, "GET", "/api/accounts", None);
    assert_eq!(status, 200, "revoking one key revoked another");

    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": false }),
    );
    assert_eq!(status, 200, "{body}");
    let (status, _) = with_key(&leader, &second, "GET", "/api/accounts", None);
    assert_eq!(status, 403, "a disabled account's key");
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": true }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["keys"], serde_json::json!([]), "enabling brought keys back");
    let (status, _) = with_key(&leader, &second, "GET", "/api/accounts", None);
    assert_eq!(status, 403, "enabling brought a key back");

    let events = leader.recorded(&op.session, |events| {
        [
            "account-create",
            "key-create",
            "key-revoke",
            "account-disable",
            "account-enable",
        ]
        .iter()
        .all(|action| has(events, action))
    });
    assert!(
        !format!("{events:?}").contains(&second),
        "a security event carried a key"
    );
    // The second key's line is the later one, so once it is there the first key's are too: one for its two requests.
    let of = |lines: &[Recorded], id: &str| lines.iter().filter(|l| l["subject_id"] == id).count();
    let refused = leader.logged(&op.session, "accounts", "key_refused", |lines| {
        of(lines, &second_id) > 0
    });
    assert_eq!(of(&refused, &first_id), 1, "{refused:?}");
    assert_eq!(refused[0]["subject"], "key \"ci\" of exporter");
    assert_eq!(refused[0]["address"], "127.0.0.1");
    assert_eq!(refused[0]["reason"], "revoked");
}

/// A key is a sign-in like a password or a provider's: what it reaches is what its account holds, accounts and
/// keys among them.
#[test]
fn an_administrators_key_manages_accounts() {
    let leader = start("key-accounts");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "provisioner", "roles": ["administrator"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);
    let (status, body) = with_key(
        &leader,
        &key,
        "POST",
        "/api/accounts",
        Some(serde_json::json!({ "authSource": "key", "displayName": "exporter" })),
    );
    assert_eq!(status, 201, "{body}");
    let made = body["id"].as_str().unwrap().to_string();
    let (status, body) = with_key(
        &leader,
        &key,
        "POST",
        &format!("/api/accounts/{made}/keys"),
        Some(serde_json::json!({ "label": "made by a key" })),
    );
    assert_eq!(status, 201, "{body}");
    let second = body["key"].as_str().unwrap().to_string();
    let (status, body) = with_key(&leader, &second, "GET", "/api/me/agent-permissions", None);
    assert_eq!(status, 200, "{body}");
}

/// One caller, one credential: a request carrying both a key and a session is neither's.
#[test]
fn a_key_and_a_session_together_are_refused() {
    let leader = start("key-both");
    let op = operator(&leader);
    let id = key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    let (key, _) = key_for(&leader, &op, &id);
    let status = status_of(
        ureq::get(format!("{}/api/accounts", leader.base))
            .header("cookie", &op.session.cookie)
            .header("authorization", format!("Bearer {key}"))
            .call(),
        "accounts",
    );
    assert_eq!(status, 400);
}

/// Model, points 3 and 7: display names may repeat, a role an account is given must exist, a change names one
/// field, and a local account is given roles as a key account is.
#[test]
fn an_account_is_given_roles_that_exist_and_may_share_a_name() {
    let leader = start("key-refusals");
    let op = operator(&leader);
    key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    let (status, body) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "key", "displayName": "exporter" }),
    );
    assert_eq!(status, 201, "a display name was refused for being taken: {body}");
    let (status, body) = leader.post_as(
        &op,
        "/api/accounts",
        serde_json::json!({ "authSource": "key", "displayName": "importer", "roles": ["nobody"] }),
    );
    assert_eq!(status, 422, "{body}");
    let id = key_account(&leader, &op, serde_json::json!({ "displayName": "importer" }));
    let (status, body) = leader.patch_as(&op, &format!("/api/accounts/{id}"), serde_json::json!({}));
    assert_eq!(status, 422, "a change of nothing: {body}");
    let (_, roster) = leader.get_as(&op.session, "/api/accounts");
    let local = roster["accounts"][0]["id"].as_str().unwrap().to_string();
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{local}"),
        serde_json::json!({ "roles": ["administrator"] }),
    );
    assert_eq!(status, 200, "a local account was refused roles: {body}");
}

// -- the account model -------------------------------------------------------
//
// One test per thing the account model (`docs/architecture/security.md`, Identity and access) says must hold, named
// for it.

/// The password [`local_signed_in`] chooses.
const CHOSEN_PASSWORD: &str = "another perfectly ordinary passphrase";

/// A local account made by `op` from `given` (its roles), signed in with a password of its own.
fn local_signed_in(leader: &Leader, op: &Operator, username: &str, given: serde_json::Value) -> (String, Operator) {
    let mut body = given;
    body["authSource"] = "local".into();
    body["username"] = username.into();
    body["displayName"] = username.into();
    let (status, created) = leader.post_as(op, "/api/accounts", body);
    assert_eq!(status, 201, "{created}");
    let id = created["userId"].as_str().unwrap().to_string();
    let first = leader.sign_in(username, created["temporaryPassword"].as_str().unwrap());
    leader.put_as(
        &Operator { session: first },
        "/api/auth/password",
        serde_json::json!({ "username": username, "newPassword": CHOSEN_PASSWORD }),
    );
    (
        id,
        Operator {
            session: leader.sign_in(username, CHOSEN_PASSWORD),
        },
    )
}

/// Point 3: a local account holds only the roles it is given, signs in without being an administrator, and holds
/// everything from the request after it is given the administrator role.
#[test]
fn a_local_account_holds_only_what_it_is_given() {
    let leader = start("model-local");
    let op = operator(&leader);
    let (status, body) = leader.put_as(
        &op,
        "/api/roles/smeltr-readers",
        serde_json::json!({ "areas": { "shared": "viewer" } }),
    );
    assert_eq!(status, 200, "{body}");
    let (id, dana) = local_signed_in(&leader, &op, "dana", serde_json::json!({ "roles": ["smeltr-readers"] }));
    let (_, session) = leader.get_as(&dana.session, "/api/auth/session");
    assert_eq!(session["administrator"], false, "{session}");
    assert_eq!(leader.get_as(&dana.session, "/api/areas/shared").0, 200);
    let (status, _) = leader.put_as(
        &dana,
        "/api/areas/shared/grok-patterns?branch=work",
        serde_json::json!([]),
    );
    assert_eq!(status, 403, "a viewer edited");
    assert_eq!(
        leader.get_as(&dana.session, "/api/accounts").0,
        403,
        "a viewer read the roster"
    );

    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "roles": ["smeltr-readers", "administrator"] }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        leader.get_as(&dana.session, "/api/accounts").0,
        200,
        "made one, still not one"
    );
}

/// Point 3: a local account that holds no area is refused at sign-in and told why, and losing its last role ends the
/// session it has.
#[test]
fn a_local_account_that_holds_no_area_has_no_session() {
    let leader = start("model-no-area");
    let op = operator(&leader);
    let (id, dana) = local_signed_in(&leader, &op, "dana", serde_json::json!({ "roles": ["administrator"] }));
    let given = |roles: serde_json::Value| {
        let (status, body) = leader.patch_as(
            &op,
            &format!("/api/accounts/{id}"),
            serde_json::json!({ "roles": roles }),
        );
        assert_eq!(status, 200, "{body}");
    };
    let sign_in = |password: &str| {
        let body = serde_json::json!({ "username": "dana", "password": password });
        with_headers(
            &leader,
            &[("origin", &leader.origin)],
            "POST",
            "/api/auth/login",
            Some(body),
        )
    };

    given(serde_json::json!([]));
    assert_eq!(leader.get_as(&dana.session, "/api/areas/shared").0, 401);
    assert!(!signed_in(&leader, &dana.session));
    let (status, body) = sign_in(CHOSEN_PASSWORD);
    assert_eq!(status, 403, "{body}");
    let why = body["errors"][0]["message"].as_str().unwrap();
    assert!(why.contains("ask an administrator"), "{why}");
    // The reason is for whoever knows the password.
    let (status, body) = sign_in("not the password at all");
    assert_eq!(status, 401, "{body}");
    // The log tells an administrator which was which.
    let refused = leader.logged(&op.session, "accounts", "sign_in_refused", |lines| lines.len() == 2);
    for reason in [
        "no role gives access to any area",
        "no enabled account has this username and password",
    ] {
        assert_eq!(
            refused.iter().filter(|line| line["reason"] == reason).count(),
            1,
            "{refused:?}"
        );
    }

    given(serde_json::json!(["administrator"]));
    assert_eq!(sign_in(CHOSEN_PASSWORD).0, 200);
}

/// Point 3: at least one enabled local administrator remains, so the last one's administrator role is not taken.
#[test]
fn the_last_local_administrator_keeps_the_role() {
    let leader = start("model-last-admin");
    let op = operator(&leader);
    let (_, roster) = leader.get_as(&op.session, "/api/accounts");
    let admin = roster["accounts"][0]["id"].as_str().unwrap().to_string();
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{admin}"),
        serde_json::json!({ "roles": [] }),
    );
    assert_eq!(status, 409, "{body}");
}

/// Point 5: a key expires in whole days, 90 unless asked otherwise, or never, answered with when; only a key account
/// holds one.
#[test]
fn a_key_is_made_to_expire_in_days_and_only_for_a_key_account() {
    let leader = start("model-expiry");
    let op = operator(&leader);
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "exporter", "roles": ["administrator"] }),
    );
    let (status, created) = leader.post_as(
        &op,
        &format!("/api/accounts/{id}/keys"),
        serde_json::json!({ "label": "ci", "expiresInDays": 1 }),
    );
    assert_eq!(status, 201, "{created}");
    assert_eq!(
        created["expiresAt"].as_i64().unwrap() - created["createdAt"].as_i64().unwrap(),
        86_400_000
    );
    let key = created["key"].as_str().unwrap();
    assert_eq!(with_key(&leader, key, "GET", "/api/accounts", None).0, 200);
    let (_, roster) = leader.get_as(&op.session, "/api/accounts");
    assert_eq!(roster["accounts"][1]["keys"][0]["expiresAt"], created["expiresAt"]);

    let (status, body) = leader.post_as(
        &op,
        &format!("/api/accounts/{id}/keys"),
        serde_json::json!({ "expiresInDays": 0 }),
    );
    assert_eq!(status, 422, "{body}");
    for (asked, days) in [
        (serde_json::json!({}), Some(90)),
        (serde_json::json!({ "expiresInDays": null }), None),
    ] {
        let (status, made) = leader.post_as(&op, &format!("/api/accounts/{id}/keys"), asked);
        assert_eq!(status, 201, "{made}");
        let lasts = made["expiresAt"]
            .as_i64()
            .map(|at| at - made["createdAt"].as_i64().unwrap());
        assert_eq!(lasts, days.map(|d: i64| d * 86_400_000), "{made}");
    }
    let admin = roster["accounts"][0]["id"].as_str().unwrap().to_string();
    let (status, body) = leader.post_as(&op, &format!("/api/accounts/{admin}/keys"), serde_json::json!({}));
    assert_eq!(status, 404, "a local account was given a key: {body}");
}

/// Points 2 and 7: a key account sets its own agent permissions as any account does, through its key.
#[test]
fn a_key_account_sets_its_own_agent_permissions() {
    let leader = start("model-key-agent");
    let op = operator(&leader);
    let model = FakeModel::start();
    agents_on(&leader, &op, &model);
    let id = key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    let (key, _) = key_for(&leader, &op, &id);
    let (status, body) = with_key(
        &leader,
        &key,
        "PUT",
        "/api/me/agent-permissions",
        Some(serde_json::json!({ "administrator": true, "default": "deployer" })),
    );
    assert_eq!(status, 200, "{body}");
    let (_, permissions) = with_key(&leader, &key, "GET", "/api/me/agent-permissions", None);
    assert_eq!(permissions["administrator"], true);
}

/// Point 7: renaming and disabling are one write for every account, audited alike.
#[test]
fn every_account_is_renamed_and_disabled_alike() {
    let leader = start("model-same-writes");
    let op = operator(&leader);
    let (local, _) = local_signed_in(&leader, &op, "dana", serde_json::json!({ "roles": ["administrator"] }));
    let key = key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    for id in [&local, &key] {
        for change in [
            serde_json::json!({ "displayName": "same" }),
            serde_json::json!({ "enabled": false }),
        ] {
            let (status, body) = leader.patch_as(&op, &format!("/api/accounts/{id}"), change);
            assert_eq!(status, 200, "{body}");
        }
    }
    let count = |events: &[Recorded], action: &str| {
        events
            .iter()
            .filter(|e| e["action"] == action && e["subject"] == "same" && [&local, &key].contains(&&e["subject_id"]))
            .count()
    };
    leader.recorded(&op.session, |events| {
        (count(events, "account-rename"), count(events, "account-disable")) == (2, 2)
    });
}

/// Several fields in one request change together, or not at all when one is refused, with a security event for each.
#[test]
fn an_account_changes_several_fields_together_or_none() {
    let leader = start("account-several-fields");
    let op = operator(&leader);
    let id = key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    let (key, _) = key_for(&leader, &op, &id);
    let (status, changed) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "displayName": "renamed", "roles": ["administrator"], "enabled": false }),
    );
    assert_eq!(status, 200, "{changed}");
    assert_eq!(changed["displayName"], "renamed");
    assert_eq!(changed["roles"], serde_json::json!(["administrator"]));
    assert_eq!(changed["enabled"], false);
    let (status, _) = with_key(&leader, &key, "GET", "/api/accounts", None);
    assert_eq!(status, 403, "a disabled account's key");

    let account = || leader.get_as(&op.session, "/api/accounts").1["accounts"][0].clone();
    let before = account();
    let admin = before["id"].as_str().unwrap().to_string();
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{admin}"),
        serde_json::json!({ "displayName": "gone", "enabled": false }),
    );
    assert_eq!(status, 409, "{body}");
    assert_eq!(account(), before, "a refused change left something behind");

    leader.recorded(&op.session, |events| {
        let outcomes = |subject: &str, action: &str| -> Vec<String> {
            events
                .iter()
                .filter(|e| e["action"] == action && e.get("subject_id").is_some_and(|id| id == subject))
                .map(|e| e["outcome"].clone())
                .collect()
        };
        ["account-rename", "account-access", "account-disable"]
            .iter()
            .all(|action| outcomes(&id, action) == ["ok"])
            && ["account-rename", "account-disable"]
                .iter()
                .all(|action| outcomes(&admin, action) == ["refused"])
    });
}

// -- OIDC sign-in --------------------------------------------------------------

/// URL-safe base64 without padding, as JOSE writes it.
fn b64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

/// Who the provider signs in, without asking, the next time it is visited.
#[derive(Clone)]
struct Person {
    subject: String,
    name: String,
    email: String,
    groups: Vec<String>,
}

/// What the provider remembers between handing out a code and taking it back.
struct Issued {
    nonce: String,
    challenge: String,
}

struct ProviderState {
    issuer: String,
    key: aws_lc_rs::signature::EcdsaKeyPair,
    person: Mutex<Person>,
    codes: Mutex<std::collections::HashMap<String, Issued>>,
    /// The refresh tokens it will still take. Each is spent by one use and replaced by a new one.
    refresh_tokens: Mutex<std::collections::HashSet<String>>,
    /// Set once the person's session here has ended: no refresh is taken after.
    grants_withdrawn: std::sync::atomic::AtomicBool,
    /// The id of the key it says it signs with. Its key set holds only `k1`.
    signs_with: Mutex<&'static str>,
    /// Set when the key set cannot be read.
    keys_unreadable: std::sync::atomic::AtomicBool,
}

/// An OpenID provider in this process: discovery, its key, an authorize endpoint that signs in [`Person`] at once,
/// and a token endpoint that holds to PKCE and the client's secret.
struct Provider {
    base: String,
    state: Arc<ProviderState>,
    _runtime: tokio::runtime::Runtime,
}

const CLIENT_ID: &str = "smeltr";
const CLIENT_SECRET: &str = "s3cret-value";

impl Provider {
    fn start(person: Person) -> Provider {
        use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
        use axum::routing::{get, post};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind((ORIGIN_HOST, 0)))
            .unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(ProviderState {
            issuer: base.clone(),
            key: EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).unwrap(),
            person: Mutex::new(person),
            codes: Mutex::new(std::collections::HashMap::new()),
            refresh_tokens: Mutex::new(std::collections::HashSet::new()),
            grants_withdrawn: std::sync::atomic::AtomicBool::new(false),
            signs_with: Mutex::new("k1"),
            keys_unreadable: std::sync::atomic::AtomicBool::new(false),
        });
        let app = axum::Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/jwks", get(jwks))
            .route("/authorize", get(authorize))
            .route("/token", post(token))
            .with_state(state.clone());
        runtime.spawn(async move { axum::serve(listener, app).await.unwrap() });
        Provider {
            base,
            state,
            _runtime: runtime,
        }
    }

    fn becomes(&self, person: Person) {
        *self.state.person.lock() = person;
    }

    /// Withdraw every refresh token handed out, as a provider does when the person's session there ends. A refresh
    /// already past its check still hands out a new token, so a flag, not the set, refuses each refresh after.
    fn withdraws_grants(&self) {
        (self.state.grants_withdrawn).store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// From now on, answer no request for the keys.
    fn hides_its_keys(&self) {
        (self.state.keys_unreadable).store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn discovery(axum::extract::State(p): axum::extract::State<Arc<ProviderState>>) -> axum::Json<serde_json::Value> {
    axum::Json(serde_json::json!({
        "issuer": p.issuer,
        "authorization_endpoint": format!("{}/authorize", p.issuer),
        "token_endpoint": format!("{}/token", p.issuer),
        "jwks_uri": format!("{}/jwks", p.issuer),
        "response_types_supported": ["code"],
        "code_challenge_methods_supported": ["S256"],
        "id_token_signing_alg_values_supported": ["ES256"],
    }))
}

async fn jwks(axum::extract::State(p): axum::extract::State<Arc<ProviderState>>) -> axum::response::Response {
    use aws_lc_rs::signature::KeyPair;
    use axum::response::IntoResponse;
    if p.keys_unreadable.load(std::sync::atomic::Ordering::SeqCst) {
        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    // An uncompressed point: 0x04, then x, then y.
    let point = p.key.public_key().as_ref().to_vec();
    axum::Json(serde_json::json!({ "keys": [{
        "kty": "EC", "crv": "P-256", "kid": "k1", "use": "sig", "alg": "ES256",
        "x": b64url(&point[1..33]), "y": b64url(&point[33..65]),
    }]}))
    .into_response()
}

async fn authorize(
    axum::extract::State(p): axum::extract::State<Arc<ProviderState>>,
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    assert_eq!(q["client_id"], CLIENT_ID);
    assert_eq!(q["response_type"], "code");
    assert_eq!(q["code_challenge_method"], "S256");
    let code = format!("code-{}", p.codes.lock().len());
    p.codes.lock().insert(
        code.clone(),
        Issued {
            nonce: q["nonce"].clone(),
            challenge: q["code_challenge"].clone(),
        },
    );
    let back = format!("{}?code={code}&state={}", q["redirect_uri"], q["state"]);
    (axum::http::StatusCode::FOUND, [(axum::http::header::LOCATION, back)]).into_response()
}

async fn token(
    axum::extract::State(p): axum::extract::State<Arc<ProviderState>>,
    headers: axum::http::HeaderMap,
    axum::Form(form): axum::Form<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let refused = |why: &str| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({ "error": "invalid_grant", "error_description": why })),
        )
            .into_response()
    };
    // The client's secret, in a Basic header or in the form: whichever the leader chose.
    let basic = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .map(str::to_string);
    let in_form = form.get("client_secret").map(|s| s == CLIENT_SECRET).unwrap_or(false);
    let in_header = basic.is_some_and(|b| {
        let expected = format!("{CLIENT_ID}:{CLIENT_SECRET}");
        let standard = b64url(expected.as_bytes()).replace('-', "+").replace('_', "/");
        b.trim_end_matches('=') == standard
    });
    if !in_form && !in_header {
        return refused("the client did not prove itself");
    }
    if form.get("grant_type").map(String::as_str) == Some("refresh_token") {
        let spent = form
            .get("refresh_token")
            .is_some_and(|t| p.refresh_tokens.lock().remove(t));
        if !spent || p.grants_withdrawn.load(std::sync::atomic::Ordering::SeqCst) {
            return refused("unknown refresh token");
        }
        // A refreshed ID token carries no nonce (OpenID Connect Core 12.2).
        return axum::Json(tokens_for(&p, None)).into_response();
    }
    let Some(issued) = form.get("code").and_then(|c| p.codes.lock().remove(c)) else {
        return refused("unknown code");
    };
    let verifier = form.get("code_verifier").cloned().unwrap_or_default();
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, verifier.as_bytes());
    if b64url(digest.as_ref()) != issued.challenge {
        return refused("PKCE");
    }
    axum::Json(tokens_for(&p, Some(&issued.nonce))).into_response()
}

/// The token endpoint's answer for whoever [`Person`] is now: an ID token carrying `nonce` if given, and a fresh
/// refresh token.
fn tokens_for(p: &ProviderState, nonce: Option<&str>) -> serde_json::Value {
    let person = p.person.lock().clone();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let header = serde_json::json!({ "alg": "ES256", "kid": *p.signs_with.lock(), "typ": "JWT" });
    let header = b64url(header.to_string().as_bytes());
    let mut claims = serde_json::json!({
        "iss": p.issuer, "sub": person.subject, "aud": CLIENT_ID, "iat": now, "exp": now + 300,
        "name": person.name, "email": person.email, "email_verified": true, "groups": person.groups,
    });
    if let Some(nonce) = nonce {
        claims["nonce"] = nonce.into();
    }
    let signed = format!("{header}.{}", b64url(claims.to_string().as_bytes()));
    let signature = p
        .key
        .sign(&aws_lc_rs::rand::SystemRandom::new(), signed.as_bytes())
        .unwrap();
    let id_token = format!("{signed}.{}", b64url(signature.as_ref()));
    let mut random = [0u8; 16];
    aws_lc_rs::rand::fill(&mut random).unwrap();
    let refresh_token = b64url(&random);
    p.refresh_tokens.lock().insert(refresh_token.clone());
    serde_json::json!({
        "access_token": "a", "token_type": "Bearer", "id_token": id_token, "refresh_token": refresh_token,
    })
}

/// A browser that does not follow redirects, so each hop can be looked at.
fn browser() -> ureq::Agent {
    ureq::Agent::config_builder()
        .max_redirects(0)
        .http_status_as_error(false)
        .build()
        .new_agent()
}

/// The `name=value` of the cookie called `name` that `response` sets.
fn set_cookie(response: &ureq::http::Response<ureq::Body>, name: &str) -> Option<String> {
    response
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or("").to_string())
        .find(|c| c.starts_with(&format!("{name}=")) && c.len() > name.len() + 1)
}

/// The `name=value` of the cookie binding a browser to the flow `response` started. Named per flow.
fn binding_cookie(response: &ureq::http::Response<ureq::Body>) -> Option<String> {
    response
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or("").to_string())
        .find(|c| c.starts_with("smeltr_oidc_") && !c.ends_with('='))
}

fn location(response: &ureq::http::Response<ureq::Body>) -> String {
    response
        .headers()
        .get("location")
        .expect("a redirect")
        .to_str()
        .unwrap()
        .to_string()
}

/// One sign-in through the provider, as a browser makes it. Where it ended, and the session cookie if it set one.
fn oidc_sign_in(leader: &Leader) -> (String, Option<String>) {
    let browser = browser();
    let started = browser
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    assert_eq!(started.status(), 303);
    let binding = binding_cookie(&started).expect("a cookie binding the flow to this browser");
    let at_provider = browser.get(location(&started)).call().unwrap();
    let back = location(&at_provider);
    let returned = browser.get(back).header("cookie", &binding).call().unwrap();
    assert_eq!(returned.status(), 303);
    (location(&returned), set_cookie(&returned, "smeltr_session"))
}

fn configure_oidc(leader: &Leader, op: &Operator, provider: &Provider, admin_group: &str) -> serde_json::Value {
    let (status, body) = leader.put_as(
        op,
        "/api/settings/oidc",
        serde_json::json!({
            "enabled": true,
            "issuer": provider.base,
            "clientId": CLIENT_ID,
            "clientSecret": CLIENT_SECRET,
        }),
    );
    assert_eq!(status, 200);
    // The administrator role, given by the group, which is also what lets a person holding it in.
    let (status, role) = leader.put_as(
        op,
        "/api/roles/administrator",
        serde_json::json!({ "groups": [admin_group] }),
    );
    assert_eq!(status, 200, "{role}");
    body
}

fn ada() -> Person {
    Person {
        subject: "00u-ada".to_string(),
        name: "Ada Lovelace".to_string(),
        email: "ada@example.com".to_string(),
        groups: vec!["smeltr-admins".to_string()],
    }
}

/// The whole path: an administrator configures the provider, a person signs in through it, and the session they
/// get is the same as a password's -- the fleet opens to it, and disabling the account ends it.
#[test]
fn a_provider_sign_in_ends_in_a_session_like_a_password_one() {
    let leader = start("oidc");
    let op = operator(&leader);
    assert_eq!(
        leader.get_as(&op.session, "/api/auth/oidc").1["offered"],
        false,
        "offered before it was configured"
    );
    let provider = Provider::start(ada());
    let body = configure_oidc(&leader, &op, &provider, "smeltr-admins");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["settings"]["clientSecretSet"], true, "{body}");
    assert!(
        body["settings"].get("clientSecret").is_none(),
        "the secret came back: {body}"
    );
    assert_eq!(
        body["settings"]["redirectUri"],
        format!("{}/api/auth/oidc/callback", leader.origin)
    );
    assert_eq!(leader.get_as(&op.session, "/api/auth/oidc").1["offered"], true);

    let (ended, cookie) = oidc_sign_in(&leader);
    assert_eq!(ended, "/");
    let session = Session {
        cookie: cookie.expect("a session cookie"),
        csrf: String::new(),
    };
    assert_eq!(leader.get_as(&session, "/api/accounts").0, 200);
    let (_, me) = leader.get_as(&session, "/api/auth/session");
    assert_eq!(me["authSource"], "oidc", "{me}");
    assert_eq!(me["displayName"], "Ada Lovelace", "{me}");
    assert_eq!(me["providerLogin"], "ada@example.com", "{me}");
    assert_eq!(me["mustChangePassword"], false, "{me}");

    // An OIDC administrator manages accounts like a local one.
    let oidc_op = Operator {
        session: Session {
            cookie: session.cookie.clone(),
            csrf: me["csrf"].as_str().unwrap().to_string(),
        },
    };
    let (status, body) = leader.post_as(
        &oidc_op,
        "/api/accounts",
        serde_json::json!({ "authSource": "local", "roles": ["administrator"], "username": "grace", "displayName": "Grace" }),
    );
    assert_eq!(status, 201, "{body}");

    // Signing in again is the same account, not a second one.
    let (ended, _) = oidc_sign_in(&leader);
    assert_eq!(ended, "/");
    let (_, users) = leader.get_as(&op.session, "/api/accounts");
    let oidc: Vec<_> = users["accounts"]
        .as_array()
        .expect("a roster")
        .iter()
        .filter(|u| u["authSource"] == "oidc")
        .collect();
    assert_eq!(oidc.len(), 1, "{users}");
    assert_eq!(oidc[0]["providerLogin"], "ada@example.com", "{users}");
    let id = oidc[0]["id"].as_str().unwrap().to_string();

    // In no group a role names, the provider's word is not enough.
    provider.becomes(Person {
        groups: vec![],
        ..ada()
    });
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=refused".to_string(), None));

    // Disabled, the account's session ends and it cannot sign in again.
    provider.becomes(ada());
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": false }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(leader.get_as(&session, "/api/accounts").0, 401);
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=refused".to_string(), None));

    // Enabled again, it signs in afresh, and the session disabling ended stays ended.
    let (status, body) = leader.patch_as(
        &op,
        &format!("/api/accounts/{id}"),
        serde_json::json!({ "enabled": true }),
    );
    assert_eq!(status, 200, "{body}");
    let (ended, again) = oidc_sign_in(&leader);
    assert_eq!(ended, "/");
    assert!(again.is_some());
    assert_eq!(leader.get_as(&session, "/api/accounts").0, 401);

    // An ID token that names nobody, and a provider that refuses, end the same way.
    provider.becomes(Person {
        subject: String::new(),
        ..ada()
    });
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=refused".to_string(), None));
    let started = browser()
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    let to_provider = location(&started);
    let state = to_provider.split(['?', '&']).find(|p| p.starts_with("state=")).unwrap();
    let refused = browser()
        .get(format!(
            "{}/api/auth/oidc/callback?error=access_denied&{state}",
            leader.base
        ))
        .header("cookie", binding_cookie(&started).unwrap())
        .call()
        .unwrap();
    assert_eq!(location(&refused), "/?oidc=refused");

    // An administrator reads why each was refused and, once the provider has said who it was, who it was.
    let lines = leader.logged(&op.session, "accounts", "sign_in_refused", |lines| lines.len() == 4);
    for (reason, login) in [
        ("no role gives access to any area", Some("ada@example.com")),
        ("the account is disabled", Some("ada@example.com")),
        (
            "the ID token was refused: its subject is empty or longer than 255 characters",
            None,
        ),
        ("the provider refused the sign-in: access_denied", None),
    ] {
        let line = lines.iter().find(|line| line["reason"] == reason);
        let line = line.unwrap_or_else(|| panic!("no line says {reason:?}: {lines:?}"));
        assert_eq!(line.get("login").map(String::as_str), login, "{line:?}");
    }

    // Every refusal is on the record, and so is what the settings change touched.
    let refused = |events: &[Recorded]| {
        events
            .iter()
            .filter(|e| e["action"] == "login" && e["outcome"] == "refused")
            .count()
    };
    let events = leader.recorded(&op.session, |events| refused(events) >= 4 && has(events, "oidc-change"));
    assert_eq!(refused(&events), 4, "{events:?}");
    let change = events.iter().find(|e| e["action"] == "oidc-change").unwrap();
    assert_eq!(
        change["subject"], "turned on, issuer, client id, client secret",
        "{events:?}"
    );

    // And a password still signs in, whatever the provider does.
    leader.sign_in("admin", SETTLED_PASSWORD);
}

/// A token signed with a key the provider does not publish is refused. When the keys cannot be read, the leader
/// cannot check the token, so it blames the provider and does not refuse the person.
#[test]
fn a_token_is_refused_for_its_key_only_when_the_keys_can_be_read() {
    let leader = start("oidc-unread-key");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");
    *provider.state.signs_with.lock() = "k2";
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=refused".to_string(), None));
    let lines = leader.logged(&op.session, "accounts", "sign_in_refused", |lines| lines.len() == 1);
    assert_eq!(
        lines[0]["reason"],
        "the ID token was refused: it was signed with a key the provider does not publish"
    );

    provider.hides_its_keys();
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=provider".to_string(), None));
    leader.said_eventually("accounts provider", "the OIDC provider's keys could not be read");
}

/// A sign-in the store cannot record is turned away, and the failure is logged under `accounts`, with the other sign-in lines.
#[test]
fn a_sign_in_that_cannot_be_recorded_logs_under_accounts() {
    let leader = start("oidc-unrecorded");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");
    leader.fail_writes("INSERT", "oidc_identities");
    let (_, session) = oidc_sign_in(&leader);
    assert_eq!(session, None, "a sign-in the store did not record has a session");
    leader.said_eventually("accounts identity_unavailable", "an OIDC sign-in could not be recorded");
}

/// A flow is finished only by the browser that started it, and only once: a link carrying somebody else's code and
/// state signs nobody in.
#[test]
fn a_callback_from_another_browser_or_a_second_time_is_refused() {
    let leader = start("oidc-binding");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");

    let browser = browser();
    let started = browser
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    let binding = binding_cookie(&started).unwrap();
    let back = location(&browser.get(location(&started)).call().unwrap());

    let elsewhere = browser.get(&back).call().unwrap();
    assert_eq!(location(&elsewhere), "/?oidc=expired");
    assert_eq!(set_cookie(&elsewhere, "smeltr_session"), None);

    // The flow was spent by that attempt, so even its own browser cannot finish it now.
    let replayed = browser.get(&back).header("cookie", &binding).call().unwrap();
    assert_eq!(location(&replayed), "/?oidc=expired");
    assert_eq!(set_cookie(&replayed, "smeltr_session"), None);
}

/// Each flow has a cookie of its own: a second sign-in in another tab leaves the first one able to finish, and one
/// flow's cookie does not finish another, so a link carrying an attacker's code and state signs a visitor in as
/// nobody even when the visitor holds a live flow of their own.
#[test]
fn each_flow_is_finished_only_with_its_own_cookie() {
    let leader = start("oidc-tabs");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");
    let browser = browser();
    let begin = || {
        let started = browser
            .get(format!("{}/api/auth/oidc/start", leader.base))
            .call()
            .unwrap();
        let cookie = binding_cookie(&started).unwrap();
        let back = location(&browser.get(location(&started)).call().unwrap());
        (cookie, back)
    };
    let (first_cookie, first_back) = begin();
    let (second_cookie, second_back) = begin();
    assert_ne!(first_cookie.split('=').next(), second_cookie.split('=').next());

    // The attacker's flow, finished with the visitor's own cookie for another flow.
    let crossed = browser
        .get(&first_back)
        .header("cookie", &second_cookie)
        .call()
        .unwrap();
    assert_eq!(location(&crossed), "/?oidc=expired");

    // Both cookies sent, as a browser holding two flows sends them: the second still finishes.
    let both = format!("{first_cookie}; {second_cookie}");
    let finished = browser.get(&second_back).header("cookie", &both).call().unwrap();
    assert_eq!(location(&finished), "/");
    assert!(set_cookie(&finished, "smeltr_session").is_some());
}

/// The settings are read again when the provider sends a person back, so turning OIDC off while somebody is at
/// the provider ends their sign-in.
#[test]
fn turning_oidc_off_ends_a_sign_in_under_way() {
    let leader = start("oidc-off");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");
    let browser = browser();
    let started = browser
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    let cookie = binding_cookie(&started).unwrap();
    let back = location(&browser.get(location(&started)).call().unwrap());

    let (_, body) = leader.put_as(
        &op,
        "/api/settings/oidc",
        serde_json::json!({
            "enabled": false, "issuer": provider.base, "clientId": CLIENT_ID,
        }),
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        body["settings"]["clientSecretSet"], true,
        "turning it off kept the secret: {body}"
    );
    let returned = browser.get(&back).header("cookie", &cookie).call().unwrap();
    assert_eq!(location(&returned), "/?oidc=unavailable");
    assert_eq!(set_cookie(&returned, "smeltr_session"), None);
}

/// A script that saves the provider without `groupsClaim` keeps the stored name. An empty name goes back to the
/// default.
#[test]
fn a_groups_claim_left_out_keeps_the_stored_one() {
    let leader = start("oidc-groups-claim");
    let op = operator(&leader);
    for (sent, stored) in [
        (serde_json::json!({}), "groups"),
        (serde_json::json!({ "groupsClaim": "memberOf" }), "memberOf"),
        (serde_json::json!({}), "memberOf"),
        (serde_json::json!({ "groupsClaim": "" }), "groups"),
    ] {
        let mut request = serde_json::json!({
            "enabled": false, "issuer": "https://id.example.com", "clientId": CLIENT_ID,
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(sent.as_object().unwrap().clone());
        let (_, body) = leader.put_as(&op, "/api/settings/oidc", request);
        assert_eq!(body["ok"], true, "{sent}: {body}");
        assert_eq!(body["settings"]["groupsClaim"], stored, "{sent}: {body}");
    }
}

/// The provider sends a person back to the configured origin, where a cookie set under an alias would not be
/// sent. A sign-in started at an alias moves to the configured origin before it begins.
#[test]
fn a_sign_in_started_at_an_alias_moves_to_the_configured_origin() {
    let leader = start("oidc-alias");
    let op = operator(&leader);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, "smeltr-admins");
    let port = leader.base.rsplit(':').next().unwrap();
    let started = browser()
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .header("host", format!("localhost:{port}"))
        .call()
        .unwrap();
    assert_eq!(started.status(), 303);
    assert_eq!(location(&started), format!("{}/api/auth/oidc/start", leader.origin));
    assert_eq!(binding_cookie(&started), None);
}

/// Turning sign-in on reads the provider first, so a setting that cannot work is refused when it is saved.
#[test]
fn a_provider_that_cannot_be_read_is_refused_when_saved() {
    let leader = start("oidc-refused");
    let op = operator(&leader);
    for issuer in ["http://127.0.0.1:1", "http://id.example.com"] {
        let (_, body) = leader.put_as(
            &op,
            "/api/settings/oidc",
            serde_json::json!({
                "enabled": true, "issuer": issuer, "clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET,
            }),
        );
        assert_eq!(body["ok"], false, "{issuer}: {body}");
        assert_eq!(body["settings"]["enabled"], false, "{issuer}: {body}");
    }
    let started = browser()
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    assert_eq!(location(&started), "/?oidc=unavailable");
}

// -- what an area-restricted account may do -----------------------------------

/// The group every provider account here holds. Its role only views `shared`, so it lets a person in and gives them
/// nothing in `west`: what they may do there comes from the other groups they hold.
const SIGN_IN_GROUP: &str = "smeltr-users";

/// A leader whose provider signs people in through [`SIGN_IN_GROUP`], with a `west` group deployed and two roles
/// over it: `smeltr-west-view` (viewer) and `smeltr-west-edit` (editor).
fn with_west_roles(label: &str) -> (Leader, Operator, Provider) {
    with_west_roles_and(label, &[])
}

/// [`with_west_roles`], with extra environment for the leader.
fn with_west_roles_and(label: &str, extra: &[(&str, &str)]) -> (Leader, Operator, Provider) {
    let leader = start_with(label, extra);
    let op = operator(&leader);
    deploy_something(&leader, &op);
    let provider = Provider::start(ada());
    configure_oidc(&leader, &op, &provider, SIGN_IN_GROUP);
    // `configure_oidc` makes its group give the administrator role; here it gives a role that only views shared.
    let roles = [
        ("administrator", serde_json::json!({ "groups": [] })),
        (
            SIGN_IN_GROUP,
            serde_json::json!({ "groups": [SIGN_IN_GROUP], "areas": { "shared": "viewer" } }),
        ),
        (
            "smeltr-west-view",
            serde_json::json!({ "groups": ["smeltr-west-view"], "areas": { "west": "viewer" } }),
        ),
        (
            "smeltr-west-edit",
            serde_json::json!({ "groups": ["smeltr-west-edit"], "areas": { "west": "editor" } }),
        ),
        (
            "smeltr-west-deploy",
            serde_json::json!({ "groups": ["smeltr-west-deploy"], "areas": { "west": "deployer" } }),
        ),
    ];
    for (name, role) in roles {
        let (status, body) = leader.put_as(&op, &format!("/api/roles/{name}"), role);
        assert_eq!(status, 200, "{name}: {body}");
    }
    (leader, op, provider)
}

/// Sign in through the provider as someone holding `groups` besides [`SIGN_IN_GROUP`], with the CSRF value an
/// unsafe request needs.
fn provider_account(leader: &Leader, provider: &Provider, groups: &[&str]) -> Operator {
    provider.becomes(dana(groups));
    let (ended, cookie) = oidc_sign_in(leader);
    assert_eq!(ended, "/");
    let mut session = Session {
        cookie: cookie.expect("a session cookie"),
        csrf: String::new(),
    };
    let (status, me) = leader.get_as(&session, "/api/auth/session");
    assert_eq!(status, 200, "{me}");
    assert_eq!(me["access"]["administrator"], false, "{me}");
    session.csrf = me["csrf"].as_str().expect("a csrf token").to_string();
    Operator { session }
}

/// Dana, holding `groups` besides [`SIGN_IN_GROUP`].
fn dana(groups: &[&str]) -> Person {
    Person {
        subject: "00u-dana".to_string(),
        name: "Dana Okafor".to_string(),
        email: "dana@example.com".to_string(),
        groups: std::iter::once(SIGN_IN_GROUP)
            .chain(groups.iter().copied())
            .map(str::to_string)
            .collect(),
    }
}

/// A source to save, which every scope accepts.
fn a_source() -> serde_json::Value {
    serde_json::json!({ "sources": [{ "id": "storefront", "type": "logs" }] })
}

/// A save and a move to a misspelled worker group are refused, and neither creates it.
#[test]
fn a_worker_group_the_branch_does_not_have_is_refused() {
    let leader = start("missing-group");
    let op = operator(&leader);
    let (status, body) = leader.put_as(&op, "/api/areas/shared/sources-and-routes?branch=work", a_source());
    assert_eq!(status, 200, "{body}");
    let to_wset = serde_json::json!({ "part": "source", "id": "storefront", "to": "wset" });
    for (what, (status, body)) in [
        (
            "save",
            leader.put_as(&op, "/api/areas/wset/sources-and-routes?branch=work", a_source()),
        ),
        (
            "move",
            leader.post_as(&op, "/api/areas/shared/moves?branch=work", to_wset),
        ),
    ] {
        assert_eq!(status, 404, "{what}: {body}");
        assert_eq!(
            body["errors"][0]["message"], "this branch has no worker group \"wset\"",
            "{what}"
        );
    }
    let (_, listed) = leader.get_as(&op.session, "/api/worker-groups?branch=work");
    assert!(!listed.to_string().contains("wset"), "{listed}");
}

/// A viewer reads their group and nothing else, and changes nothing in it.
#[test]
fn a_viewer_reads_their_group_and_saves_nothing() {
    let (leader, _op, provider) = with_west_roles("oidc-viewer");
    let viewer = provider_account(&leader, &provider, &["smeltr-west-view"]);

    let (status, body) = leader.get_as(&viewer.session, "/api/areas/west");
    assert_eq!(status, 200, "{body}");
    let (status, body) = leader.get_as(&viewer.session, "/api/areas/east");
    assert_eq!(status, 403, "read a group no role gives: {body}");

    let (status, body) = leader.put_as(&viewer, "/api/areas/west/sources-and-routes?branch=dana", a_source());
    assert_eq!(status, 403, "a viewer saved: {body}");
    let (status, body) = leader.get_as(&viewer.session, "/api/accounts");
    assert_eq!(status, 403, "a viewer read the roster: {body}");
}

/// An editor saves in their group and opens a change, but deploying it takes a deployer.
#[test]
fn an_editor_saves_in_their_group_and_does_not_deploy() {
    let (leader, _op, provider) = with_west_roles("oidc-editor");
    let editor = provider_account(&leader, &provider, &["smeltr-west-edit"]);

    let (status, body) = leader.put_as(&editor, "/api/areas/west/sources-and-routes?branch=dana", a_source());
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    let (status, body) = leader.put_as(&editor, "/api/areas/east/sources-and-routes?branch=dana", a_source());
    assert_eq!(status, 403, "saved in a group no role gives: {body}");
    let (status, body) = leader.post_as(
        &editor,
        "/api/areas/west/moves?branch=dana",
        serde_json::json!({ "part": "source", "id": "storefront", "to": "east" }),
    );
    assert_eq!(status, 403, "moved into a group no role gives: {body}");

    let (status, body) = leader.post_as(
        &editor,
        "/api/branches/dana/open",
        serde_json::json!({ "title": "A storefront source", "description": "" }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["ok"], true, "{body}");

    let (status, body) = leader.post_as(&editor, "/api/branches/dana/deploy", serde_json::json!({}));
    assert_eq!(status, 403, "an editor deployed a change: {body}");
    let (status, body) = leader.post_as(&editor, "/api/main/deploy", serde_json::json!({}));
    assert_eq!(status, 403, "an editor deployed a commit: {body}");
    let (status, body) = leader.get_as(&editor.session, "/api/accounts");
    assert_eq!(status, 403, "an editor read the roster: {body}");
}

/// `branch` saved in west and opened for review, as `who`.
fn open_a_change(leader: &Leader, who: &Operator, branch: &str) {
    let (status, body) = leader.put_as(
        who,
        &format!("/api/areas/west/sources-and-routes?branch={branch}"),
        a_source(),
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = leader.post_as(
        who,
        &format!("/api/branches/{branch}/open"),
        serde_json::json!({ "title": "A storefront source", "description": "" }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["ok"], true, "{body}");
}

/// What approving `branch`'s change as `who` answers.
fn approve(leader: &Leader, who: &Operator, branch: &str) -> (u16, serde_json::Value) {
    leader.post_as(
        who,
        &format!("/api/branches/{branch}/reviews"),
        serde_json::json!({ "verdict": "approve", "body": "" }),
    )
}

/// Approving takes deployer: a viewer approves nobody's change.
#[test]
fn a_viewer_approves_no_change() {
    let (leader, op, provider) = with_west_roles("review-viewer");
    open_a_change(&leader, &op, "theirs");
    let viewer = provider_account(&leader, &provider, &["smeltr-west-view"]);
    let (status, body) = approve(&leader, &viewer, "theirs");
    assert_eq!(status, 403, "a viewer approved: {body}");
}

/// An editor opens a change but approves none, their own or anyone else's.
#[test]
fn an_editor_approves_no_change_not_even_their_own() {
    let (leader, op, provider) = with_west_roles("review-editor");
    open_a_change(&leader, &op, "theirs");
    let editor = provider_account(&leader, &provider, &["smeltr-west-edit"]);
    open_a_change(&leader, &editor, "dana");
    let (status, body) = approve(&leader, &editor, "dana");
    assert_eq!(status, 403, "an editor approved their own change: {body}");
    let (status, body) = approve(&leader, &editor, "theirs");
    assert_eq!(status, 403, "an editor approved somebody else's change: {body}");
}

/// A deployer approves any change in their group, their own among them: one person may work alone.
#[test]
fn a_deployer_approves_any_change_their_own_too() {
    let (leader, op, provider) = with_west_roles("review-deployer");
    open_a_change(&leader, &op, "theirs");
    let deployer = provider_account(&leader, &provider, &["smeltr-west-deploy"]);
    open_a_change(&leader, &deployer, "dana");
    for branch in ["dana", "theirs"] {
        let (status, body) = approve(&leader, &deployer, branch);
        assert_eq!(status, 200, "{branch}: {body}");
        assert_eq!(body["ok"], true, "{branch}: {body}");
        let (_, timeline) = leader.get_as(&deployer.session, &format!("/api/branches/{branch}/timeline"));
        let approved = timeline["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "approved");
        assert!(approved, "{branch}: {timeline}");
    }
}

/// Refreshes each OIDC session at the provider this often, so the tests below wait seconds rather than minutes.
const QUICK_REFRESH: (&str, &str) = ("SMELTR_OIDC_REFRESH_INTERVAL_MS", "200");

/// Long enough for a leader to have refreshed a session several times at [`QUICK_REFRESH`].
const SEVERAL_REFRESHES: std::time::Duration = std::time::Duration::from_secs(2);

/// Waits for `holds` to come true, a refresh or two at [`QUICK_REFRESH`].
fn eventually(what: &str, holds: impl FnMut() -> bool) {
    crate::harness::wait_until(what, std::time::Duration::from_secs(15), holds);
}

/// Whether `session` still stands for somebody.
fn signed_in(leader: &Leader, session: &Session) -> bool {
    leader.get_as(session, "/api/auth/session").1["authenticated"] == true
}

/// A group given or taken away at the provider reaches a person already signed in, without their signing in again.
#[test]
fn a_group_change_at_the_provider_reaches_a_signed_in_person() {
    let (leader, _op, provider) = with_west_roles_and("oidc-refresh-groups", &[QUICK_REFRESH]);
    let dana_now = provider_account(&leader, &provider, &["smeltr-west-view"]);
    assert_eq!(leader.get_as(&dana_now.session, "/api/areas/west").0, 200);

    provider.becomes(dana(&[]));
    eventually("the viewer role going", || {
        leader.get_as(&dana_now.session, "/api/areas/west").0 == 403
    });
    provider.becomes(dana(&["smeltr-west-edit"]));
    eventually("the editor role arriving", || {
        leader
            .put_as(&dana_now, "/api/areas/west/sources-and-routes?branch=dana", a_source())
            .0
            == 200
    });
    assert!(signed_in(&leader, &dana_now.session), "the session itself lives on");
}

/// A provider that refuses the refresh, because the person's session there ended or they were disabled, ends their
/// session here.
#[test]
fn a_refused_refresh_ends_the_session() {
    let (leader, _op, provider) = with_west_roles_and("oidc-refresh-refused", &[QUICK_REFRESH]);
    let dana_now = provider_account(&leader, &provider, &["smeltr-west-view"]);
    // Refreshed at least once first, so the token spent is one the leader was handed on a refresh.
    std::thread::sleep(SEVERAL_REFRESHES);
    assert!(signed_in(&leader, &dana_now.session));

    provider.withdraws_grants();
    eventually("the session ending", || !signed_in(&leader, &dana_now.session));
}

/// Signs a person in at a leader that refreshes quickly, then saves `settings` as the OIDC settings. Returns the
/// leader, the person's session and the provider they signed in through.
fn signed_in_then_saved(
    label: &str,
    settings: impl FnOnce(&Provider) -> serde_json::Value,
) -> (Leader, Session, Provider) {
    let (leader, op, provider) = with_west_roles_and(label, &[QUICK_REFRESH]);
    let dana_now = provider_account(&leader, &provider, &["smeltr-west-view"]);
    let (_, body) = leader.put_as(&op, "/api/settings/oidc", settings(&provider));
    assert_eq!(body["ok"], true, "{body}");
    (leader, dana_now.session, provider)
}

/// Saving the same provider and client a session was signed in through leaves it signed in.
#[test]
fn saving_the_same_provider_and_client_keeps_the_session() {
    let (leader, session, _provider) = signed_in_then_saved(
        "oidc-resaved",
        |p| serde_json::json!({ "enabled": true, "issuer": p.base, "clientId": CLIENT_ID }),
    );
    std::thread::sleep(SEVERAL_REFRESHES);
    assert!(signed_in(&leader, &session));
}

/// A grant that can never be spent again ends its session: OIDC turned off, or another provider or client
/// configured. The provider the person signed in through is gone, so the session must end without contacting it.
#[test]
fn a_session_ends_when_its_provider_or_client_is_no_longer_configured() {
    fn ends_after(label: &str, settings: impl FnOnce(&Provider) -> serde_json::Value) {
        let (leader, session, provider) = signed_in_then_saved(label, settings);
        drop(provider);
        eventually(&format!("{label}: the session ending"), || {
            !signed_in(&leader, &session)
        });
    }
    ends_after(
        "oidc-off",
        |p| serde_json::json!({ "enabled": false, "issuer": p.base, "clientId": CLIENT_ID }),
    );
    ends_after(
        "oidc-other-client",
        |p| serde_json::json!({ "enabled": true, "issuer": p.base, "clientId": "smeltr-2", "clientSecret": CLIENT_SECRET }),
    );
    let other = Provider::start(ada());
    ends_after(
        "oidc-other-issuer",
        |_| serde_json::json!({ "enabled": true, "issuer": other.base, "clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET }),
    );
}

/// Leaving every group a role names ends a session as surely as never holding one, and leaving only some does not.
#[test]
fn losing_every_group_a_role_names_ends_the_session() {
    let (leader, _op, provider) = with_west_roles_and("oidc-refresh-roles", &[QUICK_REFRESH]);
    let dana_now = provider_account(&leader, &provider, &["smeltr-west-view"]);

    let mut fewer = dana(&["smeltr-west-view"]);
    fewer.groups.retain(|g| g != SIGN_IN_GROUP);
    provider.becomes(fewer);
    std::thread::sleep(SEVERAL_REFRESHES);
    assert!(
        signed_in(&leader, &dana_now.session),
        "a role's group was still held and the session ended"
    );

    let mut outside = dana(&[]);
    outside.groups = vec!["everyone".to_string()];
    provider.becomes(outside);
    eventually("the session ending", || !signed_in(&leader, &dana_now.session));
}

/// A person whose groups give only a role with no areas would hold nothing, so they are not let in.
#[test]
fn a_role_that_gives_no_area_lets_nobody_in_from_the_provider() {
    let (leader, op, provider) = with_west_roles("oidc-no-area");
    let role = serde_json::json!({ "groups": ["everyone"] });
    assert_eq!(leader.put_as(&op, "/api/roles/everyone", role).0, 200);
    let mut outside = dana(&[]);
    outside.groups = vec!["everyone".to_string()];
    provider.becomes(outside);
    assert_eq!(oidc_sign_in(&leader), ("/?oidc=refused".to_string(), None));
}

/// A key account may hold no role, and is then refused every operator route.
#[test]
fn a_key_account_holding_no_role_reaches_no_operator_route() {
    let leader = start("key-no-role");
    let op = operator(&leader);
    let id = key_account(&leader, &op, serde_json::json!({ "displayName": "exporter" }));
    let (key, _) = key_for(&leader, &op, &id);
    for route in OPERATOR_ROUTES {
        let (status, body) = with_key(&leader, &key, "GET", route, None);
        assert_eq!(status, 403, "{route} answered an account holding nothing: {body}");
    }
}

// -- OIDC sign-in against a real Keycloak --------------------------------------

/// The `smeltr` realm's client, as `tests/live/keycloak/smeltr-realm.json` sets it.
const KEYCLOAK_SECRET: &str = "smeltr-live-1";

/// The `Set-Cookie` values `response` carries, as one `Cookie` header adds them.
fn cookies_of(response: &ureq::http::Response<ureq::Body>) -> Vec<String> {
    response
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|v| v.split(';').next().unwrap_or("").to_string())
        .filter(|c| !c.ends_with('='))
        .collect()
}

/// The login form's `action`, unescaped, from the page Keycloak answers its authorize endpoint with.
fn login_action(page: &str) -> String {
    let form = &page[page.find("id=\"kc-form-login\"").expect("Keycloak's login form")..];
    let action = &form[form.find("action=\"").expect("the form's action") + 8..];
    action[..action.find('"').unwrap()].replace("&amp;", "&")
}

/// One sign-in through Keycloak as `username`, typing the password into its own login page. Where it ended, and the
/// session cookie if it set one.
fn keycloak_sign_in(leader: &Leader, username: &str) -> (String, Option<String>) {
    let browser = browser();
    let started = browser
        .get(format!("{}/api/auth/oidc/start", leader.base))
        .call()
        .unwrap();
    assert_eq!(started.status(), 303);
    let binding = binding_cookie(&started).unwrap();
    let mut page = browser.get(location(&started)).call().unwrap();
    assert_eq!(page.status(), 200, "Keycloak's login page");
    let held = cookies_of(&page).join("; ");
    let action = login_action(&page.body_mut().read_to_string().unwrap());
    let posted = browser
        .post(&action)
        .header("cookie", &held)
        .send_form([("username", username), ("password", KEYCLOAK_SECRET)])
        .unwrap();
    assert_eq!(posted.status(), 302, "Keycloak took the password");
    let returned = browser
        .get(location(&posted))
        .header("cookie", &binding)
        .call()
        .unwrap();
    assert_eq!(returned.status(), 303);
    (location(&returned), set_cookie(&returned, "smeltr_session"))
}

/// The contract with a real provider: Keycloak's discovery, keys, login and token endpoint, and the groups claim its
/// group membership mapper writes. A member of a role's group signs in; somebody outside it does not.
#[test]
fn live_keycloak_signs_in_only_a_role_s_group() {
    let Some(issuer) = crate::live::keycloak("live_keycloak_signs_in_only_a_role_s_group") else {
        return;
    };
    let leader = start("oidc-keycloak");
    let op = operator(&leader);
    let (status, body) = leader.put_as(
        &op,
        "/api/settings/oidc",
        serde_json::json!({
            "enabled": true, "issuer": issuer, "clientId": "smeltr", "clientSecret": KEYCLOAK_SECRET,
        }),
    );
    assert_eq!((status, body["ok"].clone()), (200, serde_json::json!(true)), "{body}");
    let (status, role) = leader.put_as(
        &op,
        "/api/roles/administrator",
        serde_json::json!({ "groups": ["smeltr-admins"] }),
    );
    assert_eq!(status, 200, "{role}");

    let (ended, cookie) = keycloak_sign_in(&leader, "ada");
    assert_eq!(ended, "/");
    let session = Session {
        cookie: cookie.expect("a session cookie"),
        csrf: String::new(),
    };
    assert!(signed_in(&leader, &session));
    let (_, me) = leader.get_as(&session, "/api/auth/session");
    assert_eq!(me["authSource"], "oidc", "{me}");
    assert_eq!(me["displayName"], "Ada Lovelace", "{me}");
    assert_eq!(me["providerLogin"], "ada@example.com", "{me}");

    assert_eq!(keycloak_sign_in(&leader, "bob"), ("/?oidc=refused".to_string(), None));
}

/// Keycloak's admin API, as its bootstrap administrator: a bearer token, and the realm's admin base.
fn keycloak_admin(issuer: &str) -> (String, String) {
    let base = &issuer[..issuer.find("/realms/").expect("a realm issuer")];
    let mut answer = ureq::post(format!("{base}/realms/master/protocol/openid-connect/token"))
        .send_form([
            ("grant_type", "password"),
            ("client_id", "admin-cli"),
            ("username", "admin"),
            ("password", KEYCLOAK_SECRET),
        ])
        .expect("Keycloak's admin token");
    let token: serde_json::Value = answer.body_mut().read_json().unwrap();
    (
        format!("Bearer {}", token["access_token"].as_str().unwrap()),
        format!("{base}/admin/realms/smeltr"),
    )
}

/// The id of the first thing Keycloak's admin API lists at `path`.
fn keycloak_id(bearer: &str, path: &str) -> String {
    let mut answer = ureq::get(path).header("authorization", bearer).call().unwrap();
    let found: serde_json::Value = answer.body_mut().read_json().unwrap();
    found[0]["id"].as_str().expect("found").to_string()
}

/// A Keycloak user made for one test, in `smeltr-admins`, deleted however the test ends: its admin URL and the
/// bearer to delete it with. Its own, so taking it out of a group or ending its sessions disturbs no other test.
struct KeycloakUser(String, String);

impl KeycloakUser {
    fn make(bearer: &str, admin: &str, username: &str) -> KeycloakUser {
        let path = format!("{admin}/users?username={username}&exact=true");
        let mut listed = ureq::get(&path).header("authorization", bearer).call().unwrap();
        let listed: serde_json::Value = listed.body_mut().read_json().unwrap();
        if let Some(id) = listed[0]["id"].as_str() {
            let _ = ureq::delete(format!("{admin}/users/{id}"))
                .header("authorization", bearer)
                .call();
        }
        let made = ureq::post(format!("{admin}/users"))
            .header("authorization", bearer)
            .send_json(serde_json::json!({
                "username": username, "enabled": true, "email": format!("{username}@example.com"),
                "emailVerified": true, "firstName": "Cleo", "lastName": "Refresh", "groups": ["/smeltr-admins"],
                "credentials": [{ "type": "password", "value": KEYCLOAK_SECRET, "temporary": false }],
            }))
            .unwrap();
        assert_eq!(made.status(), 201, "Keycloak made {username}");
        KeycloakUser(
            format!("{admin}/users/{}", keycloak_id(bearer, &path)),
            bearer.to_string(),
        )
    }
}

impl Drop for KeycloakUser {
    fn drop(&mut self) {
        let _ = ureq::delete(&self.0).header("authorization", &self.1).call();
    }
}

/// The contract for refreshing: Keycloak refreshes a session with the grant it handed out, its refreshed ID token is
/// believed, a group taken away there ends the session here, and so does ending the person's sessions there.
#[test]
fn live_keycloak_refreshes_and_ends_sessions() {
    let Some(issuer) = crate::live::keycloak("live_keycloak_refreshes_and_ends_sessions") else {
        return;
    };
    let leader = start_with("oidc-keycloak-refresh", &[QUICK_REFRESH]);
    let op = operator(&leader);
    let (status, body) = leader.put_as(
        &op,
        "/api/settings/oidc",
        serde_json::json!({
            "enabled": true, "issuer": issuer, "clientId": "smeltr", "clientSecret": KEYCLOAK_SECRET,
        }),
    );
    assert_eq!((status, body["ok"].clone()), (200, serde_json::json!(true)), "{body}");
    let (status, role) = leader.put_as(
        &op,
        "/api/roles/administrator",
        serde_json::json!({ "groups": ["smeltr-admins"] }),
    );
    assert_eq!(status, 200, "{role}");
    let (bearer, admin) = keycloak_admin(&issuer);
    let cleo = KeycloakUser::make(&bearer, &admin, "cleo");
    let group = keycloak_id(&bearer, &format!("{admin}/groups?search=smeltr-admins&exact=true"));
    let membership = format!("{}/groups/{group}", cleo.0);

    let session = |ended: (String, Option<String>)| {
        assert_eq!(ended.0, "/");
        Session {
            cookie: ended.1.expect("a session cookie"),
            csrf: String::new(),
        }
    };
    let first = session(keycloak_sign_in(&leader, "cleo"));
    std::thread::sleep(SEVERAL_REFRESHES);
    assert!(
        signed_in(&leader, &first),
        "a refresh through Keycloak ended the session"
    );

    let removed = ureq::delete(&membership)
        .header("authorization", &bearer)
        .call()
        .unwrap();
    assert_eq!(removed.status(), 204);
    eventually("leaving the role's group ending the session", || {
        !signed_in(&leader, &first)
    });
    let added = ureq::put(&membership)
        .header("authorization", &bearer)
        .send_empty()
        .unwrap();
    assert_eq!(added.status(), 204);

    let second = session(keycloak_sign_in(&leader, "cleo"));
    let logged_out = ureq::post(format!("{}/logout", cleo.0))
        .header("authorization", &bearer)
        .send_empty()
        .unwrap();
    assert_eq!(logged_out.status(), 204);
    eventually("ending the session at Keycloak ending it here", || {
        !signed_in(&leader, &second)
    });
}

/// One request a local webhook took: its head and its body, as text.
fn webhook_once() -> (String, std::sync::mpsc::Receiver<String>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let url = format!(
        "http://127.0.0.1:{}/hook?sig=abc",
        listener.local_addr().unwrap().port()
    );
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("the leader called");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut head = String::new();
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = n.trim().parse().unwrap();
            }
            if line == "\r\n" {
                break;
            }
            head.push_str(&line);
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        (&stream)
            .write_all(b"HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\n\r\n")
            .unwrap();
        tx.send(format!("{head}\r\n{}", String::from_utf8_lossy(&body)))
            .unwrap();
    });
    (url, rx)
}

/// An administrator saves a webhook with its secret, reads it back without the secret, and sends it a test that
/// carries the secret header to the URL as given, query and all.
#[test]
fn an_alert_channel_keeps_its_secret_and_takes_a_test() {
    let leader = start("alerts");
    let op = operator(&leader);
    let (url, took) = webhook_once();
    let channel = serde_json::json!({
        "id": "",
        "name": "Tines paging",
        "kind": { "type": "webhook", "url": url, "format": "genericJson", "secretHeader": "X-Tines-Secret" },
        "includeMessage": false,
        "conditions": ["sourceUnreachable"],
    });
    let mut with_secret = channel.clone();
    with_secret["secret"] = "s3cr3t-value".into();
    let (status, body) = leader.put_as(
        &op,
        "/api/settings/alerts/channels",
        serde_json::json!({ "channels": [with_secret] }),
    );
    assert_eq!(status, 200, "{body}");
    let (_, read) = leader.get_as(&op.session, "/api/settings/alerts");
    let saved = &read["settings"]["channels"][0];
    assert_eq!(saved["secretSet"], true, "{read}");
    assert_ne!(saved["id"], "", "a new channel is given its id");
    assert!(!read.to_string().contains("s3cr3t-value"), "{read}");

    let mut saved_channel = channel.clone();
    saved_channel["id"] = saved["id"].clone();
    let (status, body) = leader.post_as(&op, "/api/settings/alerts/test", saved_channel);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], 202, "{body}");
    let request = took
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the webhook was called");
    assert!(request.starts_with("POST /hook?sig=abc "), "{request}");
    assert!(
        request.to_ascii_lowercase().contains("x-tines-secret: s3cr3t-value"),
        "{request}"
    );
    assert!(request.contains(r#""status":"test""#), "{request}");

    let mut elsewhere = channel.clone();
    elsewhere["id"] = saved["id"].clone();
    elsewhere["kind"]["url"] = "https://elsewhere.example.com/hook".into();
    let (status, body) = leader.post_as(&op, "/api/settings/alerts/test", elsewhere);
    assert_eq!(status, 422, "the stored secret is sent only to its own URL: {body}");
    assert!(
        body.to_string().contains("enter the secret header value again"),
        "{body}"
    );
}

/// PagerDuty takes nothing without its routing key, so a PagerDuty channel is not saved without one. Saved, it
/// keeps it while its URL stays the same, and goes back to wanting one when the URL changes.
#[test]
fn a_pagerduty_channel_is_saved_only_with_its_routing_key() {
    let leader = start("alerts-pagerduty");
    let op = operator(&leader);
    let channel = serde_json::json!({
        "id": "",
        "name": "On call",
        "kind": { "type": "webhook", "url": "https://events.pagerduty.com/v2/enqueue", "format": "pagerDuty" },
        "conditions": ["sourceUnreachable"],
    });
    let put = |channel: serde_json::Value| {
        leader.put_as(
            &op,
            "/api/settings/alerts/channels",
            serde_json::json!({ "channels": [channel] }),
        )
    };
    for secret in [None, Some("")] {
        let mut without = channel.clone();
        if let Some(secret) = secret {
            without["secret"] = secret.into();
        }
        let (status, body) = put(without);
        assert_eq!(status, 422, "{body}");
        assert!(body.to_string().contains("On call: give the routing key"), "{body}");
    }
    let mut with_key = channel.clone();
    with_key["secret"] = "routing-key".into();
    let (status, body) = put(with_key);
    assert_eq!(status, 200, "{body}");

    let mut kept = channel.clone();
    kept["id"] = body["settings"]["channels"][0]["id"].clone();
    let (status, body) = put(kept.clone());
    assert_eq!(status, 200, "the stored routing key is kept: {body}");
    kept["kind"]["url"] = "https://events.eu.pagerduty.com/v2/enqueue".into();
    let (status, body) = put(kept);
    assert_eq!(status, 422, "a new URL forgets the stored key: {body}");
}

/// Two channels sent with one id would share one secret, so one channel's secret would go to the other's URL. Neither
/// is saved.
#[test]
fn two_alert_channels_with_one_id_are_not_saved() {
    let leader = start("alerts-one-id");
    let op = operator(&leader);
    let channel = |id: &str, name: &str| {
        serde_json::json!({
            "id": id,
            "name": name,
            "kind": { "type": "webhook", "url": format!("https://{name}.example.com/hook"), "format": "genericJson" },
            "conditions": ["sourceUnreachable"],
        })
    };
    let put = |channels: [serde_json::Value; 2]| {
        leader.put_as(
            &op,
            "/api/settings/alerts/channels",
            serde_json::json!({ "channels": channels }),
        )
    };
    let (status, body) = put([channel("c1", "first"), channel("c1", "second")]);
    assert_eq!(status, 422, "{body}");
    assert!(
        body.to_string()
            .contains("second: another channel already uses this ID"),
        "{body}"
    );
    let (_, read) = leader.get_as(&op.session, "/api/settings/alerts");
    assert_eq!(read["settings"]["channels"], serde_json::json!([]), "{read}");

    // Two new channels are each sent with an empty id, and each is given its own.
    let (status, body) = put([channel("", "first"), channel("", "second")]);
    assert_eq!(status, 200, "{body}");
}

/// What a channel is, and the mail server's, is the administrator's: a viewer reads none of it.
#[test]
fn only_an_administrator_reads_the_alert_settings() {
    let leader = start("alerts-viewer");
    let op = operator(&leader);
    let (status, body) = leader.put_as(
        &op,
        "/api/roles/smeltr-readers",
        serde_json::json!({ "areas": { "shared": "viewer" } }),
    );
    assert_eq!(status, 200, "{body}");
    let id = key_account(
        &leader,
        &op,
        serde_json::json!({ "displayName": "reader", "roles": ["smeltr-readers"] }),
    );
    let (key, _) = key_for(&leader, &op, &id);
    let (status, body) = with_key(&leader, &key, "GET", "/api/settings/alerts", None);
    assert_eq!(status, 403, "{body}");
}

/// The API reference's entry for `method` on `path`.
fn reference_operation(method: &str, path: &str) -> serde_json::Value {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/operator-api.json");
    let operations: Vec<serde_json::Value> = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let named = |op: &&serde_json::Value| op["method"] == method && op["path"] == path;
    operations.iter().find(named).expect("the reference has it").clone()
}

/// The API reference's example body for `method` on `path`.
fn reference_example(method: &str, path: &str) -> serde_json::Value {
    reference_operation(method, path)["body"].clone()
}

/// The API reference's example of a saved sample is one the leader saves. A column with its own `value` has it in
/// every row, and the rows skip it.
#[test]
fn the_references_sample_is_one_a_leader_saves() {
    let leader = start("reference-sample");
    let op = operator(&leader);
    assert_eq!(
        leader
            .post_as(&op, "/api/branches", serde_json::json!({ "name": "rename-logs" }))
            .0,
        200
    );
    let path = "/api/areas/shared/samples/example?branch=rename-logs";
    // Its first column and that column's values. The leader adds the time of capture after them.
    let kept = |sample: serde_json::Value| {
        let (status, saved) = leader.put_as(&op, path, sample);
        assert_eq!(status, 200, "{saved}");
        let sample = leader.get_as(&op.session, path).1["sample"].take();
        let values: Vec<_> = (sample["rows"].as_array().unwrap().iter())
            .map(|row| row["values"][0].clone())
            .collect();
        (sample["columns"][0].clone(), values)
    };
    let mut sample = reference_example("PUT", "/api/areas/{area}/samples/{id}");
    let first = (
        sample["columns"][0].clone(),
        vec![sample["rows"][0]["values"][0].clone()],
    );
    assert_eq!(kept(sample.clone()), first);

    let host = serde_json::json!({ "name": "host", "type": "string", "value": "web1" });
    sample["columns"].as_array_mut().unwrap().insert(0, host.clone());
    sample["rows"] = serde_json::json!([{ "values": ["one"] }, { "values": ["two"] }]);
    assert_eq!(kept(sample), (host, vec!["one".into(), "two".into()]));
}

/// The API reference's operations that a leader built for the tests cannot answer as a reader's leader would, and why.
/// Their examples in the reference are written by hand.
const BY_HAND: &[(&str, &str)] = &[
    ("GET /api/docs", "a build for the tests holds no docs"),
    ("GET /api/docs/page", "a build for the tests holds no docs"),
    ("GET /api/system", "only a release build has a release"),
    ("POST /api/settings/updates/check", "only a release build checks"),
];

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
/// How wide a bucket of a source's rows is.
const BUCKET: i64 = 300_000;

/// The start of 2026, which is when a leader answers in the API reference.
const START: i64 = 1_767_225_600_000;

/// When a leader answered, and the step its times are rounded to.
#[derive(Clone, Copy)]
struct Clock {
    now: i64,
    step: i64,
}

impl Clock {
    /// To the hour, so what expires in a day shows as a day later, however long the run took.
    fn now() -> Clock {
        Clock {
            now: now_millis(),
            step: HOUR,
        }
    }

    /// The start of the current `step`. A time that a leader takes from its buckets keeps its distance from it.
    fn begun(step: i64) -> Clock {
        Clock {
            now: now_millis().div_euclid(step) * step,
            step,
        }
    }

    /// `millis` as the reference shows it, or `None` if it is not a time near `now`.
    fn shown(self, millis: i64) -> Option<i64> {
        // A leader's own authority lasts ten years.
        let near = -366 * DAY..11 * 366 * DAY;
        let steps = (millis - self.now + self.step / 2).div_euclid(self.step);
        near.contains(&(millis - self.now)).then_some(START + steps * self.step)
    }
}

/// A leader's `answer` as the API reference shows it: a list keeps its first entry, and what changes from run to run
/// has a fixed value. Each of `stand_ins` is an address or a time the reference names, and what stood in for it.
fn as_an_example(
    leader: &Leader,
    stand_ins: &[(&str, String)],
    clock: Clock,
    answer: &serde_json::Value,
) -> serde_json::Value {
    use serde_json::Value;
    const HEX: &str = "3b47dd3c7c5252e5e30cb53a9706c60b3c4ab8569f3c1a7be204d86551c0e7a2";
    match answer {
        // A log's field is its name and its value.
        Value::Array(pair) if matches!(&pair[..], [Value::String(_), Value::Object(_)]) => answer.clone(),
        // A chart's point is its time and its rate.
        Value::Array(pair) if matches!(&pair[..], [Value::Number(_), Value::Number(_)]) => (pair.iter())
            .map(|one| as_an_example(leader, stand_ins, clock, one))
            .collect(),
        Value::Array(list) => (list.iter().take(1))
            .map(|one| as_an_example(leader, stand_ins, clock, one))
            .collect(),
        Value::Object(fields) => {
            let shown = |(name, value): (&String, &Value)| {
                let shown = match name.as_str() {
                    // A stream's key and a sender's value are names.
                    "key" if fields.contains_key("rows") => value.clone(),
                    "value" if fields.contains_key("saidNormal") => value.clone(),
                    "csrf" | "key" | "temporaryPassword" | "value" if value.is_string() => "REDACTED".into(),
                    "lastSeenMillisAgo" => 1000.into(),
                    "secondsLeft" if *value != 0 => 29.into(),
                    // The lookup file's own date, the same on every run.
                    "buildEpoch" => value.clone(),
                    "id" if value.is_number() => 1.into(),
                    // The example shows only the first comment of a change's timeline, because a script reads the timeline
                    // to get a comment's ID.
                    "events" => {
                        let events = value.as_array().unwrap();
                        let comment = events.iter().find(|event| event["kind"] == "comment");
                        let shown: Value = comment.or(events.first()).cloned().into_iter().collect();
                        as_an_example(leader, stand_ins, clock, &shown)
                    }
                    _ => as_an_example(leader, stand_ins, clock, value),
                };
                (name.clone(), shown)
            };
            fields.iter().map(shown).collect()
        }
        Value::Number(number) => {
            let seconds = |n: i64| Some(clock.shown(n.checked_mul(1000)?)? / 1000);
            let time = number.as_i64().and_then(|n| clock.shown(n).or_else(|| seconds(n)));
            time.map_or(answer.clone(), Value::from)
        }
        Value::String(text) => {
            let home = format!(
                "{}{}",
                leader.data_dir.parent().unwrap().display(),
                std::path::MAIN_SEPARATOR
            );
            let text = (text.replace(&leader.base, "https://leader.example.com"))
                .replace(&home, "/var/lib/smeltr/")
                .replace(smeltr::version::VERSION, "1.5.1");
            let text = (stand_ins.iter()).fold(text, |text, (shown, real)| text.replace(real, shown));
            // A page an agent reads is long, so its first line stands for it.
            let text = match text.split_once('\n') {
                Some((first, rest)) if rest.starts_with("<p>") => format!("{first}…"),
                _ => text,
            };
            let fixed = |text: &str, pattern: &str, value: &str| {
                let pattern = regex::Regex::new(pattern).unwrap();
                pattern.replace_all(text, value).into_owned()
            };
            let text = fixed(&text, r"\d{4}-\d\d-\d\dT[\d:.]+Z", "2026-01-01T00:00:00Z");
            let random = regex::Regex::new(r"[0-9a-f]{12,}").unwrap();
            let text = random.replace_all(&text, |hex: &regex::Captures| HEX.repeat(2)[..hex[0].len()].to_string());
            text.into()
        }
        _ => answer.clone(),
    }
}

fn now_millis() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    i64::try_from(now.unwrap().as_millis()).unwrap()
}

/// The answer to `op`'s request, which the leader must take.
fn taken(
    leader: &Leader,
    op: &Operator,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> serde_json::Value {
    let headers = [
        ("origin", leader.origin.as_str()),
        ("cookie", &op.session.cookie),
        ("x-smeltr-csrf", &op.session.csrf),
    ];
    let (status, answer) = with_headers(leader, &headers, method, path, body);
    assert!(
        (200..300).contains(&status) && answer["ok"] != false,
        "{method} {path}: {status} {answer}"
    );
    answer
}

/// Enrolls `worker-1`, whose heartbeat reports one warning and `streams`.
fn reporting_worker(leader: &Leader, op: &Operator, streams: serde_json::Value) -> ReportingWorker {
    use serde_json::json;
    let made = |path: &str, body| taken(leader, op, "POST", path, Some(body));
    let code = made(
        "/api/enrollment-codes",
        json!({ "kind": "permanent", "maxUses": 1, "lifetimeHours": 1 }),
    );
    let enrolled = made(
        "/api/worker/enroll",
        json!({ "code": code["code"]["value"], "workerId": "worker-1" }),
    );
    let bearer = format!("Bearer {}", enrolled["token"].as_str().unwrap());
    let beat = json!({ "workerId": "worker-1", "smeltrVersion": smeltr::version::VERSION, "accepts": ["restart", "shutdown"], "threads": [
        { "threadId": "t0", "groupId": "east", "partitionsOwned": [], "metrics": [] },
    ], "groupId": "east", "bootId": 1, "streams": streams, "logs": [
        { "seq": 1, "timestampMs": now_millis(), "level": "warn", "class": "pipelines", "type": "source_error",
          "thread": "t0", "message": "source error",
          "fields": [["error", { "kind": "str", "value": "Connection refused" }]] },
    ] });
    ReportingWorker { bearer, beat }
}

/// A worker of the group `east`, enrolled as `worker-1`.
struct ReportingWorker {
    bearer: String,
    beat: serde_json::Value,
}

impl ReportingWorker {
    /// Sends its heartbeat, and returns the status the leader answered.
    fn heartbeat(&self, leader: &Leader) -> u16 {
        self.sends(leader, "/api/worker/heartbeat", self.beat.clone())
    }

    fn sends(&self, leader: &Leader, to: &str, body: serde_json::Value) -> u16 {
        let bearer = [("authorization", self.bearer.as_str())];
        with_headers(leader, &bearer, "POST", to, Some(body)).0
    }
}

/// A leader the reference's examples are sent to, as its administrator.
struct Exemplar {
    leader: Leader,
    op: Operator,
    stand_ins: Vec<(&'static str, String)>,
    /// What it answered, as the reference shows it.
    answers: Vec<(String, serde_json::Value)>,
}

impl Exemplar {
    fn new(leader: Leader, stand_ins: Vec<(&'static str, String)>) -> Exemplar {
        let op = operator(&leader);
        Exemplar {
            leader,
            op,
            stand_ins,
            answers: Vec::new(),
        }
    }

    fn call(&self, method: &str, path: &str, body: Option<serde_json::Value>) -> serde_json::Value {
        taken(&self.leader, &self.op, method, path, body)
    }

    /// Sends the example request of `name` and keeps the answer. `real` gives values for what the example leaves for
    /// the reader to fill in.
    fn example(&mut self, name: &str, real: &[(&str, serde_json::Value)]) {
        self.example_at(Clock::now(), name, real);
    }

    /// [`Exemplar::example`], for an answer that is shown by `clock`.
    fn example_at(&mut self, clock: Clock, name: &str, real: &[(&str, serde_json::Value)]) {
        let (method, path) = name.split_once(' ').unwrap();
        let operation = reference_operation(method, path);
        let filled = |text: String| (self.stand_ins.iter()).fold(text, |text, (shown, real)| text.replace(shown, real));
        let body = (!operation["body"].is_null()).then(|| {
            let mut body: serde_json::Value = serde_json::from_str(&filled(operation["body"].to_string())).unwrap();
            for (field, real) in real {
                body[*field] = real.clone();
            }
            body
        });
        let query = filled(operation["query"].as_str().unwrap_or_default().into());
        let at = path
            .replace("{name}", "rename-logs")
            .replace("{area}", "east")
            .replace("{section}", "pipelines")
            .replace("{id}", if path.contains("/sources/") { "events" } else { "parse" });
        let answer = self.call(method, &format!("{at}?{query}"), body);
        let shown = as_an_example(&self.leader, &self.stand_ins, clock, &answer);
        self.answers.push((name.into(), shown));
    }
}

/// Serves a web page longer than an agent reads at once, whose last line is all of its second part. Returns its
/// address.
fn page_site() -> String {
    const PART: usize = 30 * 1024;
    let first = "<h1>Log fields</h1>\n";
    let line = "<p>Each record has a time, a host and a message.</p>\n";
    let mut page = first.to_string();
    while page.len() + line.len() < PART {
        page.push_str(line);
    }
    page.push_str(&format!(
        "<p>{}</p>\n",
        "-".repeat(PART - page.len() - "<p></p>\n".len())
    ));
    page.push_str("<p>The last field is zone.</p>");
    let listener = std::net::TcpListener::bind((ORIGIN_HOST, 0)).unwrap();
    let address = format!("http://localhost:{}", listener.local_addr().unwrap().port());
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let app = axum::Router::new().route("/logs", axum::routing::get(|| async { axum::response::Html(page) }));
        tokio::runtime::Runtime::new().unwrap().block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, app).await.unwrap();
        });
    });
    address
}

/// The examples only a leader that serves TLS can answer.
fn tls_examples() -> Vec<(String, serde_json::Value)> {
    use serde_json::json;
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // Takes a connection and never answers, so an order is still running when the leader says it began.
    let authority = std::net::TcpListener::bind((ORIGIN_HOST, 0)).unwrap();
    let stand_ins = vec![
        (
            "https://ca.example.org",
            format!("https://{}", authority.local_addr().unwrap()),
        ),
        ("leader.example.com", "localhost".to_string()),
    ];
    let mut on = Exemplar::new(start_with("reference-tls", &[TLS_ON]), stand_ins);
    // A rotation waits for this worker to have the new authority. With no worker it would end at once.
    assert_eq!(
        reporting_worker(&on.leader, &on.op, json!(null)).heartbeat(&on.leader),
        200
    );
    on.example("POST /api/certificates", &[]);
    on.example("PUT /api/settings/tls", &[]);
    on.example("POST /api/settings/tls/rotation", &[]);
    let incoming =
        |on: &Exemplar| on.call("GET", "/api/settings/tls", None)["rotation"]["incoming"]["fingerprint"].clone();
    on.example("GET /api/settings/tls", &[]);
    let begun = incoming(&on);
    let in_two_days = now_millis() + 2 * DAY;
    on.example(
        "PUT /api/settings/tls/rotation/deadline",
        &[("incoming", begun.clone()), ("deadlineMillis", in_two_days.into())],
    );
    on.example("DELETE /api/settings/tls/rotation", &[("incoming", begun)]);
    let again = reference_example("POST", "/api/settings/tls/rotation");
    on.call("POST", "/api/settings/tls/rotation", Some(again));
    let begun = incoming(&on);
    on.example("POST /api/settings/tls/rotation/cutover", &[("incoming", begun)]);
    // A certificate authority signs for a public name, so the order has `leader.example.com`, as the example does. It
    // also has 127.0.0.1, where this test reaches the leader. An order without 127.0.0.1 fails at once.
    let names = json!(["leader.example.com", ORIGIN_HOST]);
    on.example("PUT /api/settings/tls/acme", &[("names", names)]);
    on.example("POST /api/settings/tls/acme/order", &[]);
    on.answers
}

/// Commits `files` of the group `east` to `branch` of `leader`'s repository.
fn commit_to_east(leader: &Leader, branch: &str, files: &[(&str, serde_json::Value)]) {
    use smeltr::leader::git;
    let repo = git::repo_path(&leader.data_dir);
    let tip = git::branch_tip(&repo, branch).unwrap();
    let edits: Vec<_> = (files.iter())
        .map(|(path, content)| git::FileEdit {
            path: format!("groups/east/{path}"),
            content: Some(content.to_string().into_bytes()),
        })
        .collect();
    let author = smeltr::leader::store::Actor::system();
    git::commit_edits(&repo, branch, &tip, Some(&tip), &edits, "east", &author).unwrap();
}

/// A leader asked to stop writes the statistics it has in memory, those of the bucket still open too.
#[cfg(unix)]
#[test]
fn a_leader_that_stops_writes_the_statistics_it_holds() {
    let mut leader = start("stops");
    let op = operator(&leader);
    let mut worker = reporting_worker(&leader, &op, serde_json::json!({}));
    worker.beat["threads"][0]["metrics"] = serde_json::json!([
        { "metric": "smeltr_rows_polled_total", "labels": [["source", "events"]], "value": { "kind": "counter", "value": 5 } },
    ]);
    for _ in 0..3 {
        assert_eq!(worker.heartbeat(&leader), 200);
    }
    let stop = std::process::Command::new("kill")
        .args(["-TERM", &leader.child.id().to_string()])
        .status();
    assert!(stop.unwrap().success());
    assert!(leader.child.wait().unwrap().success());
    let store = rusqlite::Connection::open(leader.data_dir.join("registry.db")).unwrap();
    let rows: f64 = store
        .query_row(
            "SELECT SUM(value) FROM series_points JOIN series ON id = series_id WHERE metric = 'smeltr_rows_polled_total'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 15.0);
}

/// Writes at least 29 days of rows for the source `events`, 600 in each bucket, and for two of its senders, 60 each.
/// The last bucket ends an hour from now, so none is missing while the examples are asked for.
fn weeks_of_rows(data_dir: &std::path::Path) {
    std::fs::create_dir_all(data_dir).unwrap();
    let file = data_dir.join("registry.db");
    drop(smeltr::leader::series::RegistryStore::open(&file).unwrap());
    let mut store = rusqlite::Connection::open(file).unwrap();
    let until = now_millis() + HOUR;
    let since = (until - 29 * DAY).div_euclid(DAY) * DAY;
    let rows = store.transaction().unwrap();
    let labels = serde_json::json!([["group", "east"], ["source", "events"], ["worker", "worker-1"]]).to_string();
    let series = "INSERT INTO series (metric, labels_json, kind) VALUES ('smeltr_rows_polled_total', ?1, 'counter')";
    rows.execute(series, [&labels]).unwrap();
    let id = rows.last_insert_rowid();
    let point = "INSERT INTO series_points (series_id, tier, bucket_ms, value) VALUES (?1, 2, ?2, 600)";
    for bucket in (since..until).step_by(BUCKET as usize) {
        rows.execute(point, [id, bucket]).unwrap();
    }
    for day in (since..until).step_by(DAY as usize) {
        let buckets = usize::try_from((until - day).min(DAY) / BUCKET).unwrap();
        let every: Vec<u8> = (0..36)
            .map(|byte| (0..8).filter(|bit| byte * 8 + bit < buckets).map(|bit| 1 << bit).sum())
            .collect();
        let field = "INSERT INTO sender_fields VALUES ('east', 'events', 'host', ?1, ?2, 0)";
        rows.execute(field, rusqlite::params![day, every]).unwrap();
        // A field with one value names no sender.
        for sender in ["web01", "web02"] {
            let value = "INSERT INTO sender_values VALUES ('east', 'events', 'host', ?1, ?2, ?3, ?4)";
            rows.execute(value, rusqlite::params![sender, day, every, vec![60_u8; buckets]])
                .unwrap();
        }
    }
    rows.commit().unwrap();
}

/// The examples only a leader whose fleet has run for weeks can answer.
fn fleet_examples() -> Vec<(String, serde_json::Value)> {
    use serde_json::json;
    // A chart has a point for each hour, so the charts are shown as of the start of an hour.
    let hour = Clock::begun(HOUR);
    let stand_ins = [("1767052800000", hour.now - 2 * DAY), ("1767225600000", hour.now)]
        .map(|(shown, real)| (shown, real.to_string()))
        .to_vec();
    let leader = start_over("reference-fleet", &[], weeks_of_rows);
    let mut on = Exemplar::new(leader, stand_ins);

    let login = |required: &[&str]| {
        let fields: Vec<_> = (required.iter())
            .map(|field| json!({ "field": field, "type": "str", "requirement": "required" }))
            .collect();
        json!({ "id": "login", "title": "Login", "fields": fields })
    };
    on.call("POST", "/api/branches", Some(json!({ "name": "work" })));
    let files = [
        ("system.json", json!({ "version": 6, "name": "East" })),
        (
            "sources.json",
            json!([{
                "id": "events", "type": "kafka", "brokers": "kafka.example.org:9092", "topics": ["events"],
                "groupId": "smeltr",
            }]),
        ),
        (
            "destinations.json",
            json!([{ "id": "archive", "type": "kafka", "brokers": "kafka.example.org:9092", "defaultTopic": "archive" }]),
        ),
        (
            "routes.json",
            json!([{ "id": "all", "source": "events", "pipeline": "parse", "deliver": [{ "to": ["archive"] }] }]),
        ),
        (
            "pipelines/parse.json",
            json!({ "id": "parse", "name": "Parse", "produces": ["login"], "steps": [
                { "id": "clean", "type": "call", "pipeline": "clean" },
            ] }),
        ),
        (
            "pipelines/clean.json",
            json!({ "id": "clean", "name": "Clean", "steps": [
                { "id": "host", "type": "code", "body": "$.host = \"web01\";" },
            ] }),
        ),
        ("schemas/login.json", login(&["host"])),
        (
            "lookup-tables.json",
            json!([{ "id": "sites", "type": "inline", "headers": ["ip"], "rows": [["192.0.2.1"]] }]),
        ),
        ("grok-patterns.json", json!([{ "id": "STATUS", "pattern": "[0-9]+" }])),
        (
            "samples/example.json",
            reference_example("PUT", "/api/areas/{area}/samples/{id}"),
        ),
        (
            "tests/parse-test.json",
            json!({
                "id": "parse-test", "name": "Parse test", "sample": "example", "pipeline": "parse", "rowsIn": 0,
                "table": { "columns": [], "rows": [] }, "shown": [],
            }),
        ),
    ];
    commit_to_east(&on.leader, "work", &files);
    on.call("POST", "/api/branches/work/open", Some(json!({ "title": "Add East" })));
    on.call("POST", "/api/branches/work/deploy", Some(json!({ "confirm": true })));
    on.call("POST", "/api/branches", Some(json!({ "name": "rename-logs" })));
    commit_to_east(
        &on.leader,
        "rename-logs",
        &[("schemas/login.json", login(&["host", "user"]))],
    );

    let total = json!({
        "name": "order.total", "declared": false, "suggested": "f64", "present": 12, "bools": 0, "ints": 2,
        "floats": 10, "strings": 0, "arrays": 0, "objects": 0, "failed": 0,
    });
    let streams = json!({
        "parsers": [{
            "source": "events", "route": "all", "pipeline": "parse", "step": "json", "rows": 12, "fields": [total],
        }],
        "unmatched": [{ "source": "events", "rows": 7, "keys": [{ "key": "audit", "rows": 7 }] }],
    });
    let worker = reporting_worker(&on.leader, &on.op, streams);
    assert_eq!(worker.heartbeat(&on.leader), 200);
    // The warning is read from what the leader writes once a minute. While the leader reads a new deployment, it answers
    // with the warnings of the one before.
    let warnings = || on.call("GET", "/api/warnings", None).to_string();
    crate::harness::wait_until("the warning", std::time::Duration::from_secs(90), || {
        warnings().contains("streamUnrouted")
    });
    // The leader shows the worker as silent after the wait. Another heartbeat makes the examples show it running.
    assert_eq!(worker.heartbeat(&on.leader), 200);
    for name in [
        "GET /api/areas/{area}/sources/{id}/chart",
        "GET /api/areas/{area}/sources/{id}/senders/chart",
    ] {
        on.example_at(hour, name, &[]);
    }
    on.example_at(Clock::begun(BUCKET), "GET /api/areas/{area}/sources/{id}/senders", &[]);
    for name in [
        "GET /api/areas/{area}/{section}/{id}/connections",
        "GET /api/areas/{area}/pipeline-callers",
        "GET /api/areas/{area}",
        "GET /api/areas/{area}/pipelines",
        "GET /api/areas/{area}/pipelines/{id}",
        "GET /api/areas/{area}/pipelines/{id}/export/contents",
        "GET /api/areas/{area}/stats",
        "GET /api/branches/{name}/schema-findings",
        "GET /api/flow",
        "GET /api/map",
        "GET /api/map/measurements",
        "GET /api/series",
        "GET /api/series/metrics",
        "GET /api/streams",
    ] {
        on.example(name, &[]);
    }
    // A warning the source and one of its senders gave two hours ago, for the examples that mark one.
    let warned = now_millis() - 2 * HOUR;
    let history = rusqlite::Connection::open(on.leader.data_dir.join("registry.db")).unwrap();
    for (fact, object) in [
        ("sourceRowsBelow", "events"),
        ("sender_rows_below", r#"["events","host","web01"]"#),
    ] {
        let subject = json!(["east", object]).to_string();
        let row = rusqlite::params![fact, subject, warned, warned + HOUR];
        let add = "INSERT INTO fact_history (entry, subject, started_ms, ended_ms) VALUES (?1, ?2, ?3, ?4)";
        history.execute(add, row).unwrap();
    }
    let mark = [("sinceMillis", warned.into())];
    on.example("POST /api/areas/{area}/sources/{id}/mark", &mark);
    on.example("POST /api/areas/{area}/sources/{id}/senders/mark", &mark);
    for name in [
        "GET /api/areas/{area}/sources/{id}/past",
        "GET /api/areas/{area}/sources/{id}/senders/past",
        "PUT /api/areas/{area}/sources/{id}/preset",
        "PUT /api/areas/{area}/sources/{id}/senders/fields",
        "POST /api/areas/{area}/sources/{id}/reset-history",
    ] {
        on.example(name, &[]);
    }
    let source = "/api/areas/east/sources/events";
    on.call("PUT", &format!("{source}/preset"), Some(json!({ "rows": "fast" })));
    let (_, past) = on.leader.get_as(&on.op.session, &format!("{source}/past"));
    assert_eq!(past["preset"], "fast", "a preset picked for a deployed source is kept");
    on.answers
}

/// The examples only a leader that follows a git remote can answer.
fn git_examples() -> Vec<(String, serde_json::Value)> {
    use smeltr::leader::git;
    let dir = scratch("reference-git-host");
    let held = git::repo_path(&dir);
    git::init_bare_repo(&held).unwrap();
    git::ensure_main_commit(&held).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind((ORIGIN_HOST, 0)))
        .unwrap();
    let stand_ins = vec![(
        "https://git.example.org",
        format!("http://{}", listener.local_addr().unwrap()),
    )];
    let served = held.clone();
    let answer = move |method: axum::http::Method,
                       axum::extract::Path(path): axum::extract::Path<String>,
                       axum::extract::RawQuery(query): axum::extract::RawQuery,
                       headers: axum::http::HeaderMap,
                       body: axum::body::Bytes| async move {
        let kind = headers.get("content-type").and_then(|kind| kind.to_str().ok());
        let query = query.unwrap_or_default();
        let (status, headers, body) =
            crate::harness::fake::git_http_backend(&served, &path, method.as_str(), &query, kind, &body);
        let mut response = axum::http::Response::builder().status(status);
        for (name, value) in &headers {
            response = response.header(name, value);
        }
        response.body(axum::body::Body::from(body)).unwrap()
    };
    let host = axum::Router::new().route("/config.git/{*path}", axum::routing::any(answer));

    let mut on = Exemplar::new(start("reference-git"), stand_ins);
    // Saved before the host answers, so the first sync has not ended when the settings are shown.
    on.example("PUT /api/settings/git-remote", &[]);
    runtime.spawn(async move { axum::serve(listener, host).await.unwrap() });
    on.example("POST /api/settings/git-remote/sync", &[]);

    git::create_branch(&dir, "rename-logs").unwrap();
    git::create_branch(&on.leader.data_dir, "rename-logs").unwrap();
    let repo = git::repo_path(&on.leader.data_dir);
    let author = smeltr::leader::store::Actor::system();
    let save = |repo: &std::path::Path, text: &str| {
        let parent = git::branch_tip(repo, "rename-logs").unwrap();
        let edits = [git::FileEdit {
            path: "shared/note.txt".into(),
            content: Some(text.into()),
        }];
        match git::commit_edits(repo, "rename-logs", &parent, Some(&parent), &edits, text, &author).unwrap() {
            git::Committed::At(commit) => commit,
            _ => panic!("{text} was not committed"),
        }
    };
    // Someone else's work on the host, beside ours.
    let theirs = save(&held, "theirs");
    let ours = save(&repo, "ours");
    on.example(
        "POST /api/branches/{name}/overwrite",
        &[("tip", ours.into()), ("hostTip", theirs.into())],
    );
    on.answers
}

/// The API reference's example responses are what a leader answers to its example requests, one after another.
/// `just api-examples` writes `website/src/lib/api-examples.json` again.
#[test]
fn the_references_examples_are_what_a_leader_answers() {
    use serde_json::{Value, json};
    let leader = start("reference-examples");
    let op = operator(&leader);
    let headers = [
        ("origin", leader.origin.as_str()),
        ("cookie", &op.session.cookie),
        ("x-smeltr-csrf", &op.session.csrf),
    ];
    let call = |method: &str, path: &str, body: Option<Value>| taken(&leader, &op, method, path, body);
    let made = |path: &str, body: Value| call("POST", path, Some(body));
    let uploaded = |path: &str, answers: &str, file: &str, held: &[u8]| {
        let start =
            format!("{answers}--cut\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{file}\"\r\n\r\n");
        let mut request = ureq::post(format!("{}{path}", leader.base));
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let response = request
            .header("content-type", "multipart/form-data; boundary=cut")
            .config()
            .http_status_as_error(false)
            .build()
            .send([start.as_bytes(), held, b"\r\n--cut--\r\n"].concat())
            .expect("the upload was answered");
        let status = response.status().as_u16();
        (status, response.into_body().read_json::<Value>().unwrap_or_default())
    };
    let text = |answer: &Value, field: &str| match &answer[field] {
        Value::String(text) => text.clone(),
        _ => panic!("no {field} in {answer}"),
    };

    let model = FakeModel::start();
    agents_on(&leader, &op, &model);
    let provider = Provider::start(ada());
    let (hook, _took) = webhook_once();
    let hook = hook.split_once("/hook").unwrap().0.to_string();
    let site = page_site();
    let site_name = "docs.example.com";
    let stand_ins = [
        ("https://model.example.org", model.base.clone()),
        ("https://id.example.org", provider.base.clone()),
        ("https://hooks.example.org", hook),
        ("https://docs.example.com", site.clone()),
        (site_name, "localhost".to_string()),
        ("hooks.example.org", ORIGIN_HOST.to_string()),
        ("broken.json", "broken-get.json".to_string()),
        ("broken.json", "broken-put.json".to_string()),
        ("broken.json", "broken-delete.json".to_string()),
    ];
    let account = key_account(&leader, &op, json!({ "displayName": "exporter" }));
    let alex = made(
        "/api/accounts",
        json!({ "authSource": "local", "displayName": "Alex", "username": "alex", "roles": ["administrator"] }),
    );
    let changing = Operator {
        session: leader.sign_in("alex", &text(&alex, "temporaryPassword")),
    };
    made(
        "/api/secrets",
        json!({ "name": "token", "custody": "leader-stored", "value": "one" }),
    );
    made("/api/secrets/token/versions", json!({ "value": "REDACTED" }));
    // Only a disabled account can be deleted.
    let left = key_account(&leader, &op, json!({ "displayName": "left" }));
    call(
        "PATCH",
        &format!("/api/accounts/{left}"),
        Some(json!({ "enabled": false })),
    );
    // A change of its own to deploy, since the examples close the other one.
    made(
        "/api/worker-groups?branch=work",
        json!({ "id": "east", "name": "East" }),
    );
    let parse = json!({ "id": "parse", "name": "Parse", "steps": [] });
    call("PUT", "/api/areas/east/pipelines/parse?branch=work", Some(parse));
    made("/api/branches/work/open", json!({ "title": "Add East" }));
    made("/api/branches/work/comments", json!({ "body": "Why?" }));
    let timeline = call("GET", "/api/branches/work/timeline", None);
    let comment = (timeline["events"].as_array().unwrap().iter())
        .find(|event| event["kind"] == "comment")
        .unwrap();
    let commit = text(&call("GET", "/api/worker-groups", None), "commit");
    let (_, key) = key_for(&leader, &op, &account);
    let worker = reporting_worker(&leader, &op, json!(null));
    assert_eq!(worker.heartbeat(&leader), 200);
    let code = call("GET", "/api/enrollment-codes", None)["codes"][0].clone();

    // A branch with nothing that main could conflict with, for main to be merged into.
    made("/api/branches", json!({ "name": "behind" }));

    // Files on a branch of their own: some that do not load, and a MaxMind database.
    let broken = "unfinished";
    made("/api/branches", json!({ "name": broken }));
    let repo = smeltr::leader::git::repo_path(&leader.data_dir);
    let tip = smeltr::leader::git::branch_tip(&repo, broken).unwrap();
    let mut mmdb = smeltr::lookup::store::Incoming::new(&repo).unwrap();
    std::io::Write::write_all(&mut mmdb, include_bytes!("../src/lookup/test-data/test-city.mmdb")).unwrap();
    let pointer = mmdb.finish(None).unwrap().text().into_bytes();
    let edits = [
        ("system.json", br#"{"version": 6, "name": "East"}"#.to_vec()),
        ("lookups/geo.mmdb", pointer),
        ("pipelines/broken-get.json", b"{".to_vec()),
        ("pipelines/broken-put.json", b"{".to_vec()),
        ("pipelines/broken-delete.json", b"{".to_vec()),
    ]
    .map(|(path, content)| smeltr::leader::git::FileEdit {
        path: format!("groups/east/{path}"),
        content: Some(content),
    });
    let author = smeltr::leader::store::Actor::system();
    smeltr::leader::git::commit_edits(&repo, broken, &tip, Some(&tip), &edits, "broken", &author).unwrap();
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("website/src/lib/operator-api.json");
    let mut operations: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    // What other examples name is created first, and read once it is all there. The examples that move, undo, deploy or
    // delete it run last.
    let made_first = [
        "/auth/password",
        "/auth/login",
        "/branches",
        "/worker-groups",
        "/pipelines/{id}",
        "/samples",
        "/samples/{id}",
        "/tests/{id}",
        "/open",
    ];
    let ended_last = [
        "/preview/moves",
        "/moves",
        "/undo",
        "/{name}/deploy",
        // Main has moved by here, so there is something to merge.
        "/bring-current",
        "/main/diff",
        "/main/deploy",
        "/close",
        "/shutdown",
        "/revoke",
    ];
    operations.sort_by_key(|operation| {
        let (method, path) = (
            operation["method"].as_str().unwrap(),
            operation["path"].as_str().unwrap(),
        );
        let place = |ends: &[&str]| ends.iter().position(|end| path.ends_with(end));
        let read = method == "GET";
        (
            path == "/api/auth/session" && !read,
            // A new key cannot read what the old one encrypted.
            path.ends_with("/encryption-key/regenerate"),
            // Inner things go before what contains them.
            (method == "DELETE").then_some(std::cmp::Reverse(path.len())),
            place(&ended_last),
            read,
            place(&made_first).filter(|_| !read).unwrap_or(made_first.len()),
        )
    });
    for (by_hand, _) in BY_HAND {
        let (method, path) = by_hand.split_once(' ').unwrap();
        let named = operations
            .iter()
            .any(|one| one["method"] == method && one["path"] == path);
        assert!(named, "the reference has no {by_hand}");
    }
    // What the examples leave for the reader to fill in.
    let issued = crate::certs::Authority::new("Example CA").issue("collector", vec!["collector.example.org".into()]);
    let (certificate, private_key) = (issued.certificate, issued.key);
    made(
        "/api/certificates",
        json!({
            "kind": "supplied", "name": "collector", "certificate": certificate, "privateKey": private_key,
        }),
    );
    let chosen = "a long enough password";
    let filled = |path: &str, body: &Value| -> Value {
        let body = match path {
            "/api/auth/login" => json!({ "username": "alex", "password": chosen }),
            "/api/auth/password" => json!({
                "username": "alex", "currentPassword": alex["temporaryPassword"], "newPassword": chosen,
            }),
            _ => body.clone(),
        };
        let mut body = body.to_string();
        let stands = |text: &str| Value::from(text).to_string();
        for (placeholder, real) in [
            ("CERTIFICATE_PEM", stands(&certificate)),
            ("KEY_PEM", stands(&private_key)),
            ("REV", stands(&commit)),
        ] {
            body = body.replace(&stands(placeholder), &real);
        }
        for (shown, real) in &stand_ins {
            body = body.replace(shown, real);
        }
        let mut body: Value = serde_json::from_str(&body).unwrap();
        match path {
            "/api/settings/agent" => body["apiKey"] = MODEL_KEY.into(),
            _ if path.ends_with("/files/{path}") => {
                body["text"] = r#"{"id": "broken", "name": "Broken", "steps": []}"#.into()
            }
            _ => {}
        }
        body
    };
    // Saving a capture as a sample ends it, and pasting records ends the one before, so each example gets its own.
    let captured = || {
        let records = json!({ "group": "east", "records": [{ "_raw": "test" }] });
        text(&made("/api/captures/paste", records)["capture"], "session")
    };
    // A capture that still runs, with the first records the worker caught.
    let running = || {
        let asked = json!({ "group": "east", "destination": "archive" });
        let session = text(&made("/api/captures", asked), "session");
        worker.heartbeat(&leader);
        let caught = json!({
            "columns": [{ "name": "host", "type": "str" }, { "name": "message", "type": "str" }],
            "rows": [{ "values": ["web01", "Connection refused"] }, { "values": ["web02", "Connection refused"] }],
        });
        let report = json!({ "session": session, "workerId": "worker-1", "seq": 1, "batches": [caught] });
        assert_eq!(worker.sends(&leader, "/api/worker/capture-report", report), 204);
        session
    };
    let export = ureq::get(format!(
        "{}/api/areas/east/pipelines/parse/export?branch=work",
        leader.base
    ))
    .header("cookie", &op.session.cookie)
    .call()
    .unwrap()
    .into_body()
    .read_to_vec()
    .unwrap();
    // A conversation takes nothing more until its turn ends, so each example gets one of its own.
    let conversation = || {
        let id = text(&made("/api/agent/conversations", json!({ "message": "Hello." })), "id");
        turn_ended(&leader, &op, &id);
        id
    };
    let elsewhere = [tls_examples(), git_examples(), fleet_examples()].concat();
    let document = smeltr::leader::api::openapi();
    let mut answers = std::collections::BTreeMap::new();
    let mut refused = Vec::new();
    for operation in operations {
        let (method, path) = (
            operation["method"].as_str().unwrap(),
            operation["path"].as_str().unwrap(),
        );
        let name = format!("{method} {path}");
        if BY_HAND.iter().any(|(by_hand, _)| *by_hand == name)
            || elsewhere.iter().any(|(answered, _)| *answered == name)
            || !operation["format"].is_null()
        {
            continue;
        }
        let id = match path.rsplit('/').nth(1) {
            _ if path.ends_with("/reset-password") => text(&alex, "userId"),
            _ if name == "DELETE /api/accounts/{id}" => left.clone(),
            _ if path.starts_with("/api/accounts/") => account.clone(),
            _ if path.starts_with("/api/agent/conversations/") => conversation(),
            _ if path.starts_with("/api/enrollment-codes/") => text(&code, "id"),
            _ if path.starts_with("/api/worker-groups/") => "east".into(),
            _ if path.contains("/samples/") => "example".into(),
            _ if path.contains("/tests/") => "parse-test".into(),
            _ if path.contains("/sources/") => "events".into(),
            Some("threads") => comment["id"].as_str().unwrap().into(),
            _ => "parse".into(),
        };
        let named = match path {
            "/api/branches/{name}/deploy" | "/api/branches/{name}/threads/{id}" => "work",
            "/api/branches/{name}/bring-current" => "behind",
            _ if path.starts_with("/api/branches/") => "rename-logs",
            _ if path.starts_with("/api/roles/") => "readers",
            "/api/certificates/{name}" => "collector",
            _ => "token",
        };
        // The pipeline is in shared by then.
        let area = if path.ends_with("/undo") { "shared" } else { "east" };
        let mut at = path
            .replace("{area}", area)
            .replace("{id}", &id)
            .replace("{name}", named)
            .replace("{section}", "pipelines")
            .replace("{version}", "1")
            .replace("{worker_id}", "worker-1")
            .replace("{key}", &key)
            .replace("{path}", &format!("pipelines/broken-{}.json", method.to_lowercase()));
        if at.contains("{session}") {
            // The worker is revoked by the time a capture is discarded.
            let session = if method == "DELETE" { captured() } else { running() };
            at = at.replace("{session}", &session);
        }
        let query = operation["query"].as_str().unwrap_or_default();
        let mut body = (!operation["body"].is_null()).then(|| filled(path, &operation["body"]));
        if let Some(capture) = body.as_mut().and_then(|body| body.get_mut("capture")) {
            *capture = captured().into();
        }
        // The reference shows an upload's name with a fixed hash, so swap in the name this leader gave it.
        let query = match answers.get("POST /api/areas/{area}/lookups/upload") {
            Some(upload) => query.replace(
                &text(&as_an_example(&leader, &[], Clock::now(), upload), "path"),
                &text(upload, "path"),
            ),
            None => query.into(),
        };
        let query = query.replace("OLD_REV", &commit).replace("NEW_REV", "main");
        let query = match path {
            "/api/areas/{area}/files/{path}" | "/api/areas/{area}/unreadable" => format!("branch={broken}"),
            "/api/areas/{area}/lookups/mmdb" => format!("{query}&branch={broken}"),
            _ => query.replace("https%3A%2F%2Fdocs.example.com", &site),
        };
        // An example that names no branch reads main, where the others have saved nothing.
        let takes = document["paths"][path][method.to_lowercase()]["parameters"].as_array();
        let takes_branch = takes.is_some_and(|takes| takes.iter().any(|one| one["name"] == "branch"));
        let on = if takes_branch && !query.contains("branch=") {
            "&branch=rename-logs"
        } else {
            ""
        };
        let at = format!("{at}?{query}{on}");
        let answers_part = "--cut\r\nContent-Disposition: form-data; name=\"answers\"\r\n\r\n{}\r\n";
        let decided = if operation["answers"] == true { answers_part } else { "" };
        // However long the run takes, no answer calls the worker silent.
        worker.heartbeat(&leader);
        if path.ends_with("/encryption-key/regenerate") {
            std::fs::remove_file(leader.data_dir.with_file_name("keys").join("sealing.key")).unwrap();
        }
        let (status, answer) = match operation["file"].as_str() {
            Some(file) if file.ends_with(".zip") => uploaded(&at, decided, file, &export),
            Some(file) => uploaded(&at, decided, file, b"ip,site\n192.0.2.1,Lyon\n"),
            None if path == "/api/auth/password" => leader.put_as(&changing, &at, body.unwrap()),
            None => with_headers(&leader, &headers, method, &at, body),
        };
        let message = answer["errors"][0]["message"].as_str().unwrap_or_default();
        if !(200..300).contains(&status) || answer["ok"] == false {
            refused.push(format!("{name}: {status} {message}"));
        }
        if let Some(query) = operation["nextPart"]["query"].as_str() {
            let real = query.replace("https%3A%2F%2Fdocs.example.com", &site);
            answers.insert(format!("{name}?{query}"), call(method, &format!("{path}?{real}"), None));
        }
        answers.insert(name, answer);
    }
    assert!(refused.is_empty(), "{refused:#?}");
    let clock = Clock::now();
    let examples =
        (answers.iter()).map(|(name, answer)| (name.clone(), as_an_example(&leader, &stand_ins, clock, answer)));
    crate::website_reference_tests::matches_the_code(
        "api-examples.json",
        examples.chain(elsewhere).collect(),
        "SMELTR_WRITE_API_EXAMPLES",
        "just api-examples",
    );
}
