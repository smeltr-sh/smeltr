//! What the destination fuzzers share: the options a seed reached and when they count, the save's verdict on a drawn
//! bundle, a PKI for a service in this process, delivering to a built destination, and the seed driver that credits
//! coverage only once a seed's checks pass.
//!
//! Each fuzzer keeps its own draw, its breaks, the check that what loaded is what was drawn, its fake service and its
//! live half.

use crate::harness::wait_for;
use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use smeltr::config_file::{FileConfig, load_str, validation_errors};
use smeltr::io::{Destination, IoError, OwnedRecord, Rejection};

use crate::certs;
use crate::harness::fuzz::{self, Coverage, Rng};

/// What one seed reached, credited to the fuzzer's [`Coverage`] only once the seed's checks pass. A broken or
/// mangled draw is checked only for its refusal, so it credits only its break: the options it drew were never
/// loaded, and the break may have taken them out again.
#[derive(Default)]
pub struct Reached {
    names: Vec<String>,
    pub only_breaks: bool,
}

impl Reached {
    pub fn reach(&mut self, name: impl Into<String>) {
        self.names.push(name.into());
    }

    pub fn reached(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name)
    }

    /// Keeps only `names`: a seed that stops short of delivering checked nothing else it drew.
    pub fn keep_only(&mut self, names: &[&str]) {
        self.names.retain(|n| names.contains(&n.as_str()));
    }

    /// Drops `names`: a seed that stops short of building checked none of them.
    pub fn forget(&mut self, names: &[&str]) {
        self.forget_where(|n| names.contains(&n));
    }

    /// Drops every name `unchecked` says so of.
    pub fn forget_where(&mut self, unchecked: impl Fn(&str) -> bool) {
        self.names.retain(|n| !unchecked(n));
    }

    pub fn credit(self, cov: &mut Coverage) {
        for name in self.names {
            if !self.only_breaks || name.starts_with("broken.") || name == "mangled" {
                cov.reach(name);
            }
        }
    }
}

/// The zones a drawn destination names addresses for. None of them leads anywhere but the drawn `url`.
const ZONES: &[&str] = &["us-east-1a", "us-east-1b", "eu-west-1c"];

/// An address in a zone the worker is not in. https://, so an identity the destination names stays valid on it.
const ELSEWHERE: &str = "https://elsewhere.example.test:9200";

/// Draws `zoneUrls` onto `d`, a destination whose drawn `url` is where rows must go, and returns the zone of the
/// worker that runs it. Either `url` moves to the worker's own zone and `url` becomes an address nothing should
/// reach, or the worker's zone has no address (or the worker has no zone) and `url` stays.
pub fn draw_zones(
    rng: &mut Rng,
    cov: &mut Reached,
    d: &mut serde_json::Map<String, serde_json::Value>,
) -> Option<&'static str> {
    if !rng.chance(3) {
        return None;
    }
    let (zone, outcome) = draw_zone_urls(rng, d);
    cov.reach(format!("zoneUrls.{outcome}"));
    zone
}

/// The zone of the worker that runs a drawn destination, and the address it must send to there.
pub struct Taken {
    pub zone: Option<&'static str>,
    /// The drawn `url`: where the worker must send, whether [`draw_taken`] left it as `url` or moved it to the
    /// worker's own zone in `zoneUrls`.
    pub url: String,
    /// Which way the worker's zone was drawn: `own`, `other` or `noZone`.
    pub outcome: &'static str,
}

impl Taken {
    /// The address the worker sends to, as a destination loads it.
    pub fn expected_url(&self) -> String {
        loaded_url(&self.url)
    }
}

/// A drawn address as a destination loads it: parsed, so a bare host ends in `/`.
pub fn loaded_url(url: &str) -> String {
    reqwest::Url::parse(url.trim()).map_or_else(|_| url.trim().to_string(), String::from)
}

/// Draws `zoneUrls` onto `d` as [`draw_zones`] does, except that it always draws them, where `draw_zones` draws
/// none two times in three, and says what the worker must send to. `None` where `d` has no `url` to draw them from.
pub fn draw_taken(rng: &mut Rng, d: &mut serde_json::Map<String, serde_json::Value>) -> Option<Taken> {
    let url = d.get("url")?.as_str()?.to_string();
    let (zone, outcome) = draw_zone_urls(rng, d);
    Some(Taken { zone, url, outcome })
}

/// Draws `zoneUrls` onto `d` and the zone of the worker that runs it, and names which way it drew them.
fn draw_zone_urls(
    rng: &mut Rng,
    d: &mut serde_json::Map<String, serde_json::Value>,
) -> (Option<&'static str>, &'static str) {
    let own = *rng.pick(ZONES);
    let mut zone_urls = serde_json::Map::new();
    for zone in ZONES.iter().filter(|z| **z != own && rng.chance(2)) {
        zone_urls.insert(zone.to_string(), serde_json::json!(ELSEWHERE));
    }
    let drawn = match rng.below(3) {
        0 => {
            zone_urls.insert(own.to_string(), d["url"].clone());
            d.insert("url".into(), serde_json::json!(ELSEWHERE));
            (Some(own), "own")
        }
        1 => {
            zone_urls
                .entry(ZONES.iter().find(|z| **z != own).unwrap().to_string())
                .or_insert(serde_json::json!(ELSEWHERE));
            (Some(own), "other")
        }
        _ => {
            zone_urls.entry(own.to_string()).or_insert(serde_json::json!(ELSEWHERE));
            (None, "noZone")
        }
    };
    d.insert("zoneUrls".into(), serde_json::Value::Object(zone_urls));
    drawn
}

/// Breaks `d`'s `zoneUrls`: a zone with no address, or an address with no zone. The save refuses it on `zoneUrls`.
pub fn break_zones(rng: &mut Rng, d: &mut serde_json::Map<String, serde_json::Value>) -> &'static str {
    let (zone, url) = *rng.pick(&[
        ("us-east-1a", ""),
        ("us-east-1a", "  "),
        ("", ELSEWHERE),
        (" ", ELSEWHERE),
    ]);
    d.insert("zoneUrls".into(), serde_json::json!({ zone: url }));
    "zoneUrls"
}

/// The `zoneUrls` drawn onto `d`, as a loaded destination holds them.
pub fn drawn_zones(d: &serde_json::Map<String, serde_json::Value>) -> std::collections::BTreeMap<String, String> {
    d.get("zoneUrls")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flatten()
        .map(|(zone, url)| (zone.clone(), loaded_url(url.as_str().unwrap())))
        .collect()
}

/// Draws the compression of a destination that POSTs requests onto `d`: none or gzip, and gzip sometimes with a level.
/// `absent` is the codec the kind uses when the destination names none, which the draw sometimes leaves out. Reaches
/// `compression.none`, `compression.gzip` and `compressionLevel`.
pub fn draw_request_compression(
    rng: &mut Rng,
    cov: &mut Reached,
    d: &mut serde_json::Map<String, serde_json::Value>,
    absent: &str,
) {
    let compression = *rng.pick(&["none", "gzip"]);
    cov.reach(format!("compression.{compression}"));
    if compression != absent || rng.chance(2) {
        d.insert("compression".into(), serde_json::json!(compression));
    }
    if compression == "gzip" && rng.chance(2) {
        cov.reach("compressionLevel");
        // igzip's levels, 0 to 3.
        d.insert("compressionLevel".into(), serde_json::json!(rng.below(4)));
    }
}

/// Breaks `d`'s `compression` (a codec no request takes) or `compressionLevel` (past the top of gzip's levels, or
/// any level for none), as `what` names. The save refuses it on that field.
pub fn break_request_compression(
    rng: &mut Rng,
    d: &mut serde_json::Map<String, serde_json::Value>,
    what: &str,
    absent: &str,
) -> &'static str {
    if what == "compression" {
        d.remove("compressionLevel");
        d.insert(
            "compression".into(),
            serde_json::json!(rng.pick(&["snappy", "lz4", "zstd"])),
        );
        return "compression";
    }
    let gzip = d
        .get("compression")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(absent)
        == "gzip";
    d.insert("compressionLevel".into(), serde_json::json!(if gzip { 4 } else { 1 }));
    "compressionLevel"
}

/// The gzip level a loaded `d` holds, given what was drawn: `None` when it does not compress. `absent` is the kind's
/// default codec.
pub fn drawn_request_compression(
    d: &serde_json::Map<String, serde_json::Value>,
    absent: &str,
) -> Option<smeltr::io::settings::IgzipLevel> {
    use smeltr::io::settings::IgzipLevel;
    match d
        .get("compression")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(absent)
    {
        "gzip" => Some(d.get("compressionLevel").and_then(serde_json::Value::as_u64).map_or(
            IgzipLevel::DEFAULT,
            |l| {
                u8::try_from(l)
                    .ok()
                    .and_then(IgzipLevel::new)
                    .expect("a drawn level is 0 to 3")
            },
        )),
        _ => None,
    }
}

/// Runs each of `seeds` with a fresh [`Reached`], on every hardware thread at once, so the seeds must share nothing.
/// Credits what each seed reached and fails naming every seed that did not pass or any of `options` no seed reached.
pub fn run(
    seeds: Range<u64>,
    options: impl IntoIterator<Item = &'static str>,
    seed: impl Fn(u64, &mut Reached) -> Result<(), String> + Sync,
) {
    run_on(fuzz::hardware_threads(), seeds, options, seed);
}

/// [`run`] on `threads` threads, which may be more than the hardware has: for seeds that spend most of their time
/// waiting.
pub fn run_on(
    threads: usize,
    seeds: Range<u64>,
    options: impl IntoIterator<Item = &'static str>,
    seed: impl Fn(u64, &mut Reached) -> Result<(), String> + Sync,
) {
    let mut cov = Coverage::new(options);
    let reached = fuzz::run_parallel_on(threads, seeds, |n| {
        let mut reached = Reached::default();
        seed(n, &mut reached).map(|()| reached)
    });
    for r in reached {
        r.credit(&mut cov);
    }
    cov.assert_complete();
}

// -- what the save says -------------------------------------------------------------------------------------------

/// Every refusal of the save, as the field it names and its message. `Err` when the JSON is no bundle.
pub fn refusals(json: &str) -> Result<Vec<(Option<&'static str>, String)>, String> {
    let file: FileConfig = serde_json::from_str(json).map_err(|e| e.to_string())?;
    Ok(validation_errors(file)
        .into_iter()
        .map(|e| (e.field, e.message))
        .collect())
}

/// Whether a bundle carrying a key the save does not know got past it: accepted outright, or loaded.
pub fn unknown_key_taken(json: &str) -> bool {
    refusals(json).is_ok_and(|r| r.is_empty()) || load_str(json).is_ok()
}

/// Whether `json` loads.
pub fn loads(json: &str) -> bool {
    load_str(json).is_ok()
}

/// Whether `json` loads and its topology compiles: a break some destinations show only there.
pub fn compiles(json: &str) -> bool {
    load_str(json).is_ok_and(|s| s.compile_topology().is_ok())
}

/// How the save must refuse a broken draw.
#[derive(Clone, Copy, Debug)]
pub enum Broken {
    /// On this field, or on no one field.
    Field(Option<&'static str>),
    /// As JSON that is no bundle at all.
    Unread,
}

/// The credentials `topology`'s connectors name, by where each lives: what a worker asks for on their behalf. An
/// identity's key is left out, being the identity's rather than the connector's.
pub fn connector_secrets(topology: &smeltr::topology::TopologyConfig) -> Vec<smeltr::io::settings::SecretRef> {
    (topology.named_secrets.iter())
        .filter(|n| !n.field.starts_with("the identity "))
        .map(|n| n.reference.clone())
        .collect()
}

/// Checks the save: a draw broken as `broken` says is refused so and does not pass `loads`, and an unbroken one is
/// accepted, loads with `loaded`, loads the same once saved, and saves the same twice.
pub fn check_save<T: Debug>(
    json: &str,
    broken: Option<Broken>,
    loads: fn(&str) -> bool,
    loaded: impl Fn(&str) -> Result<T, String>,
) -> Result<Option<T>, String> {
    let refused = refusals(json);
    match broken {
        Some(Broken::Unread) => {
            if refused.is_ok() || load_str(json).is_ok() {
                return Err(format!("broken past reading, but read: {refused:?}"));
            }
            return Ok(None);
        }
        Some(Broken::Field(field)) => {
            let refused = refused?;
            if !refused.iter().any(|(at, _)| *at == field) {
                return Err(format!("broken on {field:?}, but refused {refused:?}"));
            }
            if loads(json) {
                return Err("broken, but loads".to_string());
            }
            return Ok(None);
        }
        None => {}
    }
    let refused = refused?;
    if !refused.is_empty() {
        return Err(format!("refused: {refused:?}"));
    }
    let config = loaded(json)?;
    let file: FileConfig = serde_json::from_str(json).unwrap();
    let saved = serde_json::to_string(&file).map_err(|e| format!("does not save: {e}"))?;
    let again = loaded(&saved).map_err(|e| format!("saved, does not load: {e}\n{saved}"))?;
    if format!("{config:?}") != format!("{again:?}") {
        return Err(format!("saved, loads differently:\n  {config:?}\n  {again:?}\n{saved}"));
    }
    let resaved = serde_json::to_string(&serde_json::from_str::<FileConfig>(&saved).unwrap()).unwrap();
    if resaved != saved {
        return Err(format!("a second save differs:\n  {saved}\n  {resaved}"));
    }
    Ok(Some(config))
}

// -- the certificates an identity names ---------------------------------------------------------------------------

/// One authority, the certificate it issued the service in this process, and a client's under it.
pub struct Pki {
    pub authority: certs::Authority,
    pub served: certs::Issued,
    pub client: certs::Issued,
    server_only: Arc<rustls::ServerConfig>,
    mutual: Arc<rustls::ServerConfig>,
}

impl Pki {
    /// Mints the authority as `authority`, the service's certificate as `served` for `names`, and the client's.
    pub fn new(authority: &str, served: &str, names: &[&str]) -> Pki {
        use rustls::pki_types::pem::PemObject;
        certs::install_provider();
        let authority = certs::Authority::new(authority);
        let served = authority.issue(served, names.iter().map(|n| n.to_string()).collect());
        let client = authority.issue("smeltr-fuzz", vec!["smeltr".to_string()]);
        let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(served.key.as_bytes()).expect("a PEM key");
        let server_only =
            rustls::ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
                .with_safe_default_protocol_versions()
                .expect("default protocol versions")
                .with_no_client_auth()
                .with_single_cert(certs::certificates(&served.certificate), key)
                .expect("the key belongs to the certificate");
        Pki {
            mutual: certs::server_config(&served, &authority),
            server_only: Arc::new(server_only),
            authority,
            served,
            client,
        }
    }

    /// The service presenting its certificate and asking the client for none.
    pub fn server_only(&self) -> Arc<rustls::ServerConfig> {
        self.server_only.clone()
    }

    /// The service presenting its certificate and demanding one under the authority.
    pub fn mutual(&self) -> Arc<rustls::ServerConfig> {
        self.mutual.clone()
    }
}

// -- delivering ---------------------------------------------------------------------------------------------------

/// Long enough for a live service to answer one batch.
const DELIVERED_WITHIN: Duration = Duration::from_secs(90);

/// Hands `rows` over as one batch and waits for its outcome.
pub fn deliver(d: &mut dyn Destination, rows: Vec<OwnedRecord>) -> Result<Vec<Rejection>, IoError> {
    let mut refused = crate::harness::fake::hand_over(d, 1, &rows)?;
    let done = wait_for("the batch to finish", DELIVERED_WITHIN, || match d.poll_completions() {
        Ok(done) => done.into_iter().find(|c| c.batch == 1).map(Ok),
        Err(e) => Some(Err(e)),
    })
    .unwrap_or_else(|late| panic!("{late}"))?;
    if let Some(undelivered) = done.undelivered {
        return Err(undelivered.error);
    }
    refused.extend(done.rejections);
    Ok(refused)
}

/// What [`write_again`] does with a row a completion hands back undelivered for a reason other than a wait.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Undelivered {
    /// The write fails.
    Fails,
    /// The row is sent again at once, as egress does.
    GoesAgain,
}

/// Hands `batches` to `d` one after another, tells it to finish, waits for every one, and answers what each refused,
/// by batch. Rows the destination answered with a wait go again after that wait, as egress sends them; a batch with any
/// other row not delivered is an error.
pub fn write(
    d: &mut dyn Destination,
    batches: &[Vec<OwnedRecord>],
    deadline: Duration,
) -> Result<Vec<Vec<Rejection>>, String> {
    write_again(d, batches, deadline, Undelivered::Fails).map(|(refused, _)| refused)
}

/// [`write`], where `undelivered` decides what a row handed back for a reason other than a wait does, and the answer
/// includes how many rows were sent again.
pub fn write_again(
    d: &mut dyn Destination,
    batches: &[Vec<OwnedRecord>],
    deadline: Duration,
    undelivered: Undelivered,
) -> Result<(Vec<Vec<Rejection>>, usize), String> {
    let mut refused: Vec<Vec<Rejection>> = (0..batches.len()).map(|_| Vec::new()).collect();
    // What each batch handed over is: which of `batches`, and which of its rows.
    let mut pending: HashMap<u64, (usize, Vec<usize>)> = HashMap::new();
    for (batch, rows) in batches.iter().enumerate() {
        let id = batch as u64;
        hand_over(
            d,
            batches,
            id,
            (batch, (0..rows.len()).collect()),
            &mut pending,
            &mut refused,
        )?;
    }
    // A destination that holds batches until it commits commits them now.
    d.finish();
    let until = Instant::now() + deadline;
    let mut next = batches.len() as u64;
    let mut sent_again = 0;
    while !pending.is_empty() {
        for done in d.poll_completions().map_err(|e| format!("not landed: {e}"))? {
            let Some((batch, rows)) = pending.remove(&done.batch) else {
                return Err(format!("batch {} completed twice", done.batch));
            };
            refused[batch].extend(done.rejections.into_iter().map(|r| Rejection { doc: rows[r.doc], ..r }));
            if let Some(u) = done.undelivered {
                match u.error.throttled_wait() {
                    Some(wait) => std::thread::sleep(wait),
                    None if undelivered == Undelivered::GoesAgain => {}
                    None => return Err(format!("not landed: {}", u.error)),
                }
                // In the batch's order, as egress sends them: each of the batch's requests named its own.
                let mut again: Vec<usize> = u.rows.iter().map(|&i| rows[i]).collect();
                again.sort_unstable();
                sent_again += again.len();
                hand_over(d, batches, next, (batch, again), &mut pending, &mut refused)?;
                next += 1;
            }
        }
        if Instant::now() > until {
            return Err(format!(
                "batches {:?} never completed",
                pending.values().map(|(b, _)| b).collect::<Vec<_>>()
            ));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok((refused, sent_again))
}

/// Hands `d` the rows `rows` names of one of `batches`, as batch `id`.
fn hand_over(
    d: &mut dyn Destination,
    batches: &[Vec<OwnedRecord>],
    id: u64,
    (batch, rows): (usize, Vec<usize>),
    pending: &mut HashMap<u64, (usize, Vec<usize>)>,
    refused: &mut [Vec<Rejection>],
) -> Result<(), String> {
    let owned: Vec<OwnedRecord> = rows.iter().map(|&i| batches[batch][i].clone()).collect();
    let now =
        crate::harness::fake::hand_over(d, id, &owned).map_err(|e| format!("batch {batch} not delivered: {e}"))?;
    refused[batch].extend(now.into_iter().map(|r| Rejection { doc: rows[r.doc], ..r }));
    pending.insert(id, (batch, rows));
    Ok(())
}

/// Checks that each batch refused exactly the rows `is_refused` says it had to.
pub fn check_refused<S>(
    sent: &[Vec<S>],
    refused: &[Vec<Rejection>],
    is_refused: impl Fn(&S) -> bool,
) -> Result<(), String> {
    for (batch, rows) in sent.iter().enumerate() {
        let want: Vec<usize> = (rows.iter().enumerate())
            .filter(|(_, s)| is_refused(s))
            .map(|(i, _)| i)
            .collect();
        let mut got: Vec<usize> = refused[batch].iter().map(|r| r.doc).collect();
        got.sort();
        if got != want {
            return Err(format!("batch {batch}: refused rows {got:?}, not {want:?}"));
        }
    }
    Ok(())
}

/// One request's line and headers.
pub struct Head {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
}

impl Head {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Reads one request off `s`, keeping what follows it in `buf`. `None` once the client hangs up.
pub fn read_request(s: &mut impl std::io::Read, buf: &mut Vec<u8>) -> Option<(Head, Vec<u8>)> {
    let mut chunk = [0u8; 16 * 1024];
    let end = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end;
        }
        let n = s.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let text = String::from_utf8_lossy(&buf[..end]).to_string();
    let mut lines = text.split("\r\n");
    let mut first = lines.next()?.split(' ');
    let (method, path) = (first.next()?.to_string(), first.next()?.to_string());
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
        .collect();
    let head = Head { method, path, headers };
    let len: usize = head.header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    while buf.len() < end + 4 + len {
        let n = s.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = buf[end + 4..end + 4 + len].to_vec();
    buf.drain(..end + 4 + len);
    Some((head, body))
}

/// One change to `d` that no generator rule describes: a value of another type, an unknown key, a key dropped. The
/// save may take or refuse it, and must not panic. `true` when it must refuse it: one of `unknown`, a key the kind
/// does not take.
pub fn mangle(
    rng: &mut Rng,
    cov: &mut Reached,
    d: &mut serde_json::Map<String, serde_json::Value>,
    unknown: &[&str],
) -> bool {
    use serde_json::json;
    cov.reach("mangled");
    let keys: Vec<String> = d.keys().cloned().collect();
    let key = rng.pick(&keys).clone();
    match rng.below(4) {
        0 => {
            let junk = rng
                .pick(&[
                    json!(null),
                    json!(-1),
                    json!(1.5),
                    json!(""),
                    json!([]),
                    json!({}),
                    json!(true),
                ])
                .clone();
            d.insert(key, junk);
        }
        1 => {
            d.remove(&key);
        }
        2 => {
            d.insert(rng.pick(unknown).to_string(), json!(1));
            return true;
        }
        _ => {
            d.insert(key, json!(u64::MAX));
        }
    }
    false
}

/// The TLS a drawn destination sets on itself.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ClientTls {
    /// An authority to verify the far end against.
    Trusts,
    /// That, and a certificate to present.
    Presents,
}

/// Stands for the authority's PEM until a fuzzer's bundle puts its PKI's in.
pub const AUTHORITIES: &str = "@authorities";

/// Sets TLS on `d`: the authority as [`AUTHORITIES`], and the certificate `client` to present when `tls` says so.
pub fn set_tls(d: &mut serde_json::Map<String, serde_json::Value>, tls: ClientTls) {
    d.insert("trustedAuthorities".into(), serde_json::json!(AUTHORITIES));
    if tls == ClientTls::Presents {
        d.insert("certificate".into(), serde_json::json!("client"));
    }
}

/// Stands for the fingerprint of the service's certificate, as [`AUTHORITIES`] stands for the authority.
const FINGERPRINT: &str = "@fingerprint";

/// Half the time, has `d` trust the service by its certificate's fingerprint in place of the authority [`set_tls`]
/// gave it.
pub fn draw_fingerprint(rng: &mut Rng, cov: &mut Reached, d: &mut serde_json::Map<String, serde_json::Value>) {
    if rng.chance(2) && d.remove("trustedAuthorities").is_some() {
        cov.reach("tls.trustedFingerprints");
        d.insert("trustedFingerprints".into(), serde_json::json!([FINGERPRINT]));
    }
}

/// Puts what `pki` minted in `d` where [`set_tls`] and [`draw_fingerprint`] left what stands for it.
pub fn put_trust(d: &mut serde_json::Value, pki: &Pki) {
    use smeltr::io::peers::{Fingerprint, Hash};
    if let Some(authorities) = d.get_mut("trustedAuthorities") {
        *authorities = serde_json::json!(pki.authority.pem);
    }
    if let Some(fingerprints) = d.get_mut("trustedFingerprints") {
        let served = &certs::certificates(&pki.served.certificate)[0];
        *fingerprints = serde_json::json!([Fingerprint::of(Hash::Sha256, served).to_string()]);
    }
}

/// What a destination answered of one batch: the rows it refused, each carrying its row as egress gives it one, and
/// what it did not deliver, with why.
pub struct Answer {
    pub refused: Vec<Rejection>,
    pub undelivered: Option<smeltr::io::Undelivered>,
}

/// Hands `rows` to `d` as batch `batch`, tells it to finish, and waits for its answer.
pub fn send_and_answer(
    d: &mut dyn Destination,
    batch: smeltr::io::BatchId,
    rows: Vec<OwnedRecord>,
) -> Result<Answer, smeltr::io::IoError> {
    let mut refused = crate::harness::fake::hand_over(d, batch, &rows)?;
    let mut undelivered = None;
    d.finish();
    for c in crate::harness::fake::answered(d, 1)? {
        refused.extend(c.rejections);
        undelivered = undelivered.or(c.undelivered);
    }
    for r in &mut refused {
        if r.record.is_none() {
            r.record = rows.get(r.doc).cloned();
        }
    }
    Ok(Answer { refused, undelivered })
}

/// [`send_and_answer`], with what was not delivered as the failure.
pub fn send_and_wait(
    d: &mut dyn Destination,
    batch: smeltr::io::BatchId,
    rows: Vec<OwnedRecord>,
) -> Result<Vec<Rejection>, smeltr::io::IoError> {
    let answer = send_and_answer(d, batch, rows)?;
    match answer.undelivered {
        Some(u) => Err(u.error),
        None => Ok(answer.refused),
    }
}
