//! Random Delta destination configs through the config loader.
//!
//! Two generators feed one check. `known` picks every field from a pool whose verdict is written beside each value,
//! so the fields the loader must refuse are known in advance and compared with what it refused. `garbage` puts
//! random text and values of the wrong JSON type in the same fields, where only the loader's conduct is checked.
//!
//! Either way the loader must not panic, must name a field in each refusal, and must build a Delta destination's
//! runtime config from each file it accepts. Nothing here reaches a network or a store.
//!
//! Seeded through `crate::fuzz`: a failure names its seed and the destination it generated, and `Coverage` fails
//! the run when an option, or a refusal at it, was never reached.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use super::dto::{ObjectBytes, StallAfter};
use super::fuzz_loader::{
    self, Fuzzed, Pool, ROLES_ANYWHERE, SORT_ORDERS, TABLE_CHANGES, Verdict, garbage_value, parse, random_text,
    random_value, sets, table_bundle,
};
use crate::fuzz::{Coverage, Rng};
use crate::io::objects::Location;
use crate::io::settings::{AwsSignIn, DeltaTable, DestinationKind, MAX_SENDERS};

/// The destination's id in every generated file.
const LAKE: &str = "lake";

const LOCATIONS: Pool = &[
    (r#""s3://lake/tables/web""#, false),
    (r#""s3a://lake/web""#, false),
    (r#""s3://lake""#, false),
    (r#""s3://lake/""#, false),
    (r#""  s3://lake/web  ""#, false),
    (r#""""#, true),
    (r#"" ""#, true),
    (r#""lake/web""#, true),
    (r#""https://lake/web""#, true),
    (r#""s3://""#, true),
    (r#""s3:///web""#, true),
    (r#""S3://lake/web""#, true),
    (r#""gs://lake/web""#, false),
    (r#""s3n://lake/web""#, false),
    (r#""abfss://lake@acct.dfs.core.windows.net/web""#, false),
    (r#""wasbs://lake@acct.blob.core.windows.net""#, false),
    (r#""gs://""#, true),
    (r#""abfss://acct.dfs.core.windows.net/web""#, true),
    (r#""abfss://lake@/web""#, true),
];

/// Refused when it is no root URL.
const WORKSPACES: Pool = &[
    (r#""https://dbc-1234.cloud.databricks.com""#, false),
    (r#""https://dbc-1234.cloud.databricks.com/""#, false),
    (r#"" https://dbc-1234.cloud.databricks.com ""#, false),
    (r#""HTTPS://dbc-1234.cloud.databricks.com""#, false),
    (r#""http://localhost:8080""#, false),
    (r#""http://127.0.0.1:8080""#, false),
    (r#""http://[::1]:8080""#, false),
    (r#""http://dbc-1234.cloud.databricks.com""#, false),
    (r#""http://10.0.0.7:8080""#, false),
    (r#""dbc-1234.cloud.databricks.com""#, true),
    (r#""""#, true),
    (r#""https://dbc-1234.cloud.databricks.com/?o=1234""#, true),
    (r#""https://dbc-1234.cloud.databricks.com/browse""#, true),
    (r#""https://dbc-1234.cloud.databricks.com#x""#, true),
    (r#""ftp://dbc-1234.cloud.databricks.com""#, true),
    (r#""https://""#, true),
    (r#""http://localhost:8080/api""#, true),
];

const TABLES: Pool = &[
    (r#""main.logs.web""#, false),
    (r#"" main.logs.web ""#, false),
    (r#""a.b.c""#, false),
    (r#""web""#, true),
    (r#""logs.web""#, true),
    (r#""main.logs.web.v2""#, true),
    (r#""main..web""#, true),
    (r#""main. .web""#, true),
    (r#""main.logs.""#, true),
    (r#""""#, true),
];

const CLIENT_IDS: Pool = &[
    (r#""6f1c2a3b""#, false),
    (r#"" 6f1c2a3b ""#, false),
    (r#""""#, true),
    (r#""  ""#, true),
];

/// A credential is refused when its name is blank: no worker could look it up.
const SECRETS: Pool = &[
    (r#""DATABRICKS_CLIENT_SECRET""#, false),
    (r#"{"secret": "uc", "version": 3}"#, false),
    (r#""""#, true),
    (r#""  ""#, true),
    (r#"{"secret": " ", "version": 1}"#, true),
];

const REGIONS: Pool = &[(r#""us-west-2""#, false), (r#""""#, true), (r#"" ""#, true)];

const ROLES: Pool = &[
    (r#""arn:aws:iam::111122223333:role/smeltr""#, false),
    (r#""""#, true),
    (r#"" ""#, true),
];

/// A server certificate's fingerprint, the only trust the table fuzzers set.
pub(super) const FINGERPRINTS: Pool = &[
    (
        r#"["sha-256:ABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABABAB"]"#,
        false,
    ),
    (r#"["AB:CD"]"#, true),
    (r#"[""]"#, true),
];

const EXTERNAL_IDS: Pool = &[(r#""ext-1""#, false), (r#""""#, true)];

/// An address a credential is sent to: the endpoint, and the authEndpoint. A blank one is refused.
const ADDRESSES: Pool = &[
    (r#""https://s3.us-west-2.amazonaws.com""#, false),
    (r#""HTTPS://S3.example.com""#, false),
    (r#""http://localhost:9000""#, false),
    (r#""http://127.0.0.1:9000""#, false),
    (r#""http://minio.internal:9000""#, false),
    (r#""""#, true),
    (r#""  ""#, true),
];

/// A partition column is a top-level column's name.
const COLUMNS: Pool = &[
    (r#""host""#, false),
    (r#""day""#, false),
    (r#""region""#, false),
    (r#""http.host""#, true),
    (r#""day(ts)""#, true),
    (r#""a,b""#, true),
    (r#""""#, true),
    (r#"" ""#, true),
];

const COMPRESSIONS: Pool = &[
    (r#""none""#, false),
    (r#""gzip""#, false),
    (r#""snappy""#, false),
    (r#""lz4""#, false),
    (r#""zstd""#, false),
];

const IN_FLIGHTS: Pool = &[
    ("1", false),
    ("4", false),
    ("64", false),
    ("0", true),
    ("65", true),
    ("1000", true),
];

const OBJECT_BYTES: Pool = &[
    ("65536", false),
    (r#""64 KiB""#, false),
    (r#""64 MiB""#, false),
    (r#""64 GiB""#, false),
    ("68719476736", false),
    ("65535", true),
    ("0", true),
    (r#""65 GiB""#, true),
    ("68719476737", true),
];

const STALL_AFTERS: Pool = &[
    ("1", false),
    ("30", false),
    ("120", false),
    ("3600", false),
    ("0", true),
    ("3601", true),
];

const FILE_INTERVALS: Pool = &[
    ("5", false),
    ("60", false),
    ("300", false),
    ("3600", false),
    ("0", true),
    ("4", true),
    ("3601", true),
];

/// One generated destination, and what the loader must make of it.
struct Case {
    dest: Value,
    /// Whether it is sent rows, so compiling it works out its Parquet schema.
    routed: bool,
    /// The fields the loader must refuse, when `known` generated it.
    refused: Option<BTreeSet<&'static str>>,
}

impl Fuzzed for Case {
    const SECTION: &'static str = "destinations";
    const ID: &'static str = LAKE;
    const NOUN: &'static str = "destination";

    fn item(&self) -> &Value {
        &self.dest
    }

    fn refused(&self) -> Option<&BTreeSet<&'static str>> {
        self.refused.as_ref()
    }

    fn built(&self, system: &super::LoadedSystem) -> Result<(), String> {
        built(self, system)
    }
}

/// One of `pool`'s values, only a good one when `clean`, and whether the loader must refuse it.
pub(super) fn draw(rng: &mut Rng, clean: bool, pool: Pool) -> (Value, bool) {
    let good: Vec<_> = pool.iter().filter(|(_, bad)| !clean || !bad).collect();
    let (json, bad) = rng.pick(&good);
    (parse(json), *bad)
}

/// Whether `fields` sets TLS, which a worker uses only where an address negotiates it.
pub(super) fn sets_tls(fields: &serde_json::Map<String, Value>) -> bool {
    fields.contains_key("certificate") || fields.contains_key("trustedFingerprints")
}

/// Whether the address `field` holds negotiates TLS. `None` when it is not set.
pub(super) fn https(fields: &serde_json::Map<String, Value>, field: &str) -> Option<bool> {
    let url = fields.get(field)?.as_str().unwrap();
    Some(url.trim().to_ascii_lowercase().starts_with("https://"))
}

/// Sets, of known values, the fields that name a Delta table and say how its storage is reached, which a source has
/// as well as a destination. Adds to `refused` those the loader must refuse. A `clean` case keeps every value inside
/// its own field's rules, so whole configs are accepted often enough to check what the loader builds from them. A
/// certificate beside an address without TLS is left to the caller: a destination and a source differ on it.
pub(super) fn known_table(
    rng: &mut Rng,
    clean: bool,
    fields: &mut serde_json::Map<String, Value>,
    refused: &mut BTreeSet<&'static str>,
) {
    let take = |rng: &mut Rng, pool: Pool| draw(rng, clean, pool);
    // Present one time in `n`.
    let field = |rng: &mut Rng, n: usize, pool: Pool| rng.chance(n).then(|| take(rng, pool));

    let (has_location, has_uc) = match rng.below(10) {
        0 => (true, true),
        1 => (false, false),
        n => (n % 2 == 0, n % 2 == 1),
    };
    let has_uc = has_uc && !(clean && has_location);
    if has_location == has_uc {
        refused.insert("location");
    }
    // A table named both ways is refused before its Unity Catalog fields are looked at. Its credential is checked all
    // the same.
    let uc_only = has_uc && !has_location;

    if has_location {
        let (v, bad) = field(rng, 1, LOCATIONS).unwrap();
        fields.insert("location".into(), v);
        if bad && !has_uc {
            refused.insert("location");
        }
    }

    let mut uc = serde_json::Map::new();
    for (key, pool) in [
        ("workspace", WORKSPACES),
        ("table", TABLES),
        ("clientId", CLIENT_IDS),
        ("clientSecret", SECRETS),
    ] {
        let (v, bad) = field(rng, 1, pool).unwrap();
        let checked = match key {
            "clientSecret" => has_uc,
            _ => uc_only,
        };
        uc.insert(key.into(), v);
        if bad && checked {
            refused.insert(match key {
                "workspace" => "unityCatalog.workspace",
                "table" => "unityCatalog.table",
                "clientId" => "unityCatalog.clientId",
                _ => "unityCatalog.clientSecret",
            });
        }
    }
    if has_uc {
        fields.insert("unityCatalog".into(), Value::Object(uc));
    }

    // Storage credentials stay out of a clean case beside a Unity Catalog table, which vends its own.
    let credentials = if clean && has_uc { 0 } else { 3 };
    let region = field(rng, if clean && has_uc { 1 } else { 2 }, REGIONS);
    if let Some((_, true)) = &region {
        refused.insert("region");
    }

    let certificate = match rng.below(4) {
        0 => Some("lake-client"),
        1 if !clean => Some(" "),
        _ => None,
    };
    if certificate.is_some_and(|c| c.trim().is_empty()) {
        refused.insert("certificate");
    }
    let fingerprints = rng.chance(4).then(|| draw(rng, clean, FINGERPRINTS));
    if let Some((_, true)) = &fingerprints {
        refused.insert("trustedFingerprints");
    }

    // Drawn from every address, clean or not: a clean case with a blank one is still refused at it.
    let address = |rng: &mut Rng, n: usize| rng.chance(n).then(|| draw(rng, false, ADDRESSES));
    let endpoint = address(rng, 2);
    if let Some((_, true)) = &endpoint {
        refused.insert("endpoint");
    }

    let (key_id, secret_key) = if credentials == 0 {
        (None, None)
    } else {
        let both = rng.chance(2);
        let key_id = (both || rng.chance(credentials)).then(|| take(rng, SECRETS));
        let secret_key = (both || rng.chance(credentials)).then(|| take(rng, SECRETS));
        (key_id, secret_key)
    };
    for (name, half, other) in [
        ("accessKeyId", &key_id, &secret_key),
        ("secretAccessKey", &secret_key, &key_id),
    ] {
        match half {
            Some((_, bad)) if *bad || uc_only => {
                refused.insert(name);
            }
            None if other.is_some() => {
                refused.insert(name);
            }
            _ => {}
        }
    }

    let role = (credentials > 0 && rng.chance(2)).then(|| take(rng, ROLES));
    let external_id = (credentials > 0 && rng.chance(credentials)).then(|| take(rng, EXTERNAL_IDS));
    let auth_endpoint = (credentials > 0).then(|| address(rng, credentials)).flatten();
    if role.as_ref().is_some_and(|(_, bad)| *bad || uc_only)
        || (role.is_none() && (external_id.is_some() || auth_endpoint.is_some()))
    {
        refused.insert("roleArn");
    }
    if external_id.as_ref().is_some_and(|(_, bad)| *bad) {
        refused.insert("externalId");
    }
    if auth_endpoint.as_ref().is_some_and(|(_, bad)| *bad || uc_only) {
        refused.insert("authEndpoint");
    }
    let drawn = credentials > 0 && rng.chance(credentials);
    let beside = [
        ("accessKeyId", key_id.is_some()),
        ("secretAccessKey", secret_key.is_some()),
        ("externalId", external_id.is_some()),
    ];
    let roles_anywhere = fuzz_loader::draw_roles_anywhere(rng, drawn, clean, uc_only, role.is_some(), &beside, refused);

    let storage = [
        ("region", region.map(|(v, _)| v)),
        ("endpoint", endpoint.map(|(v, _)| v)),
        ("authEndpoint", auth_endpoint.map(|(v, _)| v)),
        ("accessKeyId", key_id.map(|(v, _)| v)),
        ("secretAccessKey", secret_key.map(|(v, _)| v)),
        ("roleArn", role.map(|(v, _)| v)),
        ("externalId", external_id.map(|(v, _)| v)),
        ("certificate", certificate.map(Value::from)),
        ("trustedFingerprints", fingerprints.map(|(v, _)| v)),
    ];
    for (key, value) in storage {
        if let Some(v) = value {
            fields.insert(key.into(), v);
        }
    }
    for (key, value) in roles_anywhere {
        fields.insert(key.into(), value);
    }
}

/// A destination of known values, and the fields among them the loader must refuse.
fn known(rng: &mut Rng) -> Case {
    let mut dest = json!({ "id": LAKE, "type": "delta" });
    let fields = dest.as_object_mut().unwrap();
    let mut refused = BTreeSet::new();
    let clean = rng.chance(2);
    known_table(rng, clean, fields, &mut refused);
    // TLS settings are refused at an endpoint that does not negotiate TLS.
    if sets_tls(fields) && !https(fields, "endpoint").unwrap_or(true) {
        refused.insert("endpoint");
    }

    if rng.chance(2) {
        let mut columns = Vec::new();
        let mut seen = BTreeSet::new();
        for _ in 0..rng.below(4) {
            let (column, bad) = draw(rng, clean, COLUMNS);
            if clean && seen.contains(&column.to_string()) {
                continue;
            }
            if bad || !seen.insert(column.to_string()) {
                refused.insert("partitionBy");
            }
            columns.push(column);
        }
        fields.insert("partitionBy".into(), Value::Array(columns));
    }

    for (key, pool) in [
        ("compression", COMPRESSIONS),
        ("inFlight", IN_FLIGHTS),
        ("maxObjectBytes", OBJECT_BYTES),
        ("stallAfterSecs", STALL_AFTERS),
        ("fileIntervalSecs", FILE_INTERVALS),
    ]
    .into_iter()
    .chain(TABLE_CHANGES)
    .chain([("sortOrder", SORT_ORDERS)])
    {
        if rng.chance(2) {
            let (v, bad) = draw(rng, clean, pool);
            fields.insert(key.into(), v);
            if bad {
                refused.insert(key);
            }
        }
    }

    let routed = rng.chance(2);
    Case {
        dest,
        routed,
        refused: Some(refused),
    }
}

/// Text cut from what breaks URL, size and name parsers.
pub(super) const PIECES: &[&str] = &[
    "s3://",
    "s3a://",
    "gs://",
    "abfss://",
    "@",
    "https://",
    "http://",
    "lake",
    "web",
    "main",
    ".",
    "..",
    "/",
    "?o=1",
    "#",
    "[",
    "]",
    "[::1]",
    "::",
    "@",
    ":",
    ":0",
    ":99999",
    " ",
    "\t",
    "%",
    "%zz",
    "localhost",
    "127.0.0.1",
    "0.0.0.0",
    "\0",
    "é",
    "😀",
    "\u{202e}",
    "xn--",
    "1",
    "1.5",
    "-",
    "e9",
    "GiB",
    "KB",
    "TiB",
    "B",
    ",",
    "_",
    "(",
    ")",
    "99999999999999999999",
    "\\",
    "\"",
];

/// Sets the fields `known_table` does, and `more`, to random text and values of any type.
pub(super) fn garbage_table(
    rng: &mut Rng,
    density: usize,
    fields: &mut serde_json::Map<String, Value>,
    more: &[(&'static str, Pool)],
) {
    let address: Pool = &[(r#""https://s3.us-west-2.amazonaws.com""#, false)];
    let declared: Pool = &[(r#""lake-client""#, false), (r#"" ""#, true)];
    let rows = [
        ("location", LOCATIONS),
        ("region", REGIONS),
        ("endpoint", address),
        ("authEndpoint", address),
        ("accessKeyId", SECRETS),
        ("secretAccessKey", SECRETS),
        ("roleArn", ROLES),
        ("externalId", EXTERNAL_IDS),
    ]
    .into_iter()
    .chain(ROLES_ANYWHERE)
    .chain([("certificate", declared), ("trustedFingerprints", FINGERPRINTS)])
    .chain(more.iter().copied());
    for (key, pool) in rows {
        if rng.chance(2) {
            fields.insert(key.into(), garbage_value(rng, PIECES, pool, density));
        }
    }
    if rng.chance(2) {
        let mut uc = serde_json::Map::new();
        for (key, pool) in [
            ("workspace", WORKSPACES),
            ("table", TABLES),
            ("clientId", CLIENT_IDS),
            ("clientSecret", SECRETS),
        ] {
            if !rng.chance(8) {
                uc.insert(key.into(), garbage_value(rng, PIECES, pool, density));
            }
        }
        if rng.chance(16) {
            uc.insert(random_text(rng, PIECES), random_value(rng, PIECES));
        }
        fields.insert("unityCatalog".into(), Value::Object(uc));
    }
    if rng.chance(16) {
        fields.insert(random_text(rng, PIECES), random_value(rng, PIECES));
    }
}

/// A destination whose fields hold random text and values of any type.
fn garbage(rng: &mut Rng) -> Case {
    let mut dest = json!({ "id": LAKE, "type": "delta" });
    let fields = dest.as_object_mut().unwrap();
    let density = 1 + rng.below(6);
    let own: Vec<(&str, Pool)> = [
        ("compression", COMPRESSIONS),
        ("inFlight", IN_FLIGHTS),
        ("maxObjectBytes", OBJECT_BYTES),
        ("stallAfterSecs", STALL_AFTERS),
        ("fileIntervalSecs", FILE_INTERVALS),
    ]
    .into_iter()
    .chain(TABLE_CHANGES)
    .chain([("sortOrder", SORT_ORDERS)])
    .collect();
    garbage_table(rng, density, fields, &own);
    if rng.chance(2) {
        let columns = (0..rng.below(4))
            .map(|_| garbage_value(rng, PIECES, COLUMNS, density))
            .collect();
        fields.insert("partitionBy".into(), Value::Array(columns));
    }
    Case {
        dest,
        routed: rng.chance(2),
        refused: None,
    }
}

/// The example bundle with `case`'s destination in it and, when it is routed, a route delivering to it.
fn bundle(case: &Case) -> String {
    table_bundle(&case.dest, case.routed)
}

/// The table and the storage access built from `item`, held to the rules they were accepted under.
pub(super) fn table_built(item: &Value, table: &DeltaTable) -> Result<(), String> {
    let DeltaTable {
        location,
        unity_catalog,
        storage,
    } = table;
    let has_uc = sets(item, "unityCatalog");
    match unity_catalog {
        Some(uc) if has_uc && location.is_empty() => {
            let parts: Vec<_> = uc.table.split('.').collect();
            if parts.len() != 3 || parts.iter().any(|p| p.trim().is_empty()) || uc.client_id.trim().is_empty() {
                return Err(format!("built a Unity Catalog table it should have refused: {uc:?}"));
            }
            if !matches!(storage.sign_in, AwsSignIn::Host) || storage.auth_endpoint.is_some() {
                return Err(format!("built storage credentials beside Unity Catalog: {storage:?}"));
            }
        }
        None if !has_uc && Location::parse(location).is_ok() && location == location.trim() => {}
        _ => {
            return Err(format!(
                "built location {location:?} and unityCatalog {unity_catalog:?}"
            ));
        }
    }
    Ok(())
}

/// What a worker's egress is handed for the accepted destination, held to the rules it was accepted under.
fn built(case: &Case, system: &super::LoadedSystem) -> Result<(), String> {
    let dest = (system.topology.destinations.iter())
        .find(|d| d.name == LAKE)
        .ok_or("the accepted destination is not in the topology")?;
    let DestinationKind::Delta(c) = &dest.kind else {
        return Err(format!("built {:?}, not a Delta destination", dest.kind));
    };
    table_built(&case.dest, &c.table)?;
    if Value::from(c.sort_order.clone()) != case.dest.get("sortOrder").cloned().unwrap_or(Value::Array(Vec::new())) {
        return Err(format!("built sortOrder {:?}", c.sort_order));
    }
    let in_range = (1..=MAX_SENDERS).contains(&c.in_flight)
        && (ObjectBytes::MIN..=ObjectBytes::MAX).contains(&c.max_object_bytes)
        && (StallAfter::MIN..=StallAfter::MAX).contains(&dest.stall_after.as_secs())
        && (5..=3600).contains(&c.file_interval.as_secs());
    if !in_range {
        return Err(format!("built limits out of range: {dest:?}"));
    }
    let named = sets(&case.dest, "certificate");
    if dest.tls.as_ref().is_some_and(|t| t.certificate.is_some()) != named {
        return Err(format!("named a certificate {named}, built {:?}", dest.tls));
    }
    let fingerprints = sets(&case.dest, "trustedFingerprints");
    if dest.tls.is_some() != (named || fingerprints) {
        return Err(format!("set fingerprints {fingerprints}, built {:?}", dest.tls));
    }
    // What egress and the worker's memory budget read from the kind.
    let _ = (dest.kind.payload(), dest.kind.id_field());
    let compiled = system
        .compile_topology()
        .map_err(|e| format!("the accepted bundle does not compile: {e:?}"))?;
    if case.routed && !compiled.records.contains_key(&dest.id) {
        return Err("a routed Delta destination has no Parquet record".to_string());
    }
    Ok(())
}

/// Every option of a Delta destination, by its name in the file.
const OPTIONS: [&str; 29] = [
    "location",
    "unityCatalog",
    "unityCatalog.workspace",
    "unityCatalog.table",
    "unityCatalog.clientId",
    "unityCatalog.clientSecret",
    "partitionBy",
    "sortOrder",
    "region",
    "endpoint",
    "authEndpoint",
    "accessKeyId",
    "secretAccessKey",
    "roleArn",
    "externalId",
    "rolesAnywhereCertificate",
    "trustAnchorArn",
    "profileArn",
    "certificate",
    "trustedFingerprints",
    "compression",
    "inFlight",
    "maxObjectBytes",
    "stallAfterSecs",
    "fileIntervalSecs",
    "autoCreate",
    "evolveSchema",
    "maintainTable",
    "sortedFileClusterBytes",
];

/// Marks each option `item` sets, and its verdict with how it names its table.
pub(super) fn reached(item: &Value, verdict: Verdict, coverage: &mut Coverage) {
    for option in item.as_object().unwrap().keys() {
        coverage.reach(option.clone());
    }
    if let Some(Value::Object(uc)) = item.get("unityCatalog") {
        for option in uc.keys() {
            coverage.reach(format!("unityCatalog.{option}"));
        }
    }
    let mode = match (sets(item, "location"), sets(item, "unityCatalog")) {
        (true, false) => "location",
        (false, true) => "unityCatalog",
        _ => "location and unityCatalog both or neither",
    };
    coverage.reach(match verdict {
        Verdict::Shape => "refused by shape".to_string(),
        Verdict::Refused => format!("refused with {mode}"),
        Verdict::Accepted => format!("accepted with {mode}"),
    });
}

/// The verdicts known values reach between the seeds, and those random ones do.
pub(super) const KNOWN_VERDICTS: [&str; 5] = [
    "accepted with location",
    "accepted with unityCatalog",
    "refused with location",
    "refused with unityCatalog",
    "refused with location and unityCatalog both or neither",
];
pub(super) const GARBAGE_VERDICTS: [&str; 3] =
    ["refused by shape", "refused with location", "refused with unityCatalog"];

/// Runs `generate` over the seeds (`fuzz_loader::run`), marking what each case reaches besides its refusals.
fn run(seeds: std::ops::Range<u64>, generate: fn(&mut Rng) -> Case, expected: Vec<String>) {
    fuzz_loader::run(
        seeds,
        generate,
        &OPTIONS,
        expected,
        bundle,
        |case, verdict, coverage| reached(&case.dest, verdict, coverage),
    );
}

#[test]
fn known_delta_configs_get_the_verdict_their_check_gives() {
    // Every field the rules refuse at, which is every option but those no value of the right type breaks.
    let refusals = (OPTIONS.iter())
        .filter(|o| {
            !matches!(
                **o,
                "unityCatalog"
                    | "sortOrder"
                    | "compression"
                    | "autoCreate"
                    | "evolveSchema"
                    | "maintainTable"
                    | "sortedFileClusterBytes"
            )
        })
        .map(|o| format!("refused at {o}"));
    run(
        1..1_500,
        known,
        refusals.chain(KNOWN_VERDICTS.map(String::from)).collect(),
    );
}

#[test]
fn random_delta_configs_never_panic_and_every_refusal_names_a_field() {
    run(1..3_000, garbage, GARBAGE_VERDICTS.map(String::from).to_vec());
}
