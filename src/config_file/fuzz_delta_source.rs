//! Random Delta source configs through the config loader.
//!
//! The fields that name the table and reach its storage are drawn, and held to their rules, by `fuzz_delta`, whose
//! destination has the same ones. What is here is the source's own: its fields, where it starts, and how it reads.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use super::fuzz_delta::{
    GARBAGE_VERDICTS, KNOWN_VERDICTS, PIECES, draw, garbage_table, https, known_table, reached, table_built,
};
use super::fuzz_loader::{self, Fuzzed, Pool, garbage_value, parse, random_text};
use crate::fuzz::Rng;
use crate::io::settings::{RewrittenFiles, SourceKind, StartPosition};

/// The source's id in every generated file.
const TABLE: &str = "table";

const FIELDS: Pool = &[
    (r#"[{"name": "host", "type": "str"}]"#, false),
    (
        r#"[{"name": "id", "type": "i64"}, {"name": "at", "type": "datetime"}, {"name": "total", "type": "f64"}]"#,
        false,
    ),
    (
        r#"[{"name": "body", "type": "variant"}, {"name": "tags", "type": "array<str>"}]"#,
        false,
    ),
    (r#"[]"#, true),
    (r#"[{"name": "", "type": "str"}]"#, true),
    (r#"[{"name": "host", "type": "text"}]"#, true),
    (
        r#"[{"name": "host", "type": "str"}, {"name": "host", "type": "i64"}]"#,
        true,
    ),
    (r#"[{"name": "__source", "type": "str"}]"#, true),
];

const STARTS: Pool = &[
    (r#"{"type": "earliest"}"#, false),
    (r#"{"type": "latest"}"#, false),
    (r#"{"type": "timestamp", "millis": 1766000000000}"#, false),
    (r#"{"type": "timestamp", "millis": -1}"#, false),
];

const REWRITTEN: Pool = &[(r#""read""#, false), (r#""skip""#, false)];

const POLLS: Pool = &[("1", false), ("60", false), ("86400", false), ("0", true)];

/// The source's own optional fields.
const OWN: [(&str, Pool); 3] = [
    ("start", STARTS),
    ("rewrittenFiles", REWRITTEN),
    ("pollIntervalSecs", POLLS),
];

/// Every option of a Delta source, by its name in the file.
const OPTIONS: [&str; 21] = [
    "location",
    "unityCatalog",
    "unityCatalog.workspace",
    "unityCatalog.table",
    "unityCatalog.clientId",
    "unityCatalog.clientSecret",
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
    "fields",
    "start",
    "rewrittenFiles",
    "pollIntervalSecs",
];

/// One generated source, and what the loader must make of it.
struct Case {
    source: Value,
    refused: Option<BTreeSet<&'static str>>,
}

impl Fuzzed for Case {
    const SECTION: &'static str = "sources";
    const ID: &'static str = TABLE;
    const NOUN: &'static str = "source";

    fn item(&self) -> &Value {
        &self.source
    }

    fn refused(&self) -> Option<&BTreeSet<&'static str>> {
        self.refused.as_ref()
    }

    /// What a worker's ingress is handed for the accepted source, held to the rules it was accepted under.
    fn built(&self, system: &super::LoadedSystem) -> Result<(), String> {
        let source = (system.topology.sources.iter())
            .find(|s| s.name == TABLE)
            .ok_or("the accepted source is not in the topology")?;
        let SourceKind::Delta(c) = &source.kind else {
            return Err(format!("built {:?}, not a Delta source", source.kind));
        };
        table_built(&self.source, &c.location, c.unity_catalog.as_ref(), &c.storage)?;
        let declared: Vec<_> = (self.source["fields"].as_array().into_iter().flatten())
            .map(|f| f["name"].as_str().unwrap_or_default())
            .collect();
        let built: Vec<_> = c.fields.iter().map(|(name, _)| name.as_str()).collect();
        if built.is_empty() || built != declared {
            return Err(format!("built the fields {built:?} of {declared:?}"));
        }
        let start = match self.source["start"]["type"].as_str() {
            Some("latest") => matches!(c.start, StartPosition::Latest),
            Some("timestamp") => !matches!(c.start, StartPosition::Earliest | StartPosition::Latest),
            _ => matches!(c.start, StartPosition::Earliest),
        };
        let skip = self.source["rewrittenFiles"] == "skip";
        if !start || matches!(c.rewritten_files, RewrittenFiles::Skip) != skip || c.poll_interval.is_zero() {
            return Err(format!("built {c:?}"));
        }
        system
            .compile_topology()
            .map_err(|e| format!("the accepted bundle does not compile: {e:?}"))?;
        Ok(())
    }
}

/// A source of known values, and the fields among them the loader must refuse.
fn known(rng: &mut Rng) -> Case {
    let mut source = json!({ "id": TABLE, "type": "delta" });
    let fields = source.as_object_mut().unwrap();
    let mut refused = BTreeSet::new();
    let clean = rng.chance(2);
    known_table(rng, clean, fields, &mut refused);
    // A certificate is presented only over TLS, and to either address.
    let tls = https(fields, "endpoint").unwrap_or(true) || https(fields, "authEndpoint").unwrap_or(false);
    if fields.contains_key("certificate") && !tls {
        refused.insert("endpoint");
    }
    let drawn = OWN.into_iter().filter(|_| rng.chance(2)).collect::<Vec<_>>();
    for (key, pool) in [("fields", FIELDS)].into_iter().chain(drawn) {
        let (v, bad) = draw(rng, clean, pool);
        fields.insert(key.into(), v);
        if bad {
            refused.insert(key);
        }
    }
    Case {
        source,
        refused: Some(refused),
    }
}

/// A source whose fields hold random text and values of any type.
fn garbage(rng: &mut Rng) -> Case {
    let mut source = json!({ "id": TABLE, "type": "delta" });
    let fields = source.as_object_mut().unwrap();
    let density = 1 + rng.below(6);
    garbage_table(rng, density, fields, &OWN);
    let declared = match rng.chance(density) {
        true => (0..rng.below(4))
            .map(|_| json!({ "name": random_text(rng, PIECES), "type": garbage_value(rng, PIECES, TYPES, 2) }))
            .collect(),
        false => parse(rng.pick(FIELDS).0),
    };
    fields.insert("fields".into(), declared);
    Case { source, refused: None }
}

const TYPES: Pool = &[(r#""str""#, false), (r#""i64""#, false), (r#""array<f64>""#, false)];

fn run(seeds: std::ops::Range<u64>, generate: fn(&mut Rng) -> Case, expected: Vec<String>) {
    let bundle = |case: &Case| {
        let mut file = parse(super::test_fixtures::example_json());
        file["sources"].as_array_mut().unwrap().push(case.source.clone());
        file.to_string()
    };
    fuzz_loader::run(
        seeds,
        generate,
        &OPTIONS,
        expected,
        bundle,
        |case, verdict, coverage| reached(&case.source, verdict, coverage),
    );
}

#[test]
fn known_delta_sources_get_the_verdict_their_check_gives() {
    // Every field the rules refuse at, which is every option but those no value of the right type breaks.
    let refusals = (OPTIONS.iter())
        .filter(|o| !matches!(**o, "unityCatalog" | "start" | "rewrittenFiles"))
        .map(|o| format!("refused at {o}"));
    run(
        1..1_500,
        known,
        refusals.chain(KNOWN_VERDICTS.map(String::from)).collect(),
    );
}

#[test]
fn random_delta_sources_never_panic_and_every_refusal_names_a_field() {
    run(1..3_000, garbage, GARBAGE_VERDICTS.map(String::from).to_vec());
}
