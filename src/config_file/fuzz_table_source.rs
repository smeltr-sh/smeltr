//! Random table source configs through the config loader, of each table format.
//!
//! The fields that name the table and reach its storage are drawn, and held to their rules, by the fuzzer of the
//! format's destination, which has the same ones. What is here is the source's own: its fields, where it starts, and
//! how it reads.

use std::collections::BTreeSet;
use std::ops::Range;

use serde_json::{Map, Value, json};

use super::fuzz_delta::{draw, https};
use super::fuzz_loader::{self, Fuzzed, Pool, Verdict, garbage_value, parse, random_text};
use super::{fuzz_delta, fuzz_iceberg};

use crate::fuzz::{Coverage, Rng};
use crate::io::settings::{RewrittenFiles, SourceKind, StartPosition, TableSourceConfig};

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

/// Sets random values of a table's fields, and of the ones given with their pools, the more of them the lower the
/// density.
type Garbage = fn(&mut Rng, usize, &mut Map<String, Value>, &[(&'static str, Pool)]);

/// A table format: how its fuzzer draws and checks the fields that say where a table is.
struct Format {
    /// The source's `type`.
    kind: &'static str,
    /// Its options that say where the table is, by their names in the file.
    options: &'static [&'static str],
    /// Whether any address the table is reached at negotiates TLS, and where a certificate is refused when none does.
    over_tls: fn(&Map<String, Value>) -> bool,
    certificate_at: &'static str,
    known: fn(&mut Rng, bool, &mut Map<String, Value>, &mut BTreeSet<&'static str>),
    garbage: Garbage,
    pieces: &'static [&'static str],
    reached: fn(&Value, Verdict, &mut Coverage),
    known_verdicts: &'static [&'static str],
    garbage_verdicts: &'static [&'static str],
}

const DELTA: Format = Format {
    kind: "delta",
    options: &[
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
    ],
    // With no endpoint of its own it is reached at the cloud's, over TLS.
    over_tls: |fields| https(fields, "endpoint").unwrap_or(true) || https(fields, "authEndpoint") == Some(true),
    certificate_at: "endpoint",
    known: fuzz_delta::known_table,
    garbage: fuzz_delta::garbage_table,
    pieces: fuzz_delta::PIECES,
    reached: fuzz_delta::reached,
    known_verdicts: &fuzz_delta::KNOWN_VERDICTS,
    garbage_verdicts: &fuzz_delta::GARBAGE_VERDICTS,
};

const ICEBERG: Format = Format {
    kind: "iceberg",
    options: &[
        "catalog",
        "warehouse",
        "namespace",
        "table",
        "token",
        "clientId",
        "clientSecret",
        "tokenUrl",
        "scope",
        "signingName",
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
    ],
    // Its storage, when any of it is named, is as a Delta table's.
    over_tls: |fields| {
        let storage = [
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
        ];
        let named = |address: &&str| https(fields, address) == Some(true);
        ["catalog", "tokenUrl"].iter().any(named)
            || storage.iter().any(|field| fields.contains_key(*field)) && (DELTA.over_tls)(fields)
    },
    certificate_at: "catalog",
    known: fuzz_iceberg::known_table,
    garbage: fuzz_iceberg::garbage_table,
    pieces: fuzz_iceberg::PIECES,
    reached: fuzz_iceberg::reached,
    known_verdicts: &fuzz_iceberg::KNOWN_VERDICTS,
    garbage_verdicts: &fuzz_iceberg::GARBAGE_VERDICTS,
};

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
        match &source.kind {
            SourceKind::Delta(c) => {
                let table = &c.table;
                fuzz_delta::table_built(
                    &self.source,
                    &table.location,
                    table.unity_catalog.as_ref(),
                    &table.storage,
                )?;
                self.read(c)?;
            }
            SourceKind::Iceberg(c) => {
                fuzz_iceberg::table_built(&self.source, &c.table)?;
                self.read(c)?;
            }
            other => return Err(format!("built {other:?}, not a table source")),
        }
        system
            .compile_topology()
            .map_err(|e| format!("the accepted bundle does not compile: {e:?}"))?;
        Ok(())
    }
}

impl Case {
    /// Checks what the loader built of how the source reads its table.
    fn read<T: std::fmt::Debug>(&self, c: &TableSourceConfig<T>) -> Result<(), String> {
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
        Ok(())
    }
}

/// A source of known values, and the fields among them the loader must refuse.
fn known(format: &Format, rng: &mut Rng) -> Case {
    let mut source = json!({ "id": TABLE, "type": format.kind });
    let fields = source.as_object_mut().unwrap();
    let mut refused = BTreeSet::new();
    let clean = rng.chance(2);
    (format.known)(rng, clean, fields, &mut refused);
    // A certificate is presented only over TLS.
    if fields.contains_key("certificate") && !(format.over_tls)(fields) {
        refused.insert(format.certificate_at);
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
fn garbage(format: &Format, rng: &mut Rng) -> Case {
    let mut source = json!({ "id": TABLE, "type": format.kind });
    let fields = source.as_object_mut().unwrap();
    let density = 1 + rng.below(6);
    (format.garbage)(rng, density, fields, &OWN);
    let declared = match rng.chance(density) {
        true => (0..rng.below(4))
            .map(|_| json!({ "name": random_text(rng, format.pieces), "type": garbage_value(rng, format.pieces, TYPES, 2) }))
            .collect(),
        false => parse(rng.pick(FIELDS).0),
    };
    fields.insert("fields".into(), declared);
    Case { source, refused: None }
}

const TYPES: Pool = &[(r#""str""#, false), (r#""i64""#, false), (r#""array<f64>""#, false)];

/// Runs `generate` over `seeds` in `format`, and checks that its every option, `verdicts` and `refusals` were reached.
fn run(
    format: &Format,
    seeds: Range<u64>,
    generate: fn(&Format, &mut Rng) -> Case,
    refused: &[&str],
    verdicts: &[&str],
) {
    let bundle = |case: &Case| {
        let mut file = parse(super::test_fixtures::example_json());
        file["sources"].as_array_mut().unwrap().push(case.source.clone());
        file.to_string()
    };
    let expected = (refused.iter().map(|o| format!("refused at {o}")))
        .chain(verdicts.iter().map(|v| v.to_string()))
        .collect();
    fuzz_loader::run(
        seeds,
        |rng: &mut Rng| generate(format, rng),
        &options(format),
        expected,
        bundle,
        |case, verdict, coverage| (format.reached)(&case.source, verdict, coverage),
    );
}

/// Every option of a source of `format`, by its name in the file.
fn options(format: &Format) -> Vec<&'static str> {
    let own = ["certificate", "fields", "start", "rewrittenFiles", "pollIntervalSecs"];
    format.options.iter().copied().chain(own).collect()
}

fn known_sources_get_the_verdict_their_check_gives(format: &Format) {
    // Every field the rules refuse at, which is every option but those no value of the right type breaks.
    let refused: Vec<_> = (options(format).into_iter())
        .filter(|o| !matches!(*o, "unityCatalog" | "start" | "rewrittenFiles"))
        .collect();
    run(format, 1..1_500, known, &refused, format.known_verdicts);
}

#[test]
fn known_delta_sources_get_the_verdict_their_check_gives() {
    known_sources_get_the_verdict_their_check_gives(&DELTA);
}

#[test]
fn known_iceberg_sources_get_the_verdict_their_check_gives() {
    known_sources_get_the_verdict_their_check_gives(&ICEBERG);
}

#[test]
fn random_delta_sources_never_panic_and_every_refusal_names_a_field() {
    run(&DELTA, 1..3_000, garbage, &[], DELTA.garbage_verdicts);
}

#[test]
fn random_iceberg_sources_never_panic_and_every_refusal_names_a_field() {
    run(&ICEBERG, 1..3_000, garbage, &[], ICEBERG.garbage_verdicts);
}
