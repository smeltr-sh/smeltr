//! `serde_json` stays off the hot path.
//!
//! A `serde_json::Value` tree allocates for every object, string and array it reads, and is thrown away after one
//! read. What reads or writes records, request bodies or captured rows does it with `format::json_scan` and
//! `format::json`. `serde_json` is for what runs once per poll, commit, connection or request to the leader: config,
//! the leader, its API, and the cloud services' own answers.
//!
//! A file under `src/` names `serde_json` only if `ALLOWED` lists it, by its path or a directory holding it, with the
//! reason. Comments, `#[cfg(test)]` items and the fuzzers (`fuzz*.rs`) are not read: tests check against
//! `serde_json` as an oracle.

use crate::source::files_naming;

/// The files that may name `serde_json`, by path from the checkout or a directory ending in `/`, each with its reason.
/// An entry nothing under it still needs fails the check, so the list only shrinks.
const ALLOWED: &[(&str, &str)] = &[
    // Once per request to the leader, poll, commit or connection.
    ("src/io/stored.rs", "a stored record, read once per request"),
    ("src/io/columns/stored.rs", "a stored record, read once per request"),
    (
        "src/io/receiver/saved.rs",
        "what a stopping receiver saves, read once at its next start",
    ),
    ("src/worker/capture/", "a captured row, at most a capture's bound"),
    ("src/bin/smeltr-demo/", "the demo's preview API, one request at a time"),
    ("src/config_file/", "config, read and written as it changes"),
    ("src/leader/", "the leader's state, store and sign-in"),
    ("src/heartbeat.rs", "one message per heartbeat"),
    ("src/releases.rs", "the release fixtures, a test-only module"),
    (
        "src/delta_read_back.rs",
        "the Delta fuzzer's reader, a test-only module",
    ),
    (
        "src/iceberg_read_back.rs",
        "the Iceberg fuzzers' reader, a test-only module",
    ),
    (
        "src/plan/dictionary.rs",
        "a sample's types, read when a pipeline compiles",
    ),
    (
        "src/plan/tree.rs",
        "a path's quoted keys, read when a pipeline compiles",
    ),
    (
        "src/io/columns.rs",
        "a stream's route condition, written once per onboarding proposal",
    ),
    (
        "src/worker/child.rs",
        "one frame per message between a worker and its child",
    ),
    ("src/worker/assigned.rs", "the progress ledger, one line per commit"),
    ("src/worker/enroll.rs", "messages to the leader"),
    ("src/worker/report.rs", "messages to the leader"),
    ("src/worker/supervisor.rs", "messages to the leader"),
    (
        "src/io/sort/curve.rs",
        "a file's sort columns, once per file, and a table's ranges, once a day",
    ),
    ("src/io/client_credentials.rs", "a token, once per expiry"),
    ("src/io/discovery.rs", "an OpenID provider's document, once per sign-in"),
    ("src/io/oauth.rs", "a token, once per expiry"),
    ("src/io/roles_anywhere.rs", "a Roles Anywhere session, once per expiry"),
    ("src/io/pubsub.rs", "Pub/Sub's API, once per poll and ack"),
    ("src/io/sqs.rs", "SQS's API, once per poll and ack"),
    ("src/io/storage_queue.rs", "a storage notification, once per object"),
    ("src/io/listing.rs", "an object's tag, once per object listed"),
    ("src/io/elastic_mapping.rs", "an index template, once per index"),
    (
        "src/io/elastic_templates.rs",
        "a data stream's templates, once per name",
    ),
    ("src/io/elastic_nodes.rs", "a cluster's node list, once per refresh"),
    (
        "src/io/sql_source.rs",
        "a stored position, read once as the source resumes",
    ),
    (
        "src/io/table_source.rs",
        "a table source's position, once per commit read",
    ),
    ("src/io/delta/", "the Delta log, once per commit"),
    ("src/io/iceberg/", "Iceberg's metadata, once per commit"),
    ("src/io/avro.rs", "a route's record as an Avro schema, once per schema"),
    ("src/io/avro/", "a schema registry's answers, once per schema"),
    ("src/schema/json_schema.rs", "a bundle's schema, once per load"),
    ("src/schema/csv.rs", "a file read as a schema, once per read"),
    ("src/schema/ecs.rs", "a file read as a schema, once per read"),
    ("src/schema/ocsf.rs", "a file read as a schema, once per read"),
    (
        "src/schema/standard.rs",
        "the OCSF release carried, parsed for each read of it",
    ),
    ("src/schema.rs", "a field's Elasticsearch mapping, once per load"),
];

#[test]
fn serde_json_stays_off_the_hot_path() {
    let mut naming_files = Vec::new();
    let mut found = Vec::new();
    for (shown, lines) in files_naming("serde_json") {
        if shown.rsplit('/').next().is_some_and(|n| n.starts_with("fuzz")) {
            continue;
        }
        if !ALLOWED.iter().any(|(allowed, _)| covers(allowed, &shown)) {
            found.extend(lines.iter().map(|n| format!("  {shown}:{n}")));
        }
        naming_files.push(shown);
    }
    assert!(
        found.is_empty(),
        "serde_json is named where records, request bodies or captured rows are read or written -- use \
         format::json_scan and format::json, or, for what runs once per poll, commit or request to the leader, \
         list the file in ALLOWED with its reason:\n{}",
        found.join("\n")
    );

    let stale: Vec<_> = (ALLOWED.iter())
        .filter(|(allowed, _)| !naming_files.iter().any(|f| covers(allowed, f)))
        .map(|(allowed, _)| format!("  {allowed}"))
        .collect();
    assert!(
        stale.is_empty(),
        "ALLOWED lists what no longer names serde_json -- take it off:\n{}",
        stale.join("\n")
    );
}

/// Whether `allowed`, a file or a directory ending in `/`, covers `file`.
fn covers(allowed: &str, file: &str) -> bool {
    match allowed.ends_with('/') {
        true => file.starts_with(allowed),
        false => file == allowed,
    }
}
