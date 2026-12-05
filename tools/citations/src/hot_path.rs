//! `serde_json` stays off the hot path.
//!
//! A `serde_json::Value` tree allocates for every object, string and array it reads, and is thrown away after one
//! read. What reads or writes records, request bodies or captured rows does it with `format::json_scan` and
//! `format::json`. `serde_json` is for what runs once per poll, commit, connection or request to the leader: config,
//! the leader, its API, and the cloud services' own answers.
//!
//! A file under `src/` names `serde_json` only if `ALLOWED` lists it, by its path or a directory holding it, with the
//! reason. Comments, `#[cfg(test)]` items and the files of `#[cfg(test)]` modules, such as the fuzzers, are not read:
//! tests check against `serde_json` as an oracle.

use std::fs;

use crate::{collect, repository};

/// The files that may name `serde_json`, by path from the checkout or a directory ending in `/`, each with its reason.
/// An entry nothing under it still needs fails the check, so the list only shrinks.
const ALLOWED: &[(&str, &str)] = &[
    // Once per request to the leader, poll, commit or connection.
    ("src/io/stored.rs", "a stored record, read once per request"),
    ("src/io/columns/stored.rs", "a stored record, read once per request"),
    ("src/worker/capture/", "a captured row, at most a capture's bound"),
    ("src/bin/smeltr/", "the leader's API, one request at a time"),
    ("src/bin/smeltr-demo/", "the demo's preview API, one request at a time"),
    ("src/config_file/", "config, read and written as it changes"),
    ("src/leader/", "the leader's state, store and sign-in"),
    ("src/heartbeat.rs", "one message per heartbeat"),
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
    ("src/worker/held.rs", "the progress ledger, one line per commit"),
    ("src/worker/enroll.rs", "messages to the leader"),
    ("src/worker/report.rs", "messages to the leader"),
    ("src/worker/supervisor.rs", "messages to the leader"),
    ("src/io/client_credentials.rs", "a token, once per expiry"),
    ("src/io/discovery.rs", "an OpenID provider's document, once per sign-in"),
    ("src/io/oauth.rs", "a token, once per expiry"),
    ("src/io/pubsub.rs", "Pub/Sub's API, once per poll and ack"),
    ("src/io/sqs.rs", "SQS's API, once per poll and ack"),
    ("src/io/storage_queue.rs", "a storage notification, once per object"),
    ("src/io/listing.rs", "an object's tag, once per object listed"),
    ("src/io/elastic_mapping.rs", "an index template, once per index"),
    ("src/io/elastic_nodes.rs", "a cluster's node list, once per refresh"),
    (
        "src/io/sql_source.rs",
        "a stored position, read once as the source resumes",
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

/// A `#[cfg(test)]` module declared in a file of its own.
#[derive(Debug, PartialEq)]
struct TestModule<'a> {
    name: &'a str,
    /// Its `#[path]`, when it has one.
    path: Option<&'a str>,
}

/// The lines of `text` that name `serde_json`, 1-based, outside comments and `#[cfg(test)]` items, and the
/// `#[cfg(test)]` modules it declares in files of their own. An item ends at the first line that closes a brace at its
/// attribute's indent, as rustfmt writes it.
fn naming(text: &str) -> (Vec<usize>, Vec<TestModule<'_>>) {
    let lines: Vec<&str> = text.lines().collect();
    let mut found = Vec::new();
    let mut test_modules = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if line.trim() == "#[cfg(test)]" {
            let indent = &line[..line.len() - line.trim_start().len()];
            let mut j = i + 1;
            while lines.get(j).is_some_and(|l| l.trim_start().starts_with("#[")) {
                j += 1;
            }
            if let Some(name) = lines.get(j).and_then(|l| file_module(l)) {
                let path = lines[i + 1..j].iter().find_map(|l| {
                    let path = l.trim().strip_prefix("#[path = \"")?;
                    path.strip_suffix("\"]")
                });
                test_modules.push(TestModule { name, path });
            } else if lines.get(j).is_some_and(|l| !l.trim_end().ends_with(';')) {
                let close = format!("{indent}}}");
                while lines.get(j).is_some_and(|l| !l.starts_with(&close)) {
                    j += 1;
                }
            }
            i = j + 1;
            continue;
        }
        if code(line).contains("serde_json") {
            found.push(i + 1);
        }
        i += 1;
    }
    (found, test_modules)
}

/// The name of the module `line` declares in a file of its own, as `mod name;`.
fn file_module(line: &str) -> Option<&str> {
    let declared = line.trim().strip_suffix(';')?;
    let declared = (declared.strip_prefix("pub(crate) "))
        .or_else(|| declared.strip_prefix("pub "))
        .unwrap_or(declared);
    declared.strip_prefix("mod ")
}

/// The files and directories, as `covers` takes them, of the module `file` declares as `module`. Without a `#[path]`
/// they are in the directory holding `file` for a crate root or a `mod.rs`, otherwise in the directory named like
/// `file` without its `.rs`. A `#[path]` is from the directory holding `file`.
fn module_files(file: &str, module: &TestModule) -> Vec<String> {
    let (dir, name) = file.rsplit_once('/').unwrap_or(("", file));
    if let Some(path) = module.path {
        let mut parts: Vec<&str> = dir.split('/').collect();
        for part in path.split('/') {
            match part {
                ".." => _ = parts.pop(),
                "." => {}
                part => parts.push(part),
            }
        }
        return vec![parts.join("/")];
    }
    let dir = match name {
        "lib.rs" | "main.rs" | "mod.rs" => format!("{dir}/"),
        _ => format!("{dir}/{}/", name.trim_end_matches(".rs")),
    };
    vec![format!("{dir}{}.rs", module.name), format!("{dir}{}/", module.name)]
}

#[test]
fn serde_json_stays_off_the_hot_path() {
    let root = &repository();
    let mut files = Vec::new();
    collect(&root.join("src"), &["rs"], &mut files);
    let mut read = Vec::new();
    let mut test_only = Vec::new();
    for path in &files {
        let shown = path
            .strip_prefix(root)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let Ok(text) = fs::read_to_string(path) else { continue };
        let (lines, test_modules) = naming(&text);
        for module in &test_modules {
            test_only.extend(module_files(&shown, module));
        }
        read.push((shown, lines));
    }
    let mut naming_files = Vec::new();
    let mut found = Vec::new();
    for (shown, lines) in read {
        if lines.is_empty() || test_only.iter().any(|t| covers(t, &shown)) {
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

/// `line` up to its comment: the first `//` outside a string.
fn code(line: &str) -> &str {
    let mut quoted = false;
    let bytes = line.as_bytes();
    for (i, b) in bytes.iter().enumerate() {
        match b {
            b'"' if i == 0 || bytes[i - 1] != b'\\' => quoted = !quoted,
            b'/' if !quoted && bytes.get(i + 1) == Some(&b'/') => return &line[..i],
            _ => {}
        }
    }
    line
}

/// Whether `allowed`, a file or a directory ending in `/`, covers `file`.
fn covers(allowed: &str, file: &str) -> bool {
    match allowed.ends_with('/') {
        true => file.starts_with(allowed),
        false => file == allowed,
    }
}

#[test]
fn a_test_item_and_a_comment_name_nothing() {
    let text = "use serde_json::Value;\n// serde_json\n#[cfg(test)]\nuse serde_json::json;\n#[cfg(test)]\n\
                mod tests {\n    use serde_json::json;\n}\nfn f() {\n    #[cfg(test)]\n    #[allow(unused)]\n    \
                fn g() {\n        serde_json::json!({});\n    }\n    serde_json::to_string(&1);\n}\n";
    assert_eq!(naming(text).0, [1, 15]);
    let text = "#[cfg(test)]\nconst X: u8 = {\n    1\n};\nfn f() { serde_json::to_string(&1); }\n\
                let u = \"http://x\"; serde_json::to_string(&u);\n";
    assert_eq!(naming(text).0, [5, 6]);
    let text = "#[cfg(test)]\nfn h(\n    a: u8,\n) -> u8 {\n    serde_json::json!(a);\n}\nserde_json::json!(1);\n";
    assert_eq!(naming(text).0, [7]);
}

#[test]
fn a_test_module_in_a_file_of_its_own_is_not_read() {
    let text = "#[cfg(test)]\nmod fuzz;\n#[cfg(test)]\n#[doc(hidden)]\npub(crate) mod helpers;\nmod live;\n\
                #[cfg(test)]\nmod tests {\n    use super::*;\n}\n";
    let (found, modules) = naming(text);
    assert!(found.is_empty());
    assert_eq!(modules.iter().map(|m| m.name).collect::<Vec<_>>(), ["fuzz", "helpers"]);
    let named = |name| TestModule { name, path: None };
    assert_eq!(module_files("src/lib.rs", &named("fuzz")), ["src/fuzz.rs", "src/fuzz/"]);
    assert_eq!(
        module_files("src/config_file/mod.rs", &named("fuzz_delta")),
        ["src/config_file/fuzz_delta.rs", "src/config_file/fuzz_delta/"]
    );
    assert_eq!(
        module_files("src/io/logs.rs", &named("fuzz")),
        ["src/io/logs/fuzz.rs", "src/io/logs/fuzz/"]
    );
    let text = "#[cfg(test)]\n#[path = \"../../fuzz.rs\"]\nmod fuzz;\n";
    let modules = naming(text).1;
    assert_eq!(
        modules,
        [TestModule {
            name: "fuzz",
            path: Some("../../fuzz.rs")
        }]
    );
    assert_eq!(module_files("src/bin/smeltr/main.rs", &modules[0]), ["src/fuzz.rs"]);
    let beside = TestModule {
        name: "fuzz",
        path: Some("fuzz.rs"),
    };
    assert_eq!(module_files("src/io/delta/table.rs", &beside), ["src/io/delta/fuzz.rs"]);
}
