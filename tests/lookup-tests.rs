//! End-to-end tests for the Lookup function: a real compiled pipeline,
//! `_raw`/`__source.offset`/an Eval-derived field as the join key, a real lookup
//! file on disk, output columns out. Mirrors `grok-parser-tests.rs`'s
//! shape; see `lookup.rs`'s own unit tests for the lower-level coverage
//! (file/table parsing, match-kind/multiplicity semantics, stringification
//! of non-`Str` keys) this builds on.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

use smeltr::core::batch::Batch;

use smeltr::core::column::Column;
use smeltr::core::error::ExceptionKind;
use smeltr::plan::compile::{Plan, compile};
use smeltr::plan::config::{
    CompileError, FunctionKind, LookupAt, LookupFile, LookupSource, LookupStep, LookupTable, MatchKind, Multiplicity,
    PipelineConfig, Step,
};

use smeltr::plan::fields::SourceMeta;

use crate::harness;
use harness::*;

/// `status` is `__source.offset`; its `status_text` is the `message` the table `codes` has for it as `code`.
const STATUS_TEXT: &str = r#"status = __source.offset; Object.assign($, lookup("codes", status, {column: "code", fields: {status_text: "message"}}));"#;

/// The harness's pipeline, with `tables` as the bundle's lookup tables.
fn pipeline_with(body: Vec<Step>, tables: &[(&str, LookupSource)]) -> PipelineConfig {
    PipelineConfig {
        lookup_tables: tables
            .iter()
            .map(|(id, source)| {
                let table = LookupTable {
                    source: source.clone(),
                    fields: Vec::new(),
                };
                (id.to_string(), Ok(table))
            })
            .collect::<HashMap<_, _>>(),
        ..pipeline(body)
    }
}

/// `harness::compile_ok`, with `tables` as the bundle's lookup tables.
fn compile_ok_with(body: Vec<Step>, tables: &[(&str, LookupSource)]) -> Plan {
    compile(&pipeline_with(body, tables), &SourceMeta::KAFKA).unwrap_or_else(|e| panic!("compile failed: {e}"))
}

/// `harness::compile_err`, with `tables` as the bundle's lookup tables.
fn compile_err_with(body: Vec<Step>, tables: &[(&str, LookupSource)]) -> CompileError {
    compile(&pipeline_with(body, tables), &SourceMeta::KAFKA).expect_err("expected a compile error")
}

/// A comma-delimited CSV table read from `path`.
fn csv(path: &str) -> LookupSource {
    LookupSource::Csv {
        file: LookupFile {
            text: path.to_string(),
            at: LookupAt::Path(path.into()),
        },
        delimiter: b',',
    }
}

/// An MMDB table read from `path`.
fn mmdb(path: &str) -> LookupSource {
    LookupSource::Mmdb {
        file: LookupFile {
            text: path.to_string(),
            at: LookupAt::Path(path.into()),
        },
    }
}

/// A table authored in the config.
fn inline(headers: &[&str], rows: &[&[&str]]) -> LookupSource {
    LookupSource::Inline {
        headers: headers.iter().map(|h| h.to_string()).collect(),
        rows: rows.iter().map(|r| r.iter().map(|c| c.to_string()).collect()).collect(),
    }
}

/// A real lookup file on disk -- `contents` written verbatim (a header row
/// plus data rows, `lookup::load_csv`'s own requirement), a unique path
/// per call so parallel tests don't collide. Callers are responsible for
/// cleanup (`std::fs::remove_file`); left in place on an assertion panic
/// is harmless (a stray temp file), not a correctness issue.
fn temp_lookup_file(contents: &str) -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("smeltr-lookup-integration-{}-{n}.csv", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    path.to_str().unwrap().to_string()
}

/// The rows `plan` makes of Kafka records whose `_raw` is empty, at each of `statuses` as `__source.offset`.
fn run_statuses(env: &mut Env, plan: &Plan, statuses: &[i64]) -> Vec<serde_json::Value> {
    let rows = env.run_seeded(plan, statuses.len(), |env, batch| {
        seed_offset(env, batch, statuses);
        seed_raw_empty(env, batch, statuses.len());
    });
    rows.iter().map(|row| parsed(row)).collect()
}

// ---------------------------------------------------------------------------

#[test]
fn a_matching_key_resolves_to_its_table_value() {
    let path = temp_lookup_file("code,message\n200,ok\n404,not found\n500,server error\n");
    let plan = compile_ok_with(vec![code(0, STATUS_TEXT)], &[("codes", csv(&path))]);
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[200, 404]);
    assert_eq!(rows[0], parsed(br#"{"_raw":"","status":200,"status_text":"ok"}"#));
    assert_eq!(
        rows[1],
        parsed(br#"{"_raw":"","status":404,"status_text":"not found"}"#)
    );
    std::fs::remove_file(path).unwrap();
}

/// A key computed by arithmetic is a `number`, and a number is a key.
#[test]
fn a_computed_number_is_a_lookup_key() {
    let path = temp_lookup_file("code,message\n200,ok\n404,not found\n");
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"status = __source.offset + 0; Object.assign($, lookup("codes", status, {column: "code", fields: {status_text: "message"}}));"#,
        )],
        &[("codes", csv(&path))],
    );
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[200, 404]);
    assert_eq!(rows[0], parsed(br#"{"_raw":"","status":200,"status_text":"ok"}"#));
    assert_eq!(
        rows[1],
        parsed(br#"{"_raw":"","status":404,"status_text":"not found"}"#)
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_miss_with_no_default_is_null_not_a_failure() {
    let path = temp_lookup_file("code,message\n200,ok\n");
    let plan = compile_ok_with(vec![code(0, STATUS_TEXT)], &[("codes", csv(&path))]);
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[999]);
    assert_eq!(rows[0], parsed(br#"{"_raw":"","status":999}"#));
    assert!(
        env.errors.entries().is_empty(),
        "a miss is unremarkable, not an exception"
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_miss_with_a_default_uses_it() {
    let path = temp_lookup_file("code,message\n200,ok\n");
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"status = __source.offset; Object.assign($, lookup("codes", status, {column: "code", fields: {status_text: ["message", "unknown"]}}));"#,
        )],
        &[("codes", csv(&path))],
    );
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[999]);
    assert_eq!(rows[0], parsed(br#"{"_raw":"","status":999,"status_text":"unknown"}"#));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_quoted_lookup_value_can_contain_the_delimiter() {
    let path = temp_lookup_file("code,message\n200,\"ok, all good\"\n");
    let plan = compile_ok_with(vec![code(0, STATUS_TEXT)], &[("codes", csv(&path))]);
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[200]);
    assert_eq!(
        rows[0],
        parsed(br#"{"_raw":"","status":200,"status_text":"ok, all good"}"#)
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn chaining_two_lookups_works_like_any_other_field_reference() {
    let severity_path = temp_lookup_file("message,level\nok,low\nnot found,high\n");
    let text_path = temp_lookup_file("code,message\n200,ok\n404,not found\n");
    let plan = compile_ok_with(
        vec![code(
            0,
            &(STATUS_TEXT.to_owned()
                + r#" status_text: str = status_text as str; Object.assign($, lookup("severities", status_text, {column: "message", fields: {severity: "level"}}));"#),
        )],
        &[("codes", csv(&text_path)), ("severities", csv(&severity_path))],
    );
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[404]);
    // Live fields serialize alphabetically (`plan::output::run_to_json`'s
    // own convention, unrelated to declaration order): severity < status <
    // status_text.
    assert_eq!(
        rows[0],
        parsed(br#"{"_raw":"","severity":"high","status":404,"status_text":"not found"}"#)
    );
    std::fs::remove_file(severity_path).unwrap();
    std::fs::remove_file(text_path).unwrap();
}

#[test]
fn multiple_outputs_land_in_their_own_fields() {
    let path = temp_lookup_file("ip,city,country\n10.0.0.1,Springfield,US\n");
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"client_ip = "10.0.0.1"; geo = lookup("geo", client_ip, {column: "ip", fields: {city: "city", country: "country"}});"#,
        )],
        &[("geo", csv(&path))],
    );
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &[""]);
    assert_eq!(
        rows[0],
        parsed(br#"{"_raw":"","client_ip":"10.0.0.1","geo":{"city":"Springfield","country":"US"}}"#)
    );
    std::fs::remove_file(path).unwrap();
}

/// A Lookup step and the same lookup written as code give the same records.
#[test]
fn a_lookup_step_and_its_code_agree() {
    let users = [("users", inline(&["id", "name", "team"], &[&["1", "ann", "red"]]))];
    let lookup = FunctionKind::Lookup(LookupStep {
        input: "_raw".into(),
        into: "$".into(),
        table: "users".into(),
        match_kind: MatchKind::Exact,
        multiplicity: Multiplicity::Best,
        key_column: "id".into(),
        outputs: vec!["name".into(), "team".into()],
    });
    let written = r#"Object.assign($, lookup("users", _raw, {column: "id", fields: {name: "name", team: "team"}}));"#;
    let rows = |step| Env::new().run_raw(&compile_ok_with(vec![step], &users), &["1", "2"]);
    let got = rows(func(0, lookup));
    assert_eq!(got[0]["name"], "ann", "{}", got[0]);
    assert_eq!(got, rows(code(0, written)));
}

/// A Lookup step's output may lie under an object a parser closed, as an Eval's write there may.
#[test]
fn a_lookup_step_writes_under_a_closed_object() {
    let path = temp_lookup_file("ip,country\n10.0.0.1,US\n");
    let lookup = func(
        1,
        FunctionKind::Lookup(LookupStep {
            input: "destination.ip".into(),
            into: "destination.geo".into(),
            table: "geo".into(),
            match_kind: MatchKind::Exact,
            multiplicity: Multiplicity::Best,
            key_column: "ip".into(),
            outputs: vec!["country".into()],
        }),
    );
    let plan = compile_ok_with(
        vec![code(0, r#"destination: {ip: str} = {ip: "10.0.0.1"};"#), lookup],
        &[("geo", csv(&path))],
    );
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &[""]);
    assert_eq!(rows[0]["destination"]["geo"]["country"], "US", "{}", rows[0]);
    std::fs::remove_file(path).unwrap();
}

/// A Lookup step writes an MMDB path at that path under `into`, each key an object.
#[test]
fn a_lookup_step_writes_an_mmdb_path_nested() {
    let lookup = func(
        1,
        FunctionKind::Lookup(LookupStep {
            input: "ip".into(),
            into: "geo".into(),
            table: "geo".into(),
            match_kind: MatchKind::Cidr,
            multiplicity: Multiplicity::Best,
            key_column: String::new(),
            outputs: vec!["city.names.en".into()],
        }),
    );
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/lookup/test-data/test-city.mmdb");
    let plan = compile_ok_with(vec![code(0, r#"ip = "10.1.5.5";"#), lookup], &[("geo", mmdb(path))]);
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &[""]);
    assert_eq!(rows[0]["geo"]["city"]["names"]["en"], "Springfield", "{}", rows[0]);
}

#[test]
fn a_missing_lookup_file_is_a_compile_error() {
    let err = compile_err_with(
        vec![code(
            0,
            r#"Object.assign($, lookup("codes", __source.offset, {column: "code", fields: {out: "message"}}));"#,
        )],
        &[("codes", csv("/does/not/exist/smeltr-lookup.csv"))],
    );
    assert!(err.message.contains("lookup: "), "{err:?}");

    let err = compile_err_with(
        vec![code(
            0,
            r#"Object.assign($, lookup("geo", "10.1.5.5", {match: "cidr", fields: {out: "city"}}));"#,
        )],
        &[("geo", mmdb("/does/not/exist/smeltr-lookup.mmdb"))],
    );
    assert!(err.message.contains("lookup: "), "{err:?}");
}

#[test]
fn a_malformed_lookup_file_is_a_compile_error() {
    let path = temp_lookup_file("only-one-header\nonly-one-field-here\n");
    compile_err_with(
        vec![code(
            0,
            r#"Object.assign($, lookup("t", __source.offset, {column: "only-one-header", fields: {out: "nosuch"}}));"#,
        )],
        &[("t", csv(&path))],
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn an_unbound_input_field_is_a_compile_error() {
    let path = temp_lookup_file("a,b\n1,2\n");
    compile_err_with(
        vec![code(
            0,
            r#"Object.assign($, lookup("t", no_such_field, {column: "a", fields: {out: "b"}}));"#,
        )],
        &[("t", csv(&path))],
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn an_unknown_output_column_is_a_compile_error() {
    let path = temp_lookup_file("a,b\n1,2\n");
    compile_err_with(
        vec![code(
            0,
            r#"Object.assign($, lookup("t", __source.offset, {column: "a", fields: {out: "no_such_column"}}));"#,
        )],
        &[("t", csv(&path))],
    );
    std::fs::remove_file(path).unwrap();
}

// -- typed outputs -----------------------------------------------------------

/// A key under a variant is a variant. A lookup reads its key, so a variant one is refused with the typed assignment
/// to add; given a type, it matches. A `null` key belongs to every type: it compiles and misses on every row. `m` is
/// the variant an open `{...}` holds under a key only the row knows.
#[test]
fn a_variant_key_is_refused_until_it_is_given_a_type() {
    let json = || code(0, "pairs: array<{key: str, value: str}>; Object.assign($, json(_raw));");
    let table = |id| {
        code(
            id,
            r#"Object.assign($, lookup("hosts", ip, {column: "ip", first: true, fields: {name: "name"}}));"#,
        )
    };
    let hosts = [("hosts", inline(&["ip", "name"], &[&["10.0.0.1", "gw"]]))];
    let build = || {
        code(
            1,
            "let w: {...} = {}; let k = \"v\"; w[k] = fromEntries(pairs); m = w.v; ip = m.ip;",
        )
    };

    let err = compile_err_with(vec![json(), build(), table(2)], &hosts);
    assert!(
        err.to_string().contains("lookup input `ip` is a variant") && err.to_string().contains("`ip: str = ip;`"),
        "{err:?}"
    );

    let plan = compile_ok_with(vec![json(), build(), code(2, "ip: str = ip;"), table(3)], &hosts);
    let mut env = Env::new();
    let rows = env.run_raw(
        &plan,
        &[
            r#"{"pairs":[{"key":"ip","value":"10.0.0.1"}]}"#,
            r#"{"pairs":[{"key":"ip","value":"10.0.0.2"}]}"#,
        ],
    );
    assert_eq!(rows[0]["name"], "gw", "{}", rows[0]);
    assert!(rows[1].get("name").is_none(), "{}", rows[1]);

    let plan = compile_ok_with(vec![code(0, "ip: str = null;"), table(1)], &hosts);
    let rows = env.run_raw(&plan, &[""]);
    assert!(rows[0].get("name").is_none(), "{}", rows[0]);
}

#[test]
fn a_typed_output_lands_as_its_type_and_a_miss_default_does_too() {
    let apps = inline(
        &["name", "risk", "sanctioned", "weight", "seen"],
        &[&["ssl", "4", "true", "0.5", "2026-03-01T00:00:00Z"]],
    );
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"app = __source.offset == 0 ? "ssl" : "nothing";
            Object.assign($, lookup("apps", app, {column: "name", first: true,
                fields: {risk: ["risk", "0"], ok: "sanctioned", w: "weight", seen: "seen", matched: "name"}}) as {risk: i64, ok: bool, w: f64, seen: datetime, matched: str, ...});
            next = risk + 1;"#,
        )],
        &[("apps", apps)],
    );
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[0, 1]);
    assert_eq!(rows[0]["risk"], 4, "{}", rows[0]);
    assert_eq!(rows[0]["next"], 5, "an i64 output adds like one");
    assert_eq!(rows[0]["ok"], true);
    assert_eq!(rows[0]["w"], 0.5);
    assert_eq!(rows[0]["seen"], "2026-03-01T00:00:00.000000Z");
    assert_eq!(rows[0]["matched"], "ssl", "the key column is an output like any other");
    assert_eq!(rows[1]["risk"], 0, "the default is typed too: {}", rows[1]);
    assert_eq!(rows[1]["next"], 1);
    assert!(rows[1].get("ok").is_none(), "a miss with no default is null");
    assert!(env.errors.entries().is_empty(), "{:?}", env.errors.entries());
}

#[test]
fn every_match_under_all_is_typed() {
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"k = "a"; Object.assign($, lookup("t", k, {column: "k", all: true, fields: {ns: "n"}}) as {ns: array<i64>, ...});"#,
        )],
        &[("t", inline(&["k", "n"], &[&["a", "1"], &["a", "2"], &["b", "3"]]))],
    );
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &[""]);
    assert_eq!(rows[0]["ns"], serde_json::json!([1, 2]), "{}", rows[0]);
}

/// An i64 output reads a cell, a default and an MMDB value as `lookup::fits` checked them: a whole number fits
/// however it is rendered, and a fraction does not.
#[test]
fn an_i64_output_takes_a_whole_number_as_it_was_checked() {
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"k = __source.offset == 2 ? "z" : __source.offset == 0 ? "a" : "b"; Object.assign($, lookup("t", k, {column: "k", first: true, fields: {n: ["n", "4.0"]}}) as {n: i64, ...});"#,
        )],
        &[("t", inline(&["k", "n"], &[&["a", "2.0"], &["b", "3.0"]]))],
    );
    let mut env = Env::new();
    let rows = run_statuses(&mut env, &plan, &[0, 1, 2]);
    let ns: Vec<_> = rows.iter().map(|r| r["n"].clone()).collect();
    assert_eq!(ns, [2, 3, 4], "{rows:?}");
    assert!(env.errors.entries().is_empty(), "{:?}", env.errors.entries());

    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/lookup/test-data/every-type.mmdb");
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"ip = "10.1.5.5"; Object.assign($, lookup("geo", ip, {match: "cidr", fields: {f: "f64"}}) as {f: i64, ...});"#,
        )],
        &[("geo", mmdb(path))],
    );
    let rows = env.run_raw(&plan, &[""]);
    assert!(rows[0].get("f").is_none(), "-97.5 is no i64: {}", rows[0]);
    assert_eq!(env.errors.error_rows(), [0], "{:?}", env.errors.entries());
}

/// Under `all` the default is an element of the array, so it is checked against the element's type.
#[test]
fn a_default_that_does_not_fit_the_type_is_a_compile_error() {
    let row = ("t", inline(&["k", "n"], &[]));
    let geo = (
        "geo",
        mmdb(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/lookup/test-data/every-type.mmdb"
        )),
    );
    let refusal = |declared: &str, call: &str| {
        let body = format!("k = \"z\"; Object.assign($, {call} as {{n: {declared}, ...}});");
        let err = compile_err_with(vec![code(0, &body)], &[row.clone(), geo.clone()]);
        err.message.clone()
    };
    for (ty, default) in [
        ("i64", "abc"),
        ("i64", ""),
        ("f64", "abc"),
        ("bool", "maybe"),
        ("datetime", "abc"),
    ] {
        let says = format!("lookup output `n` has the default {default:?}, which cannot be parsed as {ty}");
        let fields = format!("fields: {{n: [\"n\", {default:?}]}}");
        assert_eq!(
            refusal(ty, &format!("lookup(\"t\", k, {{column: \"k\", {fields}}})")),
            says
        );
        assert_eq!(
            refusal(
                &format!("array<{ty}>"),
                &format!("lookup(\"t\", k, {{column: \"k\", all: true, {fields}}})")
            ),
            says
        );
        assert_eq!(
            refusal(ty, &format!("lookup(\"geo\", k, {{match: \"cidr\", {fields}}})")),
            says
        );
    }
}

/// A `formats` entry reads the default as it reads a cell.
#[test]
fn a_datetime_default_is_checked_by_its_format() {
    let body = |default: &str| {
        let call = format!(
            r#"k = "z"; Object.assign($, lookup("t", k, {{column: "k", fields: {{t: ["t", "{default}"]}}, formats: {{t: "%d/%m/%Y"}}}}) as {{t: datetime, ...}});"#
        );
        vec![code(0, &call)]
    };
    let table = [("t", inline(&["k", "t"], &[]))];
    let rows = Env::new().run_raw(&compile_ok_with(body("31/12/2026"), &table), &[""]);
    assert_eq!(rows[0]["t"], "2026-12-31T00:00:00.000000Z", "{}", rows[0]);
    let err = compile_err_with(body("2026-12-31"), &table);
    assert_eq!(
        err.message,
        "lookup output `t` has the default \"2026-12-31\", which cannot be parsed as datetime"
    );
}

#[test]
fn a_row_table_cell_that_does_not_fit_the_type_is_a_compile_error() {
    let err = compile_err_with(
        vec![code(
            0,
            r#"app = "ssl"; Object.assign($, lookup("apps", app, {column: "name", first: true, fields: {risk: "risk"}}) as {risk: i64, ...});"#,
        )],
        &[("apps", inline(&["name", "risk"], &[&["ssl", "4"], &["dns", "n/a"]]))],
    );
    let msg = &err.message;
    assert!(msg.contains("`risk` is i64"), "{msg}");
    assert!(msg.contains("\"n/a\" at row 2"), "{msg}");
}

#[test]
fn an_mmdb_value_that_does_not_fit_is_null_with_a_field_parse_failure() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/lookup/test-data/every-type.mmdb");
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"ip = "10.1.5.5"; Object.assign($, lookup("geo", ip, {match: "cidr", fields: {i: "i", b: "bt", f: "f64", too_big: "u64"}}) as {i: i64, b: bool, f: f64, too_big: i64, ...});"#,
        )],
        &[("geo", mmdb(path))],
    );
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &[""]);
    assert_eq!(rows[0]["i"], -5, "{}", rows[0]);
    assert_eq!(rows[0]["b"], true);
    assert_eq!(rows[0]["f"], -97.822);
    assert!(rows[0].get("too_big").is_none(), "{}", rows[0]);
    let failures: Vec<_> = env
        .errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .collect();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].row, 0);
}

#[test]
fn a_table_with_two_columns_of_one_name_is_a_compile_error() {
    let err = compile_err_with(
        vec![code(
            0,
            r#"k = "a"; Object.assign($, lookup("t", k, {column: "k", first: true, fields: {v: "v"}}));"#,
        )],
        &[("t", inline(&["k", "v", "v"], &[&["a", "1", "2"]]))],
    );
    assert!(err.message.contains("two columns named `v`"), "{}", err.message);
}

#[test]
fn an_output_converts_to_the_type_its_field_declares() {
    let plan = compile_ok_with(
        vec![code(
            0,
            r#"k = "a"; v: bytes; Object.assign($, lookup("t", k, {column: "k", first: true, fields: {v: "v"}}));"#,
        )],
        &[("t", inline(&["k", "v"], &[&["a", "aGk="]]))],
    );
    let mut env = Env::new();
    assert_eq!(run_statuses(&mut env, &plan, &[0])[0]["v"], "aGk=");
    assert!(env.errors.entries().is_empty(), "{:?}", env.errors.entries());
}

// -- under a guard -------------------------------------------------------------

/// `k` is "x" and `y` is "prior" on every row; `a` is true, false and null on rows 0, 1 and 2.
const PRIOR_AND_GUARD: &str =
    r#"k = "x"; y = "prior"; a = __source.offset == 0 ? true : (__source.offset == 1 ? false : null);"#;

/// Looks `k` up in the table `found` (`found_table`), writing its `v` to `y`.
const FOUND_INTO_Y: &str = r#"Object.assign($, lookup("found", k, {column: "k", fields: {y: "v"}}) as {y: str, ...})"#;

/// The table `FOUND_INTO_Y` names: "x" maps to "found".
fn found_table() -> (&'static str, LookupSource) {
    ("found", inline(&["k", "v"], &[&["x", "found"]]))
}

fn run_three(plan: &Plan) -> (Vec<serde_json::Value>, Env) {
    let mut env = Env::new();
    let rows = run_statuses(&mut env, plan, &[0, 1, 2]);
    (rows, env)
}

/// A lookup under a guard writes only the rows the guard takes, as a guarded assignment does.
#[test]
fn a_filtered_lookup_writes_only_the_rows_its_filter_takes() {
    let body = format!("{PRIOR_AND_GUARD} if (a) {{ {FOUND_INTO_Y} }}");
    let plan = compile_ok_with(vec![code(0, &body)], &[found_table()]);
    let (rows, _) = run_three(&plan);
    let y: Vec<_> = rows.iter().map(|r| r["y"].clone()).collect();
    assert_eq!(y, ["found", "prior", "prior"]);
}

#[test]
fn a_lookup_in_an_else_writes_only_the_rows_the_else_takes() {
    let body = format!("{PRIOR_AND_GUARD} t: i64 = null; if (a) {{ t = 1; }} else {{ {FOUND_INTO_Y} }}");
    let plan = compile_ok_with(vec![code(0, &body)], &[found_table()]);
    let (rows, _) = run_three(&plan);
    let y: Vec<_> = rows.iter().map(|r| r["y"].clone()).collect();
    assert_eq!(y, ["prior", "found", "found"]);
}

/// A value that does not fit its type marks the row the filter takes, and only that row.
#[test]
fn a_filtered_mmdb_lookup_marks_only_the_row_its_filter_takes() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/lookup/test-data/every-type.mmdb");
    let body = format!(
        r#"{PRIOR_AND_GUARD} ip = "10.1.5.5"; too_big = 7;
        if (a) {{ Object.assign($, lookup("geo", ip, {{match: "cidr", fields: {{too_big: "u64"}}}}) as {{too_big: i64, ...}}) }}"#
    );
    let plan = compile_ok_with(vec![code(0, &body)], &[("geo", mmdb(path))]);
    let (rows, env) = run_three(&plan);
    // A value that does not fit is null, so the field keeps what it held, as a parse's field does.
    assert_eq!(rows[0]["too_big"], 7, "{}", rows[0]);
    assert_eq!(rows[1]["too_big"], 7);
    assert_eq!(rows[2]["too_big"], 7);
    let marked: Vec<u32> = env
        .errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .map(|a| a.row)
        .collect();
    assert_eq!(marked, [0]);
}

/// A key every record of a batch shares, a `__source` field held as one value, matches on each row.
#[test]
fn a_shared_source_key_matches_on_each_row() {
    use smeltr::core::column::Scalar;
    let body = r#"Object.assign($, lookup("owners", __source.scope.name, {column: "lib", fields: {team: "team"}}));"#;
    let plan = compile(
        &pipeline_with(
            vec![code(0, body)],
            &[("owners", inline(&["lib", "team"], &[&["io", "infra"]]))],
        ),
        &SourceMeta::OTLP_LOGS,
    )
    .unwrap_or_else(|e| panic!("{e:?}"));
    let mut env = Env::new();
    let mut b = Batch::new(&plan.slot_layout, 2, 0);
    seed_raw_empty(&mut env, &mut b, 2);
    let shared = Column::constant(Scalar::Str("io".into()), 2);
    b.put(
        slot_of(SourceMeta::OTLP_LOGS, "__source.scope.name"),
        shared,
        &mut env.pool,
    );

    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["team"], "infra", "{}", rows[0]);
    assert_eq!(rows[1]["team"], "infra", "{}", rows[1]);
    b.reclaim(&mut env.pool);
}

/// The code an old lookup step becomes (`config_file::upgrade`) writes what the step wrote: each output nested where
/// its name nests it, at its type, and its default on a miss.
#[test]
fn the_code_an_old_lookup_step_becomes_writes_what_it_wrote() {
    let apps = inline(&["name", "risk", "seen"], &[&["web", "7", "2026-01-02"]]);
    let upgraded = "Object.assign($, lookup(\"apps\", app, {match: \"exact\", column: \"name\", first: true, \
                    fields: {\"panw\": {\"app_risk\": [\"risk\", \"0\"]}, \"seen\": [\"seen\", null]}}));\n\
                    panw.app_risk: i64 = panw.app_risk as i64;\n\
                    seen: datetime = parseTime(seen as str, \"%Y-%m-%d\");";
    for (app, risk, seen) in [("web", 7, "2026-01-02T00:00:00.000000Z"), ("mail", 0, "")] {
        let plan = compile_ok_with(
            vec![code(0, &format!("app = \"{app}\";")), code(1, upgraded)],
            &[("apps", apps.clone())],
        );
        let mut env = Env::new();
        let row = &env.run_raw(&plan, &[""])[0];
        assert_eq!(row["panw"]["app_risk"], risk, "{row}");
        match seen {
            "" => assert!(row.get("seen").is_none_or(serde_json::Value::is_null), "{row}"),
            seen => assert_eq!(row["seen"], seen, "{row}"),
        }
    }
}
