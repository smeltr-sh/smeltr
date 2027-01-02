//! `FunctionKind::Code`: the JS-like statement block of the design doc's Language,
//! compiled to the same `Op::Eval` instructions `Eval` emits. Each test
//! pins one language property; compile errors are checked by kind, not
//! wording.

use serde_json::{Value, json};
use smeltr::core::batch::Batch;
use smeltr::core::bits;
use smeltr::core::buffer::BufferPool;
use smeltr::core::column::{Column, DataType};
use smeltr::core::ctx::Ctx;
use smeltr::core::error::{ErrorSink, ExceptionKind};
use smeltr::core::id::FunctionId;
use smeltr::metrics::{MetricValue, Metrics, MetricsHandle};
use smeltr::plan::compile::{Op, Plan, compile};
use smeltr::plan::config::{
    CsvConfig, DeclaredField, FunctionKind, GrokConfig, KvConfig, ParserKind, PipelineConfig, Step, TimeSource,
};
use smeltr::plan::exec::{DEFAULT_LOOP_BUDGET, run_scoped};
use smeltr::plan::output::run_to_json_marked;
use std::time::Instant;

use crate::harness;
use harness::*;

// -- plan construction ------------------------------------------------------

/// Parses `_raw` as JSON into the record, each key it reads one key.
const JSON: &str = "Object.assign($, json(_raw));";

/// Parses `_raw` as JSON into the record, each key it reads split at its dots into a path.
const JSON_SPLIT: &str = "Object.assign($, json(_raw, {splitDots: true}));";

/// `fields`' declarations, then `JSON`.
fn json(fields: &str) -> String {
    format!("{fields} {JSON}")
}

/// `fields`' declarations, then `JSON_SPLIT`.
fn json_split(fields: &str) -> String {
    format!("{fields} {JSON_SPLIT}")
}

/// A JSON parser step over `_raw` declaring `declared`, for a name only a step's field spells.
fn parse(id: u32, declared: &[(&str, DataType)]) -> Step {
    let declared = declared
        .iter()
        .map(|(n, t)| DeclaredField {
            name: n.to_string(),
            ty: t.clone(),
            time_source: None,
        })
        .collect();
    let kind = ParserKind::Json { split_dots: false };
    func(
        id,
        FunctionKind::Parser {
            input: "_raw".to_string(),
            into: "$".into(),
            kind,
            declared,
        },
    )
}

fn guarded(id: u32, cond: &str, then: Step) -> Step {
    let id = FunctionId::new(id);
    Step::If {
        id,
        cond: cond.into(),
        then: vec![then],
        else_: vec![],
    }
}

/// Step 0, parsing `nums: array<i64>`.
fn nums() -> Step {
    code(0, &json("nums: array<i64>;"))
}

/// Step 0, parsing `pairs: array<{key: str, value: str}>`.
fn pairs() -> Step {
    code(0, &json("pairs: array<{key: str, value: str}>;"))
}

/// Step `id`, binding `name` to the row's `pairs` as one object, one key per pair, a later key winning and a key
/// holding a dot one key: a variant, a value whose shape only the row knows. It is null where `pairs` holds none. The
/// object is written into an open object of variants by a key only the row knows, since a literal key would name a
/// field of its own type, and read back out.
fn build(id: u32, name: &str) -> Step {
    code(
        id,
        &format!("let held: {{...}} = {{}}; let key = \"v\"; held[key] = fromEntries(pairs); {name} = held.v;"),
    )
}

/// A record holding `pairs`, one `{key, value}` per entry, beside `rest`'s fields.
fn pairs_doc(entries: &[(&str, Value)], rest: Value) -> String {
    let mut doc = rest;
    doc["pairs"] = entries.iter().map(|(k, v)| json!({"key": k, "value": v})).collect();
    doc.to_string()
}

/// A 1,000-element `nums` document, every element above 10, with `extra` spliced in after it.
fn long_nums_doc(extra: &str) -> String {
    let elems: Vec<String> = (11..=1010).map(|i| i.to_string()).collect();
    format!("{{\"nums\":[{}]{extra}}}", elems.join(","))
}

/// Fields that share one column stay apart: a write to one, a row that leaves early and a loop that ends its trip with
/// two equal accumulators each change only their own.
#[test]
fn a_copied_field_keeps_its_value_when_the_other_changes() {
    let docs = [r#"{"xs":[1,2,3],"n":1}"#, r#"{"xs":[4],"n":5}"#, r#"{"xs":[],"n":9}"#];
    let cases = [
        (
            "let a = 0; let b = 0; for (let x of xs) { if (x > 1) { a = x; } else { a = 0 - x; } b = a; }
             out = [a, b];",
            [json!([3, 3]), json!([4, 4]), json!([0, 0])],
        ),
        (
            "let big = n > 4; kept = big; other = big;
             function f(x: i64): i64 { if (big) { return x; } return 0 - x; }
             out = [f(n), kept ? 1 : 0, other ? 1 : 0];",
            [json!([-1, 0, 0]), json!([5, 1, 1]), json!([9, 1, 1])],
        ),
    ];
    for (body, want) in cases {
        let plan = ok(vec![code(0, &json("xs: array<i64>; n: i64;")), code(1, body)]);
        let got: Vec<Value> = run(&plan, &docs).into_iter().map(|row| row["out"].clone()).collect();
        assert_eq!(got, want, "{body}");
    }
}

/// The argmax body `fold_loops` leaves alone, so it compiles to `Op::Loop`.
const ARGMAX: &str = "let best = -1; let bestX = 0;
    for (let x of xs) { if (x > best) { best = x; bestX = x; } }
    top = bestX;";

fn pipeline(body: Vec<Step>) -> PipelineConfig {
    PipelineConfig {
        id: 0,
        name: "test".into(),
        body,
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }
}

fn ok(body: Vec<Step>) -> Plan {
    compile(&pipeline(body), &smeltr::plan::fields::SourceMeta::KAFKA).unwrap_or_else(|e| panic!("compile failed: {e}"))
}

fn err(body: Vec<Step>) -> String {
    match compile(&pipeline(body), &smeltr::plan::fields::SourceMeta::KAFKA) {
        Ok(_) => panic!("expected a compile error"),
        Err(e) => e.to_string(),
    }
}

// -- execution --------------------------------------------------------------

/// Runs `plan` against `docs` (each `_raw` bytes) and returns each row's JSON.
fn run_json(plan: &Plan, docs: &[&str], show_internal: bool) -> Vec<Value> {
    let mut pool = BufferPool::new();
    let mut errors = ErrorSink::new();
    let mut batch = raw_batch(plan, docs, &mut pool);
    let mut ctx = Ctx::new(&mut pool, &mut errors);
    let rows = run_to_json_marked(plan, &Default::default(), &mut batch, &mut ctx, show_internal, None)
        .iter()
        .filter_map(|r| r.json.as_ref())
        .map(|row| serde_json::from_slice(row).unwrap())
        .collect();
    batch.reclaim(&mut pool);
    rows
}

fn run(plan: &Plan, docs: &[&str]) -> Vec<Value> {
    run_json(plan, docs, false)
}

/// The field names row 0 shows with `__`-prefixed internal fields serialized.
fn internal_keys(plan: &Plan, docs: &[&str]) -> (Value, Vec<String>) {
    let row = run_json(plan, docs, true).remove(0);
    let keys = row.as_object().unwrap().keys().cloned().collect();
    (row, keys)
}

/// Runs `plan` through `run_scoped` with every row live; returns its exceptions.
fn run_scoped_on(plan: &Plan, docs: &[&str], metrics: Option<&MetricsHandle>) -> ErrorSink {
    let mut pool = BufferPool::new();
    let mut errors = ErrorSink::new();
    let mut batch = raw_batch(plan, docs, &mut pool);
    let mut live = Column::alloc(&mut pool, &DataType::Bool, docs.len());
    bits::fill_valid(live.bool_mut().unwrap().values, docs.len());
    {
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        run_scoped(plan, &mut batch, live, &mut ctx, metrics);
    }
    batch.reclaim(&mut pool);
    errors
}

fn budget_exceeded(errors: &ErrorSink) -> usize {
    errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::LoopBudgetExceeded { .. }))
        .count()
}

fn run_with_metrics(plan: &Plan, docs: &[&str]) -> MetricsHandle {
    let metrics = MetricsHandle::new(std::sync::Arc::new(Metrics::new()), "t0");
    run_scoped_on(plan, docs, Some(&metrics));
    metrics
}

/// The sample for `name{labels}` (labels order-insensitive), or `None`.
fn counter(m: &Metrics, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
    let want: std::collections::HashSet<(&str, &str)> = labels.iter().map(|(k, v)| (*k, *v)).collect();
    m.snapshot().into_iter().find_map(|s| {
        if s.key.name != name {
            return None;
        }
        let got: std::collections::HashSet<(&str, &str)> = s.key.labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
        // Subset: every sample also carries the writing thread's label.
        match want.is_subset(&got).then_some(s.value) {
            Some(MetricValue::Counter(v)) => Some(v),
            _ => None,
        }
    })
}

fn function_metric(m: &MetricsHandle, name: &str, function: u32) -> u64 {
    let function = FunctionId::new(function);
    let f = function.to_string();
    // `PipelineConfig::id`, which is what the label carries -- the worker resolves it to the author's own id on its
    // way to the leader, and nothing here is a worker.
    counter(m.registry(), name, &[("pipeline", "0"), ("function", &f)])
        .unwrap_or_else(|| panic!("function {f} recorded no {name}"))
}

fn function_calls(plan: &Plan, docs: &[&str], function: u32) -> u64 {
    function_metric(&run_with_metrics(plan, docs), "smeltr_function_calls_total", function)
}

/// `(body instructions, other top-level instructions)` of `function`'s one `Op::Loop`.
fn foreach_shape(plan: &Plan, function: u32) -> (usize, usize) {
    let function = FunctionId::new(function);
    let body = plan
        .instrs
        .iter()
        .find_map(|i| match &i.op {
            Op::Loop(l) if i.function == function => Some(l.body.len()),
            _ => None,
        })
        .expect("one Op::Loop instruction");
    let other = plan
        .instrs
        .iter()
        .filter(|i| i.function == function && !matches!(i.op, Op::Loop(_)))
        .count();
    (body, other)
}

/// Function 1's loop over the 1,000-element `doc` cost fewer than ten steps' worth of body dispatches.
fn assert_few_steps(plan: &Plan, doc: &str, why: &str) {
    let (body_len, other) = foreach_shape(plan, 1);
    let calls = function_calls(plan, &[doc], 1);
    assert!(
        calls < (other + 10 * body_len) as u64,
        "{calls} dispatches ({other} + steps * {body_len}) for {why} of 1000: \
         the row should leave the wavefront"
    );
}

/// Each row's values at `keys`, `Null` where absent.
fn cols(rows: &[Value], keys: &[&str]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|r| keys.iter().map(|k| r.get(k).cloned().unwrap_or(Value::Null)).collect())
        .collect()
}

/// Expected `cols` output: `rows![[1, "a"], [null, 2]]`.
macro_rules! rows {
    ($([$($v:tt),* $(,)?]),* $(,)?) => { vec![$(vec![$(json!($v)),*]),*] };
}

// -- statements and scoping -------------------------------------------------

/// `let` locals compute, bare expressions run and are discarded, and no local is serialized.
#[test]
fn statements_compute_and_locals_stay_out_of_the_output() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(
            1,
            r#"status + 1; let doubled = status * 2; severity = doubled > 800 ? "high" : "low";"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"status":200}"#, r#"{"status":500}"#]);
    assert_eq!(
        cols(&rows, &["status", "severity", "doubled"]),
        rows![[200, "low", null], [500, "high", null],]
    );
}

/// A `let` shadows a same-named field for its block, and the field is restored after it.
#[test]
fn a_local_shadows_and_then_restores_a_same_named_field() {
    let plan = ok(vec![
        code(0, "x = 1000;"),
        code(1, "let x = 1; y = x;"),
        code(2, "z = x;"),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["x", "y", "z"]), rows![[1000, 1, 1000]]);
}

/// A `let` shadows a field from the `let` on: a write to the name before it, in the same block, writes the field.
#[test]
fn a_write_before_a_shadowing_let_writes_the_field() {
    for body in ["b = a; let b = \"x\";", "if (a > 0) { b = a; let b = \"x\"; }"] {
        let plan = ok(vec![code(0, &json("a: i64; b: i64;")), code(1, body)]);
        assert_eq!(run(&plan, &[r#"{"a": 1, "b": 2}"#])[0]["b"], 1, "{body}");
    }
}

/// A `let` types its local by its own value, whatever field it shadows: `[]` has no type there as anywhere.
#[test]
fn a_shadowing_let_takes_no_type_from_the_field() {
    let plan = ok(vec![
        code(0, &json("u: str;")),
        code(1, "let u = []; u = push(u, 1); m = u;"),
    ]);
    assert_eq!(run(&plan, &["{}"])[0]["m"], json!([1]));
}

/// A `[]` takes its type from the writes to its own binding: a local of the same name, inside its block or after it,
/// is another binding.
#[test]
fn an_untyped_local_takes_its_type_from_its_own_binding() {
    for body in [
        "let u = []; if (true) { let u = 5; n = u; } u = push(u, 1); m = u;",
        "let u = []; for (let x of [1, 2]) { let u = \"s\"; t = u; } u = push(u, 1); m = u;",
    ] {
        let plan = ok(vec![code(0, body)]);
        assert_eq!(run(&plan, &["{}"])[0]["m"], json!([1]), "{body}");
    }
    let plan = ok(vec![code(0, "if (true) { let u = []; } let u = [1]; n = length(u);")]);
    assert_eq!(run(&plan, &["{}"])[0]["n"], json!(1));
}

/// A trip reads the keys the trips before it wrote, whatever reads them and however the loop is written.
#[test]
fn a_loop_reads_the_keys_its_earlier_trips_wrote() {
    for (body, expected) in [
        (
            "for (let k of [\"a\", \"b\"]) { r = keys(o); o[k] = 1; }",
            json!(["z", "a"]),
        ),
        (
            "for (let k of [\"a\", \"b\"]) { r = length(entries(o)); o[k] = 1; }",
            json!(2),
        ),
        (
            "for (let k of [\"a\", \"b\"]) { r = keys(omit(o, \"z\")); o[k] = 1; }",
            json!(["a"]),
        ),
        (
            "for (let k of [\"a\", \"b\"]) { r = keys({...o}); o[k] = 1; }",
            json!(["z", "a"]),
        ),
        ("for (let k of [\"a\", \"b\"]) { r = o.a; o[k] = 1; }", json!(1)),
        (
            "for (let k of [\"a\", \"b\"]) { r = keys(o); if (k == \"b\") { continue; } o[k] = 1; }",
            json!(["z", "a"]),
        ),
        (
            "for (let i of [\"a\", \"b\"]) { for (let j of [\"x\", \"y\"]) { r = keys(o); o[i + j] = 1; } }",
            json!(["z", "ax", "ay", "bx"]),
        ),
        (
            "for (let i of [\"a\", \"b\"]) { r = keys(o); for (let j of [\"x\", \"y\"]) { o[i + j] = 1; } }",
            json!(["z", "ax", "ay"]),
        ),
        (
            "for (let i of [\"a\", \"b\"]) { let p = o; r = keys(p); for (let j of [\"x\", \"y\"]) { o[i + j] = 1; } }",
            json!(["z", "ax", "ay"]),
        ),
        (
            "let c = 0; while (c < 2) { r = keys(o); c = c + 1; o[c as str] = 1; }",
            json!(["z", "1"]),
        ),
        (
            "for (let k of [\"a\", \"b\"]) { r = keys(o); Object.assign(o, json(\"{\\\"y\\\": 1}\")); }",
            json!(["z", "y"]),
        ),
    ] {
        let plan = ok(vec![code(0, &format!("let o = {{z: 0}}; {body}"))]);
        assert_eq!(run(&plan, &["{}"])[0]["r"], expected, "{body}");
    }
}

/// A write under an object after a loop that wrote another field of the object keeps the object's other keys, wherever
/// the loop and the write stand.
#[test]
fn a_write_under_an_object_a_loop_wrote_keeps_its_other_keys() {
    for body in [
        "if (true) { let n = 7; for (let x of [1, 2]) { $.o.p = x; } $.o.in.p = n; }",
        "if (true) { let i = 0; while (i < 2) { i = i + 1; $.o.p = i; } $.o.in.p = 7; }",
        "for (let a of [6, 7]) { let l = json(text); for (let x of [1, 2]) { l.q.p = x; } l.q.in.p = a; $.o = l.q; }",
        "for (let a of [6, 7]) { let l = json(text); for (let b of [1]) { for (let x of [1, 2]) { l.q.p = x; } } \
         l.q.in.p = a; $.o = l.q; }",
    ] {
        let plan = ok(vec![code(0, &json("text: str;")), code(1, body)]);
        let row = &run(&plan, &[r#"{"o":{"in":{"z":1}},"text":"{\"q\":{\"in\":{\"z\":1}}}"}"#])[0];
        assert_eq!(row["o"], json!({"p": 2, "in": {"p": 7, "z": 1}}), "{body}");
    }
}

/// An object written in a loop or an `if` with keys the compiler knows holds only those: it is a value of its closed
/// type, and a read of another key is refused.
#[test]
fn an_object_written_in_a_loop_or_an_if_holds_only_the_keys_written() {
    for body in [
        "for (let q of [1, 2]) { let l = {k: 1}; let x: {k: i64} = l; }",
        "for (let q of [1, 2]) { o = {k: 2}; let x: {k: i64} = o; }",
        "for (let q of [1, 2]) { o = {...o, k: 2}; } let x: {k: i64} = o;",
        "for (let q of [1, 2]) { let x: {k: i64} = {...o, k: 2}; o = x; }",
        "let c = 0; while (c < 2) { c = c + 1; o = {...o, k: 2}; let x: {k: i64} = o; o = x; }",
        "if (length(_raw) > 1) { o = {...o, k: 2}; let x: {k: i64} = o; }",
    ] {
        ok(vec![code(0, &format!("o = {{k: 1}}; {body}"))]);
    }
    for body in [
        "for (let q of [1, 2]) { o = {k: 2}; } y = o.nope;",
        "for (let q of [1, 2]) { let l = {k: 1}; y = l.nope; }",
        "if (length(_raw) > 1) { o = {...o, k: 2}; } y = o.nope;",
    ] {
        let e = err(vec![code(0, &format!("o = {{k: 1}}; {body}"))]);
        assert!(e.contains(".nope` is not a field"), "{body}: {e}");
    }
    // A key only the record knows may be any.
    let plan = ok(vec![code(
        0,
        "o = {k: 1}; for (let q of [\"a\"]) { o[q] = 2; } y = o.nope; z = o.a;",
    )]);
    assert_eq!(run(&plan, &["{}"])[0]["z"], 2);
}

/// A name first written `null` or `[]` takes the type of the first write that has one, and the writes after it keep that
/// type. `[]` is an array: `let x = []; x = 1;` is refused.
#[test]
fn a_write_that_cannot_blend_with_the_writes_before_it_is_refused() {
    for body in [
        "let l = []; l = [1]; l = \"s\";",
        "let x = null; x = 1; x = \"s\"; x = 2;",
        "let l = []; l = \"s\"; l = [1];",
        "let x = null; x = 1; x = \"s\";",
        "let l = []; l = [1]; try { l = [1]; } catch (e) { l = \"s\"; }",
        "let l = []; l = [1]; if (length(_raw) > 2) { l = \"s\"; }",
        "let l = []; l = [1]; for (let i of [1]) { l = \"s\"; }",
        "let l = []; if (length(_raw) > 2) { l = [1]; if (length(_raw) > 3) { l = \"s\"; } }",
        "if (length(_raw) > 2) { let l = []; l = [1]; l = \"s\"; }",
        "let c = 0; while (c < 2) { c = c + 1; let l = []; l = [1]; l = \"s\"; }",
        "function g(x) { if (x > 2) { return 1; } let l = []; l = [1]; l = \"s\"; return 2; } n = g(length(_raw));",
    ] {
        let e = err(vec![code(0, body)]);
        assert!(e.contains("`\"s\"` is str"), "{body}: {e}");
    }
    let body = "let l = []; l = [1]; l = \"s\";";
    let e = err(vec![guarded(1, "length(_raw) > 2", code(0, body))]);
    assert!(e.contains("`\"s\"` is str"), "in an If step: {e}");
    let plan = ok(vec![code(
        0,
        "let l = []; l = [1.5]; l = [1]; m = l; let x = null; x = 2.5; x = 1; n = x;",
    )]);
    assert_eq!(run(&plan, &["{}"])[0]["m"], json!([1.0]));
    assert_eq!(run(&plan, &["{}"])[0]["n"], json!(1.0));
    let plan = ok(vec![code(
        0,
        "let x = null; if (length(_raw) > 2) { x = 1; } else { x = \"s\"; } n = x;",
    )]);
    assert_eq!(
        run(&plan, &["{}", "{\"k\": 1}"])
            .iter()
            .map(|r| r["n"].clone())
            .collect::<Vec<_>>(),
        [json!("s"), json!(1)]
    );
}

/// Sibling `if`/`else` blocks may each declare the same local name.
#[test]
fn sibling_branches_may_each_declare_the_same_local() {
    let plan = ok(vec![code(
        0,
        "y: i64 = null; if (true) { let x = 1; y = x; } else { let x = 2; y = x; }",
    )]);
    assert_eq!(run(&plan, &["{}"])[0]["y"], 1);
}

/// A guarded `Code` block blends per row: masked rows keep their prior value.
#[test]
fn a_guarded_code_block_only_touches_matching_rows() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(1, "severity = \"unknown\";"),
        guarded(3, "status >= 400", code(2, r#"severity = "high";"#)),
    ]);
    let rows = run(&plan, &[r#"{"status":200}"#, r#"{"status":500}"#]);
    assert_eq!(cols(&rows, &["severity"]), rows![["unknown"], ["high"]]);
}

/// Array literals, object literals and stdlib calls work inside a block.
#[test]
fn a_code_block_can_use_object_and_array_literals_and_stdlib_functions() {
    let plan = ok(vec![code(
        0,
        r#"let parts = ["a", "b", "c"]; count = length(parts); info = { n: count, up: toUpperCase("hi") };"#,
    )]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(rows[0]["count"], 3);
    assert_eq!(rows[0]["info"], json!({"n": 3, "up": "HI"}));
}

/// A null reads as false in a condition, and a comparison or `!`, `&&` and `||` is true or false on every row.
#[test]
fn null_is_false() {
    let plan = ok(vec![
        code(0, &json("m: i64; k: i64; b: bool;")),
        code(
            1,
            r#"eq = m == 1; ne = m != 1; lt = m < 1; ge = m >= 1; same = m == k;
               not = !(m == 1); nb = !b; and = b && true; or = b || false; pick = m == 1 ? 1 : 2;
               q = 5; if (m == 1) { q = 1; } else { q = 2; }
               r = 5; if (b) { r = 1; } else { r = 2; }
               w = 5; sum = m + 1;"#,
        ),
        guarded(3, "b", code(2, "w = 1;")),
    ]);
    let keys = [
        "eq", "ne", "lt", "ge", "same", "not", "nb", "and", "or", "pick", "q", "r", "w", "sum",
    ];
    let got = cols(&run(&plan, &["{}", r#"{"m":1,"k":2,"b":true}"#]), &keys);
    assert_eq!(
        got,
        vec![
            vec![
                json!(false),
                json!(true),
                json!(false),
                json!(false),
                json!(true),
                json!(true),
                json!(true),
                json!(false),
                json!(false),
                json!(2),
                json!(2),
                json!(2),
                json!(5),
                Value::Null,
            ],
            vec![
                json!(true),
                json!(false),
                json!(false),
                json!(true),
                json!(false),
                json!(false),
                json!(false),
                json!(true),
                json!(true),
                json!(1),
                json!(1),
                json!(1),
                json!(1),
                json!(2),
            ],
        ]
    );
}

/// `!`, a comparison, `&&` and `||` type as Bool when every operand is null, a declared field the record lacks
/// included, so what holds one takes Bool.
#[test]
fn logic_over_nulls_types_as_bool() {
    let plan = ok(vec![
        code(0, &json("m: bool; k: bool;")),
        code(
            1,
            "kept = [!null].filter(x => x); same = [m == k].filter(x => x); either = [m || k].filter(x => x);",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["kept", "same", "either"]),
        rows![[[true], [true], []]]
    );
}

/// `if`/`else if`/`else` branches per row; an `if` with no `else` leaves unmatched rows null.
#[test]
fn if_else_chains_branch_per_row() {
    let status = || code(0, &json("status: i64;"));
    let chain = ok(vec![
        status(),
        code(
            1,
            r#"severity: str = null;
               if (status >= 500) { severity = "critical"; }
               else if (status >= 400) { severity = "high"; }
               else { severity = "low"; }"#,
        ),
    ]);
    let no_else = ok(vec![
        status(),
        code(1, r#"severity: str = null; if (status >= 400) { severity = "high"; }"#),
    ]);
    let docs = [r#"{"status":200}"#, r#"{"status":450}"#, r#"{"status":500}"#];
    assert_eq!(
        cols(&run(&chain, &docs), &["severity"]),
        rows![["low"], ["high"], ["critical"]]
    );
    assert_eq!(
        cols(&run(&no_else, &docs), &["severity"]),
        rows![[null], ["high"], ["high"]]
    );
}

/// An `if` with an `else` runs its condition once a row, so a row the condition fails on counts once.
#[test]
fn an_if_else_counts_a_failing_row_once() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        // Divides by zero where `n` is 0.
        code(
            1,
            "one: bool = null; if (1 / n == 1) { one = true; } else { one = false; }",
        ),
    ]);
    let m = run_with_metrics(&plan, &[r#"{"n":1}"#, r#"{"n":0}"#]);
    assert_eq!(function_metric(&m, "smeltr_rows_errored_total", 1), 1);
}

/// A `drop()` leaves the pipeline from an `if`, a `try`, a `catch` and a `finally` alike. Each step counts the rows
/// it dropped, once each, and a row dropped already is not counted again.
#[test]
fn a_drop_in_any_block_counts_each_row_it_drops_once() {
    let plan = ok(vec![
        code(0, &json("s: str;")),
        code(1, r#"if (s == "a") { drop(); } else { kept = true; }"#),
        code(2, r#"try { if (s == "b") { drop(); } } catch (e) { }"#),
        code(3, r#"try { if (s == "c") { n = parseInt(s); } } catch (e) { drop(); }"#),
        code(4, r#"try { x = 1; } finally { if (s == "d") { drop(); } }"#),
        code(5, r#"if (s == "a" || s == "e") { drop(); }"#),
    ]);
    let docs = [
        r#"{"s":"a"}"#,
        r#"{"s":"b"}"#,
        r#"{"s":"c"}"#,
        r#"{"s":"d"}"#,
        r#"{"s":"e"}"#,
        r#"{"s":"f"}"#,
    ];
    let m = run_with_metrics(&plan, &docs);
    for step in 1..=5 {
        assert_eq!(function_metric(&m, "smeltr_rows_dropped_total", step), 1, "step {step}");
    }
    assert_eq!(cols(&run(&plan, &docs), &["s", "kept"]), rows![["f", true]]);
}

/// A row a `drop()` takes inside a `try` leaves the `try` too, so its `catch` does not take it, even where a later
/// statement of the body would have failed on it.
#[test]
fn a_catch_does_not_take_a_row_its_try_dropped() {
    let plan = ok(vec![
        code(0, &json("s: str;")),
        code(
            1,
            r#"caught = false; try { if (s == "x") { drop(); } n = parseInt(s); } catch (e) { caught = true; }"#,
        ),
    ]);
    let docs = [r#"{"s":"x"}"#, r#"{"s":"y"}"#];
    assert_eq!(cols(&run(&plan, &docs), &["s", "caught"]), rows![["y", true]]);
    assert_eq!(run_scoped_on(&plan, &docs, None).entries().len(), 0);
}

/// A dropped row takes no later step: neither a code step nor a parser after the drop raises on it, and the parser
/// does not read it.
#[test]
fn a_dropped_row_raises_nothing_in_a_later_step() {
    let parse_s = func(
        3,
        FunctionKind::Parser {
            input: "j".to_string(),
            into: "p".into(),
            kind: ParserKind::Json { split_dots: false },
            declared: vec![],
        },
    );
    let plan = ok(vec![
        code(0, &json("s: str; j: str;")),
        code(1, r#"if (s == "x") drop();"#),
        code(2, "n: i64 = parseInt(s);"),
        parse_s,
    ]);
    let m = run_with_metrics(&plan, &[r#"{"s":"x","j":"x"}"#, r#"{"s":"7","j":"{\"a\":1}"}"#]);
    assert_eq!(function_metric(&m, "smeltr_rows_dropped_total", 1), 1);
    let errored = |f: &str| {
        counter(
            m.registry(),
            "smeltr_rows_errored_total",
            &[("pipeline", "0"), ("function", f)],
        )
    };
    assert_eq!((errored("2"), errored("3")), (None, None));
}

/// An object type is one type whatever order its keys are written in, so objects that name their keys in different
/// orders meet inside an array. The same holds for a declared type and a function's result.
#[test]
fn an_object_type_is_one_type_in_any_key_order() {
    let both = json!([{"b": 1}, {"a": 2}]);
    let cases = [
        ("x = push([{b: 1}], {a: 2});", both.clone()),
        ("x = [{b: 1}, {a: 2}];", both.clone()),
        ("x = [{b: 1}] + [{a: 2}];", both.clone()),
        ("x = concat([{b: 1}], [{a: 2}]);", both),
        ("x = insert([{b: 1}], 0, {a: 2});", json!([{"a": 2}, {"b": 1}])),
        ("x = [{b: 1}] ?? [{a: 2}];", json!([{"b": 1}])),
        ("x = [{b: null} ?? {a: 2}];", json!([{"a": 2}])),
        (r#"x = _raw == "r" ? [{b: 1}] : [{a: 2}];"#, json!([{"b": 1}])),
        (
            r#"if (_raw == "r") { x = [{b: 1}]; } else { x = [{a: 2}]; }"#,
            json!([{"b": 1}]),
        ),
        (
            "let a: array<{z: i64, a: i64}> = [{z: 1, a: 2}]; x = [a];",
            json!([[{"a": 2, "z": 1}]]),
        ),
        (
            "let a: array<{z: i64, a: i64}> = null; x = a ?? [{z: 3}];",
            json!([{"z": 3}]),
        ),
        (
            "let a: array<{z: i64, a: i64}> = null; x = push(a, {z: 1, a: 2});",
            json!([{"a": 2, "z": 1}]),
        ),
        (r#"x = [registeredDomain("www.example.co.uk")].length();"#, json!(1)),
        (r#"x = [parseUrl("http://h:8/p?q=1")][0].port;"#, json!(8)),
        (r#"x = [parseUserAgent("x")].length();"#, json!(1)),
    ];
    for (body, x) in cases {
        assert_eq!(run(&ok(vec![code(0, body)]), &["r"])[0]["x"], x, "{body}");
    }
    let plan = ok(vec![code(0, "a: array<{z: i64, a: i64}> = []; b = [a];")]);
    assert_eq!(cols(&run(&plan, &["r"]), &["b"]), rows![[[[]]]]);
}

/// Where values of two types meet as a variant, each stays as it is, whichever paths give them.
#[test]
fn values_that_meet_as_a_variant_stay_as_they_are() {
    let values = [
        (r#""s""#, "7"),
        (r#"["s"]"#, "[[1], [2]]"),
        (r#"{k: "s", n: 1}"#, r#"{k: 7}"#),
        (r#"{k: "s", n: 1}"#, r#"{k: {d: 7}, m: "t"}"#),
    ];
    for (a, b) in values.into_iter().chain(values.map(|(a, b)| (b, a))) {
        let alone = |value: &str| run(&ok(vec![code(0, &format!("x = {value};"))]), &["r"])[0]["x"].clone();
        let merges = [
            format!("x = _raw == \"a\" ? {a} : {b};"),
            format!("x = (_raw == \"a\" ? {a} : null) ?? {b};"),
            format!("if (_raw == \"a\") {{ x = {a}; }} else {{ x = {b}; }}"),
            format!("let y = {b}; for (let v of [1, 2]) {{ if (_raw == \"a\") {{ y := {a}; }} }} x = y;"),
            format!("let y = {b}; let i = 0; while (i < 2) {{ if (_raw == \"a\") {{ y := {a}; }} i = i + 1; }} x = y;"),
        ];
        // A write that a later write in the same trip replaces leaves nothing, whatever its type.
        let overwritten = format!("let y = {a}; for (let v of [1, 2]) {{ y := {b}; y := {a}; }} x = y;");
        let rows = run(&ok(vec![code(0, &overwritten)]), &["r"]);
        assert_eq!(rows[0]["x"], alone(a), "{overwritten}");
        for body in merges {
            let rows = run(&ok(vec![code(0, &body)]), &["a", "b"]);
            assert_eq!([&rows[0]["x"], &rows[1]["x"]], [&alone(a), &alone(b)], "{body}");
        }
    }
}

/// Where two types meet and disagree, the disagreement is a variant at that field or element alone. Each other field keeps
/// its type, so code may calculate with it, and each value stays as it was.
#[test]
fn a_disagreement_is_a_variant_at_its_place_alone() {
    let both = json!([{"a": 1, "b": 2}, {"a": "s", "b": 3}]);
    let objects = "array<{a: variant, b: i64}>";
    let cases = [
        (r#"x = [{a: 1, b: 2}, {a: "s", b: 3}];"#, objects, both.clone()),
        (r#"x = push([{a: 1, b: 2}], {a: "s", b: 3});"#, objects, both.clone()),
        (
            r#"x = concat([{a: 1, b: 2}], [{a: "s", b: 3}]);"#,
            objects,
            both.clone(),
        ),
        (r#"x = [{a: 1, b: 2}] + [{a: "s", b: 3}];"#, objects, both),
        (r#"x = [[1], ["a"]];"#, "array<array<variant>>", json!([[1], ["a"]])),
        (r#"x = [1] ?? ["a"];"#, "array<variant>", json!([1])),
    ];
    for (body, ty, x) in cases {
        let plan = ok(vec![code(0, body)]);
        let DataType::Struct(fields, _) = smeltr::plan::dictionary::record_type(&plan, "tag") else {
            panic!("a record is an object")
        };
        assert_eq!(fields["x"].spell(), ty, "{body}");
        assert_eq!(run(&plan, &["r"])[0]["x"], x, "{body}");
    }
    // The name keeps the type that the two sides meet at, so a later write of text does not fit it.
    for (one, other, ty) in [
        ("[1]", r#"["a"]"#, "array<variant>"),
        ("{a: 1}", r#"{a: "s"}"#, "{a: variant}"),
    ] {
        for body in [
            format!(r#"x = _raw == "r" ? {one} : {other};"#),
            format!(r#"if (_raw == "r") {{ x = {one}; }} else {{ x = {other}; }}"#),
        ] {
            let rows = run(&ok(vec![code(0, &body)]), &["r", "s"]);
            for (row, value) in rows.iter().zip([one, other]) {
                assert_eq!(
                    row["x"],
                    run(&ok(vec![code(0, &format!("x = {value};"))]), &["r"])[0]["x"],
                    "{body}"
                );
            }
            let refused = err(vec![code(0, &format!(r#"{body} x = "none";"#))]);
            assert!(refused.contains(&format!("`x` is {ty}")), "{refused}");
        }
    }
    let sum = r#"let r = [{a: 1, b: 2}, {a: "s", b: 3}]; x = r[1].b + 1;"#;
    assert_eq!(run(&ok(vec![code(0, sum)]), &["r"])[0]["x"], json!(4));
    let lacking = r#"let r = [{a: 1, b: 2}, {a: "s", b: 3}]; x = r[0].c;"#;
    assert!(err(vec![code(0, lacking)]).contains("is not a field"));
}

/// Each record gives what it gives alone, in a batch whose masks are more than two words long.
#[test]
fn a_record_gives_in_a_batch_what_it_gives_alone() {
    let plan = ok(vec![
        code(0, &json("n: i64; s: str; xs: array<i64>;")),
        code(1, "if (n % 7 == 0) drop();"),
        guarded(2, "n % 3 == 0", code(3, "p = json(s);")),
        code(
            4,
            "let sum = 0; for (let x of xs) { if (x == n % 5) { continue; } sum = sum + x; } total = sum;",
        ),
        code(
            5,
            r#"try { if (n % 11 == 0) { drop(); } q: i64 = parseInt(s); } catch (e: NaN | CoercionRefused) { q = -n; }
               finally { done = n; }"#,
        ),
        code(6, "if (n % 2 == 0) { half = n / 2; } else { odd = 100 / (n % 5); }"),
    ]);
    let docs: Vec<String> = (0..130)
        .map(|n| {
            let s = if n % 4 == 0 {
                n.to_string()
            } else {
                format!("{{\\\"k\\\":{n}}}")
            };
            format!(r#"{{"n":{n},"s":"{s}","xs":[{},2,3]}}"#, n % 5)
        })
        .collect();
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let alone: Vec<Value> = docs.iter().flat_map(|doc| run(&plan, &[doc])).collect();
    assert_eq!(alone.len(), (0..130).filter(|n| n % 7 != 0 && n % 11 != 0).count());
    assert_eq!(run(&plan, &docs), alone);
}

/// A loop takes no trip on a dropped row: a dropped row's long array adds no wave, and an array method no element.
#[test]
fn a_loop_takes_no_trip_on_a_dropped_row() {
    let plan = ok(vec![
        code(0, &json("s: str; xs: array<i64>;")),
        code(1, r#"if (s == "x") drop();"#),
        code(
            2,
            "best: i64 = 0; for (let x of xs) { if (x > best) { best = x; } } r = xs.map(v => 10 / v);",
        ),
    ]);
    let live = r#"{"s":"y","xs":[1]}"#;
    let dropped = r#"{"s":"x","xs":[0,0,0]}"#;
    assert_eq!(
        function_calls(&plan, &[dropped, live], 2),
        function_calls(&plan, &[live], 2)
    );
    assert!(run_scoped_on(&plan, &[dropped, live], None).entries().is_empty());
}

/// A `catch` that rethrows leaves its exception counted, once; one that does not leaves it uncounted.
#[test]
fn a_rethrown_exception_counts_once_and_a_caught_one_not_at_all() {
    let count = |catch: &str| {
        let body = format!("try {{ n: i64 = parseInt(s); }} catch (e) {{ {catch} }}");
        let plan = ok(vec![code(0, &json("s: str;")), code(1, &body)]);
        let m = run_with_metrics(&plan, &[r#"{"s":"x"}"#, r#"{"s":"7"}"#]);
        counter(
            m.registry(),
            "smeltr_rows_errored_total",
            &[("pipeline", "0"), ("function", "1")],
        )
    };
    assert_eq!(count("throw e; throw e;"), Some(1));
    assert_eq!(count(""), None);
}

/// `if` and `for` nest in either order, with block scoping at every level.
#[test]
fn if_and_for_nest_in_either_order() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(
            1,
            r#"let evens = 0; penalty: i64 = null;
               for (let x of [1, 2, 3, 4, 5]) { if (x % 2 == 0) { evens = evens + 1; } }
               count = evens;
               if (status >= 400) {
                 let sum = 0;
                 for (let x of [10, 20]) { sum = sum + x; }
                 penalty = sum;
               }"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"status":200}"#, r#"{"status":500}"#]);
    assert_eq!(cols(&rows, &["count", "penalty"]), rows![[2, null], [2, 30]]);
}

// -- names across a dynamic parser ------------------------------------------

/// A name bound as paths is those paths to every reader after it, a dynamic parser between them included, and a copy
/// of the name is its bound leaves. A write under a name the parser left as a record key keeps the rest of that key:
/// `acc.total` makes `acc` an object, and the record's other keys under `acc` are its unclaimed fields.
#[test]
fn a_name_bound_as_paths_is_read_as_paths_across_a_parser() {
    let plan = ok(vec![
        code(0, "o = {a: 1};"),
        code(1, JSON),
        code(
            2,
            "q = o; acc.total = 0; for (let v of [1, 2]) { acc.total = acc.total + v; }
             empty = isNull(acc); whole = acc;",
        ),
    ]);
    let rows = run(&plan, &[r#"{"o":5,"acc":{"total":9,"more":1}}"#]);
    assert_eq!(
        cols(&rows, &["q", "empty", "whole"]),
        rows![[{"a": 1}, false, {"total": 3, "more": 1}]]
    );
}

/// A method's receiver is a read of its name, so a receiver nothing bound is a compile error of the step that calls
/// the method: on a closed record, not a field; after a JSON parse, a variant, whose type the method needs.
#[test]
fn a_methods_receiver_nothing_bound_is_a_compile_error() {
    let e = err(vec![code(1, "low = msg.toLowerCase();")]);
    assert!(e.contains("function 1: `msg` is not a field"), "{e}");
    let e = err(vec![code(0, JSON), code(1, "low = msg.toLowerCase();")]);
    assert!(e.contains("function 1: `msg` is a variant"), "{e}");
}

/// A write under an `if`, or in a loop body that runs no trips, leaves the value from before it where it does
/// not run: here, the value the parser declares.
#[test]
fn a_write_that_may_not_run_keeps_the_value_before_it() {
    let plan = ok(vec![
        code(0, &json("nums: array<i64>; host: str; last: i64; x: i64;")),
        code(1, r#"if (host == "a") { x = 1; }"#),
        code(2, "for (let v of nums) { last = v; } seen = last; kept = x;"),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"nums":[],"last":7,"x":5,"host":"b"}"#,
            r#"{"nums":[1,2],"last":7,"x":5,"host":"a"}"#,
        ],
    );
    assert_eq!(cols(&rows, &["seen", "kept"]), rows![[7, 5], [2, 1]]);
}

// -- `for` over a literal array ---------------------------------------------

/// A literal array unrolls in order, an empty one runs zero times, and the loop variable shadows then restores an outer field.
#[test]
fn a_for_over_a_literal_array_unrolls_at_compile_time() {
    let plan = ok(vec![
        code(0, "x = 1000;"),
        code(
            1,
            "let sum = 0; for (let x of [1, 2, 3]) { sum = sum + x; last = x; }
             for (let e of []) { sum = 100; }
             total = sum; z = x;",
        ),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["total", "last", "z"]), rows![[6, 3, 1000]]);
}

// -- `for` over a real array: `Op::ArrayFold` and `Op::Loop` ----------------

/// A single associative accumulator is `Op::ArrayFold`: vectorized, not a row barrier, with null read as false in `&&` and `||` and null-propagating concat.
#[test]
fn a_single_accumulator_loop_folds_without_a_row_barrier() {
    let sum = "let t = 0; for (let x of xs) { t = t + x; } out = t;";
    let all = "let a = true; for (let x of xs) { a = x && a; } out = a;";
    let cases: &[(&str, &str, Value)] = &[
        ("[1, 2, 3]", sum, json!(6)),
        ("[7]", sum, json!(7)),
        (
            "[2, 3, 4]",
            "let t = 1; for (let x of xs) { t = t * x; } out = t;",
            json!(24),
        ),
        (
            r#"["a", "b", "c"]"#,
            r#"let s = ""; for (let x of xs) { s = s + x; } out = s;"#,
            json!("abc"),
        ),
    ];
    // `a_loop_that_gathers_with_and_or_or_folds` tests whether these fold.
    let gathers: &[(&str, &str, Value)] = &[
        ("[true, null, false]", all, json!(false)),
        ("[true, null, true]", all, json!(false)),
        (
            "[false, null]",
            "let a: bool = null; for (let x of xs) { a = x || a; } out = a;",
            json!(false),
        ),
        (
            "[false, null, true]",
            "let a = false; for (let x of xs) { a = x || a; } out = a;",
            json!(true),
        ),
    ];
    let cases = cases.iter().map(|case| (true, case));
    for (folds, (xs, body, want)) in cases.chain(gathers.iter().map(|case| (false, case))) {
        let plan = ok(vec![code(0, &format!("xs = {xs};")), code(1, body)]);
        assert!(!folds || plan.barriers.is_empty(), "{xs} {body}: {:?}", plan.barriers);
        for got in cols(&run(&plan, &["{}", "{}"]), &["out"]) {
            if want.is_f64() {
                assert_eq!(got[0].as_f64(), want.as_f64(), "{xs} {body}");
            } else {
                assert_eq!(got[0], *want, "{xs} {body}");
            }
        }
    }
}

/// A loop that gathers with `&&` or `||` should fold, and none does yet. This test fails on the day that one does. Then
/// check the fold against what follows, and say in a test that the loop folds.
///
/// A fold runs every trip from a start that adds nothing, `true` for `&&` and `false` for `||`.
/// - `o = o && e` runs `e` only on the trips that start with `o` true, and `o = o || e` only on those that start with
///   it not true. The fold would run `e` on every trip. The value is the same, but what else `e` does is not. On
///   `{"xs":["0","z"]}`, `o = o && parseInt(x) > 0;` never reads `"z"`, and the fold would raise `CoercionRefused` on
///   it. An `e` that calls a function that writes a name would write it on too many trips.
/// - `o = e && o` and `o = e || o` would give the same values, writes and exceptions. They do not fold because of how
///   the plan has them. `e && o` is an `if` on `e` that gives `o` or null, and then an `&&` of `e` and that. The pass
///   takes the `if` for an overwrite, and no kernel folds the `&&` that reads it.
///
/// A null `o` reads as false in a trip, and stays null where the loop runs none.
#[test]
#[should_panic(expected = "no loop that gathers with `&&` or `||` folds")]
fn a_loop_that_gathers_with_and_or_or_folds() {
    let folds = |write: &&str| {
        let body = format!("let o = b; for (let x of xs) {{ {write} }} out = o;");
        let plan = ok(vec![code(0, &json("xs: array<str>; b: bool;")), code(1, &body)]);
        plan.barriers.is_empty()
    };
    let writes = [
        "o = o && parseInt(x) > 0;",
        "o = o || parseInt(x) > 0;",
        r#"o = x == "1" && o;"#,
        r#"o = x == "1" || o;"#,
    ];
    assert!(writes.iter().any(folds), "no loop that gathers with `&&` or `||` folds");
}

/// A body `fold_loops` leaves alone is `Op::Loop`: a declared row barrier that still computes across elements and rows.
#[test]
fn an_unrecognized_loop_body_is_a_row_barrier_and_still_computes() {
    let plan = ok(vec![code(0, "xs = [3, 1, 5, 2];"), code(1, ARGMAX)]);
    assert_eq!(plan.barriers.len(), 1, "{:?}", plan.barriers);
    for row in run(&plan, &["{}", "{}", "{}"]) {
        assert_eq!(row["top"], 5);
    }
}

/// A literal read only inside a loop body is rows, not one value. The body reads it from the wave, which gathers
/// it from the outer batch, so liveness marks it as read there and the writer is not told to keep a constant.
#[test]
fn a_literal_a_loop_body_reads_is_rows() {
    let plan = ok(vec![
        code(0, "xs = [3, 1, 5];"),
        code(
            1,
            r#"tag = "panw"; let best = -1; let seen = "";
               for (let x of xs) { if (x > best) { best = x; seen = tag; } }
               top = best; out = seen;"#,
        ),
    ]);
    assert_eq!(plan.barriers.len(), 1, "{:?}", plan.barriers);
    let tag = plan.provenance.iter().rfind(|o| o.name() == "tag").unwrap();
    let writer = plan
        .instrs
        .iter()
        .find(|i| i.out == tag.slot && matches!(i.op, Op::Eval { .. }))
        .expect("the literal's own instruction");
    assert!(!writer.constant_ok, "the loop body reads `tag`");
    for row in run(&plan, &["{}", "{}"]) {
        assert_eq!(row["out"], "panw");
        assert_eq!(row["top"], 5);
    }
}

/// The same for a `while` body. Its reads reach the outer batch through the same wave, so liveness marks them the
/// same way, and the two loop shapes cannot drift apart on this.
#[test]
fn a_literal_a_while_body_reads_is_rows() {
    let plan = ok(vec![code(
        0,
        r#"tag = "panw"; let i = 0; let seen = "";
           while (i < 3) { seen = tag; i = i + 1; }
           out = seen;"#,
    )]);
    let tag = plan.provenance.iter().rfind(|o| o.name() == "tag").unwrap();
    let writer = plan
        .instrs
        .iter()
        .find(|i| i.out == tag.slot && matches!(i.op, Op::Eval { .. }))
        .expect("the literal's own instruction");
    assert!(!writer.constant_ok, "the while body reads `tag`");
    for row in run(&plan, &["{}", "{}"]) {
        assert_eq!(row["out"], "panw");
    }
}

/// A row barrier's body instructions are counted once per wavefront step, not per element, and its own dispatch is not counted twice.
#[test]
fn a_row_barrier_bodys_metrics_count_steps_not_elements() {
    let plan = ok(vec![code(0, "xs = [3, 1, 5];"), code(1, ARGMAX)]);
    let (body_len, other) = foreach_shape(&plan, 1);
    let steps = 3;
    let recorded = function_calls(&plan, &["{}", "{}", "{}"], 1);
    assert_eq!(
        recorded,
        // `other` counts this step's instructions bar the loop; the loop dispatches once itself, which is also
        // where it is timed now.
        (other + 1 + steps * body_len) as u64,
        "3 rows x 3 elements is 9 element-executions but {steps} steps"
    );
}

/// A row barrier records `rows_in` as the batch width and `rows_out` as the rows its guard let through.
#[test]
fn a_row_barrier_records_rows_in_and_rows_out_for_guard_masked_rows() {
    let plan = ok(vec![
        code(0, &json("flag: bool;")),
        code(1, "xs = [1, 2, 3];"),
        code(4, "top: i64 = null;"),
        guarded(3, "flag", code(2, ARGMAX)),
    ]);
    let m = run_with_metrics(&plan, &[r#"{"flag":true}"#, r#"{"flag":false}"#, r#"{"flag":true}"#]);
    assert_eq!(function_metric(&m, "smeltr_rows_in_total", 2), 3);
    assert_eq!(function_metric(&m, "smeltr_rows_out_total", 2), 2);
}

/// Ragged rows each stop at their own last element, and `Str` results are reassembled in row order.
#[test]
fn ragged_rows_each_stop_at_their_own_last_element_in_row_order() {
    let plan = ok(vec![
        code(0, &json("parts: array<str>;")),
        code(
            1,
            r#"let acc = ""; let count = 0;
               for (let p of parts) { acc = acc + p; count = count + 1; }
               joined = acc; n = count;"#,
        ),
    ]);
    // Element counts 1/5/3/4: the finishing order is a 4-cycle, so a
    // permutation confused with its inverse moves rows.
    let rows = run(
        &plan,
        &[
            r#"{"parts":["a"]}"#,
            r#"{"parts":["b","c","d","e","f"]}"#,
            r#"{"parts":["g","h","i"]}"#,
            r#"{"parts":["j","k","l","m"]}"#,
        ],
    );
    assert_eq!(
        cols(&rows, &["joined", "n"]),
        rows![["a", 1], ["bcdef", 5], ["ghi", 3], ["jklm", 4],]
    );
}

/// An empty array runs no elements: accumulators bound to null stay null and the others keep their prior value.
#[test]
fn an_empty_array_runs_no_elements_and_retains() {
    let plan = ok(vec![
        nums(),
        code(1, "total = 100;"),
        code(
            2,
            "a: i64 = null; b: i64 = null; for (let x of nums) { a = x; b = a + 1; total = total + x; }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"nums":[]}"#, r#"{"nums":[5]}"#]);
    assert_eq!(
        cols(&rows, &["a", "b", "total"]),
        rows![[null, null, 100], [5, 6, 105],]
    );
}

/// A guarded assignment, a ternary and `??` blend an array of arrays per row, as they blend a flat one.
#[test]
fn a_blend_over_nested_arrays_picks_per_row() {
    let plan = ok(vec![
        code(
            0,
            &json("rowsOf: array<array<i64>>; other: array<array<i64>>; maybe: array<array<i64>>; c: bool;"),
        ),
        code(
            1,
            "picked = c ? other : [[0]]; either = maybe ?? other; if (c) { rowsOf = other; }",
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"rowsOf":[[1,2],[3]],"other":[[9]],"maybe":null,"c":true}"#,
            r#"{"rowsOf":[[4]],"other":[[5],[6,7]],"maybe":[[8],[]],"c":false}"#,
        ],
    );
    assert_eq!(rows[0]["rowsOf"], json!([[9]]));
    assert_eq!(rows[1]["rowsOf"], json!([[4]]));
    assert_eq!(rows[0]["picked"], json!([[9]]));
    assert_eq!(rows[1]["picked"], json!([[0]]));
    assert_eq!(rows[0]["either"], json!([[9]]));
    assert_eq!(rows[1]["either"], json!([[8], []]));
}

/// An array literal nests: an array of arrays, of objects, and of objects holding arrays. A null item is a null
/// element, and an `i64` beside an `f64` meets as a number at any depth.
#[test]
fn an_array_literal_nests() {
    let plan = ok(vec![
        code(0, &json("x: i64; f: f64;")),
        code(
            1,
            "grid = [[x, 2], [3]]; objs = [{k: x, xs: [x, 5]}, {k: 6, xs: [7]}]; holes = [[x], null]; \
             mixed = [[x], [f]]; second = grid[1]; past = grid[5]; \
             lens = grid.map(r => length(r)); long = grid.filter(r => length(r) > 1);",
        ),
    ]);
    let rows = run(&plan, &[r#"{"x":1,"f":2.5}"#, r#"{"f":0.5}"#]);
    assert_eq!(rows[0]["grid"], json!([[1, 2], [3]]));
    assert_eq!(rows[0]["second"], json!([3]));
    assert!(rows[0].get("past").is_none_or(Value::is_null), "{}", rows[0]);
    assert_eq!(rows[0]["lens"], json!([2, 1]));
    assert_eq!(rows[0]["long"], json!([[1, 2]]));
    assert_eq!(rows[1]["grid"], json!([[null, 2], [3]]));
    assert_eq!(rows[0]["objs"], json!([{"k": 1, "xs": [1, 5]}, {"k": 6, "xs": [7]}]));
    assert_eq!(rows[0]["holes"], json!([[1], null]));
    let mixed: Vec<Vec<f64>> = serde_json::from_value(rows[0]["mixed"].clone()).unwrap();
    assert_eq!(mixed, vec![vec![1.0], vec![2.5]]);
}

/// A declared array of objects whose objects hold arrays: an element read and a guarded write both carry the whole
/// element, its arrays included.
#[test]
fn an_array_of_objects_holding_arrays_reads_and_blends_whole() {
    let plan = ok(vec![
        code(0, &json("objs: array<{k: str, xs: array<i64>}>; c: bool;")),
        code(
            1,
            r#"first = objs[0]; last = objs[-1]; if (c) { objs = [{k: "z", xs: [0, 0]}]; }"#,
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"objs":[{"k":"a","xs":[1,2]},{"k":"b","xs":[]}],"c":true}"#,
            r#"{"objs":[{"k":"c","xs":[3]}],"c":false}"#,
        ],
    );
    assert_eq!(rows[0]["first"], json!({"k": "a", "xs": [1, 2]}));
    assert_eq!(rows[0]["last"], json!({"k": "b", "xs": []}));
    assert_eq!(rows[1]["first"], json!({"k": "c", "xs": [3]}));
    assert_eq!(rows[0]["objs"], json!([{"k": "z", "xs": [0, 0]}]));
    assert_eq!(rows[1]["objs"], json!([{"k": "c", "xs": [3]}]));
}

/// Nested row-barrier loops are correct at both levels, and a body reads outer fields (two scopes up included) from its own row.
#[test]
fn nested_row_barrier_loops_read_outer_fields_from_their_own_row() {
    let plan = ok(vec![
        code(0, &json("rowsOf: array<array<i64>>; mult: i64; label: str;")),
        code(
            1,
            r#"let total = 0; let cells = 0; let tag = ""; let tag2 = "";
               for (let r of rowsOf) {
                 tag = label;
                 for (let c of r) { total = total + c * mult; cells = cells + 1; tag2 = label; }
               }
               sum = total; n = cells; out = tag; out2 = tag2;"#,
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"rowsOf":[[1,2],[3]],"mult":10,"label":"a"}"#,
            r#"{"rowsOf":[[10,20,30]],"mult":100,"label":"b"}"#,
            r#"{"rowsOf":[[1],[1],[1],[1]],"mult":2,"label":"c"}"#,
        ],
    );
    assert_eq!(
        cols(&rows, &["sum", "n", "out", "out2"]),
        rows![[60, 3, "a", "a"], [6000, 3, "b", "b"], [8, 4, "c", "c"],]
    );
}

/// A row a loop's guard masks out retains its prior value while its neighbors run, for every loop shape.
#[test]
fn a_guarded_out_row_retains_while_its_neighbors_still_run() {
    let bodies = [
        "let t = 0; for (let x of nums) { t = t + x; } total = t;",
        "total = 0; count = 0; for (let x of nums) { total = total + x; count = count + 1; }",
        "total = 0; count = 0;
         while (count < length(nums)) { total = total + nums[count]; count = count + 1; }",
    ];
    for body in bodies {
        let plan = ok(vec![
            code(0, &json("nums: array<i64>; on: bool;")),
            code(1, "total = -1; count = -1;"),
            guarded(3, "on", code(2, body)),
        ]);
        let rows = run(
            &plan,
            &[
                r#"{"nums":[1,2,3],"on":true}"#,
                r#"{"nums":[9,9,9,9],"on":false}"#,
                r#"{"nums":[4,5],"on":true}"#,
            ],
        );
        assert_eq!(cols(&rows, &["total"]), rows![[6], [(-1)], [9]], "{body}");
        assert_eq!(rows[1]["count"], -1, "{body}");
    }
}

/// Accumulating a scalar field of a struct element is the supported shape.
#[test]
fn accumulating_a_field_of_a_struct_element_works() {
    let plan = ok(vec![
        code(0, &json("items: array<{n: i64}>;")),
        code(1, "let acc = 0; for (let t of items) { acc = acc + t.n; } out = acc;"),
    ]);
    assert_eq!(run(&plan, &[r#"{"items":[{"n":1},{"n":2},{"n":4}]}"#])[0]["out"], 7);
}

/// A loop's accumulators are every name its body binds outside the loop variable. A copy of a name that is paths binds
/// each path, and a path under the loop variable stays the variable's. A fold whose value reads the accumulator runs
/// per element, so each trip sees the one before.
#[test]
fn a_loops_accumulators_are_what_its_body_binds() {
    let plan = ok(vec![
        code(0, &json("nums: array<i64>; pairs: array<{key: str}>;")),
        code(
            1,
            "o.a = 1; o.b = 2; acc: {a: i64, b: i64, ...} = null; last: i64 = null; for (let x of nums) { acc = o; last = x; }
             for (let t of pairs) { t.tag = t.key; }
             total = 1; for (let x of nums) { total = total + total * x; }",
        ),
    ]);
    let (row, keys) = internal_keys(&plan, &[r#"{"nums":[1,2,3],"pairs":[{"key":"a"}]}"#]);
    assert_eq!(
        cols(&[row], &["acc", "last", "total"]),
        rows![[{"a": 1, "b": 2}, 3, 24]]
    );
    assert!(
        !keys.iter().any(|k| k == "t"),
        "the loop variable's path leaked: {keys:?}"
    );
}

// -- `map` and `filter` ------------------------------------------------------

/// `map` and `filter` map and filter every element vectorized, in either call syntax, may read outer fields, chain,
/// and sit inside a larger expression. Filtering everything out gives an empty array.
#[test]
fn map_and_filter_are_vectorized() {
    let cases: &[(&str, &str, Value)] = &[
        ("[1, 2, 3]", "out = xs.map(x => x * 2);", json!([2, 4, 6])),
        ("[1, 2, 3, 4]", "out = xs.filter(x => x % 2 == 0);", json!([2, 4])),
        ("[1, 2, 3]", "out = map(xs, x => x * 2);", json!([2, 4, 6])),
        ("[1, 2, 3]", "out = xs.map((x) => x * 2);", json!([2, 4, 6])),
        (
            "[1, 2, 3, 4]",
            "out = xs.filter(x => x > threshold).map(x => x + threshold);",
            json!([5, 6]),
        ),
        (
            "[1, 2, 3, 4]",
            "out = xs.map(x => x * 10).filter(x => x > 25);",
            json!([30, 40]),
        ),
        ("[1, 2, 3]", "out = xs.filter(x => x > 100);", json!([])),
        (r#"["a", "b"]"#, r#"out = xs.map(x => x + "!");"#, json!(["a!", "b!"])),
        ("[1, 2, 3, 4]", "out = length(xs.filter(x => x > 1)) + 1;", json!(4)),
        ("[1, 2, 3]", "let d = xs.map(x => x * 2); out = d;", json!([2, 4, 6])),
        ("[1, 2, 3]", "out = [9].map(x => x + 1);", json!([10])),
    ];
    for (xs, body, want) in cases {
        let plan = ok(vec![code(0, &format!("xs = {xs}; threshold = 2;")), code(1, body)]);
        assert_eq!(plan.barriers.len(), 0, "{body}: {:?}", plan.barriers);
        assert_eq!(run(&plan, &["{}"])[0]["out"], *want, "{body}");
    }
}

/// An element stays only where the predicate is a true Bool. A record whose value is not a bool is refused by the
/// declaration: the predicate reads null, keeps no element, and the batch runs on.
#[test]
fn a_filter_keeps_an_element_only_where_its_predicate_is_a_true_bool() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; flag: bool;")),
        code(1, "out = xs.filter(v => flag ?? false);"),
    ]);
    let bools = [
        r#"{"xs":[1,2],"flag":true}"#,
        r#"{"xs":[1,2],"flag":false}"#,
        r#"{"xs":[1,2]}"#,
    ];
    assert_eq!(cols(&run(&plan, &bools), &["out"]), rows![[[1, 2]], [[]], [[]]]);
    let text = [r#"{"xs":[1,2],"flag":"yes"}"#];
    assert_eq!(cols(&run(&plan, &text), &["out"]), rows![[[]]]);
    // One batch holding a Bool, a text and a number: the two that are no bool are refused, and the batch still runs.
    let mixed = [bools[0], text[0], r#"{"xs":[1,2],"flag":3}"#];
    assert_eq!(run(&plan, &mixed).len(), 3);
    let errors = run_scoped_on(&plan, &mixed, None);
    let refused: Vec<u32> = errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .map(|a| a.row)
        .collect();
    assert_eq!(refused, vec![1, 2], "{:?}", errors.entries());
}

/// A fold answers what the general loop answers: a row that runs no trip keeps the value from before it, whatever
/// its type. The second body of each pair adds a statement that reads the accumulator, which makes the loop a row
/// barrier.
#[test]
fn a_fold_answers_as_the_general_loop_does() {
    let docs = [r#"{"xs":[],"flag":true}"#, r#"{"xs":[2],"flag":true}"#];
    for update in ["a = v > 1 && a;", "a = v > 1 || a;", "a = v > 1;"] {
        let body =
            |extra: &str| format!("let a = flag ?? false; let n = 0; for (let v of xs) {{ {update}{extra} }} out = a;");
        let answers = |body: String, barriers: usize| {
            let plan = ok(vec![code(0, &json("xs: array<i64>; flag: bool;")), code(1, &body)]);
            assert_eq!(plan.barriers.len(), barriers, "{body}");
            run(&plan, &docs)
                .iter()
                .map(|r| r["out"].clone())
                .collect::<Vec<Value>>()
        };
        let (fold, general) = (answers(body(""), 0), answers(body(" if (a) { n = n + 1; }"), 1));
        assert_eq!(fold, general, "{update}");
        assert_eq!(fold[0], json!(true), "{update}");
    }
}

/// An arrow's parameter is an element, not a field: nothing the arrow binds is live after it, and a dotted read
/// through the parameter reaches into the element.
#[test]
fn an_arrow_parameter_is_not_a_field() {
    let plan = ok(vec![
        code(0, &json("items: array<{n: i64, tag: str}>;")),
        code(1, r#"out = items.filter(it => it.n > 1).map(it => it.tag + "!");"#),
    ]);
    assert!(plan.tree.get("it").is_none(), "{:?}", plan.tree.leaves());
    let doc = r#"{"items":[{"n":1,"tag":"a"},{"n":2,"tag":"b"},{"n":3,"tag":"c"}]}"#;
    assert_eq!(run(&plan, &[doc])[0]["out"], json!(["b!", "c!"]));
}

/// A `for` whose accumulator reads a `filter` folds, with the `filter`'s own loop inside it running once per element.
#[test]
fn a_loop_accumulating_a_filtered_length_folds() {
    let plan = ok(vec![
        code(0, &json("groups: array<{xs: array<i64>}>;")),
        code(
            1,
            "let n = 0; for (let g of groups) { n = n + length(g.xs.filter(x => x > 1)); } out = n;",
        ),
    ]);
    assert!(plan.barriers.is_empty());
    let doc = r#"{"groups":[{"xs":[1,2,3]},{"xs":[5]},{"xs":[0]}]}"#;
    assert_eq!(run(&plan, &[doc])[0]["out"], json!(3));
}

/// A trip may add to the value that an accumulator had before a write, where nothing uses the write.
#[test]
fn a_loop_that_adds_to_an_older_value_of_its_accumulator_folds() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let n = 0; for (let x of xs) { let t = n; n = n + 100; n = t + x; } out = n;",
        ),
    ]);
    assert!(plan.barriers.is_empty());
    assert_eq!(run(&plan, &[r#"{"xs":[1,2,3]}"#])[0]["out"], json!(6));
}

/// A guarded map gives a masked row null, and so does a guarded `Array` assignment.
#[test]
fn a_guarded_array_assignment_blends_per_row() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(1, "xs = [1, 2, 3];"),
        code(4, "out: array<i64> = null; count: i64 = null;"),
        guarded(
            3,
            "status >= 400",
            code(2, "let d = xs.map(x => x * 2); out = d; count = length(d);"),
        ),
    ]);
    let rows = run(&plan, &[r#"{"status":500}"#, r#"{"status":100}"#]);
    assert_eq!(cols(&rows, &["out", "count"]), rows![[[2, 4, 6], 3], [null, null]]);
}

/// A struct field whose name holds a dot is one key: it serializes as written, and a field named by its head is
/// another key beside it.
#[test]
fn a_dotted_struct_field_serializes_as_one_key() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(
            1,
            r#"out = n > 0 ? {"a.b": 1, "a.c": 2, d: 3} : {"a.b": 4, "a.c": 5, d: 6};"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"n":1}"#, r#"{"n":-1}"#]);
    assert_eq!(rows[0]["out"], json!({"a.b": 1, "a.c": 2, "d": 3}));
    assert_eq!(rows[1]["out"], json!({"a.b": 4, "a.c": 5, "d": 6}));

    // A literal's entries apply in order, and a later key replaces only the key of its own name: `a` and `a.b` are two
    // keys. A null field writes nothing.
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, r#"out = {"a.b": 1, a: null, "a.c": 2};"#),
    ]);
    let rows = run(&plan, &[r#"{"n":1}"#]);
    assert_eq!(rows[0]["out"], json!({"a.b": 1, "a.c": 2}));
    let plan = ok(vec![code(0, &json("n: i64;")), code(1, r#"out = {a: 2, "a.b": 3};"#)]);
    let rows = run(&plan, &[r#"{"n":1}"#]);
    assert_eq!(rows[0]["out"], json!({"a": 2, "a.b": 3}));

    // A key holding any number of dots is one key: the writer does not recurse on it.
    let deep = vec!["k"; 300].join(".");
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, &format!(r#"out = n > 0 ? {{"{deep}": 1}} : {{"{deep}": 2}};"#)),
    ]);
    let row = &run(&plan, &[r#"{"n":1}"#])[0];
    assert_eq!(row["out"], json!({ deep.clone(): 1 }));
}

/// An object literal nested past the bound gives its value, bound to a name or not.
#[test]
fn an_object_nested_past_the_bound_keeps_its_value() {
    let deep = (0..70).fold("1".to_string(), |inner, _| format!("{{k: {inner}}}"));
    let body = format!("a = {deep}; b = [{deep}];");
    let row = &run(&ok(vec![code(0, &body)]), &[r#"{"n":1}"#])[0];
    for value in [&row["a"], &row["b"][0]] {
        let text = value.to_string();
        assert!(text.contains(":1}") && text.matches('k').count() == 70, "{text}");
    }
}

/// A path of more steps than the nesting bound nests to the bound and keeps the rest as one key: a producer-controlled
/// path cannot recurse the writer off its stack.
#[test]
fn a_path_past_the_nesting_bound_keeps_the_rest_as_one_key() {
    let deep = vec!["k"; 300].join(".");
    let plan = ok(vec![code(0, &json("n: i64;")), code(1, &format!("flat.{deep} = 1;"))]);
    let row = &run(&plan, &[r#"{"n":1}"#])[0];
    let mut cur = &row["flat"];
    let mut levels = 1;
    while let Some(obj) = cur.as_object() {
        let (k, v) = obj.iter().next().expect("one key per level");
        levels += 1;
        if k.contains('.') {
            assert_eq!(*v, json!(1));
            break;
        }
        cur = v;
    }
    assert_eq!(levels, 64, "the last key sits at the nesting bound");
}

/// A local scopes its paths. `o.key` written under `let o` leaves with the block: it is not serialized, and an outer
/// field of that name is hidden inside the block and back after it.
#[test]
fn a_locals_dotted_children_leave_with_the_block() {
    let plan = ok(vec![
        code(0, JSON),
        code(
            1,
            r#"let o = {key: 1}; o.key = 5; o.extra = "x"; inner = o.key; whole = o;
               if (true) { let p = {key: 1}; p.key = 2; }"#,
        ),
    ]);
    let (row, keys) = internal_keys(&plan, &[r#"{"other":1}"#]);
    assert_eq!(cols(&[row], &["inner", "whole"]), rows![[5, {"key": 5, "extra": "x"}]]);
    assert!(
        !keys
            .iter()
            .any(|k| ["o", "p"].iter().any(|l| k == l || k.starts_with(&format!("{l}.")))),
        "a local leaked: {keys:?}"
    );

    // An outer field `o.key` is shadowed inside the block and read back after it.
    let plan = ok(vec![
        code(0, "o.key = \"outer\";"),
        code(1, r#"if (true) { let o = {key: "x"}; o.key = "inner"; } out = o.key;"#),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out"]), rows![["outer"]]);

    // So is an outer `p` itself, where the local's value binds only paths under it.
    let plan = ok(vec![
        code(0, &json("p: i64;")),
        code(
            1,
            "whole: {k: i64} = null; if (true) { let p = {k: 1}; whole = p; } after = p;",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"p":5}"#]), &["whole", "after"]),
        rows![[{"k": 1}, 5]]
    );
}

/// An object literal bound to a name is its paths: `o = {k: 1}` is `o.k = 1`, so a dotted write afterward is a
/// rebind of that slot and the output nests as it does for any flat name. A whole read copies leaf by leaf; in
/// expression position it is the struct the leaves make. A literal's leaves resolve before any binds, so a leaf may
/// read what the same assignment replaces. `{}` writes nothing.
#[test]
fn a_bound_object_literal_is_its_paths() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(
            1,
            r#"o = {key: 1, geo: {city: "a"}, tags: [1, 2]};
               o.key = 5; o.geo.country = "b"; o.extra.deep = true;
               whole = o; city = o.geo.city; n = length(o.tags);
               nothing = {}; oIsNull = o == null;
               p = {a: 7, b: 0}; p = {a: 1, b: p.a}; swapped = p.b;
               o.flag: str = null; if (status >= 400) { o.key = 9; o.flag = "x"; }"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"status":500}"#, r#"{"status":200}"#]);
    let want_o_hot =
        json!({"key": 9, "geo": {"city": "a", "country": "b"}, "tags": [1, 2], "extra": {"deep": true}, "flag": "x"});
    let want_o_cold = json!({"key": 5, "geo": {"city": "a", "country": "b"}, "tags": [1, 2], "extra": {"deep": true}});
    let want_whole = json!({"key": 5, "geo": {"city": "a", "country": "b"}, "tags": [1, 2], "extra": {"deep": true}});
    assert_eq!(rows[0]["o"], want_o_hot);
    assert_eq!(rows[1]["o"], want_o_cold);
    assert_eq!(rows[0]["whole"], want_whole, "a copy taken before the guarded writes");
    assert_eq!(
        cols(&rows, &["city", "n", "oIsNull", "swapped"]),
        rows![["a", 2, false, 7], ["a", 2, false, 7]]
    );
    assert!(rows[0].get("nothing").is_none(), "an empty literal writes nothing");
    assert!(
        !plan.instrs.iter().any(|i| matches!(i.out_ty, DataType::Struct(..))),
        "no struct slot for a bound literal"
    );
}

/// A literal's leaves are what every pass sees: a loop accumulates them, a fold takes a one-leaf literal, they stay
/// bound across a parser and move through a `Rename`, an early return seeds them, and `o["k"]` on a name that is paths
/// reads the leaf with the leaf's own type.
#[test]
fn a_literals_leaves_reach_every_pass() {
    let plan = ok(vec![
        nums(),
        code(
            1,
            "last: {value: i64} = null; for (let x of nums) { last = {value: x}; }
             acc.n = 0; for (let x of nums) { acc = {top: x, n: acc.n + 1}; }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"nums":[4,5,6]}"#]);
    assert_eq!(rows[0]["last"], json!({"value": 6}));
    assert_eq!(rows[0]["acc"], json!({"top": 6, "n": 3}));

    // An empty object ahead of the one leaf; a bracket read of the accumulator; a path written in one unrolled
    // iteration is gone in the next.
    let plan = ok(vec![
        nums(),
        code(
            1,
            r#"one: {value: i64} = null; for (let x of nums) { one = {empty: {}, value: x}; }
               acc.total = 0; for (let x of nums) { acc = {total: acc["total"] + x}; }
               for (let p of [{key: 1}, {key: 2}]) { if (p.key == 1) { p.tmp = "x"; } seen = p.tmp; }"#,
        ),
    ]);
    let (row, _) = internal_keys(&plan, &[r#"{"nums":[4,5,6]}"#]);
    assert_eq!(row["one"], json!({"value": 6}));
    assert_eq!(row["acc"], json!({"total": 15}));
    assert!(row.get("seen").is_none(), "{row}");

    // A whole read of the accumulator is a self-reference: the loop runs per element, and each trip sees the last. A
    // literal iterable is the enclosing scope's, so an item can name the variable it is about to shadow.
    let plan = ok(vec![code(
        0,
        "nums = [4, 5, 6]; acc.total: i64 = null; for (let x of nums) { acc = {total: isNull(acc) ? x : 0}; }
         first = {a: 1}; got: i64 = null; for (let first of [first]) { got = first.a; }",
    )]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(rows[0]["acc"], json!({"total": 0}));
    assert_eq!(rows[0]["got"], 1);
    assert_eq!(rows[0]["first"], json!({"a": 1}));

    let plan = ok(vec![
        code(0, "o = {a: 1}; r.b = 2;"),
        code(1, r#"i["k"] = {a: 4};"#),
        code(2, JSON),
        code(3, "move(r, r2); move(r2, s);"),
        code(4, "out = o.a + s.b + i.k.a;"),
    ]);
    assert_eq!(run(&plan, &[r#"{"z":0}"#])[0]["out"], 7);

    let plan = ok(vec![
        code(0, &json("n: i64; s: str;")),
        code(
            1,
            r#"function f(x: i64): {kind: str, extra: {deep: i64}} { if (x > 0) { return {kind: "pos", extra: {deep: 1}}; } return {kind: "neg"}; }
               out = f(n); dyn = {a: s}; up = toUpperCase(dyn["a"]);"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"n":1,"s":"hi"}"#, r#"{"n":-1,"s":"yo"}"#]);
    assert_eq!(rows[0]["out"], json!({"kind": "pos", "extra": {"deep": 1}}));
    assert_eq!(rows[1]["out"], json!({"kind": "neg"}));
    assert_eq!(cols(&rows, &["up"]), rows![["HI"], ["YO"]]);
}

/// A rename is literal. After `foo` becomes `source`, `source.ip` is the record's `foo.ip`, not the record's own
/// `source.ip`. Nothing is left under `foo`, so a read or a rename there finds null.
#[test]
fn a_rename_of_a_declared_name_moves_its_paths() {
    let foo = || code(0, &json("foo: {ip: str, port: i64, ...};"));
    let rename = || code(1, "move(foo, source);");
    let plan = ok(vec![foo(), rename(), code(2, "ip = source.ip;")]);
    let rows = run(
        &plan,
        &[r#"{"foo":{"ip":"1.2.3.4","port":80},"source":{"ip":"shadowed"}}"#],
    );
    assert_eq!(cols(&rows, &["ip"]), rows![["1.2.3.4"]]);
    let plan = ok(vec![foo(), rename(), code(2, "gone = foo.ip; move(foo.port, port);")]);
    let rows = run(&plan, &[r#"{"foo":{"ip":"1.2.3.4","port":80}}"#]);
    assert_eq!(cols(&rows, &["gone", "port"]), rows![[null, null]]);
}

/// A copy and a rename carry the paths bound under the name: `q.a`, `p.a` and `lit.n.a` are the record's `o.a`. A
/// parser after them writes the keys its input has over what they carried, the last write winning, and leaves the
/// rest. A local's copy leaves with its block, so on a closed record a read of it after the block is a compile error.
#[test]
fn a_copy_and_a_rename_carry_the_records_paths() {
    let doc = r#"{"o":{"a":"record"},"inner":"{\"q\":{\"a\":\"inner\"},\"p\":{\"a\":\"inner\"}}"}"#;
    let declared = || code(0, &json("o: {a: str, ...}; inner: str;"));
    let plan = ok(vec![
        declared(),
        code(
            1,
            "o.k = 1; q = o; lit = {n: o}; seen = o.a; local: str = null; if (true) { let l = o; local = l.a; }",
        ),
        code(2, "move(o, p);"),
        code(5, "qa0 = q.a; pa0 = p.a;"),
        code(3, "Object.assign($, json(inner));"),
        code(4, "qa = q.a; qk = q.k; pa = p.a; na = lit.n.a;"),
    ]);
    assert_eq!(
        cols(
            &run(&plan, &[doc]),
            &["seen", "local", "qa0", "pa0", "qa", "qk", "pa", "na"]
        ),
        rows![["record", "record", "record", "record", "inner", 1, "inner", "record"]]
    );
    let e = err(vec![
        code(0, "o = {a: \"record\"};"),
        code(1, "local: str = null; if (true) { let l = o; local = l.a; }"),
        code(2, "la = l.a;"),
    ]);
    assert!(e.contains("function 2: `l.a` is not a field"), "{e}");
}

/// An object literal's copies read every value before binding any, so `b` takes the `x.a` from before the assignment.
/// A local that holds a copy passes it on: `q.a` is `o`, as `l.a` was, until a later parse whose input has `q.a`
/// writes over it. `x` keeps its type, so `b` is a key among its unclaimed fields, which a later parse lays its own
/// keys beside. `y`'s quoted key `a.b` is one key beside `a`, so `y.a.b` is `o.b`.
#[test]
fn copies_in_one_assignment_apply_at_once_and_pass_through_locals() {
    let doc = r#"{"o":{"z":"o","b":{"z":"ob"}},"r":{"z":"r"},"x":{"a":{"z":"x"}},"inner":"{\"x\":{\"c\":{\"z\":\"inner\"}},\"q\":{\"a\":{\"z\":\"inner\"}}}"}"#;
    let plan = ok(vec![
        code(
            0,
            &json("o: {z: str, b: {z: str, ...}, ...}; r: {z: str, ...}; x: {a: {z: str, ...}, ...}; inner: str;"),
        ),
        code(
            1,
            "x = {a: o, b: x.a}; y = {\"a\": o, \"a.b\": r}; q: {a: {b: {z: str, ...}, z: str, ...}} = null; if (true) { let l = {a: o}; q = l; } qa0 = q.a.z;",
        ),
        code(2, "Object.assign($, json(inner));"),
        code(3, r#"xb = x.b.z; qa = q.a.z; yab = y.a.b.z; ydot = y["a.b"].z;"#),
    ]);
    assert_eq!(
        cols(&run(&plan, &[doc]), &["xb", "qa0", "qa", "yab", "ydot"]),
        rows![["x", "o", "inner", "ob", "r"]]
    );
}

/// A local's copy takes the name's leaves, and a path under the local is read from it. After the block, `l.a` is the
/// parser's field of that spelling.
#[test]
fn a_locals_copy_stays_in_its_scope() {
    let plan = ok(vec![
        code(0, &json("o: {k: i64, b: i64, ...}; l: {a: str, ...};")),
        code(1, "y: i64 = null; if (true) { let l = o; l.b = 1; y = l.k + l.b; }"),
        code(2, "out = l.a;"),
    ]);
    let rows = run(&plan, &[r#"{"o":{"k":1,"a":"o"},"l":{"a":"l"}}"#]);
    assert_eq!(cols(&rows, &["y", "out"]), rows![[2, "l"]]);
}

/// An eval's assignments are its step's writes in order, and a name is a value or an object, never both: `o.k` after
/// `o = 5` is a path under a scalar, which is a compile error of the step.
#[test]
fn an_eval_cannot_write_a_path_under_a_value_it_bound() {
    let e = err(vec![code(0, "o = 5; o.k = 1;")]);
    assert!(e.contains("function 0: `o` is i64 and has no fields"), "{e}");
}

/// `move` moves a name's paths with it, whether or not the name has a slot of its own. Moving a name to itself
/// leaves it where it is.
#[test]
fn rename_moves_a_names_paths() {
    let plan = ok(vec![
        code(0, "o = {k: 1, n: {d: 2}}; s.x = 3;"),
        code(1, "move(o, o); move(o, q); move(s, t);"),
        code(2, "out = q.k + q.n.d + t.x;"),
    ]);
    let (row, keys) = internal_keys(&plan, &["{}"]);
    assert_eq!(row["out"], 6);
    assert_eq!(row["q"], json!({"k": 1, "n": {"d": 2}}));
    assert!(!keys.iter().any(|k| k == "o" || k == "s"), "{keys:?}");
}

/// A struct value exists where the data has one: a literal in expression position stays a struct, and a guarded
/// assignment of it blends against what the parser declares under the name, null where the record holds nothing. An
/// array element read by path is unchanged, and a path written under a `for` variable leaves with the loop.
#[test]
fn a_struct_value_stays_where_the_data_has_one() {
    let plan = ok(vec![
        code(0, &json("out: {k: i64, ...}; status: i64;")),
        guarded(2, "status >= 400", code(1, "out = status > 450 ? {a: 1} : {a: 2};")),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"status":500}"#,
            r#"{"status":200}"#,
            r#"{"status":200,"out":{"k":1}}"#,
        ],
    );
    assert_eq!(rows[0]["out"], json!({"a": 1}));
    assert!(rows[1].get("out").is_none(), "{}", rows[1]);
    assert_eq!(rows[2]["out"], json!({"k": 1}));

    let plan = ok(vec![
        pairs(),
        code(
            1,
            r#"keys = ""; for (let p of pairs) { p.tmp = p.key + "!"; keys = keys + p.tmp; } out = keys;"#,
        ),
    ]);
    let (row, keys) = internal_keys(
        &plan,
        &[r#"{"pairs":[{"key":"a","value":"1"},{"key":"b","value":"2"}]}"#],
    );
    assert_eq!(row["out"], "a!b!");
    assert!(
        !keys.iter().any(|k| k == "p" || k.starts_with("p.")),
        "a loop variable leaked: {keys:?}"
    );
}

/// An arrow's parameter hides an outer path of the same name: `x.key` inside the arrow is the element's field.
#[test]
fn an_arrow_parameter_hides_an_outer_path() {
    let plan = ok(vec![
        code(0, &json("items: array<{key: i64}>;")),
        code(1, "x.key = \"outer\";"),
        code(2, "out = items.map(x => x.key);"),
    ]);
    assert_eq!(
        run(&plan, &[r#"{"items":[{"key":1},{"key":2}]}"#])[0]["out"],
        json!([1, 2])
    );
}

// -- functions as values -----------------------------------------------------

/// A function is a value: an arrow bound with `let`, passed to a function and called there, with a block body, any
/// number of parameters, and no types written.
#[test]
fn a_function_is_a_value() {
    let plan = ok(vec![code(
        0,
        "let double = x => x * 2; let add = (a, b) => { let s = a + b; s }; let one = () => 1;
         function twice(f, v) { f(f(v)) }
         a = double(3); b = add(1, 2); c = one(); d = twice(double, 5); e = twice(x => x + 1, 5);",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["a", "b", "c", "d", "e"]),
        rows![[6, 3, 1, 20, 7]]
    );
}

/// An arrow reads the names where it was written, whatever the function it is passed to binds: a local of that
/// function, or the loop variable of the prelude's `map`.
#[test]
fn an_arrow_reads_the_names_where_it_was_written() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "function apply(f, v) { let x = 100; f(v) } let x = 1;
             a = apply(y => y + x, 1); b = xs.map(y => y + x);",
        ),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"xs":[1,2]}"#]), &["a", "b"]), rows![[2, [2, 3]]]);
}

/// A parameter holds its argument as the call found it: an arrow passed beside it that writes the name the argument
/// read changes the name, not the parameter.
#[test]
fn a_parameter_holds_its_argument_as_the_call_found_it() {
    let plan = ok(vec![code(
        0,
        "function g(v, f) { f(); v }
         function h() { let x = 1; let r = g(x, () => { x = 2; }); r }
         function k(p) { g(p, () => { p = 2; }) }
         function m() { let x = 1; let w = () => { x = 2; 0 }; let n = (v) => { w(); v }; n(x) }
         a = h(); b = k(1); c = m();",
    )]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["a", "b", "c"]), rows![[1, 1, 1]]);
}

/// A GUI step and the same step written as code give the same records and the same exceptions.
#[test]
fn a_step_and_its_code_agree() {
    let declared = |name: &str, format: Option<&str>| DeclaredField {
        name: name.into(),
        ty: format.map_or(DataType::I64, |_| DataType::DateTime),
        time_source: format.map(|format| TimeSource::Format(format.into())),
    };
    let parser = |kind| FunctionKind::Parser {
        input: "_raw".into(),
        into: "$".into(),
        kind,
        declared: vec![declared("n", None)],
    };
    let outcome = |step: Step, docs: &[&str], first: &str| {
        let plan = ok(vec![code(0, first), step]);
        let errors = run_scoped_on(&plan, docs, None);
        let mut rows = run(&plan, docs);
        for row in &mut rows {
            // Its message names the local that the parse is written to, which the step has no name for.
            row.as_object_mut().unwrap().remove("smeltr");
        }
        let exceptions = errors.entries().iter().map(|e| (e.row, e.kind.clone()));
        (rows, exceptions.collect::<Vec<_>>())
    };

    let split_dots = false;
    let csv = CsvConfig {
        headers: vec![Some("n".into()), Some("s".into())],
        split_dots,
        ..CsvConfig::default()
    };
    let grok = GrokConfig {
        patterns: vec!["%{WORD:n} %{WORD:s}".into()],
        custom_patterns: Vec::new(),
        split_dots,
    };
    let kv = KvConfig {
        split_dots,
        ..KvConfig::default()
    };
    let as_n = "as {n: i64, ...}";
    let parsers = [
        (
            ParserKind::Json { split_dots },
            "json(_raw, {splitDots: false})",
            [r#"{"n": "1", "s": "a"}"#, r#"{"n": "x"}"#, "no"],
        ),
        (
            ParserKind::Xml { split_dots },
            "xml(_raw, {splitDots: false})",
            ["<r><n>1</n><s>a</s></r>", "<r><n>x</n></r>", "no"],
        ),
        (
            ParserKind::Cef { split_dots },
            "cef(_raw, {splitDots: false})",
            ["CEF:0|a|b|c|d|e|5|n=1 s=a", "CEF:0|a|b|c|d|e|5|n=x", "no"],
        ),
        (
            ParserKind::Csv(csv),
            r#"csv(_raw, ["n", "s"], {splitDots: false})"#,
            ["1,a", "x,b", "2"],
        ),
        (
            ParserKind::KeyValue(kv),
            "kv(_raw, {splitDots: false})",
            ["n=1 s=a", "n=x", "no"],
        ),
        (
            ParserKind::Grok(grok),
            r#"grok(_raw, ["%{WORD:n} %{WORD:s}"], {splitDots: false})"#,
            ["1 a", "x b", "no"],
        ),
    ];
    for (kind, call, docs) in parsers {
        let want = outcome(code(1, &format!("Object.assign($, {call} {as_n});")), &docs, "");
        assert!(!want.1.is_empty(), "{call} raised nothing");
        assert_eq!(outcome(func(1, parser(kind)), &docs, ""), want, "{call}");
    }

    let times = FunctionKind::Parser {
        input: "_raw".into(),
        into: "o".into(),
        kind: ParserKind::Json { split_dots },
        declared: vec![declared("n", None), declared("t", Some("%Y-%m-%d"))],
    };
    let steps = [
        (
            times,
            r#"let p = json(_raw) as {n: i64, t: str, ...}; p.t := parseTime(p.t, "%Y-%m-%d"); Object.assign(o, p);"#,
        ),
        (
            FunctionKind::Eval {
                assignments: vec![("a".into(), "s as i64".into()), ("b".into(), "a / n".into())],
            },
            "a = s as i64; b = a / n;",
        ),
        (
            FunctionKind::Drop {
                cond: "1 / n == 1".into(),
            },
            "if (1 / n == 1) { drop(); }",
        ),
        (
            FunctionKind::Rename {
                pairs: vec![("s".into(), "o.s".into()), ("xs".into(), "n".into())],
            },
            "move(s, o.s); move(xs, n);",
        ),
        (
            FunctionKind::Remove {
                fields: vec!["s".into(), "o.k".into()],
            },
            "delete(s); delete(o.k);",
        ),
        (
            FunctionKind::Unroll {
                field: "xs".into(),
                keep_parent_fields: true,
            },
            "unroll(xs, true);",
        ),
    ];
    let docs = [
        r#"{"n": 1, "s": "4", "t": "2026-01-02", "xs": [1, 2], "o": {"k": 1}}"#,
        r#"{"n": 0, "s": "x", "t": "no", "xs": [], "o": {"k": 1}}"#,
    ];
    let first = "Object.assign($, json(_raw) as {n: i64, s: str, t: str, xs: array<i64>, o: {k: i64, ...}, ...});";
    for (step, body) in steps {
        let got = outcome(func(1, step), &docs, first);
        assert_eq!(got, outcome(code(1, body), &docs, first), "{body}");
    }
}

/// An Eval step's assignment is a one-line code block: it calls a function as code does.
#[test]
fn an_eval_assignment_calls_functions_as_code_does() {
    let eval = FunctionKind::Eval {
        assignments: vec![("out".into(), "xs.map(x => x * 2)".into())],
    };
    let plan = ok(vec![code(0, &json("xs: array<i64>;")), func(1, eval)]);
    assert_eq!(run(&plan, &[r#"{"xs":[1,2]}"#])[0]["out"], json!([2, 4]));
}

/// `&&`, `||` and `??` give what they give without a call on their right, which runs only on the rows their left
/// leaves undecided: null reads as false.
#[test]
fn a_logical_operator_over_a_call_reads_null_as_false() {
    let plan = ok(vec![
        code(0, &json("c: bool;")),
        code(
            1,
            "function yes() { let x = true; x } a = c && yes(); o = c || yes(); n = c ?? yes();",
        ),
    ]);
    let rows = run(&plan, &[r#"{}"#, r#"{"c":false}"#, r#"{"c":true}"#]);
    assert_eq!(
        cols(&rows, &["a", "o", "n"]),
        rows![[false, true, true], [false, true, false], [true, true, true]]
    );
}

/// A function's `let` holds from where it is written to the end of its block, as one in code does: outside the block
/// the name is the one around it.
#[test]
fn a_functions_let_is_scoped_to_its_block() {
    let plan = ok(vec![code(
        0,
        "let t = true; let x = 1;
         let f = () => { if (t) { let x = 2; } x };
         function g(h) { let x = 5; if (t) { let x = 7; } h() + x }
         function cnt(n, h, acc) { let x = 100; if (n == 0) { return acc; } return cnt(n - 1, h, h(acc)); }
         a = f(); b = g(() => x); c = cnt(3, (v) => v + x, 0);",
    )]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["a", "b", "c"]), rows![[1, 6, 3]]);
}

/// A function's `let` of an arrow names a function at any depth of its body, as it does at the top.
#[test]
fn a_function_names_an_arrow_at_any_depth() {
    let plan = ok(vec![code(
        0,
        "function f(v) { let r = 0; if (v > 0) { let h = (y) => y + 1; r = h(v); } r } out = f(2);",
    )]);
    assert_eq!(run(&plan, &["{}"])[0]["out"], json!(3));
}

/// `map` and `filter` take any element and give any value: a nested array, an object, a chain of them. A row whose
/// array is empty gives an empty array, and one whose array is null gives null.
#[test]
fn map_and_filter_take_and_give_any_value() {
    let plan = ok(vec![
        code(0, &json("grid: array<array<i64>>; xs: array<i64>;")),
        code(
            1,
            r#"doubled = grid.map(r => r.map(x => x * 2));
               objects = xs.map(x => ({n: x, big: x > 1}));
               names = xs.filter(x => x > 1).map(x => "n" + toString(x));"#,
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"grid":[[1,2],[3]],"xs":[1,2,3]}"#,
            r#"{"grid":[],"xs":[]}"#,
            r#"{"grid":null,"xs":null}"#,
        ],
    );
    assert_eq!(
        cols(&rows, &["doubled", "objects", "names"]),
        rows![
            [
                [[2, 4], [6]],
                [{"n": 1, "big": false}, {"n": 2, "big": true}, {"n": 3, "big": true}],
                ["n2", "n3"]
            ],
            [[], [], []],
            [null, null, null]
        ]
    );
}

/// A loop that appends to an array, under an `if` or not, is one vectorized fold, not a row barrier, and appends after
/// what the array held.
#[test]
fn a_loop_that_pushes_is_a_fold() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let o: array<i64> = [7]; for (let x of xs) { if (x > 1) { o = push(o, x * 10); } } out = o;",
        ),
    ]);
    assert_eq!(plan.barriers.len(), 0, "{:?}", plan.barriers);
    assert!(plan.instrs.iter().any(|i| matches!(i.op, Op::ArrayFold(_))));
    assert_eq!(run(&plan, &[r#"{"xs":[1,2,3]}"#])[0]["out"], json!([7, 20, 30]));
}

/// A call standing alone runs for what it writes, and its value is dropped.
#[test]
fn a_call_alone_is_a_statement() {
    let plan = ok(vec![code(
        0,
        "let n = 0; function bump() { n = n + 1; } function note(x) { seen = x; x + 1 } bump(); bump(); note(3); out = n;",
    )]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out", "seen"]), rows![[2, 3]]);
}

/// A name that holds a function holds nothing else, and a function passed to itself is recursion, which has no bounded
/// expansion.
#[test]
fn a_function_value_is_refused_where_it_cannot_be_one() {
    for (body, want) in [
        ("let f = x => x; f = 3;", "names a function"),
        ("let f = x => x; out = f;", "is a function"),
        (
            "function apply(g, v) { return g(g, v); } out = apply((h, v) => h(h, v), 1);",
            "calls itself",
        ),
    ] {
        let e = err(vec![code(0, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// Functions calling the next twice over double at every level, within the nesting bound. The count of calls inlined
/// is bounded too, so the expansion is refused rather than built.
#[test]
fn a_doubling_call_chain_is_refused_before_it_is_built() {
    let last = 20;
    let mut body = String::from("function f20() { return 1; } ");
    for n in (0..last).rev() {
        body.push_str(&format!("function f{n}() {{ return f{m}() + f{m}(); }} ", m = n + 1));
    }
    body.push_str("out = f0();");
    let e = err(vec![code(0, &body)]);
    assert!(e.contains("calls inlined"), "{e}");
}

// -- names the bare form cannot spell ---------------------------------------

/// `$` is the root object, so `$.a` is the name `a`, whether it reads a field, a key only the row holds, or writes.
#[test]
fn a_path_under_the_root_is_the_name_it_spells() {
    let plan = ok(vec![
        code(0, &json("o: {a: str, ...};")),
        code(1, "x = $.o.a; u = $.t; $.y = $.o.a.length();"),
    ]);
    let rows = run(&plan, &[r#"{"o":{"a":"abc"},"t":5}"#]);
    assert_eq!(cols(&rows, &["x", "u", "y"]), rows![["abc", 5, 3]]);
}

/// `$["..."]` reads a field whose name holds a character a bare name cannot: ECS's `@timestamp`, a header's
/// `user-agent`, a dot. It is one key like any other, so an eval, a code block and an assignment all take it, and a
/// dot after it extends the name.
#[test]
fn a_quoted_name_reads_and_writes_a_field_a_bare_name_cannot_spell() {
    let plan = compile_ok(vec![
        code(
            0,
            &json(r#"$["geo-ip"]: {city: str, ...}; $["@timestamp"]: str; $["user-agent"]: str;"#),
        ),
        code(
            1,
            r#"stamp = $["@timestamp"]; ua = $["user-agent"].toUpperCase(); city = $["geo-ip"].city;"#,
        ),
        code(
            2,
            r#"
            $["x-y"] = $["user-agent"].length();
            $["src.port"] = 443;
            "#,
        ),
    ]);
    let mut env = Env::new();
    let mut b = Batch::new(&plan.slot_layout, 1, 0);
    seed_raw(
        &mut env,
        &mut b,
        &[r#"{"@timestamp":"2024-01-02T03:04:05Z","user-agent":"curl","geo-ip":{"city":"Oslo"}}"#],
    );
    let rows = env.run(&plan, &mut b);
    let doc = parsed(&rows[0]);
    assert_eq!(doc["stamp"], serde_json::json!("2024-01-02T03:04:05Z"), "{doc}");
    assert_eq!(doc["ua"], serde_json::json!("CURL"), "{doc}");
    assert_eq!(doc["city"], serde_json::json!("Oslo"), "{doc}");
    assert_eq!(doc["x-y"], serde_json::json!(4), "{doc}");
    assert_eq!(doc["src.port"], serde_json::json!(443), "{doc}");
    assert!(doc.get("src").is_none(), "{doc}");
    assert!(env.errors.entries().is_empty(), "{:?}", env.errors.entries());
    b.reclaim(&mut env.pool);
}

/// The name is an ordinary string literal, so every key JSON can hold is reachable: a space, a quote, a backslash,
/// a dot, a character outside ASCII, a `$`-sign name, an empty name. A declared name spells a key holding any of
/// `.` `[` `]` `"` `\` or none at all as a JSON string in brackets.
#[test]
fn a_quoted_name_holds_any_json_key() {
    let plan = compile_ok(vec![
        parse(
            0,
            &[
                ("first name", DataType::I64),
                (r#"["say \"hi\""]"#, DataType::I64),
                (r#"["a\\b"]"#, DataType::I64),
                (r#"["x.y"]"#, DataType::I64),
                ("naïve ☃", DataType::I64),
                (r#"[""]"#, DataType::I64),
            ],
        ),
        code(
            1,
            r#"space = $["first name"]; quote = $["say \"hi\""]; slash = $["a\\b"]; dot = $["x.y"];
               uni = $["naïve ☃"]; esc = $["na\u00efve ☃"]; empty = $[""];"#,
        ),
    ]);
    let mut env = Env::new();
    let mut b = Batch::new(&plan.slot_layout, 1, 0);
    seed_raw(
        &mut env,
        &mut b,
        &[r#"{"first name":1,"say \"hi\"":2,"a\\b":3,"naïve ☃":4,"":5,"x.y":6}"#],
    );
    let rows = env.run(&plan, &mut b);
    let doc = parsed(&rows[0]);
    for (field, want) in [
        ("space", 1),
        ("quote", 2),
        ("slash", 3),
        ("dot", 6),
        ("uni", 4),
        ("esc", 4),
        ("empty", 5),
    ] {
        assert_eq!(doc[field], json!(want), "`{field}`: {doc}");
    }
    assert!(env.errors.entries().is_empty(), "{:?}", env.errors.entries());
    b.reclaim(&mut env.pool);
}

/// The bare spelling is a compile error that says how to write it.
#[test]
fn a_bare_name_with_an_at_sign_is_refused_with_the_quoted_form() {
    let error = compile_err(vec![code(0, "stamp = @timestamp;")]);
    assert!(error.message.contains(r#"$["@timestamp"]"#), "{error:?}");
}

// -- split / push / parseInt / null comparison ------------------------------

/// `split` builds a per-row array; method syntax desugars to it; an empty delimiter splits into characters, as in JS;
/// null propagates.
#[test]
fn split_builds_an_array_from_a_string() {
    let plan = ok(vec![
        code(0, &json("absent: str;")),
        code(
            1,
            "parts = split(\"a,b,c\", \",\"); method = \"a,b,c\".split(\",\"); chars = split(\"abc\", \"\"); missing = split(absent, \",\");",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["parts", "method", "chars", "missing"]),
        rows![[["a", "b", "c"], ["a", "b", "c"], ["a", "b", "c"], null]]
    );
}

/// `push` treats a null array as empty and accumulates across independently guarded steps; a row matching no guard has
/// no array.
#[test]
fn push_accumulates_across_independently_guarded_steps() {
    let plan = ok(vec![
        code(0, &json("kind: str; tags: array<str>;")),
        guarded(
            3,
            "kind == \"a\" || kind == \"ab\"",
            code(1, "tags = push(tags, \"from-a\");"),
        ),
        guarded(
            4,
            "kind == \"b\" || kind == \"ab\"",
            code(2, "tags = push(tags, \"from-b\");"),
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"kind": "a"}"#,
            r#"{"kind": "b"}"#,
            r#"{"kind": "ab"}"#,
            r#"{"kind": "none"}"#,
        ],
    );
    assert_eq!(
        cols(&rows, &["tags"]),
        rows![[["from-a"]], [["from-b"]], [["from-a", "from-b"]], [null]]
    );
}

/// An array branch a row did not take is null, as any other type's is: `== null` is true on it and `??` falls
/// through it.
#[test]
fn an_array_branch_a_row_did_not_take_is_null() {
    let plan = ok(vec![
        code(0, &json("flag: bool; xs: array<i64>;")),
        code(1, "r = flag ? null : xs; gone = r == null; n = r ?? [9];"),
    ]);
    let rows = run(&plan, &[r#"{"flag":true,"xs":[1]}"#, r#"{"flag":false,"xs":[1]}"#]);
    assert_eq!(
        cols(&rows, &["r", "gone", "n"]),
        rows![[null, true, [9]], [[1], false, [1]]]
    );
}

/// `[]` is an empty array, a value: it is written, it has a length, and `??` keeps it.
#[test]
fn an_empty_array_literal_is_a_value_not_null() {
    let plan = ok(vec![code(
        0,
        "x: array<i64> = []; n = length([]); gone = isNull([]); kept = [] ?? [9]; none = [] == null;
         both: array<i64> = [] + [];
         s: str = [] as str;",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["x", "n", "gone", "kept", "none", "both", "s"]),
        rows![[[], 0, false, [], false, [], "[]"]]
    );
}

/// `[]` takes the element type of the array it meets: a ternary's other branch, `+`, `concat`, `??`, a pushed value, a
/// typed assignment, an argument and a return.
#[test]
fn an_empty_array_takes_the_element_type_it_meets() {
    let plan = ok(vec![
        code(0, &json("flag: bool; tags: array<str>;")),
        code(
            1,
            "function first(xs: array<str>): array<str> { return xs; }
             function none(): array<i64> { return []; }
             a = flag ? [] : [\"x\"]; a2 = push(a, \"w\");
             b = [] + [\"y\"]; c = concat([], [\"z\"]); d = push([], true);
             e: array<str> = []; f = [[], [1]]; g = tags ?? [];
             h = first([]); i = none();",
        ),
    ]);
    let rows = run(&plan, &[r#"{"flag":true,"tags":["t"]}"#, r#"{"flag":false}"#]);
    assert_eq!(
        cols(&rows, &["a", "a2", "b", "c", "d", "e", "f", "g", "h", "i"]),
        rows![
            [[], ["w"], ["y"], ["z"], [true], [], [[], [1]], ["t"], [], []],
            [["x"], ["x", "w"], ["y"], ["z"], [true], [], [[], [1]], [], [], []],
        ]
    );
}

/// An array that holds no element has no say in the element type a kernel builds, whatever its column's own type: a
/// declared array that is empty on every row of the batch meets `[]`, and a pushed value still decides.
#[test]
fn an_array_holding_no_element_leaves_the_element_type_to_the_rest() {
    let plan = ok(vec![
        code(0, &json("flag: bool; tags: array<str>;")),
        code(
            1,
            "out = flag ? [] : tags; out2 = push(out, \"p\"); c = concat([], tags); c2 = push(c, \"q\");
             n = tags ?? []; n2 = push(n, \"r\");",
        ),
    ]);
    let rows = run(&plan, &[r#"{"flag":true,"tags":[]}"#, r#"{"flag":false,"tags":[]}"#]);
    assert_eq!(
        cols(&rows, &["out", "out2", "c", "c2", "n", "n2"]),
        rows![[[], ["p"], [], ["q"], [], ["r"]], [[], ["p"], [], ["q"], [], ["r"]],]
    );
}

/// `[]` is an array: it meets nothing else, so a ternary over `[]` and text is a variant, and a loop, which
/// accumulates no array, cannot start from one.
#[test]
fn an_empty_array_meets_nothing_but_an_array() {
    let plan = ok(vec![code(0, &json("flag: bool;")), code(1, "x = flag ? [] : \"a\";")]);
    let x = plan.provenance.iter().rfind(|o| o.name() == "x").unwrap();
    assert_eq!(x.ty, DataType::Variant);
    assert_eq!(
        cols(&run(&plan, &[r#"{"flag":true}"#, r#"{"flag":false}"#]), &["x"]),
        rows![[[]], ["a"]]
    );
    for (body, want) in [
        ("x = [] + 1;", "operator + is not defined for array<null> and i64"),
        ("x: i64 = [];", "is i64, and `[]` is array<null>"),
        (
            "function f(s: str): str { return s; } x = f([]);",
            "argument `s` of `f` is str, and",
        ),
        (
            "function f(): str { return []; } x = f();",
            "the return of `f` is str, and",
        ),
        (
            "e: array<i64> = []; x = {...e};",
            "a spread takes an object, not array<i64>",
        ),
        (
            "let xs: array<i64> = []; for (let e of items) { xs = e; } out = xs;",
            "is array<i64>, and `e` is i64; to convert the value, write `xs = e as array<i64>`; to change the type of `xs`, \
             write `xs := e`",
        ),
    ] {
        let e = err(vec![code(0, &json("items: array<i64>;")), code(1, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// `null` and `[]` meet at any depth as they meet at the top: inside an array's element and an object's field, under a
/// ternary, `??`, `concat`, `push`, a declaration and an argument. The value that meets them keeps its own type, and
/// nothing is written as text.
#[test]
fn null_and_an_empty_array_meet_at_any_depth() {
    let plan = ok(vec![
        code(0, &json("flag: bool;")),
        code(
            1,
            "function count(xs: array<bool>): i64 { return length(xs); }
             a = flag ? {tags: []} : {tags: [\"x\"]}; b = flag ? {v: null} : {v: \"x\"};
             c = flag ? [null] : [\"x\"]; d = flag ? [[]] : [[\"x\"]];
             e = [{v: null}, {v: \"x\"}]; f = [{tags: []}, {tags: [\"x\"]}];
             g: array<bool> = [null]; h: {v: bool} = {v: null}; i = count([null]);
             j = concat([null], [\"x\"]); k = push([null], \"x\"); l = [null] ?? [\"x\"]; m = [[]] ?? [[\"x\"]];
             held: array<str> = [null]; n = flag ? held : [\"x\"];",
        ),
    ]);
    let rows = run(&plan, &[r#"{"flag":true}"#, r#"{"flag":false}"#]);
    assert_eq!(
        cols(&rows, &["a", "b", "c", "d", "n"]),
        rows![
            [{"tags": []}, null, [null], [[]], [null]],
            [{"tags": ["x"]}, {"v": "x"}, ["x"], [["x"]], ["x"]],
        ]
    );
    // The rest do not read `flag`. An object whose every field is null is nothing, so it is not written, in an array
    // or out of one.
    assert_eq!(
        cols(&rows[..1], &["e", "f", "g", "h", "i", "j", "k", "l", "m"]),
        rows![[
            [null, {"v": "x"}],
            [{"tags": []}, {"tags": ["x"]}],
            [null],
            null,
            1,
            [null, "x"],
            [null, "x"],
            [null],
            [[]]
        ]]
    );
}

/// `a[i] = x` writes position `i` of the array `a`, a negative `i` counting from the end. A null value clears the
/// position, which stays. The value is converted to the element type, and a declared array sized by `resize` holds
/// null at every position until one is written.
#[test]
fn an_element_write_sets_a_position() {
    let plan = ok(vec![code(
        0,
        "a = [1, 2, 3]; a[1] = 9; a[-1] = 7;
         b = [1, 2]; b[0] = null;
         c = [1.0, 2]; c[0] = 3;
         d: array<str> = resize([], 3); d[1] = \"x\"; d2 = push(d, \"y\");
         let e = [\"p\", \"q\"]; e[0] = \"z\"; f = e;
         g = [1]; g[parseInt(\"nope\")] = 5;",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["a", "b", "c", "d", "d2", "f", "g"]),
        rows![[
            [1, 9, 7],
            [null, 2],
            [3.0, 2.0],
            [null, "x", null],
            [null, "x", null, "y"],
            ["z", "q"],
            [1]
        ]]
    );
    // `parseInt("nope")` is the one failure: the null index writes nothing.
    let errors = run_scoped_on(&plan, &["{}"], None);
    assert!(
        matches!(errors.entries(), [a] if matches!(a.kind, ExceptionKind::CoercionRefused { .. })),
        "{:?}",
        errors.entries()
    );
    // An `f64` written into an `array<i64>` is refused; the message names the element and its `as`.
    let e = err(vec![code(0, "c = [1, 2]; c[0] = 2.5;")]);
    assert!(
        e.contains("is i64, and `2.5` is f64") && e.contains("`c[0] = 2.5 as i64`"),
        "{e}"
    );
}

/// Each row writes its own position, and a guarded write keeps the array from before it on the rows it skips.
#[test]
fn an_element_write_runs_per_row_and_under_a_guard() {
    let plan = ok(vec![
        code(0, &json("xs: array<str>; i: i64; flag: bool;")),
        code(1, "xs[i] = \"w\"; ys = [0, 0]; if (flag) { ys[i] = 1; }"),
    ]);
    let docs = [
        r#"{"xs":["a","b"],"i":0,"flag":true}"#,
        r#"{"xs":["a","b"],"i":-1,"flag":false}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["xs", "ys"]),
        rows![[["w", "b"], [1, 0]], [["a", "w"], [0, 0]]]
    );
}

/// An element write reaches an array inside a declared object, as a read of the same path does. A computed key on a
/// name bound to an open object keeps its old meaning: a loop that builds an object.
#[test]
fn an_element_write_reaches_a_declared_field_and_leaves_an_object_build_alone() {
    let plan = ok(vec![
        code(0, &json("m: {xs: array<i64>};")),
        code(1, "m.xs[0] = 1; n = m;"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"m":{"xs":[5,6]}}"#]), &["n"]),
        rows![[{"xs": [1, 6]}]]
    );

    let plan = ok(vec![
        pairs(),
        code(1, "obj: {...} = {}; for (let p of pairs) { obj[p.key] = p.value; }"),
    ]);
    let doc = r#"{"pairs":[{"key":"a","value":"1"},{"key":"b","value":"2"}]}"#;
    assert_eq!(cols(&run(&plan, &[doc]), &["obj"]), rows![[{"a": "1", "b": "2"}]]);
}

/// A position outside the array: the read is null, the write does nothing, and the row carries a warning. Rows inside
/// carry none.
#[test]
fn a_position_outside_the_array_warns() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; i: i64;")),
        code(1, "r = xs[i]; w = xs; w[i] = 0;"),
    ]);
    let docs = [
        r#"{"xs":[1,2],"i":1}"#,
        r#"{"xs":[1,2],"i":2}"#,
        r#"{"xs":[1,2],"i":-3}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["r", "w"]),
        rows![[2, [1, 0]], [null, [1, 2]], [null, [1, 2]]]
    );
    let warned: Vec<(u32, ExceptionKind)> = run_scoped_on(&plan, &docs, None)
        .entries()
        .iter()
        .map(|a| (a.row, a.kind.clone()))
        .collect();
    let outside = ExceptionKind::IndexOutOfRange;
    assert_eq!(
        warned,
        [
            (1, outside.clone()),
            (2, outside.clone()),
            (1, outside.clone()),
            (2, outside)
        ],
        "the read, then the write"
    );

    // A row answers only for the writes it runs: one a guard skips does not warn.
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; flag: bool;")),
        code(1, "if (flag) { xs[5] = 0; }"),
    ]);
    let docs = [r#"{"xs":[1],"flag":true}"#, r#"{"xs":[1],"flag":false}"#];
    let warned: Vec<u32> = run_scoped_on(&plan, &docs, None)
        .entries()
        .iter()
        .map(|a| a.row)
        .collect();
    assert_eq!(warned, [0]);
}

#[test]
fn a_position_outside_the_string_warns() {
    let plan = ok(vec![
        code(0, &json("s: str; i: i64;")),
        code(1, "r = s[i]; t = s.at(i);"),
    ]);
    let docs = [r#"{"s":"ab","i":1}"#, r#"{"s":"ab","i":2}"#, r#"{"s":"ab","i":-3}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["r", "t"]),
        rows![["b", "b"], [null, null], [null, null]]
    );
    let warned: Vec<(u32, ExceptionKind)> = run_scoped_on(&plan, &docs, None)
        .entries()
        .iter()
        .map(|a| (a.row, a.kind.clone()))
        .collect();
    let outside = ExceptionKind::IndexOutOfRange;
    assert_eq!(
        warned,
        [
            (1, outside.clone()),
            (2, outside.clone()),
            (1, outside.clone()),
            (2, outside)
        ]
    );
}

/// An element write needs an array it can read and a value its elements meet.
#[test]
fn an_element_write_needs_an_array_and_a_value_its_elements_meet() {
    for (body, want) in [
        (
            "for (let e of pairs) { xs[e.key] = e.value; } xs[0] = 1;",
            "an object's key is str, found i64",
        ),
        ("xs[0] = 1;", "an object's key is str, found i64"),
        ("a = [1]; a[0] = \"x\";", "`a[0]` is i64, and `\"x\"` is str"),
        ("a = [1]; a[\"0\" + \"\"] = 1;", "an index must be i64"),
        (
            "n = 1; n[0] = 1;",
            "writes a key of an object or a position of an array, and `n` is i64",
        ),
    ] {
        let e = err(vec![
            code(0, &json("ns: array<i64>; pairs: array<{key: str, value: str}>;")),
            code(1, body),
        ]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// An array's positions are its structure: a position may hold nothing, which reads as null and stays where it is. A
/// pushed null is a position too, as it is in `[1, null]`.
#[test]
fn a_null_position_stays_where_it_is() {
    let plan = ok(vec![code(
        0,
        "a = [null, 1]; n = length(a); b = push([null], \"x\"); c = push([1], null); e = at([null, 1], 1);",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["a", "n", "b", "c", "e"]),
        rows![[[null, 1], 2, [null, "x"], [1, null], 1]]
    );
}

/// A value of type `null` holds nothing, wherever a kernel makes it: an element read of `[]` or `[null]`, a slice, a
/// map or a loop over `[]`.
#[test]
fn a_null_typed_result_holds_nothing() {
    let plan = ok(vec![code(
        0,
        "a: i64 = at([], 0); b: i64 = [null][0]; c: array<i64> = [[]][0]; d: array<i64> = slice([], 1);
         e: array<i64> = [] + []; f: array<i64> = concat([], []); g: array<i64> = push(null, null);
         h = length([null]); let n = 0; for (let x of []) { n = n + 1; } i = n;
         k: i64 = null; m = k + 1;",
    )]);
    assert_eq!(
        cols(
            &run(&plan, &["{}"]),
            &["a", "b", "c", "d", "e", "f", "g", "h", "i", "m"]
        ),
        rows![[null, null, [], [], [], [], [null], 1, 0, null]]
    );
}

/// A typed assignment gives a value's null parts the stated type. A declaration of a bound name takes its value where
/// it fits, an i64 widening to f64, and is a compile error where it does not.
#[test]
fn a_typed_assignment_gives_null_parts_their_type() {
    let plan = ok(vec![code(
        0,
        "x: str = null; y: array<bool> = [null]; z: array<{v: str}> = [{v: null}]; z2 = push(y, true);",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["x", "y", "z", "z2"]),
        rows![[null, [null], [null], [null, true]]]
    );
    let plan = ok(vec![code(
        0,
        "p: array<{b: str, a: str}> = [{a: null, b: null}]; q: array<{b: str, a: str}> = [{a: \"s\", b: \"t\"}];",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["p", "q"]),
        rows![[[null], [{"a": "s", "b": "t"}]]],
        "an object type's fields meet by name, in any order"
    );
    let plan = ok(vec![code(0, "w = [1]; w: array<f64>;")]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["w"]), rows![[[1.0]]]);
    let e = err(vec![code(0, "x: i64 = null; x: str;")]);
    assert!(e.contains("`x` is str, and `x` is i64"), "{e}");
}

/// `x == null` / `x != null` are a nullness test, the exception to null propagation.
#[test]
fn comparing_against_the_null_literal_is_a_nullness_test() {
    let plan = ok(vec![
        code(0, &json("status: i64;")),
        code(5, "has: bool = null; missing: bool = null;"),
        guarded(3, "status != null", code(1, "has = true;")),
        guarded(4, "status == null", code(2, "missing = true;")),
    ]);
    let rows = run(&plan, &[r#"{"status": 200}"#, r#"{"other": 1}"#]);
    assert_eq!(cols(&rows, &["has", "missing"]), rows![[true, null], [null, true],]);
}

/// `parseInt` defaults to base 10, takes a radix, strips `0x` at 16, and is null for a bad radix or digit.
#[test]
fn parse_int_with_a_radix() {
    let plan = ok(vec![code(
        0,
        "ten = parseInt(\"42\"); hex = parseInt(\"ff\", 16); prefixed = parseInt(\"0xFF\", 16); octal = parseInt(\"777\", 8); binary = parseInt(\"1010\", 2); bad_radix = parseInt(\"12\", 1); bad_digit = parseInt(\"g\", 16);",
    )]);
    let keys = ["ten", "hex", "prefixed", "octal", "binary", "bad_radix", "bad_digit"];
    assert_eq!(
        cols(&run(&plan, &["{}"]), &keys),
        rows![[42, 255, 255, 511, 10, null, null,]]
    );
}

// -- open objects: read and written by key ----------------------------------

/// A loop writing a name declared open by a key only the row knows builds the object, by bracket or dot access,
/// whatever else its body does; the last duplicate key wins and an empty array leaves the name as declared, null.
#[test]
fn a_loop_writing_by_key_builds_an_open_object_from_pairs() {
    let docs = [
        r#"{"pairs": [{"key": "x", "value": "y"}, {"key": "a", "value": "b"}]}"#,
        r#"{"pairs": [{"key": "x", "value": "first"}, {"key": "x", "value": "second"}]}"#,
        r#"{"pairs": []}"#,
        r#"{"pairs": [{"key": "q", "value": "1"}]}"#,
    ];
    for body in [
        "for (let p of pairs) { obj[p[\"key\"]] = p[\"value\"]; }",
        "for (let p of pairs) { obj[p.key] = p.value; }",
        "for (let p of pairs) { let k = p.key; obj[k] = p.value; }",
    ] {
        let plan = ok(vec![pairs(), code(1, &format!("obj: {{...}} = null; {body}"))]);
        assert_eq!(
            cols(&run(&plan, &docs), &["obj"]),
            rows![
                [{"x": "y", "a": "b"}],
                [{"x": "second"}],
                [null],
                [{"q": "1"}],
            ],
            "{body}"
        );
    }
}

/// A guarded loop writing by key leaves the name null on the rows it skips: the null it was declared with.
#[test]
fn a_guarded_loop_writing_by_key_leaves_the_name_null_on_the_rows_it_skips() {
    let plan = ok(vec![
        pairs(),
        code(1, "flag = length(pairs) > 1;"),
        code(4, "obj: {...} = null;"),
        guarded(3, "flag", code(2, "for (let p of pairs) { obj[p.key] = p.value; }")),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"pairs": [{"key": "x", "value": "y"}, {"key": "a", "value": "b"}]}"#,
            r#"{"pairs": [{"key": "x", "value": "y"}]}"#,
        ],
    );
    assert_eq!(cols(&rows, &["obj"]), rows![[{"x": "y", "a": "b"}], [null]]);
}

/// A loop writing by key adds its keys to what an open target held, whether a step or a JSON parser declared it open.
/// A key naming the field `z` writes the field. A row the loop does not run, masked or with an empty array, keeps the
/// target whole. A target known to hold no other key, such as an object literal, takes the keys too.
#[test]
fn a_loop_writing_by_key_adds_to_what_its_target_held() {
    let docs = [
        r#"{"m": {"z": "0"}, "pairs": [{"key": "x", "value": "y"}]}"#,
        r#"{"m": {"z": "0"}, "pairs": [{"key": "z", "value": "new"}]}"#,
        r#"{"m": {"z": "0"}, "pairs": []}"#,
        r#"{"m": {"z": "0"}, "pairs": [{"key": "x", "value": "a"}, {"key": "q", "value": "b"}]}"#,
    ];
    let declared = |m: &str| {
        vec![code(
            0,
            &json(&format!("pairs: array<{{key: str, value: str}}>; m: {m};")),
        )]
    };
    let writes = [
        code(1, "flag = length(pairs) < 2;"),
        guarded(3, "flag", code(2, "for (let p of pairs) { m[p.key] = p.value; }")),
    ];
    let opened = vec![pairs(), code(4, "m: {z: str, ...} = {z: \"0\"};")];
    let built = vec![pairs(), code(4, "m = {z: \"0\"};")];
    let bound = vec![pairs(), code(4, "m: {z: str} = {z: \"0\"};")];
    for prior in [opened, declared("{z: str, ...}"), built, bound, declared("{z: str}")] {
        let label = format!("{prior:?}");
        let steps = prior.into_iter().chain(writes.clone()).collect();
        assert_eq!(
            cols(&run(&ok(steps), &docs), &["m"]),
            rows![
                [{"z": "0", "x": "y"}],
                [{"z": "new"}],
                [{"z": "0"}],
                [{"z": "0"}],
            ],
            "{label}"
        );
    }
}

/// A loop writing by key into a field of an object a JSON parser declared adds its keys to that field, which it
/// declared open, and a field the object lacks is declared open first.
/// A field of an object literal, which is known to hold no other key, takes the keys too.
#[test]
fn a_loop_writing_by_key_adds_to_an_open_field_of_a_declared_object() {
    let steps = |decl: &str, target: &str| {
        vec![
            code(
                0,
                &json("pairs: array<{key: str, value: str}>; m: {child: {z: str, ...}, w: str, ...};"),
            ),
            code(
                1,
                &format!("{decl} for (let p of pairs) {{ {target}[p.key] = p.value; }} k = {target};"),
            ),
        ]
    };
    let docs = [
        r#"{"m": {"child": {"z": "0"}, "w": "1"}, "pairs": [{"key": "x", "value": "y"}]}"#,
        r#"{"m": {"child": {"z": "0"}, "w": "1"}, "pairs": []}"#,
    ];
    let cases = [
        (
            "",
            "m.child",
            rows![
                [{"child": {"z": "0", "x": "y"}, "w": "1"}, {"z": "0", "x": "y"}],
                [{"child": {"z": "0"}, "w": "1"}, {"z": "0"}],
            ],
        ),
        (
            "m.other: {...} = null;",
            "m.other",
            rows![
                [{"child": {"z": "0"}, "w": "1", "other": {"x": "y"}}, {"x": "y"}],
                [{"child": {"z": "0"}, "w": "1"}, null],
            ],
        ),
    ];
    for (decl, target, want) in cases {
        let plan = ok(steps(decl, target));
        assert_eq!(cols(&run(&plan, &docs), &["m", "k"]), want, "{target}");
    }
    let closed = ok(vec![
        pairs(),
        code(
            1,
            "m: {child: {z: str}, w: str} = {child: {z: \"0\"}, w: \"1\"}; for (let p of pairs) { m.child[p.key] = p.value; }",
        ),
    ]);
    let doc = pairs_doc(&[("x", json!("y"))], json!({}));
    assert_eq!(
        cols(&run(&closed, &[&doc]), &["m"]),
        rows![[{"child": {"z": "0", "x": "y"}, "w": "1"}]]
    );
}

/// A keyed write in a loop inside another loop carries its keys from trip to trip, on a variant declared open as on a
/// name declared open, a variant not declared, and an object known to hold no other key.
#[test]
fn a_keyed_write_in_a_nested_loop_carries_its_keys_from_trip_to_trip() {
    let body = r#"let rows = ["a,b", "c"]; for (let r of rows) { for (let v of split(r, ",")) { t[v] = 1; } }"#;
    let plan = ok(vec![
        pairs(),
        build(1, "o"),
        code(2, &format!("t: {{...}} = o as {{...}}; {body}")),
    ]);
    let doc = pairs_doc(&[("z", json!("0"))], json!({}));
    assert_eq!(
        cols(&run(&plan, &[&doc]), &["t"]),
        rows![[{"z": "0", "a": 1, "b": 1, "c": 1}]]
    );
    let plan = ok(vec![code(0, &format!("t: {{...}} = null; {body}"))]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["t"]), rows![[{"a": 1, "b": 1, "c": 1}]]);
    // Under a variant and under a closed object.
    for (seed, z) in [("t = o;", json!("0")), ("t: {z: i64} = {z: 0};", json!(0))] {
        let plan = ok(vec![pairs(), build(1, "o"), code(2, &format!("{seed} {body}"))]);
        assert_eq!(
            cols(&run(&plan, &[&doc]), &["t"]),
            rows![[{"z": z, "a": 1, "b": 1, "c": 1}]],
            "{seed}"
        );
    }
}

/// After a loop writes an open object by key, a read by name finds what the row holds: the loop's write where it
/// wrote the key, whether the key named the field or an unclaimed key, and the base's value elsewhere.
#[test]
fn a_read_after_a_keyed_write_finds_what_the_row_holds() {
    let plan = ok(vec![
        pairs(),
        code(1, "m: {z: str, ...} = {z: \"0\"};"),
        code(2, "for (let p of pairs) { m[p.key] = p.value; }"),
        code(3, "n = m.z; k = m[\"someField\"];"),
    ]);
    let docs = [
        r#"{"pairs": [{"key": "z", "value": "new"}, {"key": "someField", "value": "s"}]}"#,
        r#"{"pairs": []}"#,
    ];
    assert_eq!(cols(&run(&plan, &docs), &["n", "k"]), rows![["new", "s"], ["0", null]]);
}

/// A key only the row knows may name any field of the target, so the value meets each field's type by the table: a
/// row whose key names a field no value of its type fits writes null there, with an exception.
#[test]
fn a_keyed_write_refuses_a_row_whose_field_the_value_does_not_fit() {
    let write = "for (let p of pairs) { m[p.key] = 5; }";
    let plan = ok(vec![
        code(0, &json("pairs: array<{key: str, value: str}>; m: {z: bool, ...};")),
        code(1, write),
    ]);
    let docs = [
        r#"{"pairs": [{"key": "z", "value": ""}], "m": {"z": true}}"#,
        r#"{"pairs": [{"key": "y", "value": ""}], "m": {"z": true}}"#,
    ];
    assert_eq!(cols(&run(&plan, &docs), &["m"]), rows![[null], [{"z": true, "y": 5}]]);
    let errors = run_scoped_on(&plan, &docs, None);
    let refused: Vec<(u32, String)> = errors
        .entries()
        .iter()
        .map(|a| (a.row, a.message(&plan.slot_names())))
        .collect();
    assert_eq!(refused, [(0, "5, which could not convert to bool in m.z".to_string())]);
}

/// An object keeps its type as a leaf does: a named write of a value that is no object is a compile error naming the
/// typed assignment, and a keyed write converts the value to the object on each row its key names it, a row that
/// refuses keeping the object, with an exception. A null takes the object out.
#[test]
fn an_object_keeps_its_type() {
    let decl = "o: {a: {x: i64}, b: i64, ...} = {a: {x: 1}, b: 2}; ";
    let e = err(vec![code(0, JSON), code(1, &format!("{decl}o.a = 5;"))]);
    assert!(
        e.contains("is {x: i64}, and `5` is i64; to change the type of `o.a`, write `o.a := 5`"),
        "{e}"
    );
    let plan = ok(vec![code(0, &json("k: str;")), code(1, &format!("{decl}o[k] = $.v;"))]);
    let docs = [
        r#"{"k": "a", "v": {"x": 9}}"#,
        r#"{"k": "a", "v": "z"}"#,
        r#"{"k": "b", "v": null}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["o"]),
        rows![[{"a": {"x": 9}, "b": 2}], [{"b": 2}], [{"a": {"x": 1}}]]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    let refused: Vec<(u32, String)> = errors
        .entries()
        .iter()
        .map(|a| (a.row, a.message(&plan.slot_names())))
        .collect();
    assert_eq!(
        refused,
        [(1, r#""z", which could not convert to {x: i64, ...} in o.a"#.to_string())]
    );
}

/// A row whose value a typed assignment cannot convert names the field it left null, by its full path.
#[test]
fn a_refused_conversion_names_its_field() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, "x: i64 = $.v as i64; o = {n: 1}; o.n: i64 = $.v as i64;"),
    ]);
    let errors = run_scoped_on(&plan, &[r#"{"v": "a"}"#], None);
    let refused: Vec<String> = errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .map(|a| a.message(&plan.slot_names()))
        .collect();
    assert_eq!(
        refused,
        [
            r#"v is "a", which could not convert to i64 in x"#,
            r#"v is "a", which could not convert to i64 in o.n"#
        ],
        "{:?}",
        errors.entries()
    );
}

/// A keyed write coerces the value to the field the key names on each row, as a declaration does: a row it does not
/// fit is refused there, and a row whose key names another field or an unclaimed key is untouched by it.
#[test]
fn a_keyed_write_coerces_the_value_to_the_field_the_key_names_on_each_row() {
    let plan = ok(vec![code(0, &json("n: i64; k: str; v: str;")), code(1, "$[k] = v;")]);
    let rows = run(
        &plan,
        &[
            r#"{"n": 1, "k": "n", "v": "5"}"#,
            r#"{"n": 1, "k": "n", "v": "x"}"#,
            r#"{"n": 1, "k": "other", "v": "x"}"#,
        ],
    );
    assert_eq!(rows[0]["n"], json!(5), "{rows:?}");
    assert_eq!(
        rows[1]["smeltr"]["exception"]["exceptions"][0],
        json!({"kind": "CoercionRefused", "message": "v is \"x\", which could not convert to i64 in n"}),
        "{rows:?}"
    );
    assert_eq!((&rows[2]["n"], &rows[2]["other"]), (&json!(1), &json!("x")), "{rows:?}");
}

/// `a["b"] = v;` with a literal key outside a loop is ordinary dotted assignment.
#[test]
fn index_assign_with_a_literal_string_key_is_sugar_for_dot_assignment() {
    let bracket = ok(vec![code(0, "v = \"test\";"), code(1, "a[\"b\"] = v;")]);
    let dot = ok(vec![code(0, "v = \"test\";"), code(1, "a.b = v;")]);
    let bracket_rows = run(&bracket, &["{}"]);
    assert_eq!(bracket_rows[0]["a"], json!({"b": "test"}));
    assert_eq!(bracket_rows, run(&dot, &["{}"]));
}

/// A write by a key only the row knows, to a name nothing binds, makes an open object holding it, outside a loop too.
#[test]
fn a_keyed_write_to_a_name_nothing_binds_makes_an_open_object() {
    let plan = ok(vec![code(0, "let k = \"x\"; obj[k] = \"y\"; out = obj[k];")]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["obj", "out"]), rows![[{"x": "y"}, "y"]]);
}

/// The unclaimed fields of `m: {...}` are read as variants by path, by a literal key and by a key only the row
/// knows. A key the row's object lacks reads null.
#[test]
fn an_open_object_is_read_by_path_literal_key_and_computed_key() {
    let plan = ok(vec![
        code(0, &json("k: str; m: {...};")),
        code(1, "p = m.a; l = m[\"a\"]; let v: str = m[k]; c = toUpperCase(v);"),
    ]);
    let docs = [
        r#"{"m": {"a": "x", "b": "y"}, "k": "b"}"#,
        r#"{"m": {"a": "x"}, "k": "b"}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["p", "l", "c"]),
        rows![["x", "x", "Y"], ["x", "x", null]]
    );
}

/// A bracket read under a variant is a variant whatever its key: a string reads an object's member, a number an
/// array's element, counting from the end when negative. A row whose value holds nothing at the key reads null.
#[test]
fn a_bracket_read_under_a_variant_reads_each_rows_key() {
    let plan = ok(vec![
        code(0, &json("v: variant; m: {...}; k: str; i: i64;")),
        code(
            1,
            "a = v[k]; b = v.xs[i]; c = v[-1]; d = m.x[0]; e = m.x[k]; f = v.xs[i].k;",
        ),
    ]);
    let docs = [
        r#"{"v": {"k": 1, "xs": [{"k": 2}, 3]}, "m": {"x": [4, 5]}, "k": "k", "i": 0}"#,
        r#"{"v": [6, 7], "m": {"x": {"k": 8}}, "k": "k", "i": -1}"#,
        r#"{"v": {"xs": 9}, "m": {"x": 10}, "i": 1}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["a", "b", "c", "d", "e", "f"]),
        rows![
            [1, {"k": 2}, null, 4, null, 2],
            [null, null, 7, null, 8, null],
            [null, null, null, null, null, null]
        ]
    );
}

/// A null element of a variant's array reads null: `??` passes it over.
#[test]
fn a_null_element_under_a_variant_reads_null() {
    let plan = ok(vec![
        code(0, &json("v: variant;")),
        code(1, "a = v[0] ?? \"none\"; b = isNull(v[0]);"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"v": [null, 1]}"#]), &["a", "b"]),
        rows![["none", true]]
    );
}

/// A key under a variant is a string or a number: a variant key is given a type first, and any other type is a
/// compile error.
#[test]
fn a_key_under_a_variant_is_a_str_or_an_i64() {
    let e = err(vec![code(0, &json("v: variant; w: variant;")), code(1, "a = v[w];")]);
    assert!(e.contains("`w` is a variant"), "{e}");
    let e = err(vec![code(0, &json("v: variant; f: f64;")), code(1, "a = v[f];")]);
    assert!(e.contains("a key under a variant is a str or an i64, found f64"), "{e}");
}

/// `$` is the record, and a JSON parse leaves it open: a key only the row knows reads a field of that name first, else
/// the record's other keys. Its parsers type it, so a declaration of `$` is a compile error.
#[test]
fn a_computed_key_reads_the_record_after_a_json_parse() {
    let plan = ok(vec![code(0, &json("k: str;")), code(1, "out = $[k];")]);
    let docs = [
        r#"{"a": 1, "k": "a"}"#,
        r#"{"a": 1, "k": "k"}"#,
        r#"{"a": 1, "k": "c"}"#,
    ];
    assert_eq!(cols(&run(&plan, &docs), &["out"]), rows![[1], ["k"], [null]]);
    let e = err(vec![code(0, &json("k: str;")), code(1, "$: {...}; out = $[k];")]);
    assert!(e.contains("`$` is the record"), "{e}");
}

/// An object type names the keys an object must have, so a declaration of a type a bound object meets restates it and
/// does nothing, whatever other keys the object has. One that a key does not fit is a compile error naming the key.
#[test]
fn a_declaration_of_a_bound_object_states_its_type() {
    let e = err(vec![code(0, &json("m: {a: i64, ...};")), code(1, "m: {a: str};")]);
    assert!(e.contains("`m.a` is str"), "{e}");
    for body in [
        "m: {a: i64};",
        "m: {a: i64, ...};",
        "m: {a: i64} = m as {a: i64}; m: {a: i64};",
    ] {
        let plan = ok(vec![code(0, &json("m: {a: i64, ...};")), code(1, body)]);
        let rows = run(&plan, &[r#"{"m":{"a":1}}"#]);
        assert_eq!(rows[0]["m"]["a"], 1, "{body}: {}", rows[0]);
    }
}

/// A key only the row knows reads a closed object's fields as it reads any object's, one key each, and writes a key
/// to one, which opens it.
#[test]
fn a_computed_key_reads_and_writes_a_closed_object() {
    let plan = ok(vec![
        code(0, "k = \"a\"; p = \"b.c\";"),
        code(1, r#"o = {a: 1, b: {c: 2}, "b.c": 3}; x = o[k]; y = o[p]; z = $[p];"#),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["x", "y", "z"]), rows![[1, 3, null]]);
    let write = |body: &str| ok(vec![code(0, "k = \"a\"; q = \"b.c\";"), code(1, body)]);
    let object = write("o: {a: i64} = {a: 1}; o[k] = 2; o[q] = 3;");
    assert_eq!(cols(&run(&object, &["{}"]), &["o"]), rows![[{"a": 2, "b.c": 3}]]);
    let record = write("$[k] = 2; x = $.a;");
    assert_eq!(cols(&run(&record, &["{}"]), &["a", "x"]), rows![[2, 2]]);
}

/// A key only the row knows is one key, as a key in brackets is: a dot in it is a character. It reads, writes and
/// omits the key of that name at its object, a field or else a key among the object's unclaimed fields; the path
/// `m.a.n` and the key `a.n` are two things. A row whose key names an object the value does not fit leaves that
/// object null, with an exception.
#[test]
fn a_computed_key_is_one_key() {
    let docs: Vec<String> = ["a.n", "a", "b", "c.d"]
        .iter()
        .map(|k| format!(r#"{{"k":"{k}","m":{{"a":{{"n":1,"z":"q"}},"b":5,"a.n":9}}}}"#))
        .collect();
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let declared = || code(0, &json("m: {a: {n: i64, ...}, ...}; k: str;"));
    let read = ok(vec![declared(), code(1, "x = m[k]; r = omit(m, k);")]);
    assert_eq!(
        cols(&run(&read, &docs), &["x", "r"]),
        rows![
            [9, {"a": {"n": 1, "z": "q"}, "b": 5}],
            [{"n": 1, "z": "q"}, {"b": 5, "a.n": 9}],
            [5, {"a": {"n": 1, "z": "q"}, "a.n": 9}],
            [null, {"a": {"n": 1, "z": "q"}, "b": 5, "a.n": 9}]
        ]
    );
    let write = ok(vec![declared(), code(1, "m[k] = 7;")]);
    assert_eq!(
        cols(&run(&write, &docs), &["m"]),
        rows![
            [{"a": {"n": 1, "z": "q"}, "b": 5, "a.n": 7}],
            [{"b": 5, "a.n": 9}],
            [{"a": {"n": 1, "z": "q"}, "b": 7, "a.n": 9}],
            [{"a": {"n": 1, "z": "q"}, "b": 5, "a.n": 9, "c.d": 7}]
        ]
    );
}

/// A parser's `m: {...}` keeps each value the record holds under `m` as it arrived. A read of one is a variant, and
/// a declaration fits it by the table: a value it refuses is null, and the row carries an error.
#[test]
fn an_open_object_keeps_each_value_and_a_declared_read_fits_it() {
    let plan = ok(vec![
        code(0, &json("m: {...};")),
        code(1, "let a: i64 = m.a as i64; out = a;"),
    ]);
    let docs = [r#"{"m": {"a": "1", "b": 2}}"#, r#"{"m": {"a": "x"}}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["m", "out"]),
        rows![[{"a": "1", "b": 2}, 1], [{"a": "x"}, null]]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    assert_eq!(errors.error_rows(), vec![1], "{:?}", errors.entries());
    assert!(
        errors
            .entries()
            .iter()
            .any(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. })),
        "{:?}",
        errors.entries()
    );
}

/// A plan whose step 1 runs `body` over `m: {a: str, ...}`, open, and `k`, a key each row gives.
fn keyed(body: &str) -> Plan {
    ok(vec![code(0, &json("k: str; m: {a: str, ...};")), code(1, body)])
}

/// `o[k] = v` writes the field `k` names where there is one, else the key in the unclaimed fields.
#[test]
fn a_keyed_write_writes_the_field_its_key_names_else_an_unclaimed_key() {
    let docs = [
        r#"{"m": {"a": "0", "b": "1"}, "k": "a"}"#,
        r#"{"m": {"a": "0", "b": "1"}, "k": "b"}"#,
        r#"{"m": {"a": "0", "b": "1"}, "k": "c"}"#,
    ];
    let plan = keyed("m[k] = \"new\"; f = m.a;");
    assert_eq!(
        cols(&run(&plan, &docs), &["m", "f"]),
        rows![
            [{"a": "new", "b": "1"}, "new"],
            [{"a": "0", "b": "new"}, "0"],
            [{"a": "0", "b": "1", "c": "new"}, "0"],
        ]
    );
}

/// `o[k] = null` takes the key out, a field's as an unclaimed one's.
#[test]
fn a_keyed_write_of_null_takes_the_key_out() {
    let docs = [
        r#"{"m": {"a": "0", "b": "1"}, "k": "a"}"#,
        r#"{"m": {"a": "0", "b": "1"}, "k": "b"}"#,
    ];
    assert_eq!(
        cols(&run(&keyed("m[k] = null;"), &docs), &["m"]),
        rows![[{"b": "1"}], [{"a": "0"}]]
    );
}

/// A null key writes nothing.
#[test]
fn a_keyed_write_with_a_null_key_writes_nothing() {
    let docs = [r#"{"m": {"a": "0", "b": "1"}}"#];
    assert_eq!(
        cols(&run(&keyed("m[k] = \"new\";"), &docs), &["m"]),
        rows![[{"a": "0", "b": "1"}]]
    );
}

/// `keys(o)` is each field that has a value, then, where `o` is open, each unclaimed key that has one: an object a JSON
/// parser gives has the record's other keys under it, and an object literal has only its fields.
#[test]
fn keys_are_the_fields_holding_a_value_then_the_unclaimed_keys() {
    let plan = ok(vec![
        code(0, &json("m: {a: i64, ...};")),
        code(1, "mk = keys(m); c = {a: m.a}; ck = keys(c);"),
    ]);
    let docs = [r#"{"m": {"b": 2, "a": 1}}"#, r#"{"m": {"b": 2}}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["mk", "ck"]),
        rows![[["a", "b"], ["a"]], [["b"], []]]
    );
}

/// `$` is the record, so `$.keys()` is `keys($)`.
#[test]
fn a_method_call_on_the_record_takes_the_record() {
    let plan = ok(vec![
        code(0, &json("a: i64; b: i64;")),
        code(1, "k = $.keys().join(\",\");"),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"a": 1, "b": 2}"#]), &["k"]), rows![["_raw,a,b"]]);
}

/// `entries(o)` pairs each key `keys` gives with its value, as `{key, value}`.
#[test]
fn entries_pairs_each_key_with_its_value() {
    let plan = ok(vec![code(0, &json("m: {a: i64, ...};")), code(1, "e = entries(m);")]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"m": {"b": 2, "a": 1}}"#]), &["e"]),
        rows![[[{"key": "a", "value": 1}, {"key": "b", "value": 2}]]]
    );
}

/// `entries` gives every value as one type, as `concat` and `push` do: where a closed object's fields do not meet, and in
/// an open object, the values are variants.
#[test]
fn entries_whose_values_do_not_meet_are_variants() {
    let plan = ok(vec![code(
        0,
        "o = {a: 1, b: true}; e = entries(o); c = concat([1], [\"x\"]); p = push([1], \"x\");",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["e", "c", "p"]),
        rows![[[{"key": "a", "value": 1}, {"key": "b", "value": true}], [1, "x"], [1, "x"]]]
    );
    let plan = ok(vec![
        code(0, &json("m: {a: i64, b: bool, ...};")),
        code(1, "e = entries(m);"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"m": {"a": 1, "b": true, "c": "x"}}"#]), &["e"]),
        rows![[[{"key": "a", "value": 1}, {"key": "b", "value": true}, {"key": "c", "value": "x"}]]]
    );
}

/// `entries(o, true)` lists each value in `o` at any depth that is neither an object nor an array, by its path, whether
/// the type names its field or not. A null and an empty object or array are left out, and an array's item keeps its
/// position.
#[test]
fn recursive_entries_list_every_nested_value_by_its_path() {
    let doc = r#"{"o": {"n": 1, "s": {"ip": "10.0.0.1", "none": null, "empty": {}}, "a.b": true,
        "peers": [{"addr": "x", "k.v": 2.5}, null, {"addr": "y"}, {}, {"addr": null}, {"x": {}}], "grid": [[1, 2], []]}}"#;
    let listed = json!([
        {"key": "n", "value": 1},
        {"key": "s.ip", "value": "10.0.0.1"},
        {"key": r#"["a.b"]"#, "value": true},
        {"key": "peers[0].addr", "value": "x"},
        {"key": r#"peers[0]["k.v"]"#, "value": 2.5},
        {"key": "peers[2].addr", "value": "y"},
        {"key": "grid[0][0]", "value": 1},
        {"key": "grid[0][1]", "value": 2},
    ]);
    let closed = r#"{n: i64, s: {ip: str, none: str, empty: {...}}, "a.b": bool,
        peers: array<{addr: str, "k.v": f64}>, grid: array<array<i64>>}"#;
    for ty in ["{...}", "{n: i64, s: {ip: str, ...}, ...}", closed] {
        let plan = ok(vec![
            code(0, &json(&format!("o: {ty};"))),
            code(1, "e = o.entries(true);"),
        ]);
        let mut found = run(&plan, &[doc])[0]["e"].as_array().unwrap().clone();
        let mut want = listed.as_array().unwrap().clone();
        // A type's fields come in its own order.
        for list in [&mut found, &mut want] {
            list.sort_by_key(|e| e["key"].to_string());
        }
        assert_eq!(found, want, "{ty}");
    }
}

/// `recursive` must be a literal, because it decides the type of the values. Without it, `entries` does what it does with
/// `false`.
#[test]
fn recursive_is_true_or_false_as_written() {
    let plan = ok(vec![code(
        0,
        r#"o = {a: {b: 1}}; e = o.entries(false); f = o.entries(); n = {}.entries(true);"#,
    )]);
    let row = &run(&plan, &["{}"])[0];
    assert_eq!(row["e"], json!([{"key": "a", "value": {"b": 1}}]));
    assert_eq!(row["e"], row["f"]);
    assert_eq!(row["n"], json!([]));
    for args in ["flag", "1", "true, true"] {
        let e = err(vec![code(
            0,
            &format!("let flag = true; o = {{a: 1}}; e = o.entries({args});"),
        )]);
        assert!(
            e.contains(
                "`entries` takes one object, then optionally `true` or `false`. A variable is not allowed there."
            ),
            "{args}: {e}"
        );
    }
}

/// `fromEntries(pairs)` is an open object holding each pair, a later key winning, each read by key as a variant.
#[test]
fn from_entries_is_an_open_object_of_its_pairs() {
    let plan = ok(vec![
        code(0, &json("pairs: array<{key: str, value: str}>; k: str;")),
        code(1, "o = fromEntries(pairs); let x: str = o[k]; v = toUpperCase(x);"),
    ]);
    let doc = pairs_doc(
        &[("x", json!("a")), ("y", json!("b")), ("x", json!("c"))],
        json!({"k": "x"}),
    );
    assert_eq!(
        cols(&run(&plan, &[&doc]), &["o", "v"]),
        rows![[{"x": "c", "y": "b"}, "C"]]
    );
}

/// `omit(o, k, ...)` is `o` without those keys: a literal key drops its field, a key only the row knows nulls the
/// field it names on that row, and each is taken out of the unclaimed fields.
#[test]
fn omit_drops_a_literal_keys_field_and_nulls_a_computed_keys_on_its_row() {
    let docs = [
        r#"{"m": {"a": "0", "b": "1"}, "k": "a"}"#,
        r#"{"m": {"a": "0", "b": "1"}, "k": "b"}"#,
    ];
    let plan = keyed("l = omit(m, \"a\"); c = omit(m, k);");
    assert_eq!(
        cols(&run(&plan, &docs), &["l", "c"]),
        rows![[{"b": "1"}, {"b": "1"}], [{"b": "1"}, {"a": "0"}]]
    );
}

/// `keys`, `entries` and `omit` are also methods of the object: `o.keys()` is `keys(o)`.
#[test]
fn a_function_over_an_objects_keys_is_also_a_method() {
    let plan =
        keyed("mk = m.keys(); fk = keys(m); me = m.entries(); fe = entries(m); mo = m.omit(k); fo = omit(m, k);");
    let rows = run(&plan, &[r#"{"m": {"a": "0", "b": "1"}, "k": "a"}"#]);
    for (method, function) in [("mk", "fk"), ("me", "fe"), ("mo", "fo")] {
        assert!(!rows[0][method].is_null(), "{method}: {}", rows[0]);
        assert_eq!(rows[0][method], rows[0][function], "{method}");
    }
}

/// Under a guard, an object open on some rows is open: a read of a key it has no field for is a variant, the key's
/// value where the row's object holds it and null where the row's object was closed.
#[test]
fn an_object_open_on_some_rows_under_a_guard_is_open() {
    let plan = ok(vec![
        code(0, &json("flag: bool; pairs: array<{key: str, value: str}>;")),
        code(
            1,
            "o: {a: str, ...} = {a: \"1\"}; if (flag) { o := fromEntries(pairs); } b = o.b;",
        ),
    ]);
    let docs = [
        r#"{"flag": true, "pairs": [{"key": "b", "value": "2"}]}"#,
        r#"{"flag": false, "pairs": [{"key": "b", "value": "2"}]}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["o", "b"]),
        rows![[{"b": "2"}, "2"], [{"a": "1"}, null]]
    );
}

// -- sugar: compound assignment, `++`/`--`, template literals ---------------

/// Compound assignment, `??=` and `++`/`--` desugar onto plain assignment.
#[test]
fn compound_assignment_and_increment_desugar_to_assignment() {
    let plan = ok(vec![
        code(0, &json("status: i64; host: str;")),
        code(
            1,
            r#"let n = status; n += 100; n -= 1; n *= 2; n++; n++; n--; total = n;
               let h = host; h ??= "unknown"; resolved = h;"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"status":200,"host":"web01"}"#, r#"{"status":10}"#]);
    assert_eq!(
        cols(&rows, &["total", "resolved"]),
        rows![
            // ((status + 100 - 1) * 2) + 2 - 1
            [599, "web01"],
            [219, "unknown"],
        ]
    );
}

/// Template literals interpolate whole expressions, stringify non-strings, and close holes past nested braces and strings.
#[test]
fn template_literals_desugar_to_concatenation() {
    let plan = ok(vec![
        code(0, &json("host: str; status: i64;")),
        code(
            1,
            r#"msg = `host=${host} status=${status}`;
               sev = `severity=${status >= 400 ? "high" : "low"}`;
               plain = `just text`; empty = ``;
               braces = `v=${ "}" } w=${ "a}b" }`;"#,
        ),
    ]);
    let rows = run(
        &plan,
        &[r#"{"host":"web01","status":500}"#, r#"{"host":"db","status":200}"#],
    );
    assert_eq!(
        cols(&rows, &["msg", "sev", "plain", "empty", "braces"]),
        rows![
            ["host=web01 status=500", "severity=high", "just text", "", "v=} w=a}b",],
            ["host=db status=200", "severity=low", "just text", "", "v=} w=a}b",],
        ]
    );
}

// -- user-defined functions: inlined, not called ----------------------------

/// Calls inline: declarations hoist, bodies may have locals and call other functions, and each call gets fresh locals that capture nothing.
#[test]
fn a_function_call_is_inlined_with_fresh_locals() {
    let plan = ok(vec![
        code(0, &json("a: i64; b: i64;")),
        code(
            1,
            "let t = 100; x = adjusted(a); y = adjusted(b); kept = t;
             function adjusted(n: i64): i64 { if (n < 0) { return 0; } let t = n + 10; return inc(t) * 2; }
             function inc(n: i64): i64 { return n + 1; }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"a":3,"b":4}"#, r#"{"a":-4,"b":9}"#]);
    assert_eq!(cols(&rows, &["x", "y", "kept"]), rows![[28, 30, 100], [0, 40, 100],]);
}

/// A parameter or local is its own at the head of a dotted name too: `p.key`, `xs.length()` and `xs.map(...)` read
/// the argument, never a field of that name where the function is called. A call's own name is a function's, and a
/// parameter of that name leaves it alone.
#[test]
fn a_dotted_read_of_a_parameter_reads_the_argument() {
    let plan = ok(vec![
        code(
            0,
            r#"xs = [1, 2, 3]; other = [9]; p = {key: "outer"}; q = {key: "arg"};"#,
        ),
        code(
            1,
            r#"function len(xs: array<i64>): i64 { return xs.length(); }
               function key(p: {key: str}): str { return p.key; }
               function doubled(xs: array<i64>): array<i64> { return xs.map(x => x * 2); }
               function local(n: str): str { let o = {key: ""}; o.key = n; return o.key; }
               function inc(n: i64): i64 { return n + 1; }
               function shadow(inc: i64): i64 { return inc(inc); }
               a = len(other); b = key(q); c = doubled(other); d = local("l"); e = shadow(1);"#,
        ),
    ]);
    let (row, keys) = internal_keys(&plan, &["{}"]);
    assert_eq!(
        cols(&[row], &["a", "b", "c", "d", "e"]),
        rows![[1, "arg", [18], "l", 2]]
    );
    assert!(!keys.iter().any(|k| k == "o"), "a local's field leaked: {keys:?}");
}

/// A function's body is compiled where it is called: a field it reads is read by the calling step, a read of a name
/// nothing bound on a closed record is that step's compile error, and a body nothing calls writes nothing.
#[test]
fn a_function_body_is_checked_where_it_is_called() {
    let plan = ok(vec![
        code(0, &json("http: {status: i64, ...}; host: str;")),
        code(
            1,
            "function fromField(): i64 { return http.status + 1; }
             function unused(): i64 { host = \"clobbered\"; return 0; }
             out = fromField(); h = host;",
        ),
    ]);
    let rows = run(&plan, &[r#"{"http":{"status":41},"host":"h1"}"#]);
    assert_eq!(cols(&rows, &["out", "h"]), rows![[42, "h1"]]);
    let e = err(vec![code(
        1,
        "function fromField(): i64 { return http.status + 1; } out = fromField();",
    )]);
    assert!(e.contains("function 1: `http.status` is not a field"), "{e}");
}

/// Early `return` is per-row predication: guard clauses, work after a guard, both-branches-return, and a return nested in an `else`.
#[test]
fn early_return_takes_a_per_row_exit() {
    let cases: &[(&str, &[(i64, i64)])] = &[
        (
            "function f(x: i64): i64 { if (x < 0) { return -1; } let d = x * 2; return d + 1; }",
            &[(-9, -1), (3, 7)],
        ),
        (
            "function f(x: i64): i64 { if (x < 0) { return 0; } if (x > 100) { return 100; } return x; }",
            &[(-5, 0), (50, 50), (500, 100)],
        ),
        (
            "function f(x: i64): i64 { if (x >= 500) { return 3; } else { if (x >= 400) { return 2; } else { return 1; } } }",
            &[(503, 3), (404, 2), (200, 1)],
        ),
        (
            "function f(x: i64): i64 { if (x > 100) { return 100; } else { if (x < 0) { return 0; } } return x + 1000; }",
            &[(200, 100), (-1, 0), (5, 1005)],
        ),
    ];
    for (f, io) in cases {
        let plan = ok(vec![code(0, &json("n: i64;")), code(1, &format!("{f} out = f(n);"))]);
        let docs: Vec<String> = io.iter().map(|(n, _)| format!(r#"{{"n":{n}}}"#)).collect();
        let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
        let want: Vec<Vec<Value>> = io.iter().map(|(_, o)| vec![json!(o)]).collect();
        assert_eq!(cols(&run(&plan, &docs), &["out"]), want, "{f}");
    }
}

/// A function's last expression with no `;` after it is its value, and so is each branch's of a final `if`/`else`.
#[test]
fn a_tail_expression_is_the_value() {
    let cases: &[(&str, &[(i64, i64)])] = &[
        ("function f(x: i64): i64 { let d = x * 2; d + 1 }", &[(3, 7)]),
        ("function f(x: i64): i64 { x }", &[(4, 4)]),
        (
            "function f(x: i64): i64 { if (x < 0) { 0 } else if (x > 100) { 100 } else { x } }",
            &[(-5, 0), (50, 50), (500, 100)],
        ),
        (
            "function f(x: i64): i64 { if (x < 0) { return -1; } x + 1000 }",
            &[(-1, -1), (5, 1005)],
        ),
        // The last case, which ends the switch, gives its tail as the value.
        (
            "function f(x: i64): i64 { switch (x) { case 1: return 10; default: if (x > 5) { 30 } else { 40 } } }",
            &[(1, 10), (7, 30), (2, 40)],
        ),
    ];
    for (f, io) in cases {
        let plan = ok(vec![
            parse(0, &[("n", DataType::I64)]),
            code(1, &format!("{f} out = f(n);")),
        ]);
        let docs: Vec<String> = io.iter().map(|(n, _)| format!(r#"{{"n":{n}}}"#)).collect();
        let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
        let want: Vec<Vec<Value>> = io.iter().map(|(_, o)| vec![json!(o)]).collect();
        assert_eq!(cols(&run(&plan, &docs), &["out"]), want, "{f}");
    }
}

/// A function cannot take a built-in's name, a statement's, a parser's or a function's: there is one namespace. A
/// `let` of an arrow is a function too.
#[test]
fn a_function_cannot_take_a_builtin_name() {
    for name in ["drop", "json", "length", "map", "keys", "declared", "undeclared"] {
        for body in [
            format!("function {name}(x: i64): i64 {{ x }} out = 1;"),
            format!("let {name} = (x) => x; out = 1;"),
        ] {
            let e = err(vec![code(0, &body)]);
            assert!(e.contains("built-in"), "{body}: {e}");
        }
    }
}

/// A recursive function takes a function its every tail call passes on unchanged; one that changes is refused.
#[test]
fn a_recursive_function_passes_a_function_on_unchanged() {
    let plan = ok(vec![code(
        0,
        "function cnt(n, f, acc) { if (n == 0) { return acc; } return cnt(n - 1, f, f(acc)); }
         let k = 10; a = cnt(3, (x) => x + k, 0);",
    )]);
    assert_eq!(run(&plan, &["{}"])[0]["a"], json!(30));
    let e = err(vec![code(
        0,
        "function cnt(n, f, acc) { if (n == 0) { return acc; } return cnt(n - 1, (x) => x, f(acc)); }
         a = cnt(3, (x) => x + 1, 0);",
    )]);
    assert!(
        e.contains("`f` is a function, so `cnt` must pass it to itself unchanged"),
        "{e}"
    );
}

/// Returning from inside a `while` exits the loop for that row rather than spinning to the budget.
#[test]
fn a_return_inside_a_while_exits_the_loop() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(
            1,
            "function firstMultipleOfSeven(limit: i64): i64 {
               let i = 1;
               while (i < limit) { if (i % 7 == 0) { return i; } i = i + 1; }
               return -1;
             }
             out = firstMultipleOfSeven(n);",
        ),
    ]);
    let docs = [r#"{"n":30}"#, r#"{"n":5}"#, r#"{"n":0}"#];
    assert_eq!(cols(&run(&plan, &docs), &["out"]), rows![[7], [(-1)], [(-1)]]);
    assert_eq!(budget_exceeded(&run_scoped_on(&plan, &docs, None)), 0);
}

/// Returning from inside a `for` guards the rest of the body and drops the row from the wavefront, so later elements are not visited.
#[test]
fn a_return_inside_a_for_stops_visiting_elements() {
    let plan = ok(vec![
        nums(),
        code(
            1,
            "touched = 0;
             function firstBig(xs: array<i64>): i64 {
               for (let x of xs) { touched = touched + 1; if (x > 10) { return x; } }
               return -1;
             }
             out = firstBig(nums);",
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"nums":[20,1,2]}"#,
            r#"{"nums":[1,2,30]}"#,
            r#"{"nums":[1,2]}"#,
            r#"{"nums":[]}"#,
        ],
    );
    assert_eq!(
        cols(&rows, &["out", "touched"]),
        rows![[20, 1], [30, 3], [(-1), 2], [(-1), 0],]
    );
    assert!(plan.barriers.is_empty(), "one pass over the elements");
}

// -- `break` and `continue` -------------------------------------------------

/// `break` leaves a `for` at that row's own element and drops the row from the wavefront; `continue` skips one element.
#[test]
fn break_and_continue_in_a_for_loop() {
    let loop_with = |exit| {
        ok(vec![
            code(0, &json("nums: array<i64>; limit: i64;")),
            code(
                1,
                &format!("total = 0; for (let x of nums) {{ if (x > limit) {{ {exit}; }} total = total + x; }}"),
            ),
        ])
    };
    let (stop, skip) = (loop_with("break"), loop_with("continue"));
    let docs = [
        r#"{"nums":[1,2,20,3],"limit":10}"#,
        r#"{"nums":[1,2,3,4],"limit":100}"#,
        r#"{"nums":[1,2,3,4],"limit":0}"#,
    ];
    assert_eq!(cols(&run(&stop, &docs), &["total"]), rows![[3], [10], [0]]);
    assert_eq!(cols(&run(&skip, &docs), &["total"]), rows![[6], [10], [0]]);
    for plan in [stop, skip] {
        assert!(plan.barriers.is_empty(), "one pass over the elements");
    }
    // A `break` on what the trips before it left runs trip by trip.
    let summed = ok(vec![
        code(0, &json("nums: array<i64>; limit: i64;")),
        code(
            1,
            "total = 0; for (let x of nums) { if (total > limit) { break; } total = total + x; }",
        ),
    ]);
    assert_eq!(cols(&run(&summed, &docs), &["total"]), rows![[23], [10], [1]]);
    assert_few_steps(&summed, &long_nums_doc(",\"limit\":0"), "a break on element 2");
}

/// `break` leaves a `while` (plain or called condition) without spinning to the budget; `continue` takes the next trip.
#[test]
fn break_and_continue_in_a_while_loop() {
    let stop = "i = 0; total = 0;
        while (i < 100) { if (i > 4) { break; } total = total + i; i = i + 1; }";
    let called = "function under(x: i64, cap: i64): bool { return x < cap; } i = 0; total = 0;
        while (under(i, 100)) { if (i > 4) { break; } total = total + i; i = i + 1; }";
    for src in [stop, called] {
        let plan = ok(vec![code(0, src)]);
        assert_eq!(run(&plan, &["{}"])[0]["total"], 10, "0+1+2+3+4: {src}");
        assert_eq!(budget_exceeded(&run_scoped_on(&plan, &["{}"], None)), 0, "{src}");
    }
    let skip = ok(vec![code(
        0,
        "i = 0; total = 0; while (i < 6) { i = i + 1; if (i == 3) { continue; } total = total + i; }",
    )]);
    assert_eq!(run(&skip, &["{}"])[0]["total"], 18, "1+2+4+5+6");
}

/// A `Code` block's locals are not fields: the loop variables of nested loops are none of them live after the block.
#[test]
fn a_code_blocks_locals_are_not_fields() {
    let plan = ok(vec![
        code(0, &json("rowsOf: array<array<i64>>;")),
        code(
            1,
            "total = 0;
             for (let r of rowsOf) {
               for (let c of r) { if (c > 10) { break; } if (c == 2) { continue; } total = total + c; }
             }",
        ),
    ]);
    let leaves = plan.tree.leaves();
    let live = |name: &str| leaves.iter().any(|(place, _)| *place == name.into());
    assert!(!live("r") && !live("c"), "{leaves:?}");
    let rows = run(&plan, &[r#"{"rowsOf":[[1,2,3,20,4],[5]]}"#]);
    assert_eq!(rows[0]["total"], 9, "1 and 3 before the break, then 5");
}

/// `break` leaves only the innermost loop.
#[test]
fn break_leaves_only_the_innermost_loop() {
    let plan = ok(vec![
        code(0, &json("rowsOf: array<array<i64>>;")),
        code(
            1,
            "total = 0; outer = 0;
             for (let r of rowsOf) {
               outer = outer + 1;
               for (let c of r) { if (c > 10) { break; } total = total + c; }
             }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"rowsOf":[[1,20,2],[3,4],[99]]}"#]);
    assert_eq!(cols(&rows, &["outer", "total"]), rows![[3, 8]]);
}

/// `break` leaves the loop and `return` leaves the function; the two flags are independent.
#[test]
fn break_and_return_coexist_in_one_loop_body() {
    let plan = ok(vec![
        nums(),
        code(
            1,
            "function scan(xs: array<i64>): i64 {
               let seen = 0;
               for (let x of xs) {
                 if (x < 0) { return -1; }
                 if (x > 10) { break; }
                 seen = seen + x;
               }
               return seen;
             }
             out = scan(nums);",
        ),
    ]);
    let rows = run(
        &plan,
        &[r#"{"nums":[1,2,20,4]}"#, r#"{"nums":[1,-5,3]}"#, r#"{"nums":[1,2,3]}"#],
    );
    assert_eq!(cols(&rows, &["out"]), rows![[3], [(-1)], [6]]);
}

/// Every temporary the inliner mints (`__inl*`) is a local, absent even from the internal-fields view.
#[test]
fn compiler_temporaries_are_invisible_even_with_internal_fields_shown() {
    let plan = ok(vec![code(
        0,
        "function f(x: i64): i64 { if (x > 0) { return 1; } return 2; }
         function done(y: i64): bool { return y > 5; }
         function down(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } return down(k - 1, acc + k); }
         out = f(1); total = down(3, 0);
         i = 0; while (!done(i)) { i = i + 1; if (i == 2) { continue; } if (i > 4) { break; } }",
    )]);
    let (row, keys) = internal_keys(&plan, &["{}"]);
    assert!(keys.iter().all(|k| !k.starts_with("__inl")), "{keys:?}");
    assert_eq!(cols(&[row], &["out", "total", "i"]), rows![[1, 6, 5]]);
}

// -- `while`: the unbounded loop --------------------------------------------

/// A `while` is a row barrier whose rows each run their own number of trips, zero included, reassembled in row order.
#[test]
fn rows_leave_a_while_loop_at_their_own_trip() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, "i = 0; acc = 0; s = \"\";"),
        code(2, r#"while (i < n) { acc = acc + i; s = s + "x"; i = i + 1; }"#),
    ]);
    assert_eq!(plan.barriers.len(), 1, "{:?}", plan.barriers);
    // Trip counts 3/0/6/1/2: the exit order is a 5-cycle, so a permutation
    // confused with its inverse moves rows.
    let rows = run(
        &plan,
        &[r#"{"n":3}"#, r#"{"n":0}"#, r#"{"n":6}"#, r#"{"n":1}"#, r#"{"n":2}"#],
    );
    assert_eq!(
        cols(&rows, &["acc", "i", "s"]),
        rows![[3, 3, "xxx"], [0, 0, ""], [15, 6, "xxxxxx"], [0, 1, "x"], [1, 2, "xx"],]
    );
}

/// A null condition exits rather than looping.
#[test]
fn a_null_condition_exits_rather_than_looping_forever() {
    let plan = ok(vec![
        code(0, &json("limit: i64;")),
        code(1, "i = 0;"),
        code(2, "while (i < limit) { i = i + 1; }"),
    ]);
    let rows = run(&plan, &[r#"{"limit":2}"#, "{}"]);
    assert_eq!(cols(&rows, &["i"]), rows![[2], [0]]);
}

/// A `for` nested inside a `while` is correct at both levels.
#[test]
fn a_for_loop_nested_inside_a_while_is_correct_at_both_levels() {
    let plan = ok(vec![
        code(0, &json("nums: array<i64>; reps: i64;")),
        code(1, "r = 0; total = 0; hits = 0;"),
        code(
            2,
            "while (r < reps) {
               for (let x of nums) { total = total + x; hits = hits + 1; }
               r = r + 1;
             }",
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"nums":[1,2],"reps":3}"#,
            r#"{"nums":[10],"reps":1}"#,
            r#"{"nums":[1,1,1],"reps":2}"#,
        ],
    );
    assert_eq!(cols(&rows, &["total", "hits"]), rows![[9, 6], [10, 1], [6, 6],]);
}

/// A called condition is re-evaluated every trip by rotating the loop, may itself return early, and rows still exit at their own trip; the body may call too.
#[test]
fn a_while_condition_and_body_may_call_user_defined_functions() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, "i = 0; acc = 0;"),
        code(
            2,
            "function keepGoing(x: i64, limit: i64): bool { if (limit < 0) { return false; } return x < limit; }
             function twice(x: i64): i64 { return x * 2; }
             while (keepGoing(i, n)) { acc = acc + twice(i); i = i + 1; }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"n":3}"#, r#"{"n":0}"#, r#"{"n":5}"#, r#"{"n":-1}"#]);
    assert_eq!(cols(&rows, &["i", "acc"]), rows![[3, 6], [0, 0], [5, 20], [0, 0],]);
}

/// A declared field accumulates inside a loop; a typed accumulator is widened before the loop instead, and a zero-trip row keeps the widened seed.
#[test]
fn a_declared_field_accumulates_and_a_widened_accumulator_keeps_its_seed() {
    let n = || code(0, &json("n: i64;"));
    let declared = ok(vec![
        code(0, &json("n: i64; host: str;")),
        code(1, r#"i = 0; while (i < n) { host = host + "x"; i = i + 1; }"#),
    ]);
    assert_eq!(run(&declared, &[r#"{"n":2,"host":"a"}"#])[0]["host"], "axx");

    let widened = ok(vec![
        n(),
        code(1, "i = 0; x = 0.0;"),
        code(2, "while (i < n) { x = x + 0.5; i = i + 1; }"),
    ]);
    let rows = run(&widened, &[r#"{"n":0}"#, r#"{"n":3}"#]);
    assert_eq!(rows[0]["x"], 0.0);
    assert_eq!(rows[1]["x"], 1.5);
}

/// A declared field absent from the data still speaks with its declared type:
/// the parser allocates its typed column whether or not the record fills it
/// (design doc, Language). So the blend widens, and the same expression cannot emit an integer
/// for one batch and a float for the next depending on which records happened
/// to share it -- the first document is what an Elasticsearch mapping is
/// inferred from.
#[test]
fn a_declared_field_absent_from_the_data_still_widens_the_blend() {
    let plan = || {
        ok(vec![
            code(0, &json("flag: bool; count: i64; ratio: f64;")),
            code(1, "out = flag ? count : ratio;"),
        ])
    };
    let present = run(&plan(), &[r#"{"flag":true,"count":10,"ratio":2.5}"#]);
    let absent = run(&plan(), &[r#"{"flag":true,"count":10}"#]);

    assert_eq!(present[0]["out"], 10.0);
    assert_eq!(absent[0]["out"], 10.0);
    assert!(
        present[0]["out"].is_f64() && absent[0]["out"].is_f64(),
        "the number type must not depend on whether the batch carried `ratio`"
    );
}

/// A blend of a variant with another type is a variant: each row keeps the value of the branch it took, as that
/// branch had it.
#[test]
fn a_blend_of_a_variant_against_another_type_keeps_each_rows_value() {
    let docs = [
        pairs_doc(&[("host", json!("a"))], json!({"flag": true})),
        pairs_doc(&[("host", json!("a"))], json!({"flag": false})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let blend = |expr: &str| {
        ok(vec![
            code(0, &json("flag: bool; pairs: array<{key: str, value: str}>;")),
            build(1, "m"),
            code(2, &format!("out = {expr};")),
        ])
    };

    let rows = run(&blend("flag ? m.host : 0"), &docs);
    assert_eq!(rows[0]["out"], "a");
    assert_eq!(rows[1]["out"], json!(0), "the number stays a number");

    let rows = run(&blend("flag ? 0 : m.host"), &docs);
    assert_eq!(rows[0]["out"], json!(0));
    assert_eq!(rows[1]["out"], "a", "the text stays text");
}

// -- the loop budget --------------------------------------------------------

/// A non-terminating loop stops at its block's budget, shared by every `while` in the block, and every row still running is marked with an `Error`.
#[test]
fn a_non_terminating_loop_stops_at_its_blocks_budget_and_says_so() {
    let plan = ok(vec![
        code(0, "i = 0; j = 0;"),
        code(1, "while (i >= 0) { i = i + 1; } while (j >= 0) { j = j + 1; }"),
    ]);
    let rows = run(&plan, &["{}"]);
    assert!(rows[0]["i"].as_i64().unwrap() > 0, "the first loop gets the budget");
    assert_eq!(rows[0]["j"], 0, "the second finds it spent and runs no trips");

    let started = Instant::now();
    let errors = run_scoped_on(&plan, &["{}", "{}"], None);
    assert!(started.elapsed() < DEFAULT_LOOP_BUDGET * 4, "not a bounded stop");
    assert_eq!(errors.error_rows(), vec![0, 1]);
    assert_eq!(budget_exceeded(&errors), 4, "both loops on both rows say so");
    for a in errors.entries() {
        assert!(a.kind.caught());
    }
}

/// A different `Code` block gets its own budget.
#[test]
fn a_second_code_block_gets_its_own_budget() {
    let plan = ok(vec![
        code(0, "i = 0; j = 0;"),
        code(1, "while (i >= 0) { i = i + 1; }"),
        code(2, "while (j >= 0) { j = j + 1; }"),
    ]);
    let rows = run(&plan, &["{}"]);
    assert!(rows[0]["i"].as_i64().unwrap() > 0);
    assert!(rows[0]["j"].as_i64().unwrap() > 0, "a separate step, a separate budget");
}

/// A `while` nested in a `for` shares the block's budget rather than getting a fresh one per element.
#[test]
fn a_while_nested_in_a_for_does_not_get_a_fresh_budget_per_element() {
    let plan = ok(vec![
        nums(),
        code(1, "i = 0; c = 0;"),
        code(2, "for (let e of nums) { while (i >= 0) { i = i + 1; } c = c + 1; }"),
    ]);
    let started = Instant::now();
    let rows = run(&plan, &[r#"{"nums":[1,2,3,4,5]}"#]);
    let elapsed = started.elapsed();
    assert_eq!(rows[0]["c"], 5, "the outer loop still runs every element");
    assert!(elapsed < DEFAULT_LOOP_BUDGET * 3, "{elapsed:?} scales with the array");
}

/// A recursion that never bottoms out is bounded by the loop budget and says so.
#[test]
fn a_recursion_that_never_bottoms_out_hits_the_loop_budget() {
    let plan = ok(vec![code(
        0,
        "function forever(k: i64): i64 { if (k < 0) { return 0; } return forever(k + 1); } out = forever(1);",
    )]);
    let started = Instant::now();
    let errors = run_scoped_on(&plan, &["{}"], None);
    assert!(started.elapsed() < DEFAULT_LOOP_BUDGET * 4);
    assert!(budget_exceeded(&errors) > 0, "and it has to say so");
}

// -- tail-call recursion ----------------------------------------------------

/// A tail-recursive function is a loop: rows recurse to their own depth, a guarded tail call seals the base case, code after a return stays dead, a return or tail call may sit inside a `for` or `while`, permuted arguments swap, and an invariant `Array` parameter is bound once.
#[test]
fn tail_recursion_compiles_to_a_loop() {
    let cases: &[(&str, &[(&str, i64)])] = &[
        (
            "function down(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } return down(k - 1, acc + k); } out = down(n, 0);",
            &[
                (r#"{"n":4}"#, 10),
                (r#"{"n":0}"#, 0),
                (r#"{"n":10}"#, 55),
                (r#"{"n":1}"#, 1),
            ],
        ),
        (
            "function down(k: i64, acc: i64): i64 { if (k > 0) { return down(k - 1, acc + k); } return acc; } out = down(n, 0);",
            &[(r#"{"n":4}"#, 10), (r#"{"n":0}"#, 0), (r#"{"n":2}"#, 3)],
        ),
        (
            "function down(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } return down(k - 1, acc + k); acc = 999; } out = down(n, 0);",
            &[(r#"{"n":4}"#, 10)],
        ),
        (
            "function f(a: i64, b: i64, k: i64): i64 { if (k <= 0) { return a; } return f(b, a, k - 1); } out = f(1, 2, n);",
            &[
                (r#"{"n":0}"#, 1),
                (r#"{"n":1}"#, 2),
                (r#"{"n":2}"#, 1),
                (r#"{"n":3}"#, 2),
            ],
        ),
        (
            "function sum(xs: array<i64>, i: i64, acc: i64): i64 { if (i >= length(xs)) { return acc; } return sum(xs, i + 1, acc + xs[i]); } out = sum(nums, 0, 0);",
            &[
                (r#"{"nums":[1,2,3]}"#, 6),
                (r#"{"nums":[]}"#, 0),
                (r#"{"nums":[7]}"#, 7),
            ],
        ),
        (
            "function f(k: i64): i64 { for (let e of [1, 2, 3]) { if (e > k) { return e; } } if (k <= 0) { return 0; } return f(k - 1); } out = f(n);",
            &[(r#"{"n":0}"#, 1), (r#"{"n":2}"#, 3), (r#"{"n":5}"#, 3)],
        ),
        (
            "function f(k: i64): i64 { let i: i64 = 0; while (i < 3) { if (i * 10 == k) { return i; } i = i + 1; } if (k <= 0) { return -1; } return f(k - 1); } out = f(n);",
            &[
                (r#"{"n":20}"#, 2),
                (r#"{"n":12}"#, 1),
                (r#"{"n":5}"#, 0),
                (r#"{"n":-3}"#, -1),
            ],
        ),
        (
            "function f(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } for (let e of [1, 2]) { if (e == 2) { return f(k - 1, acc + k); } } return 0; } out = f(n, 0);",
            &[(r#"{"n":4}"#, 10), (r#"{"n":0}"#, 0)],
        ),
    ];
    for (src, io) in cases {
        let plan = ok(vec![code(0, &json("n: i64; nums: array<i64>;")), code(1, src)]);
        assert_eq!(plan.barriers.len(), 1, "{src}: {:?}", plan.barriers);
        let docs: Vec<&str> = io.iter().map(|(d, _)| *d).collect();
        let want: Vec<Vec<Value>> = io.iter().map(|(_, o)| vec![json!(o)]).collect();
        assert_eq!(cols(&run(&plan, &docs), &["out"]), want, "{src}");
    }
}

// -- reserved names ---------------------------------------------------------

/// The `__` prefix on its own stays available to authors; it means "does not serialize".
#[test]
fn an_ordinary_double_underscore_field_is_still_allowed() {
    let plan = ok(vec![code(0, r#"__destination.topic = "audit"; keep = 1;"#)]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(cols(&rows, &["keep", "__destination.topic"]), rows![[1, null]]);
}

// -- what the language refuses ----------------------------------------------

/// Every construct the language refuses is a compile error of the named kind.
#[test]
fn refused_constructs_are_compile_errors() {
    // One `Code` block, no upstream steps.
    let blocks: &[(&str, &str)] = &[
        // statements and scoping
        ("let x = ;", "parse error"),
        ("let x = 1; let x = 2; y = x;", "already declared"),
        (
            "if (true) { let temp = 1; y = temp; } z = temp;",
            "`temp` is not a field",
        ),
        ("for (let x of [1, 2, 3]) { y = x; } total = x;", "`x` is not a field"),
        ("let count = 5; for (let x of count) { y = x; }", "Array"),
        ("let n = 1; let m = n++; out = m;", "parse error"),
        ("let o.key = 1; out = o.key;", "cannot be dotted"),
        ("for (let p.x of [1, 2]) { out = p.x; }", "cannot be dotted"),
        ("out = {a: 1, a: 2};", "duplicate key"),
        (
            "if (true) { let o = {a: {b: 1}}; } out = isNull(o.a);",
            "`o.a` is not a field",
        ),
        (
            "function f(x: bool): i64 { if (x) { return {a: 1}; } return 2; } out = f(true);",
            "the return of `f` is i64, and",
        ),
        // arrays and structs
        ("x = push(5, split(\"a,b\", \",\"));", "push"),
        ("out = [1, 2, 3].filter(x => x);", "must be bool"),
        ("let f = x => x + 1; out = f;", "is a function"),
        ("out = [1, 2].map(x);", "`x` is not a field"),
        ("out = map();", "takes 2 argument"),
        ("out = [1, 2].map(x => x, 3);", "takes 2 argument"),
        ("out = [1, 2].map(a.b => 1);", "plain name"),
        ("let n = 5; out = n.map(x => x);", "`for...of` needs"),
        (
            "obj: {...} = null; let xs = [1, 2, 3]; for (let x of xs) { obj[x] = x; }",
            "an object's key is str",
        ),
        (
            "obj: {...} = null; let ps = [{key: \"a\", value: \"b\"}]; for (let p of ps) { obj[p.key] = p.nosuch; }",
            "`p.nosuch` is not a field",
        ),
        (
            "let acc = 0; let nums = [1, 2]; for (let n of nums) { acc = nums; } out = acc;",
            "is i64, and `nums` is array<i64>",
        ),
        // functions
        (
            "function add(a: i64, b: i64): i64 { return a + b; } out = add(1);",
            "argument",
        ),
        (
            "function f(n: i64): i64 { if (n > 0) { return 1; } let t = n; } out = f(1);",
            "without returning",
        ),
        (
            "function f(k: i64): i64 { if (k > 9) { return f(k - 1); } for (let e of [1, 2]) { if (e > k) { return e; } } } out = f(n);",
            "without returning",
        ),
        (
            "function f(n: i64): i64 { return n; } function f(n: i64): i64 { return n; } out = f(1);",
            "more than once",
        ),
        (
            "function a(n: i64): i64 { return b(n); } function b(n: i64): i64 { return a(n); } out = a(1);",
            "calls itself",
        ),
        (
            "function f(k: i64): i64 { if (k <= 0) { return 0; } return f(k - 1) + k; } out = f(3);",
            "tail position",
        ),
        (
            "function f(k: i64): i64 { return k <= 0 ? 0 : f(k - 1); } out = f(3);",
            "ternary",
        ),
        // loops
        ("x = 1; break;", "`break` is only valid inside a loop"),
        ("if (1 > 0) { continue; }", "`continue` is only valid inside a loop"),
        (
            "function check(x: i64): i64 { if (x > 10) { break; } return x; } total = 0; for (let n of [1, 2]) { total = total + check(n); }",
            "`break` is only valid inside a loop",
        ),
        ("let i = 0; while (i) { i = i + 1; }", "must be bool"),
        (
            "let i = 0; while (i < 3) { i = i + 1; return 1; }",
            "`return` is only valid inside a `function` body",
        ),
        (
            "let i = 0; let j = 0; while (i < 3) { let k = j + 1; }",
            "assigns nothing",
        ),
        (
            "let i = 0; let j = 0; function done(x: i64): bool { return x >= 3; } while (!done(i)) { let k = j + 1; }",
            "assigns nothing",
        ),
        (
            "function under(x: i64): bool { return x < 3; } let i = 0; while (under(i)) { let j = i; j = j + 1; }",
            "assigns nothing",
        ),
        ("let i = 0; while (i < 3) { let j = i; j = j + 1; }", "assigns nothing"),
        (
            "let i = 0; let x = 1; while (i < 2) { x = \"s\"; i = i + 1; }",
            "is i64, and `\"s\"` is str",
        ),
        (
            "let x = 1; let c = 0; let nums = [1, 2]; for (let e of nums) { x = \"s\"; c = c + 1; }",
            "is i64, and `\"s\"` is str",
        ),
        // reserved names: the compiler's own prefix, and the pipeline's exception tag
        ("let __inl2_ret = 1; out = __inl2_ret;", "reserves"),
        (
            "function __inl9_f(a: i64): i64 { return a; } out = __inl9_f(1);",
            "reserves",
        ),
        ("let __loc1_a = 1; out = __loc1_a;", "reserves"),
        ("out = __loc1_s.toString();", "reserves"),
    ];
    for (body, kind) in blocks {
        let e = err(vec![code(0, body)]);
        assert!(e.contains(kind), "`{body}`\n  expected `{kind}`, got: {e}");
    }

    // Shapes that need a parser-declared type or a guard upstream.
    let steps: Vec<(Vec<Step>, &str)> = vec![(
        vec![
            code(0, &json("items: array<{k: str, n: i64}>;")),
            code(1, "let acc = 0; for (let t of items) { acc = t; } out = acc;"),
        ],
        "is i64, and `t` is {k: str, n: i64, ...}; to change the type of `acc`, write `acc := t`",
    )];
    for (steps, kind) in steps {
        let label = format!("{steps:?}");
        let e = err(steps);
        assert!(e.contains(kind), "{label}\n  expected `{kind}`, got: {e}");
    }
}

/// A pushed `f64` widens an `i64` array to `array<f64>`, and a pushed `i64` widens to the array's `f64`. The
/// widened array is a new type, so writing it back to the `array<i64>` name is a compile error naming the typed
/// assignment.
#[test]
fn a_pushed_value_meets_the_arrays_element_type() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(
            1,
            "let x: array<i64> = []; x = push(x, 1); x = push(x, 2); out = x; y: array<f64> = push(x, 2.5); z = push([1.5], n);",
        ),
    ]);
    // `out = x` names `x`'s slot, so the slot is found through the tree.
    let slot = plan.tree.leaf("out").unwrap();
    assert_eq!(plan.provenance[slot].ty, DataType::Array(Box::new(DataType::I64)));
    let rows = run(&plan, &[r#"{"n":1}"#]);
    assert_eq!(rows[0]["out"], json!([1, 2]));
    assert_eq!(rows[0]["y"], json!([1.0, 2.0, 2.5]));
    assert_eq!(rows[0]["z"], json!([1.5, 1.0]));
    let e = err(vec![code(0, "x = [1]; x = push(x, 2.5);")]);
    assert!(
        e.contains("is array<i64>, and `push(x, 2.5)` is array<f64>") && e.contains("write `x := push(x, 2.5)`"),
        "{e}"
    );
}

/// `a[i] = x` and `a = push(a, x)` each assign `x` to the array's element type. Where `x` fits it, they leave the array
/// one type, and the element they write one value.
#[test]
fn an_element_write_and_a_push_leave_the_same_element() {
    for (array, value, ty, element) in [
        // An array with no element yet.
        ("resize([], 1)", "{a: 1}", "array<{a: i64}>", json!({"a": 1})),
        ("resize([], 1)", "[]", "array<array<null>>", json!([])),
        // An array of null, and null inside an element.
        ("[null]", "1", "array<i64>", json!(1)),
        ("[[]]", "[1]", "array<array<i64>>", json!([1])),
        (
            "[{a: null, b: 1.5}]",
            "{a: 1, b: 2}",
            "array<{a: i64, b: f64}>",
            json!({"a": 1, "b": 2.0}),
        ),
        // A key the element type lacks.
        (
            "[{a: 1}]",
            "{a: 2, b: \"x\"}",
            "array<{a: i64, b: str}>",
            json!({"a": 2, "b": "x"}),
        ),
        (
            "[{a: {b: 1}}]",
            "{a: {b: 2, c: 3}}",
            "array<{a: {b: i64, c: i64}}>",
            json!({"a": {"b": 2, "c": 3}}),
        ),
        (
            "[[{a: 1}]]",
            "[{a: 2, b: 3}]",
            "array<array<{a: i64, b: i64}>>",
            json!([{"a": 2, "b": 3}]),
        ),
        // Keys that only the record knows.
        (
            "[{a: 1}]",
            "json(\"{\\\"a\\\": 2, \\\"z\\\": 3}\")",
            "array<{a: i64, ...}>",
            json!({"a": 2, "z": 3}),
        ),
        // A key of the element type that the value lacks.
        ("[{a: 1, b: 2}]", "{a: 3}", "array<{a: i64, b: i64}>", json!({"a": 3})),
        ("[{a: 1}]", "{b: 2}", "array<{a: i64, b: i64}>", json!({"b": 2})),
    ] {
        for write in [format!("a[-1] = {value};"), format!("a = push(a, {value});")] {
            let plan = ok(vec![code(0, &format!("let a = {array}; {write} out = a;"))]);
            let out = plan.provenance.iter().rfind(|o| o.name() == "out").unwrap();
            let rows = run(&plan, &["{}"]);
            let last = rows[0]["out"].as_array().unwrap().last().unwrap();
            assert_eq!((out.ty.spell().as_ref(), last), (ty, &element), "`{array}`, `{write}`");
        }
    }
}

/// A value written over null inside an element must still fit the rest of the element's type.
#[test]
fn an_element_write_over_null_refuses_what_does_not_fit() {
    for (write, names) in [
        ("a = [{a: null, b: 1}]; a[0] = {a: 1, b: \"x\"};", "`a[0].b` is i64"),
        ("a = [[]]; a[0] = 1;", "`a[0]` is array<null>"),
    ] {
        let e = err(vec![code(0, write)]);
        assert!(e.contains(names), "`{write}`: {e}");
    }
}

/// A key that `a[i] = x` adds may be one that another element already has, where only the record knows its keys: both
/// elements keep their value.
#[test]
fn an_element_write_keeps_a_key_another_element_has() {
    for (value, ty, written) in [
        ("{a: null}", "{a: variant, ...}", json!(null)),
        ("{tags: []}", "{tags: array<variant>, ...}", json!({"tags": []})),
        ("{o: {b: 1}}", "{o: {b: i64, ...}, ...}", json!({"o": {"b": 1}})),
        ("{a: 2}", "{a: i64, ...}", json!({"a": 2})),
    ] {
        let write =
            format!("let r = json(_raw) as {{xs: array<{{...}}>, ...}}; let xs = r.xs; xs[0] = {value}; out = xs;");
        let plan = ok(vec![code(0, &write)]);
        let out = plan.provenance.iter().rfind(|o| o.name() == "out").unwrap();
        assert_eq!(out.ty.spell(), format!("array<{ty}>"), "`{value}`");
        let other = json!({"a": 5, "tags": ["u"], "o": {"c": 4}});
        let rows = run(&plan, &[&json!({"xs": [{"a": 1}, other]}).to_string()]);
        assert_eq!(rows[0]["out"], json!([written, other]), "`{value}`");
    }
}

/// Where two objects meet and one is open, a key the open one does not name may still be one it has. Both keep their
/// value, whichever way they meet.
#[test]
fn an_open_object_keeps_a_key_the_other_names() {
    let o = json!({"a": "x", "z": 1});
    for (code_, ty, out) in [
        ("out = [r.o, {a: 2}];", "array<{a: variant, ...}>", json!([o, {"a": 2}])),
        ("out = [{a: 2}, r.o];", "array<{a: variant, ...}>", json!([{"a": 2}, o])),
        (
            "out = [r.n, {a: \"t\"}];",
            "array<{a: variant, ...}>",
            json!([{"a": 7}, {"a": "t"}]),
        ),
        ("out = [r.o, {a: null}];", "array<{a: variant, ...}>", json!([o, null])),
        (
            "out = [r.o, {p: {a: 2}}];",
            "array<{p: variant, ...}>",
            json!([o, {"p": {"a": 2}}]),
        ),
        (
            "out = push(r.xs, {a: true});",
            "array<{a: variant, ...}>",
            json!([o, {"a": true}]),
        ),
        (
            "out = push(r.xs, {a: null});",
            "array<{a: variant, ...}>",
            json!([o, null]),
        ),
        (
            "out = insert(r.xs, 0, {a: 2});",
            "array<{a: variant, ...}>",
            json!([{"a": 2}, o]),
        ),
        (
            "out = concat(r.xs, [{a: 2}]);",
            "array<{a: variant, ...}>",
            json!([o, {"a": 2}]),
        ),
        (
            "out = r.xs + [{a: null}];",
            "array<{a: variant, ...}>",
            json!([o, null]),
        ),
        ("out = r.c ? r.xs : [{a: 2}];", "array<{a: variant, ...}>", json!([o])),
        (
            "out = r.c ? [{a: null}] : r.xs;",
            "array<{a: variant, ...}>",
            json!([null]),
        ),
        (
            "if (r.c) { out = [r.o]; } else { out = [{a: 2}]; }",
            "array<{a: variant, ...}>",
            json!([o]),
        ),
        ("out = [r.o ?? {a: 2}];", "array<{a: variant, ...}>", json!([o])),
        ("out = [r.o ?? {a: null}];", "array<{a: variant, ...}>", json!([o])),
        (
            "out = entries({x: {a: 2}, y: r.o});",
            "array<{key: str, value: {a: variant, ...}}>",
            json!([{"key": "x", "value": {"a": 2}}, {"key": "y", "value": o}]),
        ),
    ] {
        let parsed = "let r = json(_raw) as {c: bool, o: {...}, n: {...}, xs: array<{...}>, ...};";
        let plan = ok(vec![code(0, &format!("{parsed} {code_}"))]);
        let made = plan.provenance.iter().rfind(|o| o.name() == "out").unwrap();
        assert_eq!(made.ty.spell(), ty, "`{code_}`");
        let rows = run(
            &plan,
            &[&json!({"c": true, "o": o, "n": {"a": 7}, "xs": [o]}).to_string()],
        );
        assert_eq!(rows[0]["out"], out, "`{code_}`");
    }
}

/// An array that a loop pushes to keeps its parsed elements, where the pushed ones name a key that they have with
/// another type.
#[test]
fn a_push_in_a_loop_keeps_a_parsed_element() {
    let first = json!({"a": "x", "z": 1});
    for (body, pushed) in [
        ("out = push(out, {a: i});", vec![json!({"a": 1}), json!({"a": 2})]),
        ("if (i > 1) { out = push(out, {a: i}); }", vec![json!({"a": 2})]),
    ] {
        let code_ = format!(
            "let r = json(_raw) as {{xs: array<{{...}}>, ...}}; out = r.xs; for (let i of [1, 2]) {{ {body} }}"
        );
        let plan = ok(vec![code(0, &code_)]);
        let rows = run(&plan, &[&json!({"xs": [first]}).to_string()]);
        let all: Vec<_> = std::iter::once(first.clone()).chain(pushed).collect();
        assert_eq!(rows[0]["out"], json!(all), "`{body}`");
    }
}

/// A pushed `F64` value with no valid row in this batch (`parseFloat` on unparseable text) still makes the array
/// `array<f64>`: the type is the compiler's, not the batch's.
#[test]
fn pushing_an_all_null_f64_value_still_makes_the_array_f64() {
    let plan = ok(vec![code(
        0,
        "let n = parseFloat(\"nope\"); let arr = push([1], n); out = concat(arr, [1.5]);",
    )]);
    let out = plan.provenance.iter().rfind(|o| o.name() == "out").unwrap();
    assert_eq!(out.ty, DataType::Array(Box::new(DataType::F64)));
    let rows = run(&plan, &[r#"{}"#]);
    assert_eq!(rows[0]["out"], json!([1.0, null, 1.5]));
}

/// A loop that pushes under an `if` computes the value only where the `if` holds: an element it leaves notes
/// nothing.
#[test]
fn a_filtered_push_notes_nothing_for_an_element_it_leaves() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let o: array<f64> = []; for (let x of xs) { if (x != 0) { o = push(o, 100 / x); } } out = o;",
        ),
    ]);
    let docs = [r#"{"xs":[0,4]}"#];
    assert_eq!(run(&plan, &docs)[0]["out"], json!([25.0]));
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(errors.entries().is_empty(), "{:?}", errors.entries());
}

/// A body whose trips do not depend on one another runs once over every element, and answers what the general loop,
/// which a `try` around it forces, answers.
#[test]
fn an_independent_body_folds_and_answers_as_the_general_loop_does() {
    let docs = [
        r#"{"xs":[],"groups":[]}"#,
        r#"{"xs":[1,3,null,5],"groups":[{"xs":[1,2]},{"xs":[]},{"xs":[3,0]}]}"#,
        r#"{"xs":null,"groups":null}"#,
        r#"{"xs":[4],"groups":[{"xs":null}]}"#,
    ];
    let cases = [
        (
            "let p = 0; let n = 0;",
            "for (let x of xs) { if (x > 2) { p = p + x; } else { n = n + 1; } }",
            "pos = p; neg = n;",
        ),
        ("let o = [0];", "for (let x of xs) { o = o.push(x); }", "o2 = o;"),
        (
            "let t = 0;",
            "for (let x of xs) { if (x == 3) { continue; } t = t + 1; }",
            "t2 = t;",
        ),
        (
            "let o = [0];",
            "for (let x of xs) { if (x == 3) { o = push(o, x); } else if (x > 3) { o = push(o, -x); } }",
            "o2 = o;",
        ),
        (
            "let o = [0];",
            "for (let x of xs) { if (x == 1) { o = push(o, x); continue; } if (x > 3) { o = push(o, -x); break; } }",
            "o2 = o;",
        ),
        // A row takes no element after the one that ends its loop, nor that element's exceptions.
        (
            "let o = [0]; let n = 0;",
            "for (let x of xs) { n = n + 1; if (x == 3) { break; } o = push(o, x); }",
            "o2 = o; n2 = n;",
        ),
        (
            "let o = [0];",
            r#"for (let x of xs) { o = push(o, x); if (x == 3) { break; } let n = parseInt(x == null ? "z" : "5"); }"#,
            "o2 = o;",
        ),
        (
            "function first(xs) { for (let x of xs) { if (x > 1) { return x; } } return -1; }",
            "out = first(xs);",
            "",
        ),
        (
            "let o = [0]; let last = 0;",
            r#"try { for (let x of xs) { o = push(o, x); last = parseInt(x == 3 ? "z" : "5"); } } catch (e) { why = e.message; }"#,
            "o2 = o; last2 = last;",
        ),
        (
            "let good = [0]; let bad = 0;",
            r#"for (let x of xs) {
                try { let t = x == 3 ? "z" : "5"; let n = parseInt(t); good = push(good, n); } catch (e) { bad = bad + 1; }
            }"#,
            "g2 = good; b2 = bad;",
        ),
        (
            "let s = \"\";",
            "for (let x of xs) { if (x > 1) { if (x > 3) { s = s + \"a\" + \"b\"; } } else { let z = x; } }",
            "s2 = s;",
        ),
        ("", "out = xs.map(x => { if (x == null) { return 0; } x * 10 });", ""),
        ("", "out = xs.map(x => { let y = x * 2; y + 1 });", ""),
        ("", "out = xs.filter(x => x > 1).map(x => x - 1);", ""),
        ("", "out = groups.map(g => g.xs.filter(x => x > 1));", ""),
    ];
    // `a_loop_that_gathers_with_and_or_or_folds` tests whether this folds.
    let gathers = (
        "let last = -1; let s = \"\"; let any = false;",
        "for (let x of xs) { let y = x * 2; if (y > 4) { last = y; s = s + \"y\"; } any = y > 8 || any; }",
        "last2 = last; s2 = s; any2 = any;",
    );
    let cases = cases.into_iter().map(|case| (true, case));
    for (folds, (before, lp, after)) in cases.chain([(false, gathers)]) {
        let steps = pipeline(vec![
            code(0, &json("xs: array<i64>; groups: array<{xs: array<i64>}>;")),
            code(1, &format!("{before} {lp} {after}")),
        ]);
        let meta = smeltr::plan::fields::SourceMeta::KAFKA;
        let general = smeltr::plan::compile::compile_simple(&steps, &meta).unwrap();
        assert!(!general.barriers.is_empty(), "{lp}");
        let plan = compile(&steps, &meta).unwrap();
        assert!(!folds || plan.barriers.is_empty(), "{lp}");
        assert_eq!(run(&plan, &docs), run(&general, &docs), "{lp}");
    }
}

/// A loop in a `try` gives the record and the exceptions that the general loop gives, whichever element raises.
#[test]
fn a_loop_in_a_try_answers_as_the_general_loop_does() {
    let docs = [
        r#"{"xs":["1","b","2"]}"#,
        r#"{"xs":["b","1","2"]}"#,
        r#"{"xs":["1","2","b"]}"#,
        r#"{"xs":["1","2","3"]}"#,
        r#"{"xs":["b","1","c"]}"#,
        r#"{"xs":null}"#,
        r#"{"xs":[]}"#,
    ];
    let cases = [
        (r#"o = ["0"];"#, "o = push(o, x);"),
        ("o = [0];", "o = push(o, parseInt(x));"),
        ("o = [0];", "o = push(o, 7, parseInt(x));"),
        ("o = [0];", "o = push(o, 7); o = push(o, parseInt(x));"),
        ("o = [0];", "let n = parseInt(x); o = push(o, n);"),
        (r#"o = "";"#, r#"o = o + (parseInt(x) as str);"#),
        ("o = 0;", "o = parseInt(x);"),
        (r#"o = [0]; p = "";"#, "p = p + x; o = push(o, parseInt(x));"),
        (r#"o = [0]; p = "";"#, "o = push(o, parseInt(x)); p = p + x;"),
        ("o = [0];", r#"if (x != "1") { o = push(o, parseInt(x)); }"#),
        ("o = [0];", r#"if (x == "2") { break; } o = push(o, parseInt(x));"#),
        (
            "o = [0];",
            r#"if (x == "1") { continue; } o = push(o, parseInt(x)); o = push(o, 7);"#,
        ),
        (
            "o = [0];",
            "try { o = push(o, parseInt(x)); } catch { o = push(o, 9); }",
        ),
        (
            "o = [0];",
            "try { o = push(o, parseInt(x)); } finally { o = push(o, 9); }",
        ),
        ("o = 0;", "o = o + parseInt(x);"),
    ];
    let ends = [
        "catch (e) { why = e.message; }",
        "catch (e) { why = e.message; } finally { done = true; }",
        "finally { done = true; }",
    ];
    let mut differ = Vec::new();
    for (before, body) in cases {
        for end in ends {
            let code_ = format!("{before} try {{ for (let x of xs) {{ {body} }} }} {end}");
            let steps = pipeline(vec![code(0, &json("xs: array<str>;")), code(1, &code_)]);
            let meta = smeltr::plan::fields::SourceMeta::KAFKA;
            let general = smeltr::plan::compile::compile_simple(&steps, &meta).unwrap();
            assert!(!general.barriers.is_empty(), "{code_}");
            let plan = compile(&steps, &meta).unwrap();
            // One batch of every row, then each row alone.
            let batches = std::iter::once(&docs[..]).chain(docs.chunks(1));
            for batch in batches {
                let (got, want) = (run(&plan, batch), run(&general, batch));
                for ((doc, got), want) in batch.iter().zip(&got).zip(&want) {
                    if got != want {
                        differ.push(format!(
                            "{code_}\n  on {doc} of {} rows\n  optimized {got}\n  general   {want}",
                            batch.len()
                        ));
                    }
                }
            }
        }
    }
    assert!(differ.is_empty(), "{} differ:\n{}", differ.len(), differ.join("\n"));
}

/// A `for` over an array folds where each accumulator is left, written over or added to in one way, and read nowhere
/// else. Folded or not, it gives what the general loop gives. A body folds where its first field is true.
#[test]
fn a_loop_folds_where_its_trips_meet_only_in_its_accumulators() {
    let docs = [
        // First, so that its second element has the number of another record.
        r#"{"xs":[1,3],"s":"t","n":9223372036854775807}"#,
        r#"{"xs":[],"s":"t","n":5,"f":0.5,"a":[9],"b":true}"#,
        r#"{"xs":[1,3,null,5],"s":"t","n":5,"f":-0.5,"a":[9],"b":true}"#,
        r#"{"xs":[1,3,null,5]}"#,
        r#"{"xs":[3,1]}"#,
        r#"{"xs":[1],"s":"t","n":9223372036854775807,"f":1.7e308,"a":[],"b":false}"#,
        r#"{"xs":[9223372036854775807,2,3],"n":1,"f":1.7e308}"#,
        r#"{"xs":null,"n":1}"#,
    ];
    let cases = [
        // Each operation, on a seed that is null on some rows, with elements that add nothing among the others.
        (true, "let o = a;", "if (x > 1) { o = push(o, x); }"),
        (true, "let o = a;", "o = push(o, x, 7); if (x == 3) { o = push(o, 8); }"),
        (true, "let o = s;", r#"if (x != 3) { o = o + "y"; }"#),
        (true, "let o = s;", "o = o + (x as str);"),
        (true, "let o = n;", "if (x > 1) { o = o + x; }"),
        (true, "let o = n;", "if (x > 1) { o = o + 1; } else { o = o + 2; }"),
        (true, "let o = n;", "if (x > 1) { o = x * o; }"),
        (true, "let o = f;", "if (x > 1) { o = o + 1.7e308; }"),
        (true, "let o = -0.0;", "if (x > 1) { o = o + -0.0; }"),
        (true, "let o = f;", "if (x > 1) { o = o * 2.5; }"),
        (true, "let o = n;", "o = x;"),
        (true, "let o = n;", "if (x > 1) { o = x; }"),
        (true, "let o = b;", "if (x > 1) { o = x > 3; }"),
        (
            true,
            "let o = n;",
            "if (x == 1) { o = x; } else if (x == 3) { o = -x; }",
        ),
        // A trip that ends early.
        (
            true,
            "let o = a; let k = n;",
            "k = x; if (x == 3) { break; } o = push(o, x);",
        ),
        (true, "let o = a;", "if (x == 3) { continue; } o = push(o, x);"),
        (true, "let o = n;", "if (x == 3) { o = x; break; }"),
        (true, "let o = n;", "if (x == 1) { continue; } if (x > 3) { o = x; }"),
        // A `?:` whose condition is a name: another accumulator's, or one from before the loop.
        (true, "let k = false; let o = n;", "k = x > 1; o = k ? -x : o;"),
        (true, "let k = b; let o = n;", "o = k ? x : o;"),
        // A merge that nothing uses, before the write that the trip ends with or after it.
        (true, "let o = n;", "if (x > 1) { o = x; } o = 7;"),
        (true, "let o = n;", "let u = o; if (x > 1) { u = x; } o = x;"),
        (
            true,
            "let o = n;",
            "let t = o; if (x > 1) { o = x; } let u = t; if (x > 3) { u = x; }",
        ),
        // In a `try`, a merge that nothing uses, after the one that the trip ends with. It stays where a way through the
        // trip has no value for it.
        (
            true,
            "let k = s == null; let o = n;",
            "if (x > 1) { o = x; } try { let p = {}; p.a = o; if (k) { delete(p.a); } } catch { }",
        ),
        (
            true,
            "let k = s == null; let o = n;",
            "if (x > 1) { o = x; } try { let p = {b: 7}; if (k) { p = {a: o}; } } catch { }",
        ),
        (
            true,
            "let k = s == null; let o = n;",
            "if (x > 1) { o = x; } try { let u = k ? 7 : o; } catch { }",
        ),
        // A later trip uses what an earlier one left.
        (false, "let o = n;", "if (o == null || x > o) { o = x; }"),
        (false, "let o = a; let k = 0;", "k = k + 1; o = push(o, k);"),
        (false, "let o = a; let k = a;", "k = push(k, x); o = k;"),
        (false, "let o = s;", r#"o = "y" + o;"#),
        // An accumulator changed in two ways.
        (false, "let o = a;", "o = push(o, x); if (x == 3) { o = [0]; }"),
        (false, "let o = n;", "o = o + 1; o = o * 2;"),
        // A number added to twice in a trip.
        (false, "let o = n;", "o = o + x; o = o + 1;"),
        // A field taken out by a key that only the record has: one from before the loop, another accumulator's, and one
        // that raises.
        (false, "let k = s; let o = {t: 1, u: 2};", "o = omit(o, k);"),
        (
            false,
            r#"let k = ""; let o = {"1": 1, u: 2};"#,
            "k = x as str; o = omit(o, k);",
        ),
        (false, r#"let o = {"5": 1, u: 2};"#, "o = omit(o, (x * n) as str);"),
        // `&&` and `||`.
        (false, "let o = b;", "o = x > 1 && o;"),
        (false, "let o = b;", "if (x > 1) { o = x > 3 || o; }"),
    ];
    let mut differ = Vec::new();
    let parse = "xs: array<i64>; s: str; n: i64; f: f64; a: array<i64>; b: bool;";
    for (folds, before, body) in cases {
        let code_ = format!("{before} for (let x of xs) {{ {body} }} out = o;");
        check_fold(folds, parse, &code_, &docs, &mut differ);
    }
    assert!(differ.is_empty(), "{} differ:\n{}", differ.len(), differ.join("\n"));
}

/// An overwrite folds however the ways through a trip meet, in and out of a `try`. It gives what the general loop
/// gives. A write that raises leaves the name as it was.
#[test]
fn an_overwrite_folds_however_the_ways_through_a_trip_meet() {
    let docs = [
        r#"{"xs":["1","2","3","4","5"],"n":9}"#,
        r#"{"xs":["5","z","3"],"n":9}"#,
        r#"{"xs":["3","z"],"n":9}"#,
        r#"{"xs":["2","z",null,"1"]}"#,
        r#"{"xs":["z"],"n":9}"#,
        r#"{"xs":[],"n":9}"#,
        r#"{"xs":null}"#,
    ];
    let bodies = [
        r#"if (x != "2") { o = parseInt(x); }"#,
        r#"if (x != "2") { o = 7; }"#,
        r#"if (x == "1") { continue; } if (x != "4") { o = parseInt(x); }"#,
        r#"if (x == "1") { o = 7; } else if (x != "4") { o = parseInt(x); }"#,
        r#"if (x == "1") { o = parseInt(x); } else if (x == "3") { o = 7; } else { q = 8; }"#,
        r#"if (x == "1") { o = 7; } else { o = parseInt(x); }"#,
        r#"if (x != "1") { if (x != "4") { o = parseInt(x); } }"#,
        r#"if (x == "3") { break; } if (x != "1") { o = parseInt(x); }"#,
        r#"if (x == "3") { o = parseInt(x); break; } if (x == "2") { o = 7; continue; } q = 8;"#,
        r#"if (x == "4") { return -1; } if (x == "3") { break; } o = parseInt(x);"#,
        r#"if (x == "3") { return parseInt(x); } if (x == "5") { o = 7; break; }"#,
    ];
    let around = [
        (true, "for (let x of xs) { BODY }"),
        (true, "for (let x of xs) { try { BODY } catch { r = push(r, x); } }"),
        // The `catch` drops what the trip wrote before it raised.
        (true, "for (let x of xs) { try { BODY } catch { o = 6; } }"),
        (true, r#"try { for (let x of xs) { BODY } } catch { r = ["caught"]; }"#),
    ];
    let parse = "xs: array<str>; n: i64;";
    let mut differ = Vec::new();
    for body in bodies {
        for (folds, around) in around {
            let code_ = format!(
                "function f(xs: array<str>, n: i64): i64 {{ let o = n; let q = 0; let r: array<str> = []; {} \
                 seen = [q, length(r)]; return o; }} out = f(xs, n);",
                around.replace("BODY", body)
            );
            check_fold(folds, parse, &code_, &docs, &mut differ);
        }
    }
    // A name that many nested `if`s write, each of which meets what was there before on two sides.
    let many: Vec<String> = (0..24)
        .map(|i| format!(r#"if (x != "{i}") {{ if (x != "5") {{ o = {i}; }} }}"#))
        .collect();
    let code_ = format!("let o = n; for (let x of xs) {{ {} }} out = o;", many.join(" "));
    check_fold(true, parse, &code_, &docs, &mut differ);
    assert!(differ.is_empty(), "{} differ:\n{}", differ.len(), differ.join("\n"));
}

/// A sum that overflows in a `try` leaves the name as it was, and the trips go on or stop as the `catch` says. The
/// answers and the exceptions are the general loop's.
#[test]
fn a_sum_that_overflows_in_a_try_answers_as_the_general_loop_does() {
    let docs = [
        r#"{"xs":[1,1,9223372036854775807],"n":9223372036854775806}"#,
        r#"{"xs":[1,2,-5],"n":9223372036854775806}"#,
        r#"{"xs":[1,2],"n":3}"#,
        r#"{"xs":[],"n":3}"#,
    ];
    let mut differ = Vec::new();
    for code_ in [
        "let o = n; for (let x of xs) { try { o = o + x; } catch { } } out = o;",
        "let o = n; let c = 0; for (let x of xs) { try { o = o + x; } catch { c = x; } } out = o; last = c;",
        "let o = n; let c = 0; try { for (let x of xs) { o = o + x; c = x; } } catch { } out = o; last = c;",
    ] {
        check_fold(false, "xs: array<i64>; n: i64;", code_, &docs, &mut differ);
    }
    assert!(differ.is_empty(), "{} differ:\n{}", differ.len(), differ.join("\n"));
}

/// Notes in `differ` where `folds` and `code_` does not fold, and where its answers or the kinds of its exceptions are
/// not the general loop's.
fn check_fold(folds: bool, parse: &str, code_: &str, docs: &[&str], differ: &mut Vec<String>) {
    let steps = pipeline(vec![code(0, &json(parse)), code(1, code_)]);
    let meta = smeltr::plan::fields::SourceMeta::KAFKA;
    let general = smeltr::plan::compile::compile_simple(&steps, &meta).unwrap();
    assert!(!general.barriers.is_empty(), "{code_}");
    let plan = compile(&steps, &meta).unwrap();
    if folds && !plan.barriers.is_empty() {
        differ.push(format!("{code_}\n  does not fold"));
    }
    for batch in std::iter::once(docs).chain(docs.chunks(1)) {
        let (got, want) = (run_kinds(&plan, batch), run_kinds(&general, batch));
        for ((doc, got), want) in batch.iter().zip(&got).zip(&want) {
            if got != want {
                differ.push(format!("{code_}\n  on {doc}\n  folded  {got}\n  general {want}"));
            }
        }
    }
}

/// A value is computed where something uses it, or uses its exception. It goes where nothing does, and its exception
/// with it.
#[test]
fn a_value_goes_only_where_nothing_uses_it() {
    let cases: [(&[&str], bool, Value); 16] = [
        // A later instruction reads it.
        (&["let u = parseInt(s); out = u ?? 1;"], true, json!(1)),
        (&["if (parseInt(s) > 1) { out = 1; }"], true, json!(null)),
        (&["if (parseInt(s) > 1) { drop(); } out = 1;"], true, json!(1)),
        (
            &["let t = 0; for (let x of [1, 2]) { t = t + parseInt(s); } out = t;"],
            true,
            json!(null),
        ),
        // The record has it at the end.
        (&["out = parseInt(s);"], true, json!(null)),
        // A step leaves it under a name.
        (&["out = parseInt(s);", "out = 1;"], true, json!(1)),
        // A `try` uses its exception.
        (&["out = 1; try { parseInt(s); } catch { out = 2; }"], false, json!(2)),
        (&["out = 1; try { parseInt(s); out = 2; } finally { }"], true, json!(1)),
        (
            &["out = 1; try { for (let x of [1, 2]) { parseInt(s); } } catch { out = 2; }"],
            false,
            json!(2),
        ),
        (
            &["out = 1; for (let x of [1, 2]) { try { let u = x + parseInt(s); } catch { out = 2; } }"],
            false,
            json!(2),
        ),
        // Nothing uses it.
        (&["parseInt(s); out = 1;"], false, json!(1)),
        (&["let u = parseInt(s); out = 1;"], false, json!(1)),
        (&["let u = parseInt(s); let v = u + 1; out = 1;"], false, json!(1)),
        (&["out = parseInt(s); out = 1;"], false, json!(1)),
        (&["out = 1; for (let x of [1, 2]) { parseInt(s); }"], false, json!(1)),
        (&["out = 1; if (s == \"x\") { let u = parseInt(s); }"], false, json!(1)),
    ];
    for (steps, raises, out) in cases {
        let body = (1..).zip(steps.iter()).map(|(id, body)| code(id, body));
        let plan = ok(std::iter::once(code(0, &json("s: str;"))).chain(body).collect());
        let row = &run(&plan, &[r#"{"s":"x"}"#])[0];
        assert_eq!(
            (row["smeltr"].is_object(), &row["out"]),
            (raises, &out),
            "{steps:?} gave {row}"
        );
    }
}

/// Each row as text, because `-0.0` and `0.0` are equal as numbers. A fold's `Overflow` names its operands by value, and
/// the general loop's by name, so an exception is its kind.
fn run_kinds(plan: &Plan, batch: &[&str]) -> Vec<String> {
    let mut rows = run(plan, batch);
    for exceptions in rows
        .iter_mut()
        .filter_map(|row| row.pointer_mut("/smeltr/exception/exceptions"))
    {
        for exception in exceptions.as_array_mut().unwrap() {
            exception.as_object_mut().unwrap().remove("message");
        }
    }
    rows.iter().map(Value::to_string).collect()
}

/// `push` gives the array with the value at its end, and the array and the value it was given stay as they were.
#[test]
fn a_push_leaves_its_array_and_its_value_as_they_were() {
    // Three values of each type: two that differ, and a null.
    let types = [
        ("i64", "1", "2"),
        ("str", r#""one""#, r#""""#),
        ("bool", "true", "false"),
        ("array<i64>", "[1,2]", "[]"),
        ("{k: str, n: i64}", r#"{"k":"a","n":1}"#, r#"{"k":"b","n":2}"#),
    ];
    for (ty, x, y) in types {
        let value = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        let (one, two) = (value(x), value(y));
        let parse = json(&format!("a: array<{ty}>; v: {ty}; xs: array<{ty}>;"));
        let plan = |body: &str| ok(vec![code(0, &parse), code(1, body)]);

        // No row has an array, then one row has.
        let body = "let once = push(a, v); let twice = push(once, v); o1 = once; o2 = twice; o3 = v; o4 = length(a);";
        let none = [format!(r#"{{"v":{x}}}"#), format!(r#"{{"v":{y}}}"#), "{}".to_string()];
        let some = [&none[..], &[format!(r#"{{"v":{y},"a":[{x}]}}"#)]].concat();
        for docs in [&none[..], &some[..]] {
            let rows = run(&plan(body), &docs.iter().map(String::as_str).collect::<Vec<_>>());
            for (row, v) in rows.iter().zip([&one, &two]) {
                assert_eq!(row["o1"], json!([v]), "{ty}");
                assert_eq!(row["o2"], json!([v, v]), "{ty}");
                assert_eq!(&row["o3"], v, "{ty}");
            }
            assert_eq!(rows[2]["o1"], json!([null]), "{ty}");
            if let Some(row) = rows.get(3) {
                assert_eq!(row["o1"], json!([one, two]), "{ty}");
                assert_eq!(row["o2"], json!([one, two, two]), "{ty}");
                assert_eq!(row["o4"], json!(1), "{ty}");
            }
        }

        // A loop pushes each element on two arrays, with no array before it, then one. The last loop leaves early.
        let docs = [
            format!(r#"{{"xs":[{x},{y}]}}"#),
            r#"{"xs":[]}"#.to_string(),
            format!(r#"{{"xs":[{y},null,{x}]}}"#),
        ];
        let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
        let full = [json!([one, two]), json!([]), json!([two, null, one])];
        let body = format!(
            "let p: array<{ty}> = []; let q: array<{ty}> = []; for (let x of xs) {{ p = push(p, x); q = push(q, x); }} \
             let r = p; for (let x of xs) {{ r = push(r, x); }} \
             let s: array<{ty}> = []; for (let x of xs) {{ s = push(s, x); if (length(xs) == 3) {{ break; }} }} \
             o1 = p; o2 = q; o3 = r; o4 = s; o5 = xs;"
        );
        let plan = plan(&body);
        for (row, full) in run(&plan, &docs).iter().zip(&full) {
            let elements = full.as_array().unwrap();
            let left = if elements.len() == 3 { 1 } else { elements.len() };
            assert_eq!(&row["o1"], full, "{ty}");
            assert_eq!(&row["o2"], full, "{ty}");
            assert_eq!(row["o3"], json!([&elements[..], &elements[..]].concat()), "{ty}");
            assert_eq!(row["o4"], json!(elements[..left]), "{ty}");
            assert_eq!(&row["o5"], full, "{ty}");
        }
    }
}

/// A `finally`'s local ends with it, in a loop too.
#[test]
fn a_finally_may_have_a_local_in_a_loop() {
    let body = "let n = 0; for (let x of [1, 2]) { try { n = n + x; } finally { let y = x; n = n + y; } } out = n;";
    let plan = ok(vec![code(0, body)]);
    assert_eq!(run(&plan, &["{}"])[0]["out"], json!(6));
}

/// A body that reads its accumulator, or prepends text to it, depends on the trip before, and runs trip by trip. So does
/// one that passes a value from one accumulator to another.
#[test]
fn a_body_reading_its_accumulator_or_prepending_to_it_runs_per_trip() {
    for (decl, src, doc, want) in [
        (
            "xs: array<i64>;",
            "let seen = [-1]; for (let x of xs) { if (!seen.includes(x)) { seen = push(seen, x); } } out = seen;",
            r#"{"xs":[1,1,2]}"#,
            json!([-1, 1, 2]),
        ),
        (
            "xs: array<str>;",
            r#"let s = ""; for (let x of xs) { if (x != "") { s = x + s; } } out = s;"#,
            r#"{"xs":["a","b","c"]}"#,
            json!("cba"),
        ),
        (
            "xs: array<i64>;",
            "let a = 0; let b = 0; for (let x of xs) { b = a; a = x; } out = b;",
            r#"{"xs":[1,2,3]}"#,
            json!(2),
        ),
    ] {
        let plan = ok(vec![code(0, &json(decl)), code(1, src)]);
        assert_eq!(plan.barriers.len(), 1, "{src}");
        assert_eq!(run(&plan, &[doc])[0]["out"], want, "{src}");
    }
}

/// `acc && e` runs `e` only while `acc` is true, and `acc || e` only while it is false: such a loop runs trip by trip,
/// and a division a decided row skips notes nothing.
#[test]
fn a_logical_accumulator_first_short_circuits_each_trip() {
    for (src, want) in [
        (
            "let a = true; for (let x of xs) { a = a && 100 / x > 1; } out = a;",
            false,
        ),
        (
            "let a = false; for (let x of xs) { a = a || 100 / x < 1; } out = a;",
            true,
        ),
    ] {
        let plan = ok(vec![code(0, &json("xs: array<i64>;")), code(1, src)]);
        assert_eq!(plan.barriers.len(), 1, "{src}");
        let docs = [r#"{"xs":[200,0]}"#];
        assert_eq!(run(&plan, &docs)[0]["out"], json!(want), "{src}");
        let errors = run_scoped_on(&plan, &docs, None);
        assert!(errors.entries().is_empty(), "{src}: {:?}", errors.entries());
    }
}

/// Where the left side of `&&`, `||` or `??` decides a row, an error in the right side adds no exception on that row.
/// That holds in a value written to an array element too.
#[test]
fn a_side_a_row_never_needs_notes_nothing_in_an_array_write() {
    for (src, want) in [
        (
            "let xs = [true]; xs[0] = n != 0 && 100 / n > 1; out = xs[0];",
            json!(false),
        ),
        (
            "let xs = [false]; xs[0] = n == 0 || 100 / n > 1; out = xs[0];",
            json!(true),
        ),
        ("let xs = [0.5]; xs[0] = f ?? 100 / n; out = xs[0];", json!(2.5)),
    ] {
        let plan = ok(vec![code(0, &json("n: i64; f: f64;")), code(1, src)]);
        let docs = [r#"{"n":0,"f":2.5}"#];
        assert_eq!(run(&plan, &docs)[0]["out"], want, "{src}");
        let errors = run_scoped_on(&plan, &docs, None);
        assert!(errors.entries().is_empty(), "{src}: {:?}", errors.entries());
    }
}

/// An overwritten variant accumulator stays a variant, which a row that runs no trip keeps: an operator on it is
/// refused, as it is after the general loop.
#[test]
fn an_overwritten_variant_accumulator_stays_a_variant() {
    let e = err(vec![
        code(0, &json("xs: array<i64>; v: variant;")),
        code(1, "let t = v; for (let x of xs) { t = x; } out = t + 1;"),
    ]);
    assert!(e.contains("`t` is a variant"), "{e}");
}

/// A write that fails keeps the type its name has: the loop around it reports nothing more.
#[test]
fn a_failed_write_in_a_loop_keeps_its_names_type() {
    let error = compile_err(vec![
        code(0, &json("rs: array<{n: i64, ...}>;")),
        code(1, "total = 0; for (let r of rs) { total = total + (r.extra.n ?? 0); }"),
    ]);
    assert!(error.to_string().contains("is a variant"), "{error:?}");
}

/// A `for` over a variant is refused as any other use of one is, naming it.
#[test]
fn a_for_over_a_variant_names_it() {
    let error = compile_err(vec![
        code(0, &json("")),
        code(1, "for (let r of Records) { let x = r; }"),
    ]);
    assert!(error.to_string().contains("`Records` is a variant"), "{error:?}");
}

/// `filter` over a variant reports the variant, not `for...of`'s refusal of what is not an array.
#[test]
fn a_filter_over_a_variant_reports_the_variant() {
    let error = compile_err(vec![
        code(0, &json("")),
        code(1, "failed = Records.filter(r => r.errorCode != null);"),
    ]);
    assert!(error.to_string().contains("is a variant"), "{error:?}");
    assert!(!error.to_string().contains("for...of"), "{error:?}");
}

/// What a folded accumulator notes names the accumulator, as the general loop's write does.
#[test]
fn a_folded_accumulators_overflow_names_it() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(1, "total = 0; for (let x of xs) { total = total + x; let z = x; }"),
    ]);
    assert!(plan.barriers.is_empty());
    let errors = run_scoped_on(&plan, &[r#"{"xs":[9223372036854775807,1]}"#], None);
    let names = plan.slot_names();
    let fields: Vec<_> = errors
        .entries()
        .iter()
        .map(|e| e.field.and_then(|f| names.get(&f).cloned()))
        .collect();
    assert_eq!(fields, [Some("total".to_string())]);
}

/// A float fold that leaves `f64`'s range fails its row as `+` does: null, marked `Overflow`, naming the accumulator.
#[test]
fn a_float_folds_overflow_names_it() {
    let plan = ok(vec![
        code(0, &json("xs: array<f64>;")),
        code(1, "total = 0.5; for (let x of xs) { total = total * x; let z = x; }"),
    ]);
    assert!(plan.barriers.is_empty());
    let errors = run_scoped_on(&plan, &[r#"{"xs":[1e308,10.0]}"#], None);
    let names = plan.slot_names();
    let got: Vec<_> = errors
        .entries()
        .iter()
        .map(|e| (e.kind.label(), e.field.and_then(|f| names.get(&f).cloned())))
        .collect();
    assert_eq!(got, [("Overflow", Some("total".to_string()))]);
}

/// A function's value has the fields its return type names and any other the function gives it, whichever `return` a row
/// takes.
#[test]
fn a_returned_object_keeps_the_keys_its_type_does_not_name() {
    for body in [
        "function f(n: i64): {x: i64} { return {x: n, more: 2}; } o = f(1);",
        "function f(n: i64): {x: i64} { if (n > 0) { return {x: n, more: 2}; } else { return {x: 0}; } } o = f(1);",
        "function g(): {x: i64, more: i64} { return {x: 1, more: 2}; }
         function f(k: i64): {x: i64} { if (k <= 0) { return g(); } return f(k - 1); } o = f(2);",
    ] {
        let got = &run(&ok(vec![code(0, body)]), &["{}"])[0]["o"];
        assert_eq!(*got, json!({"x": 1, "more": 2}), "{body}");
    }
}

/// One `return` may give an object and another a value of another type.
#[test]
fn a_function_may_return_an_object_or_another_value() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, "function f(n) { if (n > 1) { return {a: n}; } return n; } o = f(n);"),
    ]);
    let rows = run(&plan, &[r#"{"n": 2}"#, r#"{"n": 1}"#]);
    assert_eq!((&rows[0]["o"], &rows[1]["o"]), (&json!({"a": 2}), &json!(1)));
}

/// An operator folding a variant accumulator is refused, as it is in the general loop.
#[test]
fn a_loop_folding_a_variant_with_an_operator_is_refused() {
    let e = err(vec![
        code(0, &json("xs: array<i64>; v: variant;")),
        code(1, "let t = v; for (let x of xs) { t = t && x > 1; } out = t;"),
    ]);
    assert!(e.contains("`t` is a variant"), "{e}");
}

/// An element an `if` in a folded body skips notes nothing, whatever the accumulator folds.
#[test]
fn a_folded_body_notes_nothing_for_an_element_its_if_skips() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let t = 0.0; for (let x of xs) { if (x != 0) { t = t + 100 / x; } } out = t;",
        ),
    ]);
    assert!(plan.barriers.is_empty());
    let docs = [r#"{"xs":[0,4]}"#];
    assert_eq!(run(&plan, &docs)[0]["out"], json!(25.0));
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(errors.entries().is_empty(), "{:?}", errors.entries());
}

/// An `i64` pushed onto an `array<f64>` in a loop widens, as one `push` does.
#[test]
fn a_loop_pushing_i64_onto_f64_widens_each_value() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let o: array<f64> = [0.5]; for (let x of xs) { o = push(o, x); } out = o;",
        ),
    ]);
    assert_eq!(run(&plan, &[r#"{"xs":[1,2]}"#])[0]["out"], json!([0.5, 1.0, 2.0]));
}

/// A pushed array widens at any depth, as one `push` does.
#[test]
fn a_loop_pushing_widens_a_value_at_any_depth() {
    let plan = ok(vec![
        code(0, &json("grid: array<array<i64>>;")),
        code(
            1,
            "let o: array<array<f64>> = []; for (let row of grid) { o = push(o, row); } out = o;",
        ),
    ]);
    assert_eq!(run(&plan, &[r#"{"grid":[[1,2]]}"#])[0]["out"], json!([[1.0, 2.0]]));
}

/// A chain of names first written `[]`, each typed by the one written before it, however long it is.
#[test]
fn a_long_chain_of_names_first_written_empty_is_typed() {
    let names: Vec<String> = (0..12).map(|i| format!("a{i}")).collect();
    let mut body: String = names.iter().map(|n| format!("let {n} = []; ")).collect();
    body += "a11 = push(a11, 1); ";
    for pair in names.windows(2).rev() {
        body += &format!("{0} = push({0}, {1}); ", pair[0], pair[1]);
    }
    let plan = ok(vec![code(0, &format!("{body} out = a0;"))]);
    let nested = names.iter().skip(1).fold(json!([1]), |inner, _| json!([inner]));
    assert_eq!(run(&plan, &["{}"])[0]["out"], nested);
}

/// A loop that pushes nothing leaves a null array null: one with no element, or whose `if` takes none.
#[test]
fn a_loop_that_pushes_nothing_keeps_a_null_array() {
    for (body, doc) in [
        (
            "let o: array<i64> = null; for (let x of xs) { o = push(o, x); } out = o;",
            r#"{"xs":[]}"#,
        ),
        (
            "let o: array<i64> = null; for (let x of xs) { if (x > 10) { o = push(o, x); } } out = o;",
            r#"{"xs":[1]}"#,
        ),
    ] {
        let plan = ok(vec![code(0, &json("xs: array<i64>;")), code(1, body)]);
        let rows = run(&plan, &[doc]);
        assert!(rows.iter().all(|r| r.get("out").is_none()), "{body}: {rows:?}");
    }
}

/// Two blocks may each bind a name of one spelling first written `[]`: each takes the type of its own writes.
#[test]
fn each_block_types_its_own_name_first_written_empty() {
    let plan = ok(vec![
        code(0, &json("a: bool;")),
        code(
            1,
            "if (a) { let o = []; o = push(o, 1); x = o; } else { let o = []; o = push(o, 2.5); y = o; }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"a":true}"#, r#"{"a":false}"#]);
    assert_eq!(cols(&rows, &["x", "y"]), rows![[[1], null], [null, [2.5]]]);
}

/// A name that holds null has no type to keep, so a write on some paths gives it one, and null meets it as that type.
#[test]
fn a_null_takes_the_type_of_the_writes_that_meet_it() {
    let plan = ok(vec![
        code(0, &json("flag: bool;")),
        code(
            1,
            "let seed: str = null; let x = seed; if (flag) { x = null; } if (flag) { x = \"ok\"; } out = x;
             xs: array<str> = []; o: {name: str} = {name: null};",
        ),
    ]);
    let rows = run(&plan, &[r#"{"flag":true}"#, r#"{"flag":false}"#]);
    assert_eq!(rows[0]["out"], json!("ok"));
    assert!(rows[1].get("out").is_none());
}

/// A `while` tests its condition at the end of each trip, so a row takes a trip only where the condition held:
/// `while (i < 2)` from 0 runs its body twice, with no third trip that only fails the test.
#[test]
fn a_while_takes_a_trip_only_where_its_condition_held() {
    let plan = ok(vec![code(0, "let i = 0; while (i < 2) { i = i + 1; } out = i;")]);
    let (body, other) = foreach_shape(&plan, 0);
    assert_eq!(function_calls(&plan, &["{}"], 0), (other + 1 + 2 * body) as u64);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out"]), rows![[2]]);
}

/// A loop accumulates an array as it does a scalar: a row that runs keeps the body's last value, one that runs no trip
/// its value from before.
#[test]
fn a_loop_accumulates_an_array() {
    let plan = ok(vec![code(
        0,
        "let x: array<i64> = null; let i = 0; while (i < 1) { x = [1]; i = i + 1; } out = x;",
    )]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out"]), rows![[[1]]]);

    let plan = ok(vec![
        parse(0, &[("ns", DataType::Array(Box::new(DataType::I64)))]),
        code(1, "a = [1, 2]; for (let x of ns) { a[0] = x; }"),
    ]);
    let rows = run(&plan, &[r#"{"ns": [5, 6]}"#, r#"{"ns": []}"#]);
    assert_eq!(cols(&rows, &["a"]), rows![[[6, 2]], [[1, 2]]]);
}

/// A row-barrier loop's result takes the type its values carry. A member of a built object is a variant, so a value
/// written in the body meets the pre-loop value as a variant: each row keeps its own, a number a number.
#[test]
fn a_loops_results_take_the_type_their_values_carry() {
    let docs = [
        pairs_doc(&[("a", json!(5)), ("k", json!(1))], json!({"n": [1, 2]})),
        pairs_doc(&[("a", json!(6)), ("k", json!(3))], json!({"n": []})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let plan = |body: &str| {
        ok(vec![
            code(0, &json("n: array<i64>; pairs: array<{key: str, value: i64}>;")),
            build(1, "m"),
            code(2, body),
        ])
    };
    assert_eq!(
        cols(
            &run(
                &plan(
                    r#"q = m.a; w = m.k; a: variant = null; k: variant = null; for (let x of n) { a = m.a; k = m.k; q = "s"; w = 0.5; }"#
                ),
                &docs
            ),
            &["a", "k", "q", "w"]
        ),
        rows![[5, 1, "s", 0.5], [null, null, 6, 3]]
    );

    // A name bound before the loop keeps its type in it: the member is written `as` it.
    let every = plan(r#"q = "s"; r: i64 = null; for (let x of n) { q = m.k as str; r = 1; }"#);
    assert_eq!(cols(&run(&every, &docs[..1]), &["q"]), rows![["1"]]);
}

/// A row answers only for the value it took (design doc, Columnar data model). Each body here divides by an element
/// on a path row 0 does not take and row 1 does, so row 1 alone fails.
#[test]
fn a_row_does_not_answer_for_a_branch_it_did_not_take() {
    for body in [
        // A `for` under a guard, compiled to a fold.
        "let total = 0.0; if (flag) { for (let x of xs) { total += 100 / x; } }",
        // A `map` in a ternary's branch.
        "r = flag ? xs.map(x => 100 / x) : xs.map(x => 1.0);",
        "r = !flag ? xs.map(x => 1.0) : xs.map(x => 100 / x);",
        // A `map` under an `if`.
        "r: array<f64> = null; if (flag) { r = xs.map(x => 100 / x); }",
        // A `map` in an operand the row never reaches.
        "b = flag && xs.map(x => 100 / x)[0] > 1;",
        "b = !flag || xs.map(x => 100 / x)[0] > 1;",
        // The coalesce falls through where its left side is null.
        "n = (flag ? null : 1.0) ?? xs.map(x => 100 / x)[0];",
        // The condition of a ternary holding a `map` is computed ahead of it, under the region it sits in.
        "r: array<i64> = null; if (flag) { r = (100 / xs[0] > 1) ? xs.map(x => x) : xs.map(x => x * 2); }",
        // So is the prefix of an operand holding one.
        "b: bool = null; if (flag) { b = 100 / xs[0] > 1 && xs.map(x => x)[0] > 0; }",
        // A loop's iterable, and a map's computed source, are read under the region too.
        "k: i64 = null; if (flag) { for (let x of (100 / xs[0] > 1 ? xs : xs)) { k = x; } }",
        "r: array<i64> = null; if (flag) { r = (100 / xs[0] > 1 ? xs : xs).map(x => x + 1); }",
        // A nested `if` with an `else` computes its condition ahead, under the region it sits in.
        "k: i64 = null; if (flag) { if (100 / xs[0] > 1) { k = 1; } else { k = 2; } }",
        // A guarded fold inside another loop retracts as one at the top level does.
        "let total = 0.0; for (let y of xs) { if (flag) { for (let x of xs) { total += 100 / x; } } }",
    ] {
        let plan = ok(vec![code(0, &json("flag: bool; xs: array<i64>;")), code(1, body)]);
        let docs = [r#"{"flag":false,"xs":[0]}"#, r#"{"flag":true,"xs":[0]}"#];
        let errors = run_scoped_on(&plan, &docs, None);
        assert_eq!(errors.error_rows(), vec![1], "{body}: {:?}", errors.entries());
    }
}

/// A general loop runs its masked rows not at all: a masked row keeps its seed as it was, a number beside the text a
/// row that ran wrote, and nothing is noted.
#[test]
fn a_masked_rows_kept_seed_stays_as_it_was() {
    let plan = ok(vec![
        code(
            0,
            &json("flag: bool; xs: array<i64>; pairs: array<{key: str, value: i64}>;"),
        ),
        build(1, "m"),
        code(
            2,
            r#"v = m.v; k: i64 = null; if (flag) { for (let x of xs) { v = "s"; k = x; } }"#,
        ),
    ]);
    let docs = [
        pairs_doc(&[("v", json!(1))], json!({"flag": false, "xs": [1]})),
        pairs_doc(&[("v", json!(1))], json!({"flag": true, "xs": [1]})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    assert_eq!(cols(&run(&plan, &docs), &["v"]), rows![[1], ["s"]]);
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(errors.entries().is_empty(), "{:?}", errors.entries());
}

/// The operands before a `map` reach the chain as themselves: a declared text beside another is what the chain
/// takes, and nothing is rendered on the way.
#[test]
fn the_operands_ahead_of_a_map_keep_their_types() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; a: str; b: str;")),
        code(1, r#"r = a ?? b ?? xs.map(x => "f")[0];"#),
    ]);
    let docs = [
        r#"{"xs":[1],"a":"9007199254740993"}"#,
        r#"{"xs":[1],"b":"1.5"}"#,
        r#"{"xs":[1]}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["r"]),
        rows![["9007199254740993"], ["1.5"], ["f"]]
    );
    // A number beside the chain's text does not meet it: the result is a variant, each row keeping its own value.
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; a: i64;")),
        code(1, r#"r = a ?? xs.map(x => "f")[0];"#),
    ]);
    let r = plan.tree.leaf("r").unwrap();
    assert_eq!(plan.slot_layout[r], DataType::Variant);
    assert_eq!(
        cols(&run(&plan, &[r#"{"xs":[1],"a":9}"#, r#"{"xs":[1]}"#]), &["r"]),
        rows![[9], ["f"]]
    );
}

/// An operand ahead of a map runs on the rows the operands before it left open, as it would in the chain.
#[test]
fn an_operand_ahead_of_a_map_runs_where_the_chain_reaches_it() {
    for body in [
        "n = a ?? 100 / d ?? xs.map(x => 1.0)[0];",
        "b = a == null && 100 / d > 1 && xs.map(x => x)[0] > 0;",
        "b = a != null || 100 / d > 1 || xs.map(x => x)[0] > 0;",
    ] {
        let plan = ok(vec![code(0, &json("a: i64; d: i64; xs: array<i64>;")), code(1, body)]);
        let docs = [r#"{"a":1,"d":0,"xs":[1]}"#, r#"{"d":0,"xs":[1]}"#];
        let errors = run_scoped_on(&plan, &docs, None);
        assert_eq!(errors.error_rows(), vec![1], "{body}: {:?}", errors.entries());
    }
}

/// Two maps in one chain: the guard of the second is built from null tests, not from a coalesce of its own, and
/// each row takes the first operand that has a value.
#[test]
fn a_chain_with_two_maps_takes_the_first_value() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; a: str;")),
        code(1, r#"r = a ?? xs.map(x => "first")[0] ?? xs.map(x => "second")[0];"#),
    ]);
    let docs = [r#"{"a":"7","xs":[1]}"#, r#"{"xs":[1]}"#, r#"{"xs":[]}"#];
    assert_eq!(cols(&run(&plan, &docs), &["r"]), rows![["7"], ["first"], [null]]);
    // Only the row whose array is empty reads past its end, once for each map it reaches.
    let errors = run_scoped_on(&plan, &docs, None);
    let outside: Vec<(u32, &ExceptionKind)> = errors.entries().iter().map(|a| (a.row, &a.kind)).collect();
    assert_eq!(
        outside,
        [
            (2, &ExceptionKind::IndexOutOfRange),
            (2, &ExceptionKind::IndexOutOfRange)
        ],
        "{:?}",
        errors.entries()
    );
}

/// A ternary over a variant keeps each row's value as the branch it took had it, and notes nothing.
#[test]
fn a_ternary_over_a_variant_keeps_each_rows_value() {
    let plan = ok(vec![
        code(0, &json("flag: bool; pairs: array<{key: str, value: i64}>;")),
        build(1, "m"),
        code(2, r#"r = flag ? m.n : "x";"#),
    ]);
    let docs = [
        pairs_doc(&[("n", json!(5))], json!({"flag": true})),
        r#"{"flag":true}"#.to_string(),
        pairs_doc(&[("n", json!(5))], json!({"flag": false})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let out = run(&plan, &docs);
    assert_eq!(out[0]["r"], json!(5), "a number stays a number");
    assert!(out[1].get("r").is_none(), "{}", out[1]);
    assert_eq!(out[2]["r"], json!("x"));
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(errors.entries().is_empty(), "{:?}", errors.entries());
}

/// A batch whose rows all take one side of an `if` or a `?:` does not compute the other side. Run alone, each row
/// takes that path; run together, the rows blend. Every row gets the same value and the same exceptions either way.
/// `n + 1` overflows on a row whose `n` is the largest i64, so an exception shows which side a row took.
#[test]
fn a_side_no_row_takes_gives_each_row_what_blending_gives() {
    let plan = ok(vec![
        code(0, &json("level: str; msg: str; n: i64;")),
        code(
            1,
            r#"out = ""; m = 0;
               if (level == "ERROR") { out = toUpperCase(msg); m = n + 1; } else { out = msg; }
               t = level == "ERROR" ? sha256(msg) : msg;
               u = level == "INFO" ? n + 1 : 0;"#,
        ),
    ]);
    let max = i64::MAX;
    let docs = [
        format!(r#"{{"level":"ERROR","msg":"disk full","n":{max}}}"#),
        format!(r#"{{"level":"INFO","msg":"ok","n":{max}}}"#),
        r#"{"level":"ERROR","msg":"late","n":1}"#.to_string(),
        r#"{"level":"INFO","msg":"fine","n":2}"#.to_string(),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let noted = |errors: &ErrorSink, row: u32| -> Vec<(u32, String)> {
        let mut v: Vec<(u32, String)> = errors
            .entries()
            .iter()
            .map(|a| (row + a.row, format!("{:?}", a.kind)))
            .collect();
        v.sort();
        v
    };

    let together = run(&plan, &docs);
    let together_noted = noted(&run_scoped_on(&plan, &docs, None), 0);
    let mut alone = Vec::new();
    let mut alone_noted = Vec::new();
    for (row, doc) in docs.iter().enumerate() {
        alone.extend(run(&plan, &[doc]));
        alone_noted.extend(noted(&run_scoped_on(&plan, &[doc], None), row as u32));
    }
    alone_noted.sort();
    assert_eq!(together, alone);
    assert_eq!(together_noted, alone_noted);
    assert_eq!(together[0]["out"], "DISK FULL");
    assert_eq!(together[1]["out"], "ok");
    assert_eq!(together[2]["m"], 2);
    assert_eq!(together[3]["u"], 3);
    let overflowed: Vec<u32> = together_noted
        .iter()
        .filter(|(_, k)| k == "Overflow")
        .map(|(r, _)| *r)
        .collect();
    assert_eq!(
        overflowed,
        vec![0, 1],
        "row 0 took `n + 1` in the `if`, row 1 in `u`'s `?:`"
    );
}

/// What a guarded block computes ahead of its blends -- a loop's array, a parser's input, a parse -- is not computed on a
/// batch the guard takes no row of. Run alone, each row takes that path; run together, the rows compute it. Every row
/// gets the same value and the same exceptions either way.
#[test]
fn a_guarded_blocks_lifted_work_gives_each_row_what_blending_gives() {
    let plan = ok(vec![
        code(0, &json("level: str; msg: str;")),
        code(
            1,
            r#"words = 0; user = "none";
               if (level == "ERROR") {
                 for (let w of split(toUpperCase(msg), " ")) { words = words + 1; }
                 let kvs = kv(replaceAll(msg, /;/, " "), {pairSep: " ", kvSep: "="});
                 user = (kvs.user ?? "unknown") as str;
               }"#,
        ),
    ]);
    let docs = [
        r#"{"level":"ERROR","msg":"user=ann;code=7 disk full"}"#,
        r#"{"level":"INFO","msg":"user=bob all fine"}"#,
        r#"{"level":"ERROR","msg":"late"}"#,
    ];
    let noted = |errors: &ErrorSink, row: u32| -> Vec<(u32, String)> {
        let mut v: Vec<(u32, String)> = errors
            .entries()
            .iter()
            .map(|a| (row + a.row, format!("{:?}", a.kind)))
            .collect();
        v.sort();
        v
    };
    let together = run(&plan, &docs);
    let together_noted = noted(&run_scoped_on(&plan, &docs, None), 0);
    let mut alone = Vec::new();
    let mut alone_noted = Vec::new();
    for (row, doc) in docs.iter().enumerate() {
        alone.extend(run(&plan, &[doc]));
        alone_noted.extend(noted(&run_scoped_on(&plan, &[doc], None), row as u32));
    }
    alone_noted.sort();
    assert_eq!(together, alone);
    assert_eq!(together_noted, alone_noted);
    assert_eq!(
        cols(&together, &["words", "user"]),
        rows![[3, "ann"], [0, "none"], [1, "unknown"]]
    );
}

/// A guarded parse that merges into the record keeps the record's undeclared keys on a row the guard does not take,
/// whether or not any row of the batch takes it.
#[test]
fn a_guarded_merge_keeps_the_records_keys_on_a_batch_no_row_takes() {
    let plan = ok(vec![
        code(0, &json("level: str; msg: str;")),
        code(1, r#"if (level == "ERROR") { Object.assign($, json(msg)); }"#),
    ]);
    let info = r#"{"level":"INFO","msg":"{}","host":"web-1"}"#;
    let error = r#"{"level":"ERROR","msg":"{\"code\":7}","host":"web-2"}"#;
    assert_eq!(run(&plan, &[info])[0]["host"], "web-1", "a batch no row takes");
    let both = run(&plan, &[info, error]);
    assert_eq!(both[0]["host"], "web-1");
    assert_eq!(both[1]["host"], "web-2");
    assert_eq!(both[1]["code"], 7);
}

/// The operands before a `map` are computed once: a divide among them is one exception, not one per reader.
#[test]
fn a_prefix_ahead_of_a_map_is_computed_once() {
    for body in [
        "b = 100 / d > 1 && xs.map(x => x)[0] > 0;",
        "b = 100 / d > 1 || xs.map(x => x)[0] > 0;",
        "n = 100 / d ?? xs.map(x => 1.0)[0];",
    ] {
        let plan = ok(vec![code(0, &json("d: i64; xs: array<i64>;")), code(1, body)]);
        let errors = run_scoped_on(&plan, &[r#"{"d":0,"xs":[1]}"#], None);
        let divides = errors
            .entries()
            .iter()
            .filter(|a| matches!(a.kind, ExceptionKind::DivideByZero))
            .count();
        assert_eq!(divides, 1, "{body}: {:?}", errors.entries());
    }
}

/// A fold is the general loop run at once, and an accumulator keeps its seed's type in both: an overwrite of another
/// type is a compile error, `as` converts it, and a value `as` refuses is null on its row.
#[test]
fn a_fold_keeps_its_seeds_type_as_the_loop_does() {
    for body in [
        "let total = 0; for (let x of xs) { total = x as i64; } r = total;",
        "k: str = null; let total = 0; for (let x of xs) { total = x as i64; k = x; } r = total;",
    ] {
        let plan = ok(vec![code(0, &json("xs: array<str>;")), code(1, body)]);
        let rows = run(&plan, &[r#"{"xs":["1","2"]}"#, r#"{"xs":["a"]}"#]);
        assert_eq!(cols(&rows, &["r"]), rows![[2], [null]], "{body}");
    }
    for body in [
        "let total = 0; for (let x of xs) { total = x; } r = total;",
        "k: str = null; let total = 0; for (let x of xs) { total = x; k = x; } r = total;",
    ] {
        let e = err(vec![code(0, &json("xs: array<str>;")), code(1, body)]);
        assert!(
            e.contains("is i64, and `x` is str; to convert the value, write `"),
            "{body}\n  got: {e}"
        );
    }

    // A value the checker left untyped is compatible with any seed, as it is in the general loop.
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(1, "let total = 0.0; for (let x of xs) { total = null; } r = total;"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"xs":[4]}"#, r#"{"xs":[]}"#]), &["r"]),
        rows![[null], [0.0]]
    );
}

/// An `f64` accumulator widens each `i64` element to `f64`, in a fold as in the general loop: the compiler coerces the
/// element, and the accumulator is `f64` on every row.
#[test]
fn an_f64_accumulator_widens_its_i64_elements() {
    for body in [
        "let total = 0.0; for (let x of xs) { total += x; } r = total;",
        "k: i64 = null; let total = 0.0; for (let x of xs) { total += x; k = x; } r = total;",
    ] {
        let plan = ok(vec![code(0, &json("xs: array<i64>;")), code(1, body)]);
        let r = plan.tree.leaf("r").unwrap();
        assert_eq!(plan.provenance[r].ty, DataType::F64, "{body}");
        assert_eq!(
            cols(&run(&plan, &[r#"{"xs":[1,2]}"#, r#"{"xs":[]}"#]), &["r"]),
            rows![[3.0], [0.0]],
            "{body}"
        );
    }
}

/// An `i64` accumulator refuses an `f64` value, in a fold as in the general loop: the fix is an `f64` seed.
#[test]
fn an_i64_accumulator_refuses_an_f64_value() {
    for body in [
        "let total = 0; for (let x of xs) { total += 100 / x; } r = total;",
        "let total = 0; for (let x of xs) { total += 100 / x; k = x; } r = total;",
    ] {
        let e = err(vec![code(0, &json("xs: array<i64>;")), code(1, body)]);
        assert!(
            e.contains("`total`") && e.contains("f64") && e.contains("i64"),
            "{body}\n  got: {e}"
        );
    }
}

/// What the fold has no kernel for is the general loop's: a date plus a span folds there, not in a panic.
#[test]
fn a_fold_without_a_kernel_is_the_general_loops() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            r#"let t = now(); for (let x of xs) { t += duration(x, "s"); } r = t;"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"xs":[1,2]}"#]);
    assert!(rows[0]["r"].is_string(), "{}", rows[0]);
}

/// An array absent on every row is an unbound map: every row keeps its seed, whatever the seed's type.
#[test]
fn a_fold_over_an_absent_array_keeps_the_seed() {
    let plan = ok(vec![
        code(0, &json("xs: array<f64>;")),
        code(1, "let total = 0.0; for (let x of xs) { total += x; } r = total;"),
    ]);
    assert_eq!(
        cols(&run(&plan, &["{}", r#"{"xs":null}"#, r#"{"xs":[]}"#]), &["r"]),
        rows![[0.0], [0.0], [0.0]]
    );
}

/// A map with no value in any element is unbound, as an absent array is. A row with an element folds to null, as
/// a null element does; a row without keeps its seed; a null seed stays null.
#[test]
fn a_fold_over_an_all_null_map_is_null_where_there_are_elements() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(1, "let total = 1; for (let x of xs) { total += x; } r = total;"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"xs":[null]}"#, r#"{"xs":[]}"#]), &["r"]),
        rows![[null], [1]]
    );
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(1, "let total: i64 = null; for (let x of xs) { total += x; } r = total;"),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"xs":[1,2]}"#]), &["r"]), rows![[null]]);
}

/// A guarded fold visits the rows the loop would. An overflow among a masked row's elements is never computed, so
/// it cannot promote the column, and the masked row keeps its integer seed exact.
#[test]
fn a_guarded_fold_never_computes_a_masked_rows_elements() {
    let plan = ok(vec![
        code(0, &json("flag: bool; n: i64; xs: array<i64>;")),
        code(
            1,
            "let total = n; if (flag) { for (let x of xs) { total += x + x; } } r = total;",
        ),
    ]);
    let docs = [
        r#"{"flag":false,"n":9007199254740993,"xs":[9223372036854775807]}"#,
        r#"{"flag":true,"n":1,"xs":[2]}"#,
    ];
    assert_eq!(cols(&run(&plan, &docs), &["r"]), rows![[9007199254740993_i64], [5]]);
}

/// A fold that assigns a variant to its accumulator keeps the accumulator's type: the variant converts on each
/// row, with `as` or without.
#[test]
fn a_folds_variant_write_converts() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; pairs: array<{key: str, value: str}>;")),
        build(1, "m"),
        code(
            2,
            r#"let total = 0.0; for (let x of xs) { total = m.host as f64; } r = total + 1;"#,
        ),
    ]);
    let doc = pairs_doc(&[("host", json!("1.5"))], json!({"xs": [1]}));
    assert_eq!(cols(&run(&plan, &[&doc]), &["r"]), rows![[2.5]]);
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; host: str;")),
        code(
            1,
            r#"let total = ""; for (let x of xs) { total = host; } r = total + "!";"#,
        ),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"xs":[1],"host":"h"}"#]), &["r"]), rows![["h!"]]);
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; pairs: array<{key: str, value: str}>;")),
        build(1, "m"),
        code(
            2,
            r#"let total = 0.0; for (let x of xs) { total = m.host; } r = total + 1;"#,
        ),
    ]);
    assert_eq!(cols(&run(&plan, &[&doc]), &["r"]), rows![[2.5]]);
}

/// An `i64` fold that overflows is null on that row, marked `Overflow`, and `i64` on the rows beside it, whether
/// the overflow is a trip's or the seed's own. The failed rows are the marked rows and no others.
#[test]
fn a_folds_overflow_is_null_on_its_row_and_i64_beside_it() {
    let plan = ok(vec![
        code(0, &json("n: i64; xs: array<i64>;")),
        code(
            1,
            "let total = n; for (let x of xs) { total += x; } r = total;
             let s = n + n; for (let x of xs) { s += x; } seeded = s;",
        ),
    ]);
    let ty = |name: &str| plan.provenance[plan.tree.leaf(name).unwrap()].ty.clone();
    assert_eq!(ty("r"), DataType::I64);
    assert_eq!(ty("seeded"), DataType::I64);
    let docs = [
        r#"{"n":9223372036854775807,"xs":[1]}"#,
        r#"{"n":2,"xs":[3,4]}"#,
        r#"{"n":4611686018427387904,"xs":[0]}"#,
    ];
    assert_eq!(
        cols(&run(&plan, &docs), &["r", "seeded"]),
        rows![[null, null], [9, 11], [4611686018427387904_i64, null]]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(
        errors
            .entries()
            .iter()
            .all(|a| matches!(a.kind, ExceptionKind::Overflow)),
        "{:?}",
        errors.entries()
    );
    assert_eq!(errors.error_rows(), vec![0, 2], "{:?}", errors.entries());
}

/// What a loop body marks lands on the row of the batch it belongs to, through any depth of loops. Row 0 runs no
/// trips; row 1's divides by zero.
#[test]
fn a_loop_bodys_exceptions_land_on_their_own_rows() {
    let plan = ok(vec![
        code(0, &json("n: array<i64>; d: i64; pairs: array<{key: str, value: str}>;")),
        build(1, "o"),
        code(
            2,
            "a: variant = null; b: i64 = null; c: f64 = null; for (let x of n) { a = o.k; for (let y of n) { a = o.a; b = 1; } c = x > 0 ? 1 / d : 0; }",
        ),
    ]);
    let o = [("a", json!("s")), ("k", json!("1"))];
    let docs = [
        pairs_doc(&o, json!({"n": [], "d": 0})),
        pairs_doc(&o, json!({"n": [1], "d": 0})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let mut pool = BufferPool::new();
    let mut errors = ErrorSink::new();
    let mut batch = raw_batch(&plan, &docs, &mut pool);
    let mut ctx = Ctx::new(&mut pool, &mut errors);
    let rows = run_to_json_marked(&plan, &Default::default(), &mut batch, &mut ctx, false, None);
    batch.reclaim(&mut pool);
    assert!(rows[0].exceptions.is_empty(), "{:?}", rows[0].exceptions);
    assert!(!rows[1].exceptions.is_empty());

    // An element's exception lands on the row whose array holds it, in a loop body or not.
    for body in [
        "r = z.map(v => 1 / v);",
        "r: f64 = null; k: i64 = null; for (let x of n) { r = z.map(v => 1 / v)[0]; k = 1; }",
    ] {
        let plan = ok(vec![code(0, &json("n: array<i64>; z: array<i64>;")), code(1, body)]);
        let docs = [r#"{"n":[],"z":[1]}"#, r#"{"n":[1],"z":[0,0]}"#];
        let mut pool = BufferPool::new();
        let mut errors = ErrorSink::new();
        let mut batch = raw_batch(&plan, &docs, &mut pool);
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        let rows = run_to_json_marked(&plan, &Default::default(), &mut batch, &mut ctx, false, None);
        batch.reclaim(&mut pool);
        assert!(rows[0].exceptions.is_empty(), "{body}: {:?}", rows[0].exceptions);
        assert!(!rows[1].exceptions.is_empty(), "{body}");
    }
}

// -- assignment replaces, spread and Object.assign ------------------------------

/// A row without `_raw`, which every row carries.
fn fields(row: &Value) -> Value {
    let mut row = row.clone();
    row.as_object_mut().unwrap().remove("_raw");
    row
}

/// An assignment writes everything under its target: a field the value lacks is null, a key an open object has no
/// field for joins its unclaimed fields, and the record's keys under the name go.
#[test]
fn an_assignment_replaces_everything_under_its_target() {
    let plan = ok(vec![
        code(0, JSON),
        code(
            1,
            "r: {z: i64, ...} = {z: 5}; r = {k: 2}; o = {a: 1, b: 2}; o = {b: o.a}; rec = 7;",
        ),
    ]);
    let rows = run(&plan, &[r#"{"rec":{"x":1,"y":2}}"#]);
    assert_eq!(fields(&rows[0]), json!({"r": {"k": 2}, "o": {"b": 1}, "rec": 7}));
}

/// A path under a scalar is a compile error: read, the type has no such path; written, nothing can be written under
/// it.
#[test]
fn a_path_under_a_scalar_is_a_compile_error() {
    let e = err(vec![code(0, JSON), code(1, "rec = 7; gone = rec.x;")]);
    assert!(e.contains("`rec` is i64 and has no fields"), "{e}");
    let e = err(vec![code(0, JSON), code(1, "rec = 7; rec.x = 1;")]);
    assert!(e.contains("function 1: `rec` is i64 and has no fields"), "{e}");
}

/// Under a guard, what an assignment replaces is null only on the rows it ran, and the parser's declared paths
/// likewise.
#[test]
fn a_guarded_assignment_replaces_only_on_its_rows() {
    let plan = ok(vec![
        code(0, &json("o: {x: i64, ...}; flag: bool;")),
        code(1, "o.k = 1; if (flag) { o = {n: 2}; }"),
    ]);
    let rows = run(
        &plan,
        &[r#"{"flag":true,"o":{"x":1}}"#, r#"{"flag":false,"o":{"x":1}}"#],
    );
    assert_eq!(fields(&rows[0]), json!({"flag": true, "o": {"n": 2}}));
    assert_eq!(fields(&rows[1]), json!({"flag": false, "o": {"k": 1, "x": 1}}));
}

/// A loop body's assignment replaces on the rows it ran for, and keeps the old value where the loop ran no trips.
#[test]
fn a_loop_bodys_assignment_replaces_what_it_writes_over() {
    let plan = ok(vec![
        nums(),
        code(1, "o = {a: 1}; for (let n of nums) { o = {a: n + 1}; }"),
    ]);
    let rows = run(&plan, &[r#"{"nums":[1,2]}"#, r#"{"nums":[]}"#]);
    assert_eq!(rows[0]["o"], json!({"a": 3}));
    assert_eq!(rows[1]["o"], json!({"a": 1}));
}

/// A rename of an open declared object moves the record's keys the declaration does not name with it, over whatever
/// the record held at the new name, and keeps them whether the new name sits under the old one or above it.
#[test]
fn a_rename_moves_the_records_unnamed_keys() {
    let plan = ok(vec![code(0, &json("a: {x: i64, ...};")), code(1, "move(a, b);")]);
    let rows = run(&plan, &[r#"{"a":{"x":1,"y":{"z":2}},"b":{"w":3}}"#]);
    assert_eq!(fields(&rows[0]), json!({"b": {"x": 1, "y": {"z": 2}}}));
}

#[test]
fn a_rename_into_or_out_of_its_own_path_keeps_the_records_keys() {
    // An open object type that names no key: every key under it is the record's.
    let down = ok(vec![code(0, &json("a: {...};")), code(1, "move(a, a.b);")]);
    let rows = run(&down, &[r#"{"a":{"b":{"x":1},"y":2}}"#]);
    assert_eq!(fields(&rows[0]), json!({"a": {"b": {"b": {"x": 1}, "y": 2}}}));
    let up = ok(vec![code(0, &json("a: {b: {...}, ...};")), code(1, "move(a.b, a);")]);
    let rows = run(&up, &[r#"{"a":{"b":{"x":1},"y":2}}"#]);
    assert_eq!(fields(&rows[0]), json!({"a": {"x": 1}}));
    // A leaf moves under its own name too: the leaf leaves the name, so nothing stands above the path.
    let leaf = ok(vec![code(0, &json("host: str;")), code(1, "move(host, host.ip);")]);
    let rows = run(&leaf, &[r#"{"host":"1.2.3.4","z":1}"#]);
    assert_eq!(fields(&rows[0]), json!({"host": {"ip": "1.2.3.4"}, "z": 1}));
}

/// A copy of an open declared object carries the record's keys the declaration does not name, and keeps them where
/// they were.
#[test]
fn a_copy_carries_the_records_unnamed_keys() {
    let plan = ok(vec![
        code(0, &json("flag: bool; o: {x: i64, ...};")),
        code(1, "q = o; g: {x: i64, ...} = null; if (flag) { g = o; }"),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"flag":true,"o":{"x":1,"y":5}}"#,
            r#"{"flag":false,"o":{"x":2,"y":6}}"#,
        ],
    );
    assert_eq!(
        fields(&rows[0]),
        json!({"flag": true, "o": {"x": 1, "y": 5}, "q": {"x": 1, "y": 5}, "g": {"x": 1, "y": 5}})
    );
    assert_eq!(
        fields(&rows[1]),
        json!({"flag": false, "o": {"x": 2, "y": 6}, "q": {"x": 2, "y": 6}})
    );
}

/// `{...p, k: v}`: `p`'s keys, then `k` over them. A spread takes an object: a spread of a scalar is a compile error.
#[test]
fn a_spread_lays_down_its_sources_keys_and_a_later_key_replaces_one() {
    let plan = ok(vec![code(
        0,
        "p = {a: 1, k: {x: 1, y: 2}}; t = {...p, k: 3}; u = {...p, ...{b: 4}};",
    )]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(rows[0]["t"], json!({"a": 1, "k": 3}));
    assert_eq!(rows[0]["u"], json!({"a": 1, "k": {"x": 1, "y": 2}, "b": 4}));
    let e = err(vec![code(0, "s = 5; v = {...s, c: 6};")]);
    assert!(e.contains("a spread takes an object, not i64"), "{e}");
}

/// A spread lays an object over an object leaf by leaf, each only on the rows its source has it, and the source's
/// unclaimed fields a key at a time.
#[test]
fn a_spread_lays_an_object_leaf_by_leaf_where_its_source_has_it() {
    let plan = ok(vec![
        code(0, &json("p: {k: {y: i64, ...}, m: i64};")),
        code(1, "d = {k: {x: 1}, m: 2}; t = {...d, ...p};"),
        code(2, "tky = t.k.y;"),
    ]);
    let rows = run(
        &plan,
        &[r#"{"p":{"k":{"y":5}}}"#, r#"{"p":{"m":9}}"#, r#"{"p":{"k":{"z":7}}}"#],
    );
    assert_eq!(rows[0]["t"], json!({"k": {"x": 1, "y": 5}, "m": 2}));
    assert_eq!(rows[1]["t"], json!({"k": {"x": 1}, "m": 9}));
    // `p.k.z` is a key the declaration does not name: it joins `k`'s keys on its row.
    assert_eq!(rows[2]["t"], json!({"k": {"x": 1, "z": 7}, "m": 2}));
}

/// A spread of a declared struct value lays down its fields, and of an open one the record's keys the declaration does
/// not name too.
#[test]
fn a_spread_of_a_struct_value_lays_down_its_fields() {
    let plan = ok(vec![
        code(0, &json("v: {a: i64, b: i64}; rec: {a: i64, ...};")),
        code(1, "t = {...v}; u = {b: 0, ...v, c: 3}; w = {...rec, a: 9};"),
    ]);
    let rows = run(&plan, &[r#"{"v":{"a":1,"b":2},"rec":{"a":1,"z":{"q":true}}}"#]);
    assert_eq!(rows[0]["t"], json!({"a": 1, "b": 2}));
    assert_eq!(rows[0]["u"], json!({"a": 1, "b": 2, "c": 3}));
    assert_eq!(rows[0]["w"], json!({"a": 9, "z": {"q": true}}));
}

/// A copy of an open declared object is the record's whole value under it, every key it does not name included, and a
/// key it names is read from the value.
#[test]
fn a_whole_read_takes_every_key_the_record_holds() {
    let plan = ok(vec![
        code(0, &json("o: {k299: i64, ...};")),
        code(1, "q = o; last = o.k299;"),
    ]);
    let keys: Vec<String> = (0..300).map(|i| format!(r#""k{i}":{i}"#)).collect();
    let doc = format!(r#"{{"o":{{{}}}}}"#, keys.join(","));
    let rows = run(&plan, &[&doc]);
    assert_eq!(rows[0]["last"], 299);
    assert_eq!(rows[0]["q"]["k0"], 0);
    assert_eq!(rows[0]["q"]["k299"], 299);
    assert_eq!(rows[0]["o"], rows[0]["q"]);
}

/// A name a step replaces on every row is discarded by every parser before the step.
#[test]
fn a_replacement_reaches_every_parser_before_it() {
    let doc = r#"{"o":{"x":1},"inner":"{\"o\":{\"y\":2}}"}"#;
    let plan = ok(vec![
        code(0, &json("inner: str;")),
        code(1, "Object.assign($, json(inner));"),
        code(2, "o = 5;"),
    ]);
    let rows = run(&plan, &[doc]);
    assert_eq!(rows[0]["o"], 5);
}

/// A declared path keeps the last of its duplicate keys, as any field does, and the record's other keys under its head
/// stay in the output.
#[test]
fn a_declared_path_keeps_the_last_duplicate() {
    let plan = ok(vec![code(0, &json("o: {a: i64, ...};"))]);
    let rows = run(&plan, &[r#"{"o":{"a":1,"a":2,"z":3}}"#]);
    assert_eq!(rows[0]["o"], json!({"a": 2, "z": 3}));
}

/// A path written under a record key makes the name an object: where the record's value there is not one, the path
/// replaces it, and where it is one, its other keys stay. A whole read of the name is its leaves and those keys. A
/// path written under a step's scalar is a compile error.
#[test]
fn a_path_written_under_a_records_scalar_raises_and_makes_an_object() {
    let e = err(vec![code(0, &json("flag: bool;")), code(1, "s = 5; s.b = 1;")]);
    assert!(e.contains("function 1: `s` is i64 and has no fields"), "{e}");

    let plan = ok(vec![code(0, &json("flag: bool;")), code(1, "o.a = 9; whole = o;")]);
    // One record per batch: a scalar and an object under one name across rows would render as text.
    let mut rows = run(&plan, &[r#"{"flag":true,"o":5}"#]);
    let refused = rows[0].as_object_mut().unwrap().remove("smeltr").unwrap();
    assert_eq!(
        refused["exception"]["exceptions"][0]["message"],
        "o is 5, which could not convert to {...} in o"
    );
    assert_eq!(
        fields(&rows[0]),
        json!({"flag": true, "o": {"a": 9}, "whole": {"a": 9}})
    );
    let rows = run(&plan, &[r#"{"flag":false,"o":{"z":1}}"#]);
    assert_eq!(
        fields(&rows[0]),
        json!({"flag": false, "o": {"a": 9, "z": 1}, "whole": {"a": 9, "z": 1}})
    );
}

/// Under `splitDots`, a flat key written after an object with a duplicate key replaces the last duplicate, so the
/// flat key wins.
#[test]
fn a_flat_key_wins_over_the_duplicates_before_it() {
    let plan = ok(vec![code(0, &json_split("o: {a: i64, ...};")), code(1, "q = o;")]);
    let rows = run(&plan, &[r#"{"o":{"a":1,"a":2},"o.a":3}"#]);
    assert_eq!(rows[0]["q"], json!({"a": 3}));
}

/// A spread of a declared struct lays down a field whose name holds a dot as one key, and the output writes it as it
/// is named.
#[test]
fn a_spread_of_a_struct_with_a_dotted_field_name_lays_it_down_as_one_key() {
    let plan = ok(vec![
        code(0, &json(r#"v: {"a.b": i64, c: i64};"#)),
        code(1, "t = {...v, d: 4};"),
    ]);
    let rows = run(&plan, &[r#"{"v":{"a.b":1,"c":2}}"#]);
    assert_eq!(rows[0]["t"], json!({"a.b": 1, "c": 2, "d": 4}));
}

/// A dotted field in an object type names a path: `{a.b: i64}` is `{a: {b: i64}}`, and the object at `a` keeps its
/// other keys.
#[test]
fn a_dotted_field_in_an_object_type_is_a_path() {
    let row = r#"{"records":[{"name":"get","extra":{"out":5,"in":2},"x":1}]}"#;
    let plan = ok(vec![
        code(0, &json("records: array<{name: str, extra.out: i64}>;")),
        code(1, "n = records[0].extra.out + 1;"),
    ]);
    let rows = run(&plan, &[row]);
    assert_eq!(rows[0]["n"], json!(6));
    assert_eq!(
        rows[0]["records"],
        json!([{"name": "get", "extra": {"out": 5, "in": 2}, "x": 1}])
    );
}

/// `!` is Bool: written over the declared object `q`, guarded or not, it is a compile error that names the typed
/// assignment, since an object keeps its type.
#[test]
fn a_negation_is_bool_and_does_not_replace_an_object() {
    let declared = || code(0, &json("q: {a: i64, ...}; flag: bool; p: bool;"));
    for body in ["q = !p;", "if (flag) { q = !p; }"] {
        let e = err(vec![declared(), code(1, body)]);
        assert!(
            e.contains("`q` is {a: i64, ...}, and `the value` is bool; to change the type of `q`, write `q := "),
            "{body}: {e}"
        );
    }
}

/// A path bound before a parser and the record's object at the name come out as one object: the parse is the last
/// write, so the record's key wins where it has one, a path the record lacks keeps its value, and the rest of the
/// record's keys under the name come through in the output.
#[test]
fn a_path_bound_before_a_parser_lies_over_the_records_object() {
    let plan = ok(vec![code(0, "o.a = 1;"), code(1, JSON)]);
    let rows = run(&plan, &[r#"{"o":{"a":2,"b":3}}"#, r#"{"o":{"b":3}}"#]);
    assert_eq!(rows[0]["o"], json!({"a": 2, "b": 3}));
    assert_eq!(rows[1]["o"], json!({"a": 1, "b": 3}));
}

/// A key after a spread replaces the struct's field of its own name whole, in a value as in the output. A field whose
/// name holds a dot is another key, and stays.
#[test]
fn a_key_after_a_spread_replaces_only_the_field_of_its_name() {
    let plan = ok(vec![
        code(0, &json(r#"v: {a: {b: i64}, "a.b": i64, c: i64};"#)),
        code(1, "t = {...v, a: 4}; u = {k: {...v, a: 4}};"),
    ]);
    let rows = run(&plan, &[r#"{"v":{"a":{"b":3},"a.b":1,"c":2}}"#]);
    assert_eq!(rows[0]["t"], json!({"a": 4, "a.b": 1, "c": 2}));
    assert_eq!(rows[0]["u"], json!({"k": {"a": 4, "a.b": 1, "c": 2}}));
}

/// A field a declared name took out of an object is out of the object: with the name nulled, the object beneath it
/// shows, without the field. Each row's value is its own: where the record's value under the declared object is no
/// object, the object is null on that row.
#[test]
fn a_field_taken_out_of_an_object_is_out_of_it() {
    let plan = ok(vec![code(0, &json("o: {a: i64, ...};")), code(1, "q = o; o.a = null;")]);
    let rows = run(&plan, &[r#"{"o":{"a":1,"b":2}}"#, r#"{"o":5}"#]);
    assert_eq!(rows[0]["o"], json!({"b": 2}));
    assert_eq!(rows[1]["o"], Value::Null);
}

/// A key holding a dot, in brackets on a dynamic value, is one key, as it is on an object.
#[test]
fn a_dotted_key_in_brackets_on_a_dynamic_value_is_one_key() {
    let plan = ok(vec![
        pairs(),
        build(1, "p"),
        code(2, "q = p; out = q[\"a.b\"]; a = q[\"a\"]; one = q[\"c\"];"),
    ]);
    let doc = pairs_doc(&[("a", json!("x")), ("a.b", json!("7")), ("c", json!("1"))], json!({}));
    let rows = run(&plan, &[&doc]);
    assert_eq!(cols(&rows, &["out", "a", "one"]), rows![["7", "x", "1"]]);
}

/// A key read from unclaimed fields that a step took other keys out of is unchanged, and a key a step took out reads as
/// null.
#[test]
fn a_key_read_after_others_are_taken_out_reads_what_is_left() {
    let doc = r#"{"a": 1, "b": {"c": [2, 3]}, "d": "x"}"#;
    let plan = ok(vec![
        code(0, JSON),
        code(1, "move(a, eve.a); move(b, eve.b); delete(d); out = b; gone = d;"),
    ]);
    let row = &run(&plan, &[doc])[0];
    assert_eq!(row, &json!({"_raw": doc, "eve": {"a": 1, "b": {"c": [2, 3]}}}));
}

/// A string key in brackets on a name is that name's key, as `$["k"]` is: it is declared, written, read, deleted and
/// moved as the one name.
#[test]
fn a_string_key_on_a_name_is_one_name_everywhere() {
    let doc = r#"{"labels": {"app.kubernetes.io/name": "web", "t": "x"}}"#;
    let declared = json(r#"labels["app.kubernetes.io/name"]: str;"#);
    let plan = ok(vec![
        code(0, &declared),
        code(1, r#"out = labels["app.kubernetes.io/name"];"#),
    ]);
    assert_eq!(run(&plan, &[doc])[0]["out"], json!("web"));

    let plan = ok(vec![code(0, r#"o["a"]["b.c"]: i64 = 5;"#)]);
    assert_eq!(run(&plan, &["{}"])[0]["o"], json!({"a": {"b.c": 5}}));
    let plan = ok(vec![code(0, &json(r#"n["x.y"]: i64;"#))]);
    assert_eq!(run(&plan, &[r#"{"n": {"x.y": "7"}}"#])[0]["n"], json!({"x.y": 7}));

    let nested = r#"{"o": {"a": {"c": 2}, "a.b": 1}}"#;
    let plan = ok(vec![code(0, JSON), code(1, r#"o["a"]["b"] = 1;"#)]);
    assert_eq!(run(&plan, &[nested])[0]["o"]["a"], json!({"b": 1, "c": 2}));
    let plan = ok(vec![code(0, JSON), code(1, r#"delete(o["a.b"]);"#)]);
    assert_eq!(run(&plan, &[nested])[0]["o"], json!({"a": {"c": 2}}));
    let plan = ok(vec![code(0, JSON), code(1, r#"move(o["a.b"], z);"#)]);
    let row = &run(&plan, &[nested])[0];
    assert_eq!((&row["o"], &row["z"]), (&json!({"a": {"c": 2}}), &json!(1)));

    let plan = ok(vec![code(0, r#"($)["a"] = 1; b = at($, "a"); c = ($)["a"];"#)]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["a", "b", "c"]), rows![[1, 1, 1]]);

    assert!(
        err(vec![code(0, r#"labels["k"]: str; labels["k"]: i64;"#)])
            .contains("`labels.k` is i64, and `labels.k` is str")
    );
    assert!(err(vec![code(0, "tags[0]: i64;")]).contains("parse error"));
}

/// A key holding a dot, in brackets on an object value, is one key, as it is on a named object; member access is
/// the path.
#[test]
fn a_dotted_key_in_brackets_on_an_object_value_is_one_key() {
    let plan = ok(vec![
        code(0, &json(r#"a: array<{x: {y: i64}, "x.y": i64}>;"#)),
        code(1, "out = a[0][\"x.y\"]; path = a[0].x.y;"),
    ]);
    let rows = run(&plan, &[r#"{"a": [{"x": {"y": 7}, "x.y": 8}]}"#]);
    assert_eq!(cols(&rows, &["out", "path"]), rows![[8, 7]]);
}

/// A spread lays each of its fields over the target's field of that name. A scalar field laid over an object field
/// does not meet it, so it is a compile error. A field whose name holds a dot is another key, and the spread lays its
/// field beside it.
#[test]
fn a_spread_field_over_an_object_field_is_a_compile_error() {
    let v = || code(0, &json("v: {a: i64};"));
    let e = err(vec![v(), code(1, "u = {k: {a: {b: 1}, ...v}};")]);
    assert!(
        e.contains(
            "function 1: `a` is an object, and this merges i64 into it; to change its type, write `name: type = …` with its whole name"
        ),
        "{e}"
    );
    let plan = ok(vec![v(), code(1, "u = {k: {\"a.b\": 1, ...v}};")]);
    assert_eq!(
        run(&plan, &[r#"{"v":{"a":5}}"#])[0]["u"],
        json!({"k": {"a": 5, "a.b": 1}})
    );
}

/// A literal's quoted key holding a dot is one key: beside a key a spread laid as a value it is another key, and a
/// `null` under the head's name writes nothing beside it.
#[test]
fn a_dotted_key_beside_a_spreads_value_in_a_literal_is_one_key() {
    let v = || code(0, &json("v: {k: i64};"));
    let plan = ok(vec![v(), code(1, "u = {...v, \"k.c\": 2};")]);
    assert_eq!(run(&plan, &[r#"{"v":{"k":1}}"#])[0]["u"], json!({"k": 1, "k.c": 2}));
    let plan = ok(vec![v(), code(1, "u = {k: null, \"k.c\": 2};")]);
    assert_eq!(run(&plan, &["{}"])[0]["u"], json!({"k.c": 2}));
}

/// A flat key with any number of dots, under the head of a declared path, nests only to the serializer's bound.
#[test]
fn a_deep_dotted_key_under_a_declared_head_nests_to_the_bound() {
    let plan = ok(vec![code(0, &json("o: {x: i64, ...};"))]);
    let key = "a.".repeat(20000) + "a";
    let doc = format!(r#"{{"o":{{"x":1}},"o.{key}":2}}"#);
    let rows = run(&plan, &[&doc]);
    assert_eq!(rows[0]["o"]["x"], 1);
    let depth = rows[0]["o"].to_string().matches('{').count();
    assert!(depth <= 64, "{depth}");
}

/// A spread's object is an element like any object. A spread of a variant is an object too, whose unclaimed fields
/// are the variant's keys.
#[test]
fn an_array_element_that_is_a_merge_has_the_merges_shape() {
    let plan = ok(vec![
        code(0, &json("v: {a: i64}; flag: bool;")),
        code(1, "out = at([{...v}], 0); maybe = at([flag ? {...v} : null], 0);"),
    ]);
    let rows = run(
        &plan,
        &[r#"{"v":{"a":1},"flag":true}"#, r#"{"v":{"a":2},"flag":false}"#],
    );
    assert_eq!(rows[0]["out"], json!({"a": 1}));
    assert_eq!(rows[0]["maybe"], json!({"a": 1}));
    assert!(rows[1].get("maybe").is_none(), "{}", rows[1]);
    let plan = ok(vec![pairs(), build(1, "w"), code(2, "out = at([{...w, n: 1}], 0);")]);
    let rows = run(&plan, &[&pairs_doc(&[("a", json!("x"))], json!({}))]);
    assert_eq!(rows[0]["out"], json!({"a": "x", "n": 1}));
}

/// A record's object of many keys, with a path a step writes under it, writes every key.
#[test]
fn a_whole_object_of_many_keys_beside_a_bound_path_writes_every_key() {
    let plan = ok(vec![code(0, JSON), code(1, "o.x = 1;")]);
    let body: Vec<String> = (0..5000).map(|i| format!(r#""k{i}":{i}"#)).collect();
    let doc = format!(r#"{{"o":{{{}}}}}"#, body.join(","));
    let rows = run(&plan, &[&doc]);
    assert_eq!(rows[0]["o"]["x"], 1);
    assert_eq!(rows[0]["o"]["k0"], 0);
    assert_eq!(rows[0]["o"]["k4999"], 4999);
    assert_eq!(rows[0]["o"].as_object().unwrap().len(), 5001);
}

/// A path declared under a key lies over that key's own object: the record's other fields under the key survive in the
/// output.
#[test]
fn a_declared_path_lies_over_its_keys_own_object() {
    let plan = ok(vec![code(0, &json("o: {a: {b: i64, ...}, ...};"))]);
    let rows = run(&plan, &[r#"{"o":{"a":{"b":1,"c":3},"d":4}}"#]);
    assert_eq!(rows[0]["o"], json!({"a": {"b": 1, "c": 3}, "d": 4}));
    // Two keys that contradict after flattening: one survives.
    let rows = run(&plan, &[r#"{"o":{"a":{"b":1}},"o.a":5}"#]);
    assert_eq!(rows[0]["o"]["a"]["b"], 1, "{}", rows[0]);
}

/// Two or more keys of one record that contradict after flattening keep one and carry an error exception. A key
/// contradicts by repeating, or under `splitDots` by splitting into a path through another key's value; a key that
/// is not split is one key and contradicts no other.
#[test]
fn contradicting_keys_keep_one_and_carry_an_error() {
    let count = |plan: &Plan, doc: &str| {
        run_scoped_on(plan, &[doc], None)
            .entries()
            .iter()
            .filter(|a| matches!(a.kind, ExceptionKind::KeyContradiction { .. }))
            .count()
    };
    let whole = ok(vec![code(0, JSON)]);
    assert_eq!(count(&whole, r#"{"a":1,"a":2}"#), 1);
    assert_eq!(count(&whole, r#"{"o":{"a":1,"a":2}}"#), 1);
    assert_eq!(count(&whole, r#"{"a":1,"a.b":2}"#), 0);
    assert_eq!(count(&whole, r#"{"o":{"a":{"c":1}},"o.a":5}"#), 0);
    // Inside an array element, and inside a value a declared name takes whole, in a key its type names or another.
    assert_eq!(count(&whole, r#"{"a":[{"k":1,"k":2}]}"#), 1);
    let leaf = ok(vec![code(0, "Object.assign($, json(_raw) as {o: {x: i64}, ...});")]);
    assert_eq!(count(&leaf, r#"{"o":{"x":1,"x":2}}"#), 1);
    assert_eq!(count(&leaf, r#"{"o":{"x":1,"y":1,"y":2}}"#), 1);
    let plan = ok(vec![code(0, JSON_SPLIT)]);
    assert_eq!(count(&plan, r#"{"a":1,"a":2}"#), 1);
    assert_eq!(count(&plan, r#"{"a":1,"a.b":2}"#), 1);
    assert_eq!(count(&plan, r#"{"a.b":2,"a":1}"#), 1);
    assert_eq!(count(&plan, r#"{"a":[1],"a.b":2}"#), 1);
    // Inside an object: a key that repeats, a key beside a path under it, and a flat key over a nested object.
    assert_eq!(count(&plan, r#"{"o":{"a":1,"a":2}}"#), 1);
    assert_eq!(count(&plan, r#"{"o":{"a":1,"a.b":2}}"#), 1);
    assert_eq!(count(&plan, r#"{"o":{"a":{"x":1},"a.b":2}}"#), 0);
    assert_eq!(count(&plan, r#"{"o":{"a":{"c":1}},"o.a":5}"#), 1);
    // A value at a declared object's name, after a path under it.
    let declared = ok(vec![code(0, &json_split("o: {x: i64, ...};"))]);
    assert_eq!(count(&declared, r#"{"o.y":2,"o":5}"#), 1);
    assert_eq!(count(&declared, r#"{"o":5,"o.y":2}"#), 1);
    // A record that only nests carries none, and a key past the depth bound is one key, as it is written.
    assert_eq!(count(&plan, r#"{"o":{"a":{"c":1}},"o.a.d":2,"x":{"y":1},"x.z":3}"#), 0);
    let deep = vec!["s"; 64].join(".");
    assert_eq!(count(&plan, &format!(r#"{{"{deep}":1,"{deep}.x":2}}"#)), 0);
    let rows = run(&plan, &[r#"{"a":1,"a":2}"#]);
    assert_eq!(rows[0]["a"], 2);
}

/// A declared object or array written in pieces keeps its unclaimed fields and its later value whatever the earlier
/// pieces held: a repeated key a closed object drops, an unclaimed key that is null, and an array written twice.
#[test]
fn declared_containers_written_in_pieces_keep_the_later_value() {
    let elements = |ty: &str| ok(vec![code(0, &json(&format!("xs: array<{ty}>;")))]);
    let rows = run(&elements("{a: i64}"), &[r#"{"xs":[{"z":1,"z":2,"a":3}]}"#]);
    assert_eq!(rows[0]["xs"][0]["a"], 3, "{}", rows[0]);
    let rows = run(&elements("{a: i64, ...}"), &[r#"{"xs":[{"z":null,"y":1}]}"#]);
    assert_eq!(rows[0]["xs"][0]["y"], 1, "{}", rows[0]);
    let rows = run(&elements("{ys: array<i64>}"), &[r#"{"xs":[{"ys":["a"],"ys":[1]}]}"#]);
    assert_eq!(rows[0]["xs"][0]["ys"][0], 1, "{}", rows[0]);
}

/// A declared `datetime` or `duration` reads as an `i64` does, wherever it sits: at the top, in an array, in an
/// array element's object, from a parse or from a value assigned to a declared name.
#[test]
fn a_time_reads_at_any_depth() {
    let plan = ok(vec![code(
        0,
        &json("t: datetime; ts: array<datetime>; xs: array<{t: datetime, d: duration, ...}>;"),
    )]);
    let t = "2024-01-01T00:00:00Z";
    let doc = format!(r#"{{"t":"{t}","ts":["{t}"],"xs":[{{"t":"{t}","d":"1000000"}}]}}"#);
    let rows = run(&plan, &[&doc]);
    let want = "2024-01-01T00:00:00.000000Z";
    assert_eq!(rows[0]["t"], want, "{}", rows[0]);
    assert_eq!(rows[0]["ts"][0], want, "{}", rows[0]);
    assert_eq!(rows[0]["xs"][0]["t"], want, "{}", rows[0]);
    assert!(!rows[0]["xs"][0]["d"].is_null(), "{}", rows[0]);
    assert!(rows[0].get("error").is_none(), "{}", rows[0]);
    let assigned = ok(vec![code(
        0,
        &format!("{JSON} r: array<{{t: datetime, ...}}> = xs as array<{{t: datetime, ...}}>;"),
    )]);
    let rows = run(&assigned, &[&doc]);
    assert_eq!(rows[0]["r"][0]["t"], want, "{}", rows[0]);
}

/// Under `splitDots`, a Kubernetes pod's labels, `app` beside `app.kubernetes.io/name`, contradict; read whole, they
/// are two keys and contradict nothing.
#[test]
fn keys_contradict_only_where_their_dots_are_split() {
    let count = |plan: &Plan, doc: &str| {
        run_scoped_on(plan, &[doc], None)
            .entries()
            .iter()
            .filter(|a| matches!(a.kind, ExceptionKind::KeyContradiction { .. }))
            .count()
    };
    let doc = r#"{"k":{"ns":"shop","labels":{"app":"cart","app.kubernetes.io/name":"cart"}}}"#;
    let kept_fields = "k: {ns: str, labels: {...}};";
    let kept = ok(vec![code(0, &json_split(kept_fields))]);
    assert_eq!(count(&kept, doc), 1);
    assert_eq!(count(&ok(vec![code(0, &json(kept_fields))]), doc), 0);
    // The same keys flattened into the record's own names.
    let flat = r#"{"k.ns":"shop","k.labels.app":"cart","k.labels.app.kubernetes.io/name":"cart"}"#;
    assert_eq!(count(&ok(vec![code(0, JSON_SPLIT)]), flat), 1);
}

/// A text parser's later occurrence of a key replaces the earlier, and its keys that contradict carry the error as a
/// JSON record's do.
#[test]
fn a_text_parsers_keys_replace_and_contradict_as_jsons_do() {
    let plan = ok(vec![code(
        0,
        r#"Object.assign($, kv(_raw, {pairSep: " ", kvSep: "=", quote: "\""}));"#,
    )]);
    let docs = ["o.a=1 o=5", "a=1 a=2", "x=1 y=2"];
    let rows = run(&plan, &docs);
    assert_eq!(rows[0]["o"], "5");
    assert_eq!(rows[1]["a"], "2");
    let contradicted: Vec<u32> = run_scoped_on(&plan, &docs, None)
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::KeyContradiction { .. }))
        .map(|a| a.row)
        .collect();
    assert_eq!(contradicted, vec![0, 1]);
}

/// A path under a variant reads the row's member there.
#[test]
fn a_variant_reads_as_the_object_it_holds() {
    let plan = ok(vec![pairs(), build(1, "o"), code(2, "q = o; out = q.a; whole = q;")]);
    let doc = pairs_doc(&[("a", json!("c"))], json!({}));
    let rows = run(&plan, &[&doc]);
    assert_eq!(rows[0]["out"], "c");
    assert_eq!(rows[0]["whole"], json!({"a": "c"}));
}

/// A declared struct's dotted field is one key, and a path bound under its head is another beside it.
#[test]
fn a_dotted_struct_field_is_one_key_beside_a_path_bound_under_its_head() {
    let plan = ok(vec![code(0, &json(r#"o: {"a.b": i64};"#)), code(1, "o.a.c = 2;")]);
    let rows = run(&plan, &[r#"{"o":{"a.b":1}}"#]);
    assert_eq!(rows[0]["o"], json!({"a.b": 1, "a": {"c": 2}}));
}

/// A struct against a value whose shape is the batch's blends per field, in a ternary and under a guard; the
/// result's shape is the batch's. A struct against a plain null still does not.
#[test]
fn a_struct_blends_against_a_merge() {
    let plan = ok(vec![
        code(
            0,
            &json("v: {a: i64, ...}; flag: bool; pairs: array<{key: str, value: str}>;"),
        ),
        build(1, "p"),
        code(2, "out = flag ? {...p} : {a: 1}; if (flag) { v := {...p}; }"),
    ]);
    let docs = [
        pairs_doc(&[("b", json!("2"))], json!({"flag": true, "v": {"a": 7}})),
        pairs_doc(&[("b", json!("2"))], json!({"flag": false, "v": {"a": 7}})),
    ];
    let rows = run(&plan, &[&docs[0], &docs[1]]);
    assert_eq!(rows[0]["out"], json!({"b": "2"}));
    assert_eq!(rows[1]["out"], json!({"a": 1}));
    assert_eq!(rows[0]["v"], json!({"b": "2"}));
    assert_eq!(rows[1]["v"], json!({"a": 7}));
    // `null` belongs to every type, a struct included: the struct where the branch is taken, null elsewhere.
    let plan = ok(vec![
        code(0, &json("flag: bool;")),
        code(1, "alt = flag ? {a: 1} : null;"),
    ]);
    let rows = run(&plan, &[r#"{"flag":true}"#, r#"{"flag":false}"#]);
    assert_eq!(rows[0]["alt"], json!({"a": 1}));
    assert_eq!(rows[1].get("alt"), None);
}

/// A map whose arrow returns a spread's object is an array of those objects, a spread of a variant included.
#[test]
fn a_map_returning_a_merge_has_the_merges_shape() {
    let plan = ok(vec![
        code(0, &json("v: {a: i64}; xs: array<i64>;")),
        code(1, "out = xs.map(x => ({...v, x: x}));"),
    ]);
    let rows = run(&plan, &[r#"{"v":{"a":1},"xs":[5,6]}"#]);
    assert_eq!(rows[0]["out"], json!([{"a": 1, "x": 5}, {"a": 1, "x": 6}]));
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; pairs: array<{key: str, value: str}>;")),
        build(1, "w"),
        code(2, "out = xs.map(x => ({...w, x: x}));"),
    ]);
    let rows = run(&plan, &[&pairs_doc(&[("a", json!("y"))], json!({"xs": [5, 6]}))]);
    assert_eq!(rows[0]["out"], json!([{"a": "y", "x": 5}, {"a": "y", "x": 6}]));
}

/// A later parser assigns what it declares by presence: where its input lacks a key, the name keeps what it held, a
/// value an earlier step bound or the record's key coerced to the declared type. A declared object the record already
/// holds takes the parse's keys over its own. A name an earlier step bound at another type is a compile error.
#[test]
fn a_later_parser_keeps_what_its_input_lacks() {
    let inner = |declared: &[(&str, DataType)]| {
        func(
            1,
            FunctionKind::Parser {
                input: "inner".to_string(),
                into: "$".into(),
                kind: ParserKind::Json { split_dots: false },
                declared: declared
                    .iter()
                    .map(|(n, t)| DeclaredField {
                        name: n.to_string(),
                        ty: t.clone(),
                        time_source: None,
                    })
                    .collect(),
            },
        )
    };
    let earlier = || code(0, &json("o: {a: i64, ...}; inner: str;"));
    let wrong = DataType::Struct([("a".to_string(), DataType::Str)].into(), false);
    let e = err(vec![earlier(), inner(&[("o", wrong)])]);
    assert!(e.contains("function 1: `o.a` is str"), "{e}");
    let met = DataType::Struct([("a".to_string(), DataType::I64)].into(), false);
    let plan = ok(vec![earlier(), inner(&[("o", met)])]);
    let rows = run(
        &plan,
        &[
            r#"{"o":{"a":1,"z":2},"inner":"{}"}"#,
            r#"{"o":{"a":1,"z":2},"inner":"{\"o\":{\"a\":3,\"y\":4}}"}"#,
        ],
    );
    assert_eq!(rows[0]["o"], json!({"a": 1, "z": 2}));
    assert_eq!(rows[1]["o"], json!({"a": 3, "y": 4, "z": 2}));

    let plan = ok(vec![code(0, &json("inner: str;")), inner(&[("x", DataType::I64)])]);
    let docs = [r#"{"x":1,"inner":"{}"}"#, r#"{"x":1,"inner":"{\"x\":2}"}"#];
    let x: Vec<_> = run(&plan, &docs).iter().map(|r| r["x"].clone()).collect();
    assert_eq!(x, [json!(1), json!(2)]);
    // A key the input has wins without coercing the record's.
    assert!(
        run_scoped_on(&plan, &[r#"{"x":{"k":1},"inner":"{\"x\":2}"}"#], None)
            .entries()
            .is_empty()
    );
}

/// A parser with an `into` writes under that object what it would write into the record: its declared fields and
/// every key it finds. `$` names the record. An object the name already holds takes the parse's keys over its own; a
/// name an earlier step bound to anything else is a compile error, and a record key that is no object is replaced.
#[test]
fn a_parser_writes_into_the_object_it_names() {
    let into = |id, input: &str, into: &str, declared: Vec<DeclaredField>| {
        func(
            id,
            FunctionKind::Parser {
                input: input.to_string(),
                into: into.to_string(),
                kind: ParserKind::Json { split_dots: false },
                declared,
            },
        )
    };
    let field = |name: &str, ty: DataType| DeclaredField {
        name: name.to_string(),
        ty,
        time_source: None,
    };
    let doc = r#"{"user":"ana","ms":12}"#;

    let plan = ok(vec![into(0, "_raw", "app", vec![field("ms", DataType::I64)])]);
    let row = run(&plan, &[doc]).remove(0);
    assert_eq!(row["app"], json!({"user": "ana", "ms": 12}));
    assert_eq!((row.get("user"), row.get("ms")), (None, None), "{row}");

    let plan = ok(vec![into(0, "_raw", "app", vec![])]);
    assert_eq!(run(&plan, &[doc])[0]["app"], json!({"user": "ana", "ms": 12}));

    let plan = ok(vec![into(0, "_raw", "a.b", vec![field("ms", DataType::I64)])]);
    assert_eq!(run(&plan, &[doc])[0]["a"], json!({"b": {"user": "ana", "ms": 12}}));

    let plan = ok(vec![into(0, "_raw", "$", vec![field("ms", DataType::I64)])]);
    let row = run(&plan, &[doc]).remove(0);
    assert_eq!((&row["user"], &row["ms"]), (&json!("ana"), &json!(12)));

    // `app` is a key the record holds, then a field an earlier step declared: the parse merges into it either way.
    let doc = r#"{"app":{"user":"bo","z":1},"inner":"{\"user\":\"ana\",\"ms\":12}"}"#;
    let want = json!({"user": "ana", "ms": 12, "z": 1});
    let plan = ok(vec![
        code(0, &json("inner: str;")),
        into(1, "inner", "app", vec![field("ms", DataType::I64)]),
    ]);
    assert_eq!(run(&plan, &[doc])[0]["app"], want);
    let plan = ok(vec![
        code(0, &json("inner: str; app: {user: str, ...};")),
        into(1, "inner", "app", vec![field("ms", DataType::I64)]),
    ]);
    assert_eq!(run(&plan, &[doc])[0]["app"], want);

    // A formatted `datetime` is read by the parse's own key, not the name it lands at.
    let ts = DeclaredField {
        name: "ts".to_string(),
        ty: DataType::DateTime,
        time_source: Some(TimeSource::Format("%d/%m/%Y %H:%M".into())),
    };
    let plan = ok(vec![into(0, "_raw", "app", vec![ts])]);
    let row = run(&plan, &[r#"{"ts":"15/03/2024 07:30"}"#]).remove(0);
    assert_eq!(row["app"]["ts"], json!("2024-03-15T07:30:00.000000Z"));

    // Under a filter, only the rows it takes are parsed.
    let Step::Function(mut filtered) = into(0, "_raw", "app", vec![field("ms", DataType::I64)]) else {
        unreachable!("a function step")
    };
    filtered.filter = Some(r#"startsWith(_raw, "{\"u")"#.into());
    let plan = ok(vec![Step::Function(filtered)]);
    let rows = run(&plan, &[r#"{"user":"ana","ms":12}"#, r#"{"ms":7}"#]);
    assert_eq!(rows[0]["app"], json!({"user": "ana", "ms": 12}));
    assert_eq!(
        rows[1].get("app").filter(|a| !a.is_null() && *a != &json!({})),
        None,
        "{}",
        rows[1]
    );

    // A record whose own `app` is no object, text or a number: the parsed object replaces it, and the row is marked.
    let plan = ok(vec![code(0, &json("inner: str;")), into(1, "inner", "app", vec![])]);
    for app in [r#""x""#, "7"] {
        let docs = [&*format!(r#"{{"app":{app},"inner":"{{\"a\":1}}"}}"#)];
        assert_eq!(run(&plan, &docs)[0]["app"], json!({"a": 1}), "{app}");
        let marks: Vec<_> = run_scoped_on(&plan, &docs, None)
            .entries()
            .iter()
            .map(|e| e.kind.label())
            .collect();
        assert_eq!(marks, ["CoercionRefused"], "{app}");
    }

    for declared in [vec![], vec![field("ms", DataType::I64)]] {
        let e = err(vec![code(0, &json("app: str;")), into(1, "_raw", "app", declared)]);
        assert!(e.contains("a spread takes an object, not str"), "{e}");
    }
    // A blank `into` or input names nothing, and the step says so alone.
    let e = err(vec![into(0, "_raw", "", vec![field("ms", DataType::I64)])]);
    assert_eq!(e, "function 0: a name is needed");
    let e = err(vec![into(0, "", "$", vec![])]);
    assert_eq!(e, "function 0: a name is needed");
}

/// A `datetime` inside a declared object or array reads as its declaration says, in its format or automatically, both
/// in a field the parse writes and in one the record held before it, which the declaration converts.
#[test]
fn a_parser_reads_the_datetimes_inside_its_declared_objects_and_arrays() {
    let at = |name: &str| (name.to_string(), DataType::DateTime);
    let format = || TimeSource::Format("%d/%m/%Y %H:%M".into());
    let fields = |f: Vec<(&str, TimeSource)>| TimeSource::Fields(f.into_iter().map(|(k, t)| (k.into(), t)).collect());
    let declared = vec![
        DeclaredField {
            name: "r".to_string(),
            ty: DataType::Array(Box::new(DataType::Struct([at("at"), at("on")].into(), false))),
            time_source: Some(TimeSource::Each(Box::new(fields(vec![("at", format())])))),
        },
        // As the loader gives an object whose datetime is read automatically.
        DeclaredField {
            name: "a".to_string(),
            ty: DataType::Struct([at("at")].into(), true),
            time_source: Some(fields(vec![("at", TimeSource::Auto)])),
        },
        DeclaredField {
            name: "o".to_string(),
            ty: DataType::Struct([at("at")].into(), true),
            time_source: Some(fields(vec![("at", format())])),
        },
    ];
    let into = |id, input: &str| {
        func(
            id,
            FunctionKind::Parser {
                input: input.to_string(),
                into: "app".to_string(),
                kind: ParserKind::Json { split_dots: false },
                declared: declared.clone(),
            },
        )
    };
    let inner = r#"{"r":[{"at":"15/03/2024 07:30","on":"2024-03-15T07:30:00Z"}],"a":{"at":1710487800},"o":{"at":"15/03/2024 07:30","n":1}}"#;
    let t = "2024-03-15T07:30:00.000000Z";
    let want = json!({"r": [{"at": t, "on": t}], "a": {"at": t}, "o": {"at": t, "n": 1}});

    let plan = ok(vec![into(0, "_raw")]);
    assert_eq!(run(&plan, &[inner])[0]["app"], want);

    // `app` is a key the record holds, so each declared field converts what the parse laid there.
    let doc = json!({"app": {}, "inner": inner}).to_string();
    let plan = ok(vec![code(0, &json("inner: str;")), into(1, "inner")]);
    assert_eq!(run(&plan, &[&doc])[0]["app"], want);

    // A parser that declares what it writes reads a key the record holds in its format too.
    let grok = func(
        1,
        FunctionKind::Parser {
            input: "inner".to_string(),
            into: "$".into(),
            kind: ParserKind::Grok(smeltr::plan::config::GrokConfig {
                split_dots: false,
                patterns: vec!["%{GREEDYDATA:ts}".to_string()],
                custom_patterns: vec![],
            }),
            declared: vec![DeclaredField {
                name: "ts".to_string(),
                ty: DataType::DateTime,
                time_source: Some(format()),
            }],
        },
    );
    let plan = ok(vec![code(0, &json("inner: str;")), grok]);
    assert_eq!(run(&plan, &[r#"{"inner":"15/03/2024 07:30"}"#])[0]["ts"], json!(t));
}

/// A parser reads a date in the format its declaration gives, at the top, inside an object and inside an array of
/// objects. A date the input lacks writes nothing. One that does not match its format is null, with an exception, and
/// the values beside it stay.
#[test]
fn a_parser_reads_each_formatted_date_where_it_is() {
    let format = || TimeSource::Format("%d/%m/%Y %H:%M".into());
    let at = |time| TimeSource::Fields(vec![("at".to_string(), time)]);
    let object = |keys: &[(&str, DataType)]| {
        let keys = keys.iter().map(|(key, ty)| (key.to_string(), ty.clone()));
        DataType::Struct(keys.collect(), false)
    };
    let element = object(&[("at", DataType::DateTime), ("e", DataType::I64)]);
    let declared = [
        ("ts", DataType::DateTime, format()),
        ("o", object(&[("at", DataType::DateTime)]), at(format())),
        (
            "r",
            DataType::Array(Box::new(element)),
            TimeSource::Each(Box::new(at(format()))),
        ),
        ("d.at", DataType::DateTime, format()),
        ("auto", DataType::DateTime, TimeSource::Auto),
    ];
    let declared = declared.map(|(name, ty, time)| DeclaredField {
        name: name.to_string(),
        ty,
        time_source: Some(time),
    });
    let good = "15/03/2024 07:30";
    let t = "2024-03-15T07:30:00.000000Z";
    let auto = "2024-03-15T07:30:00Z";
    let cases = [
        (
            json!({"ts": good, "o": {"at": good, "k": 1}, "r": [{"at": good, "e": 1}, {"at": good}], "d": {"at": good}, "auto": auto}),
            json!({"ts": t, "o": {"at": t, "k": 1}, "r": [{"at": t, "e": 1}, {"at": t}], "d": {"at": t}, "auto": t}),
            0,
        ),
        (json!({}), json!({}), 0),
        (
            json!({"n": 1, "o": {"k": 1}, "r": [{"e": 1}]}),
            json!({"n": 1, "o": {"k": 1}, "r": [{"e": 1}]}),
            0,
        ),
        (json!({"r": []}), json!({"r": []}), 0),
        (json!({"ts": "x", "n": 1}), json!({"n": 1}), 1),
        (json!({"o": {"at": "x", "k": 1}}), json!({"o": {"k": 1}}), 1),
        (
            json!({"r": [{"at": "x", "e": 1}, {"at": good}]}),
            json!({"r": [{"e": 1}, {"at": t}]}),
            1,
        ),
        (json!({"d": {"at": "x", "k": 1}}), json!({"d": {"k": 1}}), 1),
    ];
    for into in ["$", "app", "parsed"] {
        let plan = ok(vec![func(
            0,
            FunctionKind::Parser {
                input: "_raw".to_string(),
                into: into.to_string(),
                kind: ParserKind::Json { split_dots: false },
                declared: declared.to_vec(),
            },
        )]);
        for (input, want, exceptions) in &cases {
            let doc = input.to_string();
            let row = run(&plan, &[&doc]).remove(0);
            let got = if into == "$" { Some(&row) } else { row.get(into) };
            for key in ["ts", "o", "r", "d", "auto", "n"] {
                assert_eq!(
                    got.and_then(|got| got.get(key)),
                    want.get(key),
                    "{into}: `{key}` of {doc}"
                );
            }
            assert_eq!(
                run_scoped_on(&plan, &[&doc], None).entries().len(),
                *exceptions,
                "{into}: {doc}"
            );
        }
    }
}

/// Two parsers in one pipeline each read their own formatted date, at the types each declares.
#[test]
fn two_parsers_each_read_their_own_formatted_date() {
    let parser = |id, input: &str, into: &str, declared: Vec<DeclaredField>| {
        let kind = ParserKind::Json { split_dots: false };
        let (input, into) = (input.to_string(), into.to_string());
        func(
            id,
            FunctionKind::Parser {
                input,
                into,
                kind,
                declared,
            },
        )
    };
    let field = |name: &str, ty, format: Option<&str>| DeclaredField {
        name: name.to_string(),
        ty,
        time_source: format.map(|f| TimeSource::Format(f.into())),
    };
    let plan = ok(vec![
        parser(
            0,
            "_raw",
            "$",
            vec![
                field("ts", DataType::DateTime, Some("%d/%m/%Y %H:%M")),
                field("inner", DataType::Str, None),
                field("n", DataType::I64, None),
            ],
        ),
        parser(
            1,
            "inner",
            "app",
            vec![
                field("at", DataType::DateTime, Some("%Y-%m-%d")),
                field("n", DataType::Str, None),
            ],
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"ts":"15/03/2024 07:30","n":1,"inner":"{\"at\":\"2024-03-16\",\"n\":2}"}"#,
            r#"{"ts":"15/03/2024 07:30","n":1,"inner":"{}"}"#,
            r#"{"n":1,"inner":"{\"at\":\"2024-03-16\"}"}"#,
        ],
    );
    let (ts, at) = ("2024-03-15T07:30:00.000000Z", "2024-03-16T00:00:00.000000Z");
    assert_eq!((&rows[0]["ts"], &rows[0]["n"]), (&json!(ts), &json!(1)));
    assert_eq!(rows[0]["app"], json!({"at": at, "n": "2"}));
    assert_eq!((&rows[1]["ts"], &rows[1]["n"]), (&json!(ts), &json!(1)));
    assert_eq!(rows[1].get("app").and_then(|app| app.get("at")), None);
    assert_eq!((rows[2].get("ts"), &rows[2]["n"]), (None, &json!(1)));
    assert_eq!(rows[2]["app"], json!({"at": at}));
}

/// A parser with a formatted date writes into a field of any name, one spelled as the step's own local too: one the
/// record lacks, and one it holds, whose other keys stay. Without brackets, a name with a `"` is none.
#[test]
fn a_parser_with_a_formatted_date_writes_into_a_field_named_parsed() {
    let parser = |id, input: &str, into: &str| {
        func(
            id,
            FunctionKind::Parser {
                input: input.to_string(),
                into: into.to_string(),
                kind: ParserKind::Json { split_dots: false },
                declared: vec![DeclaredField {
                    name: "ts".to_string(),
                    ty: DataType::DateTime,
                    time_source: Some(TimeSource::Format("%d/%m/%Y %H:%M".into())),
                }],
            },
        )
    };
    let parsed = json!({"ts": "15/03/2024 07:30", "n": 1}).to_string();
    let t = "2024-03-15T07:30:00.000000Z";
    for (into, key) in [
        ("#parsed", "#parsed"),
        ("parsed", "parsed"),
        (r#"["\"parsed\""]"#, r#""parsed""#),
    ] {
        let plan = ok(vec![parser(0, "_raw", into)]);
        assert!(plan.warnings.is_empty(), "{:?}", plan.warnings);
        assert_eq!(run(&plan, &[&parsed])[0][key], json!({"ts": t, "n": 1}), "{into}");

        let plan = ok(vec![code(0, &json("inner: str;")), parser(1, "inner", into)]);
        let doc = json!({key: {"z": 1}, "inner": parsed}).to_string();
        assert_eq!(run(&plan, &[&doc])[0][key], json!({"ts": t, "n": 1, "z": 1}), "{into}");
    }
    let e = err(vec![parser(0, "_raw", r#""parsed""#)]);
    assert!(e.contains("in brackets"), "{e}");
}

/// A parser with a formatted date rebuilds an input of any name, one spelled as the step's own local too.
#[test]
fn a_parser_with_a_formatted_date_rebuilds_a_field_named_parsed() {
    for (input, key) in [("#parsed", "#parsed"), (r#"["\"parsed\""]"#, r#""parsed""#)] {
        let read = format!("Object.assign($, json(_raw) as {{{}: str}});", json!(key));
        let parser = FunctionKind::Parser {
            input: input.to_string(),
            into: "$".to_string(),
            kind: ParserKind::KeyValue(smeltr::plan::config::KvConfig {
                skip: vec!["tz".into()],
                rebuild: true,
                ..Default::default()
            }),
            declared: vec![DeclaredField {
                name: "ts".to_string(),
                ty: DataType::DateTime,
                time_source: Some(TimeSource::Format("%Y-%m-%d".into())),
            }],
        };
        let plan = ok(vec![code(0, &read), func(1, parser)]);
        let row = run(&plan, &[&json!({key: "ts=2024-03-15 tz=UTC n=1"}).to_string()]).remove(0);
        assert_eq!(row[key], "ts=2024-03-15 n=1", "{input}");
        assert_eq!(row["ts"], "2024-03-15T00:00:00.000000Z", "{input}");
        assert_eq!((&row["n"], row.get("tz")), (&json!("1"), None), "{input}");
    }
}

/// A later parser's declared name replaces what an earlier parser passed through under it, as an assignment does.
/// Under a guard, the earlier parser's declared value stands where the guard does not hold.
#[test]
fn a_later_parsers_declared_name_replaces_what_an_earlier_one_found_under_it() {
    let inner = |id| {
        func(
            id,
            FunctionKind::Parser {
                input: "inner".to_string(),
                into: "$".into(),
                kind: ParserKind::Json { split_dots: false },
                declared: vec![DeclaredField {
                    name: "o".to_string(),
                    ty: DataType::I64,
                    time_source: None,
                }],
            },
        )
    };
    let plan = ok(vec![code(0, &json("inner: str;")), inner(1)]);
    let rows = run(&plan, &[r#"{"o":{"a":1},"inner":"{\"o\":5}"}"#]);
    assert_eq!(rows[0]["o"], 5);
    // A Grok parser declares its names the same way.
    let grok = func(
        1,
        FunctionKind::Parser {
            input: "inner".to_string(),
            into: "$".into(),
            kind: ParserKind::Grok(smeltr::plan::config::GrokConfig {
                split_dots: true,
                patterns: vec!["%{INT:o}".to_string()],
                custom_patterns: vec![],
            }),
            declared: vec![DeclaredField {
                name: "o".to_string(),
                ty: DataType::I64,
                time_source: None,
            }],
        },
    );
    let plan = ok(vec![
        code(0, &json("flag: bool; o: i64; inner: str;")),
        guarded(2, "flag", grok),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"flag":true,"o":3,"inner":"5"}"#,
            r#"{"flag":false,"o":3,"inner":"5"}"#,
        ],
    );
    assert_eq!(rows[0]["o"], 5);
    assert_eq!(rows[1]["o"], 3);
}

/// A rename of a name to itself moves nothing: the record's keys under the name stay in the output.
#[test]
fn a_rename_to_itself_leaves_the_records_keys() {
    let plan = ok(vec![code(0, "o.a = 1;"), code(1, JSON), code(2, "move(o, o);")]);
    let rows = run(&plan, &[r#"{"o":{"b":2}}"#]);
    assert_eq!(rows[0]["o"], json!({"a": 1, "b": 2}));
}

/// A later parser declares its name only where the name does not hold that type already, so a name an earlier parser
/// declared paths under is a compile error until a typed assignment replaces those paths; the parse then writes the
/// name. Under a guard the replacement would leave the name a value on some rows and an object on others, so it is a
/// compile error too.
#[test]
fn a_later_parsers_declared_name_replaces_the_paths_declared_under_it() {
    let declared_o = || {
        vec![DeclaredField {
            name: "o".to_string(),
            ty: DataType::I64,
            time_source: None,
        }]
    };
    let inner = || {
        func(
            1,
            FunctionKind::Parser {
                input: "inner".to_string(),
                into: "$".into(),
                kind: ParserKind::Json { split_dots: false },
                declared: declared_o(),
            },
        )
    };
    let earlier = || code(0, &json("o: {a: i64, ...}; inner: str;"));
    let e = err(vec![earlier(), inner()]);
    assert!(e.contains("function 1: `o` is i64, and `o` is {a: i64, ...}"), "{e}");
    let plan = ok(vec![earlier(), code(2, "o: i64 = null;"), inner()]);
    let rows = run(&plan, &[r#"{"o":{"a":1},"inner":"{\"o\":5}"}"#]);
    assert_eq!(rows[0]["o"], 5);

    let grok = func(
        1,
        FunctionKind::Parser {
            input: "inner".to_string(),
            into: "$".into(),
            kind: ParserKind::Grok(smeltr::plan::config::GrokConfig {
                split_dots: true,
                patterns: vec!["%{INT:o}".to_string()],
                custom_patterns: vec![],
            }),
            declared: declared_o(),
        },
    );
    let e = err(vec![
        code(0, &json("o: {a: i64, ...}; flag: bool; inner: str;")),
        guarded(2, "flag", grok),
    ]);
    assert!(e.contains("`o` is i64, and `o` is {a: i64, ...}"), "{e}");
}

/// An array literal with a variant in it, or items whose types do not meet, is an array of variants: each item keeps
/// its value.
#[test]
fn an_array_literal_takes_variants() {
    let doc = r#"{"v":"text","o":{"q":1},"none":null}"#;
    for (literal, want) in [
        ("[$.v]", json!(["text"])),
        ("[$.v, $.o, $.none]", json!(["text", {"q": 1}, null])),
        ("[1, $.v]", json!([1, "text"])),
        ("[1, \"a\", null, 2.5]", json!([1, "a", null, 2.5])),
        ("[{k: 1}, {k: \"a\"}]", json!([{"k": 1}, {"k": "a"}])),
        ("[[1], [\"a\"]]", json!([[1], ["a"]])),
        ("[$.v != null ? 1 : \"a\"]", json!([1])),
        ("[$.v == null ? 1 : \"a\"]", json!(["a"])),
        ("[$.v, {k: 1.5}, null]", json!(["text", {"k": 1.5}, null])),
        ("[[$.v], [2]]", json!([["text"], [2]])),
        ("[$.v] + [$.o]", json!(["text", {"q": 1}])),
    ] {
        let plan = ok(vec![code(0, JSON), code(1, &format!("out = {literal};"))]);
        assert_eq!(run(&plan, &[doc])[0]["out"], want, "{literal}");
    }
}

/// A function that only moves an array's elements takes elements of any type: variants, objects and arrays among them.
#[test]
fn a_function_that_moves_elements_takes_any_array() {
    let doc = r#"{"v":"text","o":{"q":1}}"#;
    for (call, want) in [
        ("slice([$.v, $.o, 1], 1)", json!([{"q": 1}, 1])),
        ("slice([{k: 1}, {k: 2}, {k: 3}], 0, -1)", json!([{"k": 1}, {"k": 2}])),
        ("remove([$.v, $.o], 0)", json!([{"q": 1}])),
        ("remove([[1], [2]], 0)", json!([[2]])),
        ("resize([$.v], 2)", json!(["text", null])),
        ("resize([{k: 1}, {k: 2}], 1)", json!([{"k": 1}])),
        ("resize([{k: 1}], 2)", json!([{"k": 1}, null])),
        ("resize([[1]], 2)", json!([[1], null])),
        ("at([$.v, $.o], -1)", json!({"q": 1})),
        ("[$.v, $.o].filter(x => x != null)", json!(["text", {"q": 1}])),
    ] {
        let plan = ok(vec![code(0, JSON), code(1, &format!("out = {call};"))]);
        assert_eq!(run(&plan, &[doc])[0]["out"], want, "{call}");
    }
}

/// A `variant` parameter or return takes a variant, and any other value as one. One of another type converts a variant.
#[test]
fn a_function_takes_and_returns_a_variant() {
    for (f, call, want) in [
        ("function f(x: variant) { return x; }", "f($.v)", json!("text")),
        ("function f(x: variant) { return x; }", "f(5)", json!(5)),
        ("function f(x): variant { return x; }", "f($.v)", json!("text")),
        ("function f(x): variant { return 5; }", "f($.v)", json!(5)),
        ("function f(x: array<variant>) { return x; }", "f([5])", json!([5])),
        ("function f(x: str) { return x + \"!\"; }", "f($.v)", json!("text!")),
        ("function f(x): str { return $.v; }", "f(1) + \"!\"", json!("text!")),
    ] {
        let plan = ok(vec![code(0, JSON), code(1, &format!("{f} out = {call};"))]);
        assert_eq!(run(&plan, &[r#"{"v":"text"}"#])[0]["out"], want, "{f} {call}");
    }
    let plan = ok(vec![
        code(0, JSON),
        code(1, "function f(x: i64) { return x; } out = f($.v);"),
    ]);
    let docs = [r#"{"v":"5"}"#, r#"{"v":"text"}"#];
    assert_eq!(cols(&run(&plan, &docs), &["out"]), rows![[5], [null]]);
    assert_eq!(run_scoped_on(&plan, &docs, None).error_rows(), [1]);
}

/// A function that reads an array's elements refuses an array of variants.
#[test]
fn a_function_that_reads_elements_refuses_an_array_of_variants() {
    for call in ["sort([$.v])", "join([$.v], \",\")", "includes([$.v], \"text\")"] {
        let e = err(vec![code(0, JSON), code(1, &format!("out = {call};"))]);
        assert!(e.contains("array<variant>"), "{call}: {e}");
    }
}

/// `push` and `insert` put any value into an `array<variant>`, each as the record holds it, whether the write stands
/// alone, folds in a loop or keeps the loop general.
#[test]
fn an_array_of_variants_takes_any_value() {
    let doc = r#"{"v":"text","o":{"q":1},"l":[1,"a"],"none":null}"#;
    let cases = [
        ("a = push(a, $.v);", json!(["text"])),
        (
            "a = push(a, $.v, $.o, $.l, $.none);",
            json!(["text", {"q": 1}, [1, "a"], null]),
        ),
        ("a = push(a, \"s\");", json!(["s"])),
        (
            "a = push(a, 5); a = push(a, 1.5); a = push(a, true);",
            json!([5, 1.5, true]),
        ),
        ("a = push(a, {k: 1}, [2]);", json!([{"k": 1}, [2]])),
        (
            "a = push(a, $.v); a = insert(a, 0, $.o, 7);",
            json!([{"q": 1}, 7, "text"]),
        ),
        ("a = push(a, $.v); a[0] = \"s\";", json!(["s"])),
        ("a = push(a, 1); a[0] = $.o;", json!([{"q": 1}])),
        ("for (let x of [1, 2]) { a = push(a, x); }", json!([1, 2])),
        ("for (let x of [1, 2]) { a = push(a, \"s\"); }", json!(["s", "s"])),
        (
            "for (let x of [1, 2]) { if (x == 1) { a = push(a, $.v); } }",
            json!(["text"]),
        ),
        (
            "for (let x of [1, 2]) { if (x == 1) { a = push(a, $.v); } else { a = push(a, $.o); } }",
            json!(["text", {"q": 1}]),
        ),
        (
            "for (let x of [1, 2]) { if (x == 1) { a = push(a, x); } else { a = push(a, \"s\"); } }",
            json!([1, "s"]),
        ),
        ("a = [1, 2].map(x => $.v);", json!(["text", "text"])),
    ];
    for (body, want) in cases {
        let plan = ok(vec![
            code(0, JSON),
            code(1, &format!("let a: array<variant> = []; {body} out = a;")),
        ]);
        assert_eq!(run(&plan, &[doc])[0]["out"], want, "{body}");
    }
    // `[]` declares no element type: the array takes it from what is pushed.
    let plan = ok(vec![
        code(0, JSON),
        code(1, "let a = []; for (let x of [1, 2]) { a = push(a, $.v); } out = a;"),
    ]);
    assert_eq!(run(&plan, &[doc])[0]["out"], json!(["text", "text"]));
}

/// An array of variants written to a name that is an array of another type converts on each row, element by element.
#[test]
fn an_array_of_variants_converts_to_the_type_its_name_keeps() {
    for (body, want) in [
        ("a = push(a, $.v);", json!(["5"])),
        ("a = [$.v];", json!(["5"])),
        ("a = [\"s\", 1];", json!(["s", "1"])),
        ("for (let x of [1, 2]) { a = push(a, $.v); }", json!(["5", "5"])),
    ] {
        let plan = ok(vec![
            code(0, JSON),
            code(1, &format!("let a: array<str> = []; {body} out = a;")),
        ]);
        assert_eq!(run(&plan, &[r#"{"v": 5}"#])[0]["out"], want, "{body}");
    }
}

/// `+` and `concat` join arrays of variants, of objects and of arrays, their elements met as one type.
#[test]
fn arrays_of_any_element_join() {
    let doc = r#"{"v":"text","o":{"q":1}}"#;
    let variants = "let a: array<variant> = []; a = push(a, $.v); let b: array<variant> = []; b = push(b, $.o);";
    let cases = [
        (variants, json!(["text", {"q": 1}])),
        (
            "let a: array<variant> = []; a = push(a, $.v); let b = [1, 2];",
            json!(["text", 1, 2]),
        ),
        (
            "let a = [\"s\"]; let b: array<variant> = []; b = push(b, $.v);",
            json!(["s", "text"]),
        ),
        (
            "let a: array<variant> = []; a = push(a, $.v); let b: array<str> = [];",
            json!(["text"]),
        ),
        ("let a = [1]; let b = [2.5];", json!([1.0, 2.5])),
        ("let a = [1]; let b = [\"a\"];", json!([1, "a"])),
        ("let a = [{k: 1}]; let b = [\"a\", null];", json!([{"k": 1}, "a", null])),
        ("let a = [[1]]; let b = [[\"a\"]];", json!([[1], ["a"]])),
        ("let a = [{k: 1}]; let b = [{k: \"a\"}];", json!([{"k": 1}, {"k": "a"}])),
        ("let a = [{k: 1}]; let b = [{k: 2.5}];", json!([{"k": 1.0}, {"k": 2.5}])),
        ("let a = [{k: 1}]; let b = [{m: \"x\"}];", json!([{"k": 1}, {"m": "x"}])),
        ("let a = [[1]]; let b = [[2, 3], []];", json!([[1], [2, 3], []])),
    ];
    for (arrays, want) in cases {
        for join in ["a + b", "concat(a, b)"] {
            let plan = ok(vec![code(0, JSON), code(1, &format!("{arrays} out = {join};"))]);
            assert_eq!(run(&plan, &[doc])[0]["out"], want, "{arrays} {join}");
        }
    }
    for (body, want) in [
        ("let a = concat([1], [\"a\"], [2.5]);", json!([1, "a", 2.5])),
        ("let a = [1] + [\"a\"] + [2.5];", json!([1, "a", 2.5])),
        ("let a = push([1], \"a\");", json!([1, "a"])),
        (
            "let a = push([1], $.v, $.o, {k: 2}, null);",
            json!([1, "text", {"q": 1}, {"k": 2}, null]),
        ),
        ("let a = insert([1, 2], 1, \"a\", [3]);", json!([1, "a", [3], 2])),
        ("let a = push([[1]], \"a\");", json!([[1], "a"])),
        ("let a = push([{k: 1}], {k: \"a\"});", json!([{"k": 1}, {"k": "a"}])),
        (
            "let a: array<variant> = []; for (let x of [1, 2]) { a = push(a, x); a = push(a, \"s\"); }",
            json!([1, "s", 2, "s"]),
        ),
        (
            "let a: array<variant> = [1]; for (let x of [1, 2]) { a = a + [\"s\"]; }",
            json!([1, "s", "s"]),
        ),
    ] {
        let plan = ok(vec![code(0, JSON), code(1, &format!("{body} out = a;"))]);
        assert_eq!(run(&plan, &[doc])[0]["out"], want, "{body}");
    }
}

/// An element of an array holding objects declared as such reads whole, from a literal and from a map; out of range
/// is null in every leaf.
#[test]
fn an_element_of_an_array_of_objects_reads_whole() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; p: {a: {c: i64}}; q: {a: {c: i64}};")),
        code(
            1,
            "first = at([p, q], 0); last = at([p, q], -1); gone = at([p], 3); m = at(xs.map(x => p), 1);",
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"p":{"a":{"c":1}},"q":{"a":{"c":2}},"xs":[1,2]}"#,
            r#"{"p":{"a":{"c":3}},"q":{"a":{"c":4}},"xs":[1]}"#,
        ],
    );
    assert_eq!(rows[0]["first"], json!({"a": {"c": 1}}));
    assert_eq!(rows[0]["last"], json!({"a": {"c": 2}}));
    assert!(rows[0].get("gone").is_none(), "{}", rows[0]);
    assert_eq!(rows[0]["m"], json!({"a": {"c": 1}}));
    assert_eq!(rows[1]["first"], json!({"a": {"c": 3}}));
    assert!(rows[1].get("m").is_none(), "{}", rows[1]);
}

/// `Object.assign(p, a, b)` is `p = {...p, ...a, ...b}`.
#[test]
fn object_assign_spreads_its_sources_into_its_target() {
    let plan = ok(vec![
        code(0, &json("p: {a: i64, k: i64, ...}; q: {b: i64, ...};")),
        code(1, "Object.assign(p, {k: 1}, q);"),
    ]);
    let rows = run(&plan, &[r#"{"p":{"a":1,"k":0},"q":{"b":2}}"#]);
    assert_eq!(rows[0]["p"], json!({"a": 1, "k": 1, "b": 2}));
}

/// `Object.assign` keeps its target's type, under a guard too: the sources' keys convert to that type on each row.
#[test]
fn object_assign_keeps_its_targets_type() {
    let decl = || code(0, &json("p: {a: i64, ...}; q: {b: i64, ...}; f: bool;"));
    let plan = ok(vec![decl(), code(1, "if (f) { Object.assign(p, q); }")]);
    let rows = run(
        &plan,
        &[
            r#"{"f":true,"p":{"a":1},"q":{"a":"7"}}"#,
            r#"{"f":false,"p":{"a":1},"q":{"a":"7"}}"#,
        ],
    );
    assert_eq!(rows[0]["p"], json!({"a": 7}));
    assert_eq!(rows[1]["p"], json!({"a": 1}));
}

/// A spread takes a name or an object literal, and only in an object literal a name is assigned.
#[test]
fn a_spread_of_anything_else_is_refused() {
    let e = err(vec![code(0, "p = {a: 1}; t = {...(p.a + 1)};")]);
    assert!(e.contains("spread"), "{e}");
    let e = err(vec![code(0, "Object.assign(1, {a: 1});")]);
    assert!(e.contains("Object.assign"), "{e}");
    let e = err(vec![code(0, "x = Object.assign();")]);
    assert!(e.contains("Object.assign"), "{e}");
}

/// A spread of a name that is no field and no key of the record is a compile error of the step that writes it, and so is
/// an `Object.assign` to a name nothing binds.
#[test]
fn a_spread_of_a_name_nothing_binds_is_a_compile_error() {
    let csv = r#"Object.assign($, csv(_raw, ["a"]));"#;
    for (body, name) in [("t = {...d, k: 1};", "d"), ("Object.assign(t, {k: 1});", "t")] {
        let e = err(vec![code(0, csv), code(1, body)]);
        assert!(
            e.contains(&format!("function 1: `{name}` is not a field")),
            "{body}: {e}"
        );
    }
}

/// A key of a spread's result is read from the value the spread laid down.
#[test]
fn a_key_of_a_spreads_result_is_read_from_what_it_laid_down() {
    let plan = ok(vec![
        code(0, &json("p: {a: i64, c: i64, k: i64};")),
        code(1, "t = {...p, k: 2}; let l = {...p}; a = t.a; b = t.k; c = l.c;"),
    ]);
    let rows = run(&plan, &[r#"{"p":{"a":1,"c":3,"k":9}}"#]);
    assert_eq!(cols(&rows, &["a", "b", "c"]), rows![[1, 2, 3]]);
    assert_eq!(rows[0]["t"], json!({"a": 1, "c": 3, "k": 2}));
}

/// A rename is `b = a`, then `a` is gone, bound in code or declared on a parser.
#[test]
fn a_rename_replaces_what_its_target_held() {
    let bound = ok(vec![code(0, "a = 1; b = {k: 2};"), code(1, "move(a, b);")]);
    assert_eq!(fields(&run(&bound, &["{}"])[0]), json!({"b": 1}));
    let declared = ok(vec![
        code(0, &json("a: {x: i64, ...};")),
        code(1, "b = 2;"),
        code(2, "move(a, b);"),
    ]);
    let rows = run(&declared, &[r#"{"a":{"x":1}}"#]);
    assert_eq!(fields(&rows[0]), json!({"b": {"x": 1}}));
}

/// A rename into its own path moves every key before it writes any, so none lands on another still to move.
#[test]
fn a_rename_into_its_own_path_moves_every_key_once() {
    let plan = ok(vec![
        code(0, &json("a: {b: {x: i64, b: {x: i64, ...}, ...}, ...};")),
        code(1, "move(a, a.b);"),
    ]);
    let rows = run(&plan, &[r#"{"a":{"b":{"x":1,"b":{"x":2}}}}"#]);
    assert_eq!(fields(&rows[0]), json!({"a": {"b": {"b": {"x": 1, "b": {"x": 2}}}}}));
}

/// A key written after a copy replaces what the copy put under it, above or below.
#[test]
fn a_later_key_replaces_a_copy_below_it() {
    let plan = ok(vec![code(0, JSON), code(1, "let c = {k: {x: 1}}; t = {...c, k: 2};")]);
    let rows = run(&plan, &[r#"{}"#]);
    assert_eq!(fields(&rows[0])["t"], json!({"k": 2}));
}

// -- declarations and the coercion table ------------------------------------

/// A parser's declaration coerces the record: a text that is the type's rendering arrives as the type, and a text that
/// is not is null with the field's own failure. `name: type;` in code is `name: type = name;`, so after a JSON parse,
/// whose record is open, it converts the key as the parser's declaration does.
#[test]
fn a_declaration_coerces_the_record() {
    let plan = ok(vec![code(0, &json("n: i64;")), code(1, "out = n + 1;")]);
    let docs = [r#"{"n":"41"}"#, r#"{"n":"x"}"#, r#"{"n":" 2 "}"#, r#"{}"#];
    assert_eq!(cols(&run(&plan, &docs), &["out"]), rows![[42], [null], [3], [null]]);
    let errors = run_scoped_on(&plan, &docs, None);
    let refused: Vec<u32> = errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .map(|a| a.row)
        .collect();
    assert_eq!(refused, vec![1], "{:?}", errors.entries());
    let in_code = ok(vec![code(0, JSON), code(1, "n: i64; out = n + 1;")]);
    assert_eq!(cols(&run(&in_code, &docs), &["out"]), rows![[42], [null], [3], [null]]);
}

/// A declaration, `name: type;`, is `name: type = name;`. Before anything binds the name it is null, of that type,
/// until a value is assigned. On a bound name whose value fits it restates the type and does nothing, so a called
/// pipeline may declare what its caller writes, and a key it names under an object joins the object. A value that does
/// not fit is the compile error of any assignment.
#[test]
fn a_declaration_states_a_type_once() {
    let plan = ok(vec![code(0, "n: i64; out = n + 1;")]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out"]), rows![[null]]);
    let plan = ok(vec![code(0, &json("s: str;")), code(1, r#"s: str; out = s + "!";"#)]);
    assert_eq!(cols(&run(&plan, &[r#"{"s":"hi"}"#]), &["out"]), rows![["hi!"]]);
    for (body, want) in [
        (
            "x = 1; x: str;",
            "`x` is str, and `x` is i64; to convert the value, write `x: str = x as str`",
        ),
        ("x = 1; x.a: str;", "`x` is i64 and has no fields"),
    ] {
        let e = err(vec![code(0, body)]);
        assert!(e.contains(want), "{body}: {e}");
    }
    let plan = ok(vec![code(0, "o = {b: 1}; o.a: str;")]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["o"]), rows![[{"b": 1}]]);
}

/// A write to a bound leaf keeps the leaf's type (rule 5): the value is coerced to it, a pair the table lacks is a
/// compile error naming the typed assignment that changes the type, and a row that refuses is null with an
/// exception. A null bound by a typed assignment takes a value of that type; only `name: type = e` changes a type.
#[test]
fn a_write_to_a_bound_leaf_keeps_its_type() {
    let plan = ok(vec![code(
        0,
        "x: i64; x = \"5\" as i64; n: i64 = null; n = 5; y: array<str>; y: str = \"x\"; f: f64; f = 2;",
    )]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["x", "n", "y", "f"]),
        rows![[5, 5, "x", 2.0]]
    );
    let plan = ok(vec![code(0, &json("v: str;")), code(1, "x: i64 = 0; x = v as i64;")]);
    let errors = run_scoped_on(&plan, &[r#"{"v": "7"}"#, r#"{"v": "a"}"#], None);
    let refused: Vec<u32> = errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. }))
        .map(|a| a.row)
        .collect();
    assert_eq!(refused, vec![1], "{:?}", errors.entries());
    // Each refusal names the types; where the table converts the pair it names `as`; and it names the typed
    // assignment that changes the name's type.
    for (body, wants) in [
        (
            "x = 1; x = \"a\";",
            &[
                "is i64, and `\"a\"` is str",
                "to convert the value, write `x = \"a\" as i64`",
                "to change the type of `x`, write `x := \"a\"`",
            ][..],
        ),
        (
            "x: i64; x = \"5\";",
            &[
                "is i64, and `\"5\"` is str",
                "to convert the value, write `x = \"5\" as i64`",
                "to change the type of `x`, write `x := \"5\"`",
            ][..],
        ),
        (
            "let v = \"7\"; x: i64 = 0; x = v;",
            &[
                "is i64, and `v` is str",
                "to convert the value, write `x = v as i64`",
                "to change the type of `x`, write `x := v`",
            ][..],
        ),
        ("y: array<str>; y = \"x\";", &["is array<str>, and `\"x\"` is str"][..]),
        (
            "x = 1; x = {a: 1};",
            &[
                "is i64, and `{a: 1}` is {a: i64}",
                "to change the type of `x`, write `x := {a: 1}`",
            ][..],
        ),
        (
            "x = 1; x = (x + 1) * 2.5;",
            &[
                "is i64, and `(x + 1) * 2.5` is f64",
                "to convert the value, write `x = ((x + 1) * 2.5) as i64`",
                "to change the type of `x`, write `x := (x + 1) * 2.5`",
            ][..],
        ),
        (
            "x = 1; x = 2.5;",
            &[
                "is i64, and `2.5` is f64",
                "to convert the value, write `x = 2.5 as i64`",
                "to change the type of `x`, write `x := 2.5`",
            ][..],
        ),
        (
            "x = [1]; x = [\"a\"];",
            &["is array<i64>, and `[\"a\"]` is array<str>"][..],
        ),
    ] {
        let e = err(vec![code(0, body)]);
        for want in wants {
            assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
        }
    }
}

/// `??` reads a variant's presence, not its content: it takes a variant, and gives one, which the typed assignment
/// converts.
#[test]
fn a_variant_takes_a_default_by_presence() {
    let plan = ok(vec![code(0, JSON), code(1, r#"y: str = $.a ?? "none";"#)]);
    let rows = run(&plan, &["{}", r#"{"a": "z"}"#]);
    assert_eq!(cols(&rows, &["a", "y"]), rows![[null, "none"], ["z", "z"]]);
}

/// A typed assignment converts a name bound to a variant, by the same table. A refusal is null, and an error on the
/// row. A declaration on that name converts it the same way.
#[test]
fn a_typed_assignment_converts_a_bound_variant() {
    let plan = ok(vec![
        pairs(),
        build(1, "m"),
        code(2, "q = m.o; q: i64 = q as i64; out = q + 1;"),
    ]);
    let docs = [
        pairs_doc(&[("o", json!("7"))], json!({})),
        pairs_doc(&[("o", json!("x"))], json!({})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    assert_eq!(cols(&run(&plan, &docs), &["out"]), rows![[8], [null]]);
    let errors = run_scoped_on(&plan, &docs, None);
    assert_eq!(errors.error_rows(), vec![1], "{:?}", errors.entries());
    assert!(
        errors
            .entries()
            .iter()
            .any(|a| matches!(a.kind, ExceptionKind::CoercionRefused { to: DataType::I64, .. })),
        "{:?}",
        errors.entries()
    );
    let bare = ok(vec![pairs(), build(1, "m"), code(2, "q = m.o; q: i64; out = q + 1;")]);
    assert_eq!(cols(&run(&bare, &docs), &["out"]), rows![[8], [null]]);
    // A declaration cannot change a type a value already has.
    let e = err(vec![code(0, JSON), code(1, "x = \"5\"; x: i64;")]);
    assert!(e.contains("`x` is i64, and `x` is str"), "{e}");
    let e = err(vec![code(0, JSON), code(1, "let l = 1; l: str;")]);
    assert!(e.contains("`l` is str, and `l` is i64"), "{e}");
}

/// `name: type = expr` converts nothing of known type: it widens `i64` to `f64` and takes null, and any other pair
/// is a compile error naming `as`. `as` converts by the table: text to a number, a number to text, an epoch to a
/// time, a whole float to an integer. What the table refuses is null and an error.
#[test]
fn a_typed_assignment_takes_a_converted_value_and_converts_none() {
    let plan = ok(vec![
        code(0, &json("s: str; x: f64;")),
        code(
            1,
            "n: i64 = s as i64; f: f64 = 2; t: str = 5 as str; d: datetime = 1700000000 as datetime;
             w: i64 = x as i64; b: bool = s as bool; k: str = [1, 2] as str; z: f64 = null;",
        ),
    ]);
    let docs = [r#"{"s":"5","x":2.0}"#, r#"{"s":"true","x":1.5}"#];
    let rows = run(&plan, &docs);
    assert_eq!(
        cols(&rows, &["n", "f", "t", "w", "b", "k", "z"]),
        rows![
            [5, 2.0, "5", 2, null, "[1,2]", null],
            [null, 2.0, "5", null, true, "[1,2]", null]
        ]
    );
    assert_eq!(rows[0]["d"], "2023-11-14T22:13:20.000000Z");
    let errors = run_scoped_on(&plan, &docs, None);
    assert_eq!(errors.error_rows(), vec![0, 1], "{:?}", errors.entries());
    for (body, want) in [
        (
            "n: i64 = s;",
            "is i64, and `s` is str; to convert the value, write `n: i64 = s as i64`",
        ),
        (
            "w: i64 = x;",
            "is i64, and `x` is f64; to convert the value, write `w: i64 = x as i64`",
        ),
        (
            "t: str = 5;",
            "is str, and `5` is i64; to convert the value, write `t: str = 5 as str`",
        ),
        ("xs: array<i64> = s;", "is array<i64>, and `s` is str"),
    ] {
        let e = err(vec![code(0, &json("s: str; x: f64;")), code(1, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// A typed local converts by the table, as `name: type = expr` does. A parameter and a return are checked: the
/// value must already have the declared type, where a `number` meets `i64` or `f64` and an `i64` widens to `f64`.
#[test]
fn a_typed_local_converts_and_a_parameter_and_return_are_checked() {
    let plan = ok(vec![
        code(0, &json("s: str;")),
        code(
            1,
            "function twice(p: i64): i64 { return p * 2; } function half(p: i64): f64 { return p; }
             let n: i64 = s as i64; out = twice(n); wide = half(n);",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"s":"21"}"#]), &["out", "wide"]),
        rows![[42, 21.0]]
    );
    for (body, want) in [
        (
            "function twice(p: i64): i64 { return p * 2; } out = twice(s);",
            "argument `p` of `twice` is i64, and `s` is str",
        ),
        (
            "function f(p: i64): str { return p; } out = f(1);",
            "the return of `f` is str, and",
        ),
        (
            "function f(p: f64): i64 { return p; } out = f(1.5);",
            "the return of `f` is i64, and",
        ),
    ] {
        let e = err(vec![code(0, &json("s: str;")), code(1, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
        assert!(!e.contains("__inl"), "an internal name leaked: {e}");
    }
    // An object with a field that the parameter's type does not name fits it.
    let plan = ok(vec![code(
        0,
        "function f(p: {x: i64}): i64 { return p.x; } q = {x: 1, k: 2}; out = f(q);",
    )]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["out"]), rows![[1]]);
}

/// An `i64` met by an `f64` widens to `f64` wherever two values meet: a ternary, an array literal, `min`, a write to
/// an `f64` accumulator. The compiler coerces the `i64` side, so the result's type is the same on every row.
#[test]
fn an_i64_beside_an_f64_widens_to_f64() {
    let plan = ok(vec![
        code(0, &json("flag: bool; a: i64; b: f64;")),
        code(
            1,
            "picked = flag ? a : b; arr = [a, b]; m = min(a, b); sum = a + 1; let t = 0.0; for (let x of arr) { t = t + x; } total = t;",
        ),
    ]);
    let ty = |name: &str| plan.provenance.iter().rfind(|o| o.name() == name).unwrap().ty.clone();
    assert_eq!(ty("picked"), DataType::F64);
    assert_eq!(ty("arr"), DataType::Array(Box::new(DataType::F64)));
    assert_eq!(ty("m"), DataType::F64);
    assert_eq!(ty("sum"), DataType::I64);
    let rows = run(
        &plan,
        &[r#"{"flag":true,"a":3,"b":1.5}"#, r#"{"flag":false,"a":3,"b":1.5}"#],
    );
    assert_eq!(
        cols(&rows, &["picked", "m", "sum", "total"]),
        rows![[3.0, 1.5, 4, 4.5], [1.5, 1.5, 4, 4.5]]
    );
    assert_eq!(rows[0]["arr"], json!([3.0, 1.5]));
    // An index names `i64`: an `f64` is refused, and `round` makes an `i64` of it.
    let e = err(vec![
        code(0, &json("h: f64;")),
        code(1, "parts = split(\"a,b,c\", \",\"); ath = parts[h + 1];"),
    ]);
    assert!(e.contains("an index must be i64, found f64"), "{e}");
    let plan = ok(vec![
        code(0, &json("i: i64; h: f64;")),
        code(
            1,
            "parts = split(\"a,b,c\", \",\"); at1 = parts[i + 1]; ath = parts[round(h + 1)]; bits = (i + 4) & 6;",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"i":1,"h":0.4}"#]), &["at1", "ath", "bits"]),
        rows![["c", "b", 4]]
    );
}

/// A condition is `bool`: any other type is a compile error, in a statement, a step, a filter and a drop.
#[test]
fn a_condition_must_be_bool() {
    let n = || code(0, &json("n: i64; s: str;"));
    let e = err(vec![n(), code(1, "if (n) { out = 1; }")]);
    assert!(e.contains("must be bool"), "{e}");
    let e = err(vec![n(), code(1, "out = s ? 1 : 2;")]);
    assert!(e.contains("must be bool"), "{e}");
    let e = err(vec![n(), guarded(2, "n + 1", code(1, "out = 1;"))]);
    assert!(e.contains("must be bool"), "{e}");
    let mut filtered = code(1, "out = 1;");
    if let Step::Function(f) = &mut filtered {
        f.filter = Some("s".into());
    }
    let e = err(vec![n(), filtered]);
    assert!(e.contains("must be bool"), "{e}");
    let e = err(vec![n(), func(1, FunctionKind::Drop { cond: "n".into() })]);
    assert!(e.contains("must be bool"), "{e}");
}

/// A variant moves: it is assigned, copied, spread, serialized and tested for null, and nothing else.
#[test]
fn a_variant_moves_and_nothing_else() {
    let plan = ok(vec![
        pairs(),
        build(1, "o"),
        code(2, "q = o; r = {...o, k: 1}; has = o != null; none = isNull(o) ? 1 : 0;"),
    ]);
    let doc = pairs_doc(&[("a", json!("x"))], json!({}));
    let rows = run(&plan, &[&doc, r#"{}"#]);
    assert_eq!(rows[0]["q"], json!({"a": "x"}));
    assert_eq!(rows[0]["r"], json!({"a": "x", "k": 1}));
    assert_eq!(cols(&rows, &["has", "none"]), rows![[true, 0], [false, 1]]);
    for body in [
        "out = o + 1;",
        "out = o == 5;",
        "out = toString(o);",
        "out = o.a.length();",
        "out = `${o}`;",
    ] {
        let e = err(vec![pairs(), build(1, "o"), code(2, body)]);
        assert!(
            e.contains("is a variant") && e.contains("give it a type first"),
            "{body}: {e}"
        );
    }
}

/// A number array holds `i64` or `f64` by what it holds, and a search meets its needle by value across the two.
#[test]
fn a_number_array_is_searched_by_value() {
    let plan = ok(vec![
        code(0, &json("a: i64; b: f64;")),
        code(
            1,
            "arr = [a, b]; has = includes(arr, a + 0); at = indexOf(arr, b); missing = indexOf([a], 1.5);",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"a":1,"b":1.5}"#]), &["has", "at", "missing"]),
        rows![[true, 1, (-1)]]
    );
}

/// `duration` takes a number: a division's fraction reaches it.
#[test]
fn duration_takes_a_number() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(1, "d = duration(n / 2, \"s\"); ms = countIn(d, \"ms\");"),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"n":5}"#]), &["ms"]), rows![[2500.0]]);
}

/// A function declares its return type: each `return` is checked against it where it is written, as a tail call's
/// argument is against its parameter.
#[test]
fn a_function_declares_its_return_type() {
    let plan = ok(vec![
        code(0, &json("b: bool; n: i64;")),
        code(
            1,
            "function f(b: bool): str { if (b) { return \"yes\"; } else { return null; } }
             function down(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } return down(k - 1, acc + k); }
             out = f(b); tail = down(n, 0);",
        ),
    ]);
    assert_eq!(
        cols(
            &run(&plan, &[r#"{"b":true,"n":3}"#, r#"{"b":false,"n":3}"#]),
            &["out", "tail"]
        ),
        rows![["yes", 6], [null, 6]]
    );
    for (body, want) in [
        (
            "function f(b: bool): str { if (b) { return 1; } else { return true; } } out = f(true);",
            "the return of `f` is str, and",
        ),
        (
            "function down(k: i64, acc: i64): i64 { if (k <= 0) { return acc; } return down(\"0\", acc + k); } out = down(3, 0);",
            "argument `k` of `down` is i64, and",
        ),
        (
            "function f(x: i64): i64 { x: str; return x; } out = f(1);",
            "`x` is a parameter of `f`",
        ),
        (
            "function f(x: i64): i64 { let t = x; t: str; return t; } out = f(1);",
            "`t` is a local of `f`",
        ),
    ] {
        let e = err(vec![code(0, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// `??` over two structs takes the union of their fields: a field one side lacks is null on the rows it wins, and a
/// path under the result reads that field.
#[test]
fn a_coalesce_of_two_structs_takes_the_union_of_their_fields() {
    let plan = ok(vec![
        code(0, &json("p: {x: i64}; q: {y: i64};")),
        code(1, "r = p ?? q; rx = r.x; ry = r.y;"),
    ]);
    let rows = run(&plan, &[r#"{"p":{"x":1}}"#, r#"{"q":{"y":2}}"#]);
    assert_eq!(rows[0]["r"], json!({"x": 1}));
    assert_eq!(cols(&rows, &["rx", "ry"]), rows![[1, null], [null, 2]]);
    assert_eq!(rows[1]["r"], json!({"y": 2}));
}

/// `??` takes the type its operands meet at, an operand that holds nothing included: `i64 ?? f64` is `f64`, as compiled.
#[test]
fn a_coalesce_beside_an_empty_operand_meets_its_type() {
    let plan = ok(vec![code(0, &json("i: i64;")), code(1, "x: f64 = null; out = i ?? x;")]);
    let rows = run(&plan, &[r#"{"i":1}"#, r#"{}"#]);
    assert_eq!(cols(&rows, &["out"]), rows![[1.0], [null]]);
}

/// A push onto a null array stores what was pushed: an `i64` stays `i64`.
#[test]
fn a_push_onto_a_null_number_array_keeps_integer_storage() {
    let plan = ok(vec![
        code(0, &json("f: f64;")),
        code(
            1,
            "let xs: array<i64> = null; ints = push(xs, 1); floats = push(xs, f);",
        ),
    ]);
    let rows = run(&plan, &[r#"{"f":1.5}"#]);
    assert_eq!(rows[0]["ints"], json!([1]));
    assert_eq!(rows[0]["floats"], json!([1.5]));
}

/// Array `+` meets its element types as `concat` does: an `i64` beside an `i64`, and an `i64` beside an `f64`, whose
/// elements widen to `f64`.
#[test]
fn array_addition_unifies_its_element_types() {
    let plan = ok(vec![
        code(0, &json("n: i64; f: f64;")),
        code(1, "both = [n + 0] + [2]; mixed = [1] + [f];"),
    ]);
    let rows = run(&plan, &[r#"{"n":3,"f":1.5}"#]);
    assert_eq!(rows[0]["both"], json!([3, 2]));
    assert_eq!(rows[0]["mixed"], json!([1.0, 1.5]));
}

/// A spread of objects whose shapes the compiler knows has a known shape: each field a spread lays over another meets
/// it as a ternary's branches do. So a merged object's fields read by their types, and a function may return one. An
/// object a JSON parser gives is open, and so is a spread of it.
#[test]
fn a_spread_of_known_objects_has_a_known_shape() {
    let plan = ok(vec![
        code(0, &json("n: i64; flag: bool; o: {x: i64, k: {v: i64, ...}, ...};")),
        code(
            1,
            "function f(o: {x: i64, k: {v: i64, ...}, ...}): {x: i64, k: {v: i64, ...}, y: i64, ...} { return {...o, y: n}; }
             r = f(o);
             s = flag ? {x: 1, k: {v: 2}} : {x: 3, k: {v: 4}}; b = {...s, y: \"t\"}; bx = b.x + 1; kv = b.k.v;",
        ),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"n":7,"flag":true,"o":{"x":1,"k":{"v":2}}}"#,
            r#"{"n":8,"flag":false,"o":{"x":5,"k":{"v":6}}}"#,
        ],
    );
    assert_eq!(rows[0]["r"], json!({"x": 1, "k": {"v": 2}, "y": 7}));
    assert_eq!(rows[1]["r"], json!({"x": 5, "k": {"v": 6}, "y": 8}));
    assert_eq!(cols(&rows, &["bx", "kv"]), rows![[2, 2], [4, 4]]);
    assert_eq!(rows[0]["b"], json!({"x": 1, "k": {"v": 2}, "y": "t"}));

    for (body, want) in [
        (
            "function g(o: {x: i64, ...}): {x: str, ...} { return {...o}; } s = g(o);",
            "`x` of the return of `g` is str, and",
        ),
        ("m = {...n};", "a spread takes an object, not i64"),
    ] {
        let declared = code(0, &json("o: {x: i64, ...}; flag: bool; n: i64;"));
        let e = err(vec![declared, code(1, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// A returned object literal is checked field by field against its object return type, nested where both nest. A
/// field the type does not name is an error, and a field the literal lacks is a typed null, so a caller reads every
/// leaf the type promises.
#[test]
fn a_returned_object_is_checked_field_by_field() {
    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(
            1,
            "function f(n: i64): {x: i64, k: {v: f64}} { if (n < 0) { return {x: 0}; } return {x: n, k: {v: n}}; }
             o = f(n); ox = o.x;",
        ),
    ]);
    let rows = run(&plan, &[r#"{"n":7}"#, r#"{"n":-1}"#]);
    assert_eq!(rows[0]["o"], json!({"x": 7, "k": {"v": 7.0}}));
    assert_eq!(rows[0]["ox"], json!(7));
    assert_eq!(rows[1]["o"], json!({"x": 0}));

    let plan = ok(vec![
        code(0, &json("n: i64;")),
        code(
            1,
            "function f(n: i64): {x: i64, y: str, k: {v: str}} { return {x: n}; } o = f(n); oy = o.y; okv = o.k.v; gone = isNull(o.k);",
        ),
    ]);
    let rows = run(&plan, &[r#"{"n":7}"#]);
    assert_eq!(rows[0]["o"], json!({"x": 7}));
    assert_eq!(cols(&rows, &["oy", "okv", "gone"]), rows![[null, null, true]]);

    for (body, want) in [
        (
            "function f(n: i64): {x: str} { return {x: n}; } o = f(1);",
            "`x` of the return of `f` is str, and",
        ),
        (
            "function f(n: i64): {k: {v: str}} { return {k: {v: n}}; } o = f(1);",
            "`k.v` of the return of `f` is str, and",
        ),
    ] {
        let e = err(vec![code(0, body)]);
        assert!(e.contains(want), "{body}\n  expected `{want}`, got: {e}");
    }
}

/// `as i64` takes a whole number anywhere in the `i64` range, and text however it spells one: a decimal tail, an
/// exponent, or both. A fraction is refused, and so is a number beyond the range.
#[test]
fn a_whole_float_in_the_i64_range_converts_to_i64_by_as() {
    let plan = ok(vec![
        code(0, &json("s: str;")),
        code(1, "big = 1e18 as i64; n = s as i64;"),
    ]);
    let docs = [
        r#"{"s":"123.0"}"#,
        r#"{"s":"-9223372036854775808.00"}"#,
        r#"{"s":"1.50e1"}"#,
        r#"{"s":"2e3"}"#,
        r#"{"s":"9223372036854775808"}"#,
        r#"{"s":"2.5"}"#,
        r#"{"s":"-2.5"}"#,
        r#"{"s":"1e400"}"#,
    ];
    let rows = run(&plan, &docs);
    assert_eq!(
        cols(&rows, &["big", "n"]),
        rows![
            [1000000000000000000i64, 123],
            [1000000000000000000i64, (-9223372036854775808i64)],
            [1000000000000000000i64, 15],
            [1000000000000000000i64, 2000],
            [1000000000000000000i64, null],
            [1000000000000000000i64, null],
            [1000000000000000000i64, null],
            [1000000000000000000i64, null]
        ]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    assert_eq!(errors.error_rows(), vec![4, 5, 6, 7], "{:?}", errors.entries());
    let e = err(vec![code(0, "n: number;")]);
    assert!(e.contains("unknown type `number`"), "{e}");
}

/// `as` to an object type converts an object's variant leaves, each by its type, and the typed assignment takes
/// the converted object.
#[test]
fn a_conversion_to_an_object_type_converts_each_variant_leaf() {
    let plan = ok(vec![
        pairs(),
        build(1, "m"),
        code(
            2,
            "q = {a: m.p, k: {v: m.p}}; q: {a: i64, k: {v: str}} = q as {a: i64, k: {v: str}}; out = q.a + 1; kv = q.k.v;",
        ),
    ]);
    let doc = pairs_doc(&[("p", json!("2"))], json!({}));
    let rows = run(&plan, &[&doc]);
    assert_eq!(cols(&rows, &["out", "kv"]), rows![[3, "2"]]);
    let e = err(vec![code(0, "q = {a: 1}; q: i64;")]);
    assert!(e.contains("`q` is i64, and `q` is {a: i64}"), "{e}");
}

/// An object written over an object replaces it, type and all (O.3-O.7). A variant is no object, so it converts to
/// the type held; a variant that does not fit leaves the object null on that row, and the exception is recorded.
#[test]
fn an_object_keeps_its_type_and_as_converts_a_value() {
    let pairs = r#"let pairs = [{key: "a", value: "5"}, {key: "z", value: "y"}];"#;
    let plan = ok(vec![
        code(0, JSON),
        code(
            1,
            &format!(r#"o = {{a: 1}}; o = {{b: "x"}}; {pairs} p = {{a: 1}}; p := fromEntries(pairs);"#),
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &["{}"]), &["o", "p"]),
        rows![[{"b": "x"}, {"a": "5", "z": "y"}]]
    );
    let plan = ok(vec![
        code(0, JSON),
        code(
            1,
            &format!(
                "o = {{a: 1}}; o = $.user as {{a: i64}}; {pairs} p = {{a: 1}}; p = fromEntries(pairs) as {{a: i64}};"
            ),
        ),
    ]);
    let docs = [r#"{"user": {"a": 7}}"#, r#"{"user": 7}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["o", "p"]),
        rows![[{"a": 7}, {"a": 5, "z": "y"}], [null, {"a": 5, "z": "y"}]]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    let refused: Vec<(u32, String)> = errors
        .entries()
        .iter()
        .map(|a| (a.row, a.message(&plan.slot_names())))
        .collect();
    assert_eq!(
        refused,
        [(
            1,
            "user is 7, which could not convert to {a: i64, ...} in o".to_string()
        )]
    );
}

/// A null condition reads false in a `while`, an arrow filter, a route, a delivery and a capture, as it does in an
/// `if`: the one helper decides for every site.
#[test]
fn a_null_condition_reads_false_everywhere() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "let i = 0; while (null) { i = i + 1; } trips = i; kept = xs.filter(x => null);",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"xs":[1,2]}"#]), &["trips", "kept"]),
        rows![[0, []]]
    );
}

/// A duration reads from its own text: the microsecond count `toString` writes is what a typed assignment, from text
/// or from a variant, and `parseDuration` read back. Text that is no count refuses under a typed assignment and is
/// null from the explicit conversion.
#[test]
fn a_duration_reads_its_own_text() {
    let plan = ok(vec![
        code(0, &json("s: str; pairs: array<{key: str, value: str}>;")),
        build(1, "m"),
        code(
            2,
            "d: duration = s as duration; back = toString(d); p = parseDuration(s); same = p == d;
             w = m.w; w: duration = w as duration; secs = countIn(w, \"s\");",
        ),
    ]);
    let docs = [
        pairs_doc(&[("w", json!("1500000"))], json!({"s": "90000000"})),
        pairs_doc(&[("w", json!("2.5e6"))], json!({"s": "soon"})),
        pairs_doc(
            &[("w", json!("-9.223372036854776e18"))],
            json!({"s": "-9.223372036854776e18"}),
        ),
        pairs_doc(&[("w", json!(""))], json!({"s": " "})),
    ];
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let rows = run(&plan, &docs);
    // A blank under a duration is nothing: null, and no failure.
    assert_eq!(
        cols(&rows, &["back", "same", "secs"]),
        rows![
            ["90000000", true, 1.5],
            [null, true, 2.5],
            ["-9223372036854775808", true, (-9223372036854.776)],
            [null, true, null]
        ]
    );
    let errors = run_scoped_on(&plan, &docs, None);
    assert_eq!(errors.error_rows(), vec![1], "{:?}", errors.entries());
}

/// An open conversion of a variant keeps what it does not name, as an open declaration at the parser does, and a blend
/// of two such objects keeps each row's own.
#[test]
fn an_open_conversion_of_a_variant_keeps_the_keys_it_does_not_name() {
    let plan = ok(vec![
        code(0, &json("flag: bool; pairs: array<{key: str, value: str}>;")),
        build(1, "o"),
        code(2, "q: {a: i64, ...} = o as {a: i64, ...}; p = flag ? q : {a: 0};"),
    ]);
    let docs = [
        pairs_doc(&[("a", json!("5")), ("b", json!("1"))], json!({"flag": true})),
        pairs_doc(&[("a", json!("1"))], json!({"flag": false})),
    ];
    let rows = run(&plan, &[&docs[0], &docs[1]]);
    assert_eq!(rows[0]["q"], json!({"a": 5, "b": "1"}));
    assert_eq!(rows[0]["p"], json!({"a": 5, "b": "1"}));
    assert_eq!(rows[1]["p"], json!({"a": 0}));
}

/// A declaration over a variant, `q: {name: str} = q` or `q: {name: str};`, gives the keys it names a type and keeps
/// each other key, and so does an `as`.
#[test]
fn a_declaration_over_a_variant_keeps_the_keys_it_does_not_name() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, "q = $.user; q: {name: str} = q; c = $.user as {name: str};"),
    ]);
    let docs = [r#"{"user": {"name": "ann", "age": 5}}"#, r#"{"user": {"name": "bo"}}"#];
    let rows = run(&plan, &docs);
    assert_eq!(rows[0]["q"], json!({"name": "ann", "age": 5}), "{rows:?}");
    assert_eq!(rows[0]["c"], json!({"name": "ann", "age": 5}), "{rows:?}");
    assert_eq!(rows[1]["q"], json!({"name": "bo"}), "{rows:?}");
    let errors = run_scoped_on(&plan, &docs, None);
    assert!(errors.entries().is_empty(), "{:?}", errors.entries());
    let bare = ok(vec![code(0, JSON), code(1, "q = $.user; q: {name: str};")]);
    assert_eq!(run(&bare, &docs)[0]["q"], rows[0]["q"]);
}

/// A declaration of an object type over a variant converts it: a value that does not fit, a leaf's, a nested
/// object's or the whole value's, is a refused conversion, an error, and that value is null.
#[test]
fn a_variant_that_does_not_fit_its_declaration_is_a_refused_conversion() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, "q = $.v; q: {a: i64, b: {c: i64}} = q as {a: i64, b: {c: i64}};"),
    ]);
    let docs = [
        r#"{"v": {"a": "x"}}"#,
        r#"{"v": {"b": 5}}"#,
        r#"{"v": 5}"#,
        r#"{"v": null}"#,
        r#"{"v": {"a": 1, "b": {"c": 2}}}"#,
    ];
    let rows = run(&plan, &docs);
    assert_eq!(rows[4]["q"], json!({"a": 1, "b": {"c": 2}}), "{rows:?}");
    let errors = run_scoped_on(&plan, &docs, None);
    let mut failed: Vec<u32> = errors.entries().iter().map(|a| a.row).collect();
    failed.sort();
    assert_eq!(failed, [0, 1, 2], "{:?}", errors.entries());
    assert!(
        errors
            .entries()
            .iter()
            .all(|a| matches!(a.kind, ExceptionKind::CoercionRefused { .. })),
        "{:?}",
        errors.entries()
    );
}

/// A conversion to an object type fills each field the type names from a key of the value's unclaimed fields, by a
/// declaration or by `as`, and keeps the other keys as its unclaimed fields. A value whose keys the compiler knows
/// keeps the keys the type does not name, with their types.
#[test]
fn a_conversion_to_an_object_type_takes_its_fields_from_the_unclaimed_keys() {
    let doc = r#"{"pairs":[{"key":"a","value":"x"},{"key":"z","value":"y"}]}"#;
    let plan = |body: &str| {
        ok(vec![
            code(0, &json("pairs: array<{key: str, value: str}>;")),
            code(1, body),
        ])
    };
    let silent = |plan: &Plan| {
        let errors = run_scoped_on(plan, &[doc], None);
        assert!(errors.entries().is_empty(), "{:?}", errors.entries());
    };

    let open = plan("o: {a: str, ...} = fromEntries(pairs); out = o.a;");
    let rows = run(&open, &[doc]);
    assert_eq!(rows[0]["o"], json!({"a": "x", "z": "y"}), "{rows:?}");
    assert_eq!(rows[0]["out"], json!("x"), "{rows:?}");

    let converted = plan("o = fromEntries(pairs) as {a: str}; out = o.a;");
    let rows = run(&converted, &[doc]);
    assert_eq!(rows[0]["o"], json!({"a": "x", "z": "y"}), "{rows:?}");
    assert_eq!(rows[0]["out"], json!("x"), "{rows:?}");
    silent(&converted);

    let known = plan("y = {b: 1, c: 2}; w: {b: i64} = y as {b: i64}; n = w.c + 1;");
    let rows = run(&known, &[doc]);
    assert_eq!(rows[0]["w"], json!({"b": 1, "c": 2}), "{rows:?}");
    assert_eq!(rows[0]["n"], json!(3), "{rows:?}");
    silent(&known);
}

/// A declared path's head is written as the record holds it: an object keeps the keys the path does not name. The
/// head is a declared object, so where the record's value there is no object, the head is null on that row.
#[test]
fn a_declared_paths_head_is_written_as_the_record_holds_it() {
    let plan = ok(vec![code(0, &json("o: {a: i64, ...};"))]);
    let rows = run(&plan, &[r#"{"o":5}"#, r#"{"o":{"a":1,"b":2}}"#, r#"{"o":{"a":1}}"#]);
    assert_eq!(cols(&rows, &["o"]), rows![[null], [{"a": 1, "b": 2}], [{"a": 1}]]);
}

/// A copy shares its source's slot until a loop assigns one of them: the loop's value lands in a slot of its own, so
/// the copy keeps the value from before the loop.
#[test]
fn a_copy_keeps_its_value_when_a_loop_assigns_the_source() {
    let plan = ok(vec![
        code(0, &json("pos: i64; xs: array<i64>;")),
        code(
            1,
            "start = pos; while (pos < 3) { pos = pos + 1; } delta = pos - start;",
        ),
        code(
            2,
            "first = pos; let n = 0; for (let x of xs) { n = n + 1; pos = pos + x * n; } grown = pos - first;",
        ),
    ]);
    let rows = run(&plan, &[r#"{"pos":0,"xs":[1,2]}"#]);
    assert_eq!(
        cols(&rows, &["start", "delta", "first", "grown", "pos"]),
        rows![[0, 3, 3, 5, 8]]
    );
}

/// A copy of the array an unroll takes apart is its own field: every row the unroll makes keeps it whole.
#[test]
fn a_copy_of_an_unrolled_array_stays_whole() {
    let plan = ok(vec![
        code(0, &json("items: array<i64>;")),
        code(1, "copy = items;"),
        code(2, "unroll(items, true);"),
    ]);
    let rows = run(&plan, &[r#"{"items":[1,2]}"#]);
    assert_eq!(cols(&rows, &["items", "copy"]), rows![[1, [1, 2]], [2, [1, 2]]]);
}

/// A field named like a `let` is a parent field like any other: an unroll that keeps parent fields keeps it on every
/// row.
#[test]
fn a_field_a_let_hides_survives_an_unroll() {
    let plan = ok(vec![
        code(0, "y = 7; a = [1, 2];"),
        code(1, "let y = 0; unroll(a, true);"),
    ]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(cols(&rows, &["a", "y"]), rows![[1, 7], [2, 7]]);
}

/// An unroll that keeps no parent field takes a field named like a `let` out of the record, as it takes the rest:
/// a later step may bind the name at another type, and reading it is refused as not a field.
#[test]
fn an_unroll_releases_a_field_a_let_hides() {
    let made = code(0, "y = 7; z = 8; a = [1, 2];");
    let unroll = code(1, "let y = 0; unroll(a, false);");
    let plan = ok(vec![made.clone(), unroll.clone()]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(cols(&rows, &["a", "y", "z"]), rows![[1, null, null], [2, null, null]]);
    let plan = ok(vec![made.clone(), unroll.clone(), code(2, r#"y = "s";"#)]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["y"]), rows![["s"], ["s"]]);
    let e = err(vec![made, unroll, code(2, "r = y;")]);
    assert!(e.contains("not a field"), "{e}");
}

/// An unroll that keeps no parent field takes each one out of the record, the object over the unrolled field too: a
/// later step may bind the name at another type and cannot read it.
#[test]
fn an_unroll_without_parent_fields_unbinds_them() {
    let made = code(0, r#"region = "us"; o = {arr: [1, 2], b: 1};"#);
    let plan = ok(vec![
        made.clone(),
        code(1, "unroll(o.arr, false);"),
        code(2, "region = 5; n = o.arr;"),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["region", "n"]), rows![[5, 1], [5, 2]]);
    for read in ["r = region;", "r = o.b;"] {
        let e = err(vec![made.clone(), code(1, "unroll(o.arr, false);"), code(2, read)]);
        assert!(e.contains("not a field"), "{read}: {e}");
    }
    ok(vec![
        made,
        code(1, "unroll(o.arr, true);"),
        code(2, "r: str = region; b: i64 = o.b;"),
    ]);
}

/// `$ = …` replaces the record, a field named like a `let` included, on the rows it runs on.
#[test]
fn replacing_the_record_drops_a_field_a_let_hides() {
    for (step, want) in [
        ("let y = 0; $ = {z: 1};", rows![[null, 1], [null, 1]]),
        ("let y = 0; $ := json(_raw);", rows![[null, 1], [null, 1]]),
        ("if (c) { let y = 0; $ = {z: 1}; }", rows![[null, 1], [7, 1]]),
    ] {
        let plan = ok(vec![
            code(0, &format!("{JSON} c: bool = $.c as bool; y = 7;")),
            code(1, step),
        ]);
        let rows = run(&plan, &[r#"{"c": true, "z": 1}"#, r#"{"c": false, "z": 1}"#]);
        assert_eq!(cols(&rows, &["y", "z"]), want, "{step}");
    }
}

/// A local is the step's own, not a parent field: it keeps its value on every row an unroll makes, as does a copy of
/// it.
#[test]
fn a_local_keeps_its_value_across_an_unroll() {
    let plan = ok(vec![
        code(0, "y = 7; a = [1, 2];"),
        code(
            1,
            "let g = 5; let o = {k: y}; let y = y; unroll(a, false); w = g; v = o.k; u = y;",
        ),
    ]);
    let rows = run(&plan, &["{}"]);
    assert_eq!(
        cols(&rows, &["a", "w", "v", "u", "y"]),
        rows![[1, 5, 7, 7, null], [2, 5, 7, 7, null]]
    );
}

/// A guarded write that would turn an object under its target into a value is refused: the object keeps its type.
#[test]
fn a_guarded_write_that_changes_a_nested_shape_is_refused() {
    let e = err(vec![
        code(0, &json("flag: bool;")),
        code(1, "a = {b: {c: 1}}; if (flag) { a = {b: 2}; }"),
    ]);
    assert!(
        e.contains("`a.b` is {c: i64}, and `{b: 2}` makes it i64; to change the type of `a.b`, write `a := {b: 2}`"),
        "{e}"
    );
}

/// A write two loops deep under a record's key keeps the rest of that key, as one outside any loop does.
#[test]
fn a_write_in_a_nested_loop_keeps_the_rest_of_the_records_key() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; ys: array<i64>;")),
        code(
            1,
            "o.k: i64 = null; for (let x of xs) { for (let y of ys) { o.k = x + y; } }",
        ),
    ]);
    let rows = run(&plan, &[r#"{"xs":[1,2],"ys":[10],"o":{"z":1}}"#]);
    assert_eq!(rows[0]["o"], json!({"k": 12, "z": 1}));
}

/// An empty object claims its name: the record's key of that name is gone, and an object that holds nothing is not
/// written.
#[test]
fn an_empty_object_claims_its_name() {
    let plan = ok(vec![code(0, JSON), code(1, "a = {};")]);
    let rows = run(&plan, &[r#"{"a":{"x":1}}"#]);
    assert_eq!(fields(&rows[0]), json!({}));
}

/// An object no field of which holds a value is null wherever it is read: a field declared a variant or left
/// undeclared, a member, and an element of an array. One that holds a value at any depth, or an empty array, is not.
#[test]
fn an_object_with_no_value_in_it_is_null_wherever_it_is_read() {
    let objects = [
        (r#"{}"#, true),
        (r#"{"k":null}"#, true),
        (r#"{"k":{"j":{}}}"#, true),
        (r#"{"k":{"j":0}}"#, false),
        (r#"{"k":[]}"#, false),
        ("null", true),
        ("[]", false),
        ("\"\"", false),
    ];
    for (place, record) in [
        ("v", "{\"v\":@}"),
        ("v.in", "{\"v\":{\"in\":@,\"z\":1}}"),
        ("v[1]", "{\"v\":[1,@]}"),
    ] {
        for declared in ["", "v: variant;"] {
            let plan = ok(vec![code(
                0,
                &format!(
                    "{declared} {JSON} none = isNull({place}); eq = {place} == null; ne = {place} != null;
                     other = isNull({place} ?? \"other\") ? \"null\" : \"value\"; took = ({place} ?? \"other\") as str;"
                ),
            )]);
            let texts: Vec<String> = objects.iter().map(|(o, _)| record.replace('@', o)).collect();
            let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            for ((object, null), row) in objects.iter().zip(run(&plan, &texts)) {
                let what = format!("{declared} {place} of {object}: {row}");
                assert_eq!(row["none"], *null, "{what}");
                assert_eq!(row["eq"], *null, "{what}");
                assert_eq!(row["ne"], !null, "{what}");
                assert_eq!(row["other"], "value", "{what}");
                assert_eq!(row["took"] == "other", *null, "{what}");
            }
        }
    }
}

/// An object whose only field is an empty object in a variant has no value, so it converts to null, not to an array of
/// one.
#[test]
fn an_object_with_no_value_in_it_converts_to_no_array() {
    let plan = ok(vec![code(
        0,
        &format!("{JSON} o = v[0] as {{a: i64, ...}}; none = isNull(o); list = isNull(o as array<{{a: i64, ...}}>);"),
    )]);
    let rows = run(&plan, &[r#"{"v":[{"z":{}}]}"#, r#"{"v":[{"z":{"y":0}}]}"#]);
    for (row, null) in rows.iter().zip([true, false]) {
        assert_eq!(row["none"], null, "{row}");
        assert_eq!(row["list"], null, "{row}");
    }
}

/// `keys` and `entries` leave out a field whose value is an object with no value in it, whether the type names the field
/// or not.
#[test]
fn keys_and_entries_leave_out_an_object_with_no_value_in_it() {
    for ty in [
        "{f: variant, g: variant}",
        "{...}",
        "{f: {k: variant}, g: {k: variant}}",
    ] {
        let plan = ok(vec![code(
            0,
            &format!("{JSON} o = v[0] as {ty}; k = o.keys(); e = o.entries();"),
        )]);
        let docs = [
            r#"{"v":[{"f":{},"g":{"k":1}}]}"#,
            r#"{"v":[{"f":{"k":{}},"g":{"k":1}}]}"#,
            r#"{"v":[{"f":{"k":0},"g":{"k":1}}]}"#,
            r#"{"v":[{"f":{}}]}"#,
        ];
        let rows = run(&plan, &docs);
        let g = json!({"key": "g", "value": {"k": 1}});
        for row in &rows[..2] {
            assert_eq!(row["k"], json!(["g"]), "{ty}: {row}");
            assert_eq!(row["e"], json!([g]), "{ty}: {row}");
        }
        assert_eq!(rows[2]["k"], json!(["f", "g"]), "{ty}: {}", rows[2]);
        assert_eq!(
            rows[2]["e"],
            json!([{"key": "f", "value": {"k": 0}}, g]),
            "{ty}: {}",
            rows[2]
        );
        assert_eq!(rows[3]["k"], json!([]), "{ty}: {}", rows[3]);
        assert_eq!(rows[3]["e"], json!([]), "{ty}: {}", rows[3]);
    }
}

/// A spread of an object lays its unclaimed keys over the fields before it, as it lays its leaves.
#[test]
fn a_spread_lays_an_objects_unclaimed_keys_over_the_fields_before_it() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, r#"user.id = 5; t = {name: "anonymous", ...user};"#),
    ]);
    let rows = run(&plan, &[r#"{"user":{"name":"ann"}}"#]);
    assert_eq!(rows[0]["t"], json!({"name": "ann", "id": 5}));
}

/// A second parse lays only the keys it found: a key an earlier parse laid, and a later step moved or replaced, stays
/// moved or replaced, at the record's top and in an object.
#[test]
fn a_second_parse_lays_only_the_keys_it_found() {
    let plan = ok(vec![
        code(0, &json("body: str;")),
        code(1, r#"x.a = 1; http = {verb: "GET"};"#),
        code(2, "move(x, y);"),
        code(3, "Object.assign($, json(body));"),
    ]);
    let rows = run(
        &plan,
        &[r#"{"x":{"z":1},"http":{"method":"GET","path":"/"},"body":"{\"k\":2}"}"#],
    );
    let mut row = fields(&rows[0]);
    row.as_object_mut().unwrap().remove("body");
    assert_eq!(row, json!({"y": {"a": 1, "z": 1}, "http": {"verb": "GET"}, "k": 2}));
}

/// A rename of a field takes the record's own key of that name with it: the value the record had there stays gone.
#[test]
fn a_renamed_claim_keeps_the_records_key_gone() {
    let plan = ok(vec![code(0, JSON), code(1, "x = 1;"), code(2, "move(x, y);")]);
    let rows = run(&plan, &[r#"{"x":5,"k":1}"#]);
    assert_eq!(fields(&rows[0]), json!({"y": 1, "k": 1}));
}

/// An object whose only key a rename took away is null.
#[test]
fn an_object_left_with_only_a_key_a_rename_took_away_is_null() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, "user.id = 1;"),
        code(2, "move(user.id, uid);"),
        code(3, "gone = isNull(user);"),
    ]);
    let rows = run(&plan, &[r#"{"user":{"id":5}}"#, r#"{"user":{"id":6,"name":"bo"}}"#]);
    assert_eq!(rows[0]["gone"], json!(true));
    assert_eq!(rows[1]["gone"], json!(false));
}

/// A copy of an object a rename took a key out of carries the removal and emits nothing (rule 3); a spread of it
/// lays the object's other keys and not that one (rule 3).
#[test]
fn a_copy_and_a_spread_leave_out_a_key_a_rename_took_away() {
    let plan = ok(vec![
        code(0, JSON),
        code(1, "user.id = 1;"),
        code(2, "move(user.id, uid);"),
        code(3, "c = user;"),
        code(4, "s = {...user, extra: 2}; t = {id: 0, ...user};"),
    ]);
    assert!(
        plan.instrs.iter().all(|i| i.function != FunctionId::new(3)),
        "the copy emits nothing"
    );
    let rows = run(&plan, &[r#"{"user":{"id":5,"name":"ann"}}"#]);
    assert_eq!(
        fields(&rows[0]),
        json!({
            "user": {"name": "ann"},
            "uid": 1,
            "c": {"name": "ann"},
            "s": {"name": "ann", "extra": 2},
            "t": {"id": 0, "name": "ann"},
        })
    );
}

/// A guarded write over an object a rename took a key out of keeps that key gone on the rows the guard leaves alone.
#[test]
fn a_guarded_write_keeps_a_key_a_rename_took_away_gone() {
    let plan = ok(vec![
        code(0, &json("flag: bool;")),
        code(1, "user.id = 1;"),
        code(2, "move(user.id, uid);"),
        code(3, "if (flag) { user = {...user, extra: 2}; }"),
    ]);
    let rows = run(
        &plan,
        &[
            r#"{"flag":false,"user":{"id":5,"name":"ann"}}"#,
            r#"{"flag":true,"user":{"id":6,"name":"bo"}}"#,
        ],
    );
    assert_eq!(rows[0]["user"], json!({"name": "ann"}));
    assert_eq!(rows[1]["user"], json!({"name": "bo", "extra": 2}));
}

/// A later parse that finds the key again writes it: the removal covers only what the record held before (rule 3).
#[test]
fn a_later_parse_writes_a_key_a_rename_took_away() {
    let plan = ok(vec![
        code(0, &json("body: str;")),
        code(1, "x = 1;"),
        code(2, "move(x, y);"),
        code(3, "Object.assign($, json(body));"),
    ]);
    let rows = run(&plan, &[r#"{"x":5,"body":"{\"x\":7}","k":1}"#]);
    let mut row = fields(&rows[0]);
    row.as_object_mut().unwrap().remove("body");
    assert_eq!(row, json!({"y": 1, "x": 7, "k": 1}));
}

/// An object with a variant leaf is an object: a ternary of two gives an object, and a write under it keeps the rest
/// of it.
#[test]
fn an_object_with_a_variant_leaf_stays_an_object() {
    let plan = ok(vec![
        code(0, &json("flag: bool; pairs: array<{key: str, value: i64}>;")),
        build(1, "m"),
        code(2, "x = {a: m, b: 1}; z = {a: m, b: 2}; y = flag ? x : z; y.k = 3;"),
    ]);
    let rows = run(
        &plan,
        &[
            &pairs_doc(&[("p", json!(7))], json!({"flag": true})),
            &pairs_doc(&[("q", json!(8))], json!({"flag": false})),
        ],
    );
    assert_eq!(rows[0]["y"], json!({"a": {"p": 7}, "b": 1, "k": 3}));
    assert_eq!(rows[1]["y"], json!({"a": {"q": 8}, "b": 2, "k": 3}));
}

/// A rename of a declared object's leaf moves the leaf, as a read of it finds it: the object keeps the rest.
#[test]
fn a_rename_of_a_declared_objects_leaf_moves_it() {
    let plan = ok(vec![
        code(0, &json("o: {a: i64, c: i64, ...};")),
        code(1, "move(o.a, b);"),
    ]);
    let rows = run(&plan, &[r#"{"o":{"a":1,"c":2,"z":3}}"#]);
    assert_eq!(fields(&rows[0]), json!({"b": 1, "o": {"c": 2, "z": 3}}));
}

/// A leaf a later spread lays over an earlier spread's unclaimed fields falls back to the key there, where the leaf
/// holds nothing (rule 3).
#[test]
fn a_spreads_leaf_falls_back_to_an_earlier_spreads_unclaimed_key() {
    let plan = ok(vec![
        code(0, &json("a: {z: i64, ...}; b: {z: i64, ...}; kk: i64;")),
        code(1, "o.k = kk; y = {...a, ...o}; w = {...a, ...b, ...o};"),
    ]);
    let doc = json!({"a": {"z": 0, "k": 1}, "b": {"z": 3, "k": 2}});
    let mut with_kk = doc.clone();
    with_kk["kk"] = json!(5);
    let rows = run(&plan, &[&doc.to_string(), &with_kk.to_string()]);
    assert_eq!(rows[0]["y"], json!({"z": 0, "k": 1}));
    assert_eq!(rows[0]["w"], json!({"z": 3, "k": 2}), "the later spread's key wins");
    assert_eq!(rows[1]["y"], json!({"z": 0, "k": 5}));
}

/// An object a spread in a literal makes under a key keeps what an earlier spread's unclaimed fields hold there, as a
/// write under the key in an assignment does (rule 3). A quoted key holding a dot is one key beside it.
#[test]
fn a_literal_keeps_the_rest_of_an_earlier_spreads_unclaimed_key() {
    let plan = ok(vec![
        code(0, &json("a: {z: i64, ...}; kk: i64;")),
        code(
            1,
            r#"o.k.z = kk; y = {...a, ...o}; p = {...a, "k.c": 2}; q = {...a}; q.k.c = 2;"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"a":{"z":0,"k":{"z":1,"w":2}}}"#]);
    assert_eq!(rows[0]["y"], json!({"z": 0, "k": {"z": 1, "w": 2}}));
    assert_eq!(rows[0]["p"], json!({"z": 0, "k": {"z": 1, "w": 2}, "k.c": 2}));
    assert_eq!(rows[0]["q"], json!({"z": 0, "k": {"z": 1, "w": 2, "c": 2}}));
}

/// An object literal is one object wherever it is written: as a value, it lays down what it does bound to a name. An
/// object's unclaimed keys lay over the fields before it, and a later leaf falls back to an earlier spread's unclaimed
/// key where it holds nothing.
#[test]
fn an_object_literal_as_a_value_lays_down_what_it_does_bound_to_a_name() {
    let plan = ok(vec![
        code(0, JSON),
        code(
            1,
            r#"user.id = 5; p: {name: str} = {name: null};
               t = {name: "anonymous", ...user}; vt = at([{name: "anonymous", ...user}], 0);
               u = {...user, ...p}; vu = at([{...user, ...p}], 0);"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"user":{"name":"ann"}}"#, r#"{"user":{}}"#]);
    assert_eq!(rows[0]["t"], json!({"name": "ann", "id": 5}));
    assert_eq!(rows[0]["u"], json!({"name": "ann", "id": 5}));
    assert_eq!(rows[1]["t"], json!({"name": "anonymous", "id": 5}));
    assert_eq!(rows[1]["u"], json!({"id": 5}));
    for row in &rows {
        assert_eq!(row["vt"], row["t"], "{row}");
        assert_eq!(row["vu"], row["u"], "{row}");
    }
}

/// A path under a variant is typed by converting the variant to an open object holding it, at any depth: by a
/// declaration of the path, or by `q: {a: str, ...} = q`.
#[test]
fn a_path_under_a_variant_is_converted_not_declared() {
    let docs = [
        r#"{"user": {"name": "ann", "age": 5, "a": {"b": "7", "c": 1}}}"#,
        r#"{"user": {"name": 7}}"#,
        r#"{"user": 3}"#,
    ];
    for (path, ty, conversion) in [
        ("q.name", "str", "q: {name: str, ...} = q"),
        ("q.a.b", "i64", "q: {a: {b: i64, ...}, ...} = q"),
    ] {
        for typed in [format!("{path}: {ty}"), conversion.to_string()] {
            let rows = run(
                &ok(vec![
                    code(0, JSON),
                    code(1, &format!("q = $.user; {typed}; n = {path};")),
                ]),
                &docs,
            );
            assert!(
                rows[0]["n"] == json!("ann") || rows[0]["n"] == json!(7),
                "{typed}: {rows:?}"
            );
        }
    }
}

/// A declared object type names the keys it gives a type, and an object with other keys passes it with all of them: a
/// literal that spreads an open object, a choice, and an argument.
#[test]
fn a_declared_object_type_takes_an_object_with_other_keys() {
    for body in [
        "function f(): {a: str} { return {...o}; } out = f();",
        "function f(c: bool): {a: str} { return c ? {...o} : {a: \"x\"}; } out = f(true);",
        "function f(): {a: str} { return null ?? {...o}; } out = f();",
        "function f(p: {a: str}): {a: str} { return p; } out = f(o);",
        "function f(): {a: str, ...} { let r = {a: \"y\", b: 2}; return r; } out = f();",
    ] {
        let plan = ok(vec![code(0, &json("o: {a: str, ...};")), code(1, body)]);
        let rows = run(&plan, &[r#"{"o":{"a":"y","b":2}}"#]);
        assert_eq!(rows[0]["out"], json!({"a": "y", "b": 2}), "{body}: {rows:?}");
    }
}

/// A variant holds a value of any type, a time, a span and bytes among them, exactly: written by a key only the row
/// knows, read by one, listed by `entries` and converted back, each is the value it was.
#[test]
fn a_variant_holds_a_time_a_span_and_bytes_exactly() {
    let plan = ok(vec![
        pairs(),
        code(
            1,
            r#"
            let held: {...} = {};
            let kd = "d"; let kt = "t";
            held[kd] = duration(1500, "us");
            held[kt] = parseTime("2024-01-02T03:04:05.123456Z");
            d = held.d; d: duration = d as duration;
            t = held.t; t: datetime = t as datetime;
            late = t + d;
            whole = held;
            o: {...} = {};
            o.s = duration(2, "ms");
            s = o[kd == "d" ? "s" : "x"]; s: duration = s as duration;
            e = entries(o);
            spans: {...} = null;
            for (let p of pairs) { spans[p.key] = duration(1, "s"); }
            "#,
        ),
    ]);
    let doc = pairs_doc(&[("a", json!("1"))], json!({}));
    let rows = run(&plan, &[&doc]);
    let row = &rows[0];
    assert_eq!(row["d"], json!(1500), "{row}");
    assert_eq!(row["t"], json!("2024-01-02T03:04:05.123456Z"), "{row}");
    assert_eq!(row["late"], json!("2024-01-02T03:04:05.124956Z"), "{row}");
    assert_eq!(
        row["whole"],
        json!({"d": 1500, "t": "2024-01-02T03:04:05.123456Z"}),
        "{row}"
    );
    assert_eq!(row["s"], json!(2000), "{row}");
    assert_eq!(row["e"], json!([{"key": "s", "value": 2000}]), "{row}");
    assert_eq!(row["spans"], json!({"a": 1000000}), "{row}");
    assert!(row.get("error").is_none(), "{row}");

    // Bytes that are no text are still bytes.
    let plan = ok(vec![code(
        0,
        r#"let held: {...} = {}; let k = "b"; held[k] = _raw; b = held.b; b: bytes = b as bytes;"#,
    )]);
    let mut env = Env::new();
    let mut batch = Batch::new(&plan.slot_layout, 1, 0);
    let mut raw = smeltr::core::column::StrBuilder::new(&mut env.pool, smeltr::core::column::VarType::Bytes, 1);
    raw.reserve(&mut env.pool, 2);
    raw.push(b"a\xE9");
    batch.put(smeltr::core::batch::SLOT_RAW, raw.finish(), &mut env.pool);
    let rows = env.run_json(&plan, &mut batch);
    assert_eq!(rows[0]["b"], json!("Yek="), "bytes write as their base64: {}", rows[0]);
    assert!(rows[0].get("error").is_none(), "{}", rows[0]);
    batch.reclaim(&mut env.pool);
}

/// Bytes and text convert through base64, by `as` and by a parser's declared field alike: text that is not base64
/// refuses.
#[test]
fn bytes_and_text_convert_through_base64() {
    let plan = ok(vec![
        code(0, &json("raw: bytes; bad: bytes;")),
        code(
            1,
            r#"let b = "Y2Fm6Q==" as bytes; n = length(b); s = b as str; refused = "not base64!" as bytes;
               parsed = length(raw);"#,
        ),
    ]);
    let rows = run(&plan, &[r#"{"raw":"Y2Fm6Q==","bad":"caf\u00e9"}"#]);
    let row = &rows[0];
    assert_eq!(row["n"], json!(4), "{row}");
    assert_eq!(row["s"], json!("Y2Fm6Q=="), "{row}");
    assert_eq!(row["refused"], Value::Null, "{row}");
    assert_eq!(row["parsed"], json!(4), "{row}");
    assert_eq!(row["bad"], Value::Null, "{row}");
    let refusals = row["smeltr"]["exception"]["exceptions"].to_string();
    assert!(
        refusals.contains("to bytes in bad") && refusals.contains("to bytes in refused"),
        "{row}"
    );
}

/// A first write inside an `if` or a loop binds the name at the top level, null on a row no arm ran. Each path types its
/// own writes, and after the construct the name has the type they meet as.
#[test]
fn a_first_write_in_a_construct_binds_the_name_at_the_top_level() {
    let seed =
        r#"c = _raw == "T"; xs = c ? [1, 2] : [0].filter(x => c); pairs = [{key: "k", value: "v"}].filter(p => c);"#;
    let cases: &[(&str, &str, Value, Value)] = &[
        ("if (c) { x = 1; } else { x = \"1\"; }", "x", json!(1), json!("1")),
        ("if (c) { x = 1; }", "x", json!(1), json!(null)),
        ("if (c) { x = 1; } else { x = 2.5; }", "x", json!(1.0), json!(2.5)),
        ("if (c) { x = 1; } else { x = null; }", "x", json!(1), json!(null)),
        ("for (let v of xs) { x = v; }", "x", json!(2), json!(null)),
        ("if (c) { for (let v of xs) { x = v; } }", "x", json!(2), json!(null)),
        (
            "if (c) { if (xs[0] > 1) { x = \"big\"; } else { x = 3; } }",
            "x",
            json!(3),
            json!(null),
        ),
        ("if (c) { let t = 1; x = t; y = x + 1; }", "y", json!(2), json!(null)),
        ("if (c) { x = \"a\"; } x = x + \"b\";", "x", json!("ab"), json!(null)),
        (
            "if (c) { x.z = 1; } else { x.z = 2; }",
            "x",
            json!({"z": 1}),
            json!({"z": 2}),
        ),
        (
            "if (c) { x = {a: 1}; } else { x = {a: 2, b: \"x\"}; }",
            "x",
            json!({"a": 1}),
            json!({"a": 2, "b": "x"}),
        ),
        (
            "for (let p of pairs) { x[p.key] = p.value; }",
            "x",
            json!({"k": "v"}),
            json!(null),
        ),
        (
            "if (c) { x: variant = 1; } else { x = \"1\"; }",
            "x",
            json!(1),
            json!("1"),
        ),
        ("if (c) { x: str = \"1\"; } else { x = 1; }", "x", json!("1"), json!(1)),
        (
            "if (c) { x: str = \"1\"; } else { x: i64 = 1; }",
            "x",
            json!("1"),
            json!(1),
        ),
        ("x = 1; if (c) { x: str = \"a\"; }", "x", json!("a"), json!(1)),
        ("x = 1; if (c) { x := \"a\"; }", "x", json!("a"), json!(1)),
    ];
    for (body, name, on, off) in cases {
        let plan = ok(vec![code(0, seed), code(1, body)]);
        assert_eq!(
            cols(&run(&plan, &["T", "F"]), &[name]),
            vec![vec![on.clone()], vec![off.clone()]],
            "{body}"
        );
    }
    let plan = ok(vec![
        code(0, "c = _raw == \"T\";"),
        Step::If {
            id: FunctionId::new(3),
            cond: "c".into(),
            then: vec![code(1, "x = 1;")],
            else_: vec![code(2, "x = \"1\";")],
        },
    ]);
    assert_eq!(cols(&run(&plan, &["T", "F"]), &["x"]), rows![[1], ["1"]]);

    for (body, want) in [
        ("x = 1; if (c) { x = \"a\"; }", "is i64, and `\"a\"` is str"),
        ("if (c) { x = 1; x = \"a\"; }", "is i64, and `\"a\"` is str"),
        ("if (c) { x: str = \"1\"; x = 1; }", "is str, and `1` is i64"),
    ] {
        let e = err(vec![code(0, seed), code(1, body)]);
        assert!(e.contains(want), "{body}\n  got: {e}");
    }
}

/// Where the record may hold a key of the name, a first write inside an `if` or a loop declares the name a variant from
/// that key, before the construct: a row no write runs on keeps the key as it arrived.
#[test]
fn a_first_write_in_a_construct_of_a_key_the_record_may_hold_keeps_the_key() {
    for (body, skipped, kept) in [
        (
            "if (flag) { a.b.c = 5; }",
            r#"{"flag":false,"a":{"b":{"c":"9"}}}"#,
            json!({"a": {"b": {"c": "9"}}}),
        ),
        ("if (flag) { x = 5; }", r#"{"flag":false,"x":"3"}"#, json!({"x": "3"})),
        (
            "if (flag) { o = {key: 1}; }",
            r#"{"flag":false,"o":{"key":"2"}}"#,
            json!({"o": {"key": "2"}}),
        ),
        (
            "for (let e of arr) { x = e; }",
            r#"{"arr":[],"x":"4"}"#,
            json!({"x": "4"}),
        ),
        (
            "for (let e of arr) { for (let f of arr) { x = f; } }",
            r#"{"arr":[],"x":"4"}"#,
            json!({"x": "4"}),
        ),
        (
            "for (let e of arr) { o[\"k\"] = e; }",
            r#"{"arr":[],"o":{"k":"6"}}"#,
            json!({"o": {"k": "6"}}),
        ),
    ] {
        let plan = ok(vec![code(0, &json("flag: bool; arr: array<i64>;")), code(1, body)]);
        let row = &run(&plan, &[skipped])[0];
        for (k, v) in kept.as_object().unwrap() {
            assert_eq!(&row[k], v, "{body}\n  got: {row}");
        }
    }
}

/// An open object declared again with a field its unclaimed fields hold reads that field, as does a copy of it, and
/// the object keeps its keys.
#[test]
fn a_redeclared_open_object_reads_a_field_its_unclaimed_fields_held() {
    for redeclare in [
        "o: {a: i64, b: i64, ...} = o as {a: i64, b: i64, ...};",
        "o: {a: i64, b: i64, ...} = o;",
    ] {
        let plan = ok(vec![
            code(0, &json("o: {a: i64, ...};")),
            code(1, &format!("{redeclare} x = o.b; y = o; z = y.b;")),
        ]);
        let out = run(&plan, &[r#"{"o":{"a":1,"b":2,"c":3}}"#]);
        assert_eq!(out[0]["x"], 2, "{redeclare}");
        assert_eq!(out[0]["z"], 2, "{redeclare}");
        assert_eq!(out[0]["o"], json!({"a": 1, "b": 2, "c": 3}), "{redeclare}");
        assert_eq!(out[0]["y"], json!({"a": 1, "b": 2, "c": 3}), "{redeclare}");
    }
}

/// An index null on every row of a batch, as one read past every array's end is, gives no row a position, so every row's insert is null.
#[test]
fn an_insert_at_an_index_null_on_every_row_is_null() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(1, "gone = isNull(insert(xs, xs[7], 9));"),
    ]);
    let docs = [r#"{"xs":[1,2]}"#, r#"{"xs":[3]}"#];
    assert_eq!(cols(&run(&plan, &docs), &["gone"]), rows![[true], [true]]);
}

/// `null ?? xs` is still an array where neither side holds a value: a loop over it runs no times.
#[test]
fn a_loop_over_a_coalesce_null_on_every_row_runs_no_times() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>; ys: array<str>;")),
        code(1, "n = 0; for (let w of (null ?? ([ys])[xs[7]])) { n = n + 1; }"),
    ]);
    let docs = [r#"{"xs":[1],"ys":["a"]}"#, r#"{"xs":[2],"ys":["b","c"]}"#];
    assert_eq!(cols(&run(&plan, &docs), &["n"]), rows![[0], [0]]);
}

/// `s.toString()` is `toString(s)`: of a string, that string.
#[test]
fn to_string_of_a_string_is_that_string_however_written() {
    let plan = ok(vec![
        code(0, &json("s: str;")),
        code(1, "let l = s; a = toString(s); m = s.toString(); n = l.toString();"),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"s":"x"}"#]), &["a", "m", "n"]),
        rows![["x", "x", "x"]]
    );
}

/// `null ?? rhs` is `rhs`, whether or not `rhs` calls a function that expands to statements.
#[test]
fn null_coalesced_with_a_map_is_the_map() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "m = null ?? map(xs, (v) => v + 1); k = null ?? xs.filter((v) => v > 1);",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"xs":[1,2]}"#]), &["m", "k"]),
        rows![[[2, 3], [2]]]
    );
}

/// An array that is null on a row has no elements there, however the rows beside it hold theirs: every loop over it
/// runs no trip, and an unroll makes no row of it.
#[test]
fn a_null_array_has_no_elements_to_loop_over() {
    let plan = ok(vec![
        code(0, &json("bo: bool; xs: array<i64>; ys: array<str>;")),
        code(
            1,
            "let n = bo ? xs : (ys as array<i64>); \
             c = 0; for (let l of n) { c = c + 1; } \
             p: array<i64> = []; for (let l of n) { p = push(p, l); } \
             w = 0; for (let l of n) { if (l > 5) { break; } w = w + 1; }",
        ),
    ]);
    let docs = [r#"{"bo":false,"xs":[1]}"#, r#"{"bo":true,"xs":[1,2,3],"ys":["4"]}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["c", "p", "w"]),
        rows![[0, [], 0], [3, [1, 2, 3], 3]]
    );
    for (i, doc) in docs.iter().enumerate() {
        assert_eq!(run(&plan, &[doc]), run(&plan, &docs)[i..=i], "row {i} alone");
    }

    let plan = ok(vec![
        code(0, &json("bo: bool; xs: array<i64>; ys: array<str>;")),
        code(1, "a = bo ? xs : (ys as array<i64>); unroll(a, true);"),
    ]);
    assert_eq!(cols(&run(&plan, &docs), &["a"]), rows![[1], [2], [3]]);

    // `as` gives a value that is no array one element, a null one included, so the null array here has an element under
    // it.
    let plan = ok(vec![
        code(0, &json("y: str;")),
        code(1, "c = 0; for (let l of y as array<i64>) { c = c + 1; }"),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{}"#, r#"{"y":"4"}"#]), &["c"]), rows![[0], [1]]);
}

/// A write whose value fails in a `try` never happens: the name keeps what it held, as when the value goes through a
/// `let` first.
#[test]
fn a_write_that_fails_in_a_try_keeps_the_old_value() {
    let plan = ok(vec![
        code(0, &json("xs: array<i64>;")),
        code(
            1,
            "a = 1; try { a = xs[7]; } catch (e) {} \
             b = 2; try { let t: i64 = xs[7]; b = t; } catch (e) {} \
             o = {p: 3, q: 4}; try { o = {p: 5, q: xs[7] + 1}; } catch (e) {} \
             n = 0; for (let x of xs) { try { n = n + xs[x]; } catch (e) {} }",
        ),
    ]);
    let docs = [r#"{"xs":[1]}"#, r#"{"xs":[0,1,2,3,4,5,6,7]}"#];
    assert_eq!(
        cols(&run(&plan, &docs), &["a", "b", "o", "n"]),
        rows![[1, 2, {"p": 3, "q": 4}, 0], [7, 7, {"p": 5, "q": 8}, 28]]
    );
}

/// A function reads the names where it was written: a local where it is called, however named, is not one it sees.
#[test]
fn a_function_reads_the_names_where_it_was_written() {
    let plan = ok(vec![
        code(0, &json("a: i64; bo: bool;")),
        code(
            1,
            "function g() { a + 1 } let k = 10; function h() { k + a } \
             let f = () => a * 2; \
             if (bo) { let a = 100; let k = 1000; n = g(); m = h(); p = f(); }",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"a":1,"bo":true}"#]), &["n", "m", "p"]),
        rows![[2, 11, 2]]
    );

    // A data local of a name an arrow once held is data: a function's name there is not its.
    let plan = ok(vec![
        code(0, &json("x: i64;")),
        code(
            1,
            "function g() { x } if (false) { let f = () => 0; } \
             if (true) { let f = 100; let x = f; n = g(); }",
        ),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"x":7}"#]), &["n"]), rows![[7]]);

    // An argument is its value when the call is made, though the body writes the local it came from.
    let plan = ok(vec![code(1, "let a = 1; function g(p) { a = 5; p } n = g(a); m = a;")]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["n", "m"]), rows![[1, 5]]);

    // A `catch` variable is a local: a function called in its block reads the field of that name.
    let plan = ok(vec![
        code(0, &json("e: str; s: str;")),
        code(
            1,
            "function g() { e } let h = (x) => x; \
             try { n: i64 = parseInt(s); } catch (e) { m = g(); k = h(e.kind); }",
        ),
    ]);
    assert_eq!(
        cols(&run(&plan, &[r#"{"e":"field","s":"x"}"#]), &["m", "k"]),
        rows![["field", "CoercionRefused"]]
    );

    // Text in a name the user wrote is that name, whatever it looks like.
    let plan = ok(vec![
        code(0, &json("a__loc1_b: i64;")),
        code(
            1,
            "function g() { a__loc1_b } let a__loc1_b = 2; let ab = 3; n = g() + ab;",
        ),
    ]);
    assert_eq!(cols(&run(&plan, &[r#"{"a__loc1_b":1}"#]), &["n"]), rows![[4]]);

    // A message names the local as the user wrote it.
    let e = err(vec![code(1, "let a = 1; function g() { a } let a = 2; n = g();")]);
    assert!(e.contains("`a` is already declared in this code block"), "{e}");
}

/// A null divisor is no division by zero: the quotient is null, and the row says nothing, alone or in a batch.
#[test]
fn a_float_divided_by_null_throws_nothing() {
    let plan = ok(vec![
        code(0, &json("f: f64;")),
        code(1, "n = 1.0 / sign(f); m = f / 2.0;"),
    ]);
    let docs = [r#"{"f":1.5}"#, "{}"];
    let all = run(&plan, &docs);
    assert_eq!(
        cols(&all, &["n", "m", "smeltr"]),
        rows![[1.0, 0.75, null], [null, null, null]]
    );
    assert_eq!(run(&plan, &docs[1..]), all[1..]);
}

/// A local that holds a function is still a local: a field of its name survives the block.
#[test]
fn a_field_survives_a_local_named_like_it_that_holds_a_function() {
    let plan = ok(vec![
        code(0, "m = 7;"),
        code(1, "function f(x) { return x + 1; } if (true) { let m = f; n = m(1); }"),
    ]);
    assert_eq!(cols(&run(&plan, &["{}"]), &["m", "n"]), rows![[7, 2]]);
}

/// A value cannot take the name of a function a `let` holds: one name is one thing.
#[test]
fn a_let_cannot_take_a_function_locals_name() {
    let e = err(vec![code(0, "let f = x => x + 1; let f = 2; out = f(3);")]);
    assert!(e.contains("`f` names a function"), "{e}");
}

/// `move` takes its value through a local of its own, which the record does not hold.
#[test]
fn a_move_leaves_nothing_in_the_record() {
    let plan = ok(vec![code(0, "a = 1; move(a, b); snapshot = $;")]);
    assert_eq!(
        fields(&run(&plan, &["{}"])[0]),
        json!({"b": 1, "snapshot": {"_raw": "{}", "b": 1}})
    );
}
