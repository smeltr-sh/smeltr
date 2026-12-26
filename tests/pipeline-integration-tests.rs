//! A compiled `Plan` against a real batch, serialized through
//! `plan::output::run_to_json`. No parser step: per-row variation comes
//! from the reserved `__source.offset` slot, seeded directly.

use smeltr::core::error::ExceptionKind;
use smeltr::plan::config::{FunctionKind, Step};

use crate::harness;
use harness::*;

fn json(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

/// `n` is null where `__source.offset` is 0, so a condition on `n` is null there. `y` is `"prior"` on every row.
fn n_null_on_offset_zero() -> Step {
    code(0, r#"n = __source.offset > 0 ? __source.offset : null; y = "prior";"#)
}

// ---------------------------------------------------------------------------

#[test]
fn a_pipeline_with_no_functions_outputs_the_raw_input_unchanged() {
    // "Run nothing, get the input back" -- an empty pipeline must not
    // silently swallow its input.
    let plan = compile_ok(vec![]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_raw(env, b, &["hello world", "{\"a\":1}"]));
    assert_eq!(rows.len(), 2);
    assert_eq!(json(&rows[0]), r#"{"_raw":"hello world"}"#);
    assert_eq!(json(&rows[1]), r#"{"_raw":"{\"a\":1}"}"#);
}

#[test]
fn a_parser_or_eval_pipeline_still_carries_raw() {
    // `_raw` is a real value like any other field: it survives a
    // `Parser`/`Eval` step running, same as `x` does, rather than being
    // silently consumed on the pipeline's behalf.
    let plan = compile_ok(vec![code(0, "x = 1;")]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 1, |env, b| seed_raw(env, b, &["hello world"]));
    assert_eq!(json(&rows[0]), r#"{"_raw":"hello world","x":1}"#);
}

#[test]
fn raw_null_clears_it_like_any_other_field() {
    // The pipeline author's own escape hatch: an ordinary assignment,
    // same as clearing any other field, rather than a special "drop
    // _raw" mechanism.
    let plan = compile_ok(vec![code(0, "x = 1;"), code(1, "_raw = null;")]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 1, |env, b| seed_raw(env, b, &["hello world"]));
    assert_eq!(json(&rows[0]), r#"{"x":1}"#);
}

#[test]
fn varying_input_drives_varying_output() {
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(1, r#"severity = status >= 400 ? "high" : "low";"#),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 3, |env, b| seed_offset(env, b, &[200, 500, 404]));
    assert_eq!(rows.len(), 3);
    assert_eq!(json(&rows[0]), r#"{"severity":"low","status":200}"#);
    assert_eq!(json(&rows[1]), r#"{"severity":"high","status":500}"#);
    assert_eq!(json(&rows[2]), r#"{"severity":"high","status":404}"#);
}

#[test]
fn dropped_rows_are_excluded_and_order_is_preserved() {
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(1, "if (status >= 400) drop()"),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 5, |env, b| seed_offset(env, b, &[200, 500, 201, 404, 250]));
    assert_eq!(rows.len(), 3, "only the < 400 rows survive");
    assert_eq!(json(&rows[0]), r#"{"status":200}"#);
    assert_eq!(json(&rows[1]), r#"{"status":201}"#);
    assert_eq!(json(&rows[2]), r#"{"status":250}"#);
}

#[test]
fn everything_dropped_yields_no_output_rows() {
    let plan = compile_ok(vec![code(0, "x = 1;"), code(1, "if (x == 1) drop()")]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 4, |_, _| {});
    assert!(rows.is_empty());
}

#[test]
fn rename_survives_to_the_serialized_output() {
    let plan = compile_ok(vec![
        code(0, r#"srcip = "10.0.0.1";"#),
        code(1, "move(srcip, source.ip)"),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 1, |_, _| {});
    assert_eq!(json(&rows[0]), r#"{"source":{"ip":"10.0.0.1"}}"#);
}

#[test]
fn conditional_branches_produce_the_right_value_per_row() {
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(
            1,
            r#"severity: str = null;
            if (status >= 400) { severity = "high"; } else { severity = "low"; }"#,
        ),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[500, 200]));
    assert_eq!(json(&rows[0]), r#"{"severity":"high","status":500}"#);
    assert_eq!(json(&rows[1]), r#"{"severity":"low","status":200}"#);
}

#[test]
fn a_nested_else_runs_only_where_its_outer_branch_does() {
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(
            1,
            r#"inner: str = null;
            outer: str = null;
            if (status >= 100) {
                if (status >= 400) { inner = "high"; } else { inner = "low"; }
            } else {
                outer = "none";
            }"#,
        ),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 3, |env, b| seed_offset(env, b, &[500, 200, 50]));
    assert_eq!(json(&rows[0]), r#"{"inner":"high","status":500}"#);
    assert_eq!(json(&rows[1]), r#"{"inner":"low","status":200}"#);
    assert_eq!(json(&rows[2]), r#"{"outer":"none","status":50}"#);
}

#[test]
fn a_null_condition_keeps_the_prior_value_of_what_its_branch_assigns() {
    let plan = compile_ok(vec![n_null_on_offset_zero(), code(1, r#"if (n > 0) { y = "then"; }"#)]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[0, 7]));
    assert_eq!(json(&rows[0]), r#"{"y":"prior"}"#);
    assert_eq!(json(&rows[1]), r#"{"n":7,"y":"then"}"#);
}

#[test]
fn a_filter_null_on_a_row_keeps_the_prior_value_of_what_its_step_assigns() {
    let mut filtered = func(
        1,
        FunctionKind::Eval {
            assignments: vec![("y".into(), "\"filtered\"".into())],
        },
    );
    if let Step::Function(f) = &mut filtered {
        f.filter = Some("n > 0".into());
    }
    let plan = compile_ok(vec![n_null_on_offset_zero(), filtered]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[0, 7]));
    assert_eq!(json(&rows[0]), r#"{"y":"prior"}"#);
    assert_eq!(json(&rows[1]), r#"{"n":7,"y":"filtered"}"#);
}

#[test]
fn a_drop_under_a_null_condition_keeps_the_row() {
    let plan = compile_ok(vec![n_null_on_offset_zero(), code(1, "if (n > 0) drop()")]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[0, 7]));
    assert_eq!(rows.len(), 1, "the row with a true condition drops");
    assert_eq!(json(&rows[0]), r#"{"y":"prior"}"#);
}

#[test]
fn an_if_else_under_a_null_outer_condition_runs_neither_branch() {
    let plan = compile_ok(vec![
        n_null_on_offset_zero(),
        code(1, "b = true; z = 0;"),
        code(2, r#"if (n > 0) { if (b) { z = 1; } else { y = "else"; } }"#),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[0, 7]));
    assert_eq!(json(&rows[0]), r#"{"b":true,"y":"prior","z":0}"#);
    assert_eq!(json(&rows[1]), r#"{"b":true,"n":7,"y":"prior","z":1}"#);
}

#[test]
fn an_if_else_whose_own_condition_is_null_runs_its_else() {
    let plan = compile_ok(vec![
        n_null_on_offset_zero(),
        code(1, "z = 0;"),
        code(2, r#"if (true) { if (n > 0) { z = 1; } else { y = "else"; } }"#),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[0, 7]));
    assert_eq!(json(&rows[0]), r#"{"y":"else","z":0}"#);
    assert_eq!(json(&rows[1]), r#"{"n":7,"y":"prior","z":1}"#);
}

#[test]
fn null_fields_are_omitted_end_to_end() {
    // The "else" branch never assigns `note`, so on that row it keeps its
    // declared null — omitted from output, not written as `"note":null`.
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(1, r#"note: str = null; if (status >= 400) { note = "error"; }"#),
    ]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[500, 200]));
    assert_eq!(json(&rows[0]), r#"{"note":"error","status":500}"#);
    assert_eq!(json(&rows[1]), r#"{"status":200}"#, "note omitted, not null");
}

#[test]
fn the_conditional_source_split_resolves_correctly_end_to_end() {
    // A scalar `source` re-expressed as either `source.ip` or `source.address`: a typed assignment, since a name
    // keeps its type. The object literal reads the old `source` and replaces it, so `source` itself is gone and
    // nothing conflicts.
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(1, r#"source = status < 100 ? "192.168.1.1" : "2001:db8::1";"#),
        code(
            2,
            "source: {ip: str, address: str} = {ip: status < 100 ? source : null, address: status >= 100 ? source : null};",
        ),
    ]);
    assert!(plan.warnings.is_empty(), "{:?}", plan.warnings);

    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 2, |env, b| seed_offset(env, b, &[50, 150]));
    // "status" is never nulled out or shadowed, so it's live and non-null
    // like any other field -- "every non-null field gets serialized, full
    // stop" (design doc) applies to it exactly the same as to "source.ip"/
    // "source.address".
    assert_eq!(json(&rows[0]), r#"{"source":{"ip":"192.168.1.1"},"status":50}"#);
    assert_eq!(json(&rows[1]), r#"{"source":{"address":"2001:db8::1"},"status":150}"#);
}

#[test]
fn reserved_control_fields_never_appear_in_output() {
    // `__source.offset` is pure routing/control state with no
    // meaningful value to a caller, unlike `_raw` (a real value, and
    // ordinarily present -- see `a_parser_or_eval_pipeline_still_carries_raw`).
    let plan = compile_ok(vec![code(0, "x = 1;"), code(1, "if (false) drop()")]);
    let mut env = Env::new();
    let rows = env.run_seeded(&plan, 1, |env, b| seed_offset(env, b, &[42]));
    let text = json(&rows[0]);
    assert!(!text.contains("__source.offset"), "{text} leaked __source.offset");
}

#[test]
fn a_larger_batch_round_trips_row_for_row() {
    let plan = compile_ok(vec![
        code(0, "status = __source.offset;"),
        code(1, r#"severity = status >= 400 ? "high" : "low";"#),
        code(2, "if (status == 0) drop()"),
    ]);
    let mut env = Env::new();
    let n = 500;
    let vals: Vec<i64> = (0..n as i64).collect();
    let rows = env.run_seeded(&plan, n, |env, b| seed_offset(env, b, &vals));
    assert_eq!(rows.len(), n - 1, "row 0 is dropped by status == 0");
    assert_eq!(
        json(&rows[0]),
        r#"{"severity":"low","status":1}"#,
        "first surviving row is offset 1"
    );
    assert_eq!(
        json(rows.last().unwrap()),
        format!(r#"{{"severity":"high","status":{}}}"#, n - 1)
    );
}

// ---------------------------------------------------------------------------
// What an expression *means*, observable in the value it computes.
//
// `expr::parse`'s own tests pin precedence structurally and `tests/ops.rs`
// pins the kernels. These are the composition the two only imply: the real
// compiler and evaluator agreeing, from source text to a serialized number.
// Asserted on the parsed value rather than the row text, because the shape of
// the row is what the tests above are for.
// ---------------------------------------------------------------------------

/// `body` over `__source.offset`, run against `offsets`, parsed.
fn compute(body: &str, offsets: &[i64]) -> Vec<serde_json::Value> {
    let plan = compile_ok(vec![code(0, body)]);
    Env::new().run_offsets(&plan, offsets)
}

#[test]
fn precedence_and_parentheses_change_the_computed_value() {
    let got = compute(
        "bare = __source.offset + 2 * 3; grouped = (__source.offset + 2) * 3;",
        &[100, 200],
    );
    assert_eq!(got[0]["bare"], 106);
    assert_eq!(got[0]["grouped"], 306);
    assert_eq!(got[1]["bare"], 206);
    assert_eq!(got[1]["grouped"], 606);
}

#[test]
fn associativity_is_observable_in_the_result() {
    let got = compute("chained = __source.offset - 10 - 2; power = 2 ** 3 ** 2;", &[100]);
    assert_eq!(got[0]["chained"], 88, "(x - 10) - 2, not x - (10 - 2)");
    assert_eq!(got[0]["power"], 512.0, "2 ** (3 ** 2), not (2 ** 3) ** 2");
}

/// `/` between two integers is a float, and a `/` in that position is division
/// rather than the start of a regex literal -- the lexer would otherwise scan
/// to end of input looking for the closing slash.
#[test]
fn integer_division_yields_a_float() {
    let got = compute("half = __source.offset / 2;", &[7, 10]);
    assert_eq!(got[0]["half"], 3.5);
    assert_eq!(got[1]["half"], 5.0);
}

/// Four operands, one `ConcatN` rather than three binary concats.
#[test]
fn a_concat_chain_flattens_and_still_computes() {
    let plan = compile_ok(vec![code(0, r#"joined = _raw + "-" + _raw + "!";"#)]);
    let mut env = Env::new();
    let rows = env.run_raw(&plan, &["a", "b"]);
    assert_eq!(rows[0]["joined"], "a-a!");
    assert_eq!(rows[1]["joined"], "b-b!");
}

/// An `i64` sum that overflows is null on that row and marked `Overflow`;
/// the column stays `i64`, the null flows through the rest of the tree, and
/// the other rows keep their values.
#[test]
fn overflow_is_null_on_its_row_and_the_expression_stays_i64() {
    let plan = compile_ok(vec![code(
        0,
        "big = 9223372036854775807 - __source.offset; sum = big + 1 + 10;",
    )]);
    let mut env = Env::new();
    let rows = env.run_offsets(&plan, &[0, 100]);
    let (first, second) = (&rows[0], &rows[1]);
    assert!(first.get("sum").is_none(), "the overflowed row is null: {first}");
    assert_eq!(second["sum"], 9223372036854775807i64 - 100 + 11);
    assert!(second["sum"].is_i64(), "the column stays i64: {second}");
    let overflow: Vec<_> = env
        .errors
        .entries()
        .iter()
        .filter(|a| matches!(a.kind, ExceptionKind::Overflow))
        .collect();
    assert_eq!(overflow.len(), 1, "{:?}", env.errors.entries());
    assert_eq!(overflow[0].row, 0);
}

#[test]
fn hex_binary_and_underscored_literals_reach_the_value() {
    let got = compute(
        "hex = __source.offset + 0xFF; grouped = __source.offset + 1_000; octal = __source.offset + 0o17;",
        &[0],
    );
    assert_eq!(got[0]["hex"], 255);
    assert_eq!(got[0]["grouped"], 1000);
    assert_eq!(got[0]["octal"], 15);
}

#[test]
fn comments_are_skipped_without_changing_the_value() {
    let got = compute("doubled = __source.offset /* twice */ * 2; // trailing", &[5]);
    assert_eq!(got[0]["doubled"], 10);
}

#[test]
fn bitwise_operators_compute_end_to_end() {
    let got = compute(
        "masked = __source.offset & 0b0110; set = __source.offset | 1; shifted = __source.offset << 2; negated = -__source.offset;",
        &[0b1010],
    );
    assert_eq!(got[0]["masked"], 0b0010);
    assert_eq!(got[0]["set"], 0b1011);
    assert_eq!(got[0]["shifted"], 0b101000);
    assert_eq!(got[0]["negated"], -10);
}

/// Null propagates through arithmetic, and a null field is omitted from the
/// row rather than written as `null`.
#[test]
fn a_null_operand_makes_the_field_disappear() {
    let got = compute("sum = __source.offset + null;", &[1]);
    assert!(got[0].get("sum").is_none(), "got {}", got[0]);
}
