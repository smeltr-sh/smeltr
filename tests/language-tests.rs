//! The language's base cases: what a pipeline must do, each as its code, its
//! input records and its output or compile error. A case the compiler does
//! not meet yet is `#[ignore]`d with the work that builds it; `just check`
//! runs those too, reporting without failing, until each is taken off.
//!
//! A case is written in the code the plan lowers every step to, and compiles
//! as one code step.
//!
//! Output key order is not part of a case, and neither are the failure tag's
//! fields. An exception or a compile error is checked for the backticked
//! names it must hold, not its wording.

use serde_json::Value;
use smeltr::core::buffer::BufferPool;
use smeltr::core::column::DataType;
use smeltr::core::ctx::Ctx;
use smeltr::core::error::ErrorSink;
use smeltr::plan::compile::{Plan, compile, compile_simple};
use smeltr::plan::config::{CompileError, DeclaredField, LookupSource, LookupTable, PipelineConfig};
use smeltr::plan::fields::{Placement, SourceMeta};
use smeltr::plan::output::run_to_json_marked;

use crate::harness;
use harness::*;

/// What a case must give.
enum Expect<'a> {
    /// One output per input row, and the text its exception holds, if it has one.
    Rows(&'a [(&'a str, Option<&'a str>)]),
    /// A compile error holding each of these.
    Error(&'a [&'a str]),
}
use Expect::*;

/// A JSON value whose every object holds each key once: a `Value` would keep only the last of a repeated key.
struct OnceEach;

impl<'de> serde::Deserialize<'de> for OnceEach {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(OnceEach)
    }
}

impl<'de> serde::de::Visitor<'de> for OnceEach {
    type Value = OnceEach;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_bool<E>(self, _: bool) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_i64<E>(self, _: i64) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_u64<E>(self, _: u64) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_f64<E>(self, _: f64) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_str<E>(self, _: &str) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_unit<E>(self) -> Result<OnceEach, E> {
        Ok(OnceEach)
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut a: A) -> Result<OnceEach, A::Error> {
        while a.next_element::<OnceEach>()?.is_some() {}
        Ok(OnceEach)
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut a: A) -> Result<OnceEach, A::Error> {
        let mut seen = std::collections::HashSet::new();
        while let Some(k) = a.next_key::<String>()? {
            if !seen.insert(k.clone()) {
                return Err(serde::de::Error::custom(format!("a path written twice: `{k}`")));
            }
            a.next_value::<OnceEach>()?;
        }
        Ok(OnceEach)
    }
}

// -- running ----------------------------------------------------------------

/// What `code` gives for each of `input`'s rows it does not drop: the record, and the text of its exceptions. Else its
/// compile errors. Without the optimizer each record is the same, and has an exception where it has one with it. It may
/// have one more, of a value that nothing uses.
fn run(code: &str, input: &[&str]) -> Result<Vec<(Value, String)>, String> {
    let got = run_as(compile, code, input);
    let mut simple = run_as(compile_simple, code, input);
    if let (Ok(got), Ok(simple)) = (&got, &mut simple)
        && got.len() == simple.len()
    {
        for ((_, notes), (_, simple)) in got.iter().zip(simple) {
            if notes.is_empty() || !simple.is_empty() {
                simple.clone_from(notes);
            }
        }
    }
    assert_eq!(got, simple, "`{code}` without the optimizer");
    got
}

/// `rows` with each exception text from its value on: the name before it is given only where the value has a slot of
/// its own, which differs between two ways to write one thing.
fn unnamed(rows: Vec<(Value, String)>) -> Vec<(Value, String)> {
    let from_value = |text: String| {
        text.split_once(" is ")
            .map_or(text.clone(), |(_, rest)| rest.to_string())
    };
    rows.into_iter().map(|(row, text)| (row, from_value(text))).collect()
}

/// `run`, by the plan `compile` makes.
fn run_as(
    compile: fn(&PipelineConfig, &SourceMeta) -> Result<Plan, CompileError>,
    code: &str,
    input: &[&str],
) -> Result<Vec<(Value, String)>, String> {
    let mut p = pipeline(vec![harness::code(0, code.trim())]);
    let codes = LookupSource::Inline {
        headers: vec!["code".into(), "message".into(), "level".into()],
        rows: vec![
            vec!["200".into(), "ok".into(), "1".into()],
            vec!["404".into(), "not found".into(), "4".into()],
        ],
    };
    let codes = LookupTable {
        source: codes,
        fields: [("message", DataType::Str), ("level", DataType::I64)]
            .map(|(name, ty)| DeclaredField {
                name: name.into(),
                ty,
                time_source: None,
            })
            .to_vec(),
    };
    p.lookup_tables.insert("codes".into(), Ok(codes));
    let plan = compile(&p, &SourceMeta::KAFKA).map_err(|e| e.to_string())?;
    let mut pool = BufferPool::new();
    let mut errors = ErrorSink::new();
    let mut batch = raw_batch(&plan, input, &mut pool);
    let mut ctx = Ctx::new(&mut pool, &mut errors);
    let got = run_to_json_marked(&plan, &Default::default(), &mut batch, &mut ctx, false, None);
    let rows = (got.iter())
        // A dropped row has no output.
        .filter_map(|r| Some((r.json.as_deref()?, &r.exceptions)))
        .map(|(raw, exceptions)| {
            let mut row: Value = serde_json::from_slice(raw).unwrap();
            serde_json::from_slice::<OnceEach>(raw).unwrap_or_else(|e| panic!("`{code}`: {e}"));
            for tag in ["_raw", "smeltr"] {
                row.as_object_mut().unwrap().remove(tag);
            }
            let notes: Vec<&str> = exceptions.iter().map(|(_, m, _)| m.as_str()).collect();
            (row, notes.join("; "))
        })
        .collect();
    batch.reclaim(&mut pool);
    Ok(rows)
}

/// Panics unless `code` over `input` gives `expect`.
fn case(code: &str, input: &[&str], expect: Expect) {
    let (got, want) = match (run(code, input), expect) {
        (Err(got), Error(want)) => {
            assert!(want.iter().all(|w| got.contains(w)), "`{code}` gave error: {got}");
            return;
        }
        (Err(got), Rows(_)) => panic!("`{code}` gave error: {got}"),
        (Ok(_), Error(want)) => panic!("`{code}` compiled; expected an error holding {want:?}"),
        (Ok(got), Rows(want)) => (got, want),
    };
    assert_eq!(got.len(), want.len(), "`{code}`: row count");
    for ((row, notes), (want_row, want_note)) in got.iter().zip(want) {
        let note_ok = match want_note {
            Some(w) => notes.contains(w),
            None => notes.is_empty(),
        };
        let want_row: Value = serde_json::from_str(want_row).unwrap();
        assert!(*row == want_row && note_ok, "`{code}` gave {row} ! {notes:?}");
    }
}

/// A value merged over an object raises one exception and changes nothing.
#[test]
fn a_value_merged_over_an_object_raises_one_exception() {
    let kept = r#"{"id": 1, "in": {"x": 2, "y": 3}}"#;
    for (rest, update, user, exceptions) in [
        (
            "",
            r#"{"user": "bob"}"#,
            kept,
            r#""bob", which could not convert to {...} in user"#,
        ),
        (
            "",
            r#"{"user": 5}"#,
            kept,
            "5, which could not convert to {...} in user",
        ),
        (
            "",
            r#"{"user": {"in": 5}}"#,
            kept,
            "5, which could not convert to {...} in user.in",
        ),
        (
            "",
            r#"{"user": {"id": "x"}}"#,
            kept,
            r#""x", which could not convert to i64 in user.id"#,
        ),
        ("", r#"{"user": null}"#, kept, ""),
        (
            "",
            r#"{"user": {"in": {"y": 4}, "q": 5}}"#,
            r#"{"id": 1, "in": {"x": 2, "y": 4}, "q": 5}"#,
            "",
        ),
        (
            ", ...",
            r#"{"user": "bob"}"#,
            kept,
            r#""bob", which could not convert to {...} in user"#,
        ),
        (
            ", ...",
            r#"{"user": 5}"#,
            kept,
            "5, which could not convert to {...} in user",
        ),
        (
            r##", "#text": str"##,
            r#"{"user": "bob"}"#,
            kept,
            r#""bob", which could not convert to {...} in user"#,
        ),
    ] {
        for merge in [
            "Object.assign($, u);",
            "Object.assign(user, u.user);",
            "let v = {}; Object.assign(v, u); Object.assign($, v);",
            "if (n == 1) { Object.assign($, u); }",
        ] {
            let code = format!(
                "n = 1; user: {{id: i64, in: {{x: i64, y: i64}}{rest}}} = {{id: 1, in: {{x: 2, y: 3}}}}; \
                 Object.assign($, json(_raw)); {merge} delete(n, u);"
            );
            let got = unnamed(run(&code, &[&format!(r#"{{"u": {update}}}"#)]).unwrap());
            let user: Value = serde_json::from_str(user).unwrap();
            assert_eq!(
                got,
                [(serde_json::json!({"user": user}), exceptions.to_string())],
                "`{code}` on {update}"
            );
        }
    }
}

/// A local object takes every write as a field of the same value does, outside an `if`, inside one and in a loop.
#[test]
fn a_local_object_takes_a_write_as_a_field_does() {
    let rows = [
        r#"{"k": 1, "j": {"a": 2}, "f": true, "xs": [1, 2], "s": "{\"k\": 9, \"n\": 3}"}"#,
        r#"{"k": 1, "j": {"a": 2}, "f": false, "xs": [2, 1], "s": "{\"j\": {\"b\": 1}}"}"#,
        r#"{"k": "t", "j": 7, "f": false, "xs": []}"#,
    ];
    for writes in [
        "o.j.z = 1;",
        "o.j.z.y = 1;",
        "o.q.z = 1;",
        r#"let p = "z"; o.j[p] = 5;"#,
        "delete(o.k);",
        "delete(o.k); o.k = 3;",
        "delete(o.k); if (f) { o.k = 3; }",
        "delete(o.j.a);",
        "delete(o.j); o.j.z = 1;",
        "move(o.k, o.m);",
        "move(o.j, o.m); o.j.z = 2;",
        "Object.assign(o, json(s));",
        "Object.assign(o.j, {z: 1});",
        "o.k: i64 = o.k;",
        "let q = o; o.j.z = 1; o.q = q;",
        "if (f) { delete(o.k); }",
        "if (f) { delete(o.j.a); }",
        "if (f) { o.k = 1; delete(o.k); }",
        "if (f) { o.k = 5; o.y = o.k; }",
        "if (f) { o.y = o.k; o.k = 5; }",
        "if (f) { o.n = 5; } else { o.k = 6; }",
        "if (f) { o.k = null; }",
        "if (f) { o.k: i64 = o.k; }",
        "if (f) { o.j.z = 5; o.y = o.j; }",
        "if (f) { o.j = {z: 1}; }",
        r#"let p = "k"; if (f) { o[p] = 5; }"#,
        r#"let p = "z"; if (f) { o.j[p] = 5; }"#,
        "if (f) { move(o.k, o.m); }",
        "if (f) { Object.assign(o, json(s)); }",
        "if (f) { if (o.k == null) { o.y = 1; } else { o.k = 5; } }",
        "switch (f) { case true: o.k = 5; break; default: o.m = 1; }",
        "for (let x of xs) { o.j.z = x; }",
        "for (let x of xs) { if (x == 1) { o.k = 5; } }",
        "for (let x of xs) { if (x == 1) { delete(o.k); } }",
        "for (let x of xs) { for (let y of xs) { if (y == x) { o.m = (o.m ?? 0) + y; } } }",
        "let i = 0; while (i < 2) { i = i + 1; if (i == 1) { o.k = 5; } }",
        "try { o.k = parseInt(s); } catch { o.e = 1; }",
        "try { delete(o.k); o.n = parseInt(s); } catch (e) { o.why = e.kind; }",
        "o.k: i64;",
    ] {
        let given = |binds: &str| {
            let before = "Object.assign($, json(_raw)); let f: bool = $.f as bool; let xs: array<i64> = $.xs as array<i64>; let s: str = $.s as str;";
            run(
                &format!("{before} {binds} = json(_raw); {writes} r: variant = o; $ = {{r: r}};"),
                &rows,
            )
        };
        assert_eq!(given("let o"), given("o"), "`{writes}`");
    }
}

/// One named test per case: `name: code, [input rows], expect;`, a marked case under its `#[ignore]`.
macro_rules! cases {
    ($($(#[$mark:meta])* $name:ident: $code:expr, [$($input:expr),*], $expect:expr;)*) => {$(
        #[test]
        $(#[$mark])*
        fn $name() {
            case($code, &[$($input),*], $expect)
        }
    )*};
}

const PARSED: &str = r#"{"a": "5", "b": 2}"#;
const USER: &str = r#"{"u": {"name": "a", "age": 3}}"#;
const AB: &str = r#"{"a": {"b": 1}}"#;
const AB_Y: Expect = Rows(&[(r#"{"a": {"b": 1}, "y": 1}"#, None)]);
const ABC: &str = r#"{"a": {"b": 1, "c": 2}}"#;
const K8S: &str = r#"{"labels": {"app": "cart", "app.kubernetes.io/name": "cart"}}"#;

cases! {
    // -- a number result fits its type, or is null and marked
    a_float_product_past_f64_is_an_overflow: r#"x: f64; Object.assign($, json(_raw)) try { y = x * 10.0; } catch (e) { k = e.kind; }"#,
        [r#"{"x": 1e308}"#], Rows(&[(r#"{"x": 1e308, "k": "Overflow"}"#, None)]);
    a_function_result_past_f64_is_an_overflow: r#"x: f64; Object.assign($, json(_raw)) try { y = idiv(x, 0.0000001); } catch (e) { k = e.kind; }"#,
        [r#"{"x": 1e308}"#], Rows(&[(r#"{"x": 1e308, "k": "Overflow"}"#, None)]);
    a_float_power_with_no_real_value_is_a_nan: r#"x: f64; Object.assign($, json(_raw)) try { y = (-8.0) ** x; } catch (e) { k = e.kind; }"#,
        [r#"{"x": 0.5}"#], Rows(&[(r#"{"x": 0.5, "k": "NaN"}"#, None)]);
    a_float_literal_past_f64_is_refused: "y = 1e400;",
        [r#"{}"#], Error(&["too large for a float"]);
    a_duration_sum_past_i64_is_an_overflow: r#"d: duration; Object.assign($, json(_raw)) try { y = d + d; } catch (e) { k = e.kind; }"#,
        [r#"{"d": 5000000000000000000}"#], Rows(&[(r#"{"d": 5000000000000000000, "k": "Overflow"}"#, None)]);

    // -- parsers
    a_parser_coerces_a_declared_key_and_keeps_the_rest: "a: i64; Object.assign($, json(_raw))",
        [r#"{"a": "5", "b": 1}"#], Rows(&[(r#"{"a": 5, "b": 1}"#, None)]);
    a_declared_key_that_does_not_coerce_is_null_and_marked: "a: i64; Object.assign($, json(_raw))",
        [r#"{"a": "x"}"#], Rows(&[("{}", Some(r#"a is "x", which could not convert to i64 in a"#))]);
    a_scalar_where_an_object_is_declared_names_its_key_and_value: "a: {b: i64}; Object.assign($, json(_raw))",
        [r#"{"a": 5}"#], Rows(&[("{}", Some("5, which could not convert to {...} in a"))]);
    a_parser_may_not_declare_a_bound_name_another_type: "a: i64 = 7; a: str; Object.assign($, json(_raw))",
        [r#"{"b": 1}"#], Error(&["`a`"]);
    a_parser_declares_a_nested_path: "s.port: i64; Object.assign($, json(_raw))",
        [r#"{"s": {"ip": "1.2.3.4", "port": "443"}}"#], Rows(&[(r#"{"s": {"ip": "1.2.3.4", "port": 443}}"#, None)]);
    a_missing_key_converts_to_null_and_is_not_written: "Object.assign($, json(_raw)) u: str = $.user as str;",
        [r#"{"b": 1}"#], Rows(&[(r#"{"b": 1}"#, None)]);
    after_csv_the_root_has_only_its_columns: r#"Object.assign($, csv(_raw, ["a", "b"])) u = $.user;"#,
        ["x,y"], Error(&["`user`"]);
    a_key_the_row_lacks_keeps_the_prior_value: "a: i64; a = 7; Object.assign($, json(_raw))",
        [r#"{"b": 1}"#], Rows(&[(r#"{"a": 7, "b": 1}"#, None)]);

    // -- a name's type is stated once
    a_plain_write_of_another_type_names_as: r#"x: i64; x = "5";"#,
        ["{}"], Error(&["`x`", r#"`x = "5" as i64`"#]);
    a_value_that_fails_on_every_row_is_a_compile_error: r#"x: i64; x = "a";"#,
        ["{}"], Error(&["`x`", r#"`x := "a"`"#]);
    a_bare_declaration_after_an_open_parse_converts_the_key: "Object.assign($, json(_raw)) x: i64;",
        [r#"{"x": "5"}"#, r#"{"v": "a"}"#], Rows(&[(r#"{"x": 5}"#, None), (r#"{"v": "a"}"#, None)]);
    a_plain_assignment_does_not_change_a_type: r#"y: array<str>; y = "x";"#,
        ["{}"], Error(&["`y`"]);
    a_typed_assignment_changes_a_type: r#"y: array<str>; y: str = "x";"#,
        ["{}"], Rows(&[(r#"{"y": "x"}"#, None)]);
    restating_a_bound_names_type_does_nothing: "x = 1; x: i64;",
        ["{}"], Rows(&[(r#"{"x": 1}"#, None)]);
    declaring_a_bound_name_another_type_names_the_conversion: "x = 1; x: str;",
        ["{}"], Error(&["`x`", "`x: str = x as str`"]);
    declaring_a_bound_leaf_names_the_conversion: "o = {a: 1}; o.a: str;",
        ["{}"], Error(&["`o.a`", "`o.a: str = o.a as str`"]);
    a_plain_assignment_keeps_the_first_type: r#"x = 1; x = "a";"#,
        ["{}"], Error(&["`x`", r#"`x := "a"`"#]);
    a_float_name_takes_a_float_sum: "total: f64 = 0; total = total + 1.5;",
        ["{}"], Rows(&[(r#"{"total": 1.5}"#, None)]);
    a_null_first_write_takes_the_type_of_the_writes_after: "x = null; x = 5;",
        ["{}"], Rows(&[(r#"{"x": 5}"#, None)]);
    a_null_that_no_write_types_is_left_out: "x = null; o = {a: null, b: 1}; let l = null; y = l;",
        ["{}"], Rows(&[(r#"{"o": {"b": 1}}"#, None)]);
    a_move_in_an_if_changes_the_type: r#"f = _raw != "x"; a = 1; b = "x"; if (f) { move(a, b); c = b + 1; }"#,
        ["{}"], Rows(&[(r#"{"f": true, "b": 1, "c": 2}"#, None)]);
    a_move_of_an_object_over_a_value_in_an_if: r#"f = _raw == "x"; a = {p: 1}; b = "x"; if (f) { move(a, b); }"#,
        ["{}", "x"], Rows(&[(r#"{"f": false, "a": {"p": 1}, "b": "x"}"#, None), (r#"{"f": true, "b": {"p": 1}}"#, None)]);
    a_move_in_a_loop_changes_the_type: r#"a = 1; b = "x"; for (let i of [1]) { move(a, b); }"#,
        ["{}"], Rows(&[(r#"{"b": 1}"#, None)]);
    a_parse_over_an_object_with_a_typed_field_converts_on_each_row: r#"o = {a: 1}; o = json(_raw);"#,
        [PARSED], Rows(&[(r#"{"o": {"a": 5, "b": 2}}"#, None)]);
    a_copy_of_a_parse_over_a_typed_field_converts_on_each_row: r#"o = {a: 1}; let r = json(_raw); o = r;"#,
        [PARSED], Rows(&[(r#"{"o": {"a": 5, "b": 2}}"#, None)]);
    a_parse_over_an_object_in_a_field_converts_on_each_row: r#"o = {p: {a: 1}}; let r = json(_raw); o = {p: r};"#,
        [PARSED], Rows(&[(r#"{"o": {"p": {"a": 5, "b": 2}}}"#, None)]);
    a_parse_over_the_record_converts_on_each_row: r#"n = 1; $ = json(_raw);"#,
        [r#"{"n": "5", "b": 2}"#, r#"{"_raw": 7}"#], Rows(&[(r#"{"n": 5, "b": 2}"#, None), ("{}", None)]);
    a_parse_replaces_an_object_with_a_new_one: r#"o = {a: 1, b: 2}; o := json(_raw); $ := {o: o};"#,
        [r#"{"a": "5", "c": 6}"#], Rows(&[(r#"{"o": {"a": "5", "c": 6}}"#, None)]);
    a_parse_over_a_field_that_is_a_variant: r#"o = json(_raw); o = json(_raw); $ := {o: o};"#,
        [r#"{"a": "5"}"#], Rows(&[(r#"{"o": {"a": "5"}}"#, None)]);
    a_spread_of_the_record_keeps_every_field: r#"n = 1; Object.assign($, json(_raw)); $ = {...$, m: n};"#,
        [r#"{"a": 5}"#], Rows(&[(r#"{"n": 1, "a": 5, "m": 1}"#, None)]);
    an_empty_array_that_no_write_types_is_written: "x = []; y = x; o = {a: []}; let l = []; z = [null];",
        ["{}"], Rows(&[(r#"{"x": [], "y": [], "o": {"a": []}, "z": [null]}"#, None)]);
    a_write_after_null_or_an_empty_array_gives_the_type: "x = null; x = 1; n = x + 1; xs = []; xs = push(xs, 2); m = xs[0] + 1;",
        ["{}"], Rows(&[(r#"{"x": 1, "n": 2, "xs": [2], "m": 3}"#, None)]);
    a_null_by_key_on_a_name_nothing_binds: r#"k = "a"; o[k] = null; o.b = 1;"#,
        ["{}"], Rows(&[(r#"{"k": "a", "o": {"b": 1}}"#, None)]);
    a_scalar_does_not_become_an_object: "x = 1; x = {a: 1};",
        ["{}"], Error(&["`x`"]);

    // -- a typed read of a variant converts by the table, per row
    a_typed_read_of_a_variant_converts_per_row: "Object.assign($, json(_raw)) x: i64 = $.v as i64;",
        [r#"{"v": 5}"#, r#"{"v": "5"}"#, r#"{"v": "five"}"#],
        Rows(&[(r#"{"v": 5, "x": 5}"#, None), (r#"{"v": "5", "x": 5}"#, None), (r#"{"v": "five"}"#, Some(r#""five", which could not convert to i64 in x"#))]);
    a_typed_read_never_rounds: "Object.assign($, json(_raw)) x: i64 = $.v as i64;",
        [r#"{"v": 2.0}"#, r#"{"v": 2.5}"#, r#"{"v": "2.5"}"#],
        Rows(&[(r#"{"v": 2.0, "x": 2}"#, None), (r#"{"v": 2.5}"#, Some("2.5, which could not convert to i64 in x")), (r#"{"v": "2.5"}"#, Some(r#""2.5", which could not convert to i64 in x"#))]);
    a_duration_never_rounds: r#"Object.assign($, json(_raw)) x = $.v as duration;"#,
        [r#"{"v": " 2.5e6 "}"#, r#"{"v": "1.5"}"#, r#"{"v": 1.5}"#],
        Rows(&[(r#"{"v": " 2.5e6 ", "x": 2500000}"#, None), (r#"{"v": "1.5"}"#, Some(r#""1.5", which could not convert to duration in x"#)), (r#"{"v": 1.5}"#, Some("1.5, which could not convert to duration in x"))]);
    as_never_rounds: "Object.assign($, json(_raw)) x = $.v as i64;",
        [r#"{"v": 2.0}"#, r#"{"v": 2.5}"#],
        Rows(&[(r#"{"v": 2.0, "x": 2}"#, None), (r#"{"v": 2.5}"#, Some("2.5, which could not convert to i64 in x"))]);
    a_parse_never_rounds: "Object.assign($, json(_raw) as {v: i64, ...});",
        [r#"{"v": 2.0}"#, r#"{"v": 2.5}"#],
        Rows(&[(r#"{"v": 2}"#, None), ("{}", Some("2.5, which could not convert to i64 in v"))]);
    round_gives_an_i64: "Object.assign($, json(_raw)) x = round($.v as f64); y: i64 = x as i64;",
        [r#"{"v": 2.0}"#, r#"{"v": 2.5}"#],
        Rows(&[(r#"{"v": 2.0, "x": 2, "y": 2}"#, None), (r#"{"v": 2.5, "x": 3, "y": 3}"#, None)]);
    a_declaration_before_a_text_parser_converts: "srcport: i64; Object.assign($, kv(_raw))",
        ["srcport=443"], Rows(&[(r#"{"srcport": 443}"#, None)]);
    as_converts_a_value_of_a_known_type: r#"Object.assign($, grok(_raw, ["%{INT:status}"]) as {status: str, ...}) code: i64 = status as i64;"#,
        ["200"], Rows(&[(r#"{"status": "200", "code": 200}"#, None)]);

    // -- every conversion is loud
    a_parse_function_marks_a_failure: "s: str; Object.assign($, json(_raw)) n: i64 = parseInt(s);",
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x"}"#, Some(r#"s is "x", which could not convert to i64 in n"#))]);
    a_formatted_time_marks_a_failure: r#"t: str; Object.assign($, json(_raw)) w: datetime = parseTime(t, "dd/MMM/yyyy:HH:mm:ss Z");"#,
        [r#"{"t": "garbage"}"#], Rows(&[(r#"{"t": "garbage"}"#, Some(r#"t is "garbage", which could not convert to datetime in w"#))]);

    // -- a declaration types the name; `as` converts the value
    o3_an_object_replaces_an_object: r#"o = {a: 1}; o = {b: "x"};"#,
        ["{}"], Rows(&[(r#"{"o": {"b": "x"}}"#, None)]);
    o4_a_plain_write_of_a_variant_keeps_the_other_keys: "Object.assign($, json(_raw)) o = {a: 1, p: {n: 2}}; o = $.user;",
        [r#"{"user": {"a": "3", "b": 4, "p": {"n": "5", "m": 6}}}"#, r#"{"user": 7}"#],
        Rows(&[(r#"{"user": {"a": "3", "b": 4, "p": {"n": "5", "m": 6}}, "o": {"a": 3, "b": 4, "p": {"n": 5, "m": 6}}}"#, None),
            (r#"{"user": 7}"#, Some("7, which could not convert to {a: i64, p: {n: i64, ...}, ...} in o"))]);
    o4a_a_plain_write_of_a_variant_keeps_the_other_keys_in_an_array: "Object.assign($, json(_raw)) a = [{n: 1}]; if ($.v != null) { a = $.v; }",
        [r#"{"v": [{"n": "2", "m": 3}]}"#, "{}"], Rows(&[(r#"{"v": [{"n": "2", "m": 3}], "a": [{"n": 2, "m": 3}]}"#, None), (r#"{"a": [{"n": 1}]}"#, None)]);
    o4b_a_declaration_keeps_the_other_keys: "Object.assign($, json(_raw)) o: {a: i64} = $.user as {a: i64};",
        [r#"{"user": {"a": "3", "b": 4}}"#], Rows(&[(r#"{"user": {"a": "3", "b": 4}, "o": {"a": 3, "b": 4}}"#, None)]);
    o4c_a_declaration_keeps_the_other_keys_at_every_depth: "Object.assign($, json(_raw)) o: {p: {n: i64}, q: array<{m: i64}>} = $.user as {p: {n: i64}, q: array<{m: i64}>};",
        [r#"{"user": {"p": {"n": "1", "x": 2}, "q": [{"m": "3", "y": 4}]}}"#],
        Rows(&[(r#"{"user": {"p": {"n": "1", "x": 2}, "q": [{"m": "3", "y": 4}]}, "o": {"p": {"n": 1, "x": 2}, "q": [{"m": 3, "y": 4}]}}"#, None)]);
    o4d_a_declaration_keeps_the_other_keys_of_a_known_object: "o: {a: f64} = {a: 1, b: 2}; y = o.b;",
        ["{}"], Rows(&[(r#"{"o": {"a": 1.0, "b": 2}, "y": 2}"#, None)]);
    l1_a_plain_write_of_a_variant_converts: "Object.assign($, json(_raw)) x: i64 = 0; x = $.v;",
        [r#"{"v": "5"}"#, r#"{"v": 2.5}"#],
        Rows(&[(r#"{"v": "5", "x": 5}"#, None), (r#"{"v": 2.5}"#, Some("2.5, which could not convert to i64 in x"))]);
    l1b_a_plain_write_of_a_variant_converts_in_an_if: r#"Object.assign($, json(_raw)) x: i64 = 0; if ($.v != null) { x = $.v; }"#,
        [r#"{"v": "5"}"#, r#"{"w": 1}"#], Rows(&[(r#"{"v": "5", "x": 5}"#, None), (r#"{"w": 1, "x": 0}"#, None)]);
    l1c_a_plain_write_of_a_variant_converts_in_a_loop: "Object.assign($, json(_raw)) x: i64 = 0; for (let i of [1]) { x = $.v; }",
        [r#"{"v": "5"}"#], Rows(&[(r#"{"v": "5", "x": 5}"#, None)]);
    l1d_a_plain_write_of_a_variant_converts_at_a_field: "Object.assign($, json(_raw)) o = {a: 1}; o.a = $.v; u = {a: 1}; u = {a: $.v};",
        [r#"{"v": "5"}"#], Rows(&[(r#"{"v": "5", "o": {"a": 5}, "u": {"a": 5}}"#, None)]);
    a_write_over_an_object_with_an_empty_array_keeps_its_other_types: r#"o = {a: 1, b: []}; o = {a: 1.5, b: ["x"]};"#,
        ["{}"], Error(&["`o.a` is i64"]);
    a_variant_converts_beside_an_empty_array: r#"Object.assign($, json(_raw)) o = {a: 1, b: []}; o = {a: $.v, b: ["x"]};"#,
        [r#"{"v": "5"}"#], Rows(&[(r#"{"v": "5", "o": {"a": 5, "b": ["x"]}}"#, None)]);
    a_null_key_takes_the_type_of_its_first_value: r#"o = {a: 1, c: null}; o = {a: 2, c: "x"}; t = [typeOf(o.a), typeOf(o.c)];"#,
        ["{}"], Rows(&[(r#"{"o": {"a": 2, "c": "x"}, "t": ["i64", "str"]}"#, None)]);
    a_key_beside_a_null_key_keeps_its_type: r#"o = {a: 1, c: null}; o = {a: 1.5, c: "x"};"#,
        ["{}"], Error(&["`o.a` is i64"]);
    o5_an_open_object_replaces_a_closed_one: r#"o = {a: 1}; let pairs = [{key: "a", value: "5"}, {key: "z", value: "y"}]; o := fromEntries(pairs);"#,
        ["{}"], Rows(&[(r#"{"o": {"a": "5", "z": "y"}}"#, None)]);
    o6_as_converts_the_value: r#"o = {a: 1}; let pairs = [{key: "a", value: "5"}, {key: "z", value: "y"}]; o = fromEntries(pairs) as {a: i64};"#,
        ["{}"], Rows(&[(r#"{"o": {"a": 5, "z": "y"}}"#, None)]);
    o7_a_converted_object_replaces_an_object: r#"o = {a: 1}; o = {b: "x"} as {b: str};"#,
        ["{}"], Rows(&[(r#"{"o": {"b": "x"}}"#, None)]);
    as_makes_one_value_an_array: r#"a = 7 as array<i64>; b = "7" as array<i64>; c = {x: "1"} as array<{x: i64}>; d = [1, 2] as array<array<i64>>;"#,
        ["{}"], Rows(&[(r#"{"a": [7], "b": [7], "c": [{"x": 1}], "d": [[1], [2]]}"#, None)]);
    as_makes_one_value_that_does_not_fit_an_array_of_null: "s: str; Object.assign($, json(_raw)) a = s as array<i64>;",
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#, "{}"],
        Rows(&[(r#"{"s": "x", "a": [null]}"#, Some(r#"s is "x", which could not convert to array<i64> in a"#)), (r#"{"s": "7", "a": [7]}"#, None), ("{}", None)]);

    // -- a refused element of an array is null on its own
    a_push_that_does_not_fit_is_null: r#"a = [1]; a = push(a, "x");"#,
        ["{}"], Rows(&[(r#"{"a": [1, null]}"#, Some("array<i64>"))]);
    as_makes_a_refused_element_null: r#"a = [1, "x", 3] as array<i64>;"#,
        ["{}"], Rows(&[(r#"{"a": [1, null, 3]}"#, Some("array<i64>"))]);
    a_declared_array_has_a_refused_element_null: r#"a: array<i64> = [1, "x"];"#,
        ["{}"], Rows(&[(r#"{"a": [1, null]}"#, Some("array<i64>"))]);
    an_objects_array_has_a_refused_element_null: r#"o = {a: [1, "x"], b: 2} as {a: array<i64>, b: i64};"#,
        ["{}"], Rows(&[(r#"{"o": {"a": [1, null], "b": 2}}"#, Some("array<i64>"))]);
    an_inner_array_has_a_refused_element_null: r#"a = [[1, "x"], [2]] as array<array<i64>>;"#,
        ["{}"], Rows(&[(r#"{"a": [[1, null], [2]]}"#, Some("array<array<i64>>"))]);
    an_object_in_an_array_has_a_refused_key_null: r#"a = [{k: 1}, {k: "x", m: 3}] as array<{k: i64, m: i64}>;"#,
        ["{}"], Rows(&[(r#"{"a": [{"k": 1}, {"m": 3}]}"#, Some("array<"))]);
    a_bad_variant_pushed: "let v = json(_raw).s; a = [1]; a = push(a, v);",
        [r#"{"s": "x"}"#, r#"{"s": "2"}"#], Rows(&[(r#"{"a": [1, null]}"#, Some("i64")), (r#"{"a": [1, 2]}"#, None)]);
    a_bad_variant_written_to_an_element: "let v = json(_raw).s; a = [1, 0]; a[1] = v;",
        [r#"{"s": "x"}"#, r#"{"s": "2"}"#], Rows(&[(r#"{"a": [1, null]}"#, Some("i64")), (r#"{"a": [1, 2]}"#, None)]);
    a_variants_array_has_a_refused_element_null: "a: array<i64> = json(_raw).xs;",
        [r#"{"xs": [1, "x", 3]}"#], Rows(&[(r#"{"a": [1, null, 3]}"#, Some("array<i64>"))]);
    a_parsers_array_has_a_refused_element_null: "Object.assign($, json(_raw) as {xs: array<i64>});",
        [r#"{"xs": [1, "x", 3]}"#], Rows(&[(r#"{"xs": [1, null, 3]}"#, Some("array<i64>"))]);

    as_makes_text_an_objects_text: r##"a = "42" as {"#text": i64};"##,
        ["{}"], Rows(&[(r##"{"a": {"#text": 42}}"##, None)]);
    as_refuses_text_an_object_does_not_name: r#"a = "42" as {x: i64};"#,
        ["{}"], Error(&["cannot coerce str to {x: i64}"]);

    // -- a write adds a field
    a_write_adds_a_field_after_csv: r#"Object.assign($, csv(_raw, ["a", "b"])) c = 1;"#,
        ["x,y"], Rows(&[(r#"{"a": "x", "b": "y", "c": 1}"#, None)]);
    a_write_adds_a_field_to_an_open_object: "Object.assign($, json(_raw) as {o: {a: i64}}); o.b = 2;",
        [r#"{"o": {"a": 1, "z": 9}}"#], Rows(&[(r#"{"o": {"a": 1, "z": 9, "b": 2}}"#, None)]);
    a_write_adds_a_field_to_a_closed_object: "o = {a: 1}; o.b = 2;",
        ["{}"], Rows(&[(r#"{"o": {"a": 1, "b": 2}}"#, None)]);
    a_write_fills_a_declared_field: "o = {a: 1}; o: {a: i64, b: i64} = o as {a: i64, b: i64}; o.b = 2;",
        ["{}"], Rows(&[(r#"{"o": {"a": 1, "b": 2}}"#, None)]);

    // -- objects: open and closed
    a_conversion_keeps_other_keys: "Object.assign($, json(_raw)) u = u as {name: str};",
        [USER], Rows(&[(r#"{"u": {"name": "a", "age": 3}}"#, None)]);
    a_conversion_of_a_parse_keeps_other_keys: "Object.assign($, json(_raw) as {u: {name: str}});",
        [USER], Rows(&[(r#"{"u": {"name": "a", "age": 3}}"#, None)]);
    an_argument_keeps_the_keys_its_type_does_not_name:
        "Object.assign($, json(_raw)) function n(p: {name: str}): array<str> { return keys(p); } u: {name: str, ...} = u as {name: str, ...}; x = n(u);",
        [USER], Rows(&[(r#"{"u": {"name": "a", "age": 3}, "x": ["name", "age"]}"#, None)]);
    a_conversion_keeps_other_keys_in_an_array: "Object.assign($, json(_raw) as {o: array<{a: i64}>}); c = o as array<{a: i64}>;",
        [r#"{"o": [{"a": 1, "z": 9}, {"z": 9}]}"#, r#"{"o": [{"a": 2}]}"#, r#"{"o": []}"#],
        Rows(&[(r#"{"o": [{"a": 1, "z": 9}, {"z": 9}], "c": [{"a": 1, "z": 9}, {"z": 9}]}"#, None), (r#"{"o": [{"a": 2}], "c": [{"a": 2}]}"#, None), (r#"{"o": [], "c": []}"#, None)]);
    a_conversion_keeps_other_keys_at_every_depth: "Object.assign($, json(_raw) as {o: array<{x: {a: i64}}>}); c = o as array<{x: {a: i64}}>;",
        [r#"{"o": [{"x": {"a": 1, "z": 9}}]}"#], Rows(&[(r#"{"o": [{"x": {"a": 1, "z": 9}}], "c": [{"x": {"a": 1, "z": 9}}]}"#, None)]);
    a_conversion_keeps_other_keys_within_an_expression: "Object.assign($, json(_raw) as {o: {a: i64}}); k = keys(o as {a: i64}); c = [o as {a: i64}];",
        [r#"{"o": {"a": 1, "z": 9}}"#], Rows(&[(r#"{"o": {"a": 1, "z": 9}, "k": ["a", "z"], "c": [{"a": 1, "z": 9}]}"#, None)]);
    a_closed_object_passes_as_open:
        r#"function n(p: {name: str, ...}): str { return p.name; } o = {name: "a"}; x = n(o);"#,
        ["{}"], Rows(&[(r#"{"o": {"name": "a"}, "x": "a"}"#, None)]);
    a_field_may_have_the_key_dots: r#"o = {a: 1}; o["..."] = 2;"#,
        ["{}"], Rows(&[(r#"{"o": {"a": 1, "...": 2}}"#, None)]);
    a_path_may_have_the_key_dots: r#"Object.assign($, json(_raw)); a["..."].b = 1;"#,
        [r#"{"a": {"q": 7}}"#], Rows(&[(r#"{"a": {"q": 7, "...": {"b": 1}}}"#, None)]);
    a_read_of_the_key_dots: r#"Object.assign($, json(_raw)); x = a["..."];"#,
        ["{}", r#"{"a": {"q": 7, "...": 5}}"#], Rows(&[("{}", None), (r#"{"a": {"q": 7, "...": 5}, "x": 5}"#, None)]);
    a_read_under_the_key_dots: r#"Object.assign($, json(_raw)); x = a["..."].b;"#,
        ["{}", r#"{"a": {"q": 7, "...": {"b": 5}}}"#], Rows(&[("{}", None), (r#"{"a": {"q": 7, "...": {"b": 5}}, "x": 5}"#, None)]);
    a_delete_under_the_key_dots: r#"Object.assign($, json(_raw)); delete(a["..."].b);"#,
        [r#"{"a": {"q": 7, "...": {"b": 5, "c": 6}}}"#], Rows(&[(r#"{"a": {"q": 7, "...": {"c": 6}}}"#, None)]);
    a_computed_key_under_the_key_dots: r#"k: str; Object.assign($, json(_raw)); a["..."][k] = 1;"#,
        [r#"{"k": "b", "a": {"q": 7}}"#], Rows(&[(r#"{"k": "b", "a": {"q": 7, "...": {"b": 1}}}"#, None)]);
    a_declaration_of_the_key_dots: r#"Object.assign($, json(_raw)); a["..."]: i64;"#,
        [r#"{"a": {"q": 7, "...": 5}}"#], Rows(&[(r#"{"a": {"q": 7, "...": 5}}"#, None)]);
    an_arrow_may_read_the_key_dots: r#"Object.assign($, json(_raw)); x = [1].map(e => a["..."]);"#,
        [r#"{"a": {"q": 7, "...": 5}}"#], Rows(&[(r#"{"a": {"q": 7, "...": 5}, "x": [5]}"#, None)]);
    a_literal_may_have_the_key_dots: r#"o = {"...": 1};"#,
        ["{}"], Rows(&[(r#"{"o": {"...": 1}}"#, None)]);
    a_type_may_have_the_key_dots: r#"o: {"...": i64} = json(_raw);"#,
        [r#"{"...": 5, "q": 7}"#], Rows(&[(r#"{"o": {"...": 5, "q": 7}}"#, None)]);
    a_record_with_the_key_dots_keeps_it: "Object.assign($, json(_raw));",
        [r#"{"...": 5, "q": 7}"#], Rows(&[(r#"{"...": 5, "q": 7}"#, None)]);
    a_key_in_the_data_may_be_named_as_the_unclaimed_fields_are: "Object.assign($, json(_raw)); p.q = 1;",
        [r#"{"...": 5, "p": {"...": 2}}"#], Rows(&[(r#"{"...": 5, "p": {"...": 2, "q": 1}}"#, None)]);
    the_records_unclaimed_fields_are_not_read_by_their_name:
        r#"Object.assign($, json(_raw) as {a: i64}); x = $["..."];"#,
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"a": 1, "b": 2}"#, None)]);
    undeclared_reads_the_unclaimed_fields: "Object.assign($, json(_raw) as {a: i64}); y = undeclared($); delete(b);",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"a": 1, "y": {"b": 2}}"#, None)]);
    a_value_converted_to_a_variant_keeps_its_name_in_an_exception:
        r#"v: str; Object.assign($, json(_raw)); x: i64 = (v as variant); delete(v);"#,
        [r#"{"v": "big"}"#], Rows(&[("{}", Some(r#"v is "big", which could not convert to i64 in x"#))]);
    a_closed_object_has_only_its_fields: "o = {a: 1}; y = o.b;",
        ["{}"], Error(&["`o.b`"]);
    an_object_set_to_null_has_only_its_fields: "o = {a: 1}; o = null; y = o.b;",
        ["{}"], Error(&["`o.b`"]);
    a_closed_object_declared_with_no_value_has_only_its_fields: "o: {a: i64}; y = o.b;",
        ["{}"], Error(&["`o.b`"]);
    a_null_over_an_open_object_leaves_none_of_its_other_keys: r#"o = json(_raw) as {a: i64}; o = null; o.b = 1;"#,
        [r#"{"a": 1, "z": 9}"#], Rows(&[(r#"{"o": {"b": 1}}"#, None)]);
    an_open_root_reads_an_undeclared_key: "Object.assign($, json(_raw)) y: str = $.k as str;",
        [r#"{"k": "z"}"#], Rows(&[(r#"{"k": "z", "y": "z"}"#, None)]);

    // -- paths and writes
    a_dotted_path_reads_a_key: "Object.assign($, json(_raw)) y: i64 = $.a.b as i64;", [AB], AB_Y;

    // -- a key is a key: a dot in data is a character, a dot in code is a path step
    a_computed_key_reads_an_object_wherever_it_is: "Object.assign($, json(_raw) as {f: bool, p: array<{k: i64}>, k: str}); a = p[0][k]; b = (f ? {k: 1} : {j: 2})[k];",
        [r#"{"p": [{"k": 5, "m": 7}], "k": "m", "f": true}"#, r#"{"p": [{"k": 5}], "k": "k", "f": true}"#],
        Rows(&[(r#"{"p": [{"k": 5, "m": 7}], "k": "m", "f": true, "a": 7}"#, None), (r#"{"p": [{"k": 5}], "k": "k", "f": true, "a": 5, "b": 1}"#, None)]);
    an_object_is_null_where_all_it_has_is_null: "Object.assign($, json(_raw)) o = {a: v, b: {c: null}}; x = o == null; y = isNull({...o, d: v}); z = {} != null;",
        ["{}", r#"{"v": 1}"#], Rows(&[(r#"{"x": true, "y": true, "z": false}"#, None), (r#"{"v": 1, "o": {"a": 1}, "x": false, "y": false, "z": false}"#, None)]);
    a_kubernetes_label_reads_by_its_key: r#"Object.assign($, json(_raw)) name = labels["app.kubernetes.io/name"];"#,
        [K8S], Rows(&[(r#"{"labels": {"app": "cart", "app.kubernetes.io/name": "cart"}, "name": "cart"}"#, None)]);
    brackets_are_one_key_and_dots_a_path: r#"Object.assign($, json(_raw)) a = $["x.y"]; b = x.y; c = $["x"]["y"];"#,
        [r#"{"x.y": 1, "x": {"y": 2}}"#], Rows(&[(r#"{"x.y": 1, "x": {"y": 2}, "a": 1, "b": 2, "c": 2}"#, None)]);
    kv_splits_a_dotted_key: "Object.assign($, kv(_raw))",
        ["a.b=1 a.c=2"], Rows(&[(r#"{"a": {"b": "1", "c": "2"}}"#, None)]);
    kv_keys_that_contradict_are_marked: "Object.assign($, kv(_raw))",
        ["a=1 a.b=2"], Rows(&[(r#"{"a": {"b": "2"}}"#, Some(r#"_raw.a.b contradicts a key before it; the later was kept"#))]);
    a_key_repeated_in_an_array_element_is_marked: "Object.assign($, json(_raw))",
        [r#"{"a": [{"k": 1, "k": 2}]}"#], Rows(&[(r#"{"a": [{"k": 2}]}"#, Some(r#"_raw.a.k contradicts a key before it; the later was kept"#))]);
    a_flat_json_key_stays_one_key: "geo: {city: str}; Object.assign($, json(_raw))",
        [r#"{"geo.city": "Oslo"}"#], Rows(&[(r#"{"geo.city": "Oslo"}"#, None)]);
    split_dots_nests_a_flat_json_key: "geo: {city: str}; Object.assign($, json(_raw, {splitDots: true}))",
        [r#"{"geo.city": "Oslo"}"#], Rows(&[(r#"{"geo": {"city": "Oslo"}}"#, None)]);
    a_dotted_key_is_renamed_by_its_key: r#"Object.assign($, json(_raw)) labels["app_kubernetes_io/name"] = labels["app.kubernetes.io/name"]; labels["app.kubernetes.io/name"] = null;"#,
        [K8S], Rows(&[(r#"{"labels": {"app": "cart", "app_kubernetes_io/name": "cart"}}"#, None)]);
    a_key_holding_brackets_is_one_key: r#"a: array<i64>; Object.assign($, json(_raw)) x = $["a[0]"]; y = a[0];"#,
        [r#"{"a[0]": 1, "a": [7]}"#], Rows(&[(r#"{"a[0]": 1, "a": [7], "x": 1, "y": 7}"#, None)]);
    a_computed_key_is_one_key: r#"Object.assign($, json(_raw)) let k = "a.b"; x = $[k];"#,
        [r#"{"a.b": 1, "a": {"b": 2}}"#], Rows(&[(r#"{"a.b": 1, "a": {"b": 2}, "x": 1}"#, None)]);
    split_dots_splits_keys_inside_a_declared_object: "geo: {loc: {lat: f64}}; Object.assign($, json(_raw, {splitDots: true}))",
        [r#"{"geo": {"loc.lat": 1.5}}"#], Rows(&[(r#"{"geo": {"loc": {"lat": 1.5}}}"#, None)]);
    split_dots_splits_keys_inside_an_open_object: "g: {...}; Object.assign($, json(_raw, {splitDots: true}))",
        [r#"{"g": {"a.b": 1}}"#], Rows(&[(r#"{"g": {"a": {"b": 1}}}"#, None)]);
    a_csv_header_is_a_path: r#"Object.assign($, csv(_raw, ["src.ip", "bytes"]))"#,
        ["1.2.3.4,10"], Rows(&[(r#"{"src": {"ip": "1.2.3.4"}, "bytes": "10"}"#, None)]);
    a_csv_header_without_split_dots_is_one_key: r#"Object.assign($, csv(_raw, ["src.ip", "bytes"], {splitDots: false}))"#,
        ["1.2.3.4,10"], Rows(&[(r#"{"src.ip": "1.2.3.4", "bytes": "10"}"#, None)]);
    a_grok_capture_name_is_a_path: r#"Object.assign($, grok(_raw, ["%{IP:src.ip}"]))"#,
        ["1.2.3.4"], Rows(&[(r#"{"src": {"ip": "1.2.3.4"}}"#, None)]);
    a_grok_capture_name_without_split_dots_is_one_key: r#"Object.assign($, grok(_raw, ["%{IP:src.ip}"], {splitDots: false}))"#,
        ["1.2.3.4"], Rows(&[(r#"{"src.ip": "1.2.3.4"}"#, None)]);
    a_write_under_an_object_keeps_the_rest: "Object.assign($, json(_raw)) a.b = 5;",
        [ABC], Rows(&[(r#"{"a": {"b": 5, "c": 2}}"#, None)]);
    a_write_under_a_key_with_no_object_makes_one_and_raises: "Object.assign($, json(_raw)) a.b = 5;",
        [r#"{"a": 3}"#], Rows(&[(r#"{"a": {"b": 5}}"#, Some("3, which could not convert to {...} in a"))]);
    delete_removes_a_path: "Object.assign($, json(_raw)) delete(a.b);",
        [ABC], Rows(&[(r#"{"a": {"c": 2}}"#, None)]);
    a_scalar_has_no_fields: "x = 1; x.y = 2;",
        ["{}"], Error(&["`x`"]);

    // -- guards, presence, spreads and moves
    a_guarded_write_runs_only_on_its_rows: "f: bool; Object.assign($, json(_raw)) if (f) x = 1;",
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"f": true, "x": 1}"#, None), (r#"{"f": false}"#, None)]);
    presence_takes_a_variant: r#"Object.assign($, json(_raw)) y: str = $.a ?? "none";"#,
        ["{}", r#"{"a": "z"}"#], Rows(&[(r#"{"y": "none"}"#, None), (r#"{"a": "z", "y": "z"}"#, None)]);
    a_later_spread_wins: "let p = {a: 1, b: 2}; let q = {b: 3}; o = {...p, ...q};",
        ["{}"], Rows(&[(r#"{"o": {"a": 1, "b": 3}}"#, None)]);
    a_rename_is_a_move: "Object.assign($, json(_raw)) let t = a.b; delete(a.b); a.d = t;",
        [ABC], Rows(&[(r#"{"a": {"c": 2, "d": 1}}"#, None)]);
    drop_removes_a_row: r#"Object.assign($, json(_raw) as {level: str}); if (level == "debug") drop();"#,
        [r#"{"level": "debug"}"#, r#"{"level": "info"}"#], Rows(&[(r#"{"level": "info"}"#, None)]);

    // -- the serializer and what a write leaves
    a_declared_key_is_written_once: "Object.assign($, json(_raw) as {a: str});",
        [r#"{"z": 1, "a": "x"}"#], Rows(&[(r#"{"a": "x", "z": 1}"#, None)]);
    a_null_write_takes_a_key_out: "Object.assign($, json(_raw)) a = null;",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"b": 2}"#, None)]);
    a_guarded_first_write_keeps_the_records_key: "f: bool; Object.assign($, json(_raw)) if (f) { a.b = 5; }",
        [r#"{"f": true, "a": {"b": "1"}}"#, r#"{"f": false, "a": {"b": "1"}}"#, r#"{"f": false, "a": {"b": "x"}}"#],
        Rows(&[(r#"{"f": true, "a": {"b": 5}}"#, None), (r#"{"f": false, "a": {"b": "1"}}"#, None), (r#"{"f": false, "a": {"b": "x"}}"#, None)]);
    a_field_written_in_an_if_is_a_variant_until_it_is_typed:
        "f: bool; Object.assign($, json(_raw)); if (f) { n = 5; } n: i64 = n as i64; m = n + 1; delete(f);",
        [r#"{"f": true, "n": "x"}"#, r#"{"f": false, "n": "007"}"#, r#"{"f": false, "n": "x"}"#],
        Rows(&[(r#"{"n": 5, "m": 6}"#, None), (r#"{"n": 7, "m": 8}"#, None), ("{}", Some(r#""x", which could not convert to i64 in n"#))]);
    a_field_written_in_an_if_is_refused_where_a_type_is_needed:
        "f: bool; Object.assign($, json(_raw)); if (f) { n = 5; } m = n + 1;",
        [r#"{"f": true}"#], Error(&["`n` is a variant"]);
    a_field_keeps_a_value_of_any_type_on_the_rows_no_write_runs_on:
        "f: bool; ks: array<i64>; Object.assign($, json(_raw)); if (f) { a = 5; b = \"x\"; c = [1]; d = {n: null}; } for (let k of ks) { e = k; } delete(f, ks);",
        [
            r#"{"f": false, "ks": [], "a": 1.5, "b": {"q": 1}, "c": ["x"], "d": {"n": 1, "z": 2}, "e": "007"}"#,
            r#"{"f": true, "ks": [1, 2], "a": 1.5, "b": {"q": 1}, "c": ["x"], "d": {"n": 1, "z": 2}, "e": "007"}"#
        ],
        Rows(&[
            (r#"{"a": 1.5, "b": {"q": 1}, "c": ["x"], "d": {"n": 1, "z": 2}, "e": "007"}"#, None),
            (r#"{"a": 5, "b": "x", "c": [1], "e": 2}"#, None),
        ]);
    a_field_every_branch_writes_has_the_type_of_the_writes:
        "f: bool; g: bool; s: str; Object.assign($, json(_raw)); if (f) { n = 1; } else if (g) { n = 2; } else { n = 3; } try { t = parseInt(s); } catch { t = 0; } switch (n) { case 1: w = 1; break; default: w = 2; } if (f) { o = {a: 1}; } else { o = {a: 2}; } m = n + t + w + o.a; delete(f, g, s);",
        [r#"{"f": true, "s": "5", "n": 9, "o": {"z": 1}}"#, r#"{"g": true, "s": "x"}"#, r#"{"s": "7", "w": 9}"#],
        Rows(&[
            (r#"{"n": 1, "t": 5, "w": 1, "o": {"a": 1}, "m": 8}"#, None),
            (r#"{"n": 2, "t": 0, "w": 2, "o": {"a": 2}, "m": 6}"#, None),
            (r#"{"n": 3, "t": 7, "w": 2, "o": {"a": 2}, "m": 14}"#, None),
        ]);
    a_field_some_path_leaves_keeps_its_value_there:
        "f: bool; g: bool; s: str; xs: array<i64>; Object.assign($, json(_raw)); if (f) { a = 1; } else if (g) { a = 2; } for (let x of xs) { if (x > 1) { b = 1; } else { b = 2; } } try { c = parseInt(s); } catch { d = 0; } delete(f, g, s, xs);",
        [r#"{"s": "x", "xs": [], "a": "07", "b": "07", "c": "07", "d": "07"}"#, r#"{"f": true, "s": "5", "xs": [2], "a": "07", "b": "07", "c": "07", "d": "07"}"#],
        Rows(&[
            (r#"{"a": "07", "b": "07", "c": "07", "d": 0}"#, None),
            (r#"{"a": 1, "b": 1, "c": 5, "d": "07"}"#, None),
        ]);
    a_merge_in_every_branch_keeps_a_value_it_has_none_for:
        "f: bool; s: str; Object.assign($, json(_raw)); if (f) { Object.assign($, {n: s as i64}); } else { Object.assign($, {n: 2}); } delete(f, s);",
        [r#"{"f": true, "n": "07"}"#, r#"{"f": true, "s": "5", "n": "07"}"#, r#"{"f": false, "n": "07"}"#],
        Rows(&[(r#"{"n": "07"}"#, None), (r#"{"n": 5}"#, None), (r#"{"n": 2}"#, None)]);
    a_parse_and_a_lookup_give_a_variant_field_the_type_they_find:
        "s: str; Object.assign($, json(_raw)); x: variant = null; y: variant = null; z: variant = null; Object.assign($, grok(s, [\"%{INT:x}\"])); Object.assign($, lookup(\"codes\", s, {column: \"code\", fields: {y: \"level\", z: \"code\"}})); delete(s);",
        [r#"{"s": "404"}"#], Rows(&[(r#"{"x": 404, "y": 4, "z": "404"}"#, None)]);
    a_type_stated_in_an_if_leaves_the_rows_it_skips:
        "f: bool; Object.assign($, json(_raw)); if (f) { n: i64 = 5; m = n + 1; } delete(f);",
        [r#"{"f": false, "n": "7"}"#, r#"{"f": true, "n": "7"}"#],
        Rows(&[(r#"{"n": "7"}"#, None), (r#"{"n": 5, "m": 6}"#, None)]);
    a_type_stated_after_an_if_converts_every_row:
        "f: bool; Object.assign($, json(_raw)); if (f) { n: i64 = 5; } n: i64 = n as i64; m = n + 1; delete(f);",
        [r#"{"f": false, "n": "7"}"#], Rows(&[(r#"{"n": 7, "m": 8}"#, None)]);
    a_copy_of_a_local_before_a_guarded_write_of_a_new_key_lacks_it:
        "g: bool; Object.assign($, json(_raw)); let o = {b: 1}; if (g) { y = o; o.c = 2; w = o.c; }",
        [r#"{"g": true}"#, r#"{"g": false}"#],
        Rows(&[(r#"{"g": true, "y": {"b": 1}, "w": 2}"#, None), (r#"{"g": false}"#, None)]);
    a_copy_of_a_local_in_the_other_branch_lacks_the_key:
        "g: bool; Object.assign($, json(_raw)); let o = {b: 1}; if (g) { y = [{...o}]; } else { o.c = 2; w = o.c; }",
        [r#"{"g": true}"#, r#"{"g": false}"#],
        Rows(&[(r#"{"g": true, "y": [{"b": 1}]}"#, None), (r#"{"g": false, "w": 2}"#, None)]);
    a_read_of_a_locals_key_before_its_first_write_is_refused:
        "g: bool; Object.assign($, json(_raw)); let o = {b: 1}; if (g) { x = o.c; o.c = 2; }",
        [r#"{"g": true}"#], Error(&["`o.c` is not a field"]);
    a_keyed_write_to_a_new_name_makes_an_object: "Object.assign($, json(_raw)) let k: str = $.k as str; o[k] = 1;",
        [r#"{"k": "x"}"#], Rows(&[(r#"{"k": "x", "o": {"x": 1}}"#, None)]);
    a_first_keyed_write_keeps_the_objects_other_keys: "Object.assign($, json(_raw)) let k: str = $.k as str; o[k] = 9; o.p[k] = 8;",
        [r#"{"k": "x", "o": {"z": 1, "p": {"y": 2}}}"#, r#"{"k": "z", "o": {"z": 1}}"#, r#"{"k": "x", "o": 7}"#],
        Rows(&[
            (r#"{"k": "x", "o": {"z": 1, "x": 9, "p": {"y": 2, "x": 8}}}"#, None),
            (r#"{"k": "z", "o": {"z": 9, "p": {"z": 8}}}"#, None),
            (r#"{"k": "x", "o": {"x": 9, "p": {"x": 8}}}"#, Some("7, which could not convert to {...} in o")),
        ]);
    a_keyed_write_keeps_a_value_on_the_rows_it_skips:
        "f: bool; ks: array<str>; Object.assign($, json(_raw)); let k = \"k\"; if (f) { o[k] = 9; p.in[k] = 9; } for (let x of ks) { q[x] = 9; } delete(f, ks);",
        [
            r#"{"f": false, "ks": [], "o": 7, "p": {"in": "text"}, "q": [1]}"#,
            r#"{"f": true, "ks": ["a", "b"], "o": 7, "p": {"in": "text"}, "q": [1]}"#,
            r#"{"f": false, "ks": [], "o": {"z": 1}, "q": {"z": 1}}"#
        ],
        Rows(&[
            (r#"{"o": 7, "p": {"in": "text"}, "q": [1]}"#, None),
            (
                r#"{"o": {"k": 9}, "p": {"in": {"k": 9}}, "q": {"a": 9, "b": 9}}"#,
                Some(r#"7, which could not convert to {...} in o; p.in is "text", which could not convert to {...} in p.in; q is [1], which could not convert to {...} in q"#)
            ),
            (r#"{"o": {"z": 1}, "q": {"z": 1}}"#, None),
        ]);
    a_parse_in_an_if_keeps_a_value_on_the_rows_it_skips:
        "f: bool; s: str; Object.assign($, json(_raw)); if (f) { o = json(s); } delete(f, s);",
        [
            r#"{"f": false, "s": "{\"a\": 1}", "o": 7}"#,
            r#"{"f": false, "s": "{\"a\": 1}", "o": "text"}"#,
            r#"{"f": true, "s": "{\"a\": 1}", "o": 7}"#
        ],
        Rows(&[(r#"{"o": 7}"#, None), (r#"{"o": "text"}"#, None), (r#"{"o": {"a": 1}}"#, None)]);
    an_object_write_keeps_the_other_keys_on_the_rows_it_skips:
        "f: bool; ks: array<str>; Object.assign($, json(_raw)); if (f) { o = {a: 5}; p.in = {a: 5}; e = {}; } for (let x of ks) { q = {a: x}; } delete(f, ks);",
        [
            r#"{"f": false, "ks": [], "o": {"z": 1}, "p": {"in": {"z": 1}, "y": 2}, "e": {"z": 1}, "q": {"z": 1}}"#,
            r#"{"f": true, "ks": ["b"], "o": {"z": 1}, "p": {"in": {"z": 1}, "y": 2}, "e": {"z": 1}, "q": {"z": 1}}"#,
            r#"{"f": false, "ks": [], "o": 7, "p": {"in": "text"}, "e": [1], "q": 1.5}"#
        ],
        Rows(&[
            (r#"{"o": {"z": 1}, "p": {"in": {"z": 1}, "y": 2}, "e": {"z": 1}, "q": {"z": 1}}"#, None),
            (r#"{"o": {"a": 5}, "p": {"in": {"a": 5}, "y": 2}, "q": {"a": "b"}}"#, None),
            (r#"{"o": 7, "p": {"in": "text"}, "e": [1], "q": 1.5}"#, None),
        ]);
    an_object_written_in_an_if_is_a_variant_after_it:
        "f: bool; Object.assign($, json(_raw)); if (f) { o = {a: 5}; } r = typeOf(o);",
        [r#"{"f": false, "o": {"a": 1, "z": 1}}"#, r#"{"f": false, "o": [1]}"#, r#"{"f": true, "o": [1]}"#],
        Rows(&[
            (r#"{"f": false, "o": {"a": 1, "z": 1}, "r": "object"}"#, None),
            (r#"{"f": false, "o": [1], "r": "array"}"#, None),
            (r#"{"f": true, "o": {"a": 5}, "r": "object"}"#, None),
        ]);
    a_keyed_write_to_a_deleted_name_starts_with_no_keys:
        "Object.assign($, json(_raw)) let k: str = $.k as str; let l = {a: 1}; delete(l); l[k] = 1; r = l; delete(o); o[k] = 9;",
        [r#"{"k": "x", "l": {"z": 1}, "o": {"z": 1}}"#],
        Rows(&[(r#"{"k": "x", "l": {"z": 1}, "r": {"x": 1}, "o": {"x": 9}}"#, None)]);
    a_variant_holds_a_datetime_exactly:
        r#"f: bool; Object.assign($, json(_raw)) let t = "2026-09-30T12:00:00Z" as datetime; let v = f ? t : 0; w: datetime = v;"#,
        [r#"{"f": true}"#], Rows(&[(r#"{"f": true, "w": "2026-09-30T12:00:00.000000Z"}"#, None)]);
    a_move_leaves_nothing_under_the_old_name: "Object.assign($, json(_raw)) let t = a; delete(a); c = t;",
        [AB], Rows(&[(r#"{"c": {"b": 1}}"#, None)]);

    // -- the record is a target
    a_record_write_replaces_the_record: "Object.assign($, json(_raw)) $ = {x: $.a};",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"x": 1}"#, None)]);
    a_record_write_may_spread_the_record: "Object.assign($, json(_raw)) $ = {...$, x: 1}; delete(a);",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"b": 2, "x": 1}"#, None)]);
    a_record_write_takes_an_object: "Object.assign($, json(_raw)) r: {...} = $.a as {...}; $ := r;",
        [AB], Rows(&[(r#"{"b": 1}"#, None)]);

    // -- a failure is caught
    a_catch_runs_on_the_rows_the_body_marked: "Object.assign($, json(_raw) as {log: str}); m: str = null as str; try { app: {msg: str, ...} = json(log); m = app.msg; } catch { m = log; }",
        [r#"{"log": "plain text"}"#, r#"{"log": "{\"msg\": \"hi\"}"}"#],
        Rows(&[
            (r#"{"log": "plain text", "m": "plain text"}"#, None),
            (r#"{"log": "{\"msg\": \"hi\"}", "app": {"msg": "hi"}, "m": "hi"}"#, None),
        ]);
    a_catch_binds_the_failure_naming_its_path: "a: i64; try { Object.assign($, json(_raw)) } catch (e) { bad = test(e.message, / in a$/); }",
        [r#"{"a": "x"}"#], Rows(&[(r#"{"bad": true}"#, None)]);
    a_catch_binds_the_kind_and_the_message: r#"s: str; Object.assign($, json(_raw)) k: str = null as str; b: bool = false as bool; try { n: i64 = parseInt(s); } catch (e) { k = e.kind; b = test(e.message, / in n$/); }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "k": "CoercionRefused", "b": true}"#, None)]);
    a_decode_that_replaces_bytes_marks_the_row: r#"t = decode(encode("é", "windows-1252"), "utf-8");"#,
        [r#"{}"#], Rows(&[(r#"{"t": "\ufffd"}"#, Some("held bytes that are not UTF-8, replaced with U+FFFD"))]);
    a_typed_catch_takes_a_kind_it_names: r#"s: str; Object.assign($, json(_raw)) m: str = null as str; try { n: i64 = parseInt(s); } catch (e: NaN | CoercionRefused) { m = "caught"; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": "caught"}"#, None)]);
    a_typed_catch_passes_another_kind_to_the_policy: r#"s: str; Object.assign($, json(_raw)) m: str = null as str; try { n: i64 = parseInt(s); } catch (e: NaN) { m = "caught"; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x"}"#, Some(r#"s is "x", which could not convert to i64 in n"#))]);
    a_typed_catch_passes_another_kind_to_the_outer_catch: r#"s: str; Object.assign($, json(_raw)) m: str = null as str; try { try { o: {v: f64, ...} = json(s); } catch (e: Overflow) { m = "inner"; } m = "after"; } catch (e) { m = e.kind; }"#,
        [r#"{"s": "{\"v\": NaN}"}"#], Rows(&[(r#"{"s": "{\"v\": NaN}", "m": "NaN"}"#, None)]);
    a_typed_catch_clears_only_the_kinds_it_names: r#"k: str = null as str; try { Object.assign($, json(_raw)) } catch (e: NaN) { k = e.kind; }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some("_raw.a contradicts"))]);
    a_typed_catch_that_continues_gives_back_the_other_kinds: r#"k: str = null as str; for (let x of [1]) { try { Object.assign($, json(_raw)) } catch (e: NaN) { k = e.kind; continue; } }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some("_raw.a contradicts"))]);
    a_typed_catch_that_returns_gives_back_the_other_kinds: r#"function f(s: str): str { try { let o = json(s); } catch (e: NaN) { return e.kind; } return "none"; } k = f(_raw);"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some("a contradicts"))]);
    a_typed_catch_that_breaks_gives_back_the_other_kinds: r#"k: str = null as str; for (let x of [1]) { try { Object.assign($, json(_raw)) } catch (e: NaN) { k = e.kind; break; } }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some("_raw.a contradicts"))]);
    a_catch_that_continues_leaves_the_next_catch_its_kinds: r#"k: str = null as str; m: str = null as str; for (let x of [1]) { try { Object.assign($, json(_raw)) } catch (e: NaN) { k = e.kind; continue; } catch (f: KeyContradiction) { m = f.kind; } }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some("_raw.a contradicts"))]);
    a_typed_catch_binds_the_first_kind_it_names: r#"k: str = null as str; b: bool = false as bool; try { Object.assign($, json(_raw)) } catch (e: KeyContradiction) { k = e.kind; b = test(e.message, /^_raw\.a contradicts/); }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"k": "KeyContradiction", "b": true}"#, Some("_raw held a number no f64 holds"))]);
    // The parse raises `NaN`, so the merge does not happen. The statement runs to its end on the row, so `a` raises too,
    // and the `catch` takes only the kind it names.
    a_parse_that_raises_in_a_try_is_not_merged: r#"a: i64; k: str = null as str; try { Object.assign($, json(_raw)) } catch (e: NaN) { k = e.kind; }"#,
        [r#"{"a": "x", "b": 1, "v": NaN}"#], Rows(&[(r#"{"k": "NaN"}"#, Some(r#""x", which could not convert to i64 in a"#))]);
    // With no prior value, `a` stays unwritten on the record the parse fails on.
    a_failed_parse_writes_no_declared_field: r#"a: i64; try { Object.assign($, json(_raw)) } catch (e) { c = 1; }"#,
        [r#"{"a": 5,"#], Rows(&[(r#"{"c": 1}"#, None)]);
    a_failed_parse_merges_no_undeclared_key: r#"try { Object.assign($, json(_raw)) } catch (e) { c = 1; }"#,
        [r#"{"b": 5,"#, r#"{"b": 5}"#], Rows(&[(r#"{"c": 1}"#, None), (r#"{"b": 5}"#, None)]);
    a_failed_parse_keeps_a_deleted_key_out: r#"Object.assign($, json(_raw) as {s: str}); delete(b); try { Object.assign($, json(s)) } catch (e) { c = 1; }"#,
        [r#"{"s": "{\"b\": 5,", "b": 1}"#, r#"{"s": "{\"b\": 5}", "b": 1}"#],
        Rows(&[(r#"{"s": "{\"b\": 5,", "c": 1}"#, None), (r#"{"s": "{\"b\": 5}", "b": 5}"#, None)]);
    a_failed_parse_in_a_loop_merges_no_undeclared_key: r#"for (let x of [1]) { try { Object.assign($, json(_raw)) } catch (e) { c = 1; } }"#,
        [r#"{"b": 5,"#, r#"{"b": 5}"#], Rows(&[(r#"{"c": 1}"#, None), (r#"{"b": 5}"#, None)]);
    a_failed_parse_in_a_tried_loop_merges_no_undeclared_key: r#"try { for (let x of [1]) { Object.assign($, json(_raw)) } } catch (e) { c = 1; }"#,
        [r#"{"b": 5,"#, r#"{"b": 5}"#], Rows(&[(r#"{"c": 1}"#, None), (r#"{"b": 5}"#, None)]);
    a_failed_parse_leaves_a_declared_field_its_prior: r#"a: i64 = 0; try { Object.assign($, json(_raw)) } catch (e) { c = 1; }"#,
        [r#"{"a": 5,"#, r#"{"a": 5}"#], Rows(&[(r#"{"a": 0, "c": 1}"#, None), (r#"{"a": 5}"#, None)]);
    a_caught_exception_is_not_written: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e) { e.kind = "x"; }"#,
        [r#"{}"#], Error(&["`e.kind`"]);
    a_name_that_shadows_a_caught_exception_is_written: r#"s: str; Object.assign($, json(_raw)) m: i64 = 0; try { n: i64 = parseInt(s); } catch (e) { m = map([1], (e) => { e = e + 1; e })[0]; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": 2}"#, None)]);
    a_local_that_shadows_a_caught_exception_is_written: r#"s: str; Object.assign($, json(_raw)) m: i64 = 0; try { n: i64 = parseInt(s); } catch (e) { let e = 0; e = 1; m = e; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": 1}"#, None)]);
    a_throw_with_no_outer_catch_leaves_the_exception_on_the_row: r#"s: str; Object.assign($, json(_raw)) m: str = null as str; try { n: i64 = parseInt(s); } catch (e) { m = "seen"; throw e; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#],
        Rows(&[(r#"{"s": "x", "m": "seen"}"#, Some(r#"s is "x", which could not convert to i64 in n"#)), (r#"{"s": "7", "n": 7}"#, None)]);
    a_throw_reaches_the_outer_catch: r#"s: str; Object.assign($, json(_raw)) m: str = null as str; try { try { n: i64 = parseInt(s); } catch (e) { throw e; } m = "after"; } catch (f) { m = f.kind; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": "CoercionRefused"}"#, None)]);
    a_throw_takes_only_a_caught_name: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e) { throw s; }"#,
        [r#"{}"#], Error(&["`throw s`", "`catch`"]);
    a_typed_catch_names_a_kind: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e: Nope) { }"#,
        [r#"{}"#], Error(&["`Nope`", "`NaN`"]);
    a_typed_catch_does_not_name_a_kind_1_5_0_had: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e: UnparsableField) { }"#,
        [r#"{}"#], Error(&["`UnparsableField` is no exception kind", "`CoercionRefused`"]);
    a_typed_catch_does_not_name_an_encoding_kind: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e: NaN | InvalidUtf8) { }"#,
        [r#"{}"#], Error(&["`InvalidUtf8`", "encoding"]);
    a_throw_inside_a_loop_in_its_catch_is_refused: r#"Object.assign($, json(_raw) as {lines: array<str>}); try { $.v = parseInt(lines[0]); } catch (e) { for (let s of lines) { throw e; } }"#,
        [r#"{}"#], Error(&["`throw e`", "loop"]);
    two_typed_catches_each_take_their_own_kind: r#"a: i64; m: str = null as str; try { Object.assign($, json(_raw)) } catch (e: NaN) { m = e.kind; } catch (f: CoercionRefused) { m = f.kind; }"#,
        [r#"{"v": NaN}"#, r#"{"a": "x"}"#],
        Rows(&[(r#"{"m": "NaN"}"#, None), (r#"{"m": "CoercionRefused"}"#, None)]);
    a_last_untyped_catch_takes_the_rest: r#"a: i64; m: str = null as str; try { Object.assign($, json(_raw)) } catch (e: NaN) { m = "nan"; } catch (f) { m = f.kind; }"#,
        [r#"{"v": NaN}"#, r#"{"a": "x"}"#],
        Rows(&[(r#"{"m": "nan"}"#, None), (r#"{"m": "CoercionRefused"}"#, None)]);
    each_catch_in_turn_takes_the_kinds_it_names_on_one_row: r#"m: str = null as str; try { Object.assign($, json(_raw)) } catch (e: NaN) { m = e.kind; } catch (f: KeyContradiction) { m = `${m} ${f.kind}`; }"#,
        [r#"{"a": 1, "a": 2, "v": NaN}"#], Rows(&[(r#"{"m": "NaN KeyContradiction"}"#, None)]);
    a_kind_named_by_two_catches_is_refused: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e: NaN) { } catch (f: Overflow | NaN) { }"#,
        [r#"{}"#], Error(&["`NaN`", "two `catch`es"]);
    a_catch_after_an_untyped_catch_is_refused: r#"s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); } catch (e) { } catch (f: NaN) { }"#,
        [r#"{}"#], Error(&["names no kind", "no `catch` follows it"]);

    a_try_stops_at_its_first_failure: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; k: i64 = null as i64; try { n = parseInt(s); m = `${s}!`; } catch { m = "bad"; } k = parseInt(s);"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": "bad"}"#, Some(r#"s is "x", which could not convert to i64 in k"#))]);
    a_bare_call_that_raises_runs_the_catch: r#"s: str; Object.assign($, json(_raw)) try { parseInt(s); m = 1; } catch (e) { k = e.kind; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#], Rows(&[(r#"{"s": "x", "k": "CoercionRefused"}"#, None), (r#"{"s": "7", "m": 1}"#, None)]);
    a_bare_parse_that_raises_runs_the_catch: r#"s: str; Object.assign($, json(_raw)) try { json(s); m = 1; } catch (e) { k = e.kind; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#, r#"{"s": "{\"s\": 1}"}"#],
        Rows(&[
            (r#"{"s": "x", "k": "Unparsable"}"#, None),
            (r#"{"s": "7", "k": "Unparsable"}"#, None),
            (r#"{"s": "{\"s\": 1}", "m": 1}"#, None),
        ]);
    a_bare_call_outside_a_try_records_no_exception: r#"s: str; Object.assign($, json(_raw)) parseInt(s); m = 1;"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#],
        Rows(&[(r#"{"s": "x", "m": 1}"#, None), (r#"{"s": "7", "m": 1}"#, None)]);
    a_name_deleted_before_the_failure_stays_deleted: r#"s: str; Object.assign($, json(_raw)) try { x = 1; delete(x); n: i64 = parseInt(s); } catch { c = 1; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "c": 1}"#, None)]);
    each_try_and_catch_keeps_what_it_wrote_before_it_stopped: r#"s: str; Object.assign($, json(_raw)) a: i64 = 0; try { try { a = 1; a = parseInt(s); a = 2; } catch { a = a + 10; a = parseInt(s); a = 3; } } catch { b = a; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#], Rows(&[(r#"{"s": "x", "a": 11, "b": 11}"#, None), (r#"{"s": "7", "a": 2}"#, None)]);
    a_break_through_a_finally_keeps_what_both_wrote: r#"s: str; Object.assign($, json(_raw)) let k = 0; try { for (let x of [1, 2, 3]) { try { k = x; if (x == 2) { break; } k = k + 10; } finally { k = k + 100; } } n: i64 = parseInt(s); } catch { out = k; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "out": 102}"#, None)]);
    a_try_without_a_failure_runs_its_body: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; k: i64 = null as i64; try { n = parseInt(s); m = `${s}!`; } catch { m = "bad"; } k = parseInt(s);"#,
        [r#"{"s": "7"}"#], Rows(&[(r#"{"s": "7", "n": 7, "m": "7!", "k": 7}"#, None)]);
    // The row runs to the end of the condition, then leaves the `try` before either branch.
    a_condition_that_raises_takes_neither_branch: r#"s: str; Object.assign($, json(_raw)) a: i64 = 0; b: i64 = 0; m: str = null as str; try { if (parseInt(s) > 5) { a = 1; } else { b = 1; } } catch { m = "bad"; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "9"}"#, r#"{"s": "1"}"#],
        Rows(&[
            (r#"{"s": "x", "a": 0, "b": 0, "m": "bad"}"#, None),
            (r#"{"s": "9", "a": 1, "b": 0}"#, None),
            (r#"{"s": "1", "a": 0, "b": 1}"#, None),
        ]);
    // A `drop()` takes the rows still in the `try`, and a row that raised has left it.
    a_row_that_raised_is_not_dropped_after_it: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; try { n = parseInt(s); drop(); } catch { m = "kept"; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#], Rows(&[(r#"{"s": "x", "m": "kept"}"#, None)]);
    // Every row runs to the end of a statement, so the parse and the conversion of `a` both raise on this one.
    a_statement_records_each_exception_it_raises: r#"a: i64; k: str = null as str; both: bool = false as bool; try { Object.assign($, json(_raw)) } catch (e) { k = e.kind; both = test(e.message, /f64 holds; .*could not convert to i64/); }"#,
        [r#"{"a": "x", "v": NaN}"#], Rows(&[(r#"{"k": "NaN", "both": true}"#, None)]);
    // An object converts key by key: the key that does not convert is null, with its exception, and the others are
    // written.
    an_object_assigned_over_an_object_converts_each_key: r#"d: {a: i64, b: str}; v = json(_raw) as {a: variant, b: variant}; d = v; delete(v);"#,
        [r#"{"a": "x", "b": "ok"}"#, r#"{"a": 3, "b": "ok"}"#],
        Rows(&[(r#"{"d": {"b": "ok"}}"#, Some("d.a")), (r#"{"d": {"a": 3, "b": "ok"}}"#, None)]);
    // The `return` is in the inner loop's body. The row leaves both loops, and no other row does.
    a_return_leaves_every_loop_it_is_in: r#"function first(m: array<array<i64>>): i64 { for (let r of m) { for (let x of r) { seen = seen + 1; if (x > 10) { return x; } } } return -1; } Object.assign($, json(_raw) as {m: array<array<i64>>}); seen: i64 = 0; out = first(m);"#,
        [r#"{"m": [[1, 20, 3], [4]]}"#, r#"{"m": [[1], [2, 3]]}"#],
        Rows(&[
            (r#"{"m": [[1, 20, 3], [4]], "seen": 2, "out": 20}"#, None),
            (r#"{"m": [[1], [2, 3]], "seen": 3, "out": -1}"#, None),
        ]);
    // The outer `try` takes the row before the inner one begins, so the inner `catch` never sees the exception.
    a_row_that_raised_leaves_before_a_nested_try_begins: r#"s: str; Object.assign($, json(_raw)) n: i64 = 0; m: str = null as str; try { a: i64 = json(_raw).s; try { n = 1; } catch { m = "inner"; } } catch { m = "outer"; }"#,
        [r#"{"s": "x"}"#, r#"{"s": 7}"#],
        Rows(&[(r#"{"s": "x", "n": 0, "m": "outer"}"#, None), (r#"{"s": "7", "a": 7, "n": 1}"#, None)]);
    // The row never enters the inner `try`, so its `finally` does not run on it.
    a_row_that_raised_does_not_enter_a_nested_try: r#"s: str; Object.assign($, json(_raw)) n: i64 = 0; f: i64 = 0; m: str = null as str; try { a: i64 = json(_raw).s; try { n = 1; } finally { f = 1; } } catch { m = "outer"; }"#,
        [r#"{"s": "x"}"#, r#"{"s": 7}"#],
        Rows(&[(r#"{"s": "x", "n": 0, "f": 0, "m": "outer"}"#, None), (r#"{"s": "7", "a": 7, "n": 1, "f": 1}"#, None)]);
    // The first `try` has no `catch`, so the row keeps its exception. The second `try` is not left for it.
    a_try_does_not_take_an_exception_raised_before_it: r#"s: str; Object.assign($, json(_raw)) n: i64 = 0; m: str = null as str; try { a = parseInt(s); } finally { n = 1; } try { n = n + 1; } catch { m = "second"; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "n": 2}"#, Some("could not convert to i64"))]);
    a_try_stops_inside_a_nested_if: r#"s: str; t: bool; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; try { if (t) { n = parseInt(s); m = "after"; } } catch { m = "bad"; }"#,
        [r#"{"s": "x", "t": true}"#, r#"{"s": "7", "t": true}"#],
        Rows(&[(r#"{"s": "x", "t": true, "m": "bad"}"#, None), (r#"{"s": "7", "t": true, "n": 7, "m": "after"}"#, None)]);
    a_failure_in_a_catch_stops_the_outer_try: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; try { try { n = parseInt(s); } catch { n = parseInt(s); m = "inner"; } } catch { m = "outer"; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "m": "outer"}"#, None)]);
    a_loop_inside_a_try_stops_at_the_rows_first_failure: r#"Object.assign($, json(_raw) as {lines: array<str>}); n: i64 = 0; try { for (let s of lines) { n = n + 1; $.v = parseInt(s); } } catch { $.caught = n; }"#,
        [r#"{"lines": ["1", "x", "3"]}"#, r#"{"lines": ["1", "3"]}"#],
        Rows(&[
            (r#"{"lines": ["1", "x", "3"], "n": 2, "v": 1, "caught": 2}"#, None),
            (r#"{"lines": ["1", "3"], "n": 2, "v": 3}"#, None),
        ]);
    a_fold_inside_a_try_stops_at_the_rows_first_failure: r#"Object.assign($, json(_raw) as {lines: array<str>}); n: i64 = 0; m: i64 = null as i64; try { for (let s of lines) { n = n + (parseInt(s) ?? 10); } } catch { m = n; }"#,
        [r#"{"lines": ["1", "x", "3"]}"#], Rows(&[(r#"{"lines": ["1", "x", "3"], "n": 1, "m": 1}"#, None)]);
    a_break_and_a_failure_both_end_a_loop_inside_a_try: r#"Object.assign($, json(_raw) as {lines: array<str>}); n: i64 = 0; m: bool = false as bool; try { for (let s of lines) { if (s == "stop") break; n = n + (parseInt(s) ?? 10); } } catch { m = true; }"#,
        [r#"{"lines": ["1", "stop", "x"]}"#, r#"{"lines": ["x", "2"]}"#],
        Rows(&[
            (r#"{"lines": ["1", "stop", "x"], "n": 1, "m": false}"#, None),
            (r#"{"lines": ["x", "2"], "n": 0, "m": true}"#, None),
        ]);
    a_while_inside_a_try_stops_at_the_rows_first_failure: r#"s: str; Object.assign($, json(_raw)) i: i64 = 0; m: i64 = null as i64; try { while (i < 5) { i = i + 1; if (i == 2) { k: i64 = parseInt(s); } } } catch { m = i; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#],
        Rows(&[(r#"{"s": "x", "i": 2, "m": 2}"#, None), (r#"{"s": "7", "i": 5, "k": 7}"#, None)]);
    a_literal_loop_inside_a_try_stops_at_the_rows_first_failure: r#"Object.assign($, json(_raw)) n: i64 = 0; m: i64 = null as i64; try { for (let s of ["x", "2"]) { n = n + 1; $.v = parseInt(s); } } catch { m = n; }"#,
        [r#"{}"#],
        Rows(&[(r#"{"n": 1, "m": 1}"#, None)]);
    a_while_conditions_failure_ends_the_loop_inside_a_try: r#"s: str; Object.assign($, json(_raw)) i: i64 = 0; m: i64 = null as i64; try { while ((parseInt(s) ?? 2) > i) { i = i + 1; } } catch { m = i; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "1"}"#],
        Rows(&[(r#"{"s": "x", "i": 0, "m": 0}"#, None), (r#"{"s": "1", "i": 1}"#, None)]);
    a_break_is_no_failure_and_reaches_no_catch: r#"Object.assign($, json(_raw) as {lines: array<str>}); n: i64 = 0; c: i64 = 0; for (let s of lines) { try { if (s == "stop") { break; } n = n + 1; } catch { c = c + 1; } }"#,
        [r#"{"lines": ["1", "stop", "3"]}"#],
        Rows(&[(r#"{"lines": ["1", "stop", "3"], "n": 1, "c": 0}"#, None)]);
    a_failure_in_a_try_inside_a_loop_leaves_the_try_and_the_loop_runs_on: r#"Object.assign($, json(_raw) as {lines: array<str>}); c: i64 = 0; for (let s of lines) { try { $.v = parseInt(s); } catch { c = c + 1; } }"#,
        [r#"{"lines": ["1", "x", "3"]}"#],
        Rows(&[(r#"{"lines": ["1", "x", "3"], "v": 3, "c": 1}"#, None)]);
    a_continue_leaves_the_trip_and_a_later_failure_the_try: r#"Object.assign($, json(_raw) as {lines: array<str>}); n: i64 = 0; try { for (let s of lines) { if (s == "skip") { continue; } n = n + 1; $.v = parseInt(s); } } catch { $.m = n; }"#,
        [r#"{"lines": ["1", "skip", "x", "4"]}"#],
        Rows(&[(r#"{"lines": ["1", "skip", "x", "4"], "n": 2, "v": 1, "m": 2}"#, None)]);
    a_finally_runs_on_a_row_that_broke_out: r#"Object.assign($, json(_raw) as {lines: array<str>}); f: i64 = 0; for (let s of lines) { try { if (s == "b") { break; } } finally { f = f + 1; } }"#,
        [r#"{"lines": ["a", "b", "c"]}"#],
        Rows(&[(r#"{"lines": ["a", "b", "c"], "f": 2}"#, None)]);
    a_while_condition_may_filter: r#"Object.assign($, json(_raw)) i: i64 = 0; while (length([1, 2].filter(x => x > i)) > 0) { i = i + 1; }"#,
        [r#"{}"#],
        Rows(&[(r#"{"i": 2}"#, None)]);
    a_continue_still_tests_a_while_condition_that_calls_a_function: r#"function below(a: i64, b: i64): bool { return a < b; } Object.assign($, json(_raw)) i: i64 = 0; n: i64 = 0; while (below(i, 3)) { i = i + 1; if (i == 3) { continue; } n = n + 1; }"#,
        [r#"{}"#],
        Rows(&[(r#"{"i": 3, "n": 2}"#, None)]);
    a_failure_stops_a_finally_where_it_happens: r#"s: str; Object.assign($, json(_raw)) b: i64 = 0; try { b = 0; } finally { $.v = parseInt(s); b = 1; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#],
        Rows(&[(r#"{"s": "x", "b": 0}"#, Some(r#"s is "x", which could not convert to i64 in v"#)), (r#"{"s": "7", "b": 1, "v": 7}"#, None)]);
    a_condition_raises_though_each_arm_keeps_the_value: "Object.assign($, json(_raw) as {xs: array<str>}); s = 0; for (let x of xs) { s = (parseInt(x) > 0) ? s : s; }",
        [r#"{"xs": ["1", "y"]}"#, r#"{"xs": ["1", "2"]}"#],
        Rows(&[(r#"{"xs": ["1", "y"], "s": 0}"#, Some(r#"x is "y", which could not convert to i64"#)), (r#"{"xs": ["1", "2"], "s": 0}"#, None)]);
    a_while_conditions_failure_is_its_own_rows: r#"s: str; f: bool; Object.assign($, json(_raw)) i: i64 = 0; m: bool = false as bool; if (f) { try { while (parseInt(s) > i) { i = i + 1; } } catch { m = true; } }"#,
        [r#"{"s": "2", "f": false}"#, r#"{"s": "x", "f": true}"#],
        Rows(&[(r#"{"s": "2", "f": false, "i": 0, "m": false}"#, None), (r#"{"s": "x", "f": true, "i": 0, "m": true}"#, None)]);
    a_parse_in_a_loop_writes_a_let_local: r#"Object.assign($, json(_raw) as {lines: array<str>}); c: i64 = 0; for (let s of lines) { let o: {a: i64, ...} = json(s); c = c + (o.a ?? 0); }"#,
        [r#"{"lines": ["{\"a\":1}", "{\"b\":5}", "{\"a\":3}"]}"#],
        Rows(&[(r#"{"lines": ["{\"a\":1}", "{\"b\":5}", "{\"a\":3}"], "c": 4}"#, None)]);
    a_lookup_writes_a_let_local: r#"Object.assign($, json(_raw) as {s: str}); let r = lookup("codes", s, {column: "code", fields: {text: "message"}}); t = r.text;"#,
        [r#"{"s": "200"}"#], Rows(&[(r#"{"s": "200", "t": "ok"}"#, None)]);
    a_parse_writes_a_let_local_outside_a_loop: r#"Object.assign($, json(_raw) as {s: str}); let o: {a: i64, ...} = json(s); n = o.a;"#,
        [r#"{"s": "{\"a\":7,\"b\":1}"}"#], Rows(&[(r#"{"s": "{\"a\":7,\"b\":1}", "n": 7}"#, None)]);
    a_parse_in_a_loop_lays_each_trips_keys_over_the_last: r#"Object.assign($, json(_raw) as {lines: array<str>}); for (let s of lines) { Object.assign($, json(s)) }"#,
        [r#"{"lines": ["{\"a\":1,\"b\":1}", "{\"a\":2}"]}"#],
        Rows(&[(r#"{"lines": ["{\"a\":1,\"b\":1}", "{\"a\":2}"], "a": 2, "b": 1}"#, None)]);
    a_parse_in_a_loop_into_a_local_is_fresh_each_trip: r#"Object.assign($, json(_raw) as {lines: array<str>}); c: i64 = 0; for (let s of lines) { let o: {a: i64, ...} = {}; Object.assign(o, json(s)); c = c + (o.a ?? 0); }"#,
        [r#"{"lines": ["{\"a\":1}", "{\"b\":5}", "{\"a\":3}"]}"#],
        Rows(&[(r#"{"lines": ["{\"a\":1}", "{\"b\":5}", "{\"a\":3}"], "c": 4}"#, None)]);
    a_parse_failure_in_a_loop_marks_and_the_loop_runs_on: r#"Object.assign($, json(_raw) as {lines: array<str>}); c: i64 = 0; for (let s of lines) { let o: {a: i64, ...} = {}; Object.assign(o, json(s)); c = c + (o.a ?? 0); }"#,
        [r#"{"lines": ["{\"a\":1}", "nope", "{\"a\":3}"]}"#],
        Rows(&[(r#"{"lines": ["{\"a\":1}", "nope", "{\"a\":3}"], "c": 4}"#, Some(r#"s is "nope", which json could not parse"#))]);
    a_lookup_in_a_loop_runs_on_each_trip: r#"Object.assign($, json(_raw) as {codes: array<str>}); t: str = ""; for (let c of codes) { let r = {}; Object.assign(r, lookup("codes", c, {column: "code", fields: {text: "message"}})); t = t + (r.text ?? "-"); }"#,
        [r#"{"codes": ["200", "999", "200"]}"#], Rows(&[(r#"{"codes": ["200", "999", "200"], "t": "ok-ok"}"#, None)]);
    finally_runs_on_every_row: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; d: bool = false as bool; try { n = parseInt(s); m = "after"; } catch { m = "bad"; } finally { d = true; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#],
        Rows(&[(r#"{"s": "x", "m": "bad", "d": true}"#, None), (r#"{"s": "7", "n": 7, "m": "after", "d": true}"#, None)]);
    a_try_without_a_catch_keeps_its_failure: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; m: str = null as str; d: bool = false as bool; try { n = parseInt(s); m = "after"; } finally { d = true; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "d": true}"#, Some(r#"s is "x", which could not convert to i64 in n"#))]);
    an_uncaught_failure_reaches_the_outer_catch_after_finally: r#"s: str; Object.assign($, json(_raw)) n: i64 = null as i64; d: bool = false as bool; m: str = null as str; try { try { n = parseInt(s); } finally { d = true; } m = "after"; } catch { m = "outer"; }"#,
        [r#"{"s": "x"}"#], Rows(&[(r#"{"s": "x", "d": true, "m": "outer"}"#, None)]);
    a_parse_inside_an_expression_is_read_there: "s: str; Object.assign($, json(_raw)) x = json(s).a; y = {...json(s), b: 1}; z = length(entries(json(s)));",
        [r#"{"s": "{\"a\": 5}"}"#],
        Rows(&[(r#"{"s": "{\"a\": 5}", "x": 5, "y": {"a": 5, "b": 1}, "z": 1}"#, None)]);
    a_parse_in_a_branch_not_taken_raises_no_exception: r#"f: bool; s: str; Object.assign($, json(_raw)) x = f ? json(s).a : 1; y = isNull(f) || json(s).a == null;"#,
        [r#"{"f": true, "s": "{\"a\": 5}"}"#, r#"{"f": false, "s": "{}"}"#, r#"{"s": "nope"}"#],
        Rows(&[(r#"{"f": true, "s": "{\"a\": 5}", "x": 5, "y": false}"#, None), (r#"{"f": false, "s": "{}", "x": 1, "y": true}"#, None), (r#"{"s": "nope", "x": 1, "y": true}"#, None)]);
    as_gives_a_parse_its_shape: r#"o = json(_raw) as {n: i64, ...}; c = json(_raw) as {n: i64}; Object.assign($, json(_raw) as {n: i64, ...}); n = n + 1; t = json(_raw) as str;"#,
        [r#"{"n": "5", "k": "x"}"#],
        Rows(&[(r#"{"o": {"n": 5, "k": "x"}, "c": {"n": 5, "k": "x"}, "n": 6, "k": "x", "t": "{\"n\":\"5\",\"k\":\"x\"}"}"#, None)]);
    a_parse_gives_the_same_through_a_local: r#"a = json(_raw); let t = json(_raw); b = t; c = csv("7,x", ["n", "w"]); let u = csv("7,x", ["n", "w"]); d = u;"#,
        [r#"{"n": "5"}"#],
        Rows(&[(r#"{"a": {"n": "5"}, "b": {"n": "5"}, "c": {"n": "7", "w": "x"}, "d": {"n": "7", "w": "x"}}"#, None)]);
    a_merge_refuses_a_parse_of_another_type: r#"n: i64; Object.assign($, grok(_raw, ["n=%{WORD:n}"]));"#,
        ["n=5"], Error(&["`n` is i64, and `{...$, ...grok("]);
    a_declaration_keeps_the_other_keys_of_a_parse: r#"o: {n: i64, p: {m: i64}} = json(_raw);"#,
        [r#"{"n": "5", "k": "x", "p": {"m": "6", "z": 7}}"#], Rows(&[(r#"{"o": {"n": 5, "k": "x", "p": {"m": 6, "z": 7}}}"#, None)]);
    a_value_that_does_not_fit_the_shape_of_a_parse_is_an_exception: r#"o = grok(_raw, ["n=%{WORD:n}"]) as {n: i64, ...};"#,
        ["n=x"], Rows(&[("{}", Some(r#"_raw.n is "x", which could not convert to i64 in o.n"#))]);
    a_spread_of_a_call_names_the_value_first: "Object.assign($, json(_raw)) let u = _raw; x = {...parseUrl(u), b: 1};",
        [r#"{"a": 1}"#], Error(&["`let v = …; {...v}`"]);
    a_spread_takes_a_parse: "x = {...json(_raw), b: 2};",
        [r#"{"a": 1, "b": 1}"#], Rows(&[(r#"{"x": {"a": 1, "b": 2}}"#, None)]);
    a_parse_is_a_value_inside_an_expression: "n = (json(_raw).a as i64) + 1; s = toString(json(_raw).b as i64);",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"n": 2, "s": "2"}"#, None)]);
    a_parse_on_one_side_of_a_choice_runs_on_its_rows: r#"let t = _raw; x = startsWith(t, "{") ? json(t).a : null;"#,
        [r#"{"a": "y"}"#, "plain"], Rows(&[(r#"{"x": "y"}"#, None), ("{}", None)]);
    a_spread_takes_a_named_undeclared: "Object.assign($, json(_raw)) let r = undeclared($); x = {...r, b: 1}; $ = {x: x};",
        [r#"{"a": 1}"#], Rows(&[(r#"{"x": {"a": 1, "b": 1}}"#, None)]);
    a_spread_is_no_statement: "{...json(_raw)}",
        [r#"{}"#], Error(&["write `Object.assign($, e)`"]);
    object_assign_merges_a_parse_into_the_record: r#"h = 1; status: i64; Object.assign($, json(_raw));"#,
        [r#"{"status": "200", "a": 1}"#], Rows(&[(r#"{"h": 1, "status": 200, "a": 1}"#, None)]);
    a_delete_inside_a_try_runs_on_the_rows_that_reach_it: "a: i64; s: str; Object.assign($, json(_raw)) try { n: i64 = parseInt(s); delete(a); } catch { }",
        [r#"{"a": 1, "s": "5"}"#, r#"{"a": 1, "s": "x"}"#],
        Rows(&[(r#"{"s": "5", "n": 5}"#, None), (r#"{"a": 1, "s": "x"}"#, None)]);
    a_try_needs_a_catch_or_a_finally: "Object.assign($, json(_raw)) try { a = 1; }",
        [r#"{}"#], Error(&["`catch` or `finally`"]);

    // -- delete takes many names, a literal takes a computed key, switch
    delete_takes_many_names: "Object.assign($, json(_raw)) delete(a, b);",
        [r#"{"a": 1, "b": 2, "c": 3}"#], Rows(&[(r#"{"c": 3}"#, None)]);
    a_guarded_delete_runs_only_on_its_rows: "f: bool; Object.assign($, json(_raw)) if (f) delete(a);",
        [r#"{"f": true, "a": 1}"#, r#"{"f": false, "a": 1}"#], Rows(&[(r#"{"f": true}"#, None), (r#"{"f": false, "a": 1}"#, None)]);
    a_literal_takes_a_computed_key: r#"Object.assign($, json(_raw)) let p: str = $.p as str; t: str = {"6": "tcp", "17": "udp"}[p] ?? "other";"#,
        [r#"{"p": 6}"#, r#"{"p": 47}"#], Rows(&[(r#"{"p": 6, "t": "tcp"}"#, None), (r#"{"p": 47, "t": "other"}"#, None)]);
    undeclared_is_the_unclaimed_fields: "a: i64; Object.assign($, kv(_raw)) r = undeclared($);",
        ["a=1 b=2 c=3"], Rows(&[(r#"{"a": 1, "b": "2", "c": "3", "r": {"b": "2", "c": "3"}}"#, None)]);
    undeclared_lacks_a_key_a_write_made_a_field: "Object.assign($, json(_raw)) k = 5; r = undeclared($);",
        [r#"{"k": 1, "z": 2}"#], Rows(&[(r#"{"k": 5, "z": 2, "r": {"z": 2}}"#, None)]);
    undeclared_lacks_a_key_given_a_type: "Object.assign($, json(_raw) as {k: str}); r = undeclared($);",
        [r#"{"k": 1, "z": 2}"#], Rows(&[(r#"{"k": "1", "z": 2, "r": {"z": 2}}"#, None)]);
    undeclared_lacks_a_field_that_is_null: "Object.assign($, json(_raw)) k = null; r = undeclared($);",
        [r#"{"k": 1, "z": 2}"#], Rows(&[(r#"{"z": 2, "r": {"z": 2}}"#, None)]);
    undeclared_lacks_a_field_written_on_other_rows: "f: bool; Object.assign($, json(_raw)) if (f) { k = 5; } r = undeclared($);",
        [r#"{"f": true, "k": 1, "z": 2}"#, r#"{"f": false, "k": 1, "z": 2}"#],
        Rows(&[(r#"{"f": true, "k": 5, "z": 2, "r": {"z": 2}}"#, None), (r#"{"f": false, "k": 1, "z": 2, "r": {"z": 2}}"#, None)]);
    undeclared_lacks_an_object_a_write_made: "Object.assign($, json(_raw)) o.a = 5; r = undeclared($); q = undeclared(o);",
        [r#"{"o": {"a": 1, "b": 2}, "z": 2}"#],
        Rows(&[(r#"{"o": {"a": 5, "b": 2}, "z": 2, "r": {"z": 2}, "q": {"b": 2}}"#, None)]);
    undeclared_of_an_element_lacks_its_fields: "Object.assign($, json(_raw)) o.a = 5; let xs = [o]; r = undeclared(xs[0]);",
        [r#"{"o": {"a": 1, "b": 2}}"#], Rows(&[(r#"{"o": {"a": 5, "b": 2}, "r": {"b": 2}}"#, None)]);
    declared_and_undeclared_together_are_the_object: "Object.assign($, json(_raw)) o.a = 5; let d = declared(o); let u = undeclared(o); o = {...d, ...u};",
        [r#"{"o": {"a": 1, "b": 2}}"#], Rows(&[(r#"{"o": {"a": 5, "b": 2}}"#, None)]);
    a_closed_object_has_no_undeclared: "o = {a: 1}; r = undeclared(o);",
        ["{}"], Error(&["`o`"]);
    declared_is_the_fields: "a: i64; Object.assign($, kv(_raw)) d = declared($);",
        ["a=1 b=2"], Rows(&[(r#"{"a": 1, "b": "2", "d": {"_raw": "a=1 b=2", "a": 1}}"#, None)]);
    declared_drops_the_unclaimed_fields: "a: i64; Object.assign($, kv(_raw)) $ = declared($);",
        ["a=1 b=2 c=3"], Rows(&[(r#"{"a": 1}"#, None)]);
    declared_and_undeclared_move_the_unclaimed_fields: "a: i64; Object.assign($, kv(_raw)) more = undeclared($); $ = declared($);",
        ["a=1 b=2 c=3"], Rows(&[(r#"{"a": 1, "more": {"b": "2", "c": "3"}}"#, None)]);
    a_guarded_declared_drops_only_on_its_rows: "a: i64; f: bool; Object.assign($, json(_raw) as {o: {x: i64}}); if (f) o = declared(o);",
        [r#"{"a": 1, "f": true, "o": {"x": 1, "y": 2}}"#, r#"{"a": 1, "f": false, "o": {"x": 1, "y": 2}}"#],
        Rows(&[(r#"{"a": 1, "f": true, "o": {"x": 1}}"#, None), (r#"{"a": 1, "f": false, "o": {"x": 1, "y": 2}}"#, None)]);
    a_literal_takes_undeclared_as_a_value: "a: i64; Object.assign($, kv(_raw)) $ = {a: a, more: undeclared($)};",
        ["a=1 b=2"], Rows(&[(r#"{"a": 1, "more": {"b": "2"}}"#, None)]);
    a_guarded_root_write_runs_only_on_its_rows: "a: i64; f: bool; Object.assign($, json(_raw)) if (f) $ = declared($);",
        [r#"{"a": 1, "f": true, "b": 2}"#, r#"{"a": 1, "f": false, "b": 2}"#],
        Rows(&[(r#"{"a": 1, "f": true}"#, None), (r#"{"a": 1, "f": false, "b": 2}"#, None)]);
    a_guarded_root_write_takes_known_keys: "a: i64; f: bool; Object.assign($, json(_raw)) if (f) $ = {a: a, g: 1};",
        [r#"{"a": 1, "f": true, "b": 2}"#, r#"{"a": 1, "f": false, "b": 2}"#],
        Rows(&[(r#"{"a": 1, "g": 1}"#, None), (r#"{"a": 1, "f": false, "b": 2}"#, None)]);
    a_guarded_root_write_of_unnamed_keys_runs_only_on_its_rows: "f: bool; Object.assign($, json(_raw)) if (f) $ := undeclared($);",
        [r#"{"f": true, "b": 2}"#, r#"{"f": false, "b": 2}"#],
        Rows(&[(r#"{"b": 2}"#, None), (r#"{"f": false, "b": 2}"#, None)]);
    a_guarded_root_parse_runs_only_on_its_rows: "f: bool; s: str; Object.assign($, json(_raw)) if (f) $ := json(s);",
        [r#"{"f": true, "s": "{\"b\": 1}", "b": 0, "w": 2}"#, r#"{"f": false, "s": "{\"b\": 1}", "b": 0, "w": 2}"#],
        Rows(&[(r#"{"b": 1}"#, None), (r#"{"f": false, "s": "{\"b\": 1}", "b": 0, "w": 2}"#, None)]);
    a_root_write_in_a_loop_keeps_each_leafs_type: "Object.assign($, json(_raw)) a = 1; for (let x of [1]) { $ = {_raw: _raw}; }",
        [r#"{}"#], Rows(&[(r#"{}"#, None)]);
    a_root_write_that_fails_in_a_try_writes_nothing: "a = 1; caught = false; try { $ = {b: parseInt(_raw), caught: caught}; } catch { caught = true; }",
        ["x"], Rows(&[(r#"{"a": 1, "caught": true}"#, None)]);
    a_root_write_in_a_loop_unshares_its_fields: "a = 1; b = a; for (let x of [1, 2]) { $ = {_raw: _raw, a: a + 1, b: b + 10}; }",
        ["{}"], Rows(&[(r#"{"a": 3, "b": 21}"#, None)]);
    a_guarded_root_write_keeps_the_records_key_on_rows_it_skips: "f: bool; Object.assign($, json(_raw)) if (f) $ = {b: 1};",
        [r#"{"f": false, "b": 2}"#, r#"{"f": true, "b": 2}"#], Rows(&[(r#"{"f": false, "b": 2}"#, None), (r#"{"b": 1}"#, None)]);
    a_guarded_root_write_under_a_value_is_refused: "a = \"x\"; f: bool; Object.assign($, json(_raw)) if (f) $ = {a: {b: 1}};",
        [r#"{}"#], Error(&["`a` is str", "`$ := {a: {b: 1}}`"]);
    a_root_parse_that_fails_in_a_try_keeps_the_record: "s: str; Object.assign($, json(_raw)) try { $ := json(s); } catch { bad = 1; }",
        [r#"{"s": "{\"b\": 1}", "w": 2}"#, r#"{"s": "{\"b\": 1", "w": 2}"#],
        Rows(&[(r#"{"b": 1}"#, None), (r#"{"s": "{\"b\": 1", "w": 2, "bad": 1}"#, None)]);
    a_guarded_keyed_write_into_the_record_keeps_the_rows_it_skips: "f: bool; k: str; a: i64; Object.assign($, json(_raw)) if (f) { $[k] = 1; } delete(f, k);",
        [r#"{"f": true, "k": "z", "z": 0, "a": 5}"#, r#"{"f": false, "k": "z", "z": 0, "a": 5}"#, r#"{"f": true, "k": "a", "z": 0, "a": 5}"#],
        Rows(&[(r#"{"z": 1, "a": 5}"#, None), (r#"{"z": 0, "a": 5}"#, None), (r#"{"z": 0, "a": 1}"#, None)]);
    a_keyed_write_into_the_record_in_a_loop_adds_to_the_last_trips: "ks: array<str>; Object.assign($, json(_raw)) for (let k of ks) { $[k] = 1; } delete(ks);",
        [r#"{"ks": ["a", "b"], "a": 0, "c": 2}"#, r#"{"ks": [], "a": 0, "c": 2}"#],
        Rows(&[(r#"{"a": 1, "b": 1, "c": 2}"#, None), (r#"{"a": 0, "c": 2}"#, None)]);
    a_guarded_object_write_keeps_the_objects_type: r#"f: bool; Object.assign($, json(_raw)) o = {a: 1}; if (f) { o = {a: "x"}; }"#,
        [r#"{"f": true}"#], Error(&["`o.a` is i64", "`o := {a: \"x\"}`"]);
    a_guarded_parse_over_a_typed_field_keeps_the_key_it_finds:
        r#"s: str; Object.assign($, json(_raw)); a: i64 = 5; o: {a: i64, in: {b: i64, ...}, ...} = {a: 5, in: {b: 6}}; if (s != null) { o := json(s); let t = o; $ := json(s); o = t; }"#,
        [r#"{"s": "{\"a\": 1, \"in\": {\"b\": 2, \"c\": 3}, \"d\": 4}"}"#, "{}"],
        Rows(&[
            (r#"{"a": 1, "in": {"b": 2, "c": 3}, "d": 4, "o": {"a": 1, "in": {"b": 2, "c": 3}, "d": 4}}"#, None),
            (r#"{"a": 5, "o": {"a": 5, "in": {"b": 6}}}"#, None),
        ]);
    a_root_write_keeps_the_type_of_each_field_it_keeps: r#"a: i64 = 1; $ = {a: "x"};"#,
        ["{}"], Error(&["`a` is i64", "`$ := {a: \"x\"}`"]);
    a_root_write_drops_and_adds_fields: r#"a: i64 = 1; b = 2; $ = {a: 3, c: "x"};"#,
        ["{}"], Rows(&[(r#"{"a": 3, "c": "x"}"#, None)]);
    an_object_over_a_value_in_an_if: r#"f: bool; Object.assign($, json(_raw)); o = {a: 1}; p = {a: {b: 1}}; if (f) { o := {a: {b: 2}}; x = o.a.b + 1; p := {a: 3}; y = p.a + 1; } delete(f);"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"o": {"a": {"b": 2}}, "p": {"a": 3}, "x": 3, "y": 4}"#, None), (r#"{"o": {"a": 1}, "p": {"a": {"b": 1}}}"#, None)]);
    a_field_of_an_object_over_a_value_in_an_if: r#"f: bool; Object.assign($, json(_raw)); o = 1; k = "c"; if (f) { o := {a: 1}; o.b = 2; o[k] = 3; Object.assign(o, {d: 4}); delete(o.a); x = o.b + 1; } delete(f, k);"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"o": {"b": 2, "c": 3, "d": 4}, "x": 3}"#, None), (r#"{"o": 1}"#, None)]);
    a_parse_over_an_object_keeps_a_key_that_was_an_object: r#"s: str; Object.assign($, json(_raw)); q = {in: {b: 6}}; q := json(s); p = {b: 6}; $ := json(s);"#,
        [r#"{"s": "{\"in\": {\"b\": 2, \"c\": 3}, \"p\": {\"b\": 1}}"}"#],
        Rows(&[(r#"{"in": {"b": 2, "c": 3}, "p": {"b": 1}}"#, None)]);
    a_parse_into_an_object_keeps_a_key_that_was_an_object: r#"s: str; Object.assign($, json(_raw)); q = {in: {b: 6}}; q := json(s); delete(s);"#,
        [r#"{"s": "{\"in\": {\"b\": 2, \"c\": 3}}"}"#],
        Rows(&[(r#"{"q": {"in": {"b": 2, "c": 3}}}"#, None)]);
    a_condition_reads_the_value_its_branches_replace: r#"Object.assign($, json(_raw)); if ((sev as str) == "high") { sev = 3; } else { sev = 0; } next = sev + 1;"#,
        [r#"{"sev": "high"}"#],
        Rows(&[(r#"{"sev": 3, "next": 4}"#, None)]);
    a_catch_replaces_a_value_that_does_not_parse: r#"Object.assign($, json(_raw)); try { sev = parseInt(sev as str); } catch { sev = 0; } next = sev + 1;"#,
        [r#"{"sev": "high"}"#],
        Rows(&[(r#"{"sev": 0, "next": 1}"#, None)]);
    a_catch_reads_the_value_that_failed: r#"Object.assign($, json(_raw)); try { sev = sev as i64; } catch { bad = sev; sev = 0; }"#,
        [r#"{"sev": "high"}"#],
        Rows(&[(r#"{"bad": "high", "sev": 0}"#, None)]);
    a_branch_reads_the_value_it_replaces: r#"f: bool; Object.assign($, json(_raw)); if (f) { bad = n; n = 1; } else { n = 2; } delete(f);"#,
        [r#"{"f": true, "n": "hello"}"#],
        Rows(&[(r#"{"bad": "hello", "n": 1}"#, None)]);
    a_value_every_branch_replaces_raises_no_exception: r#"f: bool; Object.assign($, json(_raw)); if (f) { n = 1; } else { n = 2; } delete(f);"#,
        [r#"{"f": true, "n": "hello"}"#],
        Rows(&[(r#"{"n": 1}"#, None)]);
    a_write_after_an_early_return_skips_the_records_that_returned: r#"s: str; Object.assign($, json(_raw)); function tag(s: str) { if (s == "x") { return 0; } n = 1; return 0; } tag(s);"#,
        [r#"{"s": "x", "n": "hello"}"#],
        Rows(&[(r#"{"s": "x", "n": "hello"}"#, None)]);
    a_return_out_of_two_loops_keeps_what_each_trip_wrote: r#"function g(a: i64): i64 { for (let i of [1, 2, 3]) { for (let j of [1, 2]) { n = i * 10 + j; if (n == a) { return n; } } } n = 0; return 0; } r = g(21); m = n; q = g(5);"#,
        [r#"{}"#],
        Rows(&[(r#"{"r": 21, "m": 21, "q": 0, "n": 0}"#, None)]);
    a_finally_writes_after_a_return: r#"function g(): i64 { try { n = 1; return 5; } finally { n = 2; } } r = g();"#,
        [r#"{}"#],
        Rows(&[(r#"{"n": 2, "r": 5}"#, None)]);
    a_catch_reads_what_the_trip_before_the_exception_wrote: r#"try { for (let i of ["1", "2", "x", "4"]) { n = i; k = parseInt(i); } } catch { m = n; }"#,
        [r#"{}"#],
        Rows(&[(r#"{"k": 2, "n": "x", "m": "x"}"#, None)]);
    a_catch_that_throws_again_keeps_its_writes: r#"try { try { n = 1; q = parseInt("x"); } catch (e) { n = 2; throw e; } } catch { m = n; }"#,
        [r#"{}"#],
        Rows(&[(r#"{"n": 2, "m": 2}"#, None)]);
    an_object_that_every_branch_writes_over_a_value: r#"f: bool; Object.assign($, json(_raw)); o = 1; if (f) { o := {a: 1}; } else { o := {a: 2}; } x = o.a + 1; o.b = 3; delete(f);"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"o": {"a": 1, "b": 3}, "x": 2}"#, None), (r#"{"o": {"a": 2, "b": 3}, "x": 3}"#, None)]);
    an_object_over_a_value_in_a_loop: r#"o = {a: 1}; for (let i of [1, 2]) { o := {a: {b: i}}; }"#,
        ["{}"], Rows(&[(r#"{"o": {"a": {"b": 2}}}"#, None)]);
    a_spread_under_a_key_over_a_value_with_a_type: r#"Object.assign($, json(_raw)); o = {a: 1}; o = {a: {...$.v}};"#,
        ["{}"], Error(&["`o.a` is i64", "write `o := "]);
    null_in_an_object_keeps_the_fields_type: r#"o = {a: 1}; o = {a: null}; o.a = "x";"#,
        ["{}"], Error(&[r#"is i64, and `"x"` is str"#]);
    a_root_write_with_new_types: r#"a: i64 = 1; $ := {a: "x"};"#,
        ["{}"], Rows(&[(r#"{"a": "x"}"#, None)]);
    an_object_write_keeps_the_type_of_each_field_it_keeps: r#"o = {a: 1}; o = {a: "x"};"#,
        ["{}"], Error(&["`o.a` is i64", "`o := {a: \"x\"}`"]);
    a_spread_write_keeps_the_type_of_each_field_it_keeps: r#"o = {a: 1, b: 2}; o = {...o, a: "x"};"#,
        ["{}"], Error(&["`o.a` is i64"]);
    a_write_with_the_values_type: r#"n := 1; n : = "x"; o = {a: 1, b: 2}; o := {a: "x"}; p = {a: 1, b: 2}; p.a := "x"; let q = 1; q := "y"; r = q;"#,
        ["{}"], Rows(&[(r#"{"n": "x", "o": {"a": "x"}, "p": {"a": "x", "b": 2}, "r": "y"}"#, None)]);
    a_write_with_the_values_type_converts_nothing: r#"Object.assign($, json(_raw)); n: i64 = 1; n := $.v; m = n + 1;"#,
        [r#"{"v": "5"}"#], Error(&["`n` is a variant"]);
    a_write_with_the_values_type_in_an_if: r#"f: bool; Object.assign($, json(_raw)); n = 1; if (f) { n := "x"; m = n + "y"; } delete(f);"#,
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"n": "x", "m": "xy"}"#, None), (r#"{"n": 1}"#, None)]);
    a_keyed_write_that_does_not_fit_writes_null:
        r#"k: str; v: str; Object.assign($, json(_raw)); t = {size: 1, w: 2}; t[k] = v; $ = {t: t};"#,
        [r#"{"k": "color", "v": "red"}"#, r#"{"k": "size", "v": "5"}"#, r#"{"k": "size", "v": "big"}"#, r#"{"k": "size"}"#],
        Rows(&[
            (r#"{"t": {"size": 1, "w": 2, "color": "red"}}"#, None),
            (r#"{"t": {"size": 5, "w": 2}}"#, None),
            (r#"{"t": {"w": 2}}"#, Some(r#"v is "big", which could not convert to i64 in t.size"#)),
            (r#"{"t": {"w": 2}}"#, None),
        ]);
    writes_in_nested_ifs_read_one_another:
        r#"f: bool; g: bool; Object.assign($, json(_raw)); n = 1; m = 1; if (f) { m = n + 1; if (g) { n = m * 2; m = n + m; } n = n + m; } delete(f, g);"#,
        [r#"{"f": true, "g": true}"#, r#"{"f": true}"#, r#"{"g": true}"#],
        Rows(&[(r#"{"n": 10, "m": 6}"#, None), (r#"{"n": 3, "m": 2}"#, None), (r#"{"n": 1, "m": 1}"#, None)]);
    // -- a value that raises an exception is null, and the write writes it; in a `try` the record leaves before the write
    a_value_that_raises_writes_null: r#"s: str; Object.assign($, json(_raw)); n = 1; n = s as i64; delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{}"#, Some(r#"s is "bob", which could not convert to i64 in n"#))]);
    a_fallback_replaces_a_value_that_raises: r#"s: str; Object.assign($, json(_raw)); n = 1; n = (s as i64) ?? 0; delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{"n": 0}"#, Some(r#"s is "bob", which could not convert to i64"#))]);
    a_fallback_to_the_name_keeps_its_value: r#"s: str; Object.assign($, json(_raw)); n = 1; n = (s as i64) ?? n; delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{"n": 1}"#, Some(r#"s is "bob", which could not convert to i64"#))]);
    a_value_that_raises_is_null_in_a_let: r#"s: str; Object.assign($, json(_raw)); n = 1; let t = s as i64; n = t; delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{}"#, Some(r#"s is "bob", which could not convert to i64 in t"#))]);
    a_merge_skips_a_value_that_raises: r#"s: str; Object.assign($, json(_raw)); o = {n: 1, b: 2}; Object.assign(o, {n: s as i64}); delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{"o": {"n": 1, "b": 2}}"#, Some(r#"s is "bob", which could not convert to i64 in o.n"#))]);
    a_try_leaves_before_the_write: r#"s: str; Object.assign($, json(_raw)); n = 1; t = {n: 1}; k = "n"; try { n = 2; n = (s as i64) ?? 0; } catch { } try { t[k] = s as i64; } catch { } try { t.n = s as i64; } catch { } delete(k); delete(s);"#,
        [r#"{"s": "bob"}"#], Rows(&[(r#"{"n": 2, "t": {"n": 1}}"#, None)]);
    a_keyed_write_of_an_object_that_does_not_fit_raises_once:
        r#"k: str; Object.assign($, json(_raw)); t = {o: {a: 1, b: 2}, w: 2}; t[k] = $.v; $ = {t: t};"#,
        [r#"{"k": "o", "v": "z"}"#, r#"{"k": "o", "v": {"a": 3, "b": "y"}}"#, r#"{"k": "x", "v": "z"}"#],
        Rows(&[
            (r#"{"t": {"w": 2}}"#, Some(r#""z", which could not convert to {a: i64, b: i64, ...} in t.o"#)),
            (r#"{"t": {"o": {"a": 3}, "w": 2}}"#, Some(r#"{"a":3,"b":"y"}, which could not convert to {a: i64, b: i64, ...} in t.o"#)),
            (r#"{"t": {"o": {"a": 1, "b": 2}, "w": 2, "x": "z"}}"#, None),
        ]);
    undeclared_is_a_value: "a: i64; Object.assign($, kv(_raw)) b = $.undeclared().b;",
        ["a=1 b=2"], Rows(&[(r#"{"a": 1, "b": "2"}"#, None)]);
    switch_is_an_if_chain: r#"Object.assign($, json(_raw) as {c: str}); switch (c) { case "a": x = 1; break; case "b": x = 2; break; default: x = 0; }"#,
        [r#"{"c": "a"}"#, r#"{"c": "z"}"#], Rows(&[(r#"{"c": "a", "x": 1}"#, None), (r#"{"c": "z", "x": 0}"#, None)]);

    // -- a write under an object keeps the rest of it, a local's and a field's
    a_write_under_a_locals_key_keeps_the_rest_of_it: "let o = json(_raw); o.j.z = 1; r: variant = o;",
        [r#"{"k": 1, "j": {"a": 2}}"#], Rows(&[(r#"{"r": {"k": 1, "j": {"a": 2, "z": 1}}}"#, None)]);
    a_delete_takes_a_key_out_of_a_local: "let o = json(_raw); delete(o.k); r: variant = o;",
        [r#"{"k": 1, "j": 2}"#], Rows(&[(r#"{"r": {"j": 2}}"#, None)]);
    a_guarded_delete_takes_a_key_out_of_a_local: "let o = json(_raw); let f: bool = o.f as bool; if (f) { delete(o.k); } r: variant = o;",
        [r#"{"k": 1, "f": true}"#, r#"{"k": 1, "f": false}"#],
        Rows(&[(r#"{"r": {"f": true}}"#, None), (r#"{"r": {"k": 1, "f": false}}"#, None)]);
    a_loop_keeps_what_a_trip_before_wrote_to_a_local: "let o = {}; for (let x of [1, 2]) { if (x == 1) { o.k = 5; } } r = o.k;",
        ["{}"], Rows(&[(r#"{"r": 5}"#, None)]);
    a_local_opened_in_an_if_is_written_as_one_outside_it:
        "let f: bool = true as bool; if (f) { let o = json(_raw); let g: bool = o.g as bool; if (g) { delete(o.k); o.j.z = 1; } for (let x of [1, 2]) { if (x == 1) { o.n = 5; } } r = o; }",
        [r#"{"k": 1, "j": {"a": 2}, "g": true}"#, r#"{"k": 1, "j": 7, "g": false}"#],
        Rows(&[
            (r#"{"r": {"j": {"a": 2, "z": 1}, "g": true, "n": 5}}"#, None),
            (r#"{"r": {"k": 1, "j": 7, "g": false, "n": 5}}"#, None),
        ]);
    a_cleared_key_stays_gone_in_a_variant: "o = json(_raw); o.k = null; r: variant = o; q: array<variant> = [o]; p = o as {a: i64, ...};",
        [r#"{"k": 1, "a": 2}"#],
        Rows(&[(r#"{"o": {"a": 2}, "r": {"a": 2}, "q": [{"a": 2}], "p": {"a": 2}}"#, None)]);
    // -- a write under a variant converts it to an object, as `{...}` does
    a_write_under_a_variant_converts_it_and_raises: "Object.assign($, json(_raw)); q.k = 9;",
        [r#"{"q": [1]}"#, r#"{"q": {"z": 1}}"#, r#"{"q": "bob"}"#, r#"{"q": null}"#],
        Rows(&[
            (r#"{"q": {"k": 9}}"#, Some("[1], which could not convert to {...} in q")),
            (r#"{"q": {"z": 1, "k": 9}}"#, None),
            (r#"{"q": {"k": 9}}"#, Some(r#"q is "bob", which could not convert to {...} in q"#)),
            (r#"{"q": {"k": 9}}"#, None),
        ]);
    a_typed_write_under_a_variant_converts_it_and_raises: "Object.assign($, json(_raw)); q.k := 9;",
        [r#"{"q": [1]}"#, r#"{"q": {"z": 1}}"#, r#"{"q": "bob"}"#, r#"{"q": null}"#],
        Rows(&[
            (r#"{"q": {"k": 9}}"#, Some("[1], which could not convert to {...} in q")),
            (r#"{"q": {"z": 1, "k": 9}}"#, None),
            (r#"{"q": {"k": 9}}"#, Some(r#"q is "bob", which could not convert to {...} in q"#)),
            (r#"{"q": {"k": 9}}"#, None),
        ]);
    a_declaration_under_a_variant_is_a_typed_write: "Object.assign($, json(_raw)); q.k: i64 = 9;",
        [r#"{"q": [1]}"#, r#"{"q": "bob"}"#],
        Rows(&[(r#"{"q": {"k": 9}}"#, Some("[1], which could not convert to {...} in q")), (r#"{"q": {"k": 9}}"#, Some(r#"q is "bob", which could not convert to {...} in q"#))]);
    a_typed_write_under_a_value_of_a_known_type_is_refused: "n = 5; n.k := 9;",
        ["{}"], Error(&["`n` is i64 and has no fields"]);
    a_field_written_under_a_variant_has_the_type_of_its_value: "Object.assign($, json(_raw)); q.k = 9; n = q.k + 1; delete(q);",
        [r#"{"q": [1]}"#], Rows(&[(r#"{"n": 10}"#, None)]);
    a_guarded_write_under_a_variant_leaves_it_where_it_does_not_run: "f: bool; Object.assign($, json(_raw)); if (f) { q.k = 9; } t = typeOf(q); delete(f);",
        [r#"{"f": false, "q": [1]}"#, r#"{"f": true, "q": [1]}"#, r#"{"f": false, "q": {"z": 1}}"#, r#"{"f": true, "q": {"z": 1}}"#],
        Rows(&[
            (r#"{"q": [1], "t": "array"}"#, None),
            (r#"{"q": {"k": 9}, "t": "object"}"#, Some("[1], which could not convert to {...} in q")),
            (r#"{"q": {"z": 1}, "t": "object"}"#, None),
            (r#"{"q": {"z": 1, "k": 9}, "t": "object"}"#, None),
        ]);
    a_merge_after_a_skipped_write_under_a_variant_keeps_it: "f: bool; Object.assign($, json(_raw)); if (f) { q.k = 9; } Object.assign($, {n: 1}); delete(f);",
        [r#"{"f": false, "q": [1]}"#], Rows(&[(r#"{"q": [1], "n": 1}"#, None)]);
    a_move_under_a_variant_converts_it_and_raises: "Object.assign($, json(_raw)); y = \"nine\"; move(y, q.k);",
        [r#"{"q": [1]}"#, r#"{"q": {"z": 1, "k": 9}}"#],
        Rows(&[(r#"{"q": {"k": "nine"}}"#, Some("[1], which could not convert to {...} in q")), (r#"{"q": {"z": 1, "k": "nine"}}"#, None)]);
    a_write_under_a_copy_of_a_variant_leaves_the_first: "Object.assign($, json(_raw)); let v = $.q; v.k = 9; w = v;",
        [r#"{"q": {"z": 1}}"#, r#"{"q": [1]}"#],
        Rows(&[
            (r#"{"q": {"z": 1}, "w": {"z": 1, "k": 9}}"#, None),
            (r#"{"q": [1], "w": {"k": 9}}"#, Some("[1], which could not convert to {...} in v")),
        ]);
    a_write_two_keys_under_a_variant_converts_both: "Object.assign($, json(_raw)); q.a.b = 9;",
        [r#"{"q": {"a": [1], "z": 1}}"#, r#"{"q": {"a": {"c": 1}}}"#, r#"{"q": [1]}"#],
        Rows(&[
            (r#"{"q": {"a": {"b": 9}, "z": 1}}"#, Some("could not convert to {...} in q.a")),
            (r#"{"q": {"a": {"b": 9, "c": 1}}}"#, None),
            (r#"{"q": {"a": {"b": 9}}}"#, Some("could not convert to {...} in q")),
        ]);
    a_keyed_write_under_a_variant_converts_it_and_raises: "Object.assign($, json(_raw)); let v = $.q; let k: str = \"k\"; v[k] = 9; q = v;",
        [r#"{"q": [1]}"#, r#"{"q": {"z": 1}}"#],
        Rows(&[(r#"{"q": {"k": 9}}"#, Some("[1], which could not convert to {...} in v")), (r#"{"q": {"z": 1, "k": 9}}"#, None)]);
    a_delete_under_a_key_makes_an_object_as_a_write_does: "Object.assign($, json(_raw)); delete(q.z);",
        [
            r#"{"q": [1]}"#,
            r#"{"q": "bob"}"#,
            r#"{"q": 7}"#,
            r#"{"q": 2.5}"#,
            r#"{"q": true}"#,
            r#"{"q": null}"#,
            r#"{"q": {"z": 1, "y": 2}}"#,
            "{}"
        ],
        Rows(&[
            ("{}", Some(r#"[1], which could not convert to {...} in q"#)),
            ("{}", Some(r#"q is "bob", which could not convert to {...} in q"#)),
            ("{}", Some(r#"7, which could not convert to {...} in q"#)),
            ("{}", Some(r#"2.5, which could not convert to {...} in q"#)),
            ("{}", Some(r#"true, which could not convert to {...} in q"#)),
            ("{}", None),
            (r#"{"q": {"y": 2}}"#, None),
            ("{}", None),
        ]);
    a_write_under_a_key_makes_an_object: "Object.assign($, json(_raw)); q.z = 9;",
        [
            r#"{"q": [1]}"#,
            r#"{"q": "bob"}"#,
            r#"{"q": 7}"#,
            r#"{"q": 2.5}"#,
            r#"{"q": true}"#,
            r#"{"q": null}"#,
            r#"{"q": {"z": 1, "y": 2}}"#,
            "{}"
        ],
        Rows(&[
            (r#"{"q": {"z": 9}}"#, Some(r#"[1], which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"q is "bob", which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"7, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"2.5, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"true, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, None),
            (r#"{"q": {"z": 9, "y": 2}}"#, None),
            (r#"{"q": {"z": 9}}"#, None),
        ]);
    a_retyping_write_under_a_key_makes_an_object: "Object.assign($, json(_raw)); q.z := 9;",
        [
            r#"{"q": [1]}"#,
            r#"{"q": "bob"}"#,
            r#"{"q": 7}"#,
            r#"{"q": 2.5}"#,
            r#"{"q": true}"#,
            r#"{"q": null}"#,
            r#"{"q": {"z": 1, "y": 2}}"#,
            "{}"
        ],
        Rows(&[
            (r#"{"q": {"z": 9}}"#, Some(r#"[1], which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"q is "bob", which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"7, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"2.5, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, Some(r#"true, which could not convert to {...} in q"#)),
            (r#"{"q": {"z": 9}}"#, None),
            (r#"{"q": {"z": 9, "y": 2}}"#, None),
            (r#"{"q": {"z": 9}}"#, None),
        ]);
    a_write_under_a_key_of_a_value_with_a_type_is_refused: "q = [1]; q.z = 9;",
        ["{}"], Error(&["`q` is array<i64> and has no fields"]);
    a_retyping_write_under_a_key_of_a_value_with_a_type_is_refused: "q = [1]; q.z := 9;",
        ["{}"], Error(&["`q` is array<i64> and has no fields"]);
    a_delete_under_a_key_of_a_value_with_a_type_is_refused: "q = [1]; delete(q.z);",
        ["{}"], Error(&["`q` is array<i64> and has no fields"]);
    a_keyed_write_opens_a_closed_object: "Object.assign($, json(_raw)); let k: str = $.k as str; t: {z: i64, in: {x: i64}} = {z: 0, in: {x: 1}}; t[k] = 5; t.in[k] = 6;",
        [r#"{"k": "z"}"#, r#"{"k": "new"}"#],
        Rows(&[
            (r#"{"k": "z", "t": {"z": 5, "in": {"x": 1, "z": 6}}}"#, None),
            (r#"{"k": "new", "t": {"z": 0, "new": 5, "in": {"x": 1, "new": 6}}}"#, None),
        ]);
    an_object_written_by_a_computed_key_keeps_its_new_keys: r#"Object.assign($, json(_raw) as {k: str}); o = {sub: {a: 1}}; o[k] = {a: 2, extra: "x"};"#,
        [r#"{"k": "sub"}"#, r#"{"k": "new"}"#],
        Rows(&[(r#"{"k": "sub", "o": {"sub": {"a": 2, "extra": "x"}}}"#, None), (r#"{"k": "new", "o": {"sub": {"a": 1}, "new": {"a": 2, "extra": "x"}}}"#, None)]);
    a_parsed_object_written_by_a_computed_key_keeps_its_new_keys: r#"Object.assign($, json(_raw) as {k: str, t: str}); o = {sub: {a: 1}}; o[k] = json(t); delete(t);"#,
        [r#"{"k": "sub", "t": "{\"a\": \"2\", \"extra\": {\"b\": 3}}"}"#, r#"{"k": "new", "t": "{\"a\": 2, \"extra\": 4}"}"#],
        Rows(&[(r#"{"k": "sub", "o": {"sub": {"a": 2, "extra": {"b": 3}}}}"#, None), (r#"{"k": "new", "o": {"sub": {"a": 1}, "new": {"a": 2, "extra": 4}}}"#, None)]);
    a_loop_makes_the_records_unclaimed_fields_once: r#"for (let x of [1, 2]) { try { Object.assign($, json(_raw)) } catch (e) { c = 1; } }"#,
        [r#"{"b": 5}"#, "{"], Rows(&[(r#"{"b": 5}"#, None), (r#"{"c": 1}"#, None)]);
    a_guarded_write_under_a_key_keeps_a_value_on_the_rows_it_skips:
        "o = json(_raw); let f: bool = o.f as bool; if (f) { o.j.z = 5; } r: variant = o; n = keys(o);",
        [r#"{"j": 7, "f": false}"#, r#"{"j": 7, "f": true}"#],
        Rows(&[
            (r#"{"o": {"j": 7, "f": false}, "r": {"j": 7, "f": false}, "n": ["j", "f"]}"#, None),
            (r#"{"o": {"j": {"z": 5}, "f": true}, "r": {"j": {"z": 5}, "f": true}, "n": ["j", "f"]}"#, Some("7, which could not convert to {...} in o.j")),
        ]);
    a_write_under_a_key_raises_over_a_value: "Object.assign($, json(_raw)); j.z = 1;",
        [r#"{"j": 7, "k": 1}"#, r#"{"j": {"a": 2}}"#],
        Rows(&[(r#"{"j": {"z": 1}, "k": 1}"#, Some("7, which could not convert to {...} in j")), (r#"{"j": {"a": 2, "z": 1}}"#, None)]);
    type_null_deletes_a_name: "n = 1; n := null; o = {a: 1, b: 2}; o.a := null;",
        ["{}"], Rows(&[(r#"{"o": {"b": 2}}"#, None)]);
    type_null_deletes_a_key_nothing_declares: "Object.assign($, json(_raw)); k = null; o.a := null; o.p.q = null;",
        [r#"{"k": 1, "o": {"a": 1, "b": 2, "p": {"q": 1, "r": 2}}}"#, r#"{"o": {"p": 7}}"#, r#"{"o": 7}"#],
        Rows(&[
            (r#"{"o": {"b": 2, "p": {"r": 2}}}"#, None),
            ("{}", Some("7, which could not convert to {...} in o.p")),
            ("{}", Some("7, which could not convert to {...} in o")),
        ]);
    a_deleted_name_takes_a_new_type: r#"n = 1; delete(n); n = "x";"#,
        ["{}"], Rows(&[(r#"{"n": "x"}"#, None)]);
    a_deleted_name_is_no_field: "n = 1; delete(n); x = n;",
        ["{}"], Error(&["`n` is not a field"]);
    a_null_value_keeps_a_type: r#"n: i64 = 1; n = null; n = "x";"#,
        ["{}"], Error(&["`n`", "str"]);
    a_delete_of_a_key_nothing_declares_in_a_try_that_fails: "s: str; Object.assign($, json(_raw)) try { delete(k); n = parseInt(s); } catch { }",
        [r#"{"k": 1, "s": "a"}"#], Rows(&[(r#"{"s": "a"}"#, None)]);
    a_delete_of_a_key_nothing_declares_after_a_try_failed: "s: str; Object.assign($, json(_raw)) try { n = parseInt(s); delete(k); } catch { }",
        [r#"{"k": 1, "s": "a"}"#], Rows(&[(r#"{"k": 1, "s": "a"}"#, None)]);
    a_delete_in_an_if_keeps_the_type: r#"f = _raw == "x"; n = 1; if (f) { delete(n); } n = "a";"#,
        ["x", "y"], Error(&["`n`"]);
    a_first_write_in_an_if_gives_the_type: r#"f = _raw == "x"; if (f) { n = 1; } n = "a";"#,
        ["x", "y"], Error(&["`n`"]);

    // -- the statements and parse functions, where the cases above leave a form out
    a_guarded_delete_of_a_bound_name_runs_only_on_its_rows: r#"Object.assign($, json(_raw) as {f: bool}); x: i64 = 1; if (f) delete(x);"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"f": true}"#, None), (r#"{"f": false, "x": 1}"#, None)]);
    move_renames_a_field: "Object.assign($, json(_raw)) move(a, c);",
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"b": 2, "c": 1}"#, None)]);
    a_guarded_move_runs_only_on_its_rows: "Object.assign($, json(_raw) as {f: bool}); if (f) move(a, c);",
        [r#"{"f": true, "a": 1}"#, r#"{"f": false, "a": 2}"#],
        Rows(&[(r#"{"f": true, "c": 1}"#, None), (r#"{"f": false, "a": 2}"#, None)]);
    a_guarded_move_clears_a_declared_field: "a: str; c: str; f: bool; Object.assign($, json(_raw)) if (f) move(a, c);",
        [r#"{"f": true, "a": "x"}"#, r#"{"f": false, "a": "y"}"#],
        Rows(&[(r#"{"f": true, "c": "x"}"#, None), (r#"{"f": false, "a": "y"}"#, None)]);
    a_guarded_delete_of_a_declared_field_runs_only_on_its_rows: "a: str; f: bool; Object.assign($, json(_raw)) if (f) delete(a);",
        [r#"{"f": true, "a": "x"}"#, r#"{"f": false, "a": "x"}"#],
        Rows(&[(r#"{"f": true}"#, None), (r#"{"f": false, "a": "x"}"#, None)]);
    a_switch_computes_its_subject_once: r#"n: i64; Object.assign($, json(_raw)) x: str = null as str; switch (n + 1) { case 2: x = "two"; break; case 3: x = "three"; break; default: x = "other"; }"#,
        [r#"{"n": 1}"#, r#"{"n": 2}"#, r#"{"n": 5}"#],
        Rows(&[(r#"{"n": 1, "x": "two"}"#, None), (r#"{"n": 2, "x": "three"}"#, None), (r#"{"n": 5, "x": "other"}"#, None)]);
    a_label_stacked_on_default_is_default_s: r#"Object.assign($, json(_raw) as {c: str}); x: i64 = 0; switch (c) { case "a": x = 1; break; case "b": default: x = 2; }"#,
        [r#"{"c": "a"}"#, r#"{"c": "b"}"#, r#"{"c": "z"}"#],
        Rows(&[(r#"{"c": "a", "x": 1}"#, None), (r#"{"c": "b", "x": 2}"#, None), (r#"{"c": "z", "x": 2}"#, None)]);
    a_switch_takes_the_first_case_that_matches: r#"Object.assign($, json(_raw) as {c: str}); x: i64 = 0; switch (c) { case "a": x = 1; break; case "a": x = 2; break; }"#,
        [r#"{"c": "a"}"#], Rows(&[(r#"{"c": "a", "x": 1}"#, None)]);
    a_switch_where_every_case_returns_is_a_value: r#"Object.assign($, json(_raw) as {c: str}); function f(c: str): i64 { switch (c) { case "a": case "b": return 1; case "c": return 2; default: return 3; } } x = f(c);"#,
        [r#"{"c": "b"}"#, r#"{"c": "c"}"#, r#"{"c": "z"}"#],
        Rows(&[(r#"{"c": "b", "x": 1}"#, None), (r#"{"c": "c", "x": 2}"#, None), (r#"{"c": "z", "x": 3}"#, None)]);
    an_else_takes_one_statement_without_braces: r#"Object.assign($, json(_raw) as {n: i64}); if (n > 1) x = "big"; else x = "small";"#,
        [r#"{"n": 2}"#, r#"{"n": 0}"#], Rows(&[(r#"{"n": 2, "x": "big"}"#, None), (r#"{"n": 0, "x": "small"}"#, None)]);
    kv_takes_its_separators: r#"Object.assign($, kv(_raw, {pairSep: ";", kvSep: ":"}))"#,
        ["a:x;b:y"], Rows(&[(r#"{"a": "x", "b": "y"}"#, None)]);
    a_built_object_takes_a_key_only_the_row_knows: r#"let k = "b"; x = {a: 1}; x[k] = "v";"#,
        ["{}"], Rows(&[(r#"{"x": {"a": 1, "b": "v"}}"#, None)]);
    a_parse_lays_keys_into_a_built_object: "x = {a: 1}; Object.assign($, json(_raw)); y = x.b;",
        [r#"{"x": {"b": 2}}"#], Rows(&[(r#"{"x": {"a": 1, "b": 2}, "y": 2}"#, None)]);
    object_assign_parses_into_a_local: r#"let v = {}; Object.assign(v, grok(_raw, ["%{INT:status}"])); s = v.status;"#,
        ["200"], Rows(&[(r#"{"s": 200}"#, None)]);
    object_assign_merges_each_source_in_turn: r#"x = {a: 1}; Object.assign(x, json(_raw), {c: 3}); y: i64 = x.b as i64;"#,
        [r#"{"b": "2"}"#], Rows(&[(r#"{"x": {"a": 1, "b": "2", "c": 3}, "y": 2}"#, None)]);
    object_assign_adds_a_new_key_to_a_closed_object: r#"x: {a: i64} = {a: 1}; Object.assign(x, {b: 2});"#,
        ["{}"], Rows(&[(r#"{"x": {"a": 1, "b": 2}}"#, None)]);
    a_merge_adds_a_new_key_to_a_closed_object_in_the_record: r#"x: {a: i64} = {a: 1}; Object.assign($, {x: {b: 2}});"#,
        ["{}"], Rows(&[(r#"{"x": {"a": 1, "b": 2}}"#, None)]);
    a_merge_writes_raw_as_any_other_field:
        r#"let d = json(_raw); Object.assign($, json(_raw)); a = _raw;
           _raw = null; Object.assign($, d); b = _raw;
           _raw = null; Object.assign($, d.v); $ = {a, b, c: _raw};"#,
        [r#"{"_raw": "x", "v": {"_raw": "y"}}"#, r#"{"v": {"_raw": "y"}}"#],
        Rows(&[(r#"{"a": "x", "b": "x", "c": "y"}"#, None),
               (r#"{"a": "{\"v\": {\"_raw\": \"y\"}}", "c": "y"}"#, None)]);
    a_merge_writes_a_key_over_a_null_field:
        r#"Object.assign($, json(_raw) as {s: str}); x = null; Object.assign($, json(s)); delete(s);"#,
        [r#"{"s": "{\"x\": 5}"}"#], Rows(&[(r#"{"x": 5}"#, None)]);
    a_value_merged_into_the_record_raises_an_exception:
        r#"Object.assign($, json(_raw)); Object.assign($, v); delete(v);"#, [r#"{"v": 5, "k": 1}"#, r#"{"v": "bob"}"#],
        Rows(&[(r#"{"k": 1}"#, Some("5, which could not convert to {...}")), ("{}", Some(r#""bob", which could not convert to {...}"#))]);
    a_merge_writes_a_new_field_from_the_record_s_key_of_its_name:
        r#"Object.assign($, json(_raw)); Object.assign($, {n: n});"#, [r#"{"n": 1, "k": 2}"#, r#"{"k": 2}"#],
        Rows(&[(r#"{"n": 1, "k": 2}"#, None), (r#"{"k": 2}"#, None)]);
    a_destination_key_under_an_object_is_like_any_other:
        r#"let v = json(_raw); p = {__destination: {topic: "old"}}; Object.assign(p, v);"#,
        [r#"{"__destination": {"topic": "new"}}"#], Rows(&[(r#"{"p": {"__destination": {"topic": "new"}}}"#, None)]);
    a_destination_key_in_the_data_stays_data:
        r#"let v = json(_raw); __destination = {topic: "a"}; $ := {...v}; t = __destination.topic;"#,
        [r#"{"__destination": {"topic": "z"}}"#], Rows(&[(r#"{"t": "a"}"#, None)]);
    a_merge_writes_a_field_that_a_local_hides:
        r#"host = "a"; let host = "b"; Object.assign($, json(_raw)); seen = host;"#,
        [r#"{"host": "h"}"#, r#"{"q": 5}"#],
        Rows(&[(r#"{"host": "h", "seen": "b"}"#, None), (r#"{"host": "a", "q": 5, "seen": "b"}"#, None)]);
    a_parse_adds_its_fields_to_an_object_made_in_a_loop:
        r#"t = ""; for (let c of ["7", "8"]) { let r = {}; Object.assign(r, csv(c, ["n"])); t = t + r.n; }"#,
        ["{}"], Rows(&[(r#"{"t": "78"}"#, None)]);
    object_assign_converts_a_parse_to_the_target_s_fields: r#"let v = {a: 1}; Object.assign(v, grok(_raw, ["%{INT:a}"])); t = v.a;"#,
        ["200"], Rows(&[(r#"{"t": 200}"#, None)]);
    a_failed_parse_merges_nothing: r#"Object.assign($, json(_raw)); let v = {}; Object.assign(v, grok($.s, ["%{INT:status}"]));"#,
        [r#"{"s": "1"}"#], Error(&["`s`"]);
    object_assign_has_no_value: r#"o = {a: 1}; $ = Object.assign(o, {b: 2});"#,
        ["{}"], Error(&["`Object.assign` is a statement"]);
    csv_takes_its_delimiter: r#"Object.assign($, csv(_raw, ["a", "b"], {delimiter: "|"}))"#,
        ["1|x"], Rows(&[(r#"{"a": "1", "b": "x"}"#, None)]);
    a_null_header_skips_its_column: r#"Object.assign($, csv(_raw, [null, "b", null]))"#,
        ["1,x,2"], Rows(&[(r#"{"b": "x"}"#, None)]);
    grok_takes_named_patterns: r#"Object.assign($, grok(_raw, ["%{NUM:n}"], {patterns: {NUM: "[0-9]+"}}) as {n: i64, ...})"#,
        ["42"], Rows(&[(r#"{"n": 42}"#, None)]);
    a_type_declared_under_an_if_types_only_its_rows:
        r#"kind: str; Object.assign($, json(_raw)); if (kind == "a") { status: i64 = status; }"#,
        [r#"{"kind": "a", "status": "5"}"#, r#"{"kind": "b", "status": "x"}"#],
        Rows(&[(r#"{"kind": "a", "status": 5}"#, None), (r#"{"kind": "b", "status": "x"}"#, None)]);
    a_parse_assigned_into_a_name_cites_the_name: r#"Object.assign($, json(_raw) as {s: str}); o: {n: i64, ...} = {n: 1}; Object.assign(o, json(s));"#,
        [r#"{"s": "{\"n\": \"x\"}"}"#], Rows(&[(r#"{"o": {"n": 1}, "s": "{\"n\": \"x\"}"}"#, Some(r#""x", which could not convert to i64 in o.n"#))]);
    a_variant_assigned_into_a_name_cites_the_name: r#"Object.assign($, json(_raw)) o: {n: i64, ...} = {n: 1}; Object.assign(o, v);"#,
        [r#"{"v": {"n": "x"}}"#], Rows(&[(r#"{"o": {"n": 1}, "v": {"n": "x"}}"#, Some(r#""x", which could not convert to i64 in o.n"#))]);
    object_assign_lays_over_a_variant_its_target_holds: r#"Object.assign($, json(_raw)) o = $.a; Object.assign(o, b);"#,
        [r#"{"a":{"x":1},"b":{"y":2}}"#],
        Rows(&[(r#"{"a":{"x":1},"b":{"y":2},"o":{"x":1,"y":2}}"#, None)]);
    object_assign_into_a_value_is_refused: r#"Object.assign($, json(_raw) as {t: str}); o = "s"; Object.assign(o, json(t));"#,
        [r#"{"t":"{}"}"#], Error(&["spread"]);
    a_parse_that_misses_keeps_what_a_local_holds: r#"Object.assign($, json(_raw) as {a: str, b: str}); let v = {}; Object.assign(v, json(a)); Object.assign(v, grok(b, ["%{INT:z}"])); s = v.z;"#,
        [r#"{"a":"{\"z\":\"5\"}","b":"nope"}"#],
        Rows(&[(r#"{"a":"{\"z\":\"5\"}","b":"nope","s":"5"}"#, Some(r#"b is "nope", which grok could not parse"#))]);
    a_guarded_lookup_into_a_local_writes_the_rows_it_takes: r#"Object.assign($, json(_raw) as {f: bool, s: str}); let v = {}; if (f) { Object.assign(v, lookup("codes", s, {column: "code", fields: {text: "message"}})) } t = v.text;"#,
        [r#"{"f": false, "s": "200", "text": "rec"}"#, r#"{"f": true, "s": "999", "text": "rec"}"#, r#"{"f": true, "s": "200", "text": "rec"}"#],
        Rows(&[
            (r#"{"f": false, "s": "200", "text": "rec"}"#, None),
            (r#"{"f": true, "s": "999", "text": "rec"}"#, None),
            (r#"{"f": true, "s": "200", "text": "rec", "t": "ok"}"#, None),
        ]);
    a_parse_written_to_the_record_replaces_it: r#"Object.assign($, json(_raw) as {s: str}); n = 1; $ := json(s);"#,
        [r#"{"s": "{\"a\": 1}", "b": 2}"#, r#"{"s": "{\"b\": 3}", "c": 4}"#],
        Rows(&[(r#"{"a": 1}"#, None), (r#"{"b": 3}"#, None)]);
    scalars_that_do_not_meet_blend_to_a_variant: r#"Object.assign($, json(_raw) as {f: bool, s: str}); if (f) { x = 1 } else { x = s }"#,
        [r#"{"f": true, "s": "a"}"#, r#"{"f": false, "s": "a"}"#],
        Rows(&[(r#"{"f": true, "s": "a", "x": 1}"#, None), (r#"{"f": false, "s": "a", "x": "a"}"#, None)]);
    an_object_and_a_scalar_blend_to_a_variant: r#"Object.assign($, json(_raw) as {f: bool}); if (f) { o = {a: 1} } else { o = 2 }"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"f": true, "o": {"a": 1}}"#, None), (r#"{"f": false, "o": 2}"#, None)]);
    a_guarded_write_over_a_value_of_another_type_blends_to_a_variant: r#"Object.assign($, json(_raw) as {f: bool}); x = "s"; if (f) { o = 1 } else { o = x }"#,
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"f": true, "x": "s", "o": 1}"#, None), (r#"{"f": false, "x": "s", "o": "s"}"#, None)]);
    a_guarded_parse_into_a_name_keeps_a_skipped_rows_key: r#"Object.assign($, json(_raw) as {f: bool, s: str, x: {...}}); if (f) { Object.assign(x, grok(s, ["%{INT:n}"])) }"#,
        [r#"{"f": false, "s": "5", "x": {"n": "4"}}"#, r#"{"f": true, "s": "5", "x": {"n": "4"}}"#],
        Rows(&[(r#"{"f": false, "s": "5", "x": {"n": "4"}}"#, None), (r#"{"f": true, "s": "5", "x": {"n": 5}}"#, None)]);
    object_assign_lays_a_variant_over_what_its_target_holds: r#"Object.assign($, json(_raw) as {f: bool}); o = {a: {b: 1}, n: 1}; if (f) { Object.assign(o, v) }"#,
        [r#"{"f": true, "v": {"a": {"c": 2}, "n": 7, "z": 3}}"#, r#"{"f": false, "v": {"n": 7}}"#],
        Rows(&[
            (r#"{"f": true, "v": {"a": {"c": 2}, "n": 7, "z": 3}, "o": {"a": {"b": 1, "c": 2}, "n": 7, "z": 3}}"#, None),
            (r#"{"f": false, "v": {"n": 7}, "o": {"a": {"b": 1}, "n": 1}}"#, None),
        ]);
    object_assign_into_a_name_nothing_binds_makes_an_object: r#"Object.assign($, json(_raw) as {s: str}); Object.assign(q, json(s));"#,
        [r#"{"s": "{\"a\": 1}"}"#, r#"{"s": "{\"a\": 1}", "q": {"b": 2}}"#],
        Rows(&[(r#"{"s": "{\"a\": 1}", "q": {"a": 1}}"#, None), (r#"{"s": "{\"a\": 1}", "q": {"a": 1, "b": 2}}"#, None)]);
    object_assign_under_an_if_writes_the_rows_it_takes:
        r#"kind: str; Object.assign($, json(_raw)); if (kind == "a") { Object.assign($, {tag: "x"}); }"#,
        [r#"{"kind": "a"}"#, r#"{"kind": "b"}"#],
        Rows(&[(r#"{"kind": "a", "tag": "x"}"#, None), (r#"{"kind": "b"}"#, None)]);
    object_assign_under_an_if_takes_an_object_of_known_keys:
        r#"kind: str; Object.assign($, json(_raw)); v = {n: 1}; if (kind == "a") { Object.assign($, v); }"#,
        [r#"{"kind": "a"}"#, r#"{"kind": "b"}"#],
        Rows(&[(r#"{"kind": "a", "v": {"n": 1}, "n": 1}"#, None), (r#"{"kind": "b", "v": {"n": 1}}"#, None)]);
    object_assign_in_a_loop_lays_each_trips_object:
        "xs: array<{...}>; Object.assign($, json(_raw)); o = {}; for (let x of xs) { Object.assign($, x); Object.assign(o, x); } delete(xs);",
        [r#"{"xs": [{"a": 1}, {"b": 2}], "a": 0}"#, r#"{"xs": [], "a": 0}"#],
        Rows(&[(r#"{"a": 1, "b": 2, "o": {"a": 1, "b": 2}}"#, None), (r#"{"a": 0}"#, None)]);
    an_open_objects_keys_take_the_type_of_the_field_they_meet:
        "f: bool; n: i64; m: i64; v: {m: i64, ...}; Object.assign($, json(_raw)); if (f) { Object.assign($, v); } n = n + m; delete(f, v);",
        [r#"{"f": true, "n": 1, "m": 0, "v": {"m": 2, "n": "5"}}"#, r#"{"f": false, "n": 1, "m": 0, "v": {"m": 2, "n": "5"}}"#],
        Rows(&[(r#"{"n": 7, "m": 2}"#, None), (r#"{"n": 1, "m": 0}"#, None)]);
    a_merge_in_a_loop_keeps_each_fields_type:
        "by: bytes; n: i64; xs: array<{...}>; Object.assign($, json(_raw)); for (let x of xs) { Object.assign($, x); Object.assign($, {l: length(by)}); } n = n + 1; delete(by, xs);",
        [r#"{"by": "aGk=", "n": 1, "xs": [{"n": 2}, {"by": "aGkh", "k": 3}]}"#],
        Rows(&[(r#"{"n": 3, "k": 3, "l": 3}"#, None)]);
    a_record_write_that_changes_a_fields_type_in_a_loop_is_refused:
        r#"n: i64; Object.assign($, json(_raw)); for (let x of [1, 2]) { $ = {n: "a"}; }"#,
        [r#"{"n": 1}"#], Error(&["`n` is i64", r#"`$ := {n: "a"}`"#]);
    a_literals_value_that_may_be_null_keeps_the_field_where_it_is:
        "n: i64; q: i64; Object.assign($, json(_raw)); Object.assign($, {n: q}); m = n + 1;",
        [r#"{"n": 1, "q": 5}"#, r#"{"n": 1}"#],
        Rows(&[(r#"{"n": 5, "q": 5, "m": 6}"#, None), (r#"{"n": 1, "m": 2}"#, None)]);
    a_guarded_merge_adds_its_new_key_to_a_closed_object:
        "f: bool; Object.assign($, json(_raw)); o: {n: i64} = {n: 1}; if (f) { Object.assign(o, {n: 2, z: 3}); }",
        [r#"{"f": true}"#, r#"{"f": false}"#],
        Rows(&[(r#"{"f": true, "o": {"n": 2, "z": 3}}"#, None), (r#"{"f": false, "o": {"n": 1}}"#, None)]);
    a_null_over_an_object_keeps_its_fields_types:
        r#"o: {a: str, b: {c: str}, ...} = json(_raw); o.b = null; p = o; c: str = o.b.c ?? "none";"#,
        [r#"{"a": "x", "b": {"c": "y"}}"#],
        Rows(&[(r#"{"o": {"a": "x"}, "p": {"a": "x"}, "c": "none"}"#, None)]);
    // A number is read as a `datetime` as the text of its digits is: an epoch, or a date without separators.
    a_number_reads_as_a_datetime_as_its_text_does: "x = json(_raw) as {ts: datetime};",
        [r#"{"ts": 1710487800}"#, r#"{"ts": "1710487800"}"#, r#"{"ts": 1710487800.5}"#, r#"{"ts": "1710487800.5"}"#, r#"{"ts": 20240315}"#, r#"{"ts": "20240315"}"#],
        Rows(&[
            (r#"{"x": {"ts": "2024-03-15T07:30:00.000000Z"}}"#, None), (r#"{"x": {"ts": "2024-03-15T07:30:00.000000Z"}}"#, None),
            (r#"{"x": {"ts": "2024-03-15T07:30:00.500000Z"}}"#, None), (r#"{"x": {"ts": "2024-03-15T07:30:00.500000Z"}}"#, None),
            (r#"{"x": {"ts": "2024-03-15T00:00:00.000000Z"}}"#, None), (r#"{"x": {"ts": "2024-03-15T00:00:00.000000Z"}}"#, None),
        ]);
    a_number_converts_to_a_datetime_as_its_text_does:
        "x = json(_raw) as {n: i64, f: f64, s: str}; a = x.n as datetime; b = x.f as datetime; c = x.s as datetime; delete(x);",
        [r#"{"n": 20240315, "f": 20240315, "s": "20240315"}"#, r#"{"n": 1710487800, "f": 1710487800, "s": "1710487800"}"#],
        Rows(&[
            (r#"{"a": "2024-03-15T00:00:00.000000Z", "b": "2024-03-15T00:00:00.000000Z", "c": "2024-03-15T00:00:00.000000Z"}"#, None),
            (r#"{"a": "2024-03-15T07:30:00.000000Z", "b": "2024-03-15T07:30:00.000000Z", "c": "2024-03-15T07:30:00.000000Z"}"#, None),
        ]);
    // A date in a format is read by `parseTime`, wherever the text is: `datetime` always reads the common shapes, and no
    // parse takes a format.
    a_date_in_a_format_is_read_by_parse_time:
        r#"x = json(_raw) as {ts: str, n: i64}; t = parseTime(x.ts, "%d/%m/%Y %H:%M"); delete(x);"#,
        [r#"{"ts": "15/03/2024 07:30", "n": 5}"#, r#"{"ts": "nope", "n": 5}"#],
        Rows(&[(r#"{"t": "2024-03-15T07:30:00.000000Z"}"#, None), ("{}", Some("nope"))]);
    a_date_in_a_format_inside_an_object_is_read_by_parse_time:
        r#"x = json(_raw) as {o: {at: str}}; x := {...x, o: {...x.o, at: parseTime(x.o.at, "%d/%m/%Y %H:%M")}};"#,
        [r#"{"o": {"at": "15/03/2024 07:30", "k": 1}}"#],
        Rows(&[(r#"{"x": {"o": {"at": "2024-03-15T07:30:00.000000Z", "k": 1}}}"#, None)]);
    a_date_in_a_format_inside_an_array_is_read_by_parse_time:
        r#"x = json(_raw) as {r: array<{at: str}>}; ats = map(x.r, e => parseTime(e.at, "%d/%m/%Y %H:%M")); delete(x);"#,
        [r#"{"r": [{"at": "15/03/2024 07:30"}, {"at": "16/03/2024 07:30"}]}"#],
        Rows(&[(r#"{"ats": ["2024-03-15T07:30:00.000000Z", "2024-03-16T07:30:00.000000Z"]}"#, None)]);
    a_failure_stops_a_finally_after_its_try_failed: r#"Object.assign($, json(_raw) as {s: str, t: str}); try { try { a = parseInt(s); } finally { b = parseInt(t); c = 1; } } catch { m = true; }"#,
        [r#"{"s": "x", "t": "y"}"#, r#"{"s": "x", "t": "2"}"#, r#"{"s": "1", "t": "y"}"#],
        Rows(&[(r#"{"s": "x", "t": "y", "m": true}"#, None), (r#"{"s": "x", "t": "2", "b": 2, "c": 1, "m": true}"#, None), (r#"{"s": "1", "t": "y", "a": 1, "m": true}"#, None)]);
    a_continue_first_in_a_loop_in_a_try_skips_the_rest: r#"Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { for (let x of xs) { continue; n = n + x; } } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 0}"#, None)]);
    a_continue_under_an_if_first_in_a_loop_in_a_try_skips_the_rest: r#"Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { for (let x of xs) { if (skip) { continue; n = 100; } n = n + x; } } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 3}"#, None)]);
    a_break_first_in_a_loop_in_a_try_skips_the_rest: r#"Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { for (let x of xs) { break; n = n + x; } } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 0}"#, None)]);
    a_break_under_an_if_first_in_a_loop_in_a_try_skips_the_rest: r#"Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { for (let x of xs) { if (skip) { break; n = 100; } n = n + x; } } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 3}"#, None)]);
    a_return_first_in_a_function_in_a_try_skips_the_rest: r#"function f(skip: bool): i64 { return 0; let y = 5; return y; } Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { n = f(skip); } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 0}"#, None)]);
    a_return_under_an_if_first_in_a_function_in_a_try_skips_the_rest: r#"function f(skip: bool): i64 { if (skip) { return 0; let y = 100; return y; } return 5; } Object.assign($, json(_raw) as {xs: array<i64>, skip: bool}); n = 0; try { n = f(skip); } catch { m = true; }"#,
        [r#"{"xs": [1, 2], "skip": true}"#, r#"{"xs": [1, 2], "skip": false}"#],
        Rows(&[(r#"{"xs": [1, 2], "skip": true, "n": 0}"#, None), (r#"{"xs": [1, 2], "skip": false, "n": 5}"#, None)]);
    a_throw_stops_its_row_before_the_next_statement: r#"Object.assign($, json(_raw) as {s: str, t: str}); try { try { a = parseInt(s); } catch (e) { throw e; n = parseInt(t); } } catch (f) { m = f.message; }"#,
        [r#"{"s": "x", "t": "y"}"#],
        Rows(&[(r#"{"s": "x", "t": "y", "m": "s is \"x\", which could not convert to i64 in a"}"#, None)]);
    an_exception_no_catch_took_stops_its_row_before_the_next_statement: r#"Object.assign($, json(_raw) as {s: str, t: str}); try { try { a = parseInt(s); } catch (e: Overflow) { a = 0; } n = parseInt(t); } catch (f) { m = f.message; }"#,
        [r#"{"s": "x", "t": "y"}"#, r#"{"s": "1", "t": "y"}"#],
        Rows(&[(r#"{"s": "x", "t": "y", "m": "s is \"x\", which could not convert to i64 in a"}"#, None), (r#"{"s": "1", "t": "y", "a": 1, "m": "t is \"y\", which could not convert to i64 in n"}"#, None)]);
    a_row_that_raised_in_a_bare_call_does_not_enter_a_nested_try: r#"Object.assign($, json(_raw) as {s: str}); try { json(s); try { n = 1; } finally { f = 1; } } catch { m = true; }"#,
        [r#"{"s": "{"}"#, r#"{"s": "{}"}"#],
        Rows(&[(r#"{"s": "{", "m": true}"#, None), (r#"{"s": "{}", "n": 1, "f": 1}"#, None)]);
    a_row_whose_for_array_raised_takes_no_trip: r#"Object.assign($, json(_raw) as {s: str}); n = 0; try { for (let x of [1, parseInt(s)]) { n = 5; } } catch { m = true; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "1"}"#],
        Rows(&[(r#"{"s": "x", "n": 0, "m": true}"#, None), (r#"{"s": "1", "n": 5}"#, None)]);
    a_push_of_two_values_in_a_loop_adds_both: "Object.assign($, json(_raw) as {xs: array<i64>}); out = []; for (let x of xs) { out = push(out, x, x + 1); }",
        [r#"{"xs": [1, 5]}"#], Rows(&[(r#"{"xs": [1, 5], "out": [1, 2, 5, 6]}"#, None)]);
    a_push_whose_second_value_raises_in_a_loop_adds_a_null_there:
        "Object.assign($, json(_raw) as {xs: array<str>}); out: array<i64> = []; for (let x of xs) { out = push(out, 1, parseInt(x), 3); } delete(xs);",
        [r#"{"xs": ["1", "b", "2"]}"#, r#"{"xs": ["4"]}"#, r#"{"xs": []}"#],
        Rows(&[(r#"{"out": [1, 1, 3, 1, null, 3, 1, 2, 3]}"#, Some(r#"x is "b", which could not convert to i64"#)), (r#"{"out": [1, 4, 3]}"#, None), (r#"{"out": []}"#, None)]);
    a_push_that_raises_in_a_try_adds_none_of_its_values:
        "Object.assign($, json(_raw) as {xs: array<str>}); out: array<i64> = []; for (let x of xs) { try { out = push(out, 1, parseInt(x), 3); } catch { m = true; } } delete(xs);",
        [r#"{"xs": ["1", "b", "2"]}"#, r#"{"xs": ["4"]}"#],
        Rows(&[(r#"{"out": [1, 1, 3, 1, 2, 3], "m": true}"#, None), (r#"{"out": [1, 4, 3]}"#, None)]);
    // An array that is null has no elements to give, so what is made of it is null too.
    a_map_over_no_array_is_null: "y = map((json(_raw) as {xs: array<i64>}).xs, x => x + 1);",
        ["{}", r#"{"xs": null}"#, r#"{"xs": []}"#, r#"{"xs": [1, 2]}"#],
        Rows(&[("{}", None), ("{}", None), (r#"{"y": []}"#, None), (r#"{"y": [2, 3]}"#, None)]);
    a_filter_over_no_array_is_null: "y = filter((json(_raw) as {xs: array<i64>}).xs, x => x > 1);",
        ["{}", r#"{"xs": null}"#, r#"{"xs": []}"#, r#"{"xs": [1]}"#, r#"{"xs": [1, 2]}"#],
        Rows(&[("{}", None), ("{}", None), (r#"{"y": []}"#, None), (r#"{"y": []}"#, None), (r#"{"y": [2]}"#, None)]);
    a_parse_takes_no_formats: r#"x = json(_raw, {formats: {ts: "%Y"}}) as {ts: datetime};"#,
        [r#"{"ts": "2024"}"#], Error(&["formats"]);
    formats_reads_a_datetime_in_its_format:
        r#"Object.assign($, grok(_raw, ["%{GREEDYDATA:ts}"], {formats: {ts: "%d/%m/%Y %H:%M"}}) as {ts: datetime, ...})"#,
        ["15/03/2024 07:30"], Rows(&[(r#"{"ts": "2024-03-15T07:30:00.000000Z"}"#, None)]);
    a_declared_object_s_datetime_takes_a_format:
        r#"x = json(_raw, {formats: {ts: "%d/%m/%Y %H:%M"}}) as {ts: datetime};"#,
        [r#"{"ts": "15/03/2024 07:30", "a": 1}"#],
        Rows(&[(r#"{"x": {"ts": "2024-03-15T07:30:00.000000Z", "a": 1}}"#, None)]);
    formats_are_shaped_as_their_fields:
        r#"x = json(_raw, {formats: {r: [{at: "%d/%m/%Y %H:%M"}], o: {at: "%d/%m/%Y %H:%M"}}}) as {r: array<{at: datetime, on: datetime}>, o: {at: datetime}};"#,
        [r#"{"r": [{"at": "15/03/2024 07:30", "on": 1710487800}], "o": {"at": "15/03/2024 07:30"}}"#],
        Rows(&[(r#"{"x": {"r": [{"at": "2024-03-15T07:30:00.000000Z", "on": "2024-03-15T07:30:00.000000Z"}], "o": {"at": "2024-03-15T07:30:00.000000Z"}}}"#, None)]);
    a_format_reaches_a_field_a_pattern_writes_inside_an_object:
        r#"Object.assign($, grok(_raw, ["%{GREEDYDATA:o.at}"], {formats: {o: {at: "%d/%m/%Y %H:%M"}}}) as {o: {at: datetime, ...}, ...})"#,
        ["15/03/2024 07:30"], Rows(&[(r#"{"o": {"at": "2024-03-15T07:30:00.000000Z"}}"#, None)]);
    a_format_not_shaped_as_its_field_is_refused:
        r#"x = json(_raw, {formats: {r: {at: "%Y"}}}) as {r: array<{at: datetime}>};"#,
        ["{}"], Error(&["`r` is", "do not have its shape"]);
    an_empty_format_object_names_a_field_the_call_writes:
        r#"x: {r: str, ...} = json(_raw, {formats: {nosuch: {}}});"#,
        ["{}"], Error(&["`formats` names `nosuch`"]);
    a_format_array_holds_one_element: r#"x: {r: array<datetime>, ...} = json(_raw, {formats: {r: ["%Y", "%d"]}});"#,
        ["{}"], Error(&["an array of one value"]);
    only_a_datetime_takes_a_format: r#"n: i64; Object.assign($, grok(_raw, ["%{INT:n}"], {formats: {n: "%Y"}}))"#,
        ["5"], Error(&["`n` is", "only a `datetime`"]);
    a_format_names_a_field_the_call_writes: r#"Object.assign($, grok(_raw, ["%{INT:n}"], {formats: {m: "%Y"}}))"#,
        ["5"], Error(&["`formats` names `m`"]);
    a_parse_writes_an_object: r#"x = grok(_raw, ["%{INT:n} %{WORD:w}"]);"#,
        ["5 a"], Rows(&[(r#"{"x": {"n": 5, "w": "a"}}"#, None)]);
    a_declared_parse_types_its_object: r#"x: {n: i64, ...} = json(_raw);"#,
        [r#"{"n": "5", "m": 1}"#], Rows(&[(r#"{"x": {"n": 5, "m": 1}}"#, None)]);
    a_parse_into_a_name_replaces_the_object_it_holds: "x: {a: i64} = {a: 5}; x := json(_raw);",
        [r#"{"b": 1}"#], Rows(&[(r#"{"x": {"b": 1}}"#, None)]);
    a_parse_replaces_an_object_on_the_records_an_if_selects:
        r#"x: {a: i64, ...} = {a: 5}; if (_raw != "") { x := json(_raw); }"#,
        [r#"{"a": 1, "b": 2}"#], Rows(&[(r#"{"x": {"a": 1, "b": 2}}"#, None)]);
    a_parse_into_a_name_of_another_type_is_refused: r#"x: str = "s"; x = json(_raw);"#,
        ["{}"], Error(&["is str, and `json(_raw)` is {...}; to convert the value, write `x = json(_raw) as str`; to change the type of `x`, write `x := json(_raw)`"]);
    a_spread_takes_a_key_only_the_record_knows: r#"Object.assign($, json(_raw)); t = {...v, k: 1};"#,
        [r#"{"v": {"a": 1}}"#, r#"{"b": 2}"#],
        Rows(&[(r#"{"v": {"a": 1}, "t": {"a": 1, "k": 1}}"#, None), (r#"{"b": 2, "t": {"k": 1}}"#, None)]);
    an_unknown_option_is_refused: r#"Object.assign($, kv(_raw, {sep: ";"}))"#,
        ["a=1"], Error(&["`pairSep`", "`kvSep`", "`quote`"]);
    a_dynamic_parse_inside_an_if_parses_the_rows_it_selects: r#"Object.assign($, json(_raw) as {f: bool, s: str}); if (f) { Object.assign($, json(s)) }"#,
        [r#"{"f": true, "s": "{\"a\": 1, \"k\": \"x\"}", "k": "old"}"#, r#"{"f": false, "s": "{\"a\": 2}", "k": "old"}"#],
        Rows(&[
            (r#"{"f": true, "s": "{\"a\": 1, \"k\": \"x\"}", "k": "x", "a": 1}"#, None),
            (r#"{"f": false, "s": "{\"a\": 2}", "k": "old"}"#, None),
        ]);
    a_kv_parse_inside_an_if_parses_the_rows_it_selects: r#"Object.assign($, json(_raw) as {f: bool, s: str}); if (f) { Object.assign($, kv(s)) }"#,
        [r#"{"f": true, "s": "a=1 k=x", "k": "old"}"#, r#"{"f": false, "s": "a=2", "k": "old"}"#],
        Rows(&[
            (r#"{"f": true, "s": "a=1 k=x", "k": "x", "a": "1"}"#, None),
            (r#"{"f": false, "s": "a=2", "k": "old"}"#, None),
        ]);
    a_variant_spread_inside_an_if_spreads_the_rows_it_selects: r#"Object.assign($, json(_raw) as {f: bool}); if (f) { Object.assign($, v) }"#,
        [r#"{"f": true, "v": {"a": 1}}"#, r#"{"f": false, "v": {"a": 2}}"#],
        Rows(&[(r#"{"f": true, "v": {"a": 1}, "a": 1}"#, None), (r#"{"f": false, "v": {"a": 2}}"#, None)]);
    a_parse_into_a_name_inside_an_if_writes_the_rows_it_selects: r#"Object.assign($, json(_raw) as {f: bool, s: str}); if (f) { o = json(s) }"#,
        [r#"{"f": true, "s": "{\"a\": 1}", "o": {"z": 0}}"#, r#"{"f": false, "s": "{\"a\": 2}", "o": {"z": 0}}"#],
        Rows(&[
            (r#"{"f": true, "s": "{\"a\": 1}", "o": {"a": 1}}"#, None),
            (r#"{"f": false, "s": "{\"a\": 2}", "o": {"z": 0}}"#, None),
        ]);
    unroll_inside_a_try_is_refused: "Object.assign($, json(_raw)) try { unroll(a, false); } catch { }",
        [r#"{"a": [1]}"#], Error(&["`unroll`", "`try`"]);
    a_lookup_spreads_its_outputs: r#"Object.assign($, json(_raw) as {s: str}); Object.assign($, lookup("codes", s, {column: "code", fields: {text: "message", shown: ["message", "?"]}}))"#,
        [r#"{"s": "200"}"#, r#"{"s": "999"}"#],
        Rows(&[(r#"{"s": "200", "text": "ok", "shown": "ok"}"#, None), (r#"{"s": "999", "shown": "?"}"#, None)]);
    a_shape_types_a_lookup_output: r#"Object.assign($, json(_raw) as {s: str}); Object.assign($, lookup("codes", s, {column: "code", fields: {n: "code"}}) as {n: i64, ...})"#,
        [r#"{"s": "404"}"#], Rows(&[(r#"{"s": "404", "n": 404}"#, None)]);
    a_lookup_writes_an_object: r#"Object.assign($, json(_raw) as {s: str}); x = lookup("codes", s, {column: "code", fields: {text: "message"}});"#,
        [r#"{"s": "200"}"#], Rows(&[(r#"{"s": "200", "x": {"text": "ok"}}"#, None)]);
    a_lookup_into_its_own_input_reads_the_input_first: r#"Object.assign($, json(_raw) as {q: str}); q: {text: str} = lookup("codes", q, {column: "code", fields: {text: "message"}});"#,
        [r#"{"q": "200"}"#], Rows(&[(r#"{"q": {"text": "ok"}}"#, None)]);
    a_parse_into_its_own_input_reads_the_input_first: r#"Object.assign($, json(_raw) as {q: str}); q: {text: str} = json(q) as {text: str};"#,
        [r#"{"q": "{\"text\": \"ok\"}"}"#], Rows(&[(r#"{"q": {"text": "ok"}}"#, None)]);
    a_lookup_written_to_the_record_reads_its_input_first: r#"Object.assign($, json(_raw) as {s: str}); $ = lookup("codes", s, {column: "code", fields: {text: "message"}});"#,
        [r#"{"s": "200"}"#], Rows(&[(r#"{"text": "ok"}"#, None)]);
    a_lookup_names_a_table_the_bundle_has: r#"Object.assign($, json(_raw) as {s: str}); Object.assign($, lookup("nope", s, {fields: {t: "message"}}))"#,
        ["{}"], Error(&["`nope`", "codes"]);
    a_function_may_return_from_try_and_catch: r#"function f(s: str): i64 { try { return parseInt(s); } catch { return 0; } } Object.assign($, json(_raw) as {s: str}); n = f(s);"#,
        [r#"{"s": "7"}"#, r#"{"s": "z"}"#], Rows(&[(r#"{"s": "7", "n": 7}"#, None), (r#"{"s": "z", "n": 0}"#, None)]);
    a_declared_object_converts_its_datetime: r#"x: {t: datetime, ...} = json(_raw);"#,
        [r#"{"t": "2026-01-01T00:00:00Z"}"#], Rows(&[(r#"{"x": {"t": "2026-01-01T00:00:00.000000Z"}}"#, None)]);
    the_record_takes_an_object: "Object.assign($, json(_raw)) $ = $.a;",
        [r#"{"a": {"b": 1}}"#], Error(&["`$`", "`r: {...} = a; $ = r;`"]);
    deleting_a_local_keeps_the_record_key: "Object.assign($, json(_raw)) let t = 5; delete(t);",
        [r#"{"t": 1, "b": 2}"#], Rows(&[(r#"{"t": 1, "b": 2}"#, None)]);
    a_lookup_into_the_record_keeps_what_it_misses: r#"Object.assign($, json(_raw) as {f: bool, s: str}); if (f) { Object.assign($, lookup("codes", s, {column: "code", fields: {text: "message"}})) }"#,
        [r#"{"f": false, "s": "200", "text": "keep"}"#, r#"{"f": true, "s": "999", "text": "keep"}"#, r#"{"f": true, "s": "200", "text": "keep"}"#],
        Rows(&[
            (r#"{"f": false, "s": "200", "text": "keep"}"#, None),
            (r#"{"f": true, "s": "999", "text": "keep"}"#, None),
            (r#"{"f": true, "s": "200", "text": "ok"}"#, None),
        ]);
    a_guarded_lookup_of_every_match_keeps_its_prior_where_masked: r#"Object.assign($, json(_raw) as {f: bool, s: str, text: array<str>}); if (f) { Object.assign($, lookup("codes", s, {column: "code", all: true, fields: {text: "message"}})) }"#,
        [r#"{"f": false, "s": "200", "text": ["keep"]}"#, r#"{"f": true, "s": "200", "text": ["keep"]}"#],
        Rows(&[
            (r#"{"f": false, "s": "200", "text": ["keep"]}"#, None),
            (r#"{"f": true, "s": "200", "text": ["ok"]}"#, None),
        ]);
    the_record_leaves_out_the_locals: "Object.assign($, json(_raw)) let t = 1; x = {...$};",
        [r#"{"a": 1}"#], Rows(&[(r#"{"a": 1, "x": {"_raw": "{\"a\": 1}", "a": 1}}"#, None)]);
    the_record_takes_no_field_named_for_a_local: "Object.assign($, json(_raw)) let a = 1; $ = {a: 2, b: 3};",
        ["{}"], Error(&["`a`", "local"]);
    a_type_on_a_parse_keeps_the_keys_it_does_not_name: r#"x = csv(_raw, ["a", "b"]) as {a: i64, c: str}; y = x.c ?? "none";"#,
        ["1,2"], Rows(&[(r#"{"x": {"a": 1, "b": "2"}, "y": "none"}"#, None)]);
    move_replaces_a_name_of_another_type: "Object.assign($, json(_raw) as {a: i64, c: str}); move(a, c);",
        [r#"{"a": 1, "c": "x"}"#], Rows(&[(r#"{"c": 1}"#, None)]);
    a_csv_parse_in_a_loop_writes_the_record: r#"Object.assign($, json(_raw) as {xs: array<str>}); for (let x of xs) { Object.assign($, csv(x, ["a"])) }"#,
        [r#"{"xs": ["1", "2"]}"#], Rows(&[(r#"{"xs": ["1", "2"], "a": "2"}"#, None)]);
    a_parse_key_that_names_a_local_declares_it_again: r#"let status = "x"; Object.assign($, grok(_raw, ["%{INT:status}"]));"#,
        ["200"], Error(&["`status` is a local"]);
    a_json_key_leaves_a_local_of_its_name: r#"let status = "x"; Object.assign($, json(_raw)); s = status;"#,
        [r#"{"status": "200"}"#], Rows(&[(r#"{"status": "200", "s": "x"}"#, None)]);
    a_parse_replaces_the_record: "h = 1; $ := json(_raw); n = 2;",
        [r#"{"a": 1}"#], Rows(&[(r#"{"a": 1, "n": 2}"#, None)]);

    // -- two numbers: i64 and f64
    m1_an_i64_met_by_an_f64_widens: r#"n: i64; Object.assign($, json(_raw)) m = n * 1.5;"#,
        [r#"{"n": 3}"#], Rows(&[(r#"{"n": 3, "m": 4.5}"#, None)]);
    m2_an_i64_widens_into_an_f64: r#"n: i64; Object.assign($, json(_raw)) f: f64 = n as f64;"#,
        [r#"{"n": 3}"#], Rows(&[(r#"{"n": 3, "f": 3.0}"#, None)]);
    m3_a_whole_f64_is_an_i64: r#"x: f64; Object.assign($, json(_raw)) n: i64 = x as i64;"#,
        [r#"{"x": -2.0}"#, r#"{"x": -2.5}"#], Rows(&[(r#"{"x": -2.0, "n": -2}"#, None), (r#"{"x": -2.5}"#, Some("x is -2.5, which could not convert to i64 in n"))]);
    m3b_a_declaration_does_not_narrow_an_f64: r#"x: f64; Object.assign($, json(_raw)) n: i64 = x;"#,
        [r#"{"x": 2.5}"#], Error(&["`n: i64 = x as i64`"]);
    m4_division_gives_an_f64: r#"n: i64; Object.assign($, json(_raw)) h = n / 2;"#,
        [r#"{"n": 3}"#], Rows(&[(r#"{"n": 3, "h": 1.5}"#, None)]);
    m5_an_i64_overflow_refuses_the_row: r#"n: i64; Object.assign($, json(_raw)) m = n + 1;"#,
        [r#"{"n": 9223372036854775807}"#], Rows(&[(r#"{"n": 9223372036854775807}"#, Some(r#"n is 9223372036854775807 and 1, whose n + 1 overflowed i64 in m"#))]);
    m6_an_i64_compares_with_an_f64: r#"n: i64; Object.assign($, json(_raw)) e = n == 3.0;"#,
        [r#"{"n": 3}"#], Rows(&[(r#"{"n": 3, "e": true}"#, None)]);
    m7_a_plain_write_does_not_narrow: r#"x = 1; x = 2.5;"#,
        ["{}"], Error(&["`x`", "`x = 2.5 as i64`"]);
    r1_as_refuses_a_literal_fraction: r#"x = 1; x = 2.5 as i64;"#,
        ["{}"], Rows(&[("{}", Some("2.5, which could not convert to i64 in x"))]);
    r2_round_takes_halves_away_from_zero: r#"x: f64; Object.assign($, json(_raw)) n = round(x);"#,
        [r#"{"x": 0.5}"#, r#"{"x": 1.5}"#], Rows(&[(r#"{"x": 0.5, "n": 1}"#, None), (r#"{"x": 1.5, "n": 2}"#, None)]);
    r3_an_f64_out_of_range_refuses_the_row: r#"x: f64; Object.assign($, json(_raw)) n: i64 = x as i64;"#,
        [r#"{"x": 1e300}"#], Rows(&[(r#"{"x": 1e300}"#, Some(r#"x is 1e+300, which could not convert to i64 in n"#))]);
    r4_a_string_reads_a_whole_number: r#"s: str; Object.assign($, json(_raw)) n: i64 = s as i64;"#,
        [r#"{"s": "2.0"}"#, r#"{"s": "2.5"}"#], Rows(&[(r#"{"s": "2.0", "n": 2}"#, None), (r#"{"s": "2.5"}"#, Some(r#"s is "2.5", which could not convert to i64 in n"#))]);
    r5_round_takes_an_f64_product: r#"n: i64; Object.assign($, json(_raw)) f: f64 = n as f64; m: i64 = round(f * 1.25);"#,
        [r#"{"n": 2}"#], Rows(&[(r#"{"n": 2, "f": 2.0, "m": 3}"#, None)]);

    d1_integer_division_truncates_toward_zero: r#"n: i64; Object.assign($, json(_raw)) q = idiv(n, 2); r = n % 2;"#,
        [r#"{"n": 7}"#, r#"{"n": -7}"#], Rows(&[(r#"{"n": 7, "q": 3, "r": 1}"#, None), (r#"{"n": -7, "q": -3, "r": -1}"#, None)]);
    d2_integer_division_by_zero_refuses_the_row: r#"n: i64; Object.assign($, json(_raw)) q = idiv(n, 0);"#,
        [r#"{"n": 7}"#], Rows(&[(r#"{"n": 7}"#, Some(r#"0, which idiv(n, 0) divided by in q"#))]);
    d3_integer_division_of_an_f64: r#"x: f64; Object.assign($, json(_raw)) q = idiv(x, 2);"#,
        [r#"{"x": 7.5}"#], Rows(&[(r#"{"x": 7.5, "q": 3.0}"#, None)]);
    // -- a blend of types that do not meet is a variant
    a_blend_declares_an_unbound_name_variant: r#"f: bool; Object.assign($, json(_raw)) v = f ? "a" : 1;"#,
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"f": true, "v": "a"}"#, None), (r#"{"f": false, "v": 1}"#, None)]);
    each_side_of_a_choice_must_fit_the_names_type: r#"f: bool; Object.assign($, json(_raw)) v: str = ""; v = f ? "a" : 1;"#,
        [r#"{"f": true}"#], Error(&["`v` is str, and `1` is i64"]);
    // -- operands run left to right
    a_read_left_of_a_call_reads_what_was_there_before_it: "function f(): i64 { x = x + 10; return x; } x: i64 = 1; r = x + f();",
        ["{}"], Rows(&[(r#"{"x": 11, "r": 12}"#, None)]);
    each_operand_reads_what_the_calls_left_of_it_wrote: "function f(): i64 { x = x + 10; return x; } x: i64 = 1; r = [x, f(), x, f(), x];",
        ["{}"], Rows(&[(r#"{"x": 21, "r": [1, 11, 11, 21, 21]}"#, None)]);
    only_the_side_a_row_takes_runs: r#"c: bool; function f(): i64 { x = x + 10; return x; } Object.assign($, json(_raw)) x: i64 = 1; r = x + (c ? f() : 0);"#,
        [r#"{"c": true}"#, r#"{"c": false}"#], Rows(&[(r#"{"c": true, "x": 11, "r": 12}"#, None), (r#"{"c": false, "x": 1, "r": 1}"#, None)]);
    a_finally_with_no_catch_passes_on_what_the_row_wrote: r#"s: str; Object.assign($, json(_raw)) a: i64 = 0; try { for (let x of [1, 2]) { try { a = x; if (x == 3) { break; } a = a + parseInt(s); } finally { a = a + 100; } } } catch { b = a; }"#,
        [r#"{"s": "x"}"#, r#"{"s": "7"}"#], Rows(&[(r#"{"s": "x", "a": 101, "b": 101}"#, None), (r#"{"s": "7", "a": 109}"#, None)]);
    a_choice_of_two_types_converts_to_a_declared_type: r#"f: bool; Object.assign($, json(_raw)) v: str = f ? "a" : 1;"#,
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"f": true, "v": "a"}"#, None), (r#"{"f": false, "v": "1"}"#, None)]);
    a_choice_of_two_types_makes_a_new_name_a_variant: r#"f: bool; Object.assign($, json(_raw)) v = f ? "a" : 1;"#,
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"f": true, "v": "a"}"#, None), (r#"{"f": false, "v": 1}"#, None)]);
    a_default_of_another_type_makes_a_variant_which_converts: r#"Object.assign($, json(_raw)) n: i64 = 0; n = $.v ?? "none";"#,
        [r#"{"v": 1}"#, "{}"], Rows(&[(r#"{"v": 1, "n": 1}"#, None), ("{}", Some(r#""none", which could not convert to i64 in n"#))]);
    a_default_of_the_names_type_converts_the_variant_beside_it: "Object.assign($, json(_raw)) n: i64 = 0; n = $.v ?? 7;",
        [r#"{"v": "5"}"#, "{}", r#"{"v": "a"}"#],
        Rows(&[(r#"{"v": "5", "n": 5}"#, None), (r#"{"n": 7}"#, None), (r#"{"v": "a"}"#, Some("could not convert to i64 in n"))]);
    a_name_may_be_declared_variant: r#"f: bool; Object.assign($, json(_raw)) v: variant = null; v = f ? "a" : 1;"#,
        [r#"{"f": true}"#, r#"{"f": false}"#], Rows(&[(r#"{"f": true, "v": "a"}"#, None), (r#"{"f": false, "v": 1}"#, None)]);
    v4_mixed_numbers_are_a_variant: r#"v: variant; Object.assign($, json(_raw)) n: i64 = v as i64;"#,
        [r#"{"v": 1}"#, r#"{"v": 2.5}"#], Rows(&[(r#"{"v": 1, "n": 1}"#, None), (r#"{"v": 2.5}"#, Some("v is 2.5, which could not convert to i64 in n"))]);
}

/// `Object.assign(l, a)` gives what `l = {...l, ...a}` gives, whatever `l` and `a` are and wherever the merge runs.
#[test]
fn both_forms_of_a_merge_give_the_same() {
    let targets = [
        "l = {s: 1, t: \"x\"};",
        "l: {s: i64, o: {p: str, ...}, ...} = {s: 1, o: {p: \"x\"}};",
        "l = json(_raw);",
        "l = json(_raw) as {s: i64, o: {p: str}};",
        "let l = {s: 1, o: {p: \"x\"}};",
        "l = {};",
        "l = null;",
        "l = 5;",
        "",
    ];
    let values = [
        "{s: 2, o: {q: 3}}",
        "{s: null, o: null, k: null}",
        "{s: $.v}",
        "{o: $.v}",
        "v",
        "json($.m as str)",
        "json($.m as str) as {s: i64, ...}",
        "none",
        "five",
    ];
    let places = [
        "MERGE",
        "if (n > 1) { MERGE }",
        "for (let i of [1, 2]) { MERGE }",
        "try { MERGE } catch (e) { c = 1; }",
    ];
    let input = [
        r#"{"s":1,"o":{"p":"a"},"v":{"s":"7","o":{"p":"b"}},"m":"{\"s\":\"x\",\"o\":{\"r\":1}}"}"#,
        r#"{"s":"y","o":[1],"v":[1],"m":"{\"s\":3,\"z\":null}"}"#,
        r#"{"o":{},"v":"text","m":"[1]"}"#,
        "{}",
    ];
    let mut compiled = 0;
    for (target, value, place) in
        (targets.iter()).flat_map(|t| values.iter().flat_map(move |v| places.map(|p| (t, v, p))))
    {
        let with = |merge: &str| {
            let code = format!(
                "n = length(_raw); $ = {{...$, ...json(_raw)}}; let v = $.v; let none = null; let five = 5; {target} {}",
                place.replace("MERGE", merge)
            );
            (run(&code, &input), code)
        };
        let (assigned, code) = with(&format!("Object.assign(l, {value});"));
        // A spread takes a name or a literal.
        let (spread, _) = match !value.starts_with("json") {
            true => with(&format!("l = {{...l, ...{value}}};")),
            false => with(&format!("let w = {value}; l = {{...l, ...w}};")),
        };
        match (assigned, spread) {
            (Ok(assigned), Ok(mut spread)) => {
                // An exception names what the code names.
                for (_, exceptions) in &mut spread {
                    *exceptions = exceptions.replace(" in w", " in l");
                }
                assert_eq!(unnamed(assigned), unnamed(spread), "{code}");
                compiled += 1;
            }
            (Err(_), Err(_)) => {}
            (assigned, spread) => panic!("`{code}` gives {assigned:?}, and as a spread {spread:?}"),
        }
    }
    assert!(compiled > 0, "no case compiled");
}

/// `Object.assign` merges an object into the object of its name and lays no null, whatever gives the object, wherever
/// the merge stands and wherever it writes. A record the merge skips keeps what it held.
#[test]
fn every_object_merges_alike_wherever_the_merge_stands() {
    let sources = [
        ("s: str;", "json(s)"),
        ("", "v"),
        ("v: {...};", "v"),
        ("v: {a: {...}, ...};", "v"),
        ("v: {a: {b: i64}, n: i64};", "v"),
        ("", "{a: {b: 1}, n: null}"),
    ];
    let places = [
        "#",
        "if (f) { # }",
        "for (let x of [1, 2]) { # }",
        "try { # } catch { }",
    ];
    let targets = [
        ("$", "", ""),
        ("$", "a: {c: i64, ...}; n: i64;", ""),
        ("o", "", "o = {a: {c: 9}, n: 4};"),
    ];
    for (declared, source) in sources {
        for place in places {
            for (target, fields, made) in targets {
                let merge = place.replace('#', &format!("Object.assign({target}, {source});"));
                let result = if target == "$" { "{a: $.a, n: $.n}" } else { "o" };
                let code = format!(
                    "f: bool; {declared} {fields} Object.assign($, json(_raw)); {made} {merge} $ = {{r: {result}, f: f}};"
                );
                let row = |f| {
                    format!(
                        r#"{{"f": {f}, "a": {{"c": 9}}, "n": 4, "v": {{"a": {{"b": 1}}, "n": null}}, "s": "{{\"a\": {{\"b\": 1}}, \"n\": null}}"}}"#
                    )
                };
                let skipped = match place.starts_with("if") {
                    true => r#"{"r": {"a": {"c": 9}, "n": 4}, "f": false}"#,
                    false => r#"{"r": {"a": {"c": 9, "b": 1}, "n": 4}, "f": false}"#,
                };
                let taken = r#"{"r": {"a": {"c": 9, "b": 1}, "n": 4}, "f": true}"#;
                case(
                    &code,
                    &[&row(true), &row(false)],
                    Rows(&[(taken, None), (skipped, None)]),
                );
            }
        }
    }
}

/// A merge writes each key that is not null as `key = value` would. A record it has no value for keeps its own, as it
/// arrived, and a value that does not fit the field's type is refused.
#[test]
fn a_merge_writes_a_field_as_an_assignment_does() {
    let rows = [r#"{"s": "5", "n": "7"}"#, r#"{"n": "7"}"#, r#"{"n": "old"}"#, "{}"];
    let old = r#""old", which could not convert to i64 in n"#;
    for write in [
        "v = s as i64; if (v != null) { n = v; } n: i64 = n;",
        "Object.assign($, {n: s as i64}); n: i64 = n;",
        "if (s != null) { Object.assign($, {n: s as i64}); } n: i64 = n;",
        "$ = {...$, ...{n: s as i64}}; n: i64 = n;",
        "o: {n: i64} = {n: s as i64}; Object.assign($, o); n: i64 = n;",
    ] {
        case(
            &format!("s: str; Object.assign($, json(_raw)); {write} $ = {{n: n, m: n + 1}};"),
            &rows,
            Rows(&[
                (r#"{"n": 5, "m": 6}"#, None),
                (r#"{"n": 7, "m": 8}"#, None),
                ("{}", Some(old)),
                ("{}", None),
            ]),
        );
    }
    for (held, value) in [
        ("\"a\"", "5"),
        ("\"a\"", "length(s)"),
        ("1", "\"a\""),
        ("1", "1.5"),
        ("1", "{b: 1}"),
        ("{b: 1}", "5"),
        ("{b: 1}", "length(s)"),
        ("[1]", "[\"a\"]"),
        ("[{a: 1}]", "[{a: \"x\"}]"),
    ] {
        for write in [format!("n = {value};"), format!("Object.assign($, {{n: {value}}});")] {
            case(&format!("s: str; n = {held}; {write}"), &[], Error(&["`n`"]));
        }
    }
    case(
        "avg = 1.5; for (let x of [1, 2]) { Object.assign($, {avg: 2}); } $ = {avg: avg / 4};",
        &["{}"],
        Rows(&[(r#"{"avg": 0.5}"#, None)]),
    );
}

/// Two values under one key of a new object meet as the sides of a `?` do, at every depth: an `i64` and an `f64` give an
/// `f64`, and types that do not meet give a variant. A name keeps its type, so a value that does not fit it is refused.
#[test]
fn values_meet_in_a_new_object_and_fit_in_a_typed_place() {
    for (code, x) in [
        (
            "x = {...{k: [{a: 1, b: 2.5}]}, ...{k: [{a: 1.5, b: 2}]}};",
            r#"{"k": [{"a": 1.5, "b": 2.0}]}"#,
        ),
        (
            "p = {k: [{a: 1, b: 2.5}]}; q = {k: [{a: 1.5, b: 2}]}; x = {...p, ...q};",
            r#"{"k": [{"a": 1.5, "b": 2.0}]}"#,
        ),
        (
            "p = {k: [[{a: 1, b: 2.5}]]}; x = {...p, ...{k: [[{a: 1.5, b: 2}]]}};",
            r#"{"k": [[{"a": 1.5, "b": 2.0}]]}"#,
        ),
        (
            "p = {k: [{a: 1}]}; x = {...p, ...{k: [{b: 2}]}};",
            r#"{"k": [{"b": 2}]}"#,
        ),
        (
            "p = {k: [{a: 1, c: 1}]}; x = {...p, ...{k: [{a: 1.5, b: 2}]}};",
            r#"{"k": [{"a": 1.5, "b": 2}]}"#,
        ),
        ("p = {n: 1}; x = {...p, ...{n: 1.5}};", r#"{"n": 1.5}"#),
        (
            "xs = [{a: 1.5, b: 2}]; p = {k: {a: 1, b: 2.5}}; x = {...p, ...{k: xs[0]}};",
            r#"{"k": {"a": 1.5, "b": 2.0}}"#,
        ),
        (
            "xs = [{a: 1.5}]; p = {k: {a: 1, b: 7}}; x = {...p, ...{k: xs[0]}};",
            r#"{"k": {"a": 1.5, "b": 7}}"#,
        ),
        (
            r#"o = json("{\"b\": 7}"); o.a = 1.5; xs = [o]; p = {k: {a: 1}}; x = {...p, ...{k: xs[0]}};"#,
            r#"{"k": {"a": 1.5, "b": 7}}"#,
        ),
        (
            "xs = [{a: {c: 1.5}}]; p = {k: {a: {c: 1}}}; x = {...p, ...{k: xs[0]}};",
            r#"{"k": {"a": {"c": 1.5}}}"#,
        ),
        (r#"p = {n: 1}; x = {...p, ...{n: "a"}};"#, r#"{"n": "a"}"#),
        (r#"p = {n: 1}; x = {...p, ...{n: "a"}}; x.n = true;"#, r#"{"n": true}"#),
        (r#"p = {n: [1]}; x = {...p, ...{n: ["a"]}};"#, r#"{"n": ["a"]}"#),
        ("p = {n: {a: 1}}; x = {...p, ...{n: 5}};", r#"{"n": 5}"#),
        ("p = {n: {a: 1}}; x = {...p, ...{n: [1]}};", r#"{"n": [1]}"#),
        ("p = {n: 5}; x = {...p, ...{n: {a: 1}}};", r#"{"n": {"a": 1}}"#),
        (
            r#"p = {k: [{a: 1, b: "s"}]}; x = {...p, ...{k: [{a: "t", b: 2}]}};"#,
            r#"{"k": [{"a": "t", "b": 2}]}"#,
        ),
        (
            r#"xs = [{a: "s"}]; p = {k: {a: 1}}; x = {...p, ...{k: xs[0]}};"#,
            r#"{"k": {"a": "s"}}"#,
        ),
        (
            r#"p = {n: 1}; v = json("{\"n\": \"old\"}"); x = {...p, ...v};"#,
            r#"{"n": "old"}"#,
        ),
        (
            r#"p = {k: {n: 1, m: 2}}; v = json("{\"k\": {\"n\": \"7\"}}"); x = {...p, ...v};"#,
            r#"{"k": {"n": "7", "m": 2}}"#,
        ),
        (r#"x = [1] + ["a"];"#, r#"[1, "a"]"#),
        (
            "x = [{a: 1, b: 2.5}] + [{a: 1.5, b: 2}];",
            r#"[{"a": 1.0, "b": 2.5}, {"a": 1.5, "b": 2.0}]"#,
        ),
    ] {
        case(
            &format!("{code} $ = {{x: x}};"),
            &["{}"],
            Rows(&[(&format!(r#"{{"x": {x}}}"#), None)]),
        );
    }
    case(
        r#"n: i64 = _raw == "s" ? 1 : "a"; $ = {n: n};"#,
        &["{}"],
        Rows(&[("{}", Some(r#""a", which could not convert to i64 in n"#))]),
    );
    for (code, held) in [
        (
            "xs = [{a: 1, b: 2.5}]; Object.assign($, {xs: [{a: 1.5, b: 2}]});",
            "`xs` is array<{a: i64, b: f64}>",
        ),
        (
            "p = {k: [{a: 1, b: 2.5}]}; Object.assign(p, {k: [{a: 1.5, b: 2}]});",
            "`p.k` is array<{a: i64, b: f64}>",
        ),
        (
            "p = {k: [{a: 1, c: 1}]}; Object.assign(p, {k: [{a: 1.5, b: 2}]});",
            "`p.k` is array<{a: i64, b: i64, c: i64}>",
        ),
        (
            r#"xs: array<{a: i64, b: f64}> = [{a: 1, b: 2.5}]; if (_raw == "r") { Object.assign($, {xs: [{a: 1.5, b: 2}]}); }"#,
            "`xs` is array<{a: i64, b: f64}>",
        ),
        (
            r#"xs: array<i64> = [1]; Object.assign($, {xs: ["a"]});"#,
            "`xs` is array<i64>",
        ),
        (
            r#"xs: array<i64> = [1]; $ = {...$, ...{xs: ["a"]}};"#,
            "`xs` is array<i64>",
        ),
        (r#"n = 1; Object.assign($, {n: "a"});"#, "`n` is i64"),
        ("n = 1; Object.assign($, {n: 1.5});", "`n` is i64"),
        (
            "xs = [{a: 1.5, b: 2}]; p = {k: {a: 1, b: 2.5}}; Object.assign(p, {k: xs[0]});",
            "`p.k.a` is i64",
        ),
        (
            "xs = [{a: 2.0}]; p = {k: {a: 1}}; Object.assign(p, {k: xs[0]});",
            "`p.k.a` is i64",
        ),
        (r#"p = {n: 1}; o = {n: 2}; o = {...p, ...{n: "a"}};"#, "`o.n` is i64"),
        (r#"p = {n: 1}; o: {n: i64} = {...p, ...{n: "a"}};"#, "`o.n` is i64"),
        (
            r#"p = {n: 1}; o = {k: {n: 2}}; o = {k: {...p, ...{n: "a"}}};"#,
            "`o.k.n` is i64",
        ),
        (
            r#"p = {n: 1}; xs = [{n: 2}]; xs[0] = {...p, ...{n: "a"}};"#,
            "`xs[0].n` is i64",
        ),
        (
            r#"p = {n: 1}; o = {n: 2}; o = _raw == "r" ? {...p, ...{n: "a"}} : p;"#,
            "`o.n` is i64",
        ),
        (
            r#"p = {"a.b": 1}; Object.assign(p, {"a.b": "s"});"#,
            r#"`p["a.b"]` is i64"#,
        ),
        (
            r#"p = {n: 1}; v = json("{\"n\": \"7\"}"); x = {...p, ...v}; y = x.n + 1;"#,
            "`x.n`",
        ),
        (
            r#"p = {n: [1]}; o = {n: [2]}; o = {...p, ...{n: ["a"]}};"#,
            "`o.n` is array<i64>",
        ),
    ] {
        case(code, &[], Error(&[held]));
    }
}

/// Parsed JSON laid over defaults: an object that has types takes each value at its field's type, and a new object takes
/// each value as it arrived.
#[test]
fn parsed_json_over_defaults_takes_the_types_of_its_target() {
    let rows = [r#"{"port": 8080}"#, r#"{"port": "8080"}"#, "{}", r#"{"port": "http"}"#];
    let refused = Some(r#""http", which could not convert to i64 in cfg"#);
    let [new, text, default, other] = [
        r#"{"cfg": {"port": 8080}}"#,
        r#"{"cfg": {"port": "8080"}}"#,
        r#"{"cfg": {"port": 80}}"#,
        r#"{"cfg": {"port": "http"}}"#,
    ];
    let at_type = [(new, None), (new, None), (default, None), (default, refused)];
    let as_arrived = [(new, None), (text, None), (default, None), (other, None)];
    for (code, want) in [
        ("cfg = {port: 80}; cfg = {...cfg, ...json(_raw)};", at_type),
        ("cfg = {port: 80}; Object.assign(cfg, json(_raw));", at_type),
        ("cfg: {port: i64} = {...{port: 80}, ...json(_raw)};", at_type),
        ("cfg = {...{port: 80}, ...json(_raw)};", as_arrived),
        ("d = {port: 80}; cfg = {...d, ...json(_raw)};", as_arrived),
    ] {
        case(&format!("{code} $ = {{cfg: cfg}};"), &rows, Rows(&want));
    }
    // A key that has a dot has a type of its own.
    case(
        r#"o = {"a.b": 1}; o = {...o, ...json(_raw)}; $ = {o: o};"#,
        &[r#"{"a.b": "7"}"#, r#"{"a.b": "x"}"#],
        Rows(&[
            (r#"{"o": {"a.b": 7}}"#, None),
            (r#"{"o": {"a.b": 1}}"#, Some("could not convert to i64")),
        ]),
    );
    // An element of an array has types as a name does.
    case(
        "e = {n: 1}; let v = json(_raw); xs = [{n: 2}]; xs[0] = {...e, ...v}; $ = {xs: xs};",
        &[r#"{"n": "7"}"#, r#"{"n": "x"}"#],
        Rows(&[
            (r#"{"xs": [{"n": 7}]}"#, None),
            (r#"{"xs": [{"n": 1}]}"#, Some("could not convert to i64")),
        ]),
    );
}

/// `__destination` holds what the code wrote there and nothing else: a key of that name in a record's data does not say
/// where the record goes.
#[test]
fn a_records_data_never_says_where_it_goes() {
    let code = "Object.assign($, json(_raw));";
    for written in [
        "",
        r#"__destination.table = "x";"#,
        "if (f) { Object.assign($, json(_raw)); }",
    ] {
        case(
            &format!(r#"f: bool; {code} {written} __destination.topic ??= "z"; $ = {{topic: __destination.topic}};"#),
            &[r#"{"f": true, "__destination": {"topic": "data"}}"#],
            Rows(&[(r#"{"topic": "z"}"#, None)]),
        );
    }
    case(
        &format!("{code} delete(_raw); own = $; $ = {{topic: __destination.topic, own: own}};"),
        &[r#"{"__destination": {"topic": "data"}}"#],
        Rows(&[(r#"{"own": {"__destination": {"topic": "data"}}}"#, None)]),
    );
}

/// The record is its data, so a value written to it may not name `__destination`, wherever the write stands.
#[test]
fn a_value_written_to_the_record_may_not_name_its_destination() {
    let writes = [
        "Object.assign($, {__destination: {topic: t}});",
        "Object.assign($, {__destination: {topic: t}, ...v});",
        "Object.assign($, {__destination: {topic: t}}, v);",
        "o: {__destination: {topic: str}} = {__destination: {topic: t}}; Object.assign($, o);",
        "$ = {__destination: {topic: t}};",
        "$ := {__destination: {topic: t}};",
    ];
    for (place, write) in ["#", "if (f) { # }", "try { # } catch { }"]
        .iter()
        .flat_map(|p| writes.map(|w| (p, w)))
    {
        let code = format!(
            "f: bool; t: str; v: {{...}}; Object.assign($, json(_raw)); {}",
            place.replace('#', write)
        );
        let error = compile(&pipeline(vec![harness::code(0, &code)]), &SourceMeta::KAFKA).unwrap_err();
        assert!(
            error
                .message
                .contains("`__destination` is reserved and must be set as `__destination = …`"),
            "{code}: {error}"
        );
    }
}

/// A record cannot route itself. Its data may hold a key named `__destination`, and no way of taking data in sets the
/// record's destination from it: a parse, a merge, an assignment, a spread, a computed key, a walk over the keys.
#[test]
fn a_key_named_destination_in_the_data_never_sets_the_destination() {
    let evil = r#"{"topic": "evil"}"#;
    let row = format!(
        r#"{{"__destination": {evil}, "t": "z", "k": "__destination", "path": "__destination.topic", "o": {evil}}}"#
    );
    for takes in [
        "Object.assign($, json(_raw));",
        "$ = json(_raw);",
        "$ := json(_raw);",
        "let v = json(_raw); $ = {...$, ...v};",
        "let v = json(_raw); Object.assign($, v, v);",
        "let v = json(_raw); if ((v.k as str) == \"__destination\") { Object.assign($, v); }",
        "let v = json(_raw); let k = v.k as str; $[k] = \"evil\";",
        "let v = json(_raw); let k = v.path as str; $[k] = \"evil\";",
        "let v = json(_raw) as {...}; for (let k of keys(v)) { $[k] = \"evil\"; }",
        "let v = json(_raw); r = {...v}; Object.assign($, r);",
    ] {
        let code = format!("let t = (json(_raw) as {{t: str}}).t; __destination = {{topic: t}}; {takes}");
        assert_eq!(topics(&code, &[&row]), [Some("z")], "{code}");
    }
}

/// A field first written in an `if` has the type of that write in the rest of the `if`, so a topic takes it there.
#[test]
fn a_topic_takes_a_field_first_written_in_the_same_if() {
    let code = "f: bool; t: str; Object.assign($, json(_raw)); __destination = {topic: \"z\"}; \
                if (f) { __destination = {topic: t}; }";
    let rows = [r#"{"f": true, "t": "a"}"#, r#"{"f": false, "t": "a"}"#];
    assert_eq!(topics(code, &rows), [Some("a"), Some("z")]);
}

/// The topic `code` sends each of `input` to, as its destination reads it.
fn topics(code: &str, input: &[&str]) -> Vec<Option<&'static str>> {
    let plan = compile(&pipeline(vec![harness::code(0, code)]), &SourceMeta::KAFKA)
        .unwrap_or_else(|e| panic!("`{code}`: {e}"));
    let slot = plan.placement_slots[Placement::Topic as usize];
    let mut pool = BufferPool::new();
    let mut errors = ErrorSink::new();
    let mut batch = raw_batch(&plan, input, &mut pool);
    let mut ctx = Ctx::new(&mut pool, &mut errors);
    run_to_json_marked(&plan, &Default::default(), &mut batch, &mut ctx, false, None);
    let topics = (0..input.len()).map(|row| {
        let slot = slot.filter(|slot| batch.peek(*slot).is_valid(row))?;
        let column = batch.peek(slot);
        let topic = match column.variant() {
            Ok(values) => match smeltr::core::variant::read(values.get(row)) {
                smeltr::core::variant::Value::Str(text) => text.as_bytes(),
                other => panic!("a topic is text, not {other:?}"),
            },
            Err(_) => column.var().expect("a topic is text").get(row),
        };
        ["a", "z", "data"].into_iter().find(|t| t.as_bytes() == topic)
    });
    let topics = topics.collect();
    batch.reclaim(&mut pool);
    topics
}

/// A merge keeps the old value where the new one does not convert, whether the code names the key or a variant has it,
/// wherever the merge stands and whatever it writes into.
#[test]
fn a_merge_keeps_the_old_value_where_the_new_one_is_refused() {
    let places = ["#", "if (f) { # }", "for (let i of [1]) { # }"];
    let sources = [
        "{n: t, b: t, o: {p: t}}",
        "{n: v.t, b: v.t, o: {p: v.t}}",
        "{n: 5}, {n: t, b: t, o: {p: t}}",
        "w",
        "z",
    ];
    let declared = "{n: i64, b: bool, o: {p: i64}} = {n: 1, b: true, o: {p: 2}}";
    let fields = "n: i64 = 1; b: bool = true; o: {p: i64} = {p: 2};";
    for (place, source) in places.iter().flat_map(|p| sources.map(|s| (p, s))) {
        for (target, made) in [("$", fields.to_string()), ("l", format!("l: {declared};"))] {
            let merge = place.replace('#', &format!("Object.assign({target}, {source});"));
            let result = if target == "$" { "{n: n, b: b, o: o}" } else { "l" };
            let n = if source.starts_with("{n: 5}") { 5 } else { 1 };
            let code = format!(
                "let v = json(_raw); let t = v.t; let f = true; let w = {{}}; w.n = t; w.b = t; w.o = {{p: t}}; \
                 let z: variant = {{n: t, b: t, o: {{p: t}}}}; {made} {merge} $ = {{r: {result}}};"
            );
            case(
                &code,
                &[
                    r#"{"t": "bad"}"#,
                    r#"{"t": null}"#,
                    r#"{"t": {"k": 1}}"#,
                    r#"{"t": "1"}"#,
                ],
                Rows(&[
                    (
                        &format!(r#"{{"r": {{"n": {n}, "b": true, "o": {{"p": 2}}}}}}"#),
                        Some("could not convert to i64"),
                    ),
                    (&format!(r#"{{"r": {{"n": {n}, "b": true, "o": {{"p": 2}}}}}}"#), None),
                    (
                        &format!(r#"{{"r": {{"n": {n}, "b": true, "o": {{"p": 2}}}}}}"#),
                        Some("could not convert to bool"),
                    ),
                    (
                        r#"{"r": {"n": 1, "b": true, "o": {"p": 1}}}"#,
                        Some("could not convert to bool"),
                    ),
                ]),
            );
        }
    }
    // A `try` still undoes the whole write.
    case(
        "n: i64 = 1; m: i64 = 1; let t = json(_raw).t; try { Object.assign($, {m: 2, n: t}); } catch { c = 1; } \
         $ = {n: n, m: m, c: $.c};",
        &[r#"{"t": "bad"}"#],
        Rows(&[(r#"{"n": 1, "m": 1, "c": 1}"#, None)]),
    );
}

/// An exception names what the author wrote to: a key of the record, or the object merged into.
#[test]
fn an_exception_in_a_literal_names_its_key() {
    for (target, name) in [("$", "n"), ("o", "o")] {
        case(
            &format!(
                "s: str; Object.assign($, json(_raw)); o = {{n: 1}}; Object.assign({target}, {{n: parseInt(s)}});"
            ),
            &[r#"{"s": "x"}"#],
            Rows(&[(
                r#"{"s": "x", "o": {"n": 1}}"#,
                Some(&format!(r#"s is "x", which could not convert to i64 in {name}"#)),
            )]),
        );
    }
}

/// A spread of an object the code writes merges as a spread of any object does. A key written beside it replaces.
#[test]
fn a_spread_of_a_literal_merges_as_a_spread_of_a_name() {
    for spread in ["o", "{n: s as i64, u: {a: 9}}"] {
        case(
            &format!(
                "s: str; p = {{n: 1, u: {{a: 1, b: 2}}}}; o = {{n: s as i64, u: {{a: 9}}}}; $ = {{...p, ...{spread}}};"
            ),
            &["{}"],
            Rows(&[(r#"{"n": 1, "u": {"a": 9, "b": 2}}"#, None)]),
        );
    }
    case(
        "p = {n: 1, u: {a: 1, b: 2}}; $ = {...p, n: null, u: {a: 9}, ...{n: null}};",
        &["{}"],
        Rows(&[(r#"{"u": {"a": 9}}"#, None)]),
    );
}

/// An object merges into a variant where the variant is an object, and takes its place where it is not.
#[test]
fn an_object_merges_into_a_variant() {
    let row = |u: &str| format!(r#"{{"f": true, "u": {u}}}"#);
    for (made, kept) in [("x = $.u;", true), ("x = null;", false)] {
        for merge in [
            "Object.assign($, {x: {b: 1}});",
            "o = {x: {b: 1}}; Object.assign($, o);",
        ] {
            let whole = r#"{"x": {"b": 1}}"#;
            let both = r#"{"x": {"b": 1, "c": 9}}"#;
            case(
                &format!("Object.assign($, json(_raw)); {made} {merge} $ = {{x: x}};"),
                &[&row(r#"{"c": 9, "b": 4}"#), &row("5"), &row("null")],
                Rows(&[(if kept { both } else { whole }, None), (whole, None), (whole, None)]),
            );
        }
    }
}

/// An object with nothing but nulls in it writes nothing, so a variant it merges into keeps its value.
#[test]
fn an_object_of_nulls_leaves_a_variant_as_it_is() {
    case(
        "s: str; Object.assign($, json(_raw)); x = $.u; Object.assign($, {x: {b: s, c: {d: s}}}); $ = {x: x};",
        &[r#"{"u": 7}"#, r#"{"u": {"b": 1}}"#, r#"{"s": "a", "u": 7}"#],
        Rows(&[
            (r#"{"x": 7}"#, None),
            (r#"{"x": {"b": 1}}"#, None),
            (r#"{"x": {"b": "a", "c": {"d": "a"}}}"#, None),
        ]),
    );
}

/// An object that takes the place of a null holds the keys it gives and no other.
#[test]
fn an_object_that_replaces_a_null_has_only_its_own_keys() {
    for merge in ["Object.assign($, {x: {b: 1}});", "$ = {...$, ...{x: {b: 1}}};"] {
        case(
            &format!("x = null; {merge} y = x.c;"),
            &[],
            Error(&["`x.c` is not a field"]),
        );
    }
}

/// What an object is laid over keeps its keys where it is an object, whatever gives it, and gives way where it is not.
#[test]
fn an_object_laid_over_any_value_keeps_the_keys_it_has() {
    for (beneath, laid) in [
        ("u.q", r#"{"m": 2, "n": 1}"#),
        ("items[0]", r#"{"m": 3, "n": 1}"#),
        ("u.k", r#"{"n": 1}"#),
        ("null", r#"{"n": 1}"#),
    ] {
        case(
            &format!(
                "s = \"ab\"; items: array<{{m: i64}}> = [{{m: 3}}]; u = json(_raw); o = {{q: {{n: 1}}}}; \
                 $ = {{x: {{q: {beneath}, ...o}}}};"
            ),
            &[r#"{"q": {"m": 2}, "k": 7}"#],
            Rows(&[(&format!(r#"{{"x": {{"q": {laid}}}}}"#), None)]),
        );
    }
}

/// Where a merge skips records, a variant stays one: it takes the object merged into what it holds on the records the
/// merge runs on, and keeps what it holds on the rest.
#[test]
fn an_object_merges_into_a_variant_on_the_records_the_merge_runs_on() {
    for (place, skips) in [
        ("if (f) { # }", true),
        ("for (let i of [1, 2]) { # }", false),
        ("try { # } catch { }", false),
    ] {
        for (made, target, laid) in [
            ("x = $.u;", "x", "{x: {b: 1, d: null}}"),
            ("a = {x: $.u};", "a.x", "{a: {x: {b: 1, d: null}}}"),
        ] {
            let merge = place.replace('#', &format!("Object.assign($, {laid});"));
            let row = |f, u| format!(r#"{{"f": {f}, "u": {u}}}"#);
            case(
                &format!("f: bool; Object.assign($, json(_raw)); {made} {merge} $ = {{x: {target}}};"),
                &[&row(true, r#"{"c": 9}"#), &row(true, "5"), &row(false, "5")],
                Rows(&[
                    (r#"{"x": {"b": 1, "c": 9}}"#, None),
                    (r#"{"x": {"b": 1}}"#, None),
                    (if skips { r#"{"x": 5}"# } else { r#"{"x": {"b": 1}}"# }, None),
                ]),
            );
        }
    }
}

/// Two values that only the record knows to be objects merge as two objects the compiler knows do.
#[test]
fn objects_only_the_record_knows_merge() {
    let row = |x: &str, v: &str| format!(r#"{{"x": {x}, "v": {{"x": {v}}}, "items": [{{"m": 2}}]}}"#);
    for merge in [
        "Object.assign($, v);",
        "Object.assign($, {x: v.x});",
        "x = $.x; Object.assign($, v);",
        "x = $.x; Object.assign($, {x: v.x});",
    ] {
        case(
            &format!("Object.assign($, json(_raw)); {merge} $ = {{x: x}};"),
            &[
                &row(r#"{"c": 9}"#, r#"{"m": 2}"#),
                &row(r#"{"c": 9}"#, "5"),
                &row("5", r#"{"m": 2}"#),
                &row(r#"{"c": 9}"#, "null"),
            ],
            Rows(&[
                (r#"{"x": {"c": 9, "m": 2}}"#, None),
                (r#"{"x": 5}"#, None),
                (r#"{"x": {"m": 2}}"#, None),
                (r#"{"x": {"c": 9}}"#, None),
            ]),
        );
    }
    case(
        "Object.assign($, json(_raw)); x = $.x; Object.assign($, json($.s as str)); $ = {x: x};",
        &[r#"{"x": {"c": 9}, "s": "{\"x\": {\"m\": 2}}"}"#],
        Rows(&[(r#"{"x": {"c": 9, "m": 2}}"#, None)]),
    );
    case(
        "items: array<{m: i64}>; Object.assign($, json(_raw)); Object.assign($, {x: items[0]}); $ = {x: x};",
        &[&row(r#"{"c": 9}"#, "1")],
        Rows(&[(r#"{"x": {"c": 9, "m": 2}}"#, None)]),
    );
    case(
        "items: array<{m: i64}>; Object.assign($, json(_raw)); Object.assign($, {x: items[5]}); $ = {x: x};",
        &[&row(r#"{"c": 9}"#, "1")],
        Rows(&[(r#"{"x": {"c": 9}}"#, Some("5, which is outside items in x"))]),
    );
}

/// A list the code writes out takes the type of the field it is merged into.
#[test]
fn a_merged_list_takes_its_fields_type() {
    for merge in ["#", "for (let i of [1, 2]) { # }"] {
        let merge = merge.replace('#', "Object.assign($, {xs: [1]});");
        case(
            &format!("xs: array<f64> = [2.5]; {merge} $ = {{t: typeOf(xs[0])}};"),
            &["{}"],
            Rows(&[(r#"{"t": "f64"}"#, None)]),
        );
    }
}

/// A key a step took out of the record is not read back by a merge.
#[test]
fn a_merge_does_not_bring_back_a_deleted_key() {
    case(
        "s: str; Object.assign($, json(_raw)); delete(n); Object.assign($, {n: s, m: s});",
        &[r#"{"n": "a", "m": "b"}"#],
        Rows(&[(r#"{"m": "b"}"#, None)]),
    );
}

/// A value does not take the place of an object, whose fields would then be there on some records only.
#[test]
fn a_value_over_an_object_is_refused() {
    for laid in ["{x: 5}", "{x: length(s)}", "o"] {
        case(
            &format!("s: str; Object.assign($, json(_raw)); x = {{b: 1}}; o = {{x: 5}}; Object.assign($, {laid});"),
            &[],
            Error(&["`x`"]),
        );
    }
}

/// After an `if` a name has the value from the path each record took, where a record leaves the path after the write and where
/// a write reads another.
#[test]
fn a_name_written_in_an_if_has_its_own_paths_value() {
    for (code, a, b) in [
        ("x = 1; if (f) { x = 2; }", r#"{"x": 2}"#, r#"{"x": 1}"#),
        (
            "x = 1; y = 5; if (f) { x = y; y = x + 1; }",
            r#"{"x": 5, "y": 6}"#,
            r#"{"x": 1, "y": 5}"#,
        ),
        ("x = 1; if (f) { x = 2; } else { x = 3; }", r#"{"x": 2}"#, r#"{"x": 3}"#),
        (
            "x = 1; if (f) { x = 2; if (n > 1) { x = 4; } }",
            r#"{"x": 4}"#,
            r#"{"x": 1}"#,
        ),
        (
            "x = 1; try { if (f) { x = 2; z = parseInt(\"no\"); } } catch { y = x; }",
            r#"{"x": 2, "y": 2}"#,
            r#"{"x": 1}"#,
        ),
        (
            "x = 1; for (let i of [1, 2, 3]) { if (f) { x = i; if (i == n) { break; } x = 10; } }",
            r#"{"x": 2}"#,
            r#"{"x": 1}"#,
        ),
        (
            "function g(f, n) { let x = 1; if (f) { x = 2; if (n > 1) { return x; } x = 3; } return x; } x = g(f, n);",
            r#"{"x": 2}"#,
            r#"{"x": 1}"#,
        ),
    ] {
        let code = format!("let r = json(_raw); let f: bool = r.f as bool; let n: i64 = r.n as i64; {code}");
        let rows = [r#"{"f": true, "n": 2}"#, r#"{"f": false, "n": 2}"#];
        case(&code, &rows, Rows(&[(a, None), (b, None)]));
    }
}

/// Records that have the key `n` twice.
const TWICE: [&str; 9] = [
    r#"{"n": {"a": 1}, "n": {"b": 2}}"#,
    r#"{"n": {"a": {"x": 1}}, "z": 1, "n": {"a": {"y": 2}}}"#,
    r#"{"n": {"a": 1}, "n": {"a": 2}}"#,
    r#"{"n": 1, "n": 2}"#,
    r#"{"n": 1, "n": {"b": 2}}"#,
    r#"{"n": {"b": 2}, "n": 1}"#,
    r#"{"n": {"b": 2}, "n": {}}"#,
    r#"{"n": {}, "n": 5}"#,
    r#"{"n": {"a": 1}, "n": {"b": 2}, "n": 3, "n": {"c": 4}"#,
];

/// A read of a parse's key gives the same whether the parse fills a column with it or builds the whole object, which
/// `keys(o)` makes it do.
#[test]
fn a_key_reads_the_same_however_the_parse_keeps_it() {
    let values = [
        "5",
        "\"5\"",
        "5.0",
        "5.7",
        "true",
        "\"soon\"",
        "\"\"",
        "null",
        "{}",
        "{\"x\": {}}",
        "{\"x\": 1}",
        "[]",
        "[{}]",
        "1.50",
        "9223372036854775808",
        "\"2024-01-02T03:04:05Z\"",
    ];
    let rows: Vec<String> = values.iter().map(|v| format!(r#"{{"n": {v}}}"#)).collect();
    let rows: Vec<&str> = rows
        .iter()
        .map(String::as_str)
        .chain(["{}", "[1]", "no"])
        .chain(TWICE)
        .collect();
    for ty in ["i64", "f64", "str", "bool", "datetime"] {
        for read in [
            format!("a: {ty} = o.n;"),
            format!("a: {ty} = o.n; b: {ty} = o.n;"),
            format!("if (length(_raw) > 8) {{ a: {ty} = o.n; }}"),
            format!("try {{ a: {ty} = o.n; b = 1; }} catch (e) {{ k = e.kind; }}"),
            format!("a = o.n ?? \"none\"; for (let i of [1, 2]) {{ b: {ty} = o.n; }}"),
        ] {
            let ran = |code: &str| -> Vec<(Value, usize)> {
                let rows = run(code, &rows).unwrap_or_else(|e| panic!("`{code}`: {e}"));
                rows.into_iter()
                    .map(|(row, notes)| (row, notes.matches("could not").count()))
                    .collect()
            };
            let column = ran(&format!("let o = json(_raw); {read}"));
            let whole = ran(&format!(
                "let o = json(_raw); {read} let k = keys(o); if (length(k) > 9) {{ c = 1; }}"
            ));
            assert_eq!(column, whole, "`{read}`");
        }
    }
}

/// An object with no keys that a parse reads is null, whatever type its key has, and its place in an array stays.
#[test]
fn an_empty_object_a_parse_reads_is_null() {
    let row = [r#"{"n": {}, "o": {"p": {}}, "l": [{}, 1]}"#];
    for ty in ["i64", "str", "variant", "{x: i64, ...}"] {
        let code =
            format!("let r = json(_raw) as {{n: {ty}, ...}}; a = r.n ?? null; if (r.n == null) {{ b = 1; }} l := r.l;");
        case(&code, &row, Rows(&[(r#"{"b": 1, "l": [null, 1]}"#, None)]));
    }
    case(
        "let r = json(_raw); if (r.n == null && r.o == null) { b = 1; }",
        &row,
        Rows(&[(r#"{"b": 1}"#, None)]),
    );
}

/// Two objects at one key of a record join, and a later scalar there replaces the object, whatever type the key has and
/// whether a type names it.
#[test]
fn a_key_a_record_has_twice_reads_the_same_with_a_type() {
    for ty in ["i64", "str", "variant"] {
        let ran = |shape: &str| {
            let rows = run(&format!("let o = json(_raw){shape}; a: {ty} = o.n as {ty};"), &TWICE).unwrap();
            // A parse and a conversion word the same failure each their own way.
            let count = |notes: &str| (notes.matches("contradicts").count(), notes.matches("could not").count());
            rows.into_iter()
                .map(|(row, notes)| (row, count(&notes)))
                .collect::<Vec<_>>()
        };
        assert_eq!(ran(&format!(" as {{n: {ty}, ...}}")), ran(""), "{ty}");
    }
    let joined = [(r#"{"a": {"a": 1, "b": 2}}"#, None)];
    case(
        "let o = json(_raw) as {n: variant, ...}; a := o.n;",
        &TWICE[..1],
        Rows(&joined),
    );
}
