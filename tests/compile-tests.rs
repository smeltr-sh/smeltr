//! Compiler tests: config in, `Plan` out.
//!
//! The headline case is `rename_emits_no_instruction` — the design doc's own
//! phase-3 acceptance criterion.

use smeltr::core::column::DataType;
use smeltr::core::id::FunctionId;
use smeltr::expr::ir::IrKind;
use smeltr::plan::compile::{Instr, Op, Plan, compile};
use smeltr::plan::config::{DeclaredField, FunctionKind, ParserKind, PipelineConfig, Step};

use crate::harness;
use harness::*;

/// Step 0: `decls`, then a JSON parse of `_raw`.
fn json(decls: &str) -> Step {
    code(0, &format!("{decls} Object.assign($, json(_raw));"))
}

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

/// The error a config that must not compile produces.
fn err(body: Vec<Step>) -> smeltr::plan::config::CompileError {
    compile(&pipeline(body), &smeltr::plan::fields::SourceMeta::KAFKA)
        .err()
        .unwrap_or_else(|| panic!("expected a compile error"))
}

/// Count instructions attributed to a given function.
fn instrs_for(p: &Plan, f: u32) -> usize {
    let f = FunctionId::new(f);
    p.instrs.iter().filter(|i| i.function == f).count()
}

// ---------------------------------------------------------------------------
// The acceptance test
// ---------------------------------------------------------------------------

#[test]
fn rename_emits_no_instruction() {
    // Phase-3 acceptance criterion from the design doc. Rename is pure
    // compile-time symbol-table surgery: no kernel, no data movement, no cost.
    let p = ok(vec![
        code(0, "src = 1;"),
        code(1, "move(src, dst);"),
        code(2, "out = dst + 1;"),
    ]);
    assert_eq!(instrs_for(&p, 1), 0, "Rename must emit nothing");
}

/// After a dynamic parser a rename takes the keys `src` and `dst` out of the record's unclaimed fields, and moves no
/// value.
#[test]
fn rename_after_a_dynamic_parser_moves_the_records_keys() {
    let p = ok(vec![
        json("src: i64;"),
        code(1, "move(src, dst);"),
        code(2, "out = dst + 1;"),
    ]);
    let renamed = p.instrs.iter().filter(|i| i.function == FunctionId::new(1));
    assert!(renamed.clone().count() > 0 && renamed.clone().all(|i| i.out_ty == DataType::Variant));
    assert!(p.tree.get("dst").is_some() && p.tree.get("out").is_some());
}

#[test]
fn a_renamed_field_is_written_under_its_new_name_alone() {
    let plan = ok(vec![code(0, "src = 1;"), code(1, "move(src, dst);")]);
    let mut env = Env::new();
    let mut b = raw_batch(&plan, &["{}"], &mut env.pool);
    assert_eq!(
        env.run_json(&plan, &mut b),
        [serde_json::json!({"_raw": "{}", "dst": 1})]
    );
    b.reclaim(&mut env.pool);
}

/// The serializer walks the tree's leaves, so the new name must point at the column the parser wrote under the old one.
#[test]
fn renamed_field_resolves_to_the_original_slot() {
    let p = ok(vec![json("src: i64;"), code(1, "move(src, dst);")]);
    let parsed = ok(vec![json("src: i64;")]);
    let written = parsed.tree.leaf("src").expect("the parser binds `src`");
    let bound = |name: &str| p.tree.leaf(name);
    assert_eq!(bound("dst"), Some(written));
    assert_eq!(bound("src"), None);
    assert_eq!(
        instrs_for(&p, 1),
        1,
        "a rename only takes its old key out of the unclaimed fields"
    );
}

// ---------------------------------------------------------------------------
// SSA
// ---------------------------------------------------------------------------

/// Authors rely on assignment order: `y` keeps the `x` it read, however often `x` is reassigned after. The parser
/// supplies `x`, so the compiler cannot fold it away.
#[test]
fn a_reassignment_never_changes_what_an_earlier_step_read() {
    let plan = ok(vec![
        json("x: i64;"),
        code(1, "y = x;"),
        code(2, "x = x + 1;"),
        code(3, "x = x + 1;"),
    ]);
    let mut env = Env::new();
    let mut b = raw_batch(&plan, &[r#"{"x":1}"#], &mut env.pool);
    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["y"], 1, "{}", rows[0]);
    assert_eq!(rows[0]["x"], 3, "{}", rows[0]);
    b.reclaim(&mut env.pool);
}

#[test]
fn comment_emits_nothing() {
    let p = ok(vec![
        json("a: i64;"),
        func(
            1,
            FunctionKind::Comment {
                text: "explanation".into(),
            },
        ),
    ]);
    assert_eq!(instrs_for(&p, 1), 0);
}

#[test]
fn disabled_function_emits_nothing() {
    let Step::Function(mut f) = code(1, "x = 1;") else {
        unreachable!("a function step")
    };
    f.disabled = true;
    let p = ok(vec![json(""), Step::Function(f)]);
    assert_eq!(instrs_for(&p, 1), 0);
}

// ---------------------------------------------------------------------------
// Predication
// ---------------------------------------------------------------------------

#[test]
fn if_else_produces_two_guards() {
    let p = ok(vec![
        json("flag: bool; a: i64;"),
        code(1, "out: i64 = null; if (flag) { out = a + 1; } else { out = a + 2; }"),
    ]);
    let guards = p
        .provenance
        .iter()
        .filter(|o| o.origin == smeltr::plan::resolve::Origin::Guard)
        .count();
    assert_eq!(guards, 2, "then and else each get one");
}

#[test]
fn guarded_assignment_desugars_to_ternary_retain() {
    let p = ok(vec![
        json("flag: bool; x: i64;"),
        Step::If {
            id: FunctionId::new(2),
            cond: "flag".into(),
            then: vec![code(1, "x = 999;")],
            else_: vec![],
        },
    ]);
    // `x = flag ? 999 : x`, where the rows the `if` takes and those it skips meet.
    let blends = |op: &Op| matches!(op, Op::Eval { ir } if matches!(ir.kind, IrKind::Select { .. }));
    let blend = p.instrs.iter().rfind(|i| blends(&i.op)).expect("the two meet");
    assert_eq!(p.tree.leaf("x"), Some(blend.out));
}

/// A write in an `if` only computes, and each name written there merges once, where the paths meet.
#[test]
fn a_name_written_in_an_if_merges_once_where_the_paths_meet() {
    let evals = |steps: Vec<Step>| {
        let p = ok(steps);
        p.instrs.iter().filter(|i| matches!(i.op, Op::Eval { .. })).count()
    };
    let parsed = |body: &str| evals(vec![json("flag: bool; x: i64; y: i64;"), code(1, body)]);
    let one = parsed("if (flag) { x = x + 1; }");
    assert_eq!(parsed("if (flag) { x = x + 1; y = y + 2; }"), one + 2);
    // A name first written there is null where the `if` does not run.
    let new = |body: &str| evals(vec![code(0, &format!("n = length(_raw); if (n > 1) {{ {body} }}"))]);
    assert_eq!(new("x = n + 1; y = x + 2;"), new("x = n + 1;") + 2);
    assert_eq!(new("x = n + 1; x = x + 2;"), new("x = n + 1;") + 1);
}

/// However many paths meet, each name they wrote takes one merge, which has an arm for each path.
#[test]
fn a_name_that_many_paths_wrote_merges_once() {
    let body = "try { x = parseInt(s); x = x + 1; y = x * 2; x = y - 3; } catch { }";
    let p = ok(vec![json("s: str;"), code(1, body)]);
    let mut arms: Vec<usize> = (p.instrs.iter())
        .filter_map(|i| match &i.op {
            Op::Eval { ir } => match &ir.kind {
                IrKind::Select { arms, .. } => Some(arms.len()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    arms.sort_unstable();
    // Where the rows stopped, `y` has one write and `x` three. Each then meets the rows that got to the end.
    assert_eq!(arms, [1, 1, 1, 3]);
}

/// A key that code reads by its name from a parse is a column the parse fills, in the type the code converts it to, and
/// the instruction that read it is gone.
#[test]
fn a_parse_fills_the_keys_code_reads_from_it() {
    let conversions = |body: &str| {
        let p = ok(vec![code(0, body)]);
        let converts = |i: &&Instr| matches!(&i.op, Op::Eval { ir } if matches!(ir.kind, IrKind::Coerce { .. }));
        p.instrs.iter().filter(converts).count()
    };
    assert_eq!(conversions("let o = json(_raw); x: i64 = o.n;"), 0);
    // `keys` reads the whole object, so the parse builds it and the conversion stays.
    assert_eq!(conversions("let o = json(_raw); x: i64 = o.n; k = keys(o);"), 1);
}

/// A step's own `filter` is a guard, and a static parser may run under a guard.
#[test]
fn a_parser_carrying_a_filter_compiles() {
    let mut parser = csv(1, &["extracted"], &[("extracted", DataType::Str)]);
    if let Step::Function(f) = &mut parser {
        f.filter = Some("flag".into());
    }
    let plan = compile(
        &pipeline(vec![json("flag: bool; body: str;"), parser]),
        &smeltr::plan::fields::SourceMeta::KAFKA,
    )
    .unwrap();
    assert!(plan.instrs.iter().any(|i| matches!(i.op, Op::Call { .. })));
}

/// A second parser that declares a bound field assigns it by presence over the first one's value (plan rule 3).
#[test]
fn a_second_parser_declaring_a_bound_field_blends_it_by_presence() {
    let p = ok(vec![
        csv(0, &["a", "b"], &[("a", DataType::Str), ("b", DataType::Str)]),
        csv(1, &["a", "c"], &[("a", DataType::Str), ("c", DataType::Str)]),
    ]);
    let a = p.tree.leaf("a");
    let blend = p.instrs.iter().find(|i| Some(i.out) == a).expect("`a` is written");
    assert_eq!(blend.function, FunctionId::new(1));
    assert!(matches!(&blend.op, Op::Eval { .. }), "{:?}", blend.op);
}

/// A bare `null` assigned inside a guarded region keeps the field's type. `resolve_typed` has to concretize an
/// untyped null literal to *some* `DataType` before it reaches here, and it defaults to `I64`, regardless of what
/// the field is everywhere else the guard does not run. So `guarded_value` recognizes the literal null token and
/// adopts the field's prior type instead of unifying the placeholder: a field reassigned to `null` from inside an
/// `if` is exactly the "clear this out" pattern a guarded region is for.
#[test]
fn a_bare_null_inside_a_guard_keeps_the_fields_prior_type() {
    let p = ok(vec![json("flag: bool; s: str;"), code(1, "if (flag) { s = null; }")]);
    let s = p.tree.leaf("s").expect("the parser binds `s`");
    assert_eq!(p.slot_layout[s], DataType::Str);
}

/// The other side of the same rule: a guarded reassignment to a genuinely incompatible type is a compile error
/// naming the field, not a silent retype discovered later at some unrelated read.
#[test]
fn a_type_mismatch_inside_a_guard_is_a_compile_error() {
    let e = err(vec![
        json("flag: bool; n: i64;"),
        code(1, r#"if (flag) { n = "not a number"; }"#),
    ]);
    assert!(e.message.contains("`n`"), "{:?}", e);
}

/// A guarded rename is `move(a, b)` on the rows the guard selects: those rows get `b` from `a` and lose `a`, and the
/// rest keep both as they were.
#[test]
fn rename_inside_a_conditional_moves_only_the_selected_rows() {
    let plan = ok(vec![json("flag: bool; a: i64;"), code(1, "if (flag) { move(a, b); }")]);
    let mut env = Env::new();
    let mut b = raw_batch(
        &plan,
        &[r#"{"flag":true,"a":1}"#, r#"{"flag":false,"a":2,"b":3}"#],
        &mut env.pool,
    );
    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["b"], 1, "{}", rows[0]);
    assert!(rows[0].get("a").is_none_or(|a| a.is_null()), "{}", rows[0]);
    assert_eq!(rows[1]["a"], 2, "{}", rows[1]);
    assert_eq!(rows[1]["b"], 3, "{}", rows[1]);
    b.reclaim(&mut env.pool);
}

/// An unroll changes how many rows there are, so it cannot sit under a guard: not in an `if`, not in an `else`, and
/// not behind its own filter.
#[test]
fn unroll_inside_a_conditional_is_a_compile_error() {
    let parser = || json("flag: bool; xs: array<i64>;");
    let filtered = {
        let Step::Function(mut f) = code(1, "unroll(xs);") else {
            unreachable!("a function step")
        };
        f.filter = Some("flag".into());
        Step::Function(f)
    };
    for guarded in [
        code(1, "if (flag) { unroll(xs); }"),
        code(1, "if (flag) { y = 1; } else { unroll(xs); }"),
        filtered,
    ] {
        let e = err(vec![parser(), guarded]);
        assert!(
            e.function == Some(FunctionId::new(1)) && e.message.contains("Unroll cannot appear inside a conditional"),
            "{e:?}"
        );
    }
    ok(vec![parser(), code(1, "unroll(xs);")]);
}

// ---------------------------------------------------------------------------
// Resolution errors
// ---------------------------------------------------------------------------

/// Where the root is closed, a read of a name nothing bound is a compile error on the step that reads it. A JSON parse
/// opens the root: after one, the same read is a variant read of the root's unclaimed fields, null where the row has
/// no such key.
#[test]
fn an_unknown_field_is_a_compile_error_unless_the_root_is_open() {
    let e = err(vec![code(1, "x = whatever.key;")]);
    assert!(
        e.function == Some(FunctionId::new(1)) && e.message.contains("`whatever.key` is not a field"),
        "{e:?}"
    );

    let plan = ok(vec![json(""), code(1, "x = whatever.key;")]);
    let x = plan.tree.leaf("x").expect("`x` is a leaf");
    assert_eq!(plan.provenance[x].ty, DataType::Variant);
    let mut env = Env::new();
    let mut b = raw_batch(&plan, &[r#"{"a":1}"#], &mut env.pool);
    let rows = env.run_json(&plan, &mut b);
    assert!(rows[0]["x"].is_null(), "{}", rows[0]);
    b.reclaim(&mut env.pool);
}

#[test]
fn type_error_reports_the_function() {
    let e = err(vec![json("s: str; n: i64;"), code(1, "x = s + n;")]);
    assert_eq!(e.function, Some(FunctionId::new(1)));
}

/// A rename is `b = a`, then `a` is gone: it replaces what `b` held.
#[test]
fn renaming_onto_a_bound_name_replaces_it() {
    let p = ok(vec![json("a: i64; b: i64;"), code(1, "move(a, b);")]);
    let leaves = p.tree.leaves();
    let live = |name: &str| leaves.iter().any(|(place, _)| *place == name.into());
    assert!(live("b") && !live("a"), "{leaves:?}");
    let b = p.tree.leaf("b").unwrap();
    assert_eq!(p.provenance[b].slot, b);
    let parsed = ok(vec![json("a: i64; b: i64;")]);
    let a_parsed = parsed.tree.leaf("a").expect("the parser binds `a`");
    assert_eq!(b, a_parsed, "`b` is `a`'s column");
    assert_eq!(
        instrs_for(&p, 1),
        1,
        "a rename only takes its old key out of the unclaimed fields"
    );
}

/// A name is a leaf or an object, never both: once `source` is a scalar, a write to `source.ip` is a compile error on
/// the step that writes it.
#[test]
fn a_write_under_a_scalar_is_a_compile_error() {
    let e = err(vec![code(0, r#"source = "x"; source.ip = "192.168.1.1";"#)]);
    assert!(
        e.function == Some(FunctionId::new(0)) && e.message.contains("`source` is str and has no fields"),
        "{e:?}"
    );
}

/// An object keeps its type: a scalar written after its dotted child is a compile error naming the typed assignment.
#[test]
fn a_scalar_written_over_its_dotted_child_is_a_compile_error() {
    let e = err(vec![code(0, r#"source.ip = "192.168.1.1"; source = "x";"#)]);
    assert!(
        e.message
            .contains("is {ip: str}, and `\"x\"` is str; to change the type of `source`, write `source := "),
        "{e:?}"
    );
}

#[test]
fn sibling_dotted_fields_do_not_warn() {
    // "source.ip" and "source.port" are both nested under "source" but
    // neither is a prefix of the other — this must keep working, silently.
    let p = ok(vec![code(0, r#"source.ip = "1.2.3.4"; source.port = 443;"#)]);
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
}

/// A rename writes its target, so a rename to a path under a scalar is a compile error on the rename's step.
#[test]
fn a_rename_under_a_scalar_is_a_compile_error() {
    let e = err(vec![code(0, r#"source = "x"; y = 1;"#), code(1, "move(y, source.ip);")]);
    assert!(
        e.function == Some(FunctionId::new(1)) && e.message.contains("`source` is str and has no fields"),
        "{e:?}"
    );
}

/// The editor puts a compile error on the step its `function` names.
#[test]
fn parse_error_is_attributed() {
    let e = err(vec![json("a: i64;"), code(1, "x = a +;")]);
    assert!(
        e.message.contains("parse error") && e.function == Some(FunctionId::new(1)),
        "{e:?}"
    );
}

// ---------------------------------------------------------------------------
// Slots and paths
// ---------------------------------------------------------------------------

#[test]
fn declared_types_survive_into_the_slot_layout() {
    let p = ok(vec![json("port: i64;"), code(1, "out = port + 1;")]);
    let port = p.provenance.iter().find(|o| o.name() == "port").unwrap();
    assert_eq!(port.ty, DataType::I64);
}

/// Ingest writes the prefix and the source's fields by position, so the plan must bind each name where ingest
/// writes it: source field `i` at `RAW_SLOTS + i`.
#[test]
fn the_prefix_comes_first_then_the_sources_own_fields() {
    use smeltr::core::batch::{RAW_SLOTS, SLOT_LIVE, SLOT_RAW, raw_layout};
    let p = ok(vec![json("")]);
    assert_eq!(p.provenance[SLOT_LIVE].name(), "", "no name reads which rows are live");
    assert_eq!(p.provenance[SLOT_RAW].name(), "_raw");
    assert_eq!(p.slot_layout.as_slice()[..RAW_SLOTS], raw_layout()[..]);
    for (i, (name, ty)) in smeltr::plan::fields::SourceMeta::KAFKA
        .source_fields()
        .iter()
        .enumerate()
    {
        assert_eq!(p.provenance.as_slice()[RAW_SLOTS + i].name(), *name, "source field {i}");
        assert_eq!(p.slot_layout.as_slice()[RAW_SLOTS + i], *ty, "source field {i}");
    }
}

/// A declared struct is its leaves: `geo.city` is a leaf of the tree, and a dotted read of it names that leaf's slot.
#[test]
fn a_dotted_read_of_a_declared_structs_field_shares_its_leaf() {
    let p = ok(vec![
        json("geo: {city: str, country: str};"),
        code(1, "out = geo.city;"),
    ]);
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    let city = p.tree.leaf("geo.city").expect("`geo.city` is a leaf");
    assert_eq!(p.tree.leaf("out"), Some(city), "`out` is `geo.city`'s slot");
}

/// A dotted path walks through nested declared structs to the leaf, and the read has the leaf's type.
#[test]
fn a_dotted_path_through_nested_declared_structs_reads_the_leaf() {
    let p = ok(vec![json("n: {inner: {deep: i64}};"), code(1, "out = n.inner.deep;")]);
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    let out = p.tree.leaf("out").unwrap();
    assert_eq!(p.provenance[out].ty, DataType::I64);
}

/// A closed object has no unclaimed fields: a dotted read of a key it does not have is a compile error on the step that
/// reads it, as `geo["nosuch"]` is. An object a JSON parser declares open has unclaimed fields, and the same read of
/// one is a variant read of them.
#[test]
fn a_key_the_object_does_not_have_is_a_compile_error_unless_the_object_is_open() {
    for expr in ["geo.nosuch", "geo[\"nosuch\"]"] {
        let read = code(1, &format!("out = {expr};"));
        let e = err(vec![code(0, r#"geo = {city: "x", country: "y"};"#), read.clone()]);
        assert!(
            e.function == Some(FunctionId::new(1)) && e.message.contains("`geo.nosuch` is not a field"),
            "{expr}: {e:?}"
        );

        let p = ok(vec![json("geo: {city: str, country: str, ...};"), read]);
        let out = p.tree.leaf("out").expect("`out` is a leaf");
        assert_eq!(p.provenance[out].ty, DataType::Variant, "{expr}");
    }
}

/// A rename moves the object whole, its leaves with it, so a dotted read of the new name reads the old one's leaf.
#[test]
fn a_renamed_declared_struct_carries_its_dotted_reads_with_it() {
    let p = ok(vec![
        json("geo: {city: str, country: str};"),
        code(1, "move(geo, location);"),
        code(2, "out = location.city;"),
    ]);
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    let out = p.tree.leaf("out").unwrap();
    assert_eq!(p.provenance[out].ty, DataType::Str);
}

/// An object literal bound in an earlier step is its paths: `obj.k` is a column the step produced, and there is no
/// `obj` slot beside it.
#[test]
fn a_dotted_read_of_a_locally_built_object_reads_its_path() {
    let p = ok(vec![code(1, "obj = {k: 1};"), code(2, "out = obj.k;")]);
    assert!(p.warnings.is_empty(), "{:?}", p.warnings);
    assert!(p.tree.leaves().iter().any(|(place, _)| *place == "obj.k".into()));
    assert!(!p.tree.leaves().iter().any(|(place, _)| *place == "obj".into()));
}

/// A parser's declared `source.ip` makes `source` an object, and an object keeps its type: a scalar written over it is
/// a compile error on the step that writes it.
#[test]
fn assigning_a_scalar_over_a_declared_object_is_a_compile_error() {
    let e = err(vec![json("source.ip: str;"), code(1, r#"source = "x";"#)]);
    assert!(
        e.function == Some(FunctionId::new(1)) && e.message.contains("is {ip: str, ...}, and `\"x\"` is str"),
        "{e:?}"
    );
}

/// A scalar has no path under it: a read of `host.name`, where a parser declared `host` a `str`, is a compile error on
/// the step that reads it. A dynamic parser before it binds nothing there, so the step states the type.
#[test]
fn a_path_under_a_declared_scalar_is_a_compile_error() {
    let e = err(vec![
        json(""),
        code(
            1,
            r#"host: str = host as str; Object.assign($, grok(_raw, ["%{GREEDYDATA:host}"]));"#,
        ),
        code(2, "out = host.name;"),
    ]);
    assert!(
        e.function == Some(FunctionId::new(2)) && e.message.contains("`host` is str and has no fields"),
        "{e:?}"
    );
}

/// A rename moves its source whole, the paths under it with the rest. After `foo` becomes `source`, `source.ip` is
/// read from what `foo` held, whatever the record holds under `source` itself.
#[test]
fn a_rename_moves_the_paths_under_its_source() {
    let plan = ok(vec![
        json("foo.ip: str; source.ip: str;"),
        code(2, "move(foo, source);"),
        code(3, "out = source.ip;"),
    ]);
    let mut env = Env::new();
    let mut b = raw_batch(
        &plan,
        &[r#"{"foo":{"ip":"from foo"},"source":{"ip":"from source"}}"#],
        &mut env.pool,
    );
    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["out"], "from foo", "{}", rows[0]);
    b.reclaim(&mut env.pool);
}

/// One move's target is a dotted path of another's. A later move replaces what is under its target, so after
/// `move(x, p)`, `p.q` is `x.q`, not the `y` the move before put there.
#[test]
fn a_later_rename_pair_replaces_an_earlier_pairs_dotted_target() {
    let plan = ok(vec![
        json("x.q: i64; y: i64;"),
        code(1, "move(y, p.q); move(x, p);"),
        code(2, "out = p.q;"),
    ]);
    let mut env = Env::new();
    let mut b = raw_batch(&plan, &[r#"{"x":{"q":1},"y":2}"#], &mut env.pool);
    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["out"], 1, "{}", rows[0]);
    b.reclaim(&mut env.pool);
}

// ---------------------------------------------------------------------------
// Liveness
// ---------------------------------------------------------------------------

#[test]
fn a_live_output_field_is_never_offered_for_reuse() {
    // "a" is read once (by the eval below) and never reassigned, so it
    // remains a live output field all the way to serialization --
    // liveness must not treat "read once" as "dead", or a same-shape
    // instruction later in the pipeline (here, nothing does, but see
    // `json-parser-tests.rs`'s `a_live_field_survives_a_send_step_with_a_
    // matching_reuse_shape` for a case where one does) could silently
    // steal its buffer before the row is ever serialized.
    let p = ok(vec![json("a: i64;"), code(1, "b = a + 1;"), code(2, "c = b + 1;")]);
    let a_slot = p.tree.leaf("a").expect("\"a\" is a leaf");
    assert!(
        p.instrs.iter().all(|i| i.reuse != Some(a_slot)),
        "\"a\" is live all the way to output and must never be reused"
    );
}

// ---------------------------------------------------------------------------
// Observability
// ---------------------------------------------------------------------------

#[test]
fn a_realistic_pipeline_compiles() {
    let p = ok(vec![
        json("http.status: i64; srcip: str;"),
        code(1, "move(srcip, source.ip);"),
        code(
            2,
            r#"
            http.is_error = http.status >= 400;
            severity: str = null;
            if (http.is_error) { severity = "high"; } else { severity = "low"; }
            if (http.status == 200) drop()
            "#,
        ),
    ]);

    // The rename writes `source.ip = srcip`. `source` is a key of the record's unclaimed fields, so the write splits it,
    // which keeps the key's other keys (rule 3).
    let source = p.tree.object("source").and_then(|o| o.unclaimed);
    let mut renamed = p.instrs.iter().filter(|i| i.function == FunctionId::new(1));
    assert!(renamed.any(|i| Some(i.out) == source), "the rename splits `source`");
    assert!(!p.instrs.is_empty());
}

// ---------------------------------------------------------------------------
// Dynamic typing
// ---------------------------------------------------------------------------

/// After a JSON parse a field no declaration names is a variant read of the root's unclaimed fields. An operator, a
/// comparison or a condition that reads one is a compile error on its step that names the type to give it.
#[test]
fn an_undeclared_field_is_refused_where_it_is_read() {
    for (step, read, want) in [
        (1, "is_error = http.status >= 400;", "`http.status` is a variant"),
        (1, r#"is_web = host == "web01";"#, "`host` is a variant"),
        (2, "if (flag) { y = 1; }", "`flag` is a variant"),
    ] {
        let e = err(vec![json(""), code(step, read)]);
        assert_eq!(e.function, Some(FunctionId::new(step)), "{e:?}");
        assert!(e.message.contains(want), "{e:?}");
        assert!(e.message.contains("give it a type first"), "{e:?}");
    }
}

/// A key under a variant is a variant, and an operator, a comparison or a condition given one is a compile error
/// that names the type to give it: a declaration of the key. `m` is the variant an open `{...}` holds under a key
/// only the row knows.
#[test]
fn a_variant_is_refused_where_it_is_read() {
    for (step, read, name) in [
        (2, "is_error = m.status >= 400;", "`m.status` is a variant"),
        (2, r#"is_web = m.host == "web01";"#, "`m.host` is a variant"),
        (3, "if (m.flag) { y = 1; }", "`m.flag` is a variant"),
    ] {
        let e = err(vec![
            json("pairs: array<{key: str, value: str}>;"),
            code(
                1,
                r#"let w: {...} = {}; let k = "v"; w[k] = fromEntries(pairs); m = w.v;"#,
            ),
            code(step, read),
        ]);
        assert_eq!(e.function, Some(FunctionId::new(step)), "{e:?}");
        assert!(e.message.contains(name), "{e:?}");
        assert!(e.message.contains("give it a type first"), "{e:?}");
    }
}

#[test]
fn a_declared_type_is_still_enforced() {
    // Declaring a type is a promise the parser coerces to, so the checker can
    // rely on it — and reject misuse.
    let e = err(vec![json("name: str;"), code(1, "x = name + 1;")]);
    assert!(e.message.contains("str"), "{:?}", e);
}

/// A declared path and a declared field read alike, whichever declared them.
#[test]
fn dynamic_and_declared_fields_mix() {
    ok(vec![
        json("port: i64; whatever.count: i64;"),
        code(1, "both = port + whatever.count;"),
    ]);
}

// ---------------------------------------------------------------------------
// Unroll
// ---------------------------------------------------------------------------

#[test]
fn unroll_rebinds_the_field_to_its_element_type() {
    ok(vec![
        json("tags: array<i64>;"),
        code(1, "unroll(tags);"),
        // Type-checks only if "tags" now resolves to I64, not Array(I64).
        code(2, "doubled = tags * 2;"),
    ]);
}

#[test]
fn unroll_on_an_unbound_field_is_a_compile_error() {
    let e = err(vec![code(0, "unroll(ghost);")]);
    assert!(e.message.contains("not bound"), "{:?}", e);
}

#[test]
fn unroll_on_a_non_array_field_is_a_compile_error() {
    let e = err(vec![json("status: i64;"), code(1, "unroll(status);")]);
    assert!(e.message.contains("Array"), "{:?}", e);
}

// ---------------------------------------------------------------------------
// CSV
// ---------------------------------------------------------------------------

/// A csv parser step, for the tests of the step itself.
fn csv(id: u32, headers: &[&str], declared: &[(&str, DataType)]) -> Step {
    func(
        id,
        FunctionKind::Parser {
            input: "_raw".into(),
            into: "$".into(),
            kind: ParserKind::Csv(smeltr::plan::config::CsvConfig {
                split_dots: false,
                delimiter: b',',
                headers: headers.iter().map(|h| Some(h.to_string())).collect(),
                ..Default::default()
            }),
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
}

/// Step 0: `host: str`, then a csv parse of `_raw` with columns `host` and `code`.
const HOST_CODE: &str = r#"host: str; Object.assign($, csv(_raw, ["host", "code"], {delimiter: ","}));"#;

// CSV binds exactly its headers, so a name the config did not write down is an
// unknown field after one.

#[test]
fn a_csv_rejects_an_unknown_name_downstream() {
    let e = err(vec![code(0, HOST_CODE), code(1, "out = hsot;")]);
    assert!(e.message.contains("`hsot` is not a field"), "{e:?}");
}

/// A csv step's column is a header: one key, or under `splitDots` a path split at its dots.
#[test]
fn a_csv_step_column_is_one_key_unless_it_splits_dots() {
    for (split_dots, want) in [
        (false, serde_json::json!({"src.ip": "1.2.3.4"})),
        (true, serde_json::json!({"src": {"ip": "1.2.3.4"}})),
    ] {
        let step = func(
            0,
            FunctionKind::Parser {
                input: "_raw".into(),
                into: "$".into(),
                kind: ParserKind::Csv(smeltr::plan::config::CsvConfig {
                    split_dots,
                    delimiter: b',',
                    headers: vec![Some("src.ip".into())],
                    ..Default::default()
                }),
                declared: vec![DeclaredField {
                    name: "src.ip".into(),
                    ty: DataType::Str,
                    time_source: None,
                }],
            },
        );
        let plan = ok(vec![step]);
        let mut env = Env::new();
        let mut b = raw_batch(&plan, &["1.2.3.4"], &mut env.pool);
        let mut rows = env.run_json(&plan, &mut b);
        rows[0].as_object_mut().expect("an object").remove("_raw");
        assert_eq!(rows[0], want);
        b.reclaim(&mut env.pool);
    }
}

/// A CSV step over `_raw` whose columns are `names`, each a `str`, with dots in a name splitting it into a path.
fn csv_step(names: &[&str]) -> Step {
    func(
        0,
        FunctionKind::Parser {
            input: "_raw".into(),
            into: "$".into(),
            kind: ParserKind::Csv(smeltr::plan::config::CsvConfig {
                headers: names.iter().map(|n| Some(n.to_string())).collect(),
                split_dots: true,
                ..Default::default()
            }),
            declared: names
                .iter()
                .map(|n| DeclaredField {
                    name: n.to_string(),
                    ty: DataType::Str,
                    time_source: None,
                })
                .collect(),
        },
    )
}

/// A parse gives the record its data, and a field whose name starts with `__` is no data: a parser's column of such a
/// name is refused, whether the engine uses the field or not, and so is a parse in code that captures one.
#[test]
fn a_parse_writes_no_field_that_is_set_by_its_own_name() {
    for name in ["__version", "__source.topic", "__live"] {
        let e = err(vec![csv_step(&["id", name])]);
        let field = name.split('.').next().expect("a name has a key");
        let refusal = format!("`{field}` is reserved and must be set as `{field} = …`");
        assert!(e.message.contains(&refusal), "{name}: {e:?}");
    }
    let e = err(vec![code(0, r#"Object.assign($, grok(_raw, ["%{WORD:__live}"]))"#)]);
    assert!(
        e.message
            .contains("`__live` is reserved and must be set as `__live = …`"),
        "{e:?}"
    );
}

/// A parser inside a function writes a local, which the compiler renames with a temporary's prefix; the reserved-name
/// check must not refuse it.
#[test]
fn a_csv_parse_into_a_local_of_a_function_compiles() {
    ok(vec![code(
        0,
        r#"function f(s: str): str { let o = {}; Object.assign(o, csv(s, ["a"])); return o.a; } v = f(_raw);"#,
    )]);
}

/// A step may not take the names code may not: the prefixes of the compiler's temporaries are reserved, for a
/// parser's column and a Rename's target alike.
#[test]
fn a_step_cannot_take_a_name_code_cannot() {
    for name in ["__inl1", "__loc_x"] {
        let e = err(vec![csv_step(&["id", name])]);
        assert!(e.message.contains("reserves for its own temporaries"), "{name}: {e:?}");
    }
    let rename = func(
        0,
        FunctionKind::Rename {
            pairs: vec![("_raw".into(), "__loc_x".into())],
        },
    );
    let e = err(vec![rename]);
    assert!(e.message.contains("reserves for its own temporaries"), "{e:?}");
}

/// A header nothing declares is still a column the parse writes: it is a `str` field, read like any other.
#[test]
fn a_csv_column_nobody_declared_is_a_str_field() {
    let plan = ok(vec![code(0, HOST_CODE), code(1, "out = code;")]);
    let out = plan.tree.leaf("out").expect("`out` is a leaf");
    assert_eq!(plan.provenance[out].ty, DataType::Str);
    let mut env = Env::new();
    let mut b = raw_batch(&plan, &["web1,200"], &mut env.pool);
    let rows = env.run_json(&plan, &mut b);
    assert_eq!(rows[0]["out"], "200", "{}", rows[0]);
    b.reclaim(&mut env.pool);
}

/// JSON and key-value take a field's name from the record itself, so the producible set is unknowable at compile time
/// and a name this author's sample never contained is an ordinary declaration. CSV is not in this list: its names come
/// from `headers` or a column position, never from the data, so it is checked like Grok.
#[test]
fn a_parser_that_names_fields_from_the_record_declares_whatever_it_likes() {
    for kind in [
        ParserKind::Json { split_dots: false },
        ParserKind::KeyValue(smeltr::plan::config::KvConfig::default()),
    ] {
        let step = func(
            0,
            FunctionKind::Parser {
                input: "_raw".into(),
                into: "$".into(),
                kind: kind.clone(),
                declared: vec![DeclaredField {
                    name: "nothing_here_names_me".into(),
                    ty: DataType::Str,
                    time_source: None,
                }],
            },
        );
        assert!(
            compile(&pipeline(vec![step]), &smeltr::plan::fields::SourceMeta::KAFKA).is_ok(),
            "{kind:?} names fields from the record, so it must accept this"
        );
    }
}
