//! What the config fuzzers share: random values for a field, the loader's verdict on one bundle, and the seeded run
//! that holds each verdict to the rules. A fuzzer supplies its value pools, its [`Fuzzed`] case, the bundle around
//! it and what it checks of what the loader built; `fuzz_delta` shows the shape.

use std::collections::BTreeSet;
use std::ops::Range;

use serde_json::{Value, json};

use super::load::DeclaredAt;
use super::{FileConfig, LoadError, LoadedSystem, ValidationError, validate};
use crate::fuzz::{Coverage, Rng};

/// Each pool pairs a value, as JSON text, with whether the loader must refuse it at its own field.
pub(crate) type Pool = &'static [(&'static str, bool)];

/// What a table destination may change of its table (`TableSettingsDto`), each option with values it takes.
pub(crate) const TABLE_CHANGES: [(&str, Pool); 4] = [
    ("autoCreate", &[("true", false), ("false", false)]),
    ("evolveSchema", &[("true", false), ("false", false)]),
    ("maintainTable", &[("true", false), ("false", false)]),
    (
        "sortedFileClusterBytes",
        &[("1", false), (r#""64 MiB""#, false), (r#""1 TiB""#, false)],
    ),
];

/// Orders of fields the routed record holds (`table_bundle`).
pub(crate) const SORT_ORDERS: Pool = &[
    (r#"["host"]"#, false),
    (r#"["http.host", "ts", "id"]"#, false),
    ("[]", false),
];

pub(crate) fn parse(json: &str) -> Value {
    serde_json::from_str(json).unwrap()
}

/// The fields of an AWS access's IAM Roles Anywhere sign-in, each with the values it is drawn from.
pub(crate) const ROLES_ANYWHERE: [(&str, Pool); 3] = [
    (
        "rolesAnywhereCertificate",
        &[(r#""worker-1""#, false), (r#"" worker-1 ""#, false), (r#"" ""#, true)],
    ),
    (
        "trustAnchorArn",
        &[
            (
                r#""arn:aws:rolesanywhere:us-west-2:123456789012:trust-anchor/ta""#,
                false,
            ),
            (
                r#""arn:aws-cn:rolesanywhere:cn-north-1:123456789012:trust-anchor/ta""#,
                false,
            ),
            (r#""arn:aws:rolesanywhere:us-west-2:123456789012:profile/p""#, true),
            (r#""arn:aws:rolesanywhere::123456789012:trust-anchor/ta""#, true),
            (r#""ta""#, true),
            (r#"" ""#, true),
        ],
    ),
    (
        "profileArn",
        &[
            (r#""arn:aws:rolesanywhere:us-west-2:123456789012:profile/p""#, false),
            (
                r#""arn:aws:rolesanywhere:us-west-2:123456789012:alias/profile/p""#,
                false,
            ),
            (
                r#""arn:aws:rolesanywhere:us-west-2:123456789012:trust-anchor/ta""#,
                true,
            ),
            (r#""p""#, true),
            (r#""""#, true),
        ],
    ),
];

/// Adds to `refused` each field a Roles Anywhere sign-in refuses. Its own: each one `drawn` bad, and each one left
/// out when any is drawn. Beside it: a missing `roleArn`, and each of `beside` it names, which the sign-in replaces.
/// `drawn` pairs each field drawn with whether its value is bad.
fn refuse_roles_anywhere(
    drawn: &[(&'static str, bool)],
    role: bool,
    beside: &[(&'static str, bool)],
    refused: &mut BTreeSet<&'static str>,
) {
    if drawn.is_empty() {
        return;
    }
    for (field, _) in ROLES_ANYWHERE {
        if drawn.iter().all(|(d, _)| *d != field) {
            refused.insert(field);
        }
    }
    refused.extend(drawn.iter().filter(|(_, bad)| *bad).map(|(field, _)| *field));
    if !role {
        refused.insert("roleArn");
    }
    refused.extend(beside.iter().filter(|(_, named)| *named).map(|(field, _)| *field));
}

/// A Roles Anywhere sign-in, when `drawn`, as the fields to set; adds to `refused` each field the loader must refuse.
/// A `clean` case names all three fields, each from its good values; any other case leaves each field out one time in
/// four. `unwanted` refuses every field drawn, for a destination that takes no Roles Anywhere sign-in. `role` is
/// whether a `roleArn` is set, and `beside` the fields beside it, each with whether it is set
/// (`refuse_roles_anywhere`).
pub(crate) fn draw_roles_anywhere(
    rng: &mut Rng,
    drawn: bool,
    clean: bool,
    unwanted: bool,
    role: bool,
    beside: &[(&'static str, bool)],
    refused: &mut BTreeSet<&'static str>,
) -> Vec<(&'static str, Value)> {
    let mut fields = Vec::new();
    if drawn {
        for (field, pool) in ROLES_ANYWHERE {
            if clean || !rng.chance(4) {
                let good: Vec<_> = pool.iter().filter(|(_, bad)| !clean || !bad).collect();
                let (json, bad) = rng.pick(&good);
                fields.push((field, parse(json), *bad || unwanted));
            }
        }
    }
    let bad: Vec<_> = fields.iter().map(|(field, _, bad)| (*field, *bad)).collect();
    refuse_roles_anywhere(&bad, role, beside, refused);
    fields.into_iter().map(|(field, value, _)| (field, value)).collect()
}

/// Text pasted from up to seven of `pieces`, the fuzzer's own cuts of what breaks its fields' parsers.
pub(crate) fn random_text(rng: &mut Rng, pieces: &[&str]) -> String {
    (0..rng.below(8)).map(|_| *rng.pick(pieces)).collect()
}

/// A value of any JSON type, to stand where a field expects another.
pub(crate) fn random_value(rng: &mut Rng, pieces: &[&str]) -> Value {
    match rng.below(9) {
        0 => Value::from(rng.next_u64() as i64),
        1 => Value::from(rng.next_u64()),
        2 => json!(f64::from(rng.below(1000) as u32) / 7.0),
        3 => Value::Bool(rng.chance(2)),
        4 => Value::Null,
        5 => json!([random_text(rng, pieces)]),
        6 => json!({ "secret": random_text(rng, pieces), "version": rng.next_u64() as i64 }),
        7 => json!({ (random_text(rng, pieces)): random_text(rng, pieces) }),
        _ => Value::from(random_text(rng, pieces)),
    }
}

/// A number at or past the edges of every bound: a count, a port, a byte count, a negative, or a size in words.
fn random_number(rng: &mut Rng, pieces: &[&str]) -> Value {
    match rng.below(8) {
        0 => Value::from(0),
        1 => Value::from(u64::MAX),
        2 => Value::from(rng.next_u64()),
        3 => Value::from(rng.below(300)),
        4 => Value::from(rng.below(70_000)),
        5 => Value::from(rng.next_u64() >> rng.below(64)),
        6 => Value::from(-(rng.below(100) as i64)),
        _ => Value::from(random_text(rng, pieces)),
    }
}

/// A field's value: one of its known values, or, one time in `density`, one of the field's type off the pool, and
/// now and then one of any type.
pub(crate) fn garbage_value(rng: &mut Rng, pieces: &[&str], pool: Pool, density: usize) -> Value {
    if !rng.chance(density) {
        return parse(rng.pick(pool).0);
    }
    if rng.chance(10) {
        return random_value(rng, pieces);
    }
    match parse(pool[0].0) {
        Value::String(_) => Value::from(random_text(rng, pieces)),
        Value::Object(_) => json!({ "secret": random_text(rng, pieces), "version": random_number(rng, pieces) }),
        _ => random_number(rng, pieces),
    }
}

/// One generated item, and what the loader must make of it.
pub(crate) trait Fuzzed {
    /// The section of the file the item is put in, and its id there.
    const SECTION: &'static str;
    const ID: &'static str;
    /// What a failure calls the item.
    const NOUN: &'static str;

    fn item(&self) -> &Value;

    /// The fields the loader must refuse. `None` for an item of random values, where only the loader's conduct is
    /// checked.
    fn refused(&self) -> Option<&BTreeSet<&'static str>>;

    /// What a worker is handed for the accepted item, held to the rules it was accepted under.
    fn built(&self, system: &LoadedSystem) -> Result<(), String>;
}

/// What the loader made of one bundle.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Verdict {
    /// Refused by its JSON shape, before any rule.
    Shape,
    Refused,
    Accepted,
}

/// What the loader made of one bundle, or why it is wrong.
fn check<C: Fuzzed>(case: &C, json: &str) -> Result<Verdict, String> {
    let file: FileConfig = match serde_json::from_str(json) {
        Ok(file) => file,
        // A value of the wrong type is refused by its shape. A known case has none.
        Err(_) if case.refused().is_none() => return Ok(Verdict::Shape),
        Err(e) => return Err(format!("a well-formed case did not parse: {e}")),
    };
    let (errors, loaded) = match validate(file, &DeclaredAt::new()) {
        Ok(system) => (Vec::new(), Some(system)),
        Err(LoadError::Validation(errors)) => (errors, None),
        Err(e) => return Err(format!("the loader refused the whole file: {e}")),
    };
    check_refusals::<C>(&errors)?;
    if let Some(expected) = case.refused() {
        let actual: BTreeSet<_> = errors.iter().filter_map(|e| e.field).collect();
        if &actual != expected {
            return Err(format!(
                "refused at {actual:?}, the rules refuse at {expected:?}; the loader said {:?}",
                messages(&errors)
            ));
        }
    }
    match loaded {
        Some(system) => {
            unchanged_by_every_step::<C>(case.item())?;
            case.built(&system).map(|()| Verdict::Accepted)
        }
        None => Ok(Verdict::Refused),
    }
}

/// Err when an upgrade step changes `item`: a step leaves a current item as it is, and an accepted item is current.
/// `shared/` names no version, so its items take every step each time they are read: a step that changed a current
/// item would change it on every read.
fn unchanged_by_every_step<C: Fuzzed>(item: &Value) -> Result<(), String> {
    let mut upgraded = [item.clone()];
    super::upgrade::array(&format!("{}.json", C::SECTION), 0, &mut upgraded);
    if &upgraded[0] != item {
        return Err(format!("the steps changed a current {} to {}", C::NOUN, upgraded[0]));
    }
    Ok(())
}

fn messages(errors: &[ValidationError]) -> Vec<String> {
    errors.iter().map(|e| format!("{:?}: {}", e.field, e.message)).collect()
}

/// The example bundle with the table destination `dest` in it and, when `routed`, a route delivering it a record
/// with every column the table fuzzers partition by.
pub(crate) fn table_bundle(dest: &Value, routed: bool) -> String {
    let mut file = parse(super::test_fixtures::example_json());
    file["destinations"].as_array_mut().unwrap().push(dest.clone());
    if routed {
        let body = r#"$.host = "h"; $.day = "d"; $.region = "r"; $.ts = now(); $.ts_day = "d"; $.id = 1; $.name = "n";
                      $.http.host = "h"; $.event.ts = now();"#;
        file["pipelines"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "table", "name": "table",
            "steps": [{"id": "columns", "type": "code", "body": body}]}));
        file["routes"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id": "table", "source": "kafka-main", "pipeline": "table",
            "deliver": [{"to": [dest["id"]]}]}));
    }
    file.to_string()
}

/// Whether `item` sets `key`. A null counts as leaving the field out.
pub(crate) fn sets(item: &Value, key: &str) -> bool {
    item.get(key).is_some_and(|v| !v.is_null())
}

/// Every refusal names the generated item and one of its fields: nothing else in the bundle is wrong.
fn check_refusals<C: Fuzzed>(errors: &[ValidationError]) -> Result<(), String> {
    for e in errors {
        let on_item = e
            .item
            .as_ref()
            .is_some_and(|i| i.section == C::SECTION && i.id == C::ID);
        if !on_item || e.field.is_none() {
            return Err(format!(
                "a refusal names no field of the {}: item {:?}, field {:?}: {}",
                C::NOUN,
                e.item,
                e.field,
                e.message
            ));
        }
    }
    Ok(())
}

/// Runs `generate` over the seeds, and fails naming each seed whose case the loader got wrong, with its item. Every
/// option and `expected` must be reached between the seeds: `reached` marks what one case and its verdict reach
/// besides the fields it was refused at, which are marked here.
pub(crate) fn run<C: Fuzzed>(
    seeds: Range<u64>,
    generate: impl Fn(&mut Rng) -> C,
    options: &[&str],
    expected: Vec<String>,
    bundle: impl Fn(&C) -> String,
    reached: impl Fn(&C, Verdict, &mut Coverage),
) {
    let mut coverage = Coverage::new(options.iter().map(|o| o.to_string()).chain(expected));
    crate::fuzz::run(seeds, |seed| {
        let case = generate(&mut Rng::seeded(seed));
        let json = bundle(&case);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(&case, &json)));
        let verdict = match outcome {
            Ok(Ok(verdict)) => verdict,
            Ok(Err(why)) => return Err(format!("{why}\n{}: {}", C::NOUN, case.item())),
            Err(_) => return Err(format!("the loader panicked\n{}: {}", C::NOUN, case.item())),
        };
        for field in case.refused().iter().flat_map(|r| r.iter()) {
            coverage.reach(format!("refused at {field}"));
        }
        reached(&case, verdict, &mut coverage);
        Ok(())
    });
    coverage.assert_complete();
}
