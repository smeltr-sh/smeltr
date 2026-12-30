//! The data dictionary: the record a pipeline writes, as one `DataType`. The compiler knows every field's type but
//! the ones only a row knows -- a variant, an open object's unclaimed fields -- and a sample's output can fill those
//! in. Each system that wants a schema renders this type its own way (`io::elastic_mapping`).

use crate::core::column::DataType;
use crate::core::id::{FunctionId, Slots};
use crate::plan::compile::Plan;
use crate::plan::fields::SourceMeta;
use crate::plan::tree::{self, Node, Object, Place};

/// The record `plan` writes: every field the serializer writes, so the engine's own `__` fields are left out and
/// `tag_field` is in, since any row may carry it. An object is open where it holds unclaimed fields.
pub fn record_type(plan: &Plan, tag_field: &str) -> DataType {
    let root = plan.tree.without_internal();
    let layout = plan.delivery_layout();
    // A row with an exception not ignored holds the tag there, and any other row what the pipeline left, so the field
    // takes either.
    let tag = tree::nested(tree::segments(tag_field), crate::plan::output::tag_type(), false);
    meet(object_type(&root, &layout), &tag)
}

/// The record `meta`'s source gives, as one type: what a record no pipeline ran on is written as. An object is open
/// where the source keeps its unclaimed fields.
pub fn source_record_type(meta: &SourceMeta) -> DataType {
    let mut root = Object::default();
    let mut layout = Slots::new();
    for (entry, ty) in meta.record().iter() {
        let slot = layout.push(ty.clone());
        match entry.place() {
            Place::Leaf(name) => {
                root.put(&name, Node::Leaf(slot));
            }
            Place::Unclaimed(name) => {
                if root.object(&name).is_none() {
                    root.put(&name, Node::Object(Object::default()));
                }
                root.object_mut(&name).expect("put above").unclaimed = Some(slot);
            }
        }
    }
    object_type(&root, &layout)
}

fn object_type(o: &Object, layout: &Slots<DataType>) -> DataType {
    let fields = o.fields.iter().map(|(key, node)| {
        let ty = match node {
            Node::Leaf(slot) => layout[*slot].clone(),
            Node::Object(o) => object_type(o, layout),
        };
        (key.clone(), ty)
    });
    DataType::Struct(fields.collect(), o.unclaimed.is_some())
}

/// The step that wrote the field at `keys` of what `plan` writes: the one that bound its leaf, or the unclaimed
/// fields of the object holding it, or the last to copy a value there (`Plan::aliases`). `None` where the source gave
/// it.
pub(crate) fn writer(plan: &Plan, keys: &[String]) -> Option<FunctionId> {
    let mut at = &plan.tree;
    let mut name = String::new();
    let mut slot = None;
    for key in keys {
        match at.fields.get(key) {
            Some(tree::Node::Object(o)) => at = o,
            Some(tree::Node::Leaf(s)) => {
                tree::push_key(&mut name, key);
                slot = Some(*s);
                break;
            }
            None => {
                slot = at.unclaimed;
                break;
            }
        }
        tree::push_key(&mut name, key);
    }
    let slot = slot?;
    let copied = plan
        .aliases
        .iter()
        .rev()
        .find(|(s, place, ..)| *s == slot && place.name() == name);
    if let Some((.., f)) = copied {
        return Some(*f);
    }
    match plan.provenance.get(slot)?.origin {
        crate::plan::resolve::Origin::Function(f) => Some(f),
        _ => None,
    }
}

/// `record` with what the sample's output `rows` show, where only a row knows the type: a variant or a null takes
/// the type its values share, and an open object gains the keys it does not name. Values whose kinds disagree stay
/// a variant. A string is a string: nothing is read as a date.
pub fn with_sample<'a>(record: &DataType, rows: impl IntoIterator<Item = &'a serde_json::Value>) -> DataType {
    let mut seen = rows
        .into_iter()
        .fold(DataType::Null, |acc, row| meet(acc, &json_type(row)));
    if let DataType::Struct(fields, _) = &mut seen {
        fields.retain(|(key, _)| !tree::is_internal(key));
    }
    filled(record, &seen)
}

fn json_type(v: &serde_json::Value) -> DataType {
    use serde_json::Value;
    match v {
        Value::Null => DataType::Null,
        Value::Bool(_) => DataType::Bool,
        Value::Number(n) if n.is_i64() => DataType::I64,
        Value::Number(_) => DataType::F64,
        Value::String(_) => DataType::Str,
        Value::Array(items) => DataType::Array(Box::new(
            items.iter().fold(DataType::Null, |acc, e| meet(acc, &json_type(e))),
        )),
        Value::Object(fields) => {
            DataType::Struct(fields.iter().map(|(k, v)| (k.clone(), json_type(v))).collect(), false)
        }
    }
}

/// Where two types meet as the type of a value that is either: `DataType::unify`, except that a disagreement is a
/// variant at that field alone, so one field's mixed kinds do not take its object's other fields with it.
pub(crate) fn meet(a: DataType, b: &DataType) -> DataType {
    match (a, b) {
        (DataType::Struct(mut fa, oa), DataType::Struct(fb, ob)) => {
            for (key, y) in fb {
                match fa.iter_mut().find(|(k, _)| k == key) {
                    Some((_, x)) => *x = meet(std::mem::replace(x, DataType::Null), y),
                    None => fa.push((key.clone(), y.clone())),
                }
            }
            DataType::Struct(fa, oa || *ob)
        }
        (DataType::Array(x), DataType::Array(y)) => DataType::Array(Box::new(meet(*x, y))),
        (a, b) => a.unify(b),
    }
}

fn filled(ty: &DataType, seen: &DataType) -> DataType {
    match (ty, seen) {
        (DataType::Variant | DataType::Null, _) => seen.clone(),
        (DataType::Array(t), DataType::Array(s)) => DataType::Array(Box::new(filled(t, s))),
        (DataType::Struct(fields, open), DataType::Struct(seen_fields, _)) => {
            let find = |key: &str| seen_fields.iter().find(|(k, _)| k == key).map(|(_, t)| t);
            let mut out: Vec<(String, DataType)> = fields
                .iter()
                .map(|(key, t)| (key.clone(), find(key).map_or_else(|| t.clone(), |s| filled(t, s))))
                .collect();
            if *open {
                let unnamed = seen_fields.iter().filter(|(k, _)| !fields.iter().any(|(n, _)| n == k));
                out.extend(unnamed.cloned());
            }
            DataType::Struct(out, *open)
        }
        _ => ty.clone(),
    }
}

/// Each leaf of `record` by its name, with its type spelled, in name order: an object's fields, then, where it is
/// open, its unclaimed fields as `name.*`, a variant.
pub(crate) fn fields(record: &DataType) -> Vec<(String, String)> {
    let mut out = Vec::new();
    leaves(record, &mut String::new(), &mut out);
    out
}

/// Whether `ty` has the field at `path`, its keys dotted. A list's elements have the list's path. An open object may
/// hold any field.
pub(crate) fn has_field(ty: &DataType, path: &str) -> bool {
    match ty {
        DataType::Array(element) => has_field(element, path),
        DataType::Struct(fields, open) => {
            let under = |(key, t): &(String, DataType)| match path.strip_prefix(key.as_str()) {
                Some("") => true,
                Some(rest) => rest.strip_prefix('.').is_some_and(|rest| has_field(t, rest)),
                None => false,
            };
            *open || fields.iter().any(under)
        }
        _ => false,
    }
}

fn leaves(ty: &DataType, path: &mut String, out: &mut Vec<(String, String)>) {
    let DataType::Struct(fields, open) = ty else {
        out.push((path.clone(), ty.spell()));
        return;
    };
    let at = path.len();
    for (key, t) in fields {
        tree::push_key(path, key);
        leaves(t, path, out);
        path.truncate(at);
    }
    if *open {
        tree::push_key(path, "*");
        out.push((path.clone(), DataType::Variant.spell()));
        path.truncate(at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn st(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(k, t)| (k.to_string(), t.clone())).collect(), open)
    }

    /// A source's record type: `{_raw: str}` for text payloads, otherwise its declared fields, where a dotted name
    /// such as `user.name` makes `user` an object. An object is open where the source keeps the keys no field claims.
    #[test]
    fn a_source_s_record_type_is_what_it_gives_its_records() {
        assert_eq!(
            source_record_type(&SourceMeta::KAFKA),
            st(&[("_raw", DataType::Str)], false)
        );
        let declared = vec![
            ("id".to_string(), DataType::I64),
            ("user.name".to_string(), DataType::Str),
        ];
        let user = st(&[("name", DataType::Str)], false);
        assert_eq!(
            source_record_type(&SourceMeta::KAFKA.declaring(declared.clone()).unwrap()),
            st(&[("id", DataType::I64), ("user", user.clone())], false)
        );
        assert_eq!(
            source_record_type(&SourceMeta::KAFKA.decoding_avro(declared).unwrap()),
            st(&[("id", DataType::I64), ("user", user)], true)
        );
    }

    #[test]
    fn the_sample_fills_only_what_a_row_knows() {
        let record = st(&[("a", DataType::I64), ("v", DataType::Variant)], true);
        let rows = [
            json!({"a": 1, "v": 1, "x": "s", "mix": 1, "o": {"n": 1}}),
            json!({"a": 2, "v": 2.5, "x": "t", "mix": "one", "o": {"n": 2, "m": true}}),
        ];
        let want = st(
            &[
                ("a", DataType::I64),
                ("v", DataType::F64),
                ("mix", DataType::Variant),
                ("o", st(&[("n", DataType::I64), ("m", DataType::Bool)], false)),
                ("x", DataType::Str),
            ],
            true,
        );
        assert_eq!(with_sample(&record, &rows), want);
    }

    #[test]
    fn a_closed_object_gains_no_keys_from_the_sample() {
        let record = st(&[("a", DataType::Str)], false);
        assert_eq!(with_sample(&record, &[json!({"a": "s", "b": 1})]), record);
    }

    #[test]
    fn internal_fields_of_the_sample_are_left_out() {
        let record = st(&[], true);
        assert_eq!(with_sample(&record, &[json!({"__live": true})]), record);
    }

    #[test]
    fn fields_name_every_leaf_and_the_unclaimed() {
        let record = st(
            &[
                ("a.b", DataType::Str),
                ("url", st(&[("path", DataType::Str)], true)),
                ("tags", DataType::Array(Box::new(DataType::Str))),
            ],
            false,
        );
        assert_eq!(
            fields(&record),
            vec![
                (r#"["a.b"]"#.to_string(), "str".to_string()),
                ("url.path".to_string(), "str".to_string()),
                ("url.*".to_string(), "variant".to_string()),
                ("tags".to_string(), "array<str>".to_string()),
            ]
        );
    }

    #[test]
    fn a_field_was_written_by_the_step_that_bound_spread_or_copied_it() {
        use crate::plan::config::{FunctionConfig, FunctionKind, PipelineConfig, Step};
        let code = |id, body: &str| Step::Function(FunctionConfig::new(id, FunctionKind::Code { body: body.into() }));
        let p = PipelineConfig {
            id: 0,
            name: "p".into(),
            body: vec![
                code(FunctionId::new(0), "Object.assign($, json(_raw));"),
                code(FunctionId::new(1), "x = 1;"),
                code(FunctionId::new(2), "y = x; $[\"@t\"] = _raw;"),
            ],
            step_ids: Default::default(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces: Vec::new(),
        };
        let plan = crate::plan::compile::compile(&p, &crate::plan::fields::SourceMeta::NONE).unwrap();
        let keys = |k: &[&str]| k.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        assert_eq!(writer(&plan, &keys(&["@timestamp"])), Some(FunctionId::new(0)));
        assert_eq!(writer(&plan, &keys(&["x"])), Some(FunctionId::new(1)));
        // A copy shares its value's slot, and is the copying step's.
        assert_eq!(writer(&plan, &keys(&["y"])), Some(FunctionId::new(2)));
        assert_eq!(writer(&plan, &keys(&["@t"])), Some(FunctionId::new(2)));
        // The data may hold a `_raw`, which the merge writes over the source's.
        assert_eq!(writer(&plan, &keys(&["_raw"])), Some(FunctionId::new(0)));
    }
}
