//! A record type (`plan::dictionary`) as an Elasticsearch mapping: the body of `PUT /<index>`, and the `template`
//! of an index template. A schema field may say how it maps (`schema::Field::elasticsearch`), and what it says is laid
//! over the mapping its type would have.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

use crate::core::column::DataType;

/// How long a text's keyword is indexed up to: a longer value is kept but not indexed. ECS sets the same on every
/// keyword, and anything up to 8191 keeps Elasticsearch from refusing a document past 32766 bytes.
pub(crate) const IGNORE_ABOVE: u64 = 1024;

/// What a field says of its own mapping, by its keys from the record's root.
pub type Mapped<'a> = HashMap<Vec<String>, &'a Map<String, Value>>;

/// `{"mappings": {"properties": ...}}` for a record of type `record`. Each field takes its mapping from `mapped`,
/// unless its type has a mapping of its own and cannot be indexed as that mapping, and then takes the type's own. A
/// field whose type has no mapping of its own and that `mapped` does not name is left out, for Elasticsearch to map
/// from the first document that carries it.
pub fn mapping(record: &DataType, mapped: &Mapped) -> Value {
    let properties = field(record, &mut Vec::new(), mapped);
    json!({ "mappings": properties.unwrap_or_else(|| json!({ "properties": {} })) })
}

/// The Elasticsearch types a field of type `ty` may map to: first the one it maps to of itself, where it has one.
pub(crate) fn types_for(ty: &DataType) -> &'static [&'static str] {
    match ty {
        DataType::Str => &[
            "keyword",
            "constant_keyword",
            "wildcard",
            "text",
            "match_only_text",
            "ip",
            "version",
            "date",
        ],
        // Integer microseconds, which as a date would read as a time a thousand times too late.
        DataType::Duration => &["long", "integer", "short", "byte", "unsigned_long"],
        DataType::I64 => &[
            "long",
            "integer",
            "short",
            "byte",
            "unsigned_long",
            "double",
            "float",
            "half_float",
            "scaled_float",
            "date",
        ],
        DataType::F64 => &["double", "float", "half_float", "scaled_float"],
        DataType::Bool => &["boolean"],
        DataType::DateTime => &["date", "date_nanos"],
        DataType::Bytes => &["binary"],
        DataType::Struct(..) => &["object", "nested", "flattened", "geo_point"],
        DataType::Array(element) => types_for(element),
        DataType::Variant => &[
            "keyword",
            "text",
            "wildcard",
            "long",
            "double",
            "boolean",
            "date",
            "object",
            "flattened",
            "binary",
        ],
        DataType::Null => &[],
    }
}

/// Why a field of type `ty` cannot map as `said` says, where it cannot: a mapping names its `type`, one a value of
/// `ty` can be indexed as. Its other parameters are Elasticsearch's to check.
pub(crate) fn refusal(ty: &DataType, said: &Map<String, Value>) -> Option<String> {
    let allowed = types_for(ty);
    match said.get("type").and_then(Value::as_str) {
        None => Some("an Elasticsearch mapping names its `type`".to_string()),
        Some(name) if allowed.contains(&name) => None,
        Some(name) => Some(format!(
            "Elasticsearch's `{name}` cannot hold {}; it takes {}",
            ty.spell(),
            allowed.join(", ")
        )),
    }
}

/// The mapping of the field at `keys`, of type `ty`, where it has one: what it says over its type's own.
fn field(ty: &DataType, keys: &mut Vec<String>, mapped: &Mapped) -> Option<Value> {
    let own = typed(ty, keys, mapped);
    // A mapping the field's type cannot be indexed as gives way to the type's own. A type with no mapping of its own
    // takes the mapping `mapped` gives.
    let Some(said) = (mapped.get(keys.as_slice())).filter(|said| own.is_none() || refusal(ty, said).is_none()) else {
        return own;
    };
    let says = said.get("type").and_then(Value::as_str);
    let mut out = match own {
        Some(Value::Object(own)) => {
            // An object's own mapping names no type.
            let same = says == Some(own.get("type").and_then(Value::as_str).unwrap_or("object"));
            // The same type keeps what its own mapping set, `ignore_above` or an object's properties; another keeps
            // only an object's properties, where it still has them.
            own.into_iter()
                .filter(|(k, _)| same || (k == "properties" && matches!(says, Some("object" | "nested"))))
                .collect()
        }
        _ => Map::new(),
    };
    out.extend(said.iter().map(|(k, v)| (k.clone(), v.clone())));
    Some(Value::Object(out))
}

/// The mapping a field of type `ty` has of its own.
fn typed(ty: &DataType, keys: &mut Vec<String>, mapped: &Mapped) -> Option<Value> {
    let name = match ty {
        DataType::Bool => "boolean",
        // A duration is written as integer microseconds.
        DataType::I64 | DataType::Duration => "long",
        DataType::F64 => "double",
        // Milliseconds: Elasticsearch's date_nanos would keep the microseconds, but refuses any date before 1970.
        DataType::DateTime => "date",
        DataType::Str => return Some(json!({ "type": "keyword", "ignore_above": IGNORE_ABOVE })),
        // Elasticsearch's own base64 field, which is how a document carries bytes.
        DataType::Bytes => "binary",
        // Elasticsearch has no array type: a field holds one value or many of one mapping.
        DataType::Array(element) => return typed(element, keys, mapped),
        DataType::Struct(fields, _) => {
            let mut properties = Map::new();
            for (key, t) in fields {
                keys.push(key.clone());
                if let Some(m) = field(t, keys, mapped) {
                    properties.insert(key.clone(), m);
                }
                keys.pop();
            }
            return Some(json!({ "properties": properties }));
        }
        DataType::Null | DataType::Variant => return None,
    };
    Some(json!({ "type": name }))
}

/// What each field maps to, by its key: an Elasticsearch mapping's `properties`.
pub type Properties = Map<String, Value>;

/// The `properties` of a data stream whose documents are records of type `record`, each field an object of its own
/// where its key has dots, as Elasticsearch keeps it. `Err` says why no data stream could take the record: it needs a
/// time in `@timestamp`.
pub fn data_stream(record: &DataType, mapped: &Mapped) -> Result<Properties, String> {
    let DataType::Struct(fields, open) = record else {
        return Ok(Properties::new());
    };
    let timestamp = fields.iter().find(|(key, _)| key == TIMESTAMP).map(|(_, ty)| ty);
    let holds_time = |ty: &DataType| types_for(ty).contains(&"date");
    if !timestamp.map_or(*open, holds_time) {
        return Err(format!(
            "a data stream needs a time in `{TIMESTAMP}`, and a pipeline that writes to this destination gives none"
        ));
    }
    let mut properties = nested(&properties_of(&mapping(record, mapped)));
    let is_time = |m: &Value| matches!(type_of(m), "date" | "date_nanos");
    if !properties.get(TIMESTAMP).is_some_and(is_time) {
        properties.insert(TIMESTAMP.into(), json!({ "type": "date" }));
    }
    Ok(properties)
}

/// The field that every document of a data stream carries its time in.
const TIMESTAMP: &str = "@timestamp";

/// The `properties` of `body`, which has a mapping under `mappings`.
pub(crate) fn properties_of(body: &Value) -> Properties {
    (body["mappings"]["properties"].as_object())
        .cloned()
        .unwrap_or_default()
}

/// The type `mapping` gives its field. An object's mapping may name none.
fn type_of(mapping: &Value) -> &str {
    mapping["type"].as_str().unwrap_or("object")
}

/// `properties` with each key that has dots as the objects it names. A key with an empty part names no field
/// Elasticsearch takes, and is left out.
fn nested(properties: &Properties) -> Properties {
    let mut out = Properties::new();
    for (key, mapping) in properties {
        if key.split('.').any(|part| part.trim().is_empty()) {
            continue;
        }
        let mut mapping = mapping.clone();
        if let Some(Value::Object(under)) = mapping.get_mut("properties") {
            *under = nested(under);
        }
        let mut parts = key.rsplit('.');
        let last = parts.next().unwrap_or(key);
        let field = parts.fold(Properties::from_iter([(last.to_string(), mapping)]), |under, part| {
            Properties::from_iter([(part.to_string(), json!({ "properties": under }))])
        });
        add_missing(&mut out, &field);
    }
    out
}

/// Adds to `held` each field of `wanted` it lacks, and returns those added, each under the objects that contain it. A
/// field `held` has keeps its mapping.
pub(crate) fn add_missing(held: &mut Properties, wanted: &Properties) -> Properties {
    let mut added = Properties::new();
    for (key, mapping) in wanted {
        let Some(has) = held.get_mut(key) else {
            held.insert(key.clone(), mapping.clone());
            added.insert(key.clone(), mapping.clone());
            continue;
        };
        if type_of(has) == type_of(mapping)
            && let (Some(Value::Object(has)), Some(wanted)) =
                (has.get_mut("properties"), mapping["properties"].as_object())
        {
            let under = add_missing(has, wanted);
            if !under.is_empty() {
                let mut object = mapping.clone();
                object["properties"] = Value::Object(under);
                added.insert(key.clone(), object);
            }
        }
    }
    added
}

/// The fields of `held` that `wanted` names too.
pub(crate) fn shared(held: &Properties, wanted: &Properties) -> Properties {
    let both = held.iter().filter_map(|(key, has)| {
        let mut has = has.clone();
        if let (Some(Value::Object(under)), Some(wanted)) =
            (has.get_mut("properties"), wanted.get(key)?["properties"].as_object())
        {
            *under = shared(under, wanted);
        }
        Some((key.clone(), has))
    });
    both.collect()
}

/// A field that one mapping types otherwise than another.
#[derive(Debug, PartialEq)]
pub(crate) struct Differs {
    /// Its keys from the root, joined by dots.
    pub field: String,
    pub held: String,
    pub wanted: String,
}

/// Each field that `held` maps to another type than `wanted` does.
pub(crate) fn differing(held: &Properties, wanted: &Properties) -> Vec<Differs> {
    let mut out = Vec::new();
    for (key, mapping) in wanted {
        let Some(has) = held.get(key) else { continue };
        if type_of(has) != type_of(mapping) {
            out.push(Differs {
                field: key.clone(),
                held: type_of(has).to_string(),
                wanted: type_of(mapping).to_string(),
            });
        } else if let (Some(has), Some(wanted)) = (has["properties"].as_object(), mapping["properties"].as_object()) {
            out.extend(differing(has, wanted).into_iter().map(|under| Differs {
                field: format!("{key}.{}", under.field),
                ..under
            }));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(k, t)| (k.to_string(), t.clone())).collect(), open)
    }

    #[test]
    fn every_type_maps_as_the_plan_decided() {
        let record = st(
            &[
                ("@timestamp", DataType::DateTime),
                ("status", DataType::I64),
                ("took", DataType::F64),
                ("ok", DataType::Bool),
                ("wait", DataType::Duration),
                ("url", st(&[("path", DataType::Str), ("query", DataType::Str)], false)),
                ("tags", DataType::Array(Box::new(DataType::Str))),
                ("hits", DataType::Array(Box::new(st(&[("id", DataType::Str)], false)))),
                ("raw", DataType::Bytes),
                ("attrs", DataType::Variant),
                ("never", DataType::Null),
                ("a.b", DataType::Str),
            ],
            true,
        );
        let keyword = json!({ "type": "keyword", "ignore_above": IGNORE_ABOVE });
        let want = json!({ "mappings": { "properties": {
            "@timestamp": { "type": "date" },
            "status": { "type": "long" },
            "took": { "type": "double" },
            "ok": { "type": "boolean" },
            "wait": { "type": "long" },
            "url": { "properties": { "path": keyword, "query": keyword } },
            "tags": keyword,
            "hits": { "properties": { "id": keyword } },
            "raw": { "type": "binary" },
            "a.b": keyword,
        } } });
        assert_eq!(mapping(&record, &Mapped::new()), want);
    }

    #[test]
    fn what_a_field_says_is_laid_over_its_own_mapping() {
        let record = st(
            &[
                ("url", st(&[("full", DataType::Str), ("path", DataType::Str)], false)),
                ("hits", DataType::Array(Box::new(st(&[("id", DataType::Str)], false)))),
                ("labels", st(&[("team", DataType::Str)], true)),
                ("attrs", DataType::Variant),
                ("price", DataType::F64),
            ],
            true,
        );
        let said = |v: Value| v.as_object().unwrap().clone();
        let (wildcard, longer, nested, flattened, any, scaled) = (
            said(json!({ "type": "wildcard" })),
            said(json!({ "type": "keyword", "ignore_above": 4096 })),
            said(json!({ "type": "nested" })),
            said(json!({ "type": "flattened" })),
            said(json!({ "type": "flattened" })),
            said(json!({ "type": "scaled_float", "scaling_factor": 100 })),
        );
        let keys = |path: &str| path.split('.').map(str::to_string).collect::<Vec<_>>();
        let mapped: Mapped = [
            (keys("url.full"), &wildcard),
            (keys("url.path"), &longer),
            (keys("hits"), &nested),
            (keys("labels"), &flattened),
            (keys("attrs"), &any),
            (keys("price"), &scaled),
        ]
        .into_iter()
        .collect();
        let want = json!({ "mappings": { "properties": {
            "url": { "properties": {
                "full": { "type": "wildcard" },
                "path": { "type": "keyword", "ignore_above": 4096 },
            } },
            "hits": { "type": "nested", "properties": { "id": { "type": "keyword", "ignore_above": IGNORE_ABOVE } } },
            "labels": { "type": "flattened" },
            "attrs": { "type": "flattened" },
            "price": { "type": "scaled_float", "scaling_factor": 100 },
        } } });
        assert_eq!(mapping(&record, &mapped), want);
    }

    /// A mapping the field's type cannot be indexed as gives way to the type's own, and a field whose type only the
    /// row knows takes the mapping `mapped` gives it.
    #[test]
    fn a_mapping_the_type_cannot_hold_gives_way_to_the_types_own() {
        let record = st(&[("status", DataType::I64), ("message", DataType::Variant)], true);
        let (ip, text) = (json!({ "type": "ip" }), json!({ "type": "match_only_text" }));
        let keys = |key: &str| vec![key.to_string()];
        let mapped: Mapped = [
            (keys("status"), ip.as_object().unwrap()),
            (keys("message"), text.as_object().unwrap()),
        ]
        .into_iter()
        .collect();
        let want = json!({ "mappings": { "properties": {
            "status": { "type": "long" },
            "message": { "type": "match_only_text" },
        } } });
        assert_eq!(mapping(&record, &mapped), want);
    }

    /// The GUI's Elasticsearch view (`gui-frontend/src/schemas.ts`, `elasticsearchTypes`) carries a hand-written copy
    /// of `types_for`; this keeps its lists equal to these, in order, since the first is the default it names.
    #[test]
    fn the_gui_offers_the_types_each_field_can_hold() {
        let source = include_str!("../../gui-frontend/src/schemas.ts");
        let body = &source[source
            .find("export function elasticsearchTypes")
            .expect("elasticsearchTypes")..];
        // It ends at the first line that starts by closing a brace.
        let end = regex::Regex::new(r"(?m)^\}").unwrap().find(body).expect("its end");
        let body = &body[..end.start()];
        let listed = |pattern: &str| {
            let re = regex::Regex::new(&format!(r"{pattern}\s*return \[([^\]]*)\]")).unwrap();
            let names = re.captures(body).unwrap_or_else(|| panic!("no list after {pattern}"))[1].to_string();
            let quoted = regex::Regex::new(r"'([a-z_]+)'").unwrap();
            quoted
                .captures_iter(&names)
                .map(|c| c[1].to_string())
                .collect::<Vec<_>>()
        };
        let any_struct = DataType::Struct(Vec::new(), true);
        assert_eq!(
            listed(r"startsWith\('\{'\)\)"),
            types_for(&any_struct),
            "a struct's types differ"
        );
        for ty in [
            DataType::Str,
            DataType::I64,
            DataType::Duration,
            DataType::F64,
            DataType::Bool,
            DataType::DateTime,
            DataType::Bytes,
            DataType::Variant,
        ] {
            assert_eq!(listed(&format!("case '{ty}':")), types_for(&ty), "{ty}'s types differ");
        }
    }

    #[test]
    fn a_mapping_names_a_type_its_field_can_hold() {
        let said = |v: Value| v.as_object().unwrap().clone();
        assert_eq!(refusal(&DataType::Str, &said(json!({ "type": "ip" }))), None);
        assert_eq!(refusal(&DataType::I64, &said(json!({ "type": "date" }))), None);
        assert!(refusal(&DataType::Duration, &said(json!({ "type": "date" }))).is_some());
        assert_eq!(
            refusal(
                &DataType::Array(Box::new(DataType::Str)),
                &said(json!({ "type": "wildcard" }))
            ),
            None
        );
        assert_eq!(
            refusal(&DataType::Str, &said(json!({ "type": "long" }))).unwrap(),
            "Elasticsearch's `long` cannot hold str; it takes keyword, constant_keyword, wildcard, text, \
             match_only_text, ip, version, date"
        );
        assert_eq!(
            refusal(&DataType::Bool, &said(json!({ "index": false }))).unwrap(),
            "an Elasticsearch mapping names its `type`"
        );
    }

    fn properties(v: Value) -> Properties {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn a_data_stream_maps_a_dotted_key_as_objects_and_its_time_as_a_date() {
        let record = st(
            &[
                ("@timestamp", DataType::Str),
                ("source.ip", DataType::Str),
                ("source", st(&[("port", DataType::I64)], false)),
                ("bad..key", DataType::Str),
            ],
            false,
        );
        let ip = properties(json!({ "type": "ip" }));
        let mapped = Mapped::from([(vec!["source.ip".to_string()], &ip)]);
        assert_eq!(
            Value::Object(data_stream(&record, &mapped).unwrap()),
            json!({
                "@timestamp": { "type": "date" },
                "source": { "properties": { "ip": { "type": "ip" }, "port": { "type": "long" } } },
            })
        );
    }

    #[test]
    fn a_data_stream_needs_a_time() {
        let of = |fields: &[(&str, DataType)], open| data_stream(&st(fields, open), &Mapped::new());
        assert!(of(&[("a", DataType::Str)], false).unwrap_err().contains("`@timestamp`"));
        assert!(of(&[("@timestamp", DataType::Bool)], true).is_err(), "no time");
        assert!(
            of(&[("a", DataType::Str)], true).is_ok(),
            "an open record may carry one"
        );
        assert!(of(&[("@timestamp", DataType::DateTime)], false).is_ok());
    }

    #[test]
    fn a_field_is_added_under_its_objects_and_one_that_has_a_type_keeps_it() {
        let mut held = properties(json!({
            "status": { "type": "long" },
            "user": { "properties": { "id": { "type": "keyword" } } },
        }));
        let wanted = properties(json!({
            "status": { "type": "keyword" },
            "user": { "properties": { "id": { "type": "long" }, "name": { "type": "text" } } },
            "host": { "type": "keyword" },
        }));
        assert_eq!(
            Value::Object(add_missing(&mut held, &wanted)),
            json!({ "user": { "properties": { "name": { "type": "text" } } }, "host": { "type": "keyword" } })
        );
        assert_eq!(
            Value::Object(held.clone()),
            json!({
                "status": { "type": "long" },
                "user": { "properties": { "id": { "type": "keyword" }, "name": { "type": "text" } } },
                "host": { "type": "keyword" },
            })
        );
        assert!(add_missing(&mut held, &wanted).is_empty(), "nothing is added twice");

        let differs = |field: &str, held: &str, wanted: &str| Differs {
            field: field.into(),
            held: held.into(),
            wanted: wanted.into(),
        };
        assert_eq!(
            differing(&held, &wanted),
            [
                differs("status", "long", "keyword"),
                differs("user.id", "keyword", "long")
            ]
        );
    }

    #[test]
    fn the_fields_two_mappings_share_keep_the_types_of_the_first() {
        let held = properties(json!({
            "status": { "type": "long" },
            "user": { "properties": { "id": { "type": "keyword" }, "other": { "type": "keyword" } } },
            "other": { "type": "keyword" },
        }));
        let wanted = properties(json!({
            "status": { "type": "keyword" },
            "user": { "properties": { "id": { "type": "long" } } },
        }));
        assert_eq!(
            Value::Object(shared(&held, &wanted)),
            json!({ "status": { "type": "long" }, "user": { "properties": { "id": { "type": "keyword" } } } })
        );
    }
}
