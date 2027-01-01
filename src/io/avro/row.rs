//! A row as an Avro record of its route's record type, written on transform from the batch (`format::row_value`),
//! for a Kafka destination that writes Avro. The schema is the one `schema_of` makes of the record, so a row is
//! written as the table in `io::avro` says. A value of another type than the record's is converted by the declared-type
//! table (`format::typed::encode_as`), as a Parquet column converts it.

use std::collections::BTreeMap;

use super::container::{put_bytes, put_long};
use crate::core::column::DataType;
use crate::format::json;
use crate::format::row_value::{LeafValue, Read, RowValue};
use crate::io::parquet::at;
use crate::plan::config::OtherKeys;

/// A route's record as an Avro schema: its text, as it is registered, and how a row is written with it.
#[derive(Debug)]
pub(crate) struct RowSchema {
    text: String,
    root: Node,
}

/// One type of the record, as Avro writes it.
#[derive(Debug)]
enum Node {
    /// A field that never holds a value: the schema's text leaves it out.
    Null,
    /// A bool, a long (an `i64`, a duration's microseconds or a datetime's microseconds since the epoch), a double, a
    /// string or bytes.
    Leaf(DataType),
    /// A variant, written as its string (`json::as_string`).
    Json,
    Array(Box<Node>),
    Record(BTreeMap<String, Node>),
    /// The record's other keys, as a JSON object.
    OtherKeys,
}

impl RowSchema {
    /// The record, its other keys written as `other_keys` says. Err where Avro cannot write the record: a name it does
    /// not allow, or a record Parquet's columns cannot hold.
    pub(crate) fn of(record: &DataType, other_keys: &OtherKeys) -> Result<RowSchema, String> {
        let written = crate::io::parquet::Schema::route(record)?.with_other_keys(other_keys)?;
        // Under `each` or `drop`, the schema's text leaves out a struct that writes nothing, so the row writes nothing
        // for it either.
        let record = &crate::io::parquet::without_empty_structs(record, other_keys);
        Ok(RowSchema {
            text: super::schema_of(written.named())?,
            root: node(record, other_keys),
        })
    }

    /// The schema's text, as it is registered.
    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    /// `row` in Avro's binary encoding. Err says which value the record's type cannot hold. A time in text with no
    /// year takes its year from `now`.
    pub(crate) fn write(&self, row: RowValue, now: i64) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        let Node::Record(fields) = &self.root else {
            unreachable!("`parquet::Schema::new` takes only a struct")
        };
        record(fields, row, "", now, &mut out)?;
        Ok(out)
    }
}

/// `ty` as Avro writes it, its other keys written as `other_keys` says.
fn node(ty: &DataType, other_keys: &OtherKeys) -> Node {
    match ty {
        // Parquet has no column for it (`parquet::columns`), so the schema's text has none.
        ty if !crate::io::parquet::holds_values(ty) => Node::Null,
        DataType::Variant => Node::Json,
        DataType::Array(item) => Node::Array(Box::new(node(item, other_keys))),
        DataType::Struct(fields, open) => {
            let mut fields: BTreeMap<_, _> = (fields.iter())
                .map(|(name, t)| (name.clone(), node(t, other_keys)))
                .collect();
            if let (true, OtherKeys::Column(column)) = (open, other_keys) {
                fields.insert(column.to_string(), Node::OtherKeys);
            }
            Node::Record(fields)
        }
        _ => Node::Leaf(ty.clone()),
    }
}

/// `value` as a field of `node`'s type: a union with `null`, except a field that is always null, which is written as nothing.
fn field(node: &Node, value: Option<RowValue>, path: &str, now: i64, out: &mut Vec<u8>) -> Result<(), String> {
    if matches!(node, Node::Null) {
        return Ok(());
    }
    // A JSON field of a value JSON cannot show, such as NaN, takes the null branch.
    match value.filter(|v| {
        if matches!(node, Node::Json) {
            v.shows_in_json()
        } else {
            !v.is_null()
        }
    }) {
        None => put_long(out, 0),
        Some(v) => {
            put_long(out, 1);
            put(node, v, path, now, out)?;
        }
    }
    Ok(())
}

fn record(
    fields: &BTreeMap<String, Node>,
    value: RowValue,
    path: &str,
    now: i64,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let members = value.members(path)?;
    let named = |key: &str| fields.get(key).is_some_and(|node| !matches!(node, Node::OtherKeys));
    for (name, node) in fields {
        if !matches!(node, Node::OtherKeys) {
            field(node, members.get(name), &at(path, name), now, out)?;
            continue;
        }
        match members.rest(named) {
            None => put_long(out, 0),
            Some(rest) => {
                put_long(out, 1);
                put_bytes(out, &rest);
            }
        }
    }
    Ok(())
}

fn put(node: &Node, value: RowValue, path: &str, now: i64, out: &mut Vec<u8>) -> Result<(), String> {
    match (node, value.read()) {
        (Node::Record(fields), _) => record(fields, value, path, now, out)?,
        (Node::Json, _) => {
            let mut text = Vec::new();
            value.write_json(&mut text);
            put_bytes(out, json::as_string(&text).as_bytes());
        }
        (Node::Array(item), Read::Array(items)) => {
            if !items.is_empty() {
                put_long(out, items.len() as i64);
                for (i, v) in items.into_iter().enumerate() {
                    field(item, Some(v), &format!("{path}[{i}]"), now, out)?;
                }
            }
            put_long(out, 0);
        }
        (Node::Leaf(ty), _) => match value.leaf(ty, path, now)? {
            LeafValue::Bool(b) => out.push(u8::from(b)),
            LeafValue::I64(n) | LeafValue::Duration(n) | LeafValue::DateTime(n) => put_long(out, n),
            LeafValue::F64(f) => out.extend_from_slice(&f.to_le_bytes()),
            LeafValue::Str(s) => put_bytes(out, s.as_bytes()),
            LeafValue::Bytes(b) => put_bytes(out, b),
        },
        (Node::Array(_), _) => return Err(value.refused(path, "array")),
        (Node::Null | Node::OtherKeys, _) => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value as Avro;

    use super::*;
    use crate::format::row_value::variant_of;

    /// `json` written as a row of `record`, read back with the schema's text.
    fn written(record: &DataType, json: &str) -> Result<Avro, String> {
        written_with(record, &OtherKeys::default(), json)
    }

    /// `json` written as a row of `record` with its other keys as `other_keys` says, read back with the schema's text.
    fn written_with(record: &DataType, other_keys: &OtherKeys, json: &str) -> Result<Avro, String> {
        let schema = RowSchema::of(record, other_keys)?;
        let variant = variant_of(json);
        let bytes = schema.write(RowValue::Variant(variant.get()), 0)?;
        let parsed = apache_avro::Schema::parse_str(schema.text()).unwrap();
        let reader = apache_avro::reader::datum::GenericDatumReader::builder(&parsed)
            .build()
            .unwrap();
        let mut rest = bytes.as_slice();
        let value = reader.read_value(&mut rest).unwrap();
        assert!(rest.is_empty(), "{} bytes the schema does not read", rest.len());
        Ok(value)
    }

    fn some(v: Avro) -> Avro {
        Avro::Union(1, Box::new(v))
    }

    fn none() -> Avro {
        Avro::Union(0, Box::new(Avro::Null))
    }

    fn record(fields: Vec<(&str, Avro)>) -> Avro {
        Avro::Record(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    fn of(fields: Vec<(&str, DataType)>, open: bool) -> DataType {
        DataType::Struct(fields.into_iter().map(|(k, t)| (k.to_string(), t)).collect(), open)
    }

    /// A variant is written as a string: a string as itself, and any other value as its JSON.
    #[test]
    fn a_variant_is_written_as_its_string() {
        let ty = of(vec![("s", DataType::Variant), ("o", DataType::Variant)], false);
        assert_eq!(
            written(&ty, r#"{"s":"us","o":{"k":"v"}}"#).unwrap(),
            record(vec![
                ("o", some(Avro::String(r#"{"k":"v"}"#.into()))),
                ("s", some(Avro::String("us".into()))),
            ])
        );
    }

    /// A NaN is written as a double, and a JSON field of it is null, because JSON cannot hold it.
    #[test]
    fn a_nan_is_a_double_and_null_in_json() {
        use crate::core::variant::{Encoded, begin_object, end, put_f64, put_key};
        let ty = of(vec![("f", DataType::F64), ("v", DataType::Variant)], false);
        let mut row = Vec::new();
        let open = begin_object(&mut row);
        for key in ["f", "v"] {
            put_key(&mut row, key);
            put_f64(&mut row, f64::NAN);
        }
        end(&mut row, open, 2);
        let schema = RowSchema::of(&ty, &OtherKeys::default()).unwrap();
        let bytes = schema.write(RowValue::Variant(Encoded::check(&row)), 0).unwrap();
        let parsed = apache_avro::Schema::parse_str(schema.text()).unwrap();
        let reader = apache_avro::reader::datum::GenericDatumReader::builder(&parsed)
            .build()
            .unwrap();
        let Avro::Record(fields) = reader.read_value(&mut bytes.as_slice()).unwrap() else {
            panic!("a record")
        };
        assert!(matches!(&fields[0].1, Avro::Union(1, f) if matches!(**f, Avro::Double(d) if d.is_nan())));
        assert_eq!(fields[1].1, none());
    }

    #[test]
    fn each_type_is_written_as_the_table_says() {
        let ty = of(
            vec![
                ("b", DataType::Bool),
                ("i", DataType::I64),
                ("f", DataType::F64),
                ("s", DataType::Str),
                ("t", DataType::DateTime),
                ("d", DataType::Duration),
                ("v", DataType::Variant),
                ("a", DataType::Array(Box::new(DataType::I64))),
                ("o", of(vec![("k", DataType::Str)], true)),
                ("gone", DataType::Str),
            ],
            false,
        );
        let json = r#"{"b":true,"i":3,"f":1.5,"s":"x","t":1767323045,"d":7,"v":{"x":[1,2]},"a":[1,null,2],
            "o":{"k":"y","extra":1}}"#;
        assert_eq!(
            written(&ty, json).unwrap(),
            record(vec![
                (
                    "a",
                    some(Avro::Array(vec![some(Avro::Long(1)), none(), some(Avro::Long(2))]))
                ),
                ("b", some(Avro::Boolean(true))),
                ("d", some(Avro::Long(7))),
                ("f", some(Avro::Double(1.5))),
                ("gone", none()),
                ("i", some(Avro::Long(3))),
                (
                    "o",
                    some(record(vec![
                        ("k", some(Avro::String("y".into()))),
                        ("rest", some(Avro::String(r#"{"extra":1}"#.into()))),
                    ])),
                ),
                ("s", some(Avro::String("x".into()))),
                ("t", some(Avro::TimestampMicros(1_767_323_045_000_000))),
                ("v", some(Avro::String(r#"{"x":[1,2]}"#.into()))),
            ])
        );
    }

    /// A value of another type is converted as a declared field converts it, and one that does not convert is refused
    /// with where it is and what it holds.
    #[test]
    fn a_value_of_another_type_is_converted_or_refused() {
        let ty = of(
            vec![("i", DataType::I64), ("who", of(vec![("name", DataType::Str)], false))],
            false,
        );
        assert_eq!(
            written(&ty, r#"{"i":"5"}"#).unwrap(),
            record(vec![("i", some(Avro::Long(5))), ("who", none())])
        );
        assert_eq!(
            written(&ty, r#"{"i":{"a":1}}"#).unwrap_err(),
            r#"i is {"a":1}, which does not convert to i64"#
        );
        assert_eq!(
            written(&ty, r#"{"who":5}"#).unwrap_err(),
            "who is 5, which does not convert to struct"
        );
    }

    #[test]
    fn a_name_avro_does_not_allow_is_refused() {
        let ty = of(vec![("a b", DataType::I64)], false);
        assert!(RowSchema::of(&ty, &OtherKeys::default()).unwrap_err().contains("`a b`"));
    }

    /// The type sorts its fields, the other keys' field included, so the schema and the bytes have that field where its
    /// name sorts.
    #[test]
    fn the_other_keys_field_is_where_its_name_sorts() {
        let ty = of(vec![("z", DataType::I64), ("a", DataType::I64)], true);
        assert_eq!(
            written(&ty, r#"{"z":3,"new":2,"a":1}"#).unwrap(),
            record(vec![
                ("a", some(Avro::Long(1))),
                ("rest", some(Avro::String(r#"{"new":2}"#.into()))),
                ("z", some(Avro::Long(3))),
            ])
        );
    }

    /// An open struct's other keys are written under the column the setting names, or not at all.
    #[test]
    fn other_keys_are_written_as_their_setting_says() {
        let ty = of(vec![("a", DataType::Str), ("o", of(vec![], true))], true);
        let json = r#"{"a":"b","x":{"y":"z"},"o":{"k":1}}"#;
        assert_eq!(
            written_with(&ty, &OtherKeys::Column("extra".into()), json).unwrap(),
            record(vec![
                ("a", some(Avro::String("b".into()))),
                ("extra", some(Avro::String(r#"{"x":{"y":"z"}}"#.into()))),
                (
                    "o",
                    some(record(vec![("extra", some(Avro::String(r#"{"k":1}"#.into())))]))
                ),
            ])
        );
        let named = of(vec![("a", DataType::Str), ("extra", DataType::Str)], true);
        assert_eq!(
            RowSchema::of(&named, &OtherKeys::Column("extra".into())).unwrap_err(),
            "extra is a field of an open struct, whose other keys the column extra holds"
        );
        // With the column named `rest`, the declared field `extra` does not share its name, so the record is written.
        RowSchema::of(&named, &OtherKeys::Column("rest".into())).unwrap();

        let ty = of(
            vec![("a", DataType::Str), ("o", of(vec![("k", DataType::I64)], true))],
            true,
        );
        assert_eq!(
            written_with(&ty, &OtherKeys::Drop, json).unwrap(),
            record(vec![
                ("a", some(Avro::String("b".into()))),
                ("o", some(record(vec![("k", some(Avro::Long(1)))]))),
            ])
        );
        let o = of(
            vec![("a", DataType::Str), ("o", of(vec![], true)), ("z", DataType::Str)],
            false,
        );
        assert_eq!(
            written_with(&o, &OtherKeys::Drop, r#"{"a":"b","o":{"q":1},"z":"y"}"#).unwrap(),
            record(vec![
                ("a", some(Avro::String("b".into()))),
                ("z", some(Avro::String("y".into()))),
            ]),
            "an open struct with no fields wrote something"
        );
    }

    /// Under `each`, an open struct no key has reached yet, and a list of them, never hold a value: the schema's text
    /// leaves them out, so they write nothing and the fields after them read back as written.
    #[test]
    fn under_each_a_struct_no_key_reached_writes_nothing() {
        let ty = of(
            vec![
                ("a", DataType::Str),
                ("o", of(vec![], true)),
                ("l", DataType::Array(Box::new(of(vec![], true)))),
                ("z", DataType::Str),
            ],
            false,
        );
        assert_eq!(
            written_with(&ty, &OtherKeys::Each, r#"{"a":"b","l":[{},null],"z":"y"}"#).unwrap(),
            record(vec![
                ("a", some(Avro::String("b".into()))),
                ("z", some(Avro::String("y".into()))),
            ])
        );
    }

    /// Without its other keys, an open struct whose fields never hold a value writes nothing, so the fields after it
    /// read back as written.
    #[test]
    fn without_its_other_keys_an_open_struct_of_fields_that_never_hold_a_value_writes_nothing() {
        let o = of(
            vec![("x", DataType::Null), ("p", of(vec![("y", DataType::Null)], true))],
            true,
        );
        let ty = of(vec![("a", DataType::Str), ("o", o), ("z", DataType::Str)], false);
        for other_keys in [OtherKeys::Drop, OtherKeys::Each] {
            assert_eq!(
                written_with(&ty, &other_keys, r#"{"a":"b","o":{"q":1},"z":"y"}"#).unwrap(),
                record(vec![
                    ("a", some(Avro::String("b".into()))),
                    ("z", some(Avro::String("y".into()))),
                ]),
                "{other_keys:?}"
            );
        }
    }
}
