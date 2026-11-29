//! A row as an Avro record of its route's record type, written on transform from the batch (`format::row_value`),
//! for a Kafka destination that writes Avro. The schema is the one `schema_of` makes of the record, so a row is
//! written as the table in `io::avro` says. A value of another type than the record's is converted by the declared-type
//! table (`format::typed::encode_as`), as a Parquet column converts it.

use super::container::{put_bytes, put_long};
use crate::core::column::DataType;
use crate::format::row_value::{Converted, Read, RowValue, unclaimed_json};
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
    Null,
    Bool,
    /// An `i64`, or a duration's microseconds.
    Long(DataType),
    Double,
    /// Microseconds since the epoch.
    Time,
    Str,
    Bytes,
    /// A variant, as its JSON text.
    Json,
    Array(Box<Node>),
    /// Its fields, and whether it writes its other keys after them, as a JSON object.
    Record(Vec<(String, Node)>, bool),
}

impl RowSchema {
    /// The record, its other keys written as `other_keys` says. Err where Avro cannot write the record: a name it does
    /// not allow, or a record Parquet's columns cannot hold.
    pub(crate) fn of(record: &DataType, other_keys: &OtherKeys) -> Result<RowSchema, String> {
        let written = crate::io::parquet::Schema::route(record)?.with_other_keys(other_keys)?;
        Ok(RowSchema {
            text: super::schema_of(written.named())?,
            root: node(record, matches!(other_keys, OtherKeys::Column(_))),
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
        let Node::Record(fields, open) = &self.root else {
            unreachable!("`parquet::Schema::new` takes only a struct")
        };
        record(fields, *open, row, "", now, &mut out)?;
        Ok(out)
    }
}

/// `ty` as Avro writes it, each open struct writing its other keys when `other_keys` is true.
fn node(ty: &DataType, other_keys: bool) -> Node {
    match ty {
        DataType::Null => Node::Null,
        DataType::Bool => Node::Bool,
        DataType::I64 | DataType::Duration => Node::Long(ty.clone()),
        DataType::F64 => Node::Double,
        DataType::DateTime => Node::Time,
        DataType::Str => Node::Str,
        DataType::Bytes => Node::Bytes,
        DataType::Variant => Node::Json,
        DataType::Array(item) => Node::Array(Box::new(node(item, other_keys))),
        DataType::Struct(fields, open) => Node::Record(
            (fields.iter())
                .map(|(name, t)| (name.clone(), node(t, other_keys)))
                .collect(),
            *open && other_keys,
        ),
    }
}

/// `value` as a field of `node`'s type: a union with `null`, except a field that is always null, which is written as nothing.
fn field(node: &Node, value: Option<RowValue>, path: &str, now: i64, out: &mut Vec<u8>) -> Result<(), String> {
    if matches!(node, Node::Null) {
        return Ok(());
    }
    match value.filter(|v| !v.is_null()) {
        None => put_long(out, 0),
        Some(v) => {
            put_long(out, 1);
            put(node, v, path, now, out)?;
        }
    }
    Ok(())
}

fn record(
    fields: &[(String, Node)],
    open: bool,
    value: RowValue,
    path: &str,
    now: i64,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let members = match value.read() {
        Read::Object(members) => members,
        Read::Null => Vec::new(),
        _ => return Err(value.refused(path, "struct")),
    };
    let member = |name: &str| members.iter().find(|(key, _)| key == name).map(|(_, v)| *v);
    for (name, node) in fields {
        field(node, member(name), &at(path, name), now, out)?;
    }
    if open {
        match unclaimed_json(&members, |key| fields.iter().any(|(name, _)| name == key)) {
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
        (Node::Record(fields, open), _) => record(fields, *open, value, path, now, out)?,
        (Node::Json, _) => {
            let mut text = Vec::new();
            value.write_json(&mut text);
            put_bytes(out, &text);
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
        (Node::Bool, Read::Bool(b)) => out.push(u8::from(b)),
        (Node::Long(_), Read::I64(n) | Read::Duration(n)) | (Node::Time, Read::DateTime(n)) => {
            put_long(out, n);
        }
        (Node::Double, Read::F64(f)) => out.extend_from_slice(&f.to_le_bytes()),
        (Node::Str, Read::Str(s)) => put_bytes(out, s.as_bytes()),
        (Node::Bytes, Read::Bytes(b)) => put_bytes(out, b),
        (Node::Long(ty), read) => match read.converted(ty, now) {
            Some(Converted::I64(n)) => put_long(out, n),
            _ => return Err(value.refused(path, &ty.to_string())),
        },
        (Node::Double, read) => match read.converted(&DataType::F64, now) {
            Some(Converted::F64(f)) => out.extend_from_slice(&f.to_le_bytes()),
            _ => return Err(value.refused(path, "f64")),
        },
        (Node::Time, read) => match read.converted(&DataType::DateTime, now) {
            Some(Converted::DateTime(t)) => put_long(out, t),
            _ => return Err(value.refused(path, "datetime")),
        },
        (Node::Bool, read) => match read.converted(&DataType::Bool, now) {
            Some(Converted::Bool(b)) => out.push(u8::from(b)),
            _ => return Err(value.refused(path, "bool")),
        },
        (Node::Str, read) => match read.converted(&DataType::Str, now) {
            Some(Converted::Str(s)) => put_bytes(out, s.as_bytes()),
            _ => return Err(value.refused(path, "str")),
        },
        (Node::Array(_), _) => return Err(value.refused(path, "array")),
        (Node::Bytes, _) => return Err(value.refused(path, "bytes")),
        (Node::Null, _) => {}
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
        Ok(reader.read_value(&mut bytes.as_slice()).unwrap())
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
                ("b", some(Avro::Boolean(true))),
                ("i", some(Avro::Long(3))),
                ("f", some(Avro::Double(1.5))),
                ("s", some(Avro::String("x".into()))),
                ("t", some(Avro::TimestampMicros(1_767_323_045_000_000))),
                ("d", some(Avro::Long(7))),
                ("v", some(Avro::String(r#"{"x":[1,2]}"#.into()))),
                (
                    "a",
                    some(Avro::Array(vec![some(Avro::Long(1)), none(), some(Avro::Long(2))]))
                ),
                (
                    "o",
                    some(record(vec![
                        ("k", some(Avro::String("y".into()))),
                        ("rest", some(Avro::String(r#"{"extra":1}"#.into()))),
                    ])),
                ),
                ("gone", none()),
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

    /// An open struct's other keys are written under the column the setting names, or not at all.
    #[test]
    fn other_keys_are_written_as_their_setting_says() {
        let ty = of(vec![("a", DataType::Str), ("o", of(vec![], true))], true);
        let json = r#"{"a":"b","x":{"y":"z"},"o":{"k":1}}"#;
        assert_eq!(
            written_with(&ty, &OtherKeys::Column("extra".into()), json).unwrap(),
            record(vec![
                ("a", some(Avro::String("b".into()))),
                (
                    "o",
                    some(record(vec![("extra", some(Avro::String(r#"{"k":1}"#.into())))]))
                ),
                ("extra", some(Avro::String(r#"{"x":{"y":"z"}}"#.into()))),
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
        assert_eq!(
            RowSchema::of(&of(vec![("o", of(vec![], true))], false), &OtherKeys::Drop).unwrap_err(),
            "o is an open struct with no fields, and with its other keys dropped it writes nothing"
        );
    }
}
