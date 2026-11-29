//! A row as an Avro record of its route's record type, written on transform from the batch (`format::row_value`),
//! for a Kafka destination that writes Avro. The schema is the one `schema_of` makes of the record, so a row is
//! written as the table in `io::avro` says. A value of another type than the record's is converted by the declared-type
//! table (`format::typed::encode_as`), as a Parquet column converts it.

use std::borrow::Cow;

use super::container::{put_bytes, put_long};
use crate::core::column::DataType;
use crate::core::variant::{self, Value};
use crate::format::json::write_json_string;
use crate::format::row_value::{Read, RowValue};
use crate::format::tag::Tag;
use crate::io::parquet::at;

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
    /// Its fields, and whether it is open: its unclaimed fields are its `rest`, a JSON object.
    Record(Vec<(String, Node)>, bool),
}

impl RowSchema {
    /// Err where Avro cannot write the record: a name it does not allow, or a record Parquet's columns cannot hold.
    pub(crate) fn of(record: &DataType) -> Result<RowSchema, String> {
        let text = super::schema_of(crate::io::parquet::Schema::new(record)?.arrow())?;
        Ok(RowSchema {
            text,
            root: node(record),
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

fn node(ty: &DataType) -> Node {
    match ty {
        DataType::Null => Node::Null,
        DataType::Bool => Node::Bool,
        DataType::I64 | DataType::Duration => Node::Long(ty.clone()),
        DataType::F64 => Node::Double,
        DataType::DateTime => Node::Time,
        DataType::Str => Node::Str,
        DataType::Bytes => Node::Bytes,
        DataType::Variant => Node::Json,
        DataType::Array(item) => Node::Array(Box::new(node(item))),
        DataType::Struct(fields, open) => {
            Node::Record(fields.iter().map(|(name, t)| (name.clone(), node(t))).collect(), *open)
        }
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
        _ => return Err(no(value, path, "struct")),
    };
    let member = |name: &str| members.iter().find(|(key, _)| key == name).map(|(_, v)| *v);
    for (name, node) in fields {
        field(node, member(name), &at(path, name), now, out)?;
    }
    if open {
        let mut rest = vec![b'{'];
        for (key, v) in members
            .iter()
            .filter(|(key, _)| !fields.iter().any(|(name, _)| name == key))
        {
            let before = rest.len();
            if rest.len() > 1 {
                rest.push(b',');
            }
            write_json_string(key.as_bytes(), &mut rest);
            rest.push(b':');
            if !v.write_json(&mut rest) {
                rest.truncate(before);
            }
        }
        if rest.len() == 1 {
            put_long(out, 0);
        } else {
            rest.push(b'}');
            put_long(out, 1);
            put_bytes(out, &rest);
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
        (Node::Long(ty), read) => match converted(&read, ty, now) {
            Some(Converted::I64(n)) => put_long(out, n),
            _ => return Err(no(value, path, &ty.to_string())),
        },
        (Node::Double, read) => match converted(&read, &DataType::F64, now) {
            Some(Converted::F64(f)) => out.extend_from_slice(&f.to_le_bytes()),
            _ => return Err(no(value, path, "f64")),
        },
        (Node::Time, read) => match converted(&read, &DataType::DateTime, now) {
            Some(Converted::DateTime(t)) => put_long(out, t),
            _ => return Err(no(value, path, "datetime")),
        },
        (Node::Bool, read) => match converted(&read, &DataType::Bool, now) {
            Some(Converted::Bool(b)) => out.push(u8::from(b)),
            _ => return Err(no(value, path, "bool")),
        },
        (Node::Str, read) => match converted(&read, &DataType::Str, now) {
            Some(Converted::Str(s)) => put_bytes(out, s.as_bytes()),
            _ => return Err(no(value, path, "str")),
        },
        (Node::Array(_), _) => return Err(no(value, path, "array")),
        (Node::Bytes, _) => return Err(no(value, path, "bytes")),
        (Node::Null, _) => {}
    }
    Ok(())
}

/// A value converted to the record's type.
enum Converted {
    Bool(bool),
    I64(i64),
    F64(f64),
    DateTime(i64),
    Str(String),
}

/// `read`, a value of another type, as `ty` by the declared-type table. `None` where it does not fit.
fn converted(read: &Read, ty: &DataType, now: i64) -> Option<Converted> {
    let tag = match read {
        Read::Bool(b) => Tag::Bool(*b),
        Read::I64(n) => Tag::I64(*n),
        Read::F64(f) => Tag::F64(*f),
        Read::Str(s) => Tag::Str(Cow::Borrowed(s)),
        Read::DateTime(t) => Tag::DateTime(*t),
        Read::Duration(d) => Tag::Duration(*d),
        Read::Bytes(_) | Read::Array(_) | Read::Object(_) | Read::Null => return None,
    };
    let mut encoded = Vec::new();
    if !crate::format::typed::encode_as(&tag, ty, &mut 0, now, &mut encoded) {
        return None;
    }
    Some(match variant::read(variant::Encoded::check(&encoded)) {
        Value::Bool(b) => Converted::Bool(b),
        Value::I64(n) => Converted::I64(n),
        Value::F64(f) => Converted::F64(f),
        Value::DateTime(t) => Converted::DateTime(t),
        Value::Str(s) => Converted::Str(s.to_string()),
        _ => return None,
    })
}

/// Why `value` at `path` is refused: it does not convert to `ty`.
fn no(value: RowValue, path: &str, ty: &str) -> String {
    let mut text = Vec::new();
    value.write_json(&mut text);
    let what = if path.is_empty() { "the record" } else { path };
    format!(
        "{what} is {}, which does not convert to {ty}",
        String::from_utf8_lossy(&text)
    )
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value as Avro;

    use super::*;
    use crate::format::row_value::variant_of;

    /// `json` written as a row of `record`, read back with the schema's text.
    fn written(record: &DataType, json: &str) -> Result<Avro, String> {
        let schema = RowSchema::of(record)?;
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
        assert!(RowSchema::of(&ty).unwrap_err().contains("`a b`"));
    }
}
