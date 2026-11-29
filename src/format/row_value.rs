//! One value of a row, read where the batch holds it: for a destination that encodes a record into its own format
//! straight from the batch, rather than from the JSON `format::json` writes of it. A value reads as the record's JSON
//! shows it: a null field is no member, an object of nulls is none, and a float JSON cannot hold is none. Each value
//! keeps its type, where JSON has only its own: an int, a double, a datetime and bytes stay themselves.

use std::borrow::Cow;

use crate::core::bits;
use crate::core::column::{Column, DataType, Scalar};
use crate::core::variant::{self, Encoded, Value};
use crate::format::record::{Field, Leaf, Object, RecordView};

/// One value of a row: an object of the record, a column's row, a variant, or a constant column's value.
#[derive(Clone, Copy)]
pub(crate) enum RowValue<'r> {
    Object {
        object: &'r Object<'r>,
        /// What the parent's unclaimed fields hold at this object's key.
        inherited: Option<Encoded<'r>>,
        leaves: &'r [Leaf<'r>],
        row: usize,
    },
    Cell {
        col: &'r Column,
        row: usize,
    },
    Variant(Encoded<'r>),
    Scalar(&'r Scalar),
}

/// What a [`RowValue`] holds.
pub(crate) enum Read<'r> {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    Str(Cow<'r, str>),
    Bytes(&'r [u8]),
    /// Microseconds since the epoch.
    DateTime(i64),
    /// Microseconds.
    Duration(i64),
    Array(Vec<RowValue<'r>>),
    /// Each member with a value, in the JSON's order.
    Object(Vec<(Cow<'r, str>, RowValue<'r>)>),
}

impl<'r> Read<'r> {
    /// The text the record's JSON shows for a string, a datetime or bytes: a datetime as ISO 8601, bytes as base64.
    pub(crate) fn text(self) -> Option<Cow<'r, str>> {
        match self {
            Read::Str(text) => Some(text),
            Read::DateTime(micros) => {
                let mut text = Vec::new();
                crate::ops::datetime::write_iso8601_micros_bare(micros, &mut text);
                Some(Cow::Owned(String::from_utf8(text).expect("ISO 8601 is ASCII")))
            }
            Read::Bytes(bytes) => Some(Cow::Owned(crate::format::bytes_text::BytesForm::Base64.text(bytes))),
            _ => None,
        }
    }
}

/// A value of another type, converted to the record's type.
pub(crate) enum Converted {
    Bool(bool),
    I64(i64),
    F64(f64),
    DateTime(i64),
    Str(String),
}

impl Read<'_> {
    /// This value as `ty` by the declared-type table (`format::typed::encode_as`), as a declared field converts it.
    /// `None` where it does not convert. A time in text with no year takes its year from `now`.
    pub(crate) fn converted(&self, ty: &DataType, now: i64) -> Option<Converted> {
        use crate::format::tag::Tag;
        let tag = match self {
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
        Some(match variant::read(Encoded::check(&encoded)) {
            Value::Bool(b) => Converted::Bool(b),
            Value::I64(n) => Converted::I64(n),
            Value::F64(f) => Converted::F64(f),
            Value::DateTime(t) => Converted::DateTime(t),
            Value::Str(s) => Converted::Str(s.to_string()),
            _ => return None,
        })
    }
}

/// The members of an open object that `claims` does not name, as one JSON object, in their order. `None` when none
/// holds a value.
pub(crate) fn unclaimed_json(
    members: &[(Cow<'_, str>, RowValue<'_>)],
    claims: impl Fn(&str) -> bool,
) -> Option<Vec<u8>> {
    let mut out = vec![b'{'];
    for (key, v) in members.iter().filter(|(key, _)| !claims(key)) {
        let before = out.len();
        if out.len() > 1 {
            out.push(b',');
        }
        crate::format::json::write_json_string(key.as_bytes(), &mut out);
        out.push(b':');
        if !v.write_json(&mut out) {
            out.truncate(before);
        }
    }
    (out.len() > 1).then(|| {
        out.push(b'}');
        out
    })
}

impl<'r> RecordView<'r> {
    /// The record on `row`: its own object.
    pub(crate) fn row_value(&'r self, row: usize) -> RowValue<'r> {
        RowValue::Object {
            object: &self.root,
            inherited: None,
            leaves: &self.leaves,
            row,
        }
    }
}

impl<'r> RowValue<'r> {
    pub(crate) fn read(self) -> Read<'r> {
        match self {
            RowValue::Object {
                object,
                inherited,
                leaves,
                row,
            } => read_object(object, inherited, leaves, row),
            RowValue::Cell { col, row } => read_cell(col, row),
            RowValue::Variant(v) => read_variant(v),
            RowValue::Scalar(s) => read_scalar(s),
        }
    }

    /// Writes it as the record's JSON shows it. `false`, writing nothing, where it reads as no value.
    pub(crate) fn write_json(self, out: &mut Vec<u8>) -> bool {
        use crate::format::json;
        match self {
            RowValue::Object {
                object,
                inherited,
                leaves,
                row,
            } => json::write_object(object, inherited, leaves, row, 1, out),
            RowValue::Cell { col, row } => json::write_value(col, &col.data_type(), row, out),
            RowValue::Variant(v) => json::write_variant(v, out),
            RowValue::Scalar(s) => json::write_scalar(s, out),
        }
    }

    /// Writes it as one variant (`core::variant`), each value of its own type, as `read` reads it: a value that reads as
    /// no value is null.
    pub(crate) fn write_variant(self, out: &mut Vec<u8>) {
        match self.read() {
            Read::Null => variant::put_null(out),
            Read::Bool(b) => variant::put_bool(out, b),
            Read::I64(n) => variant::put_i64(out, n),
            Read::F64(f) => variant::put_f64(out, f),
            Read::Str(text) => variant::put_str(out, &text),
            Read::Bytes(bytes) => variant::put_bytes(out, bytes),
            Read::DateTime(micros) => variant::put_datetime(out, micros),
            Read::Duration(micros) => variant::put_duration(out, micros),
            Read::Array(items) => {
                let open = variant::begin_array(out);
                for item in &items {
                    item.write_variant(out);
                }
                variant::end(out, open, items.len());
            }
            Read::Object(members) => {
                let open = variant::begin_object(out);
                for (key, value) in &members {
                    variant::put_key(out, key);
                    value.write_variant(out);
                }
                variant::end(out, open, members.len());
            }
        }
    }

    /// Why this value, at `path` (empty for the record itself), is refused: it does not convert to `ty`.
    pub(crate) fn refused(self, path: &str, ty: &str) -> String {
        let mut text = Vec::new();
        self.write_json(&mut text);
        let what = if path.is_empty() { "the record" } else { path };
        format!(
            "{what} is {}, which does not convert to {ty}",
            String::from_utf8_lossy(&text)
        )
    }

    /// Whether it reads as no value, found without reading the members of an object.
    pub(crate) fn is_null(self) -> bool {
        match self {
            RowValue::Object {
                object,
                inherited,
                leaves,
                row,
            } => {
                let own = object.unclaimed_at(row, inherited);
                let own_object = own.filter(|v| variant::is_object(*v));
                let field = (object.fields.iter()).any(|(key, field)| match field {
                    Field::Leaf(col, _) => !RowValue::Cell { col, row }.is_null(),
                    Field::Object(child) => !RowValue::Object {
                        object: child,
                        inherited: object.member(own_object, &key.raw),
                        leaves,
                        row,
                    }
                    .is_null(),
                });
                let member = || match own_object.map(variant::read) {
                    Some(Value::Object(mut entries)) => {
                        entries.any(|(key, value)| !object.claims(key) && !RowValue::Variant(value).is_null())
                    }
                    _ => false,
                };
                !(field || member() || own.is_some_and(|v| !variant::is_object(v) && !RowValue::Variant(v).is_null()))
            }
            RowValue::Cell { col, row } => {
                if col.is_unbound() {
                    return true;
                }
                if let Some(value) = col.constant_value() {
                    return RowValue::Scalar(value).is_null();
                }
                if !col.is_valid(row) {
                    return true;
                }
                match col.data_type() {
                    DataType::Null => true,
                    DataType::F64 => !col.f64().expect("an f64 column").values[row].is_finite(),
                    DataType::Struct(..) | DataType::Variant => matches!(read_cell(col, row), Read::Null),
                    _ => false,
                }
            }
            RowValue::Variant(v) => match variant::read(v) {
                Value::Null => true,
                Value::F64(f) => !f.is_finite(),
                Value::Object(mut entries) => !entries.any(|(_, v)| !RowValue::Variant(v).is_null()),
                _ => false,
            },
            RowValue::Scalar(s) => match s {
                Scalar::F64(f) => !f.is_finite(),
                Scalar::Variant(v) => RowValue::Variant(v.get()).is_null(),
                _ => false,
            },
        }
    }
}

fn read_object<'r>(
    object: &'r Object<'r>,
    inherited: Option<Encoded<'r>>,
    leaves: &'r [Leaf<'r>],
    row: usize,
) -> Read<'r> {
    let own = object.unclaimed_at(row, inherited);
    let own_object = own.filter(|v| variant::is_object(*v));
    let mut members: Vec<(Cow<'r, str>, RowValue<'r>)> = Vec::new();
    for (key, field) in &object.fields {
        let value = match field {
            Field::Leaf(col, _) => RowValue::Cell { col, row },
            Field::Object(child) => RowValue::Object {
                object: child,
                inherited: object.member(own_object, &key.raw),
                leaves,
                row,
            },
        };
        if !value.is_null() {
            members.push((Cow::Borrowed(key.raw.as_str()), value));
        }
    }
    if let Some(Value::Object(entries)) = own_object.map(variant::read) {
        for (key, value) in entries {
            if !object.claims(key) && !RowValue::Variant(value).is_null() {
                members.push((Cow::Borrowed(key), RowValue::Variant(value)));
            }
        }
    }
    if !members.is_empty() {
        return Read::Object(members);
    }
    // An object with no members reads as none, as in the record's JSON; where it holds unclaimed fields instead, those
    // are its value.
    match own {
        Some(v) if !variant::is_object(v) => read_variant(v),
        _ => Read::Null,
    }
}

fn read_cell(col: &Column, row: usize) -> Read<'_> {
    if col.is_unbound() {
        return Read::Null;
    }
    if let Some(value) = col.constant_value() {
        return read_scalar(value);
    }
    if !col.is_valid(row) {
        return Read::Null;
    }
    match col.data_type() {
        DataType::Null => Read::Null,
        DataType::Bool => Read::Bool(bits::get_row(col.bool().expect("a bool column").values, row)),
        DataType::I64 => Read::I64(col.i64().expect("an i64 column").values[row]),
        DataType::F64 => float(col.f64().expect("an f64 column").values[row]),
        DataType::DateTime => Read::DateTime(col.datetime().expect("a datetime column").values[row]),
        DataType::Duration => Read::Duration(col.duration().expect("a duration column").values[row]),
        DataType::Str => Read::Str(String::from_utf8_lossy(col.var().expect("a str column").get(row))),
        DataType::Bytes => Read::Bytes(col.var().expect("a bytes column").get(row)),
        DataType::Array(_) => {
            let list = col.list().expect("an array column");
            let (from, to) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
            Read::Array(
                (from..to)
                    .map(|i| RowValue::Cell {
                        col: list.child,
                        row: i,
                    })
                    .collect(),
            )
        }
        DataType::Struct(fields, _) => {
            let unclaimed = col.unclaimed_fields();
            let mut members: Vec<(Cow<'_, str>, RowValue<'_>)> = (fields.iter())
                .filter_map(|(name, _)| {
                    let value = RowValue::Cell {
                        col: col.field(name).expect("a struct's field"),
                        row,
                    };
                    (!value.is_null()).then(|| (Cow::Owned(name.clone()), value))
                })
                .collect();
            if let Some(Value::Object(entries)) = unclaimed
                .and_then(|u| u.variant().ok())
                .and_then(|v| v.validity.is_valid(row).then(|| variant::read(v.get(row))))
            {
                for (key, value) in entries {
                    if !fields.iter().any(|(name, _)| name == key) && !RowValue::Variant(value).is_null() {
                        members.push((Cow::Borrowed(key), RowValue::Variant(value)));
                    }
                }
            }
            if members.is_empty() {
                Read::Null
            } else {
                Read::Object(members)
            }
        }
        DataType::Variant => {
            let v = col.variant().expect("a variant column");
            read_variant(v.get(row))
        }
    }
}

fn read_variant(v: Encoded<'_>) -> Read<'_> {
    match variant::read(v) {
        Value::Null => Read::Null,
        Value::Bool(b) => Read::Bool(b),
        Value::I64(i) => Read::I64(i),
        Value::F64(f) => float(f),
        Value::Str(s) => Read::Str(Cow::Borrowed(s)),
        Value::DateTime(t) => Read::DateTime(t),
        Value::Duration(d) => Read::Duration(d),
        Value::Bytes(b) => Read::Bytes(b),
        Value::Array(items) => Read::Array(items.map(RowValue::Variant).collect()),
        Value::Object(entries) => {
            let members: Vec<_> = (entries.filter(|(_, v)| !RowValue::Variant(*v).is_null()))
                .map(|(k, v)| (Cow::Borrowed(k), RowValue::Variant(v)))
                .collect();
            if members.is_empty() {
                Read::Null
            } else {
                Read::Object(members)
            }
        }
    }
}

fn read_scalar(value: &Scalar) -> Read<'_> {
    match value {
        Scalar::Bool(b) => Read::Bool(*b),
        Scalar::I64(i) => Read::I64(*i),
        Scalar::F64(f) => float(*f),
        Scalar::DateTime(t) => Read::DateTime(*t),
        Scalar::Duration(d) => Read::Duration(*d),
        Scalar::Str(s) => Read::Str(Cow::Borrowed(s)),
        Scalar::Bytes(b) => Read::Bytes(b),
        Scalar::Variant(v) => read_variant(v.get()),
    }
}

/// A float as the record's JSON shows it: none where JSON cannot hold it.
fn float(f: f64) -> Read<'static> {
    if f.is_finite() { Read::F64(f) } else { Read::Null }
}

/// `json` as a variant, for a test to read through [`RowValue::Variant`].
#[cfg(test)]
pub(crate) fn variant_of(json: &str) -> crate::core::variant::EncodedBuf {
    let mut out = Vec::new();
    (crate::format::json_scan::Reader::of_str(json).variant(&mut out)).expect("JSON a variant holds");
    crate::core::variant::EncodedBuf::check(out)
}
