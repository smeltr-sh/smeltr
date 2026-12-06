//! One value of a row, read where the batch holds it: for a destination that encodes a record into its own format
//! straight from the batch, rather than from the JSON `format::json` writes of it. A value reads as the record's JSON
//! shows it: a null field is no member, and an object of nulls is none. Each value keeps its type, where JSON has only
//! its own: an int, a double, a datetime and bytes stay themselves, and a double JSON cannot hold, NaN or an infinity,
//! is that double.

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

/// A value written as a leaf of the record, of the leaf's own type: a bool, an `i64`, an `f64`, a string, bytes, a
/// datetime or a duration.
pub(crate) enum LeafValue<'r> {
    Bool(bool),
    I64(i64),
    F64(f64),
    Str(Cow<'r, str>),
    Bytes(&'r [u8]),
    /// Microseconds since the epoch.
    DateTime(i64),
    /// Microseconds.
    Duration(i64),
}

impl LeafValue<'_> {
    /// Writes it as the record's JSON shows it. Returns `false`, having written nothing, for a float JSON cannot hold.
    pub(crate) fn write_json(&self, out: &mut Vec<u8>) -> bool {
        use crate::format::json;
        match self {
            LeafValue::Bool(b) => json::write_scalar(&Scalar::Bool(*b), out),
            LeafValue::I64(n) => json::write_scalar(&Scalar::I64(*n), out),
            LeafValue::F64(f) => json::write_scalar(&Scalar::F64(*f), out),
            LeafValue::DateTime(t) => json::write_scalar(&Scalar::DateTime(*t), out),
            LeafValue::Duration(d) => json::write_scalar(&Scalar::Duration(*d), out),
            LeafValue::Str(s) => {
                json::write_json_string(s.as_bytes(), out);
                true
            }
            LeafValue::Bytes(b) => {
                json::write_base64_string(b, out);
                true
            }
        }
    }
}

/// An object's members with their values, in the JSON's order: how a row holds a struct of the record.
#[derive(Default)]
pub(crate) struct Members<'r>(Vec<(Cow<'r, str>, RowValue<'r>)>);

impl<'r> Members<'r> {
    /// The value of the member named `name`, or `None` if there is none.
    pub(crate) fn get(&self, name: &str) -> Option<RowValue<'r>> {
        (self.0.iter().find(|(key, _)| key == name)).map(|(_, v)| *v)
    }

    /// The members that no field of `fields` names, as one JSON object in their order: the `rest` of an open struct.
    /// `None` when no such member has a value.
    pub(crate) fn rest<T>(&self, fields: &[(String, T)]) -> Option<Vec<u8>> {
        let mut out = vec![b'{'];
        let rest = (self.0.iter()).filter(|(key, v)| !fields.iter().any(|(name, _)| name == key) && v.shows_in_json());
        for (key, v) in rest {
            if out.len() > 1 {
                out.push(b',');
            }
            crate::format::json::write_json_string(key.as_bytes(), &mut out);
            out.push(b':');
            v.write_json(&mut out);
        }
        (out.len() > 1).then(|| {
            out.push(b'}');
            out
        })
    }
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
            } => json::write_object(object, inherited, leaves, row, out),
            RowValue::Cell { col, row } => json::write_value(col, &col.data_type(), row, out),
            RowValue::Variant(v) => json::write_variant(v, out),
            RowValue::Scalar(s) => json::write_scalar(s, out),
        }
    }

    /// Writes it as its string: a string as itself, without quotes, a datetime or bytes as their text (`Read::text`),
    /// and any other value as its JSON. `false`, writing nothing, where it reads as no value.
    pub(crate) fn write_string(self, out: &mut Vec<u8>) -> bool {
        match self.read().text() {
            Some(text) => out.extend_from_slice(text.as_bytes()),
            None => return self.write_json(out),
        }
        true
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

    /// This value as a struct's members, empty for a null. An error at `path` if it is not an object.
    pub(crate) fn members(self, path: &str) -> Result<Members<'r>, String> {
        match self.read() {
            Read::Object(members) => Ok(Members(members)),
            Read::Null => Ok(Members::default()),
            _ => Err(self.refused(path, "struct")),
        }
    }

    /// This value as a leaf of type `ty` (`LeafValue`): as it is when it is of `ty`, else converted by the
    /// declared-type table (`format::typed::encode_as`), as a declared field converts it. An error at `path` if it does
    /// not convert. A datetime in text with no year takes its year from `now`.
    pub(crate) fn leaf(self, ty: &DataType, path: &str, now: i64) -> Result<LeafValue<'r>, String> {
        use crate::format::tag::Tag;
        let tag = match (ty, self.read()) {
            (DataType::Bool, Read::Bool(b)) => return Ok(LeafValue::Bool(b)),
            (DataType::I64, Read::I64(n) | Read::Duration(n)) => return Ok(LeafValue::I64(n)),
            (DataType::Duration, Read::I64(n) | Read::Duration(n)) => return Ok(LeafValue::Duration(n)),
            (DataType::F64, Read::F64(f)) => return Ok(LeafValue::F64(f)),
            (DataType::DateTime, Read::DateTime(t)) => return Ok(LeafValue::DateTime(t)),
            (DataType::Str, Read::Str(s)) => return Ok(LeafValue::Str(s)),
            (DataType::Bytes, Read::Bytes(b)) => return Ok(LeafValue::Bytes(b)),
            (_, Read::Bool(b)) => Tag::Bool(b),
            (_, Read::I64(n)) => Tag::I64(n),
            (_, Read::F64(f)) => Tag::F64(f),
            (_, Read::Str(s)) => Tag::Str(s),
            (_, Read::DateTime(t)) => Tag::DateTime(t),
            (_, Read::Duration(d)) => Tag::Duration(d),
            (_, Read::Bytes(_) | Read::Array(_) | Read::Object(_) | Read::Null) => {
                return Err(self.refused(path, &ty.to_string()));
            }
        };
        let mut encoded = Vec::new();
        if !crate::format::typed::encode_as(&tag, ty, &mut 0, now, &mut encoded) {
            return Err(self.refused(path, &ty.to_string()));
        }
        Ok(match (ty, variant::read(Encoded::check(&encoded))) {
            (DataType::Bool, Value::Bool(b)) => LeafValue::Bool(b),
            (DataType::I64, Value::I64(n)) => LeafValue::I64(n),
            (DataType::Duration, Value::I64(n) | Value::Duration(n)) => LeafValue::Duration(n),
            (DataType::F64, Value::F64(f)) => LeafValue::F64(f),
            (DataType::DateTime, Value::DateTime(t)) => LeafValue::DateTime(t),
            (DataType::Str, Value::Str(s)) => LeafValue::Str(Cow::Owned(s.to_string())),
            _ => return Err(self.refused(path, &ty.to_string())),
        })
    }

    /// Whether JSON shows it: it is not null, NaN or an infinity, and not an object that holds only such values. An
    /// empty object is null.
    pub(crate) fn shows_in_json(self) -> bool {
        match self.read() {
            Read::Null => false,
            Read::F64(f) => f.is_finite(),
            Read::Object(members) => members.into_iter().any(|(_, v)| v.shows_in_json()),
            _ => true,
        }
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
                    DataType::Struct(..) | DataType::Variant => matches!(read_cell(col, row), Read::Null),
                    _ => false,
                }
            }
            RowValue::Variant(v) => match variant::read(v) {
                Value::Null => true,
                Value::Object(mut entries) => !entries.any(|(_, v)| !RowValue::Variant(v).is_null()),
                _ => false,
            },
            RowValue::Scalar(Scalar::Variant(v)) => RowValue::Variant(v.get()).is_null(),
            RowValue::Scalar(_) => false,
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
        DataType::F64 => Read::F64(col.f64().expect("an f64 column").values[row]),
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
        Value::F64(f) => Read::F64(f),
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
        Scalar::F64(f) => Read::F64(*f),
        Scalar::DateTime(t) => Read::DateTime(*t),
        Scalar::Duration(d) => Read::Duration(*d),
        Scalar::Str(s) => Read::Str(Cow::Borrowed(s)),
        Scalar::Bytes(b) => Read::Bytes(b),
        Scalar::Variant(v) => read_variant(v.get()),
    }
}

/// `json` as a variant, for a test to read through [`RowValue::Variant`].
#[cfg(test)]
pub(crate) fn variant_of(json: &str) -> crate::core::variant::EncodedBuf {
    let mut out = Vec::new();
    (crate::format::json_scan::Reader::of_str(json).variant(&mut out)).expect("JSON a variant holds");
    crate::core::variant::EncodedBuf::check(out)
}
