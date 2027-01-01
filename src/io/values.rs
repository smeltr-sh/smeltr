//! Values read from outside smeltr, and the columns built from them. A column is built as its declared type all the
//! way down: an array from its elements' column, an object from a column per member, each member its own type.

use serde::{Deserialize, Serialize};

use crate::core::column::DataType;
use crate::core::variant::{self, Encoded, EncodedBuf};
use crate::format::json_scan::Reader;
use crate::io::RecordChunk;
use crate::plan::tree;

/// One value read from outside smeltr, in smeltr's terms. Times and durations are microseconds, times since the Unix epoch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    #[serde(with = "float")]
    Float(f64),
    Str(String),
    #[serde(with = "base64")]
    Bytes(Vec<u8>),
    Time(i64),
    Duration(i64),
    /// A list of values, each its own type: an array column's.
    Array(Vec<Value>),
    /// A value with a shape of its own: JSON, in `core::variant`'s encoding.
    #[serde(with = "json")]
    Json(EncodedBuf),
}

impl Value {
    /// About the bytes the value takes in a record: its text's for text, eight for anything fixed.
    pub(crate) fn size(&self) -> usize {
        match self {
            Value::Str(s) => s.len(),
            Value::Bytes(b) => b.len(),
            Value::Array(items) => items.iter().map(Value::size).sum(),
            Value::Json(json) => json.get().bytes().len(),
            _ => 8,
        }
    }

    /// About the bytes the value takes in memory: the value itself, and what it owns.
    pub(crate) fn held(&self) -> usize {
        std::mem::size_of::<Value>()
            + match self {
                Value::Str(s) => s.len(),
                Value::Bytes(b) => b.len(),
                Value::Array(items) => items.iter().map(Value::held).sum(),
                Value::Json(json) => json.get().bytes().len(),
                _ => 0,
            }
    }
}

/// Bytes as JSON keeps them: base64, their one text spelling.
pub(crate) mod base64 {
    use crate::format::bytes_text::BytesForm;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], out: S) -> Result<S::Ok, S::Error> {
        out.serialize_str(&BytesForm::Base64.text(bytes))
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(input)?;
        let mut bytes = Vec::new();
        match BytesForm::Base64.read(text.as_bytes(), &mut bytes) {
            true => Ok(bytes),
            false => Err(D::Error::custom("bytes that are not base64")),
        }
    }
}

/// A float as JSON keeps it: a number when finite, else `"NaN"`, `"Infinity"` or `"-Infinity"`. JSON has no
/// number for those, and serde_json would write each as null, so a stored position holding one could not be read
/// back, and comparing values could not tell them from null or from each other.
mod float {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(f: &f64, out: S) -> Result<S::Ok, S::Error> {
        match *f {
            f if f.is_finite() => out.serialize_f64(f),
            f if f.is_nan() => out.serialize_str("NaN"),
            f if f > 0.0 => out.serialize_str("Infinity"),
            _ => out.serialize_str("-Infinity"),
        }
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<f64, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Spelled {
            Number(f64),
            Word(String),
        }
        match Spelled::deserialize(input)? {
            Spelled::Number(f) => Ok(f),
            Spelled::Word(w) if w == "NaN" => Ok(f64::NAN),
            Spelled::Word(w) if w == "Infinity" => Ok(f64::INFINITY),
            Spelled::Word(w) if w == "-Infinity" => Ok(f64::NEG_INFINITY),
            Spelled::Word(other) => Err(D::Error::custom(format!("`{other}` is not a float"))),
        }
    }
}

/// A JSON value as stored, from `core::variant`'s encoding: an object's members in key order, so the same value is
/// always the same text. Read back as `values::json` reads one: a `null` member is no entry, and of a key given twice
/// the last value stands.
mod json {
    use std::fmt;

    use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
    use serde::ser::{SerializeMap, SerializeSeq};
    use serde::{Deserializer, Serialize, Serializer};

    use crate::core::variant::{self, Encoded, EncodedBuf};

    pub(crate) fn serialize<S: Serializer>(json: &EncodedBuf, out: S) -> Result<S::Ok, S::Error> {
        Shown(json.get()).serialize(out)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<EncodedBuf, D::Error> {
        let mut out = Vec::new();
        input.deserialize_any(Written(&mut out))?;
        Ok(EncodedBuf::check(out))
    }

    struct Shown<'v>(Encoded<'v>);

    impl Serialize for Shown<'_> {
        fn serialize<S: Serializer>(&self, out: S) -> Result<S::Ok, S::Error> {
            match variant::read(self.0) {
                variant::Value::Null => out.serialize_unit(),
                variant::Value::Bool(b) => out.serialize_bool(b),
                variant::Value::I64(i) | variant::Value::DateTime(i) | variant::Value::Duration(i) => {
                    out.serialize_i64(i)
                }
                variant::Value::F64(f) => out.serialize_f64(f),
                variant::Value::Str(s) => out.serialize_str(s),
                variant::Value::Bytes(b) => super::base64::serialize(b, out),
                variant::Value::Array(items) => {
                    let mut seq = out.serialize_seq(Some(items.len()))?;
                    for item in items {
                        seq.serialize_element(&Shown(item))?;
                    }
                    seq.end()
                }
                variant::Value::Object(entries) => {
                    let mut entries: Vec<_> = entries.collect();
                    entries.sort_unstable_by_key(|(key, _)| *key);
                    let mut map = out.serialize_map(Some(entries.len()))?;
                    for (key, member) in entries {
                        map.serialize_entry(key, &Shown(member))?;
                    }
                    map.end()
                }
            }
        }
    }

    /// Writes the value it reads to its buffer.
    struct Written<'o>(&'o mut Vec<u8>);

    impl<'de> DeserializeSeed<'de> for Written<'_> {
        type Value = ();

        fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<(), D::Error> {
            input.deserialize_any(self)
        }
    }

    impl<'de> Visitor<'de> for Written<'_> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a JSON value")
        }

        fn visit_unit<E: de::Error>(self) -> Result<(), E> {
            variant::put_null(self.0);
            Ok(())
        }

        fn visit_none<E: de::Error>(self) -> Result<(), E> {
            self.visit_unit()
        }

        fn visit_some<D: Deserializer<'de>>(self, input: D) -> Result<(), D::Error> {
            input.deserialize_any(self)
        }

        fn visit_bool<E: de::Error>(self, b: bool) -> Result<(), E> {
            variant::put_bool(self.0, b);
            Ok(())
        }

        fn visit_i64<E: de::Error>(self, i: i64) -> Result<(), E> {
            variant::put_i64(self.0, i);
            Ok(())
        }

        // A whole number past i64 is a float, as `values::json` reads one.
        fn visit_u64<E: de::Error>(self, u: u64) -> Result<(), E> {
            match i64::try_from(u) {
                Ok(i) => variant::put_i64(self.0, i),
                Err(_) => variant::put_f64(self.0, u as f64),
            }
            Ok(())
        }

        fn visit_f64<E: de::Error>(self, f: f64) -> Result<(), E> {
            variant::put_f64(self.0, f);
            Ok(())
        }

        fn visit_str<E: de::Error>(self, s: &str) -> Result<(), E> {
            variant::put_str(self.0, s);
            Ok(())
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
            let open = variant::begin_array(self.0);
            let mut count = 0;
            while items.next_element_seed(Written(&mut *self.0))?.is_some() {
                count += 1;
            }
            variant::end(self.0, open, count);
            Ok(())
        }

        fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<(), A::Error> {
            let open = variant::begin_object(self.0);
            while let Some(key) = entries.next_key::<String>()? {
                let at = self.0.len();
                variant::put_key(self.0, &key);
                let value = self.0.len();
                entries.next_value_seed(Written(&mut *self.0))?;
                if self.0[value] == variant::NULL {
                    self.0.truncate(at);
                }
            }
            let count = variant::dedupe(self.0, open);
            variant::end(self.0, open, count);
            Ok(())
        }
    }
}

/// `values` as a column of `ty`, and the rows that have a value that could not be its type. An array is built from its
/// elements and an object from its members, each as its declared type, so `array<int>` is a list of integers, never a
/// variant. An element or a member that cannot be its type is null on its own, and its row is one of those returned. Err
/// names a type, at any depth, that no column is built as here; nothing is built then.
pub(crate) fn column(
    pool: &mut crate::core::buffer::BufferPool,
    ty: &DataType,
    values: &[Value],
) -> Result<(crate::core::column::Column, Vec<usize>), String> {
    match unbuilt(ty) {
        Some(t) => Err(format!("a {} value is not built from what a source reads", t.spell())),
        None => Ok(build(pool, ty, values)),
    }
}

/// The first type in `ty`, itself included, that [`column`] does not build.
pub(crate) fn unbuilt(ty: &DataType) -> Option<&DataType> {
    match ty {
        DataType::Str
        | DataType::Bytes
        | DataType::Variant
        | DataType::Bool
        | DataType::I64
        | DataType::F64
        | DataType::DateTime
        | DataType::Duration => None,
        DataType::Array(element) => unbuilt(element),
        DataType::Struct(members, _) => members.iter().find_map(|(_, t)| unbuilt(t)),
        other => Some(other),
    }
}

fn build(
    pool: &mut crate::core::buffer::BufferPool,
    ty: &DataType,
    values: &[Value],
) -> (crate::core::column::Column, Vec<usize>) {
    use crate::format::tag::Tag;
    use crate::format::typed::{self, Cell};
    use std::borrow::Cow;
    // A scalar goes in as its tag. A container is encoded, every one into one buffer at its own range, and walked.
    enum Held<'v> {
        Tag(Option<Tag<'v>>),
        Encoded(std::ops::Range<usize>),
    }
    let mut bytes = Vec::new();
    let held: Vec<Held> = (values.iter())
        .map(|v| match v {
            Value::Null => Held::Tag(None),
            Value::Bool(x) => Held::Tag(Some(Tag::Bool(*x))),
            Value::Int(x) => Held::Tag(Some(Tag::I64(*x))),
            Value::Float(x) => Held::Tag(Some(Tag::F64(*x))),
            Value::Str(x) => Held::Tag(Some(Tag::Str(Cow::Borrowed(x)))),
            Value::Bytes(x) => Held::Tag(Some(Tag::Bytes(Cow::Borrowed(x)))),
            Value::Time(x) => Held::Tag(Some(Tag::DateTime(*x))),
            Value::Duration(x) => Held::Tag(Some(Tag::Duration(*x))),
            Value::Array(_) | Value::Json(_) => {
                let start = bytes.len();
                put_variant(&mut bytes, v);
                Held::Encoded(start..bytes.len())
            }
        })
        .collect();
    let cells = held.iter().map(|h| match h {
        Held::Tag(tag) => tag.as_ref().map(Cell::Tag),
        Held::Encoded(at) => Some(Cell::Variant(Encoded::check(&bytes[at.clone()]))),
    });
    let now = crate::core::time::DateTime::now().as_micros();
    let (column, failed) = typed::build(cells, values.len(), ty, None, now, pool);
    (column, failed.into_iter().map(|(row, _)| row).collect())
}

/// `columns` as a chunk, each the values of one of the record's `fields`: a field declared as an object is its leaves
/// (`SourceMeta::declaring`), each read from inside the field's value. A value that cannot be its field's type is null
/// and counted failed, and so is a leaf under a value that is no object. Each field has a type a column is
/// built as (see `unbuilt`).
pub(crate) fn chunk(fields: &[(String, DataType)], columns: Vec<Vec<Value>>) -> RecordChunk {
    let mut pool = crate::core::buffer::BufferPool::new();
    let mut failed = Vec::new();
    let mut out = Vec::with_capacity(fields.len());
    for ((name, ty), mut held) in fields.iter().zip(columns) {
        let mut leaves = Vec::new();
        crate::plan::fields::leaves(name, ty, &mut leaves).expect("the record declared these fields");
        // Each leaf by its keys below the column's value, and whether it is the unclaimed fields of the object there.
        let depth = tree::object_keys(name).count();
        let below: Vec<(Vec<String>, bool)> = (leaves.iter())
            .map(|(leaf, _)| (leaf.keys().split_off(depth), leaf.field().is_none()))
            .collect();
        for ((keys, unclaimed), (_, ty)) in below.iter().zip(&leaves) {
            let f = out.len();
            let claimed = |key: &str| {
                let under = |k: &&(Vec<String>, bool)| k.0.len() > keys.len() && k.0.starts_with(keys);
                below.iter().filter(under).any(|k| k.0[keys.len()] == key)
            };
            let values: Vec<Value> = if keys.is_empty() && !unclaimed {
                // The field is its own one leaf.
                std::mem::take(&mut held)
            } else {
                (held.iter().enumerate())
                    .map(|(row, value)| {
                        let leaf = match (at(value, keys), unclaimed) {
                            (Ok(object), true) => rest(&object, claimed).map_err(as_json),
                            (leaf, _) => leaf.map_err(as_json),
                        };
                        leaf.unwrap_or_else(|unfit| {
                            failed.push((row as u32, f, unfit));
                            Value::Null
                        })
                    })
                    .collect()
            };
            let (column, refused) =
                column(&mut pool, ty, &values).expect("the caller refuses a type no column is built as");
            failed.extend(refused.into_iter().map(|row| (row as u32, f, as_json(&values[row]))));
            out.push(column);
        }
    }
    RecordChunk::new(out, failed)
}

/// An object of `members`, each a key and its value: one whose value is null is no entry.
pub(crate) fn object<'v>(members: impl Iterator<Item = (&'v str, &'v Value)>) -> Value {
    let mut out = Vec::new();
    let open = variant::begin_object(&mut out);
    for (key, value) in members.filter(|(_, value)| **value != Value::Null) {
        variant::put_key(&mut out, key);
        put_variant(&mut out, value);
    }
    let count = variant::dedupe(&mut out, open);
    variant::end(&mut out, open, count);
    // SAFETY: each key is a `&str` and each value's text a `String` or `Encoded`, so all of it is UTF-8.
    Value::Json(unsafe { EncodedBuf::unchecked(out) })
}

/// `v`, a map's key, as the key of the object the map reads as: a string itself, and any other value the text its JSON
/// holds, such as a time's ISO-8601 text.
pub(crate) fn object_key(v: &Value) -> String {
    if let Value::Str(s) = v {
        return s.clone();
    }
    json_of(v).map_or_else(|| spell(v), |json| crate::format::json::as_string(&json).into_owned())
}

/// `v`'s JSON, as a record writes it. `None` where a record writes none: a null, a NaN, an infinity, or an object with
/// nothing in it.
fn json_of(v: &Value) -> Option<Vec<u8>> {
    let (mut encoded, mut json) = (Vec::new(), Vec::new());
    put_variant(&mut encoded, v);
    // SAFETY: each value's text is a `String` or `Encoded`, so all of it is UTF-8.
    let encoded = unsafe { EncodedBuf::unchecked(encoded) };
    crate::format::json::write_variant(encoded.get(), &mut json).then_some(json)
}

/// `v`, a value that is not its field's type, as JSON: as a record writes it, or its text where a record writes none.
pub(crate) fn as_json(v: &Value) -> serde_json::Value {
    json_of(v).map_or_else(
        || spell(v).into(),
        |json| serde_json::from_slice(&json).expect("a record's JSON"),
    )
}

/// The members of `object`, an object in `core::variant`'s encoding, whose key `claimed` does not take, as an object
/// of their own: null where there are none.
fn rest_of(object: Encoded, claimed: impl Fn(&str) -> bool) -> Value {
    let variant::Value::Object(entries) = variant::read(object) else {
        unreachable!("only an object has members")
    };
    let mut rest = Vec::new();
    let open = variant::begin_object(&mut rest);
    let mut count = 0;
    for (key, member) in entries.filter(|(k, _)| !claimed(k)) {
        variant::put_key(&mut rest, key);
        rest.extend_from_slice(member.bytes());
        count += 1;
    }
    variant::end(&mut rest, open, count);
    match count {
        0 => Value::Null,
        // SAFETY: each key is a `&str` and each member an `Encoded` value, so every string and key in `rest` is UTF-8.
        _ => Value::Json(unsafe { EncodedBuf::unchecked(rest) }),
    }
}

/// What `value` holds at `path`, each key a member of the object above it: null where an object on the way is null or
/// has no such member. Err is `value` where it, or a value on the way, is no object.
pub(crate) fn at<'v>(value: &'v Value, path: &[String]) -> Result<Value, &'v Value> {
    let Some((first, below)) = path.split_first() else {
        return Ok(value.clone());
    };
    let mut held = match value {
        Value::Null => return Ok(Value::Null),
        Value::Json(o) if variant::is_object(o.get()) => o.get(),
        _ => return Err(value),
    };
    for (i, key) in std::iter::once(first).chain(below).enumerate() {
        match variant::member(held, key) {
            None => return Ok(Value::Null),
            Some(member) if i == below.len() => return Ok(from_variant(member)),
            Some(member) if variant::is_object(member) => held = member,
            Some(member) if matches!(variant::read(member), variant::Value::Null) => return Ok(Value::Null),
            Some(_) => return Err(value),
        }
    }
    unreachable!("the last key returns")
}

/// The members of `value`, an object, whose key `claimed` does not take, as an object of their own: null for none, or
/// for a null. Err is `value` where it is no object.
pub(crate) fn rest(value: &Value, claimed: impl Fn(&str) -> bool) -> Result<Value, &Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Json(o) if variant::is_object(o.get()) => Ok(rest_of(o.get(), claimed)),
        _ => Err(value),
    }
}

/// `json`, a JSON value's text, as a value: refused where it is no JSON.
pub(crate) fn json(json: &[u8]) -> Result<Value, String> {
    let mut r = Reader::new(json).map_err(|_| "a JSON value that is not UTF-8".to_string())?;
    let mut out = Vec::new();
    r.variant(&mut out)
        .map_err(|_| "a JSON value that does not read".to_string())?;
    match r.end() {
        true => Ok(Value::Json(EncodedBuf::check(out))),
        false => Err("a JSON value with more after it".to_string()),
    }
}

/// A JSON member or element, in `core::variant`'s encoding, as a value: a whole number is an integer, any other
/// number a float.
pub(crate) fn from_variant(v: Encoded) -> Value {
    match variant::read(v) {
        variant::Value::Null => Value::Null,
        variant::Value::Bool(b) => Value::Bool(b),
        variant::Value::I64(i) => Value::Int(i),
        variant::Value::F64(f) => Value::Float(f),
        variant::Value::Str(s) => Value::Str(s.to_string()),
        variant::Value::Array(items) => Value::Array(items.map(from_variant).collect()),
        variant::Value::DateTime(t) => Value::Time(t),
        variant::Value::Duration(d) => Value::Duration(d),
        variant::Value::Bytes(b) => Value::Bytes(b.to_vec()),
        variant::Value::Object(_) => Value::Json(v.into()),
    }
}

/// A JSON value, in `core::variant`'s encoding, as JSON text: every member and element as it is held, in its order.
/// A float JSON has no number for is null.
pub(crate) fn json_text(json: Encoded, out: &mut Vec<u8>) {
    use crate::format::json::write_json_string;
    match variant::read(json) {
        variant::Value::Null => out.extend_from_slice(b"null"),
        variant::Value::Bool(b) => out.extend_from_slice(if b { b"true" } else { b"false" }),
        variant::Value::I64(i) | variant::Value::DateTime(i) | variant::Value::Duration(i) => {
            out.extend_from_slice(itoa::Buffer::new().format(i).as_bytes())
        }
        variant::Value::F64(f) if f.is_finite() => {
            use std::io::Write as _;
            write!(out, "{f:?}").expect("a Vec takes every write")
        }
        variant::Value::F64(_) => out.extend_from_slice(b"null"),
        variant::Value::Str(s) => write_json_string(s.as_bytes(), out),
        variant::Value::Bytes(b) => {
            out.push(b'"');
            crate::format::bytes_text::BytesForm::Base64.write(b, out);
            out.push(b'"');
        }
        variant::Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                json_text(item, out);
            }
            out.push(b']');
        }
        variant::Value::Object(entries) => {
            out.push(b'{');
            for (i, (key, member)) in entries.enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_json_string(key.as_bytes(), out);
                out.push(b':');
                json_text(member, out);
            }
            out.push(b'}');
        }
    }
}

/// `v` as it is stored: in a position, a key and a row's hash. An object for each kind but null, `{"<kind>": <value>}`,
/// and `"null"` for null. A float is spelled as serde_json spells one, a JSON value as `stored_json` writes it.
pub(crate) fn stored(v: &Value, out: &mut Vec<u8>) {
    use crate::format::json::write_json_string;
    let kind = match v {
        Value::Null => return out.extend_from_slice(br#""null""#),
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Str(_) => "str",
        Value::Bytes(_) => "bytes",
        Value::Time(_) => "time",
        Value::Duration(_) => "duration",
        Value::Array(_) => "array",
        Value::Json(_) => "json",
    };
    out.extend_from_slice(b"{\"");
    out.extend_from_slice(kind.as_bytes());
    out.extend_from_slice(b"\":");
    match v {
        Value::Null => unreachable!("written above"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Int(i) | Value::Time(i) | Value::Duration(i) => {
            out.extend_from_slice(itoa::Buffer::new().format(*i).as_bytes())
        }
        Value::Float(f) if f.is_finite() => out.extend_from_slice(zmij::Buffer::new().format_finite(*f).as_bytes()),
        Value::Float(f) if f.is_nan() => out.extend_from_slice(br#""NaN""#),
        Value::Float(f) if *f > 0.0 => out.extend_from_slice(br#""Infinity""#),
        Value::Float(_) => out.extend_from_slice(br#""-Infinity""#),
        Value::Str(s) => write_json_string(s.as_bytes(), out),
        Value::Bytes(b) => {
            out.push(b'"');
            crate::format::bytes_text::BytesForm::Base64.write(b, out);
            out.push(b'"');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                stored(item, out);
            }
            out.push(b']');
        }
        Value::Json(json) => stored_json(json.get(), out),
    }
    out.push(b'}');
}

/// A JSON value, in `core::variant`'s encoding, as it is stored: an object's members in key order, so the same value
/// is always the same text, and a float spelled as serde_json spells one, or null where JSON has no number for it.
fn stored_json(json: Encoded, out: &mut Vec<u8>) {
    use crate::format::json::write_json_string;
    match variant::read(json) {
        variant::Value::F64(f) if f.is_finite() => {
            out.extend_from_slice(zmij::Buffer::new().format_finite(f).as_bytes())
        }
        variant::Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                stored_json(item, out);
            }
            out.push(b']');
        }
        variant::Value::Object(entries) => {
            let mut entries: Vec<_> = entries.collect();
            entries.sort_unstable_by_key(|(key, _)| *key);
            out.push(b'{');
            for (i, (key, member)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_json_string(key.as_bytes(), out);
                out.push(b':');
                stored_json(member, out);
            }
            out.push(b'}');
        }
        // Every other kind is written as `json_text` writes it.
        _ => json_text(json, out),
    }
}

/// `v` as text, where a record writes no JSON of it.
fn spell(v: &Value) -> String {
    match v {
        Value::Str(s) => s.clone(),
        Value::Json(j) => {
            let mut text = Vec::new();
            json_text(j.get(), &mut text);
            String::from_utf8(text).expect("JSON is UTF-8")
        }
        other => {
            let mut text = Vec::new();
            stored(other, &mut text);
            String::from_utf8(text).expect("a stored value is UTF-8")
        }
    }
}

/// `v` in `core::variant`'s encoding.
fn put_variant(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Time(x) => variant::put_datetime(out, *x),
        Value::Duration(x) => variant::put_duration(out, *x),
        Value::Null => variant::put_null(out),
        Value::Bool(x) => variant::put_bool(out, *x),
        Value::Int(x) => variant::put_i64(out, *x),
        Value::Float(x) => variant::put_f64(out, *x),
        Value::Str(s) => variant::put_str(out, s),
        Value::Bytes(b) => variant::put_bytes(out, b),
        Value::Json(j) => out.extend_from_slice(j.get().bytes()),
        Value::Array(items) => {
            let open = variant::begin_array(out);
            for item in items {
                put_variant(out, item);
            }
            variant::end(out, open, items.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every kind of value, stored by hand, is the text serde_json wrote for it: what a position, key and hash stored
    /// before still reads the same.
    #[test]
    fn a_value_is_stored_as_serde_json_stored_it() {
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let texts = ["", "a\"b\\c", "\u{1}\u{1f}\u{7f}\n\t", "é∑😀", "</script>"];
        let documents = [
            r#"{"b":1.5,"a":[1,2.25e-7,{"z":null,"y":"x"}],"c":1e300}"#,
            r#"[0.1,-0.0,123456789012345680000,true]"#,
            r#""text""#,
        ];
        fn any(next: &mut dyn FnMut() -> u64, depth: u32, texts: &[&str], documents: &[&str]) -> Value {
            match next() % if depth > 2 { 9 } else { 10 } {
                0 => Value::Null,
                1 => Value::Bool(next().is_multiple_of(2)),
                2 => Value::Int(next() as i64),
                3 => Value::Float(f64::from_bits(next())),
                4 => Value::Float((next() % 2_000_000) as f64 / 64.0 - 1.0e4),
                5 => Value::Str(texts[(next() % texts.len() as u64) as usize].to_string()),
                6 => Value::Bytes((0..next() % 6).map(|_| next() as u8).collect()),
                7 => Value::Time(next() as i64 >> 8),
                8 => json(documents[(next() % documents.len() as u64) as usize].as_bytes()).unwrap(),
                _ => Value::Array(
                    (0..next() % 4)
                        .map(|_| any(next, depth + 1, texts, documents))
                        .collect(),
                ),
            }
        }
        for _ in 0..20_000 {
            let value = any(&mut next, 0, &texts, &documents);
            let mut ours = Vec::new();
            stored(&value, &mut ours);
            assert_eq!(
                String::from_utf8(ours).unwrap(),
                serde_json::to_string(&value).unwrap(),
                "{value:?}"
            );
        }
        for value in [
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Duration(-5),
        ] {
            let mut ours = Vec::new();
            stored(&value, &mut ours);
            assert_eq!(String::from_utf8(ours).unwrap(), serde_json::to_string(&value).unwrap());
        }
    }

    #[test]
    fn bytes_build_a_bytes_column_and_keep_through_json_as_base64() {
        let mut pool = crate::core::buffer::BufferPool::new();
        let values = [
            Value::Bytes(vec![0xde, 0xad]),
            Value::Null,
            Value::Str("3q0=".into()),
            Value::Str("not base64!".into()),
        ];
        let (c, refused) = column(&mut pool, &DataType::Bytes, &values).unwrap();
        assert_eq!(c.data_type(), DataType::Bytes);
        assert_eq!(c.var().unwrap().get(0), [0xde, 0xad]);
        assert!(!c.is_valid(1));
        assert_eq!(c.var().unwrap().get(2), [0xde, 0xad], "text in JSON is bytes in base64");
        assert_eq!(refused, [3]);
        c.reclaim(&mut pool);

        let text = serde_json::to_string(&values[0]).unwrap();
        assert_eq!(text, r#"{"bytes":"3q0="}"#);
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), values[0]);
    }

    /// A source's values convert into a declared type as a parser's do: a whole float is an integer, text that reads
    /// as a number is a number, text that reads as true or false is a bool, and a value that reads as none of these is
    /// refused.
    #[test]
    fn a_value_converts_to_its_declared_type_as_a_parser_s_does() {
        let mut pool = crate::core::buffer::BufferPool::new();
        let ints = [
            Value::Float(5.0),
            Value::Str("6".into()),
            Value::Int(7),
            Value::Str("x".into()),
            Value::Float(1.9),
        ];
        let (c, refused) = column(&mut pool, &DataType::I64, &ints).unwrap();
        let i = c.i64().unwrap();
        assert_eq!([i.values[0], i.values[1], i.values[2]], [5, 6, 7]);
        assert_eq!(refused, [3, 4]);
        c.reclaim(&mut pool);
        let bools = [
            Value::Str("true".into()),
            Value::Bool(false),
            Value::Str("maybe".into()),
        ];
        let (c, refused) = column(&mut pool, &DataType::Bool, &bools).unwrap();
        let b = c.bool().unwrap();
        assert_eq!(
            (
                crate::core::bits::get_row(b.values, 0),
                crate::core::bits::get_row(b.values, 1)
            ),
            (true, false)
        );
        assert_eq!(refused, [2]);
        c.reclaim(&mut pool);
    }

    /// `text` in `core::variant`'s encoding.
    fn encoded(text: &[u8]) -> EncodedBuf {
        match json(text).unwrap() {
            Value::Json(v) => v,
            other => panic!("not JSON: {other:?}"),
        }
    }

    #[test]
    fn a_duration_from_json_is_its_microseconds() {
        let mut pool = crate::core::buffer::BufferPool::new();
        let (c, refused) = column(
            &mut pool,
            &DataType::Duration,
            &[from_variant(encoded(b"1500000").get())],
        )
        .unwrap();
        assert_eq!(c.duration().unwrap().values[0], 1_500_000);
        assert!(refused.is_empty());
        c.reclaim(&mut pool);
    }

    #[test]
    fn json_keeps_its_members_in_key_order_and_reads_back_as_values_json_reads_it() {
        let read =
            json(br#"{"b": [1, 2.5, "x", null], "a": {"z": true, "y": null}, "c": 18446744073709551615}"#).unwrap();
        let text = serde_json::to_string(&read).unwrap();
        assert_eq!(
            text,
            r#"{"json":{"a":{"z":true},"b":[1,2.5,"x",null],"c":1.8446744073709552e+19}}"#
        );
        let back = serde_json::from_str::<Value>(&text).unwrap();
        assert_eq!(
            serde_json::to_string(&back).unwrap(),
            text,
            "read back, it is the same value"
        );
        assert_eq!(
            serde_json::from_str::<Value>(r#"{"json":{"a":1,"n":null,"a":2}}"#).unwrap(),
            json(br#"{"a":2}"#).unwrap(),
            "a null member is none, and a repeated key's last value stands"
        );
        assert_eq!(
            spell(&read),
            r#"{"b":[1,2.5,"x",null],"a":{"z":true},"c":1.8446744073709552e19}"#
        );
    }

    #[test]
    fn json_refuses_what_is_not_one_json_value() {
        assert!(json(b"{\"a\":").is_err());
        assert!(json(b"1 2").is_err());
        assert!(json(br#"{"a": 1e400}"#).is_err(), "a number no f64 holds is not lost");
        assert!(json(br#"["\ud800"]"#).is_err(), "nor is text that names no character");
        assert_eq!(
            spell(&json(br#"{"m":{},"n":[{}]}"#).unwrap()),
            r#"{"m":{},"n":[{}]}"#,
            "an empty object is kept"
        );
        assert!(json(b"\xff").is_err());
    }
}
