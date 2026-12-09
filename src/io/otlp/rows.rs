//! What an OTLP destination reads off a row, as the batch holds it: the record an OTLP receiver gives. Each value keeps
//! its type: an int is an int, a double a double, bytes are bytes, and a datetime is a time.

use std::borrow::Cow;

use crate::format::bytes_text::BytesForm;
use crate::format::row_value::{Read, RowValue};

use super::{Any, AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, MAX_DEPTH, Resource};

/// The members of the object `v` is, each handed to `field` by its name. A member `field` does not read, which it
/// answers `false`, is skipped: OTLP has nowhere to send it. No value is an object of no members, as the record's
/// JSON shows one. `what` names the object where `v` is something else.
pub(super) fn fields<'r>(
    v: RowValue<'r>,
    what: &str,
    mut field: impl FnMut(&str, RowValue<'r>) -> Result<bool, String>,
) -> Result<(), String> {
    let members = match v.read() {
        Read::Object(members) => members,
        Read::Null => Vec::new(),
        _ => return Err(format!("{what} is not an object")),
    };
    for (key, value) in members {
        field(&key, value)?;
    }
    Ok(())
}

/// The list `v` is, field `name`, each of its items read by `read`.
pub(super) fn each<'r, T>(
    v: RowValue<'r>,
    name: &str,
    read: impl FnMut(RowValue<'r>) -> Result<T, String>,
) -> Result<Vec<T>, String> {
    match v.read() {
        Read::Array(items) => items.into_iter().map(read).collect(),
        _ => Err(format!("`{name}` is not a list")),
    }
}

/// A value of any type. A datetime is its ISO 8601 text and a duration its microseconds, as the record's JSON shows
/// them.
pub(super) fn any(v: RowValue, name: &str) -> Result<AnyValue, String> {
    value(v, name, 0)
}

fn value(v: RowValue, name: &str, depth: usize) -> Result<AnyValue, String> {
    if depth > MAX_DEPTH {
        return Err(format!("`{name}` nests deeper than {MAX_DEPTH} levels"));
    }
    let value = match v.read() {
        Read::Null => None,
        Read::Bool(b) => Some(Any::Bool(b)),
        Read::I64(i) | Read::Duration(i) => Some(Any::Int(i)),
        Read::F64(d) => Some(Any::Double(d)),
        Read::Bytes(bytes) => Some(Any::Bytes(bytes.to_vec())),
        text @ (Read::Str(_) | Read::DateTime(_)) => {
            Some(Any::String(text.text().expect("a string or a datetime").into_owned()))
        }
        Read::Array(items) => Some(Any::Array(ArrayValue {
            values: (items.into_iter())
                .map(|item| value(item, name, depth + 1))
                .collect::<Result<_, _>>()?,
        })),
        Read::Object(members) => Some(Any::Kvlist(KeyValueList {
            values: key_values(members, name, depth + 1)?,
        })),
    };
    Ok(AnyValue { value })
}

fn key_values(members: Vec<(Cow<str>, RowValue)>, name: &str, depth: usize) -> Result<Vec<KeyValue>, String> {
    (members.into_iter())
        .map(|(key, v)| {
            Ok(KeyValue {
                key: key.into_owned(),
                value: Some(value(v, name, depth)?),
            })
        })
        .collect()
}

/// An object of attributes, each key to its value.
pub(super) fn attributes(v: RowValue, name: &str) -> Result<Vec<KeyValue>, String> {
    match v.read() {
        Read::Object(members) => key_values(members, name, 1),
        _ => Err(format!("`{name}` is not an object")),
    }
}

/// A row's `resource`: its resource's attributes, as an OTLP receiver's `__source.resource` holds them.
pub(super) fn resource(v: RowValue) -> Result<Resource, String> {
    Ok(Resource {
        attributes: attributes(v, "resource")?,
        dropped_attributes_count: 0,
    })
}

/// A row's `scope`: its instrumentation scope's `name`, `version` and `attributes`, as an OTLP receiver's
/// `__source.scope` fields hold them.
pub(super) fn scope(v: RowValue) -> Result<InstrumentationScope, String> {
    let mut scope = InstrumentationScope::default();
    fields(v, "`scope`", |key, v| {
        match key {
            "name" => scope.name = text(v, "scope.name")?,
            "version" => scope.version = text(v, "scope.version")?,
            "attributes" => scope.attributes = attributes(v, "scope.attributes")?,
            _ => return Ok(false),
        }
        Ok(true)
    })?;
    Ok(scope)
}

pub(super) fn text(v: RowValue, name: &str) -> Result<String, String> {
    match v.read() {
        Read::Str(text) => Ok(text.into_owned()),
        _ => Err(format!("`{name}` is not a string")),
    }
}

/// An integer, or decimal text.
pub(super) fn int<T: TryFrom<i128>>(v: RowValue, name: &str) -> Result<T, String> {
    integer(v).ok_or_else(|| format!("`{name}` is not an integer in range"))
}

/// Reads an integer in `T`'s range from an int, a duration's microseconds or decimal text.
pub(crate) fn integer<T: TryFrom<i128>>(v: RowValue) -> Option<T> {
    let n: i128 = match v.read() {
        Read::I64(i) | Read::Duration(i) => i.into(),
        Read::Str(text) => text.parse().ok()?,
        _ => return None,
    };
    T::try_from(n).ok()
}

/// A double: a number, or text, as NaN and the infinities are written.
pub(super) fn double(v: RowValue, name: &str) -> Result<f64, String> {
    number(v).ok_or_else(|| format!("`{name}` is not a number"))
}

/// Reads a number from a double, an int, a duration's microseconds, or text, including the text forms of NaN and the
/// infinities. A double keeps its bits, so a NaN that marks a series stale stays one.
pub(crate) fn number(v: RowValue) -> Option<f64> {
    match v.read() {
        Read::F64(d) => Some(d),
        Read::I64(i) | Read::Duration(i) => Some(i as f64),
        Read::Str(text) => match &*text {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            number => number.parse().ok(),
        },
        _ => None,
    }
}

pub(super) fn bool(v: RowValue, name: &str) -> Result<bool, String> {
    match v.read() {
        Read::Bool(b) => Ok(b),
        _ => Err(format!("`{name}` is not true or false")),
    }
}

/// An enum field: its number, or the name of one of `values`.
pub(super) fn enumerated(v: RowValue, name: &str, values: &[&str]) -> Result<i32, String> {
    enum_number(v, values).ok_or_else(|| format!("`{name}` is not one of its enum's numbers or names"))
}

fn enum_number(v: RowValue, values: &[&str]) -> Option<i32> {
    match v.read() {
        Read::Str(text) => match values.iter().position(|v| *v == text) {
            Some(n) => i32::try_from(n).ok(),
            None => text.parse().ok(),
        },
        Read::I64(i) => i32::try_from(i).ok(),
        _ => None,
    }
}

/// Reads `aggregationTemporality` as [`enumerated`] reads an enum, by number or by name.
pub(crate) fn temporality(v: RowValue) -> Option<i32> {
    enum_number(v, super::metrics::TEMPORALITIES)
}

/// A datetime, as nanoseconds since the epoch: a time, or its text, to the microsecond.
pub(super) fn time(v: RowValue, name: &str) -> Result<u64, String> {
    (micros(v).and_then(|us| u64::try_from(us).ok()))
        .and_then(|us| us.checked_mul(1000))
        .ok_or_else(|| format!("`{name}` is not a datetime after 1970"))
}

/// Reads a datetime as microseconds since the epoch, from a time or from text in a form a datetime is written in.
pub(crate) fn micros(v: RowValue) -> Option<i64> {
    match v.read() {
        Read::DateTime(micros) => Some(micros),
        Read::Str(text) => crate::ops::timeparse::parse_auto(&text),
        _ => None,
    }
}

/// A trace ID, 16 bytes, or as hex.
pub(super) fn trace_id(v: RowValue, name: &str) -> Result<Vec<u8>, String> {
    sized(id(v, name)?, 16, name)
}

/// A span ID, 8 bytes, or as hex.
pub(super) fn span_id(v: RowValue, name: &str) -> Result<Vec<u8>, String> {
    sized(id(v, name)?, 8, name)
}

fn id(v: RowValue, name: &str) -> Result<Vec<u8>, String> {
    match v.read() {
        Read::Bytes(bytes) => Ok(bytes.to_vec()),
        Read::Str(text) => BytesForm::Hex
            .bytes(text.as_bytes())
            .ok_or_else(|| format!("`{name}` is not hex")),
        _ => Err(format!("`{name}` is not a string")),
    }
}

fn sized(bytes: Vec<u8>, len: usize, name: &str) -> Result<Vec<u8>, String> {
    if bytes.len() != len {
        return Err(format!("`{name}` is not {} hex digits", 2 * len));
    }
    Ok(bytes)
}

/// A count: a whole number from 0.
pub(super) fn count(v: RowValue, name: &str) -> Result<u64, String> {
    whole(double(v, name)?, name)
}

/// A list of counts.
pub(super) fn counts(v: RowValue, name: &str) -> Result<Vec<u64>, String> {
    each(v, name, |v| count(v, name))
}

/// A count past what a u64 holds is the largest it holds: a double of a count near `u64::MAX` rounds up past it.
fn whole(n: f64, name: &str) -> Result<u64, String> {
    if !(n >= 0.0 && n.fract() == 0.0) {
        return Err(format!("`{name}` is not a whole count"));
    }
    Ok(n as u64)
}

/// A list of numbers.
pub(super) fn doubles(v: RowValue, name: &str) -> Result<Vec<f64>, String> {
    each(v, name, |v| {
        double(v, name).map_err(|_| format!("`{name}` is not a list of numbers"))
    })
}

/// A list of objects, each read by `read`. A null is an object of no fields, as a row writes an empty one.
pub(super) fn objects<'r, T: Default>(
    v: RowValue<'r>,
    name: &str,
    mut read: impl FnMut(&str, RowValue<'r>, &mut T) -> Result<bool, String>,
) -> Result<Vec<T>, String> {
    each(v, name, |v| {
        let mut item = T::default();
        if v.is_null() {
            return Ok(item);
        }
        fields(v, &format!("an item of `{name}`"), |key, v| read(key, v, &mut item))?;
        Ok(item)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::column::Scalar;
    use crate::format::row_value::variant_of;

    fn read(json: &str) -> AnyValue {
        any(RowValue::Variant(variant_of(json).get()), "v").unwrap()
    }

    fn of(value: Any) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    /// Each value keeps the type its JSON writes: a variant's double is written with a fraction, its int without.
    #[test]
    fn a_value_is_typed_as_its_json_writes_it() {
        assert_eq!(read("1"), of(Any::Int(1)));
        assert_eq!(read("-9223372036854775808"), of(Any::Int(i64::MIN)));
        assert_eq!(read("1.0"), of(Any::Double(1.0)));
        assert_eq!(read("1e3"), of(Any::Double(1000.0)));
        assert_eq!(read("18446744073709551616"), of(Any::Double(18446744073709551616.0)));
        assert_eq!(read("true"), of(Any::Bool(true)));
        assert_eq!(read(r#""a""#), of(Any::String("a".into())));
        assert_eq!(read("null"), AnyValue { value: None });
        assert_eq!(
            read(r#"[1,"a"]"#),
            of(Any::Array(ArrayValue {
                values: vec![of(Any::Int(1)), of(Any::String("a".into()))]
            }))
        );
        assert_eq!(
            read(r#"{"a":1,"b":null}"#),
            of(Any::Kvlist(KeyValueList {
                values: vec![KeyValue {
                    key: "a".into(),
                    value: Some(of(Any::Int(1)))
                }]
            })),
            "a null member is none"
        );
    }

    /// A datetime is its ISO 8601 text and a duration its microseconds, as the record's JSON shows them; bytes
    /// stay bytes, and NaN stays NaN.
    #[test]
    fn a_value_of_the_batch_keeps_its_type() {
        let scalar = |s: Scalar| any(RowValue::Scalar(&s), "v").unwrap();
        assert_eq!(
            scalar(Scalar::DateTime(1_500)),
            of(Any::String("1970-01-01T00:00:00.001500Z".into()))
        );
        assert_eq!(scalar(Scalar::Duration(1_500)), of(Any::Int(1_500)));
        assert_eq!(scalar(Scalar::Bytes(vec![0, 0xff])), of(Any::Bytes(vec![0, 0xff])));
        let stale = crate::io::prometheus::STALE;
        assert!(matches!(
            scalar(Scalar::F64(stale)).value,
            Some(Any::Double(d)) if d.to_bits() == stale.to_bits()
        ));
        assert!(matches!(
            scalar(Scalar::F64(f64::NEG_INFINITY)).value,
            Some(Any::Double(d)) if d == f64::NEG_INFINITY
        ));
    }

    /// A duration reads as its microseconds both as a number and as an integer, as the record's JSON shows the
    /// duration.
    #[test]
    fn a_duration_reads_as_its_microseconds() {
        let duration = Scalar::Duration(1_500);
        assert_eq!(double(RowValue::Scalar(&duration), "v"), Ok(1_500.0));
        assert_eq!(int::<u32>(RowValue::Scalar(&duration), "v"), Ok(1_500));
    }

    #[test]
    fn a_value_too_deep_is_refused() {
        let deep = format!("{}{}", "[".repeat(MAX_DEPTH + 2), "]".repeat(MAX_DEPTH + 2));
        assert!(any(RowValue::Variant(variant_of(&deep).get()), "v").is_err());
    }

    #[test]
    fn a_count_is_whole_and_from_zero() {
        let count = |json: &str| super::count(RowValue::Variant(variant_of(json).get()), "n");
        assert_eq!(count("3.0"), Ok(3));
        assert_eq!(count("0"), Ok(0));
        assert!(count("-1").is_err());
        assert!(count("1.5").is_err());
        assert_eq!(
            count("18446744073709551615"),
            Ok(u64::MAX),
            "a u64's largest, as a double rounds it"
        );
    }

    #[test]
    fn a_time_is_nanoseconds_to_the_microsecond() {
        let time = |json: &str| super::time(RowValue::Variant(variant_of(json).get()), "t");
        assert_eq!(time(r#""2023-11-14T22:13:20.123456Z""#), Ok(1_700_000_000_123_456_000));
        assert!(time("1").is_err());
        assert!(time(r#""1969-12-31T23:59:59Z""#).is_err());
        assert!(
            time(r#""9999-12-31T23:59:59Z""#).is_err(),
            "past what nanoseconds in a u64 hold"
        );
    }

    #[test]
    fn an_id_is_its_length_in_hex() {
        let trace = |json: &str| trace_id(RowValue::Variant(variant_of(json).get()), "traceId");
        assert_eq!(trace(&format!(r#""{}""#, "01".repeat(16))), Ok(vec![1; 16]));
        assert!(trace(&format!(r#""{}""#, "01".repeat(8))).is_err());
        assert!(trace(r#""zz""#).is_err());
    }
}
