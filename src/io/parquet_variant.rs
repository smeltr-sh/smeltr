//! A variant (`core::variant`) in Parquet's variant encoding, as an Iceberg `variant` column holds it: a metadata
//! buffer, the dictionary of every key in the value, and the value itself
//! (<https://github.com/apache/parquet-format/blob/master/VariantEncoding.md>). A table may ask for a variant's
//! common keys in typed columns, shredded
//! (<https://github.com/apache/parquet-format/blob/master/VariantShredding.md>).
//!
//! Each of a variant's values takes the variant type that holds it exactly: a time is a timestamp with time zone in
//! microseconds, bytes are binary, and a span, which the encoding has no type for, is its count of microseconds.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, BooleanArray, StructArray};
use arrow_schema::{ArrowError, DataType as Arrow, Field, Fields, TimeUnit};
use arrow_select::nullif::nullif;
use arrow_select::zip::zip;
use parquet_variant::Variant;
use parquet_variant_compute::{VariantArray, shred_variant, unshred_variant};

use crate::core::variant::{self, Encoded, Value};

/// The encoding's version this writes.
const VERSION: u8 = 1;

/// The basic types, in a value's header's lowest two bits.
const PRIMITIVE: u8 = 0;
const SHORT_STRING: u8 = 1;
const OBJECT: u8 = 2;
const ARRAY: u8 = 3;

/// The primitive types this writes, in a primitive's header above its basic type.
const NULL: u8 = 0;
const TRUE: u8 = 1;
const FALSE: u8 = 2;
const INT64: u8 = 6;
const DOUBLE: u8 = 7;
const TIMESTAMP_MICROS: u8 = 12;
const BINARY: u8 = 15;
const STRING: u8 = 16;

/// The longest string a short string holds.
const SHORT_STRING_MAX: usize = 63;

/// The variant `b` as its metadata and its value.
pub(crate) fn encode(b: Encoded) -> (Vec<u8>, Vec<u8>) {
    let mut keys = BTreeMap::new();
    collect_keys(b, &mut keys);
    // Sorted, so the metadata says so and a reader may search it.
    for (id, slot) in keys.values_mut().enumerate() {
        *slot = id as u32;
    }
    let metadata = metadata(&keys);
    let mut value = Vec::with_capacity(b.bytes().len());
    put_value(b, &keys, &mut value);
    (metadata, value)
}

/// The variants of `group`, a file's variant group, whole, as a group of `fields` (`parquet::variant_group`). A file may
/// hold them shredded, a part of each value in typed columns
/// (<https://github.com/apache/parquet-format/blob/master/VariantShredding.md>).
pub(crate) fn whole(group: &ArrayRef, fields: &Fields) -> Result<ArrayRef, ArrowError> {
    let variants = converted(group, unshred_variant)?;
    let nulls = variants.nulls().cloned();
    let parts = parts(&(Arc::new(variants) as ArrayRef))?.map(|part| Arc::new(part) as ArrayRef);
    Ok(Arc::new(StructArray::try_new(fields.clone(), parts.into(), nulls)?))
}

/// The metadata and value of each variant of `group`.
fn parts(group: &ArrayRef) -> Result<[BinaryArray; 2], ArrowError> {
    let part = |name| match group.as_struct().column_by_name(name) {
        Some(part) => arrow_cast::cast(part, &Arrow::Binary).map(|part| part.as_binary().clone()),
        None => Ok(BinaryArray::new_null(group.len())),
    };
    Ok([part("metadata")?, part("value")?])
}

/// The variants of `group` as `convert` makes them, but for each the library cannot read, which stays whole. The
/// library panics on a time past the year 262142, which Parquet and smeltr hold. Err when it cannot read what a
/// shredded variant holds beside its typed columns.
fn converted(
    group: &ArrayRef,
    convert: impl Fn(&VariantArray) -> Result<VariantArray, ArrowError>,
) -> Result<StructArray, ArrowError> {
    let [metadata, value] = parts(group)?;
    let reads = |row| Variant::try_new(metadata.value(row), value.value(row)).is_ok();
    let unread: BooleanArray = (0..group.len())
        .map(|row| Some(group.is_valid(row) && value.is_valid(row) && !reads(row)))
        .collect();
    let read = VariantArray::try_new(&nullif(group, &unread)?)?;
    let typed = |row| read.typed_value_column().is_some_and(|typed| typed.is_valid(row));
    if let Some(row) = (0..group.len()).find(|&row| unread.value(row) && typed(row)) {
        return Err(ArrowError::CastError(format!(
            "the shredded variant of row {row} does not read"
        )));
    }
    let (fields, mut columns, _) = convert(&read)?.into_inner().into_parts();
    let (at, field) = fields.find("value").expect("a variant group's value");
    columns[at] = zip(&unread, &arrow_cast::cast(&value, field.data_type())?, &columns[at])?;
    StructArray::try_new(fields, columns, group.nulls().cloned())
}

/// The variants of `group`, a whole variant group, shredded: the parts of each that fit `shape` in typed columns.
pub(crate) fn shredded(group: &ArrayRef, shape: &Arrow) -> ArrayRef {
    Arc::new(converted(group, |variants| shred_variant(variants, shape)).expect("a shape of `shape`'s"))
}

/// The type to shred variants like the first `rows` of `groups`, whole variant groups, into; `None` when they are best
/// whole. It adds up to `columns` Parquet columns to the file, and takes those it adds from `columns`. As in Iceberg's
/// own writer, a key gets a typed column when a tenth of the sampled variants hold it, always as one type. The
/// commonest keys go first.
pub(crate) fn shape<'a>(groups: impl Iterator<Item = &'a ArrayRef>, rows: usize, columns: &mut usize) -> Option<Arrow> {
    let mut seen = Seen::default();
    let mut left = rows;
    for group in groups {
        let [metadata, value] = parts(group).expect("a variant group");
        for row in (0..left.min(group.len())).filter(|&row| group.is_valid(row)) {
            // One the library cannot read stays whole (`converted`).
            if let Ok(v) = Variant::try_new(metadata.value(row), value.value(row)) {
                seen.add(&v);
            }
        }
        left = left.saturating_sub(group.len());
    }
    seen.shape(seen.values.div_ceil(10), columns)
}

/// The most keys of one object that are counted, as in Iceberg's own writer, so the count's memory has a limit.
const MOST_KEYS: usize = 1000;

/// What a sample of variants holds at one place.
#[derive(Default)]
struct Seen {
    /// How many values, nulls aside.
    values: usize,
    kind: Kind,
}

#[derive(Default)]
enum Kind {
    #[default]
    Nothing,
    Scalar(Arrow),
    Array(Box<Seen>),
    Object(BTreeMap<String, Seen>),
    /// Values of several kinds, or of a type smeltr never writes, which stay whole.
    Mixed,
}

impl Seen {
    fn add(&mut self, v: &Variant) {
        if matches!(v, Variant::Null) {
            return;
        }
        self.values += 1;
        if matches!(self.kind, Kind::Nothing) {
            self.kind = match v {
                Variant::List(_) => Kind::Array(Box::default()),
                Variant::Object(_) => Kind::Object(BTreeMap::new()),
                scalar => scalar_type(scalar).map_or(Kind::Mixed, Kind::Scalar),
            };
        }
        match (&mut self.kind, v) {
            (Kind::Array(element), Variant::List(items)) => items.iter().for_each(|item| element.add(&item)),
            (Kind::Object(fields), Variant::Object(entries)) => {
                for (key, value) in entries.iter() {
                    if fields.len() < MOST_KEYS || fields.contains_key(key) {
                        fields.entry(key.to_string()).or_default().add(&value);
                    }
                }
            }
            (Kind::Scalar(ty), v) if scalar_type(v).as_ref() == Some(ty) => {}
            (kind, _) => *kind = Kind::Mixed,
        }
    }

    /// The type of the typed column, or columns, for what is here, beside which one more column holds the values that
    /// do not fit. A key fewer than `least` values hold is left out.
    fn shape(&self, least: usize, columns: &mut usize) -> Option<Arrow> {
        let mut left = columns.checked_sub(1)?;
        let shape = match &self.kind {
            Kind::Nothing | Kind::Mixed => return None,
            Kind::Scalar(ty) => {
                left = left.checked_sub(1)?;
                ty.clone()
            }
            Kind::Array(element) => {
                let element = Field::new("element", element.shape(least, &mut left)?, false);
                Arrow::List(Arc::new(element))
            }
            Kind::Object(fields) => {
                let mut fields: Vec<_> = fields.iter().filter(|(_, seen)| seen.values >= least).collect();
                fields.sort_by_key(|(_, seen)| std::cmp::Reverse(seen.values));
                let shredded: Fields = (fields.into_iter())
                    .filter_map(|(key, seen)| Some(Field::new(key, seen.shape(least, &mut left)?, true)))
                    .collect();
                if shredded.is_empty() {
                    return None;
                }
                Arrow::Struct(shredded)
            }
        };
        *columns = left;
        Some(shape)
    }
}

/// The type of the column that holds scalars like `v`, for the types smeltr writes. Integers of every width share one.
fn scalar_type(v: &Variant) -> Option<Arrow> {
    Some(match v {
        Variant::BooleanTrue | Variant::BooleanFalse => Arrow::Boolean,
        Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => Arrow::Int64,
        Variant::Double(_) => Arrow::Float64,
        Variant::TimestampMicros(_) => Arrow::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        Variant::Binary(_) => Arrow::Binary,
        Variant::String(_) | Variant::ShortString(_) => Arrow::Utf8,
        _ => return None,
    })
}

fn collect_keys<'a>(b: Encoded<'a>, keys: &mut BTreeMap<&'a str, u32>) {
    match variant::read(b) {
        Value::Array(items) => items.for_each(|item| collect_keys(item, keys)),
        Value::Object(entries) => {
            for (key, value) in entries {
                keys.insert(key, 0);
                collect_keys(value, keys);
            }
        }
        _ => {}
    }
}

/// The metadata of a dictionary of `keys`, sorted.
fn metadata(keys: &BTreeMap<&str, u32>) -> Vec<u8> {
    let bytes: usize = keys.keys().map(|k| k.len()).sum();
    let size = width(bytes.max(keys.len()));
    let mut out = vec![VERSION | 1 << 4 | (size as u8 - 1) << 6];
    put_uint(&mut out, keys.len(), size);
    let mut offset = 0;
    put_uint(&mut out, 0, size);
    for key in keys.keys() {
        offset += key.len();
        put_uint(&mut out, offset, size);
    }
    for key in keys.keys() {
        out.extend_from_slice(key.as_bytes());
    }
    out
}

fn put_value(b: Encoded, keys: &BTreeMap<&str, u32>, out: &mut Vec<u8>) {
    let primitive = |out: &mut Vec<u8>, ty: u8| out.push(ty << 2 | PRIMITIVE);
    match variant::read(b) {
        Value::Null => primitive(out, NULL),
        Value::Bool(true) => primitive(out, TRUE),
        Value::Bool(false) => primitive(out, FALSE),
        Value::I64(v) | Value::Duration(v) => {
            primitive(out, INT64);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::F64(v) => {
            primitive(out, DOUBLE);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::DateTime(v) => {
            primitive(out, TIMESTAMP_MICROS);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Str(s) if s.len() <= SHORT_STRING_MAX => {
            out.push((s.len() as u8) << 2 | SHORT_STRING);
            out.extend_from_slice(s.as_bytes());
        }
        Value::Str(s) => {
            primitive(out, STRING);
            out.extend_from_slice(&(s.len() as u32).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Bytes(v) => {
            primitive(out, BINARY);
            out.extend_from_slice(&(v.len() as u32).to_le_bytes());
            out.extend_from_slice(v);
        }
        Value::Array(items) => {
            let values: Vec<Vec<u8>> = items.map(|item| value_of(item, keys)).collect();
            let large = values.len() > u8::MAX as usize;
            let size = width(values.iter().map(Vec::len).sum());
            out.push(((size as u8 - 1) | u8::from(large) << 2) << 2 | ARRAY);
            put_uint(out, values.len(), if large { 4 } else { 1 });
            put_offsets(out, &values, size);
            values.iter().for_each(|v| out.extend_from_slice(v));
        }
        Value::Object(entries) => {
            // Its fields are listed by key, as the encoding asks; their values may lie in any order.
            let mut fields: Vec<(&str, Vec<u8>)> = entries.map(|(k, v)| (k, value_of(v, keys))).collect();
            fields.sort_by(|a, b| a.0.cmp(b.0));
            let large = fields.len() > u8::MAX as usize;
            let id_size = width(keys.len().saturating_sub(1));
            let size = width(fields.iter().map(|(_, v)| v.len()).sum());
            out.push(((size as u8 - 1) | (id_size as u8 - 1) << 2 | u8::from(large) << 4) << 2 | OBJECT);
            put_uint(out, fields.len(), if large { 4 } else { 1 });
            for (key, _) in &fields {
                put_uint(out, keys[key] as usize, id_size);
            }
            let values: Vec<Vec<u8>> = fields.into_iter().map(|(_, v)| v).collect();
            put_offsets(out, &values, size);
            values.iter().for_each(|v| out.extend_from_slice(v));
        }
    }
}

fn value_of(b: Encoded, keys: &BTreeMap<&str, u32>) -> Vec<u8> {
    let mut out = Vec::new();
    put_value(b, keys, &mut out);
    out
}

/// Each of `values`' start, and the end of the last, each in `size` bytes.
fn put_offsets(out: &mut Vec<u8>, values: &[Vec<u8>], size: usize) {
    let mut offset = 0;
    put_uint(out, 0, size);
    for v in values {
        offset += v.len();
        put_uint(out, offset, size);
    }
}

/// The fewest bytes, one to four, that hold `max`.
fn width(max: usize) -> usize {
    match max {
        0..=0xff => 1,
        0x100..=0xffff => 2,
        0x1_0000..=0xff_ffff => 3,
        _ => 4,
    }
}

fn put_uint(out: &mut Vec<u8>, v: usize, size: usize) {
    out.extend_from_slice(&(v as u32).to_le_bytes()[..size]);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A variant built by `build`, in this crate's encoding.
    fn own(build: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut out = Vec::new();
        build(&mut out);
        out
    }

    /// The value as JSON-like text, as arrow-rs's reader of the encoding reads it: what a reader of the spec sees.
    /// Panics where the encoding is invalid, or its dictionary is not sorted, as its header says.
    pub(crate) fn read(metadata: &[u8], value: &[u8]) -> String {
        use parquet_variant::VariantMetadata;
        let dictionary = VariantMetadata::try_new(metadata).expect("valid metadata");
        assert!(dictionary.is_sorted(), "the dictionary is sorted, as its header says");
        let v = match Variant::try_new(metadata, value) {
            // A time past the year 262142, which the reader does not hold: the bytes stand for the variant.
            Err(ArrowError::CastError(_)) => return format!("unread {value:?}"),
            v => v.expect("a valid variant"),
        };

        fn text(v: &Variant<'_, '_>) -> String {
            match v {
                Variant::Null => "null".into(),
                Variant::BooleanTrue => "true".into(),
                Variant::BooleanFalse => "false".into(),
                Variant::Int64(n) => n.to_string(),
                Variant::Double(f) => format!("{f:?}"),
                Variant::TimestampMicros(t) => format!("ts:{}", t.timestamp_micros()),
                Variant::Binary(b) => format!("bin:{b:?}"),
                Variant::String(s) => format!("{s:?}"),
                Variant::ShortString(s) => format!("{:?}", s.as_str()),
                Variant::List(items) => format!("[{}]", items.iter().map(|i| text(&i)).collect::<Vec<_>>().join(",")),
                Variant::Object(fields) => {
                    let fields: Vec<String> = fields.iter().map(|(k, v)| format!("{k}:{}", text(&v))).collect();
                    format!("{{{}}}", fields.join(","))
                }
                other => panic!("a type this writer never writes: {other:?}"),
            }
        }
        text(&v)
    }

    fn encoded(b: &[u8]) -> String {
        let (metadata, value) = encode(variant::Encoded::check(b));
        read(&metadata, &value)
    }

    #[test]
    fn each_value_takes_the_variant_type_that_holds_it() {
        assert_eq!(encoded(&own(variant::put_null)), "null");
        assert_eq!(encoded(&own(|o| variant::put_bool(o, true))), "true");
        assert_eq!(encoded(&own(|o| variant::put_bool(o, false))), "false");
        assert_eq!(encoded(&own(|o| variant::put_i64(o, -7))), "-7");
        assert_eq!(encoded(&own(|o| variant::put_f64(o, 1.5))), "1.5");
        assert_eq!(encoded(&own(|o| variant::put_datetime(o, 1_000_001))), "ts:1000001");
        assert_eq!(encoded(&own(|o| variant::put_duration(o, 90))), "90");
        assert_eq!(encoded(&own(|o| variant::put_bytes(o, &[0, 1]))), "bin:[0, 1]");
        assert_eq!(encoded(&own(|o| variant::put_str(o, "hi"))), "\"hi\"");
        let long = "x".repeat(64);
        let (_, value) = encode(variant::Encoded::check(&own(|o| variant::put_str(o, &long))));
        assert_eq!(value[0], STRING << 2, "a string past 63 bytes is no short string");
        assert_eq!(encoded(&own(|o| variant::put_str(o, &long))), format!("{long:?}"));
    }

    #[test]
    fn an_object_lists_its_fields_by_key_and_an_array_keeps_its_order() {
        let b = own(|o| {
            let outer = variant::begin_object(o);
            variant::put_key(o, "z");
            let list = variant::begin_array(o);
            variant::put_i64(o, 2);
            variant::put_null(o);
            variant::put_str(o, "b");
            variant::end(o, list, 3);
            variant::put_key(o, "a");
            let inner = variant::begin_object(o);
            variant::put_key(o, "z");
            variant::put_bool(o, true);
            variant::end(o, inner, 1);
            variant::end(o, outer, 2);
        });
        assert_eq!(encoded(&b), "{a:{z:true},z:[2,null,\"b\"]}");
    }

    #[test]
    fn a_wide_container_takes_wider_offsets_and_counts() {
        let b = own(|o| {
            let list = variant::begin_array(o);
            for i in 0..300 {
                variant::put_str(o, &format!("{i:0>60}"));
            }
            variant::end(o, list, 300);
        });
        let (metadata, value) = encode(variant::Encoded::check(&b));
        assert_eq!(value[0] >> 2 >> 2 & 1, 1, "more than 255 elements is large");
        assert_eq!((value[0] >> 2 & 3) + 1, 2, "offsets past 255 bytes take two");
        let text = read(&metadata, &value);
        assert!(text.starts_with(&format!("[{:?},", format!("{:0>60}", 0))));
        assert!(text.ends_with(&format!("{:?}]", format!("{:0>60}", 299))));

        let b = own(|o| {
            let object = variant::begin_object(o);
            for i in 0..300 {
                variant::put_key(o, &format!("k{i:03}"));
                variant::put_i64(o, i);
            }
            variant::end(o, object, 300);
        });
        let (metadata, value) = encode(variant::Encoded::check(&b));
        assert_eq!((value[0] >> 2 >> 2 & 3) + 1, 2, "300 keys take two-byte ids");
        assert!(read(&metadata, &value).ends_with("k299:299}"));
    }

    /// A variant group of `values`.
    pub(crate) fn group(values: impl IntoIterator<Item = Variant<'static, 'static>>) -> ArrayRef {
        VariantArray::from_iter(values).into()
    }

    /// The JSON objects `docs`, as a variant group.
    pub(crate) fn docs(docs: &[&str]) -> ArrayRef {
        let docs = arrow_array::StringArray::from(docs.to_vec());
        parquet_variant_compute::json_to_variant(&(Arc::new(docs) as ArrayRef))
            .unwrap()
            .into()
    }

    fn object(fields: &[(&str, Arrow)]) -> Arrow {
        Arrow::Struct(fields.iter().map(|(k, ty)| Field::new(*k, ty.clone(), true)).collect())
    }

    #[test]
    fn a_shape_holds_each_common_key_of_one_type() {
        let mut docs_of = vec![r#"{"n":1,"s":"a","mixed":1,"in":{"n":1},"list":[1,2]}"#; 10];
        docs_of.push(r#"{"n":70000,"mixed":"x","rare":1,"nothing":null}"#);
        let sample = docs(&docs_of);
        let expected = object(&[
            ("n", Arrow::Int64),
            ("in", object(&[("n", Arrow::Int64)])),
            (
                "list",
                Arrow::List(Arc::new(Field::new("element", Arrow::Int64, false))),
            ),
            ("s", Arrow::Utf8),
        ]);
        let mut columns = 100;
        // `rare` is in one of 11 values, and a key needs two to be in a tenth of them.
        assert_eq!(shape([&sample].into_iter(), 11, &mut columns), Some(expected.clone()));
        // The group's own, two for each scalar, and one for each object and list around one.
        assert_eq!(columns, 100 - 1 - 2 - 3 - 3 - 2);
        let shredded = shredded(&sample, &expected);
        let whole = unshred_variant(&VariantArray::try_new(&shredded).unwrap()).unwrap();
        // As JSON, because an integer's typed column has one width.
        let json = |group: ArrayRef| parquet_variant_compute::variant_to_json(&group).unwrap();
        assert_eq!(json(whole.into()), json(sample));
    }

    #[test]
    fn a_shape_takes_the_commonest_keys_its_columns_hold() {
        let sample = docs(&[r#"{"a":1,"b":1,"c":{"d":1}}"#, r#"{"b":1}"#]);
        for (most, keys) in [(2, None), (3, Some(vec!["b"])), (5, Some(vec!["b", "a"]))] {
            let mut columns = most;
            let taken = shape([&sample].into_iter(), 2, &mut columns).map(|shape| match shape {
                Arrow::Struct(fields) => fields.iter().map(|f| f.name().clone()).collect::<Vec<_>>(),
                other => panic!("{other}"),
            });
            assert_eq!(taken, keys.map(|keys| keys.into_iter().map(String::from).collect()));
            assert_eq!(columns, if most == 2 { 2 } else { 0 });
        }
    }

    #[test]
    fn a_variant_the_library_cannot_read_stays_whole() {
        let object = |a: i64, time: i64| {
            own(|o| {
                let object = variant::begin_object(o);
                variant::put_key(o, "a");
                variant::put_i64(o, a);
                variant::put_key(o, "t");
                variant::put_datetime(o, time);
                variant::end(o, object, 2);
            })
        };
        // The year 294247 is past the last the library's time holds, and Parquet holds it.
        let rows = [object(1, 0), object(2, i64::MAX), object(3, i64::MIN)];
        let (metadata, value): (Vec<_>, Vec<_>) = rows.iter().map(|b| encode(Encoded::check(b))).unzip();
        let column =
            |part: &[Vec<u8>]| -> ArrayRef { Arc::new(BinaryArray::from_iter(part.iter().map(Some).chain([None]))) };
        let Arrow::Struct(fields) = crate::io::parquet::variant_group() else {
            unreachable!("a variant group is a struct")
        };
        let nullable: Fields = fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect();
        let group: ArrayRef = Arc::new(StructArray::new(
            nullable,
            vec![column(&metadata), column(&value)],
            Some(vec![true, true, true, false].into()),
        ));
        let shape = shape([&group].into_iter(), 4, &mut 100).expect("the shape of the row that reads");
        let shredded = shredded(&group, &shape);
        let typed = shredded.as_struct().column_by_name("typed_value").unwrap();
        let left = shredded.as_struct().column_by_name("value").unwrap();
        assert_eq!(
            (0..4).map(|row| typed.is_valid(row)).collect::<Vec<_>>(),
            [true, false, false, false]
        );
        assert_eq!(
            (0..4).map(|row| left.is_valid(row)).collect::<Vec<_>>(),
            [false, true, true, false]
        );

        let whole = whole(&shredded, &fields).unwrap();
        let [read_metadata, read_value] = parts(&whole).unwrap();
        for row in 0..3 {
            let back = read(read_metadata.value(row), read_value.value(row));
            assert_eq!(back, read(&metadata[row], &value[row]));
        }
        assert!(whole.is_null(3));

        // Beside typed columns, which would be lost if it stayed whole, it is refused.
        let (fields_of, mut columns, nulls) = shredded.as_struct().clone().into_parts();
        let (at, field) = fields_of.find("value").unwrap();
        let unread = column(&[value[1].clone(), value[1].clone(), value[1].clone()]);
        columns[at] = arrow_cast::cast(&unread, field.data_type()).unwrap();
        let mixed: ArrayRef = Arc::new(StructArray::new(fields_of.clone(), columns, nulls));
        assert!(super::whole(&mixed, &fields).is_err());
    }

    fn shape_of(sample: ArrayRef) -> Option<Arrow> {
        shape([&sample].into_iter(), 100, &mut 100)
    }

    #[test]
    fn a_shape_counts_a_thousand_keys_and_only_the_rows_asked_for() {
        // Every key is as common as the others, and those past the first thousand go uncounted.
        let keys: Vec<String> = (0..1001).map(|i| format!("\"k{i:04}\":1")).collect();
        let sample = docs(&[&format!("{{{}}}", keys.join(","))]);
        let Some(Arrow::Struct(fields)) = shape([&sample].into_iter(), 1, &mut 5000) else {
            panic!("an object's shape")
        };
        assert_eq!((fields.len(), fields.last().unwrap().name().as_str()), (1000, "k0999"));

        let groups = [docs(&[r#"{"a":1}"#]), docs(&[r#"{"b":1}"#, r#"{"c":1}"#])];
        let taken = shape(groups.iter(), 2, &mut 100);
        assert_eq!(taken, Some(object(&[("a", Arrow::Int64), ("b", Arrow::Int64)])));
    }

    #[test]
    fn values_of_no_one_type_have_no_shape() {
        for values in [
            vec![],
            vec![Variant::Null],
            vec![Variant::from(1i64), Variant::from("x")],
        ] {
            assert_eq!(shape_of(group(values)), None);
        }
        assert_eq!(
            shape_of(group([Variant::Null, Variant::from(1.5)])),
            Some(Arrow::Float64)
        );
        // smeltr writes no decimal, and one is left as it is.
        let decimal = parquet_variant::VariantDecimal4::try_new(15, 1).unwrap();
        assert_eq!(shape_of(group([Variant::from(decimal)])), None);
    }
}
