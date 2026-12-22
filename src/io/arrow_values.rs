//! The columns of a table's data file, as values: each cell as the [`Value`] that holds it.
//!
//! | column | value |
//! |---|---|
//! | an integer, a float, a boolean, a string, bytes | itself |
//! | a decimal, a uuid | its text, which keeps every digit |
//! | a date | midnight UTC |
//! | a timestamp | its time, one without a time zone read as UTC, and nanoseconds cut to microseconds |
//! | a time of day | the duration since midnight |
//! | a list | an array |
//! | a struct, a map | an object, a map's keys as text |
//! | a variant | the value it holds, each part of it as above |

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, DecimalType, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::extension::Uuid;
use arrow_schema::{DataType as Arrow, Field, TimeUnit};
use parquet_variant::Variant;

use super::parquet::variant_group;
use super::table::uuid_text;
use super::values::{Value, object, object_key};
use crate::core::column::DataType;
use crate::ops::civil::MICROS_PER_DAY;

/// Each row of `array`, the column `field`, as a value. `field` has `array`'s type and names the column
/// and the fields in it, whatever names `array` gives them. Err names a type no value is read from, or says why a
/// variant does not read.
pub(crate) fn values(field: &Field, array: &ArrayRef) -> Result<Vec<Value>, String> {
    let rows = |value: &dyn Fn(usize) -> Value| -> Vec<Value> {
        (0..array.len())
            .map(|row| if array.is_null(row) { Value::Null } else { value(row) })
            .collect()
    };
    Ok(match field.data_type() {
        Arrow::Null => vec![Value::Null; array.len()],
        Arrow::Boolean => rows(&|row| Value::Bool(array.as_boolean().value(row))),
        Arrow::Int8 => primitives::<Int8Type>(array, |v| Value::Int(v.into())),
        Arrow::Int16 => primitives::<Int16Type>(array, |v| Value::Int(v.into())),
        Arrow::Int32 => primitives::<Int32Type>(array, |v| Value::Int(v.into())),
        Arrow::Int64 => primitives::<Int64Type>(array, Value::Int),
        Arrow::Float32 => primitives::<Float32Type>(array, |v| Value::Float(v.into())),
        Arrow::Float64 => primitives::<Float64Type>(array, Value::Float),
        Arrow::Date32 => primitives::<Date32Type>(array, |days| Value::Time(i64::from(days) * MICROS_PER_DAY)),
        Arrow::Timestamp(TimeUnit::Microsecond, _) => primitives::<TimestampMicrosecondType>(array, Value::Time),
        Arrow::Timestamp(TimeUnit::Nanosecond, _) => {
            primitives::<TimestampNanosecondType>(array, |nanos| Value::Time(nanos.div_euclid(1000)))
        }
        Arrow::Time64(TimeUnit::Microsecond) => primitives::<Time64MicrosecondType>(array, Value::Duration),
        Arrow::Decimal128(..) => {
            let decimals = array.as_primitive::<Decimal128Type>();
            rows(&|row| Value::Str(decimals.value_as_string(row)))
        }
        Arrow::Utf8 => rows(&|row| Value::Str(array.as_string::<i32>().value(row).to_string())),
        Arrow::Binary => rows(&|row| Value::Bytes(array.as_binary::<i32>().value(row).to_vec())),
        Arrow::FixedSizeBinary(16) if field.try_extension_type::<Uuid>().is_ok() => rows(&|row| {
            let bytes = array.as_fixed_size_binary().value(row);
            Value::Str(uuid_text(bytes))
        }),
        Arrow::FixedSizeBinary(_) => rows(&|row| Value::Bytes(array.as_fixed_size_binary().value(row).to_vec())),
        Arrow::List(element) => {
            let list = array.as_list::<i32>();
            let elements = values(element, list.values())?;
            rows(&|row| Value::Array(elements[range(list.value_offsets(), row)].to_vec()))
        }
        ty if *ty == variant_group() => {
            let parts = array.as_struct();
            let (metadata, value) = (parts.column(0).as_binary::<i32>(), parts.column(1).as_binary::<i32>());
            (0..array.len())
                .map(|row| match array.is_null(row) {
                    true => Ok(Value::Null),
                    false => Variant::try_new(metadata.value(row), value.value(row))
                        .map(|v| variant(&v))
                        .map_err(|e| format!("Smeltr couldn't decode a variant value in column {}: {e}", field.name())),
                })
                .collect::<Result<_, String>>()?
        }
        Arrow::Struct(fields) => {
            let columns = (fields.iter().zip(array.as_struct().columns()))
                .map(|(field, column)| values(field, column))
                .collect::<Result<Vec<_>, String>>()?;
            rows(&|row| object((fields.iter().zip(&columns)).map(|(f, column)| (f.name().as_str(), &column[row]))))
        }
        Arrow::Map(entries, _) => {
            let map = array.as_map();
            let Arrow::Struct(parts) = entries.data_type() else {
                unreachable!("a map's entries are a struct");
            };
            let keys: Vec<String> = values(&parts[0], map.keys())?.iter().map(object_key).collect();
            let members = values(&parts[1], map.values())?;
            rows(&|row| {
                let entries = range(map.value_offsets(), row);
                object((keys[entries.clone()].iter().map(String::as_str)).zip(&members[entries]))
            })
        }
        other => {
            return Err(format!(
                "Smeltr doesn't support the data type {other} in column {}",
                field.name()
            ));
        }
    })
}

/// The type a record holds the values of `field` as.
pub(crate) fn suggested(field: &Field) -> DataType {
    match field.data_type() {
        Arrow::Boolean => DataType::Bool,
        Arrow::Int8 | Arrow::Int16 | Arrow::Int32 | Arrow::Int64 => DataType::I64,
        Arrow::Float32 | Arrow::Float64 => DataType::F64,
        Arrow::Date32 | Arrow::Timestamp(..) => DataType::DateTime,
        Arrow::Time64(_) => DataType::Duration,
        Arrow::Decimal128(..) | Arrow::Utf8 => DataType::Str,
        Arrow::FixedSizeBinary(16) if field.try_extension_type::<Uuid>().is_ok() => DataType::Str,
        Arrow::Binary | Arrow::FixedSizeBinary(_) => DataType::Bytes,
        _ => DataType::Variant,
    }
}

/// Each row of `array`, a column of `T`, as `value` makes it.
fn primitives<T: ArrowPrimitiveType>(array: &ArrayRef, value: impl Fn(T::Native) -> Value) -> Vec<Value> {
    (array.as_primitive::<T>().iter())
        .map(|v| v.map_or(Value::Null, &value))
        .collect()
}

/// Where the elements of `row` lie, by a list's or a map's `offsets`, which are never negative.
fn range(offsets: &[i32], row: usize) -> std::ops::Range<usize> {
    offsets[row] as usize..offsets[row + 1] as usize
}

/// A variant's decimal, `integer` over ten to the `scale`, with every digit of its scale, as a decimal column's text
/// has.
fn decimal(integer: i128, scale: u8) -> Value {
    let scale = i8::try_from(scale).expect("a variant's scale is at most 38");
    Value::Str(Decimal128Type::format_decimal(
        integer,
        Decimal128Type::MAX_PRECISION,
        scale,
    ))
}

fn variant(v: &Variant) -> Value {
    match v {
        Variant::Null => Value::Null,
        Variant::BooleanTrue => Value::Bool(true),
        Variant::BooleanFalse => Value::Bool(false),
        Variant::Int8(i) => Value::Int((*i).into()),
        Variant::Int16(i) => Value::Int((*i).into()),
        Variant::Int32(i) => Value::Int((*i).into()),
        Variant::Int64(i) => Value::Int(*i),
        Variant::Float(f) => Value::Float((*f).into()),
        Variant::Double(f) => Value::Float(*f),
        Variant::Decimal4(d) => decimal(d.integer().into(), d.scale()),
        Variant::Decimal8(d) => decimal(d.integer().into(), d.scale()),
        Variant::Decimal16(d) => decimal(d.integer(), d.scale()),
        Variant::Date(d) => {
            let days = d.signed_duration_since(Default::default()).num_days();
            Value::Time(days * MICROS_PER_DAY)
        }
        Variant::TimestampMicros(t) | Variant::TimestampNanos(t) => Value::Time(t.timestamp_micros()),
        Variant::TimestampNtzMicros(t) | Variant::TimestampNtzNanos(t) => Value::Time(t.and_utc().timestamp_micros()),
        Variant::Time(t) => {
            let since_midnight = t.signed_duration_since(Default::default());
            Value::Duration(since_midnight.num_microseconds().expect("less than a day"))
        }
        Variant::Binary(b) => Value::Bytes(b.to_vec()),
        Variant::String(s) => Value::Str(s.to_string()),
        Variant::ShortString(s) => Value::Str(s.as_str().to_string()),
        Variant::Uuid(u) => Value::Str(u.to_string()),
        Variant::List(items) => Value::Array(items.iter().map(|item| variant(&item)).collect()),
        Variant::Object(fields) => {
            let members: Vec<(&str, Value)> = fields.iter().map(|(key, value)| (key, variant(&value))).collect();
            object(members.iter().map(|(key, value)| (*key, value)))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Date32Builder, Int64Builder, MapBuilder, StringBuilder};
    use arrow_array::types::Int64Type;
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array, Int8Array,
        Int64Array, ListArray, StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        TimestampNanosecondArray,
    };
    use parquet_variant::{VariantBuilder, VariantDecimal4};

    use super::*;

    /// `array`'s values, as a column of its own type.
    fn read(array: impl Array + 'static) -> Vec<Value> {
        let array: ArrayRef = Arc::new(array);
        values(&Field::new("c", array.data_type().clone(), true), &array).unwrap()
    }

    fn text(s: &str) -> Value {
        Value::Str(s.to_string())
    }

    fn json(text: &str) -> Value {
        crate::io::values::json(text.as_bytes()).unwrap()
    }

    #[test]
    fn a_scalar_column_reads_as_the_value_that_holds_it_and_a_null_as_null() {
        assert_eq!(
            read(BooleanArray::from(vec![Some(true), None])),
            [Value::Bool(true), Value::Null]
        );
        assert_eq!(
            read(Int8Array::from(vec![Some(-3), None])),
            [Value::Int(-3), Value::Null]
        );
        assert_eq!(read(Int64Array::from(vec![i64::MIN])), [Value::Int(i64::MIN)]);
        assert_eq!(read(Float32Array::from(vec![1.5])), [Value::Float(1.5)]);
        assert_eq!(read(StringArray::from(vec![Some("é"), None])), [text("é"), Value::Null]);
        assert_eq!(
            read(BinaryArray::from(vec![&[0xff, 0][..]])),
            [Value::Bytes(vec![0xff, 0])]
        );
        let decimal = Decimal128Array::from(vec![-12345])
            .with_precision_and_scale(38, 3)
            .unwrap();
        assert_eq!(read(decimal), [text("-12.345")]);
    }

    #[test]
    fn a_date_a_time_and_a_timestamp_read_as_microseconds() {
        assert_eq!(read(Date32Array::from(vec![-1])), [Value::Time(-MICROS_PER_DAY)]);
        assert_eq!(read(TimestampMicrosecondArray::from(vec![-7])), [Value::Time(-7)]);
        // Nanoseconds before 1970 are cut to the microsecond they fall in, as those after it are.
        assert_eq!(
            read(TimestampNanosecondArray::from(vec![1999, -1])),
            [Value::Time(1), Value::Time(-1)]
        );
        assert_eq!(read(Time64MicrosecondArray::from(vec![5])), [Value::Duration(5)]);
    }

    #[test]
    fn sixteen_bytes_read_as_a_uuids_text_only_in_a_uuid_column() {
        let bytes = [0x12u8; 16];
        let array: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter([bytes].iter()).unwrap());
        let fixed = Field::new("id", Arrow::FixedSizeBinary(16), true);
        assert_eq!(values(&fixed, &array).unwrap(), [Value::Bytes(bytes.to_vec())]);
        let uuid = fixed.with_extension_type(Uuid);
        assert_eq!(
            values(&uuid, &array).unwrap(),
            [text("12121212-1212-1212-1212-121212121212")]
        );
    }

    #[test]
    fn a_list_a_struct_and_a_map_read_as_an_array_and_objects() {
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1), None]), None, Some(vec![])]);
        assert_eq!(
            read(list),
            [
                Value::Array(vec![Value::Int(1), Value::Null]),
                Value::Null,
                Value::Array(vec![])
            ]
        );
        let object = StructArray::from(vec![
            (
                Arc::new(Field::new("a", Arrow::Int64, true)),
                Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", Arrow::Utf8, true)),
                Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
            ),
        ]);
        assert_eq!(read(object), [json(r#"{"a":1,"b":"x"}"#), json(r#"{"b":"y"}"#)]);
        let mut map = MapBuilder::new(None, Int64Builder::new(), StringBuilder::new());
        map.keys().append_value(7);
        map.values().append_value("seven");
        map.append(true).unwrap();
        map.append(false).unwrap();
        assert_eq!(read(map.finish()), [json(r#"{"7":"seven"}"#), Value::Null]);
        let mut map = MapBuilder::new(None, Date32Builder::new(), Int64Builder::new());
        map.keys().append_value(0);
        map.values().append_value(1);
        map.append(true).unwrap();
        assert_eq!(read(map.finish()), [json(r#"{"1970-01-01T00:00:00.000000Z":1}"#)]);
    }

    /// A Delta table that maps its columns holds each struct's fields under names of its own.
    #[test]
    fn a_structs_fields_are_named_as_its_column_is_not_as_its_file_is() {
        let of = |name: &str| Field::new(name, Arrow::Int64, true);
        let one = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
        let array: ArrayRef = Arc::new(StructArray::from(vec![(Arc::new(of("col-5f3a")), one)]));
        let column = Field::new("s", Arrow::Struct(vec![of("a")].into()), true);
        assert_eq!(values(&column, &array).unwrap(), [json(r#"{"a":1}"#)]);
    }

    /// A column of Parquet's variant group, each row its metadata and its value.
    fn variants(rows: &[(Vec<u8>, Vec<u8>)]) -> StructArray {
        let metadata: ArrayRef = Arc::new(BinaryArray::from_iter_values(rows.iter().map(|(m, _)| m)));
        let value: ArrayRef = Arc::new(BinaryArray::from_iter_values(rows.iter().map(|(_, v)| v)));
        let Arrow::Struct(fields) = variant_group() else {
            unreachable!("a variant group is a struct");
        };
        StructArray::new(fields, vec![metadata, value], None)
    }

    #[test]
    fn a_variant_reads_as_the_value_smeltr_wrote() {
        for text in [
            // A variant holds an object's members in key order.
            r#"{"a":[1,2.5,null,"s"],"a longer key":"x","b":{"c":true}}"#,
            "[]",
            r#""only text""#,
            "null",
        ] {
            let Value::Json(written) = json(text) else {
                unreachable!("JSON reads as JSON");
            };
            let read = read(variants(&[super::super::parquet_variant::encode(written.get())]));
            assert_eq!(read, [crate::io::values::from_variant(written.get())], "{text}");
        }
    }

    #[test]
    fn a_variant_another_writer_wrote_reads_each_type_as_its_columns_do() {
        let mut builder = VariantBuilder::new();
        let mut object = builder.new_object();
        object.insert("decimal", VariantDecimal4::try_new(-1250, 3).unwrap());
        object.insert("float", 1.5f32);
        object.insert("int", 3i8);
        object.finish();
        let read_one = |parts: (Vec<u8>, Vec<u8>)| read(variants(&[parts])).remove(0);
        assert_eq!(
            read_one(builder.finish()),
            json(r#"{"decimal":"-1.250","float":1.5,"int":3}"#)
        );
        // A date: basic type 0, primitive type 11, its days since 1970.
        let metadata = vec![1, 0, 0];
        let date = [&[11 << 2][..], &(-1i32).to_le_bytes()].concat();
        assert_eq!(read_one((metadata.clone(), date)), Value::Time(-MICROS_PER_DAY));
        // A time of day, type 17, and a timestamp without a time zone, type 13.
        let time = [&[17 << 2][..], &5i64.to_le_bytes()].concat();
        assert_eq!(read_one((metadata.clone(), time)), Value::Duration(5));
        let timestamp = [&[13 << 2][..], &(-7i64).to_le_bytes()].concat();
        assert_eq!(read_one((metadata, timestamp)), Value::Time(-7));
    }

    #[test]
    fn a_variant_that_does_not_read_names_its_column() {
        let array: ArrayRef = Arc::new(variants(&[(vec![1, 0, 0], vec![0xff])]));
        let why = values(&Field::new("body", variant_group(), true), &array).unwrap_err();
        assert!(why.contains("a variant value in column body"), "{why}");
    }

    #[test]
    fn a_type_no_value_is_read_from_is_named_with_its_column() {
        let array: ArrayRef = Arc::new(arrow_array::UInt8Array::from(vec![1]));
        let why = values(&Field::new("n", Arrow::UInt8, true), &array).unwrap_err();
        assert_eq!(why, "Smeltr doesn't support the data type UInt8 in column n");
    }
}
