//! The table's schema from the route's record.
//!
//! The record is written as `io::parquet` writes it, and the table's schema mirrors that file field for field: an
//! open struct's `rest` is a new map column of strings, a variant is a string, and a time is a `timestamptz`. A row
//! that leaves a required column null is refused alone.
//!
//! A missing table takes the record as its schema, ids assigned as Iceberg assigns fresh ones. A table that exists
//! keeps every column and its id; a field it lacks, at any depth, is added as an optional column with a new id; a
//! field it holds narrower (an `int`, a `float`, a `date` or a `timestamp`), or a string or bytes it holds as a `uuid`
//! or a `fixed`, as `parquet::narrows` says, is written as that type. A map column of string keys takes a struct, a
//! variant or the other keys, each member an entry (`table::fills_map`). An `unknown` column takes the field's type; a
//! field it holds as another type is refused, and the user renames the field in the pipeline or the column in the
//! table. A column the table has and the record lacks is written with its write default, or null
//! (`with_field_ids`). The table's name mapping, when it has one, takes each column added (`name_mapping`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int32Array, Int64Array, ListArray, MapArray, StringArray, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, new_empty_array, new_null_array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::extension::Uuid;
use arrow_schema::{DataType as Arrow, Field, Fields, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::basic::LogicalType;
use serde::{Deserialize, Serialize};

use super::metadata::{ListType, NestedField, Primitive, Schema, StructTag, StructType, Type, VARIANT_VERSION};
use crate::core::column::DataType;
use crate::format::bytes_text::BytesForm;
use crate::io::parquet::{WriteDefault, at, columns, other_keys_columns, variant_group, written_type};
use crate::io::table::{Kind, fills_map, mismatch, parse_date, parse_timestamp, takes_leaf, uuid_bytes};
use crate::plan::config::OtherKeys;

/// The table's schema for a record, and whether it differs from the table's current one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Evolution {
    pub(crate) schema: Schema,
    /// The highest column id the table has assigned, the schema's new columns' included.
    pub(crate) last_column_id: i32,
    /// The columns of the table that `schema` adds, by their paths. When any, a commit sets `schema`.
    pub(crate) changed: Vec<String>,
    /// The table's `unknown` columns that `schema` gives the record's type, by their paths. When any, a commit sets
    /// `schema`.
    pub(crate) typed: Vec<String>,
}

/// The schema a table of format `version` must have for `record` to be written to it, its other keys as `other_keys`
/// says. With no `current` schema the table is new and ids start at 1; otherwise new columns take ids above
/// `last_column_id`, the table's own. A variant is a new `variant` column where the version has the type, else a
/// `string` column holding the variant's string (`json::as_string`).
///
/// Err names the field when the record is no struct, a column holds a type other than the record's, or a required
/// column is one the record does not write.
pub(crate) fn table_schema(
    record: &DataType,
    other_keys: &OtherKeys,
    current: Option<&Schema>,
    last_column_id: i32,
    version: u8,
) -> Result<Evolution, String> {
    let DataType::Struct(..) = record else {
        return Err(format!(
            "the record is of type {record}, and a table's schema is a struct"
        ));
    };
    let other_keys_columns = other_keys_columns(record, other_keys);
    let record = written_type(record, other_keys)?;
    let DataType::Struct(fields, _) = &record else {
        unreachable!("`written_type` keeps a struct a struct")
    };
    let columns = columns(fields);
    match current {
        None => {
            let mut ids = Ids {
                last: 0,
                version,
                other_keys_columns,
                added: Vec::new(),
                typed: Vec::new(),
            };
            let fields = ids.fresh_fields(&columns, "");
            Ok(Evolution {
                schema: Schema {
                    kind: StructTag,
                    schema_id: 0,
                    identifier_field_ids: Vec::new(),
                    fields,
                },
                last_column_id: ids.last,
                changed: Vec::new(),
                typed: Vec::new(),
            })
        }
        Some(current) => {
            let mut ids = Ids {
                last: last_column_id,
                version,
                other_keys_columns,
                added: Vec::new(),
                typed: Vec::new(),
            };
            let fields = ids.evolve_fields(&current.fields, &columns, "")?;
            Ok(Evolution {
                schema: Schema {
                    kind: StructTag,
                    schema_id: current.schema_id + i32::from(!ids.added.is_empty() || !ids.typed.is_empty()),
                    identifier_field_ids: current.identifier_field_ids.clone(),
                    fields,
                },
                last_column_id: ids.last,
                changed: ids.added,
                typed: ids.typed,
            })
        }
    }
}

/// `arrow` with every field, at any depth and a list's element too, carrying its id in `schema` under
/// `PARQUET:field_id`, so a Parquet file written with it carries the table's field ids, and each struct ending with
/// the columns of `schema` it lacks, which its rows write as the column's write default, or as null when the column has
/// none: a data file holds every column for which [`stored`] is true. Fields are matched by name; a field `schema` does
/// not name keeps no id.
///
/// With it, what each of those columns takes in every row: its write default.
///
/// Err names the column when the record lacks it and either this writer has no Parquet type for its type or its write
/// default is not of its type, and names the field when a struct written as its default has a required field that no
/// data file holds.
pub(crate) fn with_field_ids(
    arrow: &ArrowSchema,
    schema: &Schema,
) -> Result<(Arc<ArrowSchema>, Vec<WriteDefault>), String> {
    let (fields, defaults) = labelled(arrow.fields(), &schema.fields, "")?;
    let written = ArrowSchema::new_with_metadata(fields, arrow.metadata().clone());
    Ok((Arc::new(written), defaults))
}

/// `fields` as `table` names them, then `table`'s fields they lack; and what each takes where the record lacks it.
fn labelled(fields: &Fields, table: &[NestedField], path: &str) -> Result<(Fields, Vec<WriteDefault>), String> {
    let (mut labelled, mut defaults): (Vec<Field>, Vec<WriteDefault>) = (fields.iter())
        .map(|field| match table.iter().find(|t| t.name == *field.name()) {
            Some(t) => {
                let path = at(path, &t.name);
                let (f, default) = with_id(field, t.id, &t.field_type, &path)?;
                // A key's column is a string (`OtherKeys::Each`), and a row that lacks the key writes its column's
                // default.
                let default = match *f.data_type() == Arrow::Utf8 {
                    true => WriteDefault::Value(write_default(t, &Arrow::Utf8, &path)?),
                    false => default,
                };
                // A row that leaves a required column null is refused (`parquet::Schema::unfit`).
                Ok((f.with_nullable(!t.required), default))
            }
            None => Ok((field.as_ref().clone(), WriteDefault::Written)),
        })
        .collect::<Result<Vec<_>, String>>()?
        .into_iter()
        .unzip();
    for t in (table.iter()).filter(|t| stored(t) && !fields.iter().any(|f| f.name() == &t.name)) {
        let path = at(path, &t.name);
        let field = column(&t.name, &t.field_type, true, t.id, &path)?;
        defaults.push(WriteDefault::Value(write_default(t, field.data_type(), &path)?));
        labelled.push(field);
    }
    Ok((labelled.into(), defaults))
}

/// Returns whether a data file holds `field`'s column. It holds none for an `unknown` field, which is always null, for a
/// struct of only such fields, or for a list or map of such, as Parquet has no empty group.
fn stored(field: &NestedField) -> bool {
    holds(&field.field_type)
}

/// Returns whether a data file holds a column of `ty`, as [`stored`] decides for a field.
fn holds(ty: &Type) -> bool {
    match ty {
        Type::Primitive(Primitive::Other(name)) => name != "unknown",
        Type::Primitive(_) => true,
        Type::Struct(s) => s.fields.iter().any(stored),
        Type::List(l) => holds(&l.element),
        // A map this writer cannot read counts as held, so `column` reports it in its error.
        Type::Map(map) => ["key", "value"]
            .into_iter()
            .all(|part| map_part(map, part).is_none_or(|t| holds(&t))),
    }
}

/// Returns the type of a map's `part`, `key` or `value`, as the map's JSON gives it; `None` when the JSON gives no type
/// this writer can read.
fn map_part(map: &serde_json::Value, part: &str) -> Option<Type> {
    serde_json::from_value(map[part].clone()).ok()
}

fn with_id(field: &Field, id: i32, ty: &Type, path: &str) -> Result<(Field, WriteDefault), String> {
    let (data_type, default) = match (field.data_type(), ty) {
        (Arrow::Struct(fields), Type::Struct(s)) => {
            let (fields, defaults) = labelled(fields, &s.fields, path)?;
            (Arrow::Struct(fields), WriteDefault::Struct(defaults))
        }
        (Arrow::List(element), Type::List(l)) => {
            let (element, default) = with_id(element, l.element_id, &l.element, &format!("{path}[]"))?;
            (Arrow::List(Arc::new(element)), WriteDefault::List(Box::new(default)))
        }
        // A variant, which the record writes as a string (`parquet::Schema::with_written`).
        (Arrow::Utf8, Type::Primitive(p @ Primitive::Other(name))) if name == "variant" => {
            (primitive_arrow(p).expect("a variant's group"), WriteDefault::Written)
        }
        (other, Type::Primitive(p)) => (narrow(p).unwrap_or_else(|| other.clone()), WriteDefault::Written),
        (_, Type::Map(_)) => (
            column(field.name(), ty, true, id, path)?.data_type().clone(),
            WriteDefault::Written,
        ),
        (other, _) => (other.clone(), WriteDefault::Written),
    };
    Ok((
        with_metadata(annotated(field.clone().with_data_type(data_type), ty), id),
        default,
    ))
}

/// The value `field` takes where a row does not write it, as one row of `arrow`, its Parquet type: its
/// `write-default`, or null without one. A struct's default is null or `{}`, whose fields each take their own.
///
/// Err names the field when the default is not a value of the field's type, when a struct's required field has no
/// default, or when that field is one no data file holds.
pub(crate) fn write_default(field: &NestedField, arrow: &Arrow, path: &str) -> Result<ArrayRef, String> {
    single_value(field.other.get("write-default"), &field.field_type, arrow, path)
}

/// Returns the initial default of each of `table`'s columns that has one, at any depth, by field id. It is the value a
/// row of a file written before the column was added reads as, held as one row of the column's type in `fields`. A
/// struct's is `{}`, a row of no fields, and each of its fields takes its own initial default. Err names the column
/// when its initial default is not of its type.
pub(crate) fn initial_defaults(
    fields: &Fields,
    table: &[NestedField],
    path: &str,
) -> Result<HashMap<String, ArrayRef>, String> {
    let mut initial = HashMap::new();
    for field in fields {
        let Some(t) = table.iter().find(|t| t.name == *field.name()) else {
            continue;
        };
        let path = at(path, &t.name);
        let value = t.other.get("initial-default").filter(|v| !v.is_null());
        if value.is_some() {
            let one = match field.data_type() {
                Arrow::Struct(_) => Arc::new(StructArray::new_empty_fields(1, None)) as ArrayRef,
                arrow => single_value(value, &t.field_type, arrow, &path)?,
            };
            initial.insert(t.id.to_string(), one);
        }
        initial.extend(held_defaults(field.data_type(), &t.field_type, &path)?);
    }
    Ok(initial)
}

/// The initial defaults of the fields of type `ty` holds, at any depth, as `initial_defaults` gives them: a struct's
/// own fields, and those of each struct a list or a map holds. `arrow` is `ty` as the files hold it.
fn held_defaults(arrow: &Arrow, ty: &Type, path: &str) -> Result<HashMap<String, ArrayRef>, String> {
    let parts: Vec<&Field> = match (arrow, ty) {
        (Arrow::Struct(fields), Type::Struct(s)) => return initial_defaults(fields, &s.fields, path),
        (Arrow::List(element), _) => vec![element],
        (Arrow::Map(entries, _), _) => match entries.data_type() {
            Arrow::Struct(parts) => parts.iter().map(AsRef::as_ref).collect(),
            _ => Vec::new(),
        },
        _ => return Ok(HashMap::new()),
    };
    let mut initial = HashMap::new();
    for (field, (_, name, t)) in parts.into_iter().zip(ty.held()) {
        initial.extend(held_defaults(field.data_type(), &t, &at(path, &name))?);
    }
    Ok(initial)
}

/// `value`, the spec's JSON single value of a `ty`, as one row of `arrow`; null where there is none.
fn single_value(value: Option<&serde_json::Value>, ty: &Type, arrow: &Arrow, path: &str) -> Result<ArrayRef, String> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(new_null_array(arrow, 1));
    };
    let bad = || format!("the table's column {path} has the write default {value}, which is not of type {ty}");
    let array: ArrayRef = match (ty, arrow) {
        (Type::Struct(s), Arrow::Struct(fields)) => {
            if value.as_object().is_none_or(|o| !o.is_empty()) {
                return Err(bad());
            }
            if let Some(child) = s.fields.iter().find(|t| t.required && !stored(t)) {
                return Err(left_out(&at(path, &child.name)));
            }
            let children = (s.fields.iter().filter(|t| stored(t)).zip(fields))
                .map(|(child, arrow)| {
                    let path = at(path, &child.name);
                    let value = write_default(child, arrow.data_type(), &path)?;
                    if child.required && value.is_null(0) {
                        return Err(format!(
                            "the table's column {path} is required, and has no write default for a row that lacks it"
                        ));
                    }
                    Ok(value)
                })
                .collect::<Result<Vec<_>, String>>()?;
            Arc::new(StructArray::new(fields.clone(), children, None))
        }
        (Type::List(l), Arrow::List(element)) => {
            let items = value.as_array().ok_or_else(bad)?;
            let values = single_values(items, &l.element, element.data_type(), path)?;
            let offsets = OffsetBuffer::from_lengths([items.len()]);
            Arc::new(ListArray::new(element.clone(), offsets, values, None))
        }
        (Type::Map(map), Arrow::Map(entries, sorted)) => {
            let Arrow::Struct(parts) = entries.data_type() else {
                unreachable!("a map's entries are a struct")
            };
            let part = |name: &str, at: usize| -> Result<ArrayRef, String> {
                let ty = map_part(map, name).ok_or_else(bad)?;
                let items = value[format!("{name}s")].as_array().ok_or_else(bad)?;
                single_values(items, &ty, parts[at].data_type(), path)
            };
            let (keys, values) = (part("key", 0)?, part("value", 1)?);
            if keys.len() != values.len() || keys.null_count() > 0 {
                return Err(bad());
            }
            let offsets = OffsetBuffer::from_lengths([keys.len()]);
            let entries_array = StructArray::new(parts.clone(), vec![keys, values], None);
            Arc::new(MapArray::new(entries.clone(), offsets, entries_array, None, *sorted))
        }
        (Type::Primitive(p), arrow) => primitive_default(p, value, arrow).ok_or_else(bad)?,
        _ => return Err(bad()),
    };
    Ok(array)
}

/// Returns why the table is refused: its required column at `path` is one no data file holds (`stored`).
fn left_out(path: &str) -> String {
    format!("the table's column {path} is required, and no data file holds a column of only `unknown` fields")
}

/// `items`, a list's or a map's single values, each a `ty`, as one array of `arrow`.
fn single_values(items: &[serde_json::Value], ty: &Type, arrow: &Arrow, path: &str) -> Result<ArrayRef, String> {
    let arrays = (items.iter())
        .map(|item| single_value(Some(item), ty, arrow, path))
        .collect::<Result<Vec<_>, String>>()?;
    let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
    Ok(match refs.is_empty() {
        true => new_empty_array(arrow),
        false => arrow_select::concat::concat(&refs).expect("values of one type"),
    })
}

/// `default`, the spec's JSON single value of a `p`, as one row of `arrow`. None when it is no value of `p`.
fn primitive_default(p: &Primitive, default: &serde_json::Value, arrow: &Arrow) -> Option<ArrayRef> {
    let text = default.as_str();
    Some(match p {
        Primitive::Boolean => Arc::new(BooleanArray::from(vec![default.as_bool()?])),
        Primitive::Int => Arc::new(Int32Array::from(vec![i32::try_from(default.as_i64()?).ok()?])),
        Primitive::Long => Arc::new(Int64Array::from(vec![default.as_i64()?])),
        Primitive::Float => Arc::new(Float32Array::from(vec![default.as_f64()? as f32])),
        Primitive::Double => Arc::new(Float64Array::from(vec![default.as_f64()?])),
        Primitive::Date => Arc::new(Date32Array::from(vec![i32::try_from(parse_date(text?)?).ok()?])),
        Primitive::Timestamp => Arc::new(TimestampMicrosecondArray::from(vec![parse_timestamp(text?)?])),
        Primitive::Timestamptz => {
            let micros = parse_timestamp(text?.strip_suffix("+00:00")?)?;
            Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_data_type(arrow.clone()))
        }
        Primitive::String => Arc::new(StringArray::from(vec![text?])),
        Primitive::Binary => Arc::new(BinaryArray::from_vec(vec![&BytesForm::Hex.bytes(text?.as_bytes())?])),
        Primitive::Uuid => Arc::new(FixedSizeBinaryArray::try_from_iter([uuid_bytes(text?)?].into_iter()).ok()?),
        Primitive::Fixed(n) => {
            let bytes = BytesForm::Hex.bytes(text?.as_bytes())?;
            (bytes.len() == *n).then_some(())?;
            Arc::new(FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).ok()?)
        }
        Primitive::Other(name) => match (name.as_str(), arrow) {
            ("timestamp_ns", _) => Arc::new(TimestampNanosecondArray::from(vec![parse_timestamp_ns(text?)?])),
            ("timestamptz_ns", _) => {
                let nanos = parse_timestamp_ns(text?.strip_suffix("+00:00")?)?;
                Arc::new(TimestampNanosecondArray::from(vec![nanos]).with_data_type(arrow.clone()))
            }
            ("time", _) => {
                let micros = parse_timestamp(&format!("1970-01-01T{}", text?))?;
                Arc::new(Time64MicrosecondArray::from(vec![micros]))
            }
            (_, Arrow::Decimal128(precision, scale)) => {
                let unscaled = parse_decimal(text?, *precision, *scale)?;
                Arc::new(Decimal128Array::from(vec![unscaled]).with_data_type(arrow.clone()))
            }
            _ => return None,
        },
    })
}

/// Nanoseconds of `2026-10-10T13:05:09.000123456`; the fraction may have up to nine digits, or be left out.
fn parse_timestamp_ns(s: &str) -> Option<i64> {
    let (seconds, fraction) = s.split_once('.').unwrap_or((s, ""));
    (fraction.len() <= 9 && fraction.bytes().all(|b| b.is_ascii_digit())).then_some(())?;
    let nanos: i64 = format!("{fraction:0<9}").parse().ok()?;
    parse_timestamp(seconds)?.checked_mul(1000)?.checked_add(nanos)
}

/// `14.20` as the unscaled value of a decimal of `precision` and `scale`: its digits after the point at most `scale`.
fn parse_decimal(s: &str, precision: u8, scale: i8) -> Option<i128> {
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = usize::try_from(scale).ok()?;
    let all = format!("{whole}{fraction:0<scale$}");
    let valid = !whole.is_empty() && fraction.len() <= scale && all.bytes().all(|b| b.is_ascii_digit());
    (valid && all.trim_start_matches('0').len() <= precision as usize).then_some(())?;
    let unscaled: i128 = all.parse().ok()?;
    Some(if negative { -unscaled } else { unscaled })
}

fn with_metadata(field: Field, id: i32) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
    field.with_metadata(metadata)
}

/// The field `name` of `ty`, with id `id`, as a column the record does not write is written: the spec's Parquet type
/// for it, every field in it optional but a map's key.
fn column(name: &str, ty: &Type, nullable: bool, id: i32, path: &str) -> Result<Field, String> {
    let data_type = match ty {
        Type::Primitive(p) => primitive_arrow(p)
            .ok_or_else(|| format!("the table's column {path} is a {p}, a type this writer cannot write"))?,
        Type::Struct(s) => Arrow::Struct(
            (s.fields.iter().filter(|t| stored(t)))
                .map(|t| column(&t.name, &t.field_type, true, t.id, &at(path, &t.name)))
                .collect::<Result<Fields, String>>()?,
        ),
        Type::List(l) => Arrow::List(Arc::new(column(
            "element",
            &l.element,
            true,
            l.element_id,
            &format!("{path}[]"),
        )?)),
        Type::Map(map) => {
            let refused = || format!("the table's column {path} is a map this writer cannot read");
            let part = |part: &str, nullable: bool| {
                let ty = map_part(map, part).ok_or_else(refused)?;
                let id = map[format!("{part}-id")].as_i64().ok_or_else(refused)?;
                column(part, &ty, nullable, id as i32, &format!("{path}.{part}"))
            };
            let entries = Fields::from(vec![part("key", false)?, part("value", true)?]);
            Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
        }
    };
    Ok(with_metadata(annotated(Field::new(name, data_type, nullable), ty), id))
}

/// Returns `field`, a column of `ty`, marked with Parquet's UUID type when `ty` is a uuid: a bare fixed[16] would be
/// Iceberg's fixed.
fn annotated(field: Field, ty: &Type) -> Field {
    match ty {
        Type::Primitive(Primitive::Uuid) => field.with_extension_type(Uuid),
        _ => field,
    }
}

/// The Parquet logical type of each column of `schema`, at any depth, that its Arrow type does not carry: a geometry's,
/// a geography's or a variant's, by field id (`parquet::Schema::with_annotations`).
pub(crate) fn parquet_annotations(schema: &Schema) -> Vec<(i32, LogicalType)> {
    let mut out = Vec::new();
    annotations(&schema.fields, &mut out);
    out
}

fn annotations(fields: &[NestedField], out: &mut Vec<(i32, LogicalType)>) {
    for field in fields {
        annotate(field.id, &field.field_type, out);
    }
}

fn annotate(id: i32, ty: &Type, out: &mut Vec<(i32, LogicalType)>) {
    match ty {
        Type::Primitive(Primitive::Other(name)) if name == "variant" => out.push((id, LogicalType::variant(Some(1)))),
        Type::Primitive(Primitive::Other(name)) => out.extend(geo(name).map(|logical| (id, logical))),
        Type::Primitive(_) => {}
        Type::Struct(s) => annotations(&s.fields, out),
        Type::List(l) => annotate(l.element_id, &l.element, out),
        Type::Map(map) => {
            for part in ["key", "value"] {
                if let (Some(ty), Some(id)) = (map_part(map, part), map[format!("{part}-id")].as_i64()) {
                    annotate(id as i32, &ty, out);
                }
            }
        }
    }
}

/// The Parquet logical type of a `geometry(C)` or `geography(C, A)`, either parameter left out where it is the
/// spec's default.
fn geo(name: &str) -> Option<LogicalType> {
    use parquet::basic::EdgeInterpolationAlgorithm as A;
    let (kind, params) = match name.split_once('(') {
        Some((kind, params)) => (kind, params.strip_suffix(')')?),
        None => (name, ""),
    };
    let mut params = params.split(',').map(str::trim).filter(|p| !p.is_empty());
    let crs = params.next().map(str::to_string);
    match kind {
        "geometry" => params.next().is_none().then(|| LogicalType::geometry(crs)),
        "geography" => {
            let algorithm = match params.next() {
                None => None,
                Some("spherical") => Some(A::SPHERICAL),
                Some("vincenty") => Some(A::VINCENTY),
                Some("thomas") => Some(A::THOMAS),
                Some("andoyer") => Some(A::ANDOYER),
                Some("karney") => Some(A::KARNEY),
                Some(_) => return None,
            };
            params.next().is_none().then(|| LogicalType::geography(crs, algorithm))
        }
        _ => None,
    }
}

/// The Arrow type of a column of `p`, as the spec has Parquet hold it.
pub(super) fn primitive_arrow(p: &Primitive) -> Option<Arrow> {
    use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
    Some(match p {
        Primitive::Boolean => Arrow::Boolean,
        Primitive::Int => Arrow::Int32,
        Primitive::Long => Arrow::Int64,
        Primitive::Float => Arrow::Float32,
        Primitive::Double => Arrow::Float64,
        Primitive::Date => Arrow::Date32,
        Primitive::Timestamp => Arrow::Timestamp(Microsecond, None),
        Primitive::Timestamptz => Arrow::Timestamp(Microsecond, Some("UTC".into())),
        Primitive::String => Arrow::Utf8,
        Primitive::Binary => Arrow::Binary,
        Primitive::Uuid | Primitive::Fixed(_) => narrow(p)?,
        Primitive::Other(name) => match name.as_str() {
            "time" => Arrow::Time64(Microsecond),
            "timestamp_ns" => Arrow::Timestamp(Nanosecond, None),
            "timestamptz_ns" => Arrow::Timestamp(Nanosecond, Some("UTC".into())),
            // Parquet's VARIANT group, unshredded; its fields carry no ids.
            "variant" => variant_group(),
            // Well-known binary, which `annotations` marks GEOMETRY or GEOGRAPHY.
            name if geo(name).is_some() => Arrow::Binary,
            name => {
                let (p, s) = name.strip_prefix("decimal(")?.strip_suffix(')')?.split_once(',')?;
                Arrow::Decimal128(p.trim().parse().ok()?, s.trim().parse().ok()?)
            }
        },
    })
}

/// The Parquet type a column of `p` is written as, where it is narrower than any record type.
fn narrow(p: &Primitive) -> Option<Arrow> {
    p.kind().as_ref().and_then(Kind::narrowed)
}

/// The Iceberg type a record's primitive is written as.
fn primitive(t: &DataType) -> Primitive {
    match t {
        DataType::Bool => Primitive::Boolean,
        DataType::I64 | DataType::Duration => Primitive::Long,
        DataType::F64 => Primitive::Double,
        DataType::DateTime => Primitive::Timestamptz,
        DataType::Str | DataType::Variant => Primitive::String,
        DataType::Bytes => Primitive::Binary,
        DataType::Null => unreachable!("`columns` leaves out a column that holds no value"),
        DataType::Array(_) | DataType::Struct(..) => unreachable!("a nested type is no primitive"),
    }
}

/// Assigns column ids, each one above the last, to a table of format `version`.
struct Ids {
    last: i32,
    version: u8,
    /// The paths of the record's columns of other keys (`parquet::other_keys_columns`).
    other_keys_columns: Vec<String>,
    /// The paths of the columns `evolve_fields` added.
    added: Vec<String>,
    /// The paths of the `unknown` columns `evolve_type` gave the record's type.
    typed: Vec<String>,
}

impl Ids {
    fn next(&mut self) -> i32 {
        self.last += 1;
        self.last
    }

    /// New fields for `columns`. A struct's fields take their ids before any field's children do, as Iceberg's
    /// `TypeUtil.assignFreshIds` assigns them.
    fn fresh_fields(&mut self, columns: &[(String, DataType)], path: &str) -> Vec<NestedField> {
        let ids: Vec<i32> = columns.iter().map(|_| self.next()).collect();
        columns
            .iter()
            .zip(ids)
            .map(|((name, t), id)| NestedField {
                id,
                name: name.clone(),
                required: false,
                field_type: self.fresh_type(t, &at(path, name)),
                doc: None,
                other: Default::default(),
            })
            .collect()
    }

    /// The type of a new column at `path` for the record's `t`. A column of other keys is a map of strings.
    fn fresh_type(&mut self, t: &DataType, path: &str) -> Type {
        match t {
            DataType::Array(element) => {
                let element_id = self.next();
                Type::List(ListType {
                    element_id,
                    element_required: false,
                    element: Box::new(self.fresh_type(element, &format!("{path}[]"))),
                })
            }
            DataType::Struct(fields, _) => Type::Struct(StructType {
                fields: self.fresh_fields(&columns(fields), path),
            }),
            DataType::Str if self.other_keys_columns.iter().any(|c| c == path) => {
                let (key, value) = (self.next(), self.next());
                Type::Map(serde_json::json!({
                    "type": "map", "key-id": key, "key": "string",
                    "value-id": value, "value-required": false, "value": "string",
                }))
            }
            DataType::Variant if self.version >= VARIANT_VERSION => Type::Primitive(Primitive::Other("variant".into())),
            t => Type::Primitive(primitive(t)),
        }
    }

    /// The table's fields `table` with the record's `columns` met: each table field kept, its id too, and each
    /// column the table lacks added after them. A column is added as Iceberg's `UpdateSchema.addColumn` adds one: its
    /// id, then its children's.
    fn evolve_fields(
        &mut self,
        table: &[NestedField],
        columns: &[(String, DataType)],
        path: &str,
    ) -> Result<Vec<NestedField>, String> {
        let mut fields = Vec::with_capacity(table.len().max(columns.len()));
        for field in table {
            let path = at(path, &field.name);
            match columns.iter().find(|(name, _)| *name == field.name) {
                Some((_, t)) => fields.push(NestedField {
                    field_type: self.evolve_type(&field.field_type, t, &path)?,
                    ..field.clone()
                }),
                None if field.required && !stored(field) => return Err(left_out(&path)),
                // Every row takes the column's write default (`write_default`).
                None if field.required && field.other.get("write-default").is_none_or(|d| d.is_null()) => {
                    return Err(format!(
                        "the table's column {path} is required, and the record does not write it"
                    ));
                }
                // Takes its write default in the rows written, or null.
                None => fields.push(field.clone()),
            }
        }
        for (name, t) in columns {
            if !table.iter().any(|f| f.name == *name) {
                self.added.push(at(path, name));
                let id = self.next();
                fields.push(NestedField {
                    id,
                    name: name.clone(),
                    required: false,
                    field_type: self.fresh_type(t, &at(path, name)),
                    doc: None,
                    other: Default::default(),
                });
            }
        }
        Ok(fields)
    }

    /// Whether the map column `map` at `path`, of string keys and primitive values, takes the record's `t`
    /// (`table::fills_map`).
    fn fills(&self, map: &serde_json::Value, t: &DataType, path: &str) -> bool {
        let (Some(Type::Primitive(Primitive::String)), Some(Type::Primitive(v))) =
            (map_part(map, "key"), map_part(map, "value"))
        else {
            return false;
        };
        v.kind().is_some()
            && fills_map(t, path, &self.other_keys_columns, v == Primitive::String, |t| {
                takes(&v, t)
            })
    }

    fn evolve_type(&mut self, table: &Type, record: &DataType, path: &str) -> Result<Type, String> {
        match (table, record) {
            (Type::Struct(s), DataType::Struct(fields, _)) => Ok(Type::Struct(StructType {
                fields: self.evolve_fields(&s.fields, &columns(fields), path)?,
            })),
            (Type::List(l), DataType::Array(_)) if l.element_required => Err(format!(
                "the table's list {path} requires its elements, and the record may leave one null"
            )),
            (Type::List(l), DataType::Array(element)) => Ok(Type::List(ListType {
                element: Box::new(self.evolve_type(&l.element, element, &format!("{path}[]"))?),
                ..l.clone()
            })),
            (Type::Primitive(Primitive::Other(name)), DataType::Variant) if name == "variant" => Ok(table.clone()),
            // An `unknown` column may be promoted to any type in format version 3 and later
            // (https://iceberg.apache.org/spec/#schema-evolution).
            (Type::Primitive(Primitive::Other(name)), t) if name == "unknown" => {
                self.typed.push(path.to_string());
                Ok(self.fresh_type(t, path))
            }
            (Type::Primitive(p), t) if takes(p, t) => Ok(table.clone()),
            (Type::Map(map), t) if self.fills(map, t, path) => Ok(table.clone()),
            _ => Err(mismatch(path, table, record, &written(record))),
        }
    }
}

/// Returns whether a column of `p` takes the record's leaf `t`: `p` is its type, or holds it narrower (`narrows`).
fn takes(p: &Primitive, t: &DataType) -> bool {
    takes_leaf(t, |t| *p == primitive(t), narrow(p))
        // A uuid and a fixed[16] share a Parquet type, so `narrows` alone would let a string into a fixed column and
        // bytes into a uuid column. This refuses both: a uuid column takes only a string, and a fixed column only
        // bytes.
        && !matches!((p, t), (Primitive::Fixed(_), DataType::Str) | (Primitive::Uuid, DataType::Bytes))
}

/// The Iceberg type's name the record's type is written as.
fn written(t: &DataType) -> String {
    match t {
        DataType::Array(_) => "list".to_string(),
        DataType::Struct(..) => "struct".to_string(),
        t => primitive(t).to_string(),
    }
}

/// The table property that gives files written without field ids their columns' ids, by name
/// (https://iceberg.apache.org/spec/#column-projection).
pub(crate) const NAME_MAPPING: &str = "schema.name-mapping.default";

/// One entry of a name mapping (https://iceberg.apache.org/spec/#name-mapping-serialization).
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct MappedField {
    names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    field_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fields: Vec<MappedField>,
}

/// Returns the table's name mapping in `properties` with an entry added for each column `evolution` adds, those whose
/// ids are above `last`, the table's last column id before it, as Iceberg's `SchemaUpdate.applyChangesToMetadata`
/// does. `None` when `evolution` adds no column or the table has no mapping. A mapping that does not parse is left as
/// it is, with a warning naming `table`, and gives `None`, as Iceberg leaves it.
pub(crate) fn name_mapping(
    properties: &BTreeMap<String, String>,
    evolution: &Evolution,
    last: i32,
    table: &str,
) -> Option<String> {
    if evolution.last_column_id <= last {
        return None;
    }
    let mut mapping: Vec<MappedField> = serde_json::from_str(properties.get(NAME_MAPPING)?)
        .inspect_err(|why| {
            tracing::warn!(name: "name_mapping_not_read", target: "destinations", table, %why,
                "the table's name mapping does not parse, so added columns are excluded");
        })
        .ok()?;
    map_added(&mut mapping, evolution.schema.held(), last);
    Some(serde_json::to_string(&mapping).expect("a name mapping serializes"))
}

/// Adds to `mapping` an entry for each of `columns` whose id is above `last`, with the columns that entry holds. For a
/// column `mapping` already maps, adds the entries for what it holds the same way. A new entry's name is removed from
/// every other entry of `mapping`, so a name maps to one id.
fn map_added(mapping: &mut Vec<MappedField>, columns: Vec<(i32, String, Type)>, last: i32) {
    for (id, name, ty) in columns {
        if id > last {
            mapping.iter_mut().for_each(|entry| entry.names.retain(|n| *n != name));
            let mut entry = MappedField {
                names: vec![name],
                field_id: Some(id),
                fields: Vec::new(),
            };
            map_added(&mut entry.fields, ty.held(), last);
            mapping.push(entry);
        } else if let Some(entry) = mapping.iter_mut().find(|e| e.field_id == Some(id)) {
            map_added(&mut entry.fields, ty.held(), last);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), open)
    }

    fn arr(t: DataType) -> DataType {
        DataType::Array(Box::new(t))
    }

    /// The names of a schema's fields, a struct's after its own as `parent.child`.
    fn names(fields: &[NestedField]) -> Vec<String> {
        let mut out = Vec::new();
        for f in fields {
            out.push(f.name.clone());
            if let Type::Struct(s) = &f.field_type {
                out.extend(s.fields.iter().map(|c| format!("{}.{}", f.name, c.name)));
            }
        }
        out
    }

    /// A table holds an open struct's other keys as a string column of the setting's name, or holds none.
    #[test]
    fn a_table_holds_the_other_keys_as_their_setting_says() {
        let record = st(&[("a", DataType::I64), ("o", st(&[("k", DataType::I64)], true))], true);
        for (other_keys, expected) in [
            (OtherKeys::default(), vec!["a", "o", "o.k", "o.rest", "rest"]),
            (
                OtherKeys::Column("extra".into()),
                vec!["a", "extra", "o", "o.extra", "o.k"],
            ),
            (OtherKeys::Drop, vec!["a", "o", "o.k"]),
        ] {
            let e = table_schema(&record, &other_keys, None, 0, 2).unwrap();
            assert_eq!(names(&e.schema.fields), expected, "{other_keys:?}");
        }
        let named = st(&[("extra", DataType::Str)], true);
        assert!(
            table_schema(&named, &OtherKeys::Column("extra".into()), None, 0, 2)
                .unwrap_err()
                .contains("conflicts with the column designated for other keys")
        );
    }

    #[test]
    fn a_name_mapping_takes_each_column_added_under_its_name() {
        let map = Type::Map(serde_json::json!({
            "type": "map", "key-id": 16, "key": "string", "value-id": 17, "value-required": false, "value": "string",
        }));
        let s = Type::Struct(StructType {
            fields: vec![
                field(2, "a", prim(Primitive::Long)),
                field(12, "b", prim(Primitive::Long)),
            ],
        });
        let unmapped = Type::Struct(StructType {
            fields: vec![
                field(5, "c", prim(Primitive::Long)),
                field(13, "d", prim(Primitive::Long)),
            ],
        });
        let evolution = Evolution {
            schema: Schema {
                kind: StructTag,
                schema_id: 1,
                identifier_field_ids: Vec::new(),
                fields: vec![field(1, "s", s), field(4, "u", unmapped), field(14, "x", list(15, map))],
            },
            last_column_id: 17,
            changed: Vec::new(),
            typed: Vec::new(),
        };
        // Column 3, since dropped, was once named `x`; `u` is in the table but not in the mapping.
        let mapping = r#"[{"field-id": 1, "names": ["s"], "fields": [{"field-id": 2, "names": ["a"]}]},
            {"field-id": 3, "names": ["x", "old"]}, {"names": ["imported"]}]"#;
        let properties = BTreeMap::from([(NAME_MAPPING.to_string(), mapping.to_string())]);
        let updated = name_mapping(&properties, &evolution, 11, "t").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&updated).unwrap(),
            serde_json::json!([
                {"field-id": 1, "names": ["s"], "fields": [{"field-id": 2, "names": ["a"]}, {"field-id": 12, "names": ["b"]}]},
                {"field-id": 3, "names": ["old"]},
                {"names": ["imported"]},
                {"field-id": 14, "names": ["x"], "fields": [{"field-id": 15, "names": ["element"], "fields": [
                    {"field-id": 16, "names": ["key"]}, {"field-id": 17, "names": ["value"]},
                ]}]},
            ])
        );
        assert_eq!(
            name_mapping(&properties, &evolution, 17, "t"),
            None,
            "a schema that adds no column changes none"
        );
        assert_eq!(
            name_mapping(&BTreeMap::new(), &evolution, 11, "t"),
            None,
            "a table with no mapping gets none"
        );
        let broken = BTreeMap::from([(NAME_MAPPING.to_string(), "{".to_string())]);
        let said = crate::logs::said(|| {
            let left = name_mapping(&broken, &evolution, 11, "t");
            assert_eq!(left, None, "a mapping that does not parse is left as it is");
        });
        assert!(
            matches!(&said[..], [(_, _, name, _)] if *name == "name_mapping_not_read"),
            "{said:?}"
        );
    }

    fn field(id: i32, name: &str, field_type: Type) -> NestedField {
        NestedField {
            id,
            name: name.to_string(),
            required: false,
            field_type,
            doc: None,
            other: Default::default(),
        }
    }

    fn prim(p: Primitive) -> Type {
        Type::Primitive(p)
    }

    fn list(element_id: i32, element: Type) -> Type {
        Type::List(ListType {
            element_id,
            element_required: false,
            element: Box::new(element),
        })
    }

    fn strukt(fields: Vec<NestedField>) -> Type {
        Type::Struct(StructType { fields })
    }

    /// A map of strings to strings, its key and its value of the ids given.
    fn strings(key: i32, value: i32) -> Type {
        Type::Map(serde_json::json!({"type": "map", "key-id": key, "key": "string",
            "value-id": value, "value-required": false, "value": "string"}))
    }

    /// `{ts: datetime, http: {status: i64, hdrs: array<str>}, tags: array<{k: str, ...}>, raw: bytes, v: variant}`
    fn record() -> DataType {
        st(
            &[
                ("ts", DataType::DateTime),
                (
                    "http",
                    st(&[("status", DataType::I64), ("hdrs", arr(DataType::Str))], false),
                ),
                ("tags", arr(st(&[("k", DataType::Str)], true))),
                ("raw", DataType::Bytes),
                ("v", DataType::Variant),
            ],
            false,
        )
    }

    #[test]
    fn a_new_table_takes_the_record_with_ids_a_level_at_a_time() {
        let e = table_schema(&record(), &OtherKeys::default(), None, 0, 2).unwrap();
        assert_eq!(e.schema.schema_id, 0);
        assert_eq!(e.last_column_id, 13);
        assert_eq!(
            e.schema.fields,
            vec![
                field(
                    1,
                    "http",
                    strukt(vec![
                        field(6, "hdrs", list(8, prim(Primitive::String))),
                        field(7, "status", prim(Primitive::Long)),
                    ])
                ),
                field(2, "raw", prim(Primitive::Binary)),
                field(
                    3,
                    "tags",
                    list(
                        9,
                        strukt(vec![
                            field(10, "k", prim(Primitive::String)),
                            field(11, OtherKeys::COLUMN, strings(12, 13)),
                        ])
                    )
                ),
                field(4, "ts", prim(Primitive::Timestamptz)),
                field(5, "v", prim(Primitive::String)),
            ]
        );
    }

    #[test]
    fn the_same_record_changes_nothing() {
        let first = table_schema(&record(), &OtherKeys::default(), None, 0, 2).unwrap();
        let again = table_schema(
            &record(),
            &OtherKeys::default(),
            Some(&first.schema),
            first.last_column_id,
            2,
        )
        .unwrap();
        assert!(again.changed.is_empty());
        assert_eq!(again.last_column_id, first.last_column_id);
        assert_eq!(again.schema, first.schema);
    }

    #[test]
    fn an_unknown_column_takes_the_records_type_keeping_its_id() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 3)
            .unwrap()
            .schema;
        table
            .fields
            .push(field(20, "u", prim(Primitive::Other("unknown".into()))));
        table
            .fields
            .push(field(21, "o", prim(Primitive::Other("unknown".into()))));
        let DataType::Struct(mut fields, _) = record() else {
            unreachable!("the record is a struct")
        };
        fields.insert("u".to_string(), DataType::Str);
        fields.insert("o".to_string(), st(&[("x", DataType::I64)], false));
        let e = table_schema(
            &DataType::Struct(fields, false),
            &OtherKeys::default(),
            Some(&table),
            21,
            3,
        )
        .unwrap();
        assert!(e.changed.is_empty());
        assert_eq!(e.typed, ["u", "o"]);
        assert_eq!(e.schema.schema_id, table.schema_id + 1);
        let u = e.schema.fields.iter().find(|f| f.name == "u").unwrap();
        assert_eq!((u.id, &u.field_type), (20, &prim(Primitive::String)));
        // A struct's fields take new ids.
        let o = e.schema.fields.iter().find(|f| f.name == "o").unwrap();
        assert_eq!(o.id, 21);
        assert_eq!(o.field_type, strukt(vec![field(22, "x", prim(Primitive::Long))]));
        assert_eq!(e.last_column_id, 22);

        // The same holds in a struct and as a list's element; a field that never holds a value leaves the column
        // `unknown`.
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 3)
            .unwrap()
            .schema;
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields
            .push(field(20, "u", prim(Primitive::Other("unknown".into()))));
        http.fields
            .push(field(21, "n", prim(Primitive::Other("unknown".into()))));
        table
            .fields
            .push(field(22, "l", list(23, prim(Primitive::Other("unknown".into())))));
        let wider = st(
            &[
                ("http", st(&[("u", DataType::Bool), ("n", DataType::Null)], false)),
                ("l", arr(DataType::F64)),
            ],
            false,
        );
        let e = table_schema(&wider, &OtherKeys::default(), Some(&table), 23, 3).unwrap();
        assert_eq!(e.typed, ["http.u", "l[]"]);
        let Type::Struct(http) = &e.schema.fields[0].field_type else {
            panic!("http is a struct")
        };
        assert_eq!(http.fields[2].field_type, prim(Primitive::Boolean));
        assert_eq!(http.fields[3].field_type, prim(Primitive::Other("unknown".into())));
        assert_eq!(
            e.schema.fields.last().unwrap().field_type,
            list(23, prim(Primitive::Double))
        );
    }

    #[test]
    fn a_new_nested_field_is_added_with_a_new_id_and_a_column_not_written_is_kept() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        table.schema_id = 3;
        table.fields.push(field(20, "gone", prim(Primitive::Int)));
        let grown = st(
            &[
                ("ts", DataType::DateTime),
                (
                    "http",
                    st(
                        &[
                            ("status", DataType::I64),
                            ("hdrs", arr(DataType::Str)),
                            ("peer", st(&[("ip", DataType::Str)], false)),
                        ],
                        false,
                    ),
                ),
                ("tags", arr(st(&[("k", DataType::Str), ("n", DataType::F64)], true))),
                ("raw", DataType::Bytes),
                ("v", DataType::Variant),
            ],
            false,
        );
        let e = table_schema(&grown, &OtherKeys::default(), Some(&table), 20, 2).unwrap();
        assert!(!e.changed.is_empty());
        assert_eq!(e.schema.schema_id, 4);
        assert_eq!(e.last_column_id, 23);
        let Type::Struct(http) = &e.schema.fields[0].field_type else {
            panic!("http is a struct")
        };
        assert_eq!(
            http.fields[2],
            field(21, "peer", strukt(vec![field(22, "ip", prim(Primitive::String))]))
        );
        let Type::List(tags) = &e.schema.fields[2].field_type else {
            panic!("tags is a list")
        };
        assert_eq!(
            *tags.element,
            strukt(vec![
                field(10, "k", prim(Primitive::String)),
                field(11, OtherKeys::COLUMN, strings(12, 13)),
                field(23, "n", prim(Primitive::Double)),
            ])
        );
        assert_eq!(e.schema.fields[5], field(20, "gone", prim(Primitive::Int)));
    }

    #[test]
    fn a_variant_is_a_new_variant_column_where_the_format_has_the_type_and_text_before() {
        let variant = || prim(Primitive::Other("variant".into()));
        let record = st(&[("a", DataType::I64), ("v", DataType::Variant)], false);
        let old = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        assert_eq!(old.fields[1], field(2, "v", prim(Primitive::String)));
        let new = table_schema(&record, &OtherKeys::default(), None, 0, 3).unwrap().schema;
        assert_eq!(new.fields[1], field(2, "v", variant()));

        // A table upgraded to version 3 keeps its text column, and a column added after takes the type.
        let grown = st(
            &[("a", DataType::I64), ("v", DataType::Variant), ("w", DataType::Variant)],
            false,
        );
        let e = table_schema(&grown, &OtherKeys::default(), Some(&old), 2, 3).unwrap();
        assert_eq!(
            e.schema.fields[1..],
            [field(2, "v", prim(Primitive::String)), field(3, "w", variant())]
        );
        assert!(
            table_schema(&grown, &OtherKeys::default(), Some(&e.schema), 3, 3)
                .unwrap()
                .changed
                .is_empty()
        );

        let text = st(&[("a", DataType::I64), ("v", DataType::Str)], false);
        assert!(
            table_schema(&text, &OtherKeys::default(), Some(&new), 2, 3).is_err(),
            "a variant column holds no text"
        );
    }

    /// A column the table holds narrower than the record types it takes the record's values, each converted as it is
    /// written; a duration is still no `int`.
    #[test]
    fn a_column_the_table_holds_narrower_is_written_as_its_type() {
        let table = Schema {
            kind: StructTag,
            schema_id: 0,
            identifier_field_ids: Vec::new(),
            fields: vec![
                field(1, "i", prim(Primitive::Int)),
                field(2, "f", prim(Primitive::Float)),
                field(3, "d", prim(Primitive::Date)),
                field(4, "ts", prim(Primitive::Timestamp)),
                field(5, "u", prim(Primitive::Uuid)),
                field(6, "x", prim(Primitive::Fixed(16))),
            ],
        };
        let narrow = st(
            &[
                ("i", DataType::I64),
                ("f", DataType::F64),
                ("d", DataType::DateTime),
                ("ts", DataType::DateTime),
                ("u", DataType::Str),
                ("x", DataType::Bytes),
            ],
            false,
        );
        let evolved = table_schema(&narrow, &OtherKeys::default(), Some(&table), 6, 2).unwrap();
        assert_eq!(
            (evolved.schema.fields.clone(), evolved.changed),
            (table.fields.clone(), Vec::<String>::new())
        );
        let file = crate::io::parquet::Schema::new(&narrow).unwrap();
        let fields = with_field_ids(file.named(), &evolved.schema)
            .unwrap()
            .0
            .fields()
            .clone();
        let types: Vec<_> = fields.iter().map(|f| f.data_type().clone()).collect();
        assert_eq!(
            types,
            vec![
                Arrow::Date32,
                Arrow::Float32,
                Arrow::Int32,
                Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                Arrow::FixedSizeBinary(16),
                Arrow::FixedSizeBinary(16),
            ]
        );
        assert!(
            fields[4].try_extension_type::<Uuid>().is_ok(),
            "a uuid is Parquet's UUID"
        );
        assert!(
            fields[5].try_extension_type::<Uuid>().is_err(),
            "a fixed[16] is no UUID"
        );
        assert!(
            table_schema(
                &st(&[("x", DataType::Str)], false),
                &OtherKeys::default(),
                Some(&table),
                6,
                2
            )
            .unwrap_err()
            .starts_with("x is fixed[16] in the table")
        );
        assert!(
            table_schema(
                &st(&[("u", DataType::Bytes)], false),
                &OtherKeys::default(),
                Some(&table),
                6,
                2
            )
            .unwrap_err()
            .starts_with("u is uuid in the table")
        );
        assert!(
            table_schema(
                &st(&[("i", DataType::Duration)], false),
                &OtherKeys::default(),
                Some(&table),
                4,
                2
            )
            .unwrap_err()
            .starts_with("i is int in the table")
        );
    }

    #[test]
    fn a_type_the_table_holds_otherwise_is_refused() {
        let table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let changed = st(
            &[
                ("http", st(&[("status", DataType::Str)], false)),
                ("ts", DataType::DateTime),
            ],
            false,
        );
        assert_eq!(
            table_schema(&changed, &OtherKeys::default(), Some(&table), 11, 2).unwrap_err(),
            "http.status is long in the table, and the record writes str there as string; rename the field in the \
             pipeline or the column in the table"
        );
        let mut other = table.clone();
        other
            .fields
            .push(field(12, "n", prim(Primitive::Other("decimal(10, 2)".into()))));
        let wide = st(&[("n", DataType::I64)], false);
        assert!(
            table_schema(&wide, &OtherKeys::default(), Some(&other), 12, 2)
                .unwrap_err()
                .starts_with("n is decimal(10, 2) in the table")
        );
        let flat = st(&[("http", DataType::Str)], false);
        assert!(
            table_schema(&flat, &OtherKeys::default(), Some(&table), 11, 2)
                .unwrap_err()
                .starts_with("http is struct in the table")
        );
        // A variant's column, as format versions 2 and 3 have it, takes no array or object, so a pipeline whose field
        // was a variant and is now one of those is refused.
        let array = |of| DataType::Array(Box::new(of));
        let object = st(&[("a", DataType::Variant)], false);
        for (was, is) in [
            (DataType::Variant, array(DataType::Variant)),
            (array(DataType::Variant), array(object)),
        ] {
            for version in [2, 3] {
                let held = table_schema(
                    &st(&[("v", was.clone())], false),
                    &OtherKeys::default(),
                    None,
                    0,
                    version,
                )
                .unwrap()
                .schema;
                let record = st(&[("v", is.clone())], false);
                let why = table_schema(&record, &OtherKeys::default(), Some(&held), 12, version).unwrap_err();
                assert!(why.starts_with('v') && why.contains(" in the table"), "{why}");
            }
        }
    }

    /// An `unknown` field holds no column, so the fields after it in a struct the record lacks take their own defaults.
    #[test]
    fn a_struct_the_record_lacks_takes_each_fields_default_past_an_unknown_field() {
        use arrow_array::cast::AsArray;
        let default = |mut f: NestedField, value: serde_json::Value| {
            f.other.insert("write-default".into(), value);
            f
        };
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let s = strukt(vec![
            field(20, "u", prim(Primitive::Other("unknown".into()))),
            NestedField {
                required: true,
                ..default(field(21, "a", prim(Primitive::Int)), serde_json::json!(7))
            },
            default(field(22, "b", prim(Primitive::String)), serde_json::json!("x")),
        ]);
        table.fields.push(default(field(19, "s", s), serde_json::json!({})));
        let parquet = crate::io::parquet::Schema::new(&record()).unwrap();
        let (_, defaults) = with_field_ids(parquet.named(), &table).unwrap();
        let Some(WriteDefault::Value(s)) = defaults.last() else {
            panic!("s takes a value")
        };
        let s = s.as_struct();
        assert_eq!(s.column_names(), ["a", "b"]);
        assert_eq!(s.column(0).as_primitive::<arrow_array::types::Int32Type>().value(0), 7);
        assert_eq!(s.column(1).as_string::<i32>().value(0), "x");
    }

    /// Parquet has no empty group, so a file holds no list or map of structs that hold only `unknown` fields.
    #[test]
    fn a_list_or_map_of_structs_of_only_unknown_fields_holds_no_column() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let parquet = crate::io::parquet::Schema::new(&record()).unwrap();
        let (before, _) = with_field_ids(parquet.named(), &table).unwrap();
        let unknown = strukt(vec![field(21, "u", prim(Primitive::Other("unknown".into())))]);
        let mut l = field(20, "l", list(22, unknown));
        l.other.insert("write-default".into(), serde_json::json!([{}]));
        let mut m = field(
            23,
            "m",
            Type::Map(serde_json::json!({"type": "map", "key-id": 24, "key": "string",
            "value-id": 25, "value": {"type": "struct", "fields": [{"id": 26, "name": "u", "required": false,
            "type": "unknown"}]}, "value-required": false})),
        );
        m.other.insert(
            "write-default".into(),
            serde_json::json!({"keys": ["k"], "values": [{}]}),
        );
        table.fields.extend([l, m]);
        let (written, _) = with_field_ids(parquet.named(), &table).unwrap();
        assert_eq!(written, before);
    }

    #[test]
    fn a_column_the_record_lacks_of_a_type_no_file_here_holds_is_refused() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields.push(field(12, "v", prim(Primitive::Other("file".into()))));
        let parquet = crate::io::parquet::Schema::new(&record()).unwrap();
        assert_eq!(
            with_field_ids(parquet.named(), &table).unwrap_err(),
            "the table's column http.v is a file, a type this writer cannot write"
        );
    }

    #[test]
    fn a_column_with_a_write_default_keeps_it_and_one_required_the_record_does_not_write_is_written() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields[1]
            .other
            .insert("write-default".into(), serde_json::json!(200));
        http.fields[1]
            .other
            .insert("initial-default".into(), serde_json::json!(0));
        let evolved = table_schema(&record(), &OtherKeys::default(), Some(&table), 11, 2)
            .unwrap()
            .schema;
        let Type::Struct(http) = &evolved.fields[0].field_type else {
            panic!("http is a struct")
        };
        assert_eq!(
            http.fields[1].other["write-default"], 200,
            "a schema evolved keeps a field's defaults"
        );
        assert_eq!(http.fields[1].other["initial-default"], 0);

        // Every row takes the default where the record does not write the column, so it may be required.
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields[1].required = true;
        let without = st(&[("http", st(&[("hdrs", arr(DataType::Str))], false))], false);
        let evolved = table_schema(&without, &OtherKeys::default(), Some(&table), 11, 2)
            .unwrap()
            .schema;
        assert_eq!(evolved.fields, table.fields);
    }

    #[test]
    fn a_required_column_the_record_does_not_write_is_refused() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields[1].required = true;
        let without = st(&[("http", st(&[("hdrs", arr(DataType::Str))], false))], false);
        assert_eq!(
            table_schema(&without, &OtherKeys::default(), Some(&table), 11, 2).unwrap_err(),
            "the table's column http.status is required, and the record does not write it"
        );
    }

    #[test]
    fn a_required_column_no_data_file_holds_is_refused() {
        let unknown = || strukt(vec![field(21, "u", prim(Primitive::Other("unknown".into())))]);
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let mut l = NestedField {
            required: true,
            ..field(20, "l", list(22, unknown()))
        };
        l.other.insert("write-default".into(), serde_json::json!([{}]));
        table.fields.push(l);
        assert_eq!(
            table_schema(&record(), &OtherKeys::default(), Some(&table), 11, 2).unwrap_err(),
            "the table's column l is required, and no data file holds a column of only `unknown` fields"
        );
        // The same holds in a struct the record writes.
        table.fields.pop();
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields.push(NestedField {
            required: true,
            ..field(26, "q", unknown())
        });
        assert_eq!(
            table_schema(&record(), &OtherKeys::default(), Some(&table), 11, 2).unwrap_err(),
            "the table's column http.q is required, and no data file holds a column of only `unknown` fields"
        );

        // The same holds below a struct the record lacks, since every row writes that struct as its default.
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let mut s = field(
            23,
            "s",
            strukt(vec![
                field(25, "a", prim(Primitive::Int)),
                NestedField {
                    required: true,
                    ..field(24, "o", unknown())
                },
            ]),
        );
        s.other.insert("write-default".into(), serde_json::json!({}));
        table.fields.push(s);
        let parquet = crate::io::parquet::Schema::new(&record()).unwrap();
        assert_eq!(
            with_field_ids(parquet.named(), &table).unwrap_err(),
            "the table's column s.o is required, and no data file holds a column of only `unknown` fields"
        );
        // A struct whose default is null is null in every row, so its required field is never missing.
        table.fields.last_mut().unwrap().other.clear();
        with_field_ids(parquet.named(), &table).unwrap();
    }

    /// A required column the record writes, at any depth, is kept required, and the files hold it required, so that a
    /// row that leaves it null is refused alone (`parquet::Schema::unfit`).
    #[test]
    fn a_required_column_the_record_writes_is_kept_and_written_required() {
        let mut table = table_schema(&record(), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        table.fields[3].required = true;
        let Type::Struct(http) = &mut table.fields[0].field_type else {
            panic!("http is a struct")
        };
        http.fields[1].required = true;
        let evolved = table_schema(&record(), &OtherKeys::default(), Some(&table), 11, 2)
            .unwrap()
            .schema;
        assert_eq!(evolved.fields, table.fields);
        let parquet = crate::io::parquet::Schema::new(&record()).unwrap();
        let (written, _) = with_field_ids(parquet.named(), &evolved).unwrap();
        assert!(!written.field(3).is_nullable());
        let Arrow::Struct(http) = written.field(0).data_type() else {
            panic!("http is a struct")
        };
        assert!(!http[1].is_nullable(), "http.status");
        assert!(
            http[0].is_nullable() && written.field(0).is_nullable(),
            "an optional column stays optional"
        );
    }

    /// A required column of a version 3 table's `variant` type takes every variant but a null.
    #[test]
    fn a_required_variant_column_takes_every_variant_but_a_null() {
        let record = st(&[("doc", DataType::Variant)], false);
        let evolve = |table: Option<&Schema>| {
            let evolved = table_schema(&record, &OtherKeys::default(), table, 1, VARIANT_VERSION);
            evolved.unwrap().schema
        };
        let mut table = evolve(None);
        table.fields[0].required = true;
        let parquet = crate::io::parquet::Schema::new(&record).unwrap();
        let (written, _) = with_field_ids(parquet.named(), &evolve(Some(&table))).unwrap();
        assert_eq!(
            crate::io::parquet::tests::unfit_for_required_variant(written),
            [false, false, false, true]
        );
    }

    /// A required column for the other keys, at any depth, takes a row that has other keys (`parquet::Schema::unfit`).
    #[test]
    fn a_required_other_keys_column_takes_a_row_with_other_keys() {
        use crate::io::parquet::tests::{record_with_other_keys, row_with_other_keys};
        fn required(fields: &mut [NestedField]) {
            for field in fields {
                field.required = true;
                if let Type::Struct(inner) = &mut field.field_type {
                    required(&mut inner.fields);
                }
            }
        }
        let record = record_with_other_keys();
        let mut table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        required(&mut table.fields);
        let route = crate::io::parquet::Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":1}"#);
        let schema = route.with_other_keys(&OtherKeys::default()).unwrap();
        let (written, _) = with_field_ids(schema.named(), &table).unwrap();
        assert_eq!(schema.with_written(written).unfit(&row), None);
    }

    #[test]
    fn a_field_that_never_holds_a_value_is_no_column() {
        let empty = st(
            &[
                ("a", DataType::I64),
                ("n", DataType::Null),
                ("l", arr(DataType::Null)),
                ("o", st(&[("n", DataType::Null)], false)),
            ],
            false,
        );
        let schema = table_schema(&empty, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a"]);
    }

    #[test]
    fn a_map_column_the_record_does_not_write_is_kept() {
        let mut table = table_schema(&st(&[("a", DataType::I64)], false), &OtherKeys::default(), None, 0, 2)
            .unwrap()
            .schema;
        let map = Type::Map(
            serde_json::json!({"type": "map", "key-id": 3, "key": "string", "value-id": 4,
            "value": "string", "value-required": false}),
        );
        table.fields.push(field(2, "m", map.clone()));
        let e = table_schema(
            &st(&[("a", DataType::I64)], false),
            &OtherKeys::default(),
            Some(&table),
            4,
            2,
        )
        .unwrap();
        assert!(e.changed.is_empty());
        assert_eq!(e.schema.fields[1].field_type, map);
    }

    /// A map column of string keys takes a struct whose fields' values fit its values, a variant, an open struct
    /// whose other keys are checked row by row, or, in a map of strings, the other keys' column. Any other is refused.
    #[test]
    fn a_map_column_takes_a_struct_a_variant_or_the_other_keys() {
        let map = |key: &str, value: &str| {
            Type::Map(serde_json::json!({"type": "map", "key-id": 90, "key": key,
                "value-id": 91, "value-required": false, "value": value}))
        };
        let table = |ty: Type| Schema {
            kind: StructTag,
            schema_id: 0,
            identifier_field_ids: Vec::new(),
            fields: vec![field(1, "m", ty)],
        };
        let open = st(&[("m", st(&[("a", DataType::I64)], true))], false);
        let closed = |t: DataType| st(&[("m", st(&[("a", t)], false))], false);
        let variant = st(&[("m", DataType::Variant)], false);
        let other_keys = st(&[("a", DataType::I64)], true);
        let rest = |ty: Type| Schema {
            fields: vec![field(1, "a", prim(Primitive::Long)), field(2, OtherKeys::COLUMN, ty)],
            ..table(prim(Primitive::Long))
        };
        let evolve = |record: &DataType, current: &Schema| {
            table_schema(record, &OtherKeys::default(), Some(current), 91, 2).map(|e| e.changed)
        };
        for (record, current) in [
            (&open, table(map("string", "long"))),
            (&closed(DataType::I64), table(map("string", "int"))),
            (&closed(DataType::Str), table(map("string", "uuid"))),
            (&closed(DataType::Bytes), table(map("string", "string"))),
            (&variant, table(map("string", "double"))),
            (&other_keys, rest(map("string", "string"))),
        ] {
            assert_eq!(evolve(record, &current), Ok(Vec::new()), "{record}");
        }
        for (record, current) in [
            (&closed(DataType::Str), table(map("string", "long"))),
            (&closed(DataType::Bytes), table(map("string", "uuid"))),
            (&variant, table(map("long", "string"))),
            (&variant, table(map("string", "decimal(10,2)"))),
            (&other_keys, rest(map("string", "long"))),
            (&st(&[("m", DataType::Str)], false), table(map("string", "string"))),
        ] {
            let why = evolve(record, &current).unwrap_err();
            assert!(why.contains("is map in the table"), "{record}: {why}");
        }
    }

    #[test]
    fn the_arrow_schema_carries_each_fields_id() {
        let record = record();
        let parquet = crate::io::parquet::Schema::new(&record).unwrap();
        let table = table_schema(&record, &OtherKeys::default(), None, 0, 2).unwrap().schema;
        let labelled = with_field_ids(parquet.named(), &table).unwrap().0;
        // Each field as the record's, but the other keys a map.
        for name in ["ts", "http", "raw", "v"] {
            let own = parquet.named().field_with_name(name).unwrap();
            assert!(labelled.field_with_name(name).unwrap().contains(own), "{name}");
        }
        let id = |f: &Field| {
            f.metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(|v| v.parse::<i32>().unwrap())
        };

        let http = labelled.field_with_name("http").unwrap();
        assert_eq!(id(http), Some(1));
        let Arrow::Struct(children) = http.data_type() else {
            panic!("http is a struct")
        };
        assert_eq!(id(&children[1]), Some(7));
        let Arrow::List(hdrs) = children[0].data_type() else {
            panic!("hdrs is a list")
        };
        assert_eq!((id(&children[0]), id(hdrs)), (Some(6), Some(8)));

        let tags = labelled.field_with_name("tags").unwrap();
        let Arrow::List(element) = tags.data_type() else {
            panic!("tags is a list")
        };
        let Arrow::Struct(tag) = element.data_type() else {
            panic!("a tag is a struct")
        };
        assert_eq!(
            (id(tags), id(element), id(&tag[0]), id(&tag[1])),
            (Some(3), Some(9), Some(10), Some(11))
        );
        let Arrow::Map(entries, false) = tag[1].data_type() else {
            panic!("the other keys are a map")
        };
        let Arrow::Struct(entry) = entries.data_type() else {
            panic!("a map's entries are a struct")
        };
        assert_eq!((id(&entry[0]), id(&entry[1])), (Some(12), Some(13)));
        assert_eq!(
            (entry[0].data_type(), entry[1].data_type()),
            (&Arrow::Utf8, &Arrow::Utf8)
        );
        assert_eq!(id(labelled.field_with_name("v").unwrap()), Some(5));
    }
}
