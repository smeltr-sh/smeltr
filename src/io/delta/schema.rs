//! The table's schema from the route's record, in Delta's JSON schema, with column mapping by name.
//!
//! The record is written as `io::parquet` writes it, and the table's schema mirrors that file field for field: an
//! open struct's `rest` is a new map column of strings, a variant is a string, and a time is a `timestamp`. A row
//! that leaves null a column the table holds not nullable is refused alone.
//!
//! A missing table takes the record as its schema. A table that exists keeps every column; a field it lacks, at any
//! depth, is added as a nullable column; a field it holds narrower (a `byte`, `short`, `integer`, `float`, `date` or
//! `timestamp_ntz`, as `parquet::narrows` says) is written as that type; a map column of string keys takes a struct, a
//! variant or the other keys, each member an entry (`table::fills_map`); a field it holds as another type is refused,
//! and the user renames the field in the pipeline or the column in the table. Under column mapping by name each new
//! column takes the next column id and a physical name of its own, and the Parquet files name their columns by those
//! physical names.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType as Arrow, Field, Fields, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::{Map, Value, json};

use super::default::{self, CURRENT_DEFAULT};
use super::log::{Metadata, Protocol, Snapshot, uuid};
use super::table::{ordered, stats_columns};
use crate::core::column::DataType;
use crate::io::compact;
use crate::io::parquet::{at, columns, other_keys_columns, variant_group, written_type};
use crate::io::table::{Kind, comment, fills_map, left_null, mismatch, takes_leaf};
use crate::plan::config::OtherKeys;

const PHYSICAL_NAME: &str = "delta.columnMapping.physicalName";
const COLUMN_ID: &str = "delta.columnMapping.id";
const TYPE_CHANGES: &str = "delta.typeChanges";
const NESTED_IDS: &str = "delta.columnMapping.nested.ids";
const COMMENT: &str = "comment";
/// The type of a column that holds a variant in Parquet's variant encoding, under the `variantType` feature.
pub(super) const VARIANT: &str = "variant";

/// Spark's JSON struct: the table's schema, or a struct column's type.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StructType {
    pub fields: Vec<StructField>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StructField {
    pub(crate) name: String,
    pub(crate) data_type: Type,
    pub(crate) nullable: bool,
    pub(crate) metadata: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Type {
    /// A primitive type's name as the log spells it: `long`, `decimal(10,2)`.
    Primitive(String),
    Struct(StructType),
    Array {
        element: Box<Type>,
        contains_null: bool,
    },
    Map {
        key: Box<Type>,
        value: Box<Type>,
        value_contains_null: bool,
    },
}

impl StructType {
    /// The schema in a `metaData` action's `schemaString`.
    pub(crate) fn parse(schema_string: &str) -> Result<StructType, String> {
        let value: Value = serde_json::from_str(schema_string).map_err(|e| format!("the table's schema: {e}"))?;
        match parse_type(&value)? {
            Type::Struct(s) => Ok(s),
            other => Err(format!("the table's schema is {}, and must be a struct", other.name())),
        }
    }

    /// The schema of the table `protocol` and `metadata` describe. A table that maps no columns finds its
    /// columns by name, so its schema is given no physical names and no ids.
    pub(crate) fn of(protocol: &Protocol, metadata: &Metadata) -> Result<StructType, String> {
        let mut schema = StructType::parse(&metadata.schema_string)?;
        if mapping_mode(protocol, metadata) == "none" {
            schema.fields.iter_mut().for_each(StructField::unmap);
        }
        Ok(schema)
    }

    /// The schema as a `metaData` action's `schemaString` carries it.
    pub(crate) fn to_json(&self) -> String {
        self.value().to_string()
    }

    /// The fields on the way to the one at `path`, which is last, each found by the name `named` gives it. None when the
    /// table has no such field, or it is within an array or a map.
    pub(super) fn path<'a>(
        &self,
        path: impl IntoIterator<Item = &'a str>,
        named: impl Fn(&StructField) -> &str,
    ) -> Option<Vec<&StructField>> {
        let mut fields = self.fields.as_slice();
        (path.into_iter())
            .map(|name| {
                let field = fields.iter().find(|field| named(field) == name)?;
                fields = match &field.data_type {
                    Type::Struct(inner) => &inner.fields,
                    _ => &[],
                };
                Some(field)
            })
            .collect()
    }

    fn value(&self) -> Value {
        let fields: Vec<Value> = self
            .fields
            .iter()
            .map(|f| {
                json!({
                    "name": f.name,
                    "type": f.data_type.value(),
                    "nullable": f.nullable,
                    "metadata": f.metadata,
                })
            })
            .collect();
        json!({"type": "struct", "fields": fields})
    }
}

impl StructField {
    /// The name the column has in the data files: its physical name under column mapping, else its name.
    pub(crate) fn physical_name(&self) -> &str {
        self.metadata
            .get(PHYSICAL_NAME)
            .and_then(Value::as_str)
            .unwrap_or(&self.name)
    }

    /// The column's id under column mapping, which the data files carry as the Parquet field id.
    pub(crate) fn column_id(&self) -> Option<i64> {
        self.metadata.get(COLUMN_ID).and_then(Value::as_i64)
    }

    /// Takes away the column's physical names and ids, at any depth. It then goes by its own name.
    pub(crate) fn unmap(&mut self) {
        fn unmap(ty: &mut Type) {
            match ty {
                Type::Primitive(_) => {}
                Type::Struct(s) => s.fields.iter_mut().for_each(StructField::unmap),
                Type::Array { element, .. } => unmap(element),
                Type::Map { key, value, .. } => {
                    unmap(key);
                    unmap(value);
                }
            }
        }
        (self.metadata).retain(|key, _| ![PHYSICAL_NAME, COLUMN_ID, NESTED_IDS].contains(&key.as_str()));
        unmap(&mut self.data_type);
    }
}

impl Type {
    /// The fields of a struct, or of an array's structs.
    fn fields_mut(&mut self) -> &mut [StructField] {
        match self {
            Type::Struct(s) => &mut s.fields,
            Type::Array { element, .. } => element.fields_mut(),
            Type::Primitive(_) | Type::Map { .. } => &mut [],
        }
    }

    fn value(&self) -> Value {
        match self {
            Type::Primitive(name) => Value::String(name.clone()),
            Type::Struct(s) => s.value(),
            Type::Array { element, contains_null } => json!({
                "type": "array",
                "elementType": element.value(),
                "containsNull": contains_null,
            }),
            Type::Map {
                key,
                value,
                value_contains_null,
            } => json!({
                "type": "map",
                "keyType": key.value(),
                "valueType": value.value(),
                "valueContainsNull": value_contains_null,
            }),
        }
    }

    /// The type's name as a refusal spells it.
    pub(crate) fn name(&self) -> &str {
        match self {
            Type::Primitive(name) => name,
            Type::Struct(_) => "struct",
            Type::Array { .. } => "array",
            Type::Map { .. } => "map",
        }
    }
}

fn parse_type(value: &Value) -> Result<Type, String> {
    let object = match value {
        Value::String(name) => return Ok(Type::Primitive(name.clone())),
        Value::Object(object) => object,
        other => return Err(format!("a type in the table's schema is {other}")),
    };
    let tag = object.get("type").and_then(Value::as_str);
    let get = |key: &str| {
        object
            .get(key)
            .ok_or_else(|| format!("a {} type in the table's schema has no {key}", tag.unwrap_or("")))
    };
    let flag = |key: &str| {
        get(key)?
            .as_bool()
            .ok_or_else(|| format!("{key} in the table's schema is no boolean"))
    };
    match tag {
        Some("struct") => {
            let fields = get("fields")?
                .as_array()
                .ok_or("a struct's fields in the table's schema are no array")?;
            Ok(Type::Struct(StructType {
                fields: fields.iter().map(parse_field).collect::<Result<_, _>>()?,
            }))
        }
        Some("array") => Ok(Type::Array {
            element: Box::new(parse_type(get("elementType")?)?),
            contains_null: flag("containsNull")?,
        }),
        Some("map") => Ok(Type::Map {
            key: Box::new(parse_type(get("keyType")?)?),
            value: Box::new(parse_type(get("valueType")?)?),
            value_contains_null: flag("valueContainsNull")?,
        }),
        _ => Err(format!(
            "the table's schema holds a type this writer does not know: {value}"
        )),
    }
}

fn parse_field(value: &Value) -> Result<StructField, String> {
    let object = value
        .as_object()
        .ok_or_else(|| format!("a field in the table's schema is {value}"))?;
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("a field in the table's schema has no name: {value}"))?;
    let data_type = parse_type(
        object
            .get("type")
            .ok_or_else(|| format!("the table's column {name} has no type"))?,
    )?;
    let nullable = object
        .get("nullable")
        .and_then(Value::as_bool)
        .ok_or_else(|| format!("the table's column {name} does not say whether it is nullable"))?;
    let metadata = match object.get("metadata") {
        None => Map::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(other) => return Err(format!("the table's column {name} has metadata {other}")),
    };
    Ok(StructField {
        name: name.to_string(),
        data_type,
        nullable,
        metadata,
    })
}

/// The table's `delta.columnMapping.mode`, or `none` when its protocol does not require readers to map columns
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping).
pub(crate) fn mapping_mode<'a>(protocol: &Protocol, metadata: &'a Metadata) -> &'a str {
    let mapped = protocol.min_reader_version == 2 || protocol.reads("columnMapping");
    (metadata.property("delta.columnMapping.mode").filter(|_| mapped)).unwrap_or("none")
}

/// The table's column mapping: `delta.columnMapping.mode` absent or `none`, or `name` or `id` with
/// `delta.columnMapping.maxColumnId`. A writer writes `name` and `id` alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mapping {
    None,
    /// `iceberg` when the table is IcebergCompatV2: each new array's element, and map's key and value, takes an id
    /// under `delta.columnMapping.nested.ids` too, and a column widens only as Iceberg lets it.
    Name {
        max_column_id: i64,
        iceberg: bool,
    },
}

#[cfg(test)]
impl Mapping {
    pub(crate) fn name(max_column_id: i64) -> Mapping {
        Mapping::Name {
            max_column_id,
            iceberg: false,
        }
    }

    pub(crate) fn iceberg(max_column_id: i64) -> Mapping {
        Mapping::Name {
            max_column_id,
            iceberg: true,
        }
    }
}

/// The table's schema for a record, and whether it differs from the table's current one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Evolution {
    pub(crate) schema: StructType,
    /// The table's mapping with the schema's new columns counted: under `Name`, the highest column id assigned.
    pub(crate) mapping: Mapping,
    /// Whether a column was widened.
    pub(crate) widened: bool,
    /// The columns of the table that `schema` adds or widens, by their paths. When any, a commit sets `schema`.
    pub(crate) changed: Vec<String>,
}

/// How a new column of a variant is written: as a `string`, a string variant as itself and any other value as its
/// JSON, or as Delta's `variant`, which only a table with the `variantType` feature holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Variants {
    Json,
    Native,
}

/// The schema a table must have for `record` to be written to it, its other keys as `other_keys` says. With no
/// `current` schema the table is new, and the caller passes `Mapping::None`, or `Mapping::name(0)` to map it. Under
/// `Name` each new column, nested ones too, takes the next id above `max_column_id` and a fresh physical name; under
/// `None` it takes no metadata. When the table lets its columns widen, `widen` says how. A column
/// with a narrower type than the record's is widened to the record's type where the protocol allows, and the change is
/// recorded under `delta.typeChanges`. Partition columns are not widened: their values are text in the log, which a
/// reader of the wider type may not read. A new column of a variant is written as `variants` says.
///
/// Err names the field when the record is no struct, a column holds a type other than the record's, a column is not
/// nullable, or a new column's name differs only in case from another's.
pub(crate) fn table_schema(
    record: &DataType,
    other_keys: &OtherKeys,
    current: Option<&StructType>,
    mapping: Mapping,
    widen: Option<TypeWidening>,
    variants: Variants,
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
    let mut ids = Ids {
        mapping,
        other_keys_columns,
        widen,
        variants,
        changed: Vec::new(),
        widened: false,
        type_changes: Vec::new(),
    };
    let fields = match current {
        None => ids.fresh_fields(&columns, "")?,
        Some(current) => ids.evolve_fields(&current.fields, &columns, "")?,
    };
    Ok(Evolution {
        schema: StructType { fields },
        mapping: ids.mapping,
        widened: ids.widened,
        changed: ids.changed,
    })
}

/// The arrow schema the Parquet files are written with: `arrow` with every field `schema` names, at any depth and
/// through a list's element, renamed to its physical name and carrying its column id under `PARQUET:field_id`.
/// Fields are matched by name; one `schema` does not name is kept as it is.
pub(crate) fn physical(arrow: &ArrowSchema, schema: &StructType) -> Arc<ArrowSchema> {
    let fields: Fields = arrow.fields().iter().map(|f| mapped(f, &schema.fields)).collect();
    Arc::new(ArrowSchema::new_with_metadata(fields, arrow.metadata().clone()))
}

fn mapped(field: &Field, table: &[StructField]) -> Field {
    let Some(t) = table.iter().find(|t| t.name == *field.name()) else {
        return field.clone();
    };
    let id = t.column_id();
    let nested = t.metadata.get(NESTED_IDS).and_then(Value::as_object);
    let data_type = mapped_type(field.data_type(), &t.data_type, nested, t.physical_name());
    let field = field.clone().with_name(t.physical_name()).with_data_type(data_type);
    with_id(field.with_nullable(t.nullable), id)
}

/// `table`'s type for `arrow`'s, with each list's element carrying its id in `nested`, the ids of the nearest struct
/// field's arrays, under the key `key` and `.element`.
fn mapped_type(arrow: &Arrow, table: &Type, nested: Option<&Map<String, Value>>, key: &str) -> Arrow {
    match (arrow, table) {
        (Arrow::Struct(fields), Type::Struct(s)) => {
            Arrow::Struct(fields.iter().map(|f| mapped(f, &s.fields)).collect())
        }
        (Arrow::List(element), Type::Array { element: t, .. }) => {
            let key = format!("{key}.element");
            let id = nested.and_then(|ids| ids.get(&key)).and_then(Value::as_i64);
            let data_type = mapped_type(element.data_type(), t, nested, &key);
            Arrow::List(Arc::new(with_id(
                element.as_ref().clone().with_data_type(data_type),
                id,
            )))
        }
        // A variant, which the record writes as a string (`parquet::Schema::with_written`).
        (Arrow::Utf8, Type::Primitive(p)) if p == VARIANT => variant_group(),
        (other, Type::Primitive(p)) => narrow(p).unwrap_or_else(|| other.clone()),
        // A struct, a variant or other keys, which `Ids::fills` admitted, so its values are a primitive this writer
        // reads.
        (_, Type::Map { value, .. }) => {
            let part = |name: &str, data_type: Arrow, nullable: bool| {
                let id = nested
                    .and_then(|ids| ids.get(&format!("{key}.{name}")))
                    .and_then(Value::as_i64);
                with_id(Field::new(name, data_type, nullable), id)
            };
            let Type::Primitive(v) = &**value else {
                unreachable!("a map the record writes holds primitive values")
            };
            let value = default::arrow(&kind(v).expect("a map the record writes holds values this writer reads"));
            let entries = Fields::from(vec![part("key", Arrow::Utf8, false), part("value", value, true)]);
            Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
        }
        (other, _) => other.clone(),
    }
}

/// `field` as a data file of the table holds it, at any depth: under its physical name, with its column id, of the type
/// Parquet's own type reads as (`table::for_each_batch`). Err for a type this writer does not know.
pub(crate) fn file_field(field: &StructField) -> Result<Field, String> {
    let nested = field.metadata.get(NESTED_IDS).and_then(Value::as_object);
    let data_type = file_type(&field.data_type, nested, field.physical_name())?;
    let field_in_file = Field::new(field.physical_name(), data_type, field.nullable);
    Ok(with_id(field_in_file, field.column_id()))
}

/// `ty` as a data file holds it, a list's or a map's parts carrying their ids from `nested`, the ids of the nearest
/// struct field's arrays, under `key` and the part's name.
fn file_type(ty: &Type, nested: Option<&Map<String, Value>>, key: &str) -> Result<Arrow, String> {
    let part = |name: &str, ty: &Type, nullable: bool| {
        let key = format!("{key}.{name}");
        let id = nested.and_then(|ids| ids.get(&key)).and_then(Value::as_i64);
        Ok::<_, String>(with_id(Field::new(name, file_type(ty, nested, &key)?, nullable), id))
    };
    Ok(match ty {
        Type::Struct(s) => Arrow::Struct(s.fields.iter().map(file_field).collect::<Result<Fields, String>>()?),
        Type::Array { element, contains_null } => Arrow::List(Arc::new(part("element", element, *contains_null)?)),
        Type::Map {
            key: k,
            value,
            value_contains_null,
        } => {
            let entries = Fields::from(vec![
                part("key", k, false)?,
                part("value", value, *value_contains_null)?,
            ]);
            Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
        }
        Type::Primitive(p) => primitive_arrow(p)
            .ok_or_else(|| format!("the table holds a column of type {p}, which Smeltr does not read"))?,
    })
}

/// The primitive the log names `p` as a data file has it. None for one this writer does not know.
fn primitive_arrow(p: &str) -> Option<Arrow> {
    if p == VARIANT {
        return Some(variant_group());
    }
    let decimal = || decimal(p).map(|(precision, scale)| Arrow::Decimal128(precision, scale));
    kind(p).map(|kind| default::arrow(&kind)).or_else(decimal)
}

/// The typed fields a checkpoint's `add` may have: `partitionValues_parsed`, when the table is partitioned, and then
/// `stats_parsed`, of the columns that take statistics. Each column goes by its physical name, and has the type it has in
/// a data file.
pub(crate) fn typed_fields(snapshot: &Snapshot) -> Result<Vec<Field>, String> {
    let schema = StructType::of(&snapshot.protocol, &snapshot.metadata)?;
    let typed = |ty: &Type| match ty {
        Type::Primitive(p) => primitive_arrow(p).map(|arrow| match arrow {
            // Arrow parses and writes a zone given by its name only with `chrono-tz`.
            Arrow::Timestamp(unit, Some(_)) => Arrow::Timestamp(unit, Some("+00:00".into())),
            other => other,
        }),
        _ => None,
    };
    let columns = stats_columns(&schema, &snapshot.metadata, &ordered(snapshot)?);
    let bound = |path: &[String], ty: &Type| {
        typed(ty).filter(|_| matches!(ty, Type::Primitive(p) if has_bounds(p)) && columns.contains(path))
    };
    let count = |path: &[String], _: &Type| columns.contains(path).then_some(Arrow::Int64);
    let (partitions, data): (Vec<_>, Vec<_>) =
        (schema.fields.iter()).partition(|field| snapshot.metadata.partition_columns.contains(&field.name));
    let named = |(name, ty): (&str, Option<Arrow>)| Some(Field::new(name, ty?, true));
    let statistics = [
        ("numRecords", Some(Arrow::Int64)),
        ("tightBounds", Some(Arrow::Boolean)),
        ("minValues", nested(&data, &[], &bound)),
        ("maxValues", nested(&data, &[], &bound)),
        ("nullCount", nested(&data, &[], &count)),
    ];
    let statistics = Arrow::Struct(statistics.into_iter().filter_map(named).collect());
    let fields = [
        ("partitionValues_parsed", nested(&partitions, &[], &|_, ty| typed(ty))),
        ("stats_parsed", Some(statistics)),
    ];
    Ok(fields.into_iter().filter_map(named).collect())
}

/// A struct of `fields`, which are at the physical path `above`, by their physical names. Each is a struct of its own
/// fields or what `leaf` types its path and type as. A field `leaf` has no type for is left out. None when no field is
/// left.
fn nested(
    fields: &[&StructField],
    above: &[String],
    leaf: &impl Fn(&[String], &Type) -> Option<Arrow>,
) -> Option<Arrow> {
    let typed = |field: &&StructField| {
        let path = [above, &[field.physical_name().to_string()]].concat();
        let ty = match &field.data_type {
            Type::Struct(s) => nested(&s.fields.iter().collect::<Vec<_>>(), &path, leaf),
            other => leaf(&path, other),
        };
        Some(Field::new(field.physical_name(), ty?, true))
    };
    let fields: Fields = fields.iter().filter_map(typed).collect();
    (!fields.is_empty()).then_some(Arrow::Struct(fields))
}

/// Whether the primitive the log names `from` widens to the one it names `to`: as Iceberg widens it when `iceberg`,
/// and otherwise as Delta does.
fn primitive_widens(from: &str, to: &str, iceberg: bool) -> bool {
    (primitive_arrow(from).zip(primitive_arrow(to))).is_some_and(|(from, to)| compact::widens(&from, &to, !iceberg))
}

/// The precision and scale of the primitive the log names `t`, when it is a decimal.
fn decimal(t: &str) -> Option<(u8, i8)> {
    let (p, s) = t.strip_prefix("decimal(")?.strip_suffix(')')?.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

fn with_id(field: Field, id: Option<i64>) -> Field {
    let Some(id) = id else { return field };
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
    field.with_metadata(metadata)
}

/// A top-level column the record does not write, which takes its default in every row of the files.
#[derive(Clone, Debug)]
pub(crate) struct Defaulted {
    /// The column's name in the table.
    pub(crate) name: String,
    /// The column as the files carry it.
    pub(crate) field: Field,
    kind: Kind,
    /// One row of `field`'s type.
    pub(crate) value: ArrayRef,
}

impl PartialEq for Defaulted {
    fn eq(&self, other: &Defaulted) -> bool {
        (self.name == other.name && self.field == other.field && self.kind == other.kind)
            && self.value.to_data() == other.value.to_data()
    }
}

/// Each of `schema`'s top-level columns `arrow` does not hold that has a default this writer reads, in the table's
/// order.
pub(crate) fn defaulted(arrow: &ArrowSchema, schema: &StructType) -> Vec<Defaulted> {
    (schema.fields.iter())
        .filter(|f| arrow.field_with_name(&f.name).is_err())
        .filter_map(|f| {
            let (kind, value) = default_of(f)?;
            let field = Field::new(f.physical_name(), default::arrow(&kind), true);
            Some(Defaulted {
                name: f.name.clone(),
                field: with_id(field, f.column_id()),
                kind,
                value,
            })
        })
        .collect()
}

/// `field`'s default, where it is a literal of its primitive type (`default::value`).
pub(crate) fn default_of(field: &StructField) -> Option<(Kind, ArrayRef)> {
    let sql = field.metadata.get(CURRENT_DEFAULT)?.as_str()?;
    let Type::Primitive(p) = &field.data_type else {
        return None;
    };
    let kind = kind(p)?;
    let value = default::value(sql, &kind)?;
    Some((kind, value))
}

/// The Parquet type a column of the primitive the log names `p` is written as, where it is narrower than any record
/// type.
pub(crate) fn narrow(p: &str) -> Option<Arrow> {
    kind(p).as_ref().and_then(Kind::narrowed)
}

/// The kind of the primitive type the log names `primitive`, when it is one this writer reads a value of.
pub(crate) fn kind(primitive: &str) -> Option<Kind> {
    match primitive {
        "boolean" => Some(Kind::Boolean),
        "byte" => Some(Kind::Byte),
        "short" => Some(Kind::Short),
        "integer" => Some(Kind::Int),
        "long" => Some(Kind::Long),
        "float" => Some(Kind::Float),
        "double" => Some(Kind::Double),
        "date" => Some(Kind::Date),
        "timestamp" => Some(Kind::Timestamptz),
        "timestamp_ntz" => Some(Kind::Timestamp),
        "string" => Some(Kind::String),
        "binary" => Some(Kind::Binary),
        _ => None,
    }
}

/// Whether a file's statistics may have a lowest and a highest value for a column whose primitive type the log calls
/// `primitive`.
pub(crate) fn has_bounds(primitive: &str) -> bool {
    !matches!(primitive, "boolean" | "binary" | VARIANT)
}

/// The top-level column `name` a table is partitioned by: its physical name and its kind.
///
/// Err when the table has no such column, or holds it as a type no partition value of this writer's takes.
pub(crate) fn partition_column(schema: &StructType, name: &str) -> Result<(String, Kind), String> {
    let field = schema
        .fields
        .iter()
        .find(|f| f.name == name)
        .ok_or_else(|| format!("the table is partitioned by {name}, which is no column of its schema"))?;
    let kind = match &field.data_type {
        Type::Primitive(p) => kind(p),
        _ => None,
    };
    let kind = kind.ok_or_else(|| {
        format!(
            "the table is partitioned by {name}, a {} column, and this writer writes no partition value of that type",
            field.data_type.name()
        )
    })?;
    Ok((field.physical_name().to_string(), kind))
}

/// Whether `new` is `old` with only some of its types widened, as another writer widens a table: each of `old`'s
/// fields still in it, the type of each the same or one the protocol lets it widen to, and each widened field's type
/// changes its earlier ones and more. Files of `old`'s types may still be added to such a table.
pub(crate) fn only_widened(old: &StructType, new: &StructType) -> bool {
    old.fields.iter().all(|old| {
        let Some(new) = new.fields.iter().find(|f| f.name == old.name) else {
            return false;
        };
        let changes = |f: &StructField| f.metadata.get(TYPE_CHANGES).and_then(Value::as_array).cloned();
        let (was, now) = (changes(old).unwrap_or_default(), changes(new).unwrap_or_default());
        let recorded = old.data_type == new.data_type || (now.len() > was.len() && now.starts_with(&was));
        old.nullable == new.nullable && recorded && widens(&old.data_type, &new.data_type)
    })
}

/// Whether type `from` is `to`, or widens to it as the protocol's type widening allows.
fn widens(from: &Type, to: &Type) -> bool {
    match (from, to) {
        (Type::Primitive(from), Type::Primitive(to)) => from == to || primitive_widens(from, to, false),
        (Type::Struct(from), Type::Struct(to)) => only_widened(from, to),
        (
            Type::Array {
                element: from,
                contains_null: a,
            },
            Type::Array {
                element: to,
                contains_null: b,
            },
        ) => a == b && widens(from, to),
        (
            Type::Map {
                key: k1,
                value: v1,
                value_contains_null: a,
            },
            Type::Map {
                key: k2,
                value: v2,
                value_contains_null: b,
            },
        ) => a == b && widens(k1, k2) && widens(v1, v2),
        _ => false,
    }
}

/// The keys `delta.columnMapping.nested.ids` gives the arrays and maps in `t`, the type of the struct field whose
/// physical name is `key`. A struct's own fields key theirs under their own names.
fn nested_keys(t: &Type, key: &str, out: &mut Vec<String>) {
    let mut at = |suffix: &str, t: &Type| {
        let key = format!("{key}.{suffix}");
        out.push(key.clone());
        nested_keys(t, &key, out);
    };
    match t {
        Type::Array { element, .. } => at("element", element),
        Type::Map { key: k, value, .. } => {
            at("key", k);
            at("value", value);
        }
        Type::Primitive(_) | Type::Struct(_) => {}
    }
}

/// Gives each field in `fields`, at any depth, that has no comment the one `schemas` give its path under `path`. An
/// array's element has the array's path. Returns whether any field got one.
pub(crate) fn describe(fields: &mut [StructField], path: &str, schemas: &[Arc<crate::schema::Schema>]) -> bool {
    let mut given = false;
    for field in fields {
        let path = at(path, &field.name);
        let had = field.metadata.get(COMMENT).and_then(Value::as_str);
        if had.is_none_or(str::is_empty)
            && let Some(text) = comment(schemas, &path)
        {
            field.metadata.insert(COMMENT.to_string(), json!(text));
            given = true;
        }
        given |= describe(field.data_type.fields_mut(), &path, schemas);
    }
    given
}

/// Every struct field in `fields`, at any depth.
fn struct_fields<'a>(fields: &'a [StructField], out: &mut Vec<&'a StructField>) {
    fn of<'a>(t: &'a Type, out: &mut Vec<&'a StructField>) {
        match t {
            Type::Primitive(_) => {}
            Type::Struct(s) => struct_fields(&s.fields, out),
            Type::Array { element, .. } => of(element, out),
            Type::Map { key, value, .. } => {
                of(key, out);
                of(value, out);
            }
        }
    }
    for f in fields {
        out.push(f);
        of(&f.data_type, out);
    }
}

/// The largest id `schema` gives a column, or an array's element or a map's key or value; 0 when it gives none.
pub(crate) fn max_id(schema: &StructType) -> i64 {
    let mut fields = Vec::new();
    struct_fields(&schema.fields, &mut fields);
    let nested = (fields.iter())
        .filter_map(|f| f.metadata.get(NESTED_IDS).and_then(Value::as_object))
        .flat_map(|ids| ids.values().filter_map(Value::as_i64));
    (fields.iter().filter_map(|f| f.column_id()))
        .chain(nested)
        .max()
        .unwrap_or(0)
}

/// What keeps `schema` from an IcebergCompatV2 table this writer writes: an array's element, or a map's key or value,
/// without its id, or a type change Iceberg does not make. The message names the column.
pub(crate) fn not_iceberg(schema: &StructType) -> Option<String> {
    let mut fields = Vec::new();
    struct_fields(&schema.fields, &mut fields);
    let missing = fields.iter().find_map(|f| {
        let mut keys = Vec::new();
        nested_keys(&f.data_type, f.physical_name(), &mut keys);
        let ids = f.metadata.get(NESTED_IDS).and_then(Value::as_object);
        let key = (keys.iter()).find(|k| !ids.is_some_and(|ids| ids.get(*k).is_some_and(Value::is_i64)))?;
        Some(format!(
            "the table is IcebergCompatV2, and its column {} gives {key} no id in {NESTED_IDS}",
            f.name
        ))
    });
    missing.or_else(|| other_change(schema, true))
}

/// Names the first type change recorded in `schema`, at any depth, that Iceberg does not allow when `iceberg`, or that
/// Delta does not allow otherwise.
fn other_change(schema: &StructType, iceberg: bool) -> Option<String> {
    let mut fields = Vec::new();
    struct_fields(&schema.fields, &mut fields);
    fields.into_iter().find_map(|f| {
        let changes = f.metadata.get(TYPE_CHANGES).and_then(Value::as_array);
        let change = changes.into_iter().flatten().find(|c| {
            let types = c["fromType"].as_str().zip(c["toType"].as_str());
            !types.is_some_and(|(from, to)| primitive_widens(from, to, iceberg))
        })?;
        let (whose, format) = match iceberg {
            true => ("the table is IcebergCompatV2, and its", "Iceberg"),
            false => ("the table's", "Delta"),
        };
        Some(format!(
            "{whose} column {} changed type in a way {format} does not allow: {change}",
            f.name
        ))
    })
}

/// Err names the first type change in `schema` that Delta does not allow, when the table supports type widening
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#reader-requirements-for-type-widening).
pub(crate) fn reads_changes(protocol: &Protocol, schema: &StructType) -> Result<(), String> {
    match other_change(schema, false).filter(|_| protocol.reads("typeWidening")) {
        Some(why) => Err(why),
        None => Ok(()),
    }
}

/// The first column, at any depth, whose metadata asks of a writer what this one does not do: compute a generated
/// value or a default other than a literal of a top-level column's type, check an invariant, or generate an identity
/// below the top level. The message names the column
/// and what it carries.
pub(crate) fn refused_column(schema: &StructType) -> Option<String> {
    if all_void(&schema.fields) {
        return Some("every column of the table is void, which no data file can hold".to_string());
    }
    refused_in(&schema.fields, "")
}

fn is_void(t: &Type) -> bool {
    matches!(t, Type::Primitive(p) if p == "void")
}

/// Whether `t` holds a void anywhere: a data file has no place for it inside an array or a map.
fn holds_void(t: &Type) -> bool {
    match t {
        Type::Primitive(_) => is_void(t),
        Type::Struct(s) => s.fields.iter().any(|f| holds_void(&f.data_type)),
        Type::Array { element, .. } => holds_void(element),
        Type::Map { key, value, .. } => holds_void(key) || holds_void(value),
    }
}

fn all_void(fields: &[StructField]) -> bool {
    !fields.is_empty() && fields.iter().all(|f| is_void(&f.data_type))
}

fn refused_in(fields: &[StructField], path: &str) -> Option<String> {
    let nested = !path.is_empty();
    fields.iter().find_map(|f| {
        let path = at(path, &f.name);
        let key = f.metadata.keys().find(|k| match k.as_str() {
            // Spark gives a default only to a top-level column.
            CURRENT_DEFAULT => nested || default_of(f).is_none(),
            "delta.generationExpression" | "delta.invariants" => true,
            k => nested && k.starts_with("delta.identity."),
        });
        match key {
            Some(key) => Some(format!(
                "the table's column {path} carries {key}, which this writer cannot honour"
            )),
            None => refused_type(&f.data_type, &path),
        }
    })
}

fn refused_type(t: &Type, path: &str) -> Option<String> {
    // The protocol's void rules: a writer writes no file while the schema has a void a file cannot leave out.
    if matches!(t, Type::Array { .. } | Type::Map { .. }) && holds_void(t) {
        return Some(format!(
            "the table's column {path} holds a void inside an array or a map, which no data file can hold"
        ));
    }
    match t {
        Type::Primitive(_) => None,
        Type::Struct(s) if all_void(&s.fields) => Some(format!(
            "the table's column {path} is a struct of only void fields, which no data file can hold"
        )),
        Type::Struct(s) => refused_in(&s.fields, path),
        Type::Array { element, .. } => refused_type(element, &format!("{path}[]")),
        Type::Map { key, value, .. } => {
            refused_type(key, &format!("{path}.key")).or_else(|| refused_type(value, &format!("{path}.value")))
        }
    }
}

/// The Delta type's name a record's primitive is written as.
pub(crate) fn primitive(t: &DataType) -> &'static str {
    match t {
        DataType::Bool => "boolean",
        DataType::I64 | DataType::Duration => "long",
        DataType::F64 => "double",
        DataType::DateTime => "timestamp",
        DataType::Str | DataType::Variant => "string",
        DataType::Bytes => "binary",
        DataType::Null => unreachable!("`columns` leaves out a column that holds no value"),
        DataType::Array(_) | DataType::Struct(..) => unreachable!("a nested type is no primitive"),
    }
}

/// The Delta type's name the record's type is written as.
fn written(t: &DataType) -> &'static str {
    match t {
        DataType::Array(_) => "array",
        DataType::Struct(..) => "struct",
        t => primitive(t),
    }
}

/// The type a column the table holds as `p` widens to for the record's `t`, as the protocol's type widening allows;
/// None when it holds `t` as it is, or cannot widen to it. `timestamp_ntz` says whether the table may have a column of
/// that type.
fn widened(p: &str, t: &DataType, timestamp_ntz: bool) -> Option<&'static str> {
    match (p, primitive(t)) {
        ("byte" | "short" | "integer", "long") => Some("long"),
        ("float", "double") => Some("double"),
        // A time with a zone is no widening of a date: the closest the protocol allows is one without.
        ("date", "timestamp") if timestamp_ntz => Some("timestamp_ntz"),
        _ => None,
    }
}

/// How a table lets its columns widen.
pub(crate) struct TypeWidening {
    /// The table's partition columns, which are not widened.
    pub(crate) partition_columns: Vec<String>,
    /// Whether the table has the feature `timestampNtz`, without which it may have no column of that type.
    pub(crate) timestamp_ntz: bool,
}

/// Makes new columns, each with the next id and a fresh physical name under `Name`, and widens columns where the
/// table lets them widen.
struct Ids {
    mapping: Mapping,
    /// The paths of the record's columns of other keys (`parquet::other_keys_columns`).
    other_keys_columns: Vec<String>,
    /// None when the table does not let its columns widen.
    widen: Option<TypeWidening>,
    /// How a new column of a variant is written.
    variants: Variants,
    /// The paths of the columns added to or widened in an existing table.
    changed: Vec<String>,
    widened: bool,
    /// The type changes of the field being evolved, as `delta.typeChanges` records them, not yet recorded.
    type_changes: Vec<Value>,
}

impl Ids {
    fn new_field(&mut self, name: &str) -> Result<StructField, String> {
        let mut metadata = Map::new();
        if let Mapping::Name { max_column_id, .. } = &mut self.mapping {
            *max_column_id += 1;
            metadata.insert(COLUMN_ID.to_string(), json!(*max_column_id));
            metadata.insert(PHYSICAL_NAME.to_string(), json!(format!("col-{}", uuid())));
        }
        Ok(StructField {
            name: name.to_string(),
            // Set once the field's children have their ids.
            data_type: Type::Primitive(String::new()),
            nullable: true,
            metadata,
        })
    }

    /// Gives each array's element in the new `field`'s type its id under `delta.columnMapping.nested.ids`, after the
    /// ids of the struct fields within, when the table is IcebergCompatV2.
    fn nest(&mut self, field: &mut StructField) {
        let Mapping::Name {
            max_column_id,
            iceberg: true,
        } = &mut self.mapping
        else {
            return;
        };
        let mut keys = Vec::new();
        nested_keys(&field.data_type, field.physical_name(), &mut keys);
        if keys.is_empty() {
            return;
        }
        let ids = keys.into_iter().map(|key| {
            *max_column_id += 1;
            (key, json!(*max_column_id))
        });
        field
            .metadata
            .insert(NESTED_IDS.to_string(), Value::Object(ids.collect()));
    }

    /// New fields for `columns`. A struct's fields take their ids before any field's children do.
    fn fresh_fields(&mut self, columns: &[(String, DataType)], path: &str) -> Result<Vec<StructField>, String> {
        let mut fields = columns
            .iter()
            .map(|(name, _)| self.new_field(name))
            .collect::<Result<Vec<_>, _>>()?;
        for (field, (name, t)) in fields.iter_mut().zip(columns) {
            field.data_type = self.fresh_type(t, &at(path, name))?;
            self.nest(field);
        }
        unique(&fields, path)?;
        Ok(fields)
    }

    fn fresh_type(&mut self, t: &DataType, path: &str) -> Result<Type, String> {
        Ok(match t {
            DataType::Array(element) => Type::Array {
                element: Box::new(self.fresh_type(element, &format!("{path}[]"))?),
                contains_null: true,
            },
            DataType::Struct(fields, _) => Type::Struct(StructType {
                fields: self.fresh_fields(&columns(fields), path)?,
            }),
            DataType::Variant if self.variants == Variants::Native => Type::Primitive(VARIANT.to_string()),
            // A column of other keys is a map of strings.
            DataType::Str if self.other_keys_columns.iter().any(|c| c == path) => Type::Map {
                key: Box::new(Type::Primitive("string".into())),
                value: Box::new(Type::Primitive("string".into())),
                value_contains_null: true,
            },
            t => Type::Primitive(primitive(t).to_string()),
        })
    }

    /// The table's fields `table` with the record's `columns` met: each table field kept, its metadata too, and each
    /// column the table lacks added after them, its id before its children's.
    fn evolve_fields(
        &mut self,
        table: &[StructField],
        columns: &[(String, DataType)],
        path: &str,
    ) -> Result<Vec<StructField>, String> {
        let mut fields = Vec::with_capacity(table.len().max(columns.len()));
        let top = path.is_empty();
        for field in table {
            let path = at(path, &field.name);
            // A column the record does not write is null in its rows, except an identity column, whose values the
            // writer generates, and a column that takes its default. A row that leaves a column the record writes
            // null is refused (`parquet::Schema::unfit`).
            let written = columns.iter().any(|(name, _)| *name == field.name);
            let generated = top && !written && field.metadata.keys().any(|k| k.starts_with("delta.identity."));
            let defaulted = top && !written && default_of(field).is_some_and(|(_, v)| v.is_valid(0));
            if !field.nullable && !written && !generated && !defaulted {
                return Err(left_null(&path, "not nullable"));
            }
            match columns.iter().find(|(name, _)| *name == field.name) {
                Some((_, t)) => {
                    let mut field = field.clone();
                    let outer = std::mem::take(&mut self.type_changes);
                    let partition = path == field.name
                        && (self.widen.as_ref()).is_some_and(|w| w.partition_columns.contains(&field.name));
                    field.data_type = match partition {
                        true => self.kept(&field.data_type, t, &path)?,
                        false => self.evolve_type(&field.data_type, t, &path, "")?,
                    };
                    let changes = std::mem::replace(&mut self.type_changes, outer);
                    if !changes.is_empty() {
                        // The field's earlier changes are kept, as the protocol asks, and its new ones follow them.
                        let recorded = field
                            .metadata
                            .entry(TYPE_CHANGES.to_string())
                            .or_insert_with(|| json!([]));
                        let Some(recorded) = recorded.as_array_mut() else {
                            return Err(format!("the table's column {path} has type changes {recorded}"));
                        };
                        recorded.extend(changes);
                    }
                    fields.push(field);
                }
                None => fields.push(field.clone()),
            }
        }
        for (name, t) in columns {
            if !table.iter().any(|f| f.name == *name) {
                self.changed.push(at(path, name));
                let mut field = self.new_field(name)?;
                field.data_type = self.fresh_type(t, &at(path, name))?;
                self.nest(&mut field);
                fields.push(field);
            }
        }
        unique(&fields, path)?;
        Ok(fields)
    }

    /// The table's type `table` met by the record's `record`. `within` is the path from the nearest struct field to
    /// `table`, as `delta.typeChanges` names it: empty at the field, `element` within its array.
    fn evolve_type(&mut self, table: &Type, record: &DataType, path: &str, within: &str) -> Result<Type, String> {
        match (table, record) {
            (Type::Primitive(p), t) if !matches!(t, DataType::Array(_) | DataType::Struct(..)) => {
                let iceberg = matches!(self.mapping, Mapping::Name { iceberg: true, .. });
                let to = (self.widen.as_ref()).and_then(|widen| widened(p, t, widen.timestamp_ntz));
                match to.filter(|to| !iceberg || primitive_widens(p, to, true)) {
                    Some(to) => {
                        let mut change = json!({"fromType": p, "toType": to});
                        if !within.is_empty() {
                            change["fieldPath"] = json!(within);
                        }
                        self.type_changes.push(change);
                        self.changed.push(path.to_string());
                        self.widened = true;
                        Ok(Type::Primitive(to.to_string()))
                    }
                    None => self.kept(table, record, path),
                }
            }
            (Type::Map { key, value, .. }, t) if self.fills(key, value, t, path) => Ok(table.clone()),
            (Type::Struct(s), DataType::Struct(fields, _)) => Ok(Type::Struct(StructType {
                fields: self.evolve_fields(&s.fields, &columns(fields), path)?,
            })),
            (
                Type::Array {
                    contains_null: false, ..
                },
                DataType::Array(_),
            ) => Err(format!(
                "the table's array {path} holds no null element, and the record may write one"
            )),
            (Type::Array { element, contains_null }, DataType::Array(e)) => {
                let within = if within.is_empty() {
                    "element".to_string()
                } else {
                    format!("{within}.element")
                };
                Ok(Type::Array {
                    element: Box::new(self.evolve_type(element, e, &format!("{path}[]"), &within)?),
                    contains_null: *contains_null,
                })
            }
            _ => self.kept(table, record, path),
        }
    }

    /// Whether a map column at `path` of `key`s and `value`s, string keys and primitive values, takes the record's
    /// `t` (`table::fills_map`).
    fn fills(&self, key: &Type, value: &Type, t: &DataType, path: &str) -> bool {
        let (Type::Primitive(k), Type::Primitive(v)) = (key, value) else {
            return false;
        };
        k == "string"
            && kind(v).is_some()
            && fills_map(t, path, &self.other_keys_columns, v == "string", |t| takes(v, t))
    }

    /// The table's primitive type `table`, when it holds the record's `record` as it is or narrower. Err names the
    /// column otherwise.
    fn kept(&self, table: &Type, record: &DataType, path: &str) -> Result<Type, String> {
        match (table, record) {
            (Type::Primitive(p), DataType::Variant) if p == VARIANT => Ok(table.clone()),
            (Type::Primitive(p), t) if takes(p, t) => Ok(table.clone()),
            _ => Err(mismatch(path, table.name(), record, written(record))),
        }
    }
}

/// Whether a column of the primitive the log names `p` takes the record's leaf `t`: `p` is its type, or holds it
/// narrower (`narrows`).
fn takes(p: &str, t: &DataType) -> bool {
    takes_leaf(t, |t| p == primitive(t), narrow(p))
}

/// Refuses two columns of one struct whose names differ only in case, as Delta's column names must not.
fn unique(fields: &[StructField], path: &str) -> Result<(), String> {
    for (i, a) in fields.iter().enumerate() {
        let lower = a.name.to_lowercase();
        if let Some(b) = fields[i + 1..].iter().find(|b| b.name.to_lowercase() == lower) {
            return Err(format!(
                "{} and {} differ only in case, and a Delta table's column names must not; rename the field in the \
                 pipeline or the column in the table",
                at(path, &a.name),
                at(path, &b.name),
            ));
        }
    }
    Ok(())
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
            let e = table_schema(&record, &other_keys, None, Mapping::None, None, Variants::Json).unwrap();
            let mut names = Vec::new();
            for f in &e.schema.fields {
                names.push(f.name.clone());
                if let Type::Struct(s) = &f.data_type {
                    names.extend(s.fields.iter().map(|c| format!("{}.{}", f.name, c.name)));
                }
            }
            assert_eq!(names, expected, "{other_keys:?}");
        }
    }

    /// The widening of a table that has the feature `timestampNtz`.
    fn widening(partition_columns: &[&str]) -> TypeWidening {
        TypeWidening {
            partition_columns: partition_columns.iter().map(|c| c.to_string()).collect(),
            timestamp_ntz: true,
        }
    }

    fn prim(p: &str) -> Type {
        Type::Primitive(p.to_string())
    }

    fn plain(name: &str, data_type: Type) -> StructField {
        StructField {
            name: name.to_string(),
            data_type,
            nullable: true,
            metadata: Map::new(),
        }
    }

    fn strukt(fields: &[StructField]) -> Type {
        Type::Struct(StructType {
            fields: fields.to_vec(),
        })
    }

    fn field<'a>(s: &'a StructType, name: &str) -> &'a StructField {
        s.fields.iter().find(|f| f.name == name).unwrap()
    }

    fn inner(t: &Type) -> &StructType {
        match t {
            Type::Struct(s) => s,
            Type::Array { element, .. } => inner(element),
            other => panic!("{other:?} holds no struct"),
        }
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

    /// Every field's (path, id), a struct's fields in order before their children.
    fn ids(fields: &[StructField], path: &str, out: &mut Vec<(String, Option<i64>)>) {
        for f in fields {
            out.push((at(path, &f.name), f.column_id()));
        }
        for f in fields {
            if let Some(s) = nested(&f.data_type) {
                ids(&s.fields, &at(path, &f.name), out);
            }
        }
    }

    fn nested(t: &Type) -> Option<&StructType> {
        match t {
            Type::Struct(s) => Some(s),
            Type::Array { element, .. } => nested(element),
            _ => None,
        }
    }

    #[test]
    fn the_json_round_trips() {
        let text = r#"{"type":"struct","fields":[
            {"name":"a","type":"integer","nullable":false,"metadata":{"comment":"x","delta.columnMapping.id":1}},
            {"name":"b","type":{"type":"struct","fields":[
                {"name":"d","type":"decimal(10,2)","nullable":true,"metadata":{"custom":{"k":[1,2]}}}]},
             "nullable":true,"metadata":{}},
            {"name":"c","type":{"type":"array","elementType":"long","containsNull":false},"nullable":true,"metadata":{}},
            {"name":"m","type":{"type":"map","keyType":"string","valueType":
                {"type":"array","elementType":"string","containsNull":true},"valueContainsNull":true},
             "nullable":true,"metadata":{}}]}"#;
        let schema = StructType::parse(text).unwrap();
        assert_eq!(
            schema.fields[1].data_type,
            strukt(&[StructField {
                metadata: json!({"custom": {"k": [1, 2]}}).as_object().unwrap().clone(),
                ..plain("d", prim("decimal(10,2)"))
            }])
        );
        assert_eq!(
            schema.fields[3].data_type,
            Type::Map {
                key: Box::new(prim("string")),
                value: Box::new(Type::Array {
                    element: Box::new(prim("string")),
                    contains_null: true
                }),
                value_contains_null: true,
            }
        );
        assert_eq!(schema.fields[0].column_id(), Some(1));
        assert_eq!(schema.fields[0].physical_name(), "a");
        let again = StructType::parse(&schema.to_json()).unwrap();
        assert_eq!(again, schema);
        assert_eq!(
            serde_json::from_str::<Value>(&schema.to_json()).unwrap(),
            serde_json::from_str::<Value>(text).unwrap()
        );
    }

    #[test]
    fn a_new_table_takes_the_record_with_ids_a_level_at_a_time() {
        let e = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap();
        assert_eq!(e.mapping, Mapping::name(9));
        let mut got = Vec::new();
        ids(&e.schema.fields, "", &mut got);
        let want: Vec<(String, Option<i64>)> = [
            "http",
            "raw",
            "tags",
            "ts",
            "v",
            "http.hdrs",
            "http.status",
            "tags.k",
            "tags.rest",
        ]
        .iter()
        .zip(1..)
        .map(|(p, id)| (p.to_string(), Some(id)))
        .collect();
        assert_eq!(got, want);

        let mut names = Vec::new();
        fn physical_names<'a>(fields: &'a [StructField], out: &mut Vec<&'a str>) {
            for f in fields {
                out.push(f.physical_name());
                if let Some(s) = nested(&f.data_type) {
                    physical_names(&s.fields, out);
                }
            }
        }
        physical_names(&e.schema.fields, &mut names);
        assert_eq!(names.len(), 9);
        for n in &names {
            let uuid = n.strip_prefix("col-").unwrap();
            assert_eq!(uuid.len(), 36);
            assert_eq!(&uuid[14..15], "4");
            assert!(
                uuid.chars()
                    .all(|c| c == '-' || c.is_ascii_digit() || ('a'..='f').contains(&c))
            );
        }
        let mut unique = names.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), names.len());

        assert!(e.schema.fields.iter().all(|f| f.nullable));
        assert_eq!(field(&e.schema, "ts").data_type, prim("timestamp"));
        assert_eq!(field(&e.schema, "raw").data_type, prim("binary"));
        assert_eq!(field(&e.schema, "v").data_type, prim("string"));
        assert!(matches!(
            field(&e.schema, "tags").data_type,
            Type::Array {
                contains_null: true,
                ..
            }
        ));
        assert_eq!(
            StructType::parse(&e.schema.to_json()).unwrap(),
            e.schema,
            "the ids are JSON ints"
        );
    }

    #[test]
    fn a_variant_is_a_new_variant_column_where_the_table_has_the_feature_and_text_otherwise() {
        let record = st(&[("a", DataType::I64), ("v", DataType::Variant)], false);
        let text = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        assert_eq!(field(&text, "v").data_type, prim("string"));
        let native = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Native,
        )
        .unwrap()
        .schema;
        assert_eq!(field(&native, "v").data_type, prim("variant"));
        assert_eq!(StructType::parse(&native.to_json()).unwrap(), native);

        // A table that gains the feature keeps its text column, and a column added after takes the type.
        let grown = st(
            &[("a", DataType::I64), ("v", DataType::Variant), ("w", DataType::Variant)],
            false,
        );
        let e = table_schema(
            &grown,
            &OtherKeys::default(),
            Some(&text),
            Mapping::None,
            None,
            Variants::Native,
        )
        .unwrap();
        assert_eq!(field(&e.schema, "v").data_type, prim("string"));
        assert_eq!(field(&e.schema, "w").data_type, prim("variant"));
        assert!(
            table_schema(
                &grown,
                &OtherKeys::default(),
                Some(&e.schema),
                Mapping::None,
                None,
                Variants::Native
            )
            .unwrap()
            .changed
            .is_empty()
        );

        // Its files hold the variant column as Parquet's variant group.
        let arrow = crate::io::parquet::Schema::new(&grown).unwrap();
        let written = physical(arrow.named(), &e.schema);
        assert_eq!(*written.field(1).data_type(), Arrow::Utf8);
        let Arrow::Struct(group) = written.field(2).data_type() else {
            panic!("a variant column is a group")
        };
        let names: Vec<&str> = group.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["metadata", "value"]);
        let file = arrow.with_written(written);
        assert!(file.arrow().fields().len() == 3);

        let as_text = st(
            &[("a", DataType::I64), ("v", DataType::Variant), ("w", DataType::Str)],
            false,
        );
        assert!(
            table_schema(
                &as_text,
                &OtherKeys::default(),
                Some(&e.schema),
                Mapping::None,
                None,
                Variants::Native
            )
            .is_err(),
            "a variant column holds no text"
        );
    }

    #[test]
    fn the_same_record_changes_nothing() {
        let first = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap();
        let again = table_schema(
            &record(),
            &OtherKeys::default(),
            Some(&first.schema),
            first.mapping,
            None,
            Variants::Json,
        )
        .unwrap();
        assert!(again.changed.is_empty());
        assert_eq!(again.mapping, first.mapping);
        assert_eq!(again.schema, first.schema);
    }

    fn grown() -> DataType {
        st(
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
        )
    }

    #[test]
    fn a_new_nested_field_is_added_with_a_new_id_and_a_column_not_written_is_kept() {
        let mut table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        table.fields.push(StructField {
            metadata: json!({COLUMN_ID: 20, PHYSICAL_NAME: "col-gone"})
                .as_object()
                .unwrap()
                .clone(),
            ..plain("gone", prim("integer"))
        });
        let e = table_schema(
            &grown(),
            &OtherKeys::default(),
            Some(&table),
            Mapping::name(20),
            None,
            Variants::Json,
        )
        .unwrap();
        assert!(!e.changed.is_empty());
        assert_eq!(e.mapping, Mapping::name(23));
        let http = inner(&field(&e.schema, "http").data_type);
        let peer = field(http, "peer");
        assert_eq!(peer.column_id(), Some(21));
        assert!(peer.physical_name().starts_with("col-"));
        assert_eq!(field(inner(&peer.data_type), "ip").column_id(), Some(22));
        let tags = inner(&field(&e.schema, "tags").data_type);
        let names: Vec<&str> = tags.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["k", OtherKeys::COLUMN, "n"]);
        assert_eq!(field(tags, "n").column_id(), Some(23));
        assert_eq!(field(tags, "n").data_type, prim("double"));
        assert_eq!(e.schema.fields[5], table.fields[5]);
        assert_eq!(field(&e.schema, "ts"), field(&table, "ts"));
    }

    #[test]
    fn without_mapping_a_new_field_takes_no_metadata() {
        let table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let e = table_schema(
            &grown(),
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap();
        assert!(!e.changed.is_empty());
        assert_eq!(e.mapping, Mapping::None);
        let http = inner(&field(&e.schema, "http").data_type);
        assert_eq!(
            *field(http, "peer"),
            plain("peer", strukt(&[plain("ip", prim("string"))]))
        );
        assert_eq!(
            field(inner(&field(&e.schema, "tags").data_type), "n"),
            &plain("n", prim("double"))
        );
    }

    /// A map column of string keys takes a struct whose fields' values fit its values, a variant, an open struct
    /// whose other keys are checked row by row, or, in a map of strings, the other keys' column; a new table holds the
    /// other keys as a map of strings. Any other is refused.
    #[test]
    fn a_map_column_takes_a_struct_a_variant_or_the_other_keys() {
        let map = |key: &str, value: &str| Type::Map {
            key: Box::new(prim(key)),
            value: Box::new(prim(value)),
            value_contains_null: true,
        };
        let table = |columns: &[(&str, Type)]| StructType {
            fields: columns.iter().map(|(name, t)| plain(name, t.clone())).collect(),
        };
        let evolve = |record: &DataType, current: &StructType| {
            table_schema(
                record,
                &OtherKeys::default(),
                Some(current),
                Mapping::None,
                None,
                Variants::Json,
            )
            .map(|e| e.changed)
        };
        let open = st(&[("m", st(&[("a", DataType::I64)], true))], false);
        let closed = |t: DataType| st(&[("m", st(&[("a", t)], false))], false);
        let variant = st(&[("m", DataType::Variant)], false);
        let other_keys = st(&[("a", DataType::I64)], true);
        let rest = |t: Type| table(&[("a", prim("long")), (OtherKeys::COLUMN, t)]);
        for (record, current) in [
            (&open, table(&[("m", map("string", "long"))])),
            (&closed(DataType::I64), table(&[("m", map("string", "integer"))])),
            (&closed(DataType::Bytes), table(&[("m", map("string", "string"))])),
            (&variant, table(&[("m", map("string", "double"))])),
            (&other_keys, rest(map("string", "string"))),
        ] {
            assert_eq!(evolve(record, &current), Ok(Vec::new()), "{record}");
        }
        for (record, current) in [
            (&closed(DataType::Str), table(&[("m", map("string", "long"))])),
            (&variant, table(&[("m", map("long", "string"))])),
            (&variant, table(&[("m", map("string", "decimal(10,2)"))])),
            (&other_keys, rest(map("string", "long"))),
            (
                &st(&[("m", DataType::Str)], false),
                table(&[("m", map("string", "string"))]),
            ),
        ] {
            let why = evolve(record, &current).unwrap_err();
            assert!(why.contains("is map in the table"), "{record}: {why}");
        }
        let new = table_schema(
            &other_keys,
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap();
        assert_eq!(field(&new.schema, OtherKeys::COLUMN).data_type, map("string", "string"));
    }

    #[test]
    fn a_type_the_table_holds_otherwise_is_refused() {
        let table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let changed = st(&[("http", st(&[("status", DataType::Str)], false))], false);
        assert_eq!(
            table_schema(
                &changed,
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err(),
            "http.status is long in the table, and the record writes str there as string; rename the field in the \
             pipeline or the column in the table"
        );
        let deep = st(&[("tags", arr(st(&[("k", DataType::I64)], true)))], false);
        assert!(
            table_schema(
                &deep,
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err()
            .starts_with("tags[].k is string in the table")
        );
        let flat = st(&[("http", DataType::Str)], false);
        assert!(
            table_schema(
                &flat,
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err()
            .starts_with("http is struct in the table")
        );
        let mut decimal = table.clone();
        decimal.fields.push(plain("n", prim("decimal(10,2)")));
        assert!(
            table_schema(
                &st(&[("n", DataType::I64)], false),
                &OtherKeys::default(),
                Some(&decimal),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err()
            .starts_with("n is decimal(10,2) in the table")
        );
    }

    /// A table that lets its columns widen has each one it holds narrower than the record types widened as the
    /// protocol allows, the change recorded after any earlier one; a time stays without a zone.
    #[test]
    fn a_table_that_widens_has_its_narrower_columns_widened_and_the_changes_recorded() {
        let mut table = StructType { fields: Vec::new() };
        for (name, p) in [("b", "byte"), ("f", "float"), ("d", "date"), ("ntz", "timestamp_ntz")] {
            table.fields.push(plain(name, prim(p)));
        }
        table.fields[0]
            .metadata
            .insert(TYPE_CHANGES.into(), json!([{"fromType": "short", "toType": "byte"}]));
        let element = Type::Array {
            element: Box::new(prim("integer")),
            contains_null: true,
        };
        table.fields.push(plain("xs", element));
        let record = st(
            &[
                ("b", DataType::I64),
                ("f", DataType::F64),
                ("d", DataType::DateTime),
                ("ntz", DataType::DateTime),
                ("xs", arr(DataType::I64)),
            ],
            false,
        );

        let kept = table_schema(
            &record,
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap();
        assert!(
            kept.changed.is_empty(),
            "a table that does not widen keeps its own types"
        );
        let widened = table_schema(
            &record,
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            Some(widening(&[])),
            Variants::Json,
        )
        .unwrap();
        assert!(!widened.changed.is_empty());
        let fields = &widened.schema.fields;
        let types: Vec<&Type> = fields.iter().map(|f| &f.data_type).collect();
        let longs = Type::Array {
            element: Box::new(prim("long")),
            contains_null: true,
        };
        assert_eq!(
            types,
            [
                &prim("long"),
                &prim("double"),
                &prim("timestamp_ntz"),
                &prim("timestamp_ntz"),
                &longs
            ]
        );
        let changes: Vec<Option<&Value>> = fields.iter().map(|f| f.metadata.get(TYPE_CHANGES)).collect();
        assert_eq!(
            changes,
            [
                Some(&json!([{"fromType": "short", "toType": "byte"}, {"fromType": "byte", "toType": "long"}])),
                Some(&json!([{"fromType": "float", "toType": "double"}])),
                Some(&json!([{"fromType": "date", "toType": "timestamp_ntz"}])),
                None,
                Some(&json!([{"fromType": "integer", "toType": "long", "fieldPath": "element"}])),
            ]
        );
        let again = table_schema(
            &record,
            &OtherKeys::default(),
            Some(&widened.schema),
            Mapping::None,
            Some(widening(&[])),
            Variants::Json,
        )
        .unwrap();
        assert!(again.changed.is_empty(), "a widened column widens no further");
        let partitioned = table_schema(
            &record,
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            Some(widening(&["f"])),
            Variants::Json,
        )
        .unwrap();
        assert_eq!(
            partitioned.schema.fields[1].data_type,
            prim("float"),
            "a partition column keeps its type"
        );
    }

    /// A column the table holds narrower than the record types it takes the record's values, each converted as it is
    /// written; one of another type is still refused.
    #[test]
    fn a_column_the_table_holds_narrower_is_written_as_its_type() {
        let mut table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        for (name, p) in [
            ("b", "byte"),
            ("s", "short"),
            ("i", "integer"),
            ("f", "float"),
            ("d", "date"),
        ] {
            table.fields.push(plain(name, prim(p)));
        }
        table.fields.push(plain("ntz", prim("timestamp_ntz")));
        let narrow = st(
            &[
                ("b", DataType::I64),
                ("s", DataType::I64),
                ("i", DataType::I64),
                ("f", DataType::F64),
                ("d", DataType::DateTime),
                ("ntz", DataType::DateTime),
            ],
            false,
        );
        let evolved = table_schema(
            &narrow,
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap();
        assert!(evolved.changed.is_empty(), "the table keeps its own types");
        let file = crate::io::parquet::Schema::new(&narrow).unwrap();
        let physical = physical(file.named(), &evolved.schema);
        let types: Vec<_> = physical.fields().iter().map(|f| f.data_type().clone()).collect();
        assert_eq!(
            types,
            vec![
                Arrow::Int8,
                Arrow::Date32,
                Arrow::Float32,
                Arrow::Int32,
                Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                Arrow::Int16,
            ]
        );
        assert!(
            table_schema(
                &st(&[("i", DataType::Duration)], false),
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err()
            .starts_with("i is integer in the table"),
            "a duration is no integer"
        );
    }

    /// A column for the other keys that is not nullable, at any depth, takes a row that has other keys
    /// (`parquet::Schema::unfit`).
    #[test]
    fn an_other_keys_column_that_is_not_nullable_takes_a_row_with_other_keys() {
        use crate::io::parquet::tests::{record_with_other_keys, row_with_other_keys};
        fn not_nullable(fields: &mut [StructField]) {
            for field in fields {
                field.nullable = false;
                if let Type::Struct(inner) = &mut field.data_type {
                    not_nullable(&mut inner.fields);
                }
            }
        }
        let record = record_with_other_keys();
        let mut table = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        not_nullable(&mut table.fields);
        let route = crate::io::parquet::Schema::route(&record).unwrap();
        let row = row_with_other_keys(&route, 2, r#"{"j":1}"#);
        let schema = route.with_other_keys(&OtherKeys::default()).unwrap();
        let written = physical(schema.named(), &table);
        assert_eq!(schema.with_written(written).unfit(&row), None);
    }

    /// When the record writes a column that is not nullable, the column is kept and the files hold it required, so
    /// that a row that leaves it null is refused alone (`parquet::Schema::unfit`). When the record does not write it,
    /// the table is refused, unless the column has a default or is an identity column.
    #[test]
    fn a_column_that_is_not_nullable_is_written_required_or_refused_where_the_record_does_not_write_it() {
        let mut table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        table.fields[0].nullable = false;
        let evolved = table_schema(
            &record(),
            &OtherKeys::default(),
            Some(&table),
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        assert_eq!(evolved.fields, table.fields);
        let written = physical(crate::io::parquet::Schema::new(&record()).unwrap().named(), &evolved);
        assert!(!written.field(0).is_nullable());
        assert!(written.field(1).is_nullable(), "a nullable column stays nullable");
        let mut table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let Type::Struct(http) = &mut table.fields[0].data_type else {
            panic!("http is a struct")
        };
        http.fields[1].nullable = false;
        let without = st(&[("http", st(&[("hdrs", arr(DataType::Str))], false))], false);
        assert_eq!(
            table_schema(
                &without,
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err(),
            "the table's column http.status is not nullable, and the record may leave it null"
        );
    }

    /// A `variant` column that is not nullable takes every variant but a null.
    #[test]
    fn a_variant_column_that_is_not_nullable_takes_every_variant_but_a_null() {
        let record = st(&[("doc", DataType::Variant)], false);
        let evolve = |table: Option<&StructType>| {
            let other_keys = OtherKeys::default();
            let evolved = table_schema(&record, &other_keys, table, Mapping::None, None, Variants::Native);
            evolved.unwrap().schema
        };
        let mut table = evolve(None);
        table.fields[0].nullable = false;
        let parquet = crate::io::parquet::Schema::new(&record).unwrap();
        assert_eq!(
            crate::io::parquet::tests::unfit_for_required_variant(physical(parquet.named(), &evolve(Some(&table)))),
            [false, false, false, true]
        );
    }

    #[test]
    fn a_name_differing_only_in_case_is_refused() {
        let table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let upper = st(&[("TS", DataType::DateTime)], false);
        assert!(
            table_schema(
                &upper,
                &OtherKeys::default(),
                Some(&table),
                Mapping::None,
                None,
                Variants::Json
            )
            .unwrap_err()
            .starts_with("ts and TS differ only in case")
        );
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
        let schema = table_schema(
            &empty,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a"]);
    }

    #[test]
    fn an_iceberg_table_gives_each_arrays_element_an_id_and_its_files_carry_it() {
        let iceberg = Mapping::iceberg(0);
        let e = table_schema(&record(), &OtherKeys::default(), None, iceberg, None, Variants::Json).unwrap();
        assert_eq!(e.mapping, Mapping::iceberg(13));
        let http = field(&e.schema, "http");
        assert!(
            !http.metadata.contains_key(NESTED_IDS),
            "a struct's own fields key their arrays"
        );
        let hdrs = field(inner(&http.data_type), "hdrs");
        let tags = field(&e.schema, "tags");
        assert_eq!(
            hdrs.metadata[NESTED_IDS],
            json!({format!("{}.element", hdrs.physical_name()): 8})
        );
        assert_eq!(
            tags.metadata[NESTED_IDS],
            json!({format!("{}.element", tags.physical_name()): 13})
        );
        // The other keys' map gives its key and value theirs, after its struct's fields.
        let rest = field(inner(&tags.data_type), OtherKeys::COLUMN);
        assert_eq!(
            rest.metadata[NESTED_IDS],
            json!({format!("{}.key", rest.physical_name()): 11, format!("{}.value", rest.physical_name()): 12})
        );
        assert_eq!(max_id(&e.schema), 13);
        assert_eq!(not_iceberg(&e.schema), None);

        let arrow = physical(crate::io::parquet::Schema::new(&record()).unwrap().named(), &e.schema);
        let element_id = |f: &Field| match f.data_type() {
            Arrow::List(element) => element.metadata().get(PARQUET_FIELD_ID_META_KEY).cloned(),
            other => panic!("{other} is no list"),
        };
        let Arrow::Struct(http) = arrow.field_with_name(http.physical_name()).unwrap().data_type() else {
            panic!("http is a struct")
        };
        assert_eq!(element_id(&http[0]), Some("8".to_string()));
        assert_eq!(
            element_id(arrow.field_with_name(tags.physical_name()).unwrap()),
            Some("13".to_string())
        );
        // And the Parquet file carries them, its list's element node with each.
        let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), arrow.clone(), None).unwrap();
        writer.write(&arrow_array::RecordBatch::new_empty(arrow)).unwrap();
        let file = bytes::Bytes::from(writer.into_inner().unwrap());
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        fn node_ids(t: &parquet::schema::types::Type, out: &mut Vec<i32>) {
            if t.get_basic_info().has_id() {
                out.push(t.get_basic_info().id());
            }
            if t.is_group() {
                t.get_fields().iter().for_each(|f| node_ids(f, out));
            }
        }
        let mut got = Vec::new();
        node_ids(reader.parquet_schema().root_schema(), &mut got);
        got.sort();
        assert_eq!(got, (1..=13).collect::<Vec<_>>());

        let mut table = e.schema.clone();
        let tags = table.fields.iter_mut().find(|f| f.name == "tags").unwrap();
        tags.metadata.remove(NESTED_IDS);
        let why = not_iceberg(&table).unwrap();
        assert!(
            why.contains("its column tags gives") && why.contains(".element no id"),
            "{why}"
        );
        let grown = st(&[("tags", arr(arr(DataType::I64)))], false);
        let e = table_schema(&grown, &OtherKeys::default(), None, iceberg, None, Variants::Json).unwrap();
        let tags = field(&e.schema, "tags");
        let key = |k: &str| format!("{}{k}", tags.physical_name());
        assert_eq!(
            tags.metadata[NESTED_IDS],
            json!({key(".element"): 2, key(".element.element"): 3})
        );
    }

    #[test]
    fn an_iceberg_table_changes_types_only_as_iceberg_does() {
        let table = StructType {
            fields: vec![plain("i", prim("integer")), plain("d", prim("date"))],
        };
        let iceberg = Mapping::iceberg(0);
        let int = st(&[("i", DataType::I64)], false);
        let widened = table_schema(
            &int,
            &OtherKeys::default(),
            Some(&table),
            iceberg,
            Some(widening(&[])),
            Variants::Json,
        )
        .unwrap();
        assert_eq!(field(&widened.schema, "i").data_type, prim("long"));
        assert_eq!(not_iceberg(&widened.schema), None);
        let date = st(&[("d", DataType::DateTime)], false);
        let mapped = Mapping::name(0);
        let ntz = table_schema(
            &date,
            &OtherKeys::default(),
            Some(&table),
            mapped,
            Some(widening(&[])),
            Variants::Json,
        )
        .unwrap();
        assert_eq!(field(&ntz.schema, "d").data_type, prim("timestamp_ntz"));
        let why = not_iceberg(&ntz.schema).unwrap();
        let expected = "the table is IcebergCompatV2, and its column d changed type in a way Iceberg does not allow: ";
        assert!(why.starts_with(expected), "{why}");
        let kept = table_schema(
            &date,
            &OtherKeys::default(),
            Some(&table),
            iceberg,
            Some(widening(&[])),
            Variants::Json,
        )
        .unwrap();
        assert!(
            kept.changed.is_empty(),
            "an Iceberg table keeps its date column, written as a date"
        );

        for (from, to, widens) in [
            ("byte", "integer", true),
            ("short", "long", true),
            ("float", "double", true),
            ("decimal(10,2)", "decimal(12,2)", true),
            ("decimal(10,2)", "decimal(12,3)", false),
            ("integer", "double", false),
            ("long", "integer", false),
            ("date", "timestamp_ntz", false),
        ] {
            assert_eq!(primitive_widens(from, to, true), widens, "{from} to {to}");
        }
    }

    #[test]
    fn a_tables_column_is_read_from_its_files_under_its_physical_name_and_ids() {
        let schema = StructType::parse(
            &json!({"type": "struct", "fields": [
                {"name": "a", "type": "decimal(12,2)", "nullable": true, "metadata": {
                    "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-a"}},
                {"name": "m", "nullable": true, "type": {"type": "map", "keyType": "string", "valueContainsNull": true,
                    "valueType": {"type": "struct", "fields": [{"name": "x", "type": "integer", "nullable": true,
                        "metadata": {"delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "col-x"}}]}},
                    "metadata": {"delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "col-m",
                        "delta.columnMapping.nested.ids": {"col-m.key": 4, "col-m.value": 5}}},
                {"name": "t", "type": "timestamp_ntz", "nullable": false, "metadata": {}},
                {"name": "g", "type": "geometry", "nullable": true, "metadata": {}}
            ]})
            .to_string(),
        )
        .unwrap();
        let id = |field: Field, id: i64| {
            let id = std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
            field.with_metadata(id)
        };
        let x = id(Field::new("col-x", Arrow::Int32, true), 3);
        let entries = vec![
            id(Field::new("key", Arrow::Utf8, false), 4),
            id(Field::new("value", Arrow::Struct(vec![x].into()), true), 5),
        ];
        let map = Arrow::Map(
            Arc::new(Field::new("key_value", Arrow::Struct(entries.into()), false)),
            false,
        );
        let files: Vec<Result<Field, String>> = schema.fields.iter().map(file_field).collect();

        assert_eq!(files[0], Ok(id(Field::new("col-a", Arrow::Decimal128(12, 2), true), 1)));
        assert_eq!(files[1], Ok(id(Field::new("col-m", map, true), 2)));
        let ntz = Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
        assert_eq!(files[2], Ok(Field::new("t", ntz, false)));
        assert!(files[3].is_err());
    }

    #[test]
    fn the_arrow_schema_names_each_field_physically_with_its_id() {
        let record = record();
        let parquet = crate::io::parquet::Schema::new(&record).unwrap();
        let table = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let arrow = physical(parquet.named(), &table);
        let id = |f: &Field| {
            f.metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(|v| v.parse::<i64>().unwrap())
        };

        let http_table = field(&table, "http");
        let http = arrow.field_with_name(http_table.physical_name()).unwrap();
        assert_eq!(id(http), Some(1));
        let Arrow::Struct(children) = http.data_type() else {
            panic!("http is a struct")
        };
        let http_fields = &inner(&http_table.data_type).fields;
        assert_eq!(children[0].name(), http_fields[0].physical_name());
        assert_eq!((id(&children[0]), id(&children[1])), (Some(6), Some(7)));
        let Arrow::List(hdrs) = children[0].data_type() else {
            panic!("hdrs is a list")
        };
        assert_eq!((hdrs.name().as_str(), id(hdrs)), ("item", None));

        let tags_table = field(&table, "tags");
        let tags = arrow.field_with_name(tags_table.physical_name()).unwrap();
        let Arrow::List(element) = tags.data_type() else {
            panic!("tags is a list")
        };
        let Arrow::Struct(tag) = element.data_type() else {
            panic!("a tag is a struct")
        };
        let tag_fields = &inner(&tags_table.data_type).fields;
        assert_eq!(
            (tag[0].name(), tag[1].name()),
            (
                &tag_fields[0].physical_name().to_string(),
                &tag_fields[1].physical_name().to_string()
            )
        );
        assert_eq!((id(tags), id(&tag[0]), id(&tag[1])), (Some(3), Some(8), Some(9)));

        let unmapped = physical(parquet.named(), &StructType { fields: vec![] });
        assert_eq!(unmapped.as_ref(), parquet.named().as_ref());
        let plain_table = table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let same_names = physical(parquet.named(), &plain_table);
        assert_eq!(same_names.field(0).name(), "http");
        assert_eq!(id(same_names.field(0)), None);
    }

    #[test]
    fn a_partition_column_is_a_top_level_primitive() {
        let mut schema = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        schema.fields.push(plain("day", prim("date")));
        schema.fields.push(plain("d", prim("decimal(10,2)")));
        schema.fields.push(plain("i", prim("short")));
        let ts = field(&schema, "ts").physical_name().to_string();
        assert_eq!(partition_column(&schema, "ts").unwrap(), (ts, Kind::Timestamptz));
        assert_eq!(
            partition_column(&schema, "day").unwrap(),
            ("day".to_string(), Kind::Date)
        );
        assert_eq!(partition_column(&schema, "i").unwrap().1, Kind::Short);
        assert_eq!(
            partition_column(&schema, "http").unwrap_err(),
            "the table is partitioned by http, a struct column, and this writer writes no partition value of that type"
        );
        assert!(
            partition_column(&schema, "d")
                .unwrap_err()
                .contains("a decimal(10,2) column")
        );
        assert_eq!(
            partition_column(&schema, "nope").unwrap_err(),
            "the table is partitioned by nope, which is no column of its schema"
        );
    }

    #[test]
    fn a_column_this_writer_cannot_honour_is_named() {
        let mut schema = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::None,
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        assert_eq!(refused_column(&schema), None);
        let Type::Array { element, .. } = &mut schema.fields[2].data_type else {
            panic!("tags is an array")
        };
        let Type::Struct(tag) = element.as_mut() else {
            panic!("a tag is a struct")
        };
        tag.fields[0].metadata.insert("delta.identity.start".into(), json!(1));
        assert_eq!(
            refused_column(&schema).unwrap(),
            "the table's column tags[].k carries delta.identity.start, which this writer cannot honour"
        );
        schema.fields[0]
            .metadata
            .insert("delta.generationExpression".into(), json!("now()"));
        assert_eq!(
            refused_column(&schema).unwrap(),
            "the table's column http carries delta.generationExpression, which this writer cannot honour"
        );
        for key in ["CURRENT_DEFAULT", "delta.invariants"] {
            let mut s = StructType {
                fields: vec![plain("a", prim("long"))],
            };
            s.fields[0].metadata.insert(key.into(), json!("x"));
            assert!(refused_column(&s).unwrap().contains(key));
        }
    }

    #[test]
    fn a_top_level_columns_literal_default_is_honoured_and_any_other_refused() {
        let with_default = |t: Type, sql: &str| {
            let mut field = plain("a", t);
            field.metadata.insert(CURRENT_DEFAULT.into(), json!(sql));
            field
        };
        let refused = |field: StructField| refused_column(&StructType { fields: vec![field] });
        assert_eq!(refused(with_default(prim("long"), "42")), None);
        assert_eq!(refused(with_default(prim("date"), "DATE '2024-02-29'")), None);
        for field in [
            with_default(prim("long"), "1 + 1"),
            with_default(prim("long"), "'42'"),
            with_default(prim("decimal(10,2)"), "1.5"),
            with_default(strukt(&[plain("b", prim("long"))]), "NULL"),
            plain("s", strukt(&[with_default(prim("long"), "42")])),
        ] {
            let why = refused(field).expect("refused");
            assert!(
                why.ends_with("carries CURRENT_DEFAULT, which this writer cannot honour"),
                "{why}"
            );
        }
    }

    #[test]
    fn a_column_the_record_does_not_write_takes_its_default_as_the_files_carry_it() {
        let mut table = table_schema(
            &record(),
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let mut n = plain("n", prim("short"));
        n.nullable = false;
        n.metadata.insert(CURRENT_DEFAULT.into(), json!("7S"));
        n.metadata.insert(COLUMN_ID.into(), json!(99));
        n.metadata.insert(PHYSICAL_NAME.into(), json!("col-n"));
        table.fields.push(n);
        // A column the record writes keeps no default of its own.
        table.fields[0]
            .metadata
            .insert(CURRENT_DEFAULT.into(), json!("TIMESTAMP '2024-01-01 00:00:00Z'"));

        // Not nullable, but every row takes a value.
        table_schema(
            &record(),
            &OtherKeys::default(),
            Some(&table),
            Mapping::name(99),
            None,
            Variants::Json,
        )
        .unwrap();
        let arrow = crate::io::parquet::Schema::new(&record()).unwrap().named().clone();
        let defaulted = defaulted(&arrow, &table);
        assert_eq!(defaulted.len(), 1);
        let n = &defaulted[0];
        assert_eq!((n.name.as_str(), n.field.name().as_str()), ("n", "col-n"));
        assert_eq!(n.field.data_type(), &Arrow::Int16);
        assert_eq!(n.field.metadata()[PARQUET_FIELD_ID_META_KEY], "99");
        assert_eq!(n.value.as_ref(), &arrow_array::Int16Array::from(vec![7]) as &dyn Array);

        // A null default leaves a column that is not nullable null.
        let last = table.fields.len() - 1;
        table.fields[last]
            .metadata
            .insert(CURRENT_DEFAULT.into(), json!("NULL"));
        assert_eq!(
            table_schema(
                &record(),
                &OtherKeys::default(),
                Some(&table),
                Mapping::name(99),
                None,
                Variants::Json
            )
            .unwrap_err(),
            "the table's column n is not nullable, and the record may leave it null"
        );
    }

    #[test]
    fn a_void_no_data_file_can_hold_is_refused_and_one_it_leaves_out_is_not() {
        let refused = |fields: Vec<StructField>| refused_column(&StructType { fields });
        let array = |t| Type::Array {
            element: Box::new(t),
            contains_null: true,
        };
        let only_void = || {
            Type::Struct(StructType {
                fields: vec![plain("v", prim("void"))],
            })
        };
        assert_eq!(refused(vec![plain("a", prim("long")), plain("v", prim("void"))]), None);
        assert!(
            refused(vec![plain("v", prim("void"))])
                .unwrap()
                .contains("every column")
        );
        assert!(
            refused(vec![plain("a", prim("long")), plain("s", only_void())])
                .unwrap()
                .contains("column s is a struct of only void")
        );
        assert!(
            refused(vec![plain("a", array(prim("void")))])
                .unwrap()
                .contains("column a holds a void")
        );
        assert!(
            refused(vec![plain(
                "a",
                array(Type::Struct(StructType {
                    fields: vec![plain("n", prim("long")), plain("v", prim("void"))],
                }))
            )])
            .unwrap()
            .contains("column a holds a void")
        );
        let map = Type::Map {
            key: Box::new(prim("string")),
            value: Box::new(prim("void")),
            value_contains_null: true,
        };
        assert!(
            refused(vec![plain("m", map)])
                .unwrap()
                .contains("column m holds a void")
        );
    }
}
