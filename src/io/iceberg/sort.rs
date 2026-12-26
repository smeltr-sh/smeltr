//! A table's sort order, as its metadata declares it, made into the keys its files are sorted by (`io::sort`).

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Int64Array};
use arrow_schema::SortOptions;
use serde::Deserialize;
use serde_json::{Value, json};

use super::metadata::{Literal, Primitive, Schema, TableMetadata, Transform, Type};
use super::table::column_id;
use super::transform::{apply, result_type, source_path};
use crate::io::sort::{KeyTransform, SortKey, SortOrder, curve};
use crate::io::table::{Kind, read};

/// The sort order every table has, of no fields.
const UNSORTED: i32 = 0;

/// The id of the sort order the table asks its writers to use.
pub(crate) fn default_id(metadata: &TableMetadata) -> i32 {
    let id = metadata.other.get("default-sort-order-id").and_then(Value::as_i64);
    id.and_then(|id| i32::try_from(id).ok()).unwrap_or(UNSORTED)
}

/// The table's sort order `id`, for files written with `schema`. It has no keys when the table's files are not sorted,
/// or when Smeltr cannot sort them so, which is a warning that names `table`.
pub(crate) fn order(metadata: &TableMetadata, id: i32, schema: &Schema, table: &str) -> SortOrder {
    with_ranges(SortOrder::declared(id, keys(metadata, id, schema), table), metadata)
}

/// `order`, a sort order of the table's, with the ranges that the table now has for it.
pub(crate) fn with_ranges(order: SortOrder, metadata: &TableMetadata) -> SortOrder {
    let name = name(&order);
    order.on_curve(metadata.properties.get(curve::PROPERTY).map(String::as_str), &name)
}

/// What the table's ranges call `order`.
pub(crate) fn name(order: &SortOrder) -> String {
    order.id.to_string()
}

/// Every sort order in the table's metadata.
fn declared(metadata: &TableMetadata) -> impl Iterator<Item = &Value> {
    let orders = metadata.other.get("sort-orders").and_then(Value::as_array);
    orders.into_iter().flatten()
}

/// The sort order a table is first given: by each of `columns` of `schema`, the first before the rest, ascending with
/// its nulls first.
pub(crate) fn ascending(columns: &[String], schema: &Schema) -> Result<Value, String> {
    let fields = (columns.iter())
        .map(|column| {
            let path: Vec<String> = column.split('.').map(str::to_string).collect();
            let id = column_id(&schema.fields, &path).ok_or_else(|| format!("the table has no column {column}"))?;
            Ok(json!({"source-id": id, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}))
        })
        .collect::<Result<Vec<Value>, String>>()?;
    Ok(json!({"order-id": 1, "fields": fields}))
}

/// Whether the table has a sort order, or had one that was since removed.
pub(crate) fn was_given(metadata: &TableMetadata) -> bool {
    declared(metadata).any(|order| order["order-id"] != UNSORTED)
}

/// Whether the table's files are to be sorted as `order` says, whatever its id there.
pub(crate) fn is_default(metadata: &TableMetadata, order: &Value) -> bool {
    let id = default_id(metadata);
    declared(metadata).any(|held| held["order-id"] == id && held["fields"] == order["fields"])
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Declared {
    fields: Vec<DeclaredField>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct DeclaredField {
    /// None in a transform of several columns, which names them otherwise.
    source_id: Option<i32>,
    transform: Transform,
    direction: Direction,
    null_order: NullOrder,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum Direction {
    Asc,
    Desc,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum NullOrder {
    NullsFirst,
    NullsLast,
}

fn keys(metadata: &TableMetadata, id: i32, schema: &Schema) -> Result<Arc<[SortKey]>, String> {
    if id == UNSORTED {
        return Ok(Arc::default());
    }
    let declared = declared(metadata)
        .find(|order| order["order-id"] == id)
        .ok_or_else(|| format!("the table has no sort order {id}"))?;
    let declared = Declared::deserialize(declared).map_err(|e| format!("sort order {id}: {e}"))?;
    (declared.fields.into_iter())
        // It sorts by nothing: its column was dropped from the order.
        .filter(|field| field.transform != Transform::Void)
        .filter_map(|field| key(field, schema).transpose())
        .map(|key| key.map_err(|why| format!("sort order {id}: {why}")))
        .collect()
}

/// None when `schema` lacks the column. The column then has the same value in every row of a file written with `schema`,
/// so it sorts nothing.
fn key(field: DeclaredField, schema: &Schema) -> Result<Option<SortKey>, String> {
    let id = (field.source_id).ok_or_else(|| format!("{} is a transform of several columns", field.transform))?;
    let Some((names, ty)) = source_path(&schema.fields, id, &mut Vec::new())? else {
        return Ok(None);
    };
    let Type::Primitive(source) = ty else {
        return Err(format!("{} is a {ty} column", names.join(".")));
    };
    let transform: Option<Box<dyn KeyTransform>> = match &field.transform {
        Transform::Identity if source.is_comparable() => None,
        transform => Some(Box::new(Transformed {
            result: result_type(transform, source)?,
            kind: (source.kind()).ok_or_else(|| format!("{} is a {source} column", names.join(".")))?,
            transform: transform.clone(),
            names: names.clone(),
        })),
    };
    Ok(Some(SortKey {
        names,
        options: SortOptions {
            descending: field.direction == Direction::Desc,
            nulls_first: field.null_order == NullOrder::NullsFirst,
        },
        transform,
    }))
}

/// A sort field's transform of its source column.
#[derive(Debug)]
struct Transformed {
    transform: Transform,
    names: Vec<String>,
    /// The type of the source column, and of what the transform makes of it.
    kind: Kind,
    result: Primitive,
}

impl KeyTransform for Transformed {
    fn apply(&self, column: &ArrayRef) -> Result<ArrayRef, String> {
        let values = (0..column.len())
            .map(|at| {
                let value = read(column, at, &self.kind, &self.names)?;
                Ok(value.and_then(|value| apply(&self.transform, &value)))
            })
            .collect::<Result<Vec<Option<Literal>>, String>>()?;
        // Strings compare as their bytes do.
        let bytes = |value: &Option<Literal>| match value {
            Some(Literal::String(v)) => Some(v.clone().into_bytes()),
            Some(Literal::Binary(v)) => Some(v.clone()),
            _ => None,
        };
        let number = |value: &Option<Literal>| match value {
            Some(Literal::Int(v) | Literal::Date(v)) => Some(i64::from(*v)),
            Some(Literal::Long(v)) => Some(*v),
            _ => None,
        };
        Ok(match self.result {
            Primitive::String | Primitive::Binary => Arc::new(values.iter().map(bytes).collect::<BinaryArray>()),
            _ => Arc::new(values.iter().map(number).collect::<Int64Array>()),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::{Date32Array, RecordBatch, StringArray, TimestampMicrosecondArray};

    use super::*;
    use crate::io::sort::Sorter;
    use arrow_schema::Schema as ArrowSchema;

    /// One field of a sort order, of column `source` ascending with its nulls first.
    pub(crate) fn field(source: i32, transform: &str) -> Value {
        json!({"source-id": source, "transform": transform, "direction": "asc", "null-order": "nulls-first"})
    }

    /// Gives `table` the sort order `id` of `fields`, as another writer does, and makes it the default.
    pub(crate) fn declare(table: &mut TableMetadata, id: i32, fields: Vec<Value>) {
        let orders = table.other.entry("sort-orders".into()).or_insert_with(|| json!([]));
        orders
            .as_array_mut()
            .unwrap()
            .push(json!({"order-id": id, "fields": fields}));
        table.other.insert("default-sort-order-id".into(), json!(id));
    }

    fn table() -> (TableMetadata, Schema) {
        let field = |id: i32, name: &str, ty: Value| json!({"id": id, "name": name, "required": false, "type": ty});
        let code = |id| json!({"type": "struct", "fields": [field(id, "code", json!("int"))]});
        let calls = json!({"type": "list", "element-id": 8, "element-required": false, "element": code(12)});
        let schema = json!({"type": "struct", "schema-id": 0, "fields": [
            field(1, "ts", json!("timestamptz")),
            field(2, "host", json!("string")),
            field(3, "size", json!("long")),
            field(4, "price", json!("decimal(9, 2)")),
            field(5, "http", code(6)),
            field(7, "calls", calls),
            field(9, "shape", json!("geometry")),
            field(10, "day", json!("date")),
            field(11, "raw", json!("binary")),
        ]});
        let table = json!({
            "format-version": 2, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1", "location": "s3://b/t",
            "last-sequence-number": 0, "last-updated-ms": 0, "last-column-id": 12, "current-schema-id": 0,
            "schemas": [schema], "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999, "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}]
        });
        let table: TableMetadata = serde_json::from_value(table).unwrap();
        let schema = table.schemas[0].clone();
        (table, schema)
    }

    #[test]
    fn a_tables_sort_order_names_its_columns_and_how_each_is_ordered() {
        let (mut table, schema) = table();
        assert_eq!(default_id(&table), 0);
        assert_eq!(order(&table, 0, &schema, "t").applied(), None);

        let mut size = field(3, "identity");
        (size["direction"], size["null-order"]) = (json!("desc"), json!("nulls-last"));
        declare(
            &mut table,
            1,
            // The files lack column 99, so it does not sort them.
            vec![
                field(6, "identity"),
                size,
                field(2, "void"),
                field(99, "identity"),
                field(1, "day"),
            ],
        );
        assert_eq!(default_id(&table), 1);
        let order = order(&table, 1, &schema, "t");
        assert_eq!(order.applied(), Some(1));
        let keys: Vec<_> = (order.keys.iter())
            .map(|key| (key.names.join("."), key.options, key.transform.is_some()))
            .collect();
        assert_eq!(
            keys,
            [
                ("http.code".into(), SortOptions::new(false, true), false),
                ("size".into(), SortOptions::new(true, false), false),
                ("ts".into(), SortOptions::new(false, true), true),
            ]
        );
    }

    #[test]
    fn an_order_smeltr_cannot_sort_by_keeps_its_id_and_sorts_nothing() {
        let unknown = |key: &str| {
            let mut field = field(3, "identity");
            field[key] = json!("sideways");
            field
        };
        let mut several = field(3, "bucket[4]");
        several.as_object_mut().unwrap().remove("source-id");
        several["source-ids"] = json!([2, 3]);
        for (fields, why) in [
            (vec![field(5, "identity")], "http is a"),
            (vec![field(12, "identity")], "inside the list calls"),
            (vec![field(9, "identity")], "geometry"),
            (vec![field(4, "bucket[4]")], "cannot be applied"),
            (vec![field(3, "identity"), field(2, "zorder")], "zorder"),
            (vec![unknown("direction")], "sideways"),
            (vec![unknown("null-order")], "sideways"),
            (vec![several], "several columns"),
        ] {
            let (mut table, schema) = table();
            declare(&mut table, 3, fields);
            let refused = keys(&table, 3, &schema).unwrap_err();
            assert!(refused.contains(why), "{refused:?} says nothing of {why:?}");
            let order = order(&table, 3, &schema, "t");
            assert_eq!((order.id, order.applied()), (3, None));
        }
        let (table, schema) = table();
        assert_eq!(keys(&table, 7, &schema).unwrap_err(), "the table has no sort order 7");
    }

    /// Each kind of value a transform makes compares as itself: 9 before 10, and a null as a null.
    #[test]
    fn a_transforms_values_are_what_rows_are_sorted_by() {
        let (mut table, schema) = table();
        let day = 86_400_000_000;
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "ts",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(10 * day), None, Some(9 * day + 1)]).with_timezone("UTC"),
                ),
            ),
            (
                "host",
                Arc::new(StringArray::from(vec![Some("bz"), Some("ba"), Some("a")])),
            ),
            ("size", Arc::new(Int64Array::from(vec![Some(109), Some(95), None]))),
            ("day", Arc::new(Date32Array::from(vec![Some(400), Some(20), Some(-1)]))),
            (
                "raw",
                Arc::new(BinaryArray::from(vec![Some(&b"zb"[..]), Some(b"za"), None])),
            ),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true))).unwrap();
        for (id, (source, transform, expected)) in [
            (1, "day", vec![1, 2, 0]),
            (1, "year", vec![1, 0, 2]),
            (1, "hour", vec![1, 2, 0]),
            (2, "truncate[1]", vec![2, 0, 1]),
            (3, "truncate[10]", vec![2, 1, 0]),
            (10, "month", vec![2, 1, 0]),
            (11, "truncate[1]", vec![2, 0, 1]),
        ]
        .into_iter()
        .enumerate()
        {
            let id = id as i32 + 1;
            declare(&mut table, id, vec![field(source, transform)]);
            let order = order(&table, id, &schema, "t");
            assert_eq!(order.applied(), Some(id), "{transform} of column {source}");
            let at = Int64Array::from(vec![0, 1, 2]);
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(at));
            let mut fields = batch.schema().fields().to_vec();
            fields.push(Arc::new(arrow_schema::Field::new(
                "at",
                arrow_schema::DataType::Int64,
                true,
            )));
            let rows = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
            let sorter = Sorter::new(&order, &rows.schema()).unwrap();
            let mut sorted = Vec::new();
            sorter
                .sort(&[rows], |batch| {
                    sorted.extend(
                        (batch.column(batch.num_columns() - 1))
                            .as_primitive::<arrow_array::types::Int64Type>()
                            .values()
                            .to_vec(),
                    )
                })
                .unwrap();
            assert_eq!(sorted, expected, "{transform} of column {source}");
        }
    }
}
