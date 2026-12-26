//! A Delta table's sort order, made into the keys its files are sorted by (`io::sort`). A clustered table is sorted by
//! its clustering columns. Any other table keeps its sort order in a property of Smeltr's, because Delta defines none.
//! Each file sorted by the columns in turn names the order in a tag, and each file on a curve names its ranges in its own
//! name (`io::compact`). The property and the tag have the columns' physical paths, the most
//! important first, as JSON: `[["host"],["source","ip"]]`. A physical path stays the same when the column is renamed.

use arrow_schema::SortOptions;
use serde_json::{Value, json};

use super::log::Snapshot;
use super::schema::{StructField, StructType, Type, VARIANT};
use super::table::clustering_columns;
use crate::io::compact::{self, FileOrder};
use crate::io::sort::{SortKey, SortOrder, curve};

/// The table property that holds the sort order of a table that is not clustered, and the tag of a file's add action that
/// holds the order its rows are in.
pub(super) const SORT_ORDER: &str = "smeltr.sortOrder";

/// The clustering provider that compaction names in each file it clusters. By default, another engine's clustering leaves
/// such a file alone (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-clustered-table).
pub(super) const CLUSTERING_PROVIDER: &str = "smeltr";

/// The physical paths of `columns`, each named by its path in a table of `schema`. Err when the table has no such column.
pub(super) fn paths(columns: &[String], schema: &StructType) -> Result<Vec<Vec<String>>, String> {
    (columns.iter())
        .map(|column| {
            let fields = (schema.path(column.split('.'), |field| &field.name))
                .ok_or_else(|| format!("the table has no column {column}"))?;
            Ok(fields.iter().map(|field| field.physical_name().to_string()).collect())
        })
        .collect()
}

/// `order` as the property and the tag store it.
pub(super) fn text(order: &SortOrder) -> String {
    let columns: Vec<&[String]> = order.keys.iter().map(|key| key.names.as_slice()).collect();
    json!(columns).to_string()
}

/// The sort order of the table `snapshot` shows, whose schema is `schema`. It has no keys when the table's files are not
/// sorted, or when Smeltr cannot sort them so, which is a warning that names `table`.
pub(super) fn order(snapshot: &Snapshot, schema: &StructType, table: &str) -> SortOrder {
    let keys = columns(snapshot).and_then(|columns| columns.into_iter().map(|column| key(column, schema)).collect());
    with_ranges(SortOrder::declared(SortOrder::default().id, keys, table), snapshot)
}

/// `order`, the table's sort order, with the ranges that the table now has for it.
pub(super) fn with_ranges(order: SortOrder, snapshot: &Snapshot) -> SortOrder {
    let name = text(&order);
    order.on_curve(snapshot.metadata.property(curve::PROPERTY), &name)
}

/// The physical paths of the columns the table is sorted by, none when it is not. A clustered table's own columns come
/// before the property.
pub(super) fn columns(snapshot: &Snapshot) -> Result<Vec<Vec<String>>, String> {
    let clustering = clustering_columns(snapshot)?;
    match snapshot.metadata.property(SORT_ORDER) {
        Some(columns) if clustering.is_empty() => {
            serde_json::from_str(columns).map_err(|e| format!("the table property {SORT_ORDER} is {columns:?}: {e}"))
        }
        _ => Ok(clustering),
    }
}

/// Whether the add action `add` says that another engine clustered its file.
pub(super) fn is_anothers(add: &Value) -> bool {
    (add["clusteringProvider"].as_str()).is_some_and(|provider| provider != CLUSTERING_PROVIDER)
}

/// The order that the rows of the file that the add action `add` adds are in, in a table whose sort order is `order`.
pub(super) fn file_order(add: &Value, order: &SortOrder) -> FileOrder {
    let path = add["path"].as_str().unwrap_or_default();
    compact::file_order(order, path, || add["tags"][SORT_ORDER] == text(order))
}

/// The key that sorts by the column at the physical path `names`. A column that `schema` lacks has the same value in every
/// row, so it sorts nothing.
fn key(names: Vec<String>, schema: &StructType) -> Result<SortKey, String> {
    let fields = schema.path(names.iter().map(String::as_str), StructField::physical_name);
    let column = fields.as_ref().and_then(|fields| fields.last());
    if column.is_some_and(|c| !matches!(&c.data_type, Type::Primitive(primitive) if primitive != VARIANT)) {
        return Err(format!("{} is not a column of a single value", names.join(".")));
    }
    Ok(SortKey {
        names,
        options: SortOptions::new(false, true),
        transform: None,
    })
}
