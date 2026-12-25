//! A Delta table's sort order, made into the keys its files are sorted by (`io::sort`). Delta has no sort order of its
//! own, so the table keeps it in a property of Smeltr's, and each sorted file names it in a tag. Both have the columns'
//! physical paths, the most important first, as JSON: `[["host"],["source","ip"]]`. A physical path stays the same when
//! the column is renamed.

use arrow_schema::SortOptions;
use serde_json::{Value, json};

use super::log::Snapshot;
use super::schema::{StructField, StructType, Type, VARIANT};
use super::table::is_clustered;
use crate::io::sort::{SortKey, SortOrder};

/// The table property that holds the table's sort order, and the tag of a file's add action that holds the order its
/// rows are in.
pub(super) const SORT_ORDER: &str = "smeltr.sortOrder";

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

/// The value of the table's property. None for a clustered table, which is not sorted by it.
pub(super) fn declared(snapshot: &Snapshot) -> Option<&str> {
    snapshot
        .metadata
        .property(SORT_ORDER)
        .filter(|_| !is_clustered(snapshot))
}

/// The sort order of the table `snapshot` shows, whose schema is `schema`. It has no keys when the table's files are not
/// sorted, or when Smeltr cannot sort them so, which is a warning that names `table`.
pub(super) fn order(snapshot: &Snapshot, schema: &StructType, table: &str) -> SortOrder {
    let keys = columns(snapshot).and_then(|columns| columns.into_iter().map(|column| key(column, schema)).collect());
    SortOrder::declared(SortOrder::default().id, keys, table)
}

/// The physical paths of the columns the table is sorted by, none when it is not.
pub(super) fn columns(snapshot: &Snapshot) -> Result<Vec<Vec<String>>, String> {
    declared(snapshot).map_or(Ok(Vec::new()), |columns| {
        serde_json::from_str(columns).map_err(|e| format!("the table property {SORT_ORDER} is {columns:?}: {e}"))
    })
}

/// Whether the add action `add` says that its file's rows are in `order`.
pub(super) fn is_sorted(add: &Value, order: &SortOrder) -> bool {
    order.applied().is_some() && add["tags"][SORT_ORDER] == text(order)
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
