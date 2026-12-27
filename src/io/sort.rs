//! The order a table keeps its files' rows in. A destination's file holds its rows until it ends, sorts them and writes
//! them (`parquet::FileWriter`). Compaction merges files that are each sorted (`compact::Rewrite`), so a row is
//! sorted once and merged after that.
//!
//! A sort compares each row's key: the order's columns, transformed as the order says, encoded so that comparing two
//! rows' bytes compares the rows. When the order has several columns, and the table has ranges for them, the row's place
//! on a Hilbert curve comes before them (`curve`).

pub(crate) mod curve;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_row::{OwnedRow, RowConverter, Rows, SortField};
use arrow_schema::{DataType as Arrow, Schema as ArrowSchema, SortOptions};

use crate::io::table::ROWS_PER_BATCH;
use curve::{Property, Ranges};

/// A table's sort order. One with no keys sorts nothing.
#[derive(Clone, Debug, Default)]
pub struct SortOrder {
    /// What an Iceberg table calls it, which each file sorted by it names. A Delta table's orders have no ids.
    pub(crate) id: i32,
    pub(crate) keys: Arc<[SortKey]>,
    /// What the table's ranges call it.
    pub(crate) name: Arc<str>,
    /// The ranges that put rows on a curve; None when the columns sort them in turn.
    pub(crate) ranges: Option<Arc<Ranges>>,
}

impl SortOrder {
    /// The order `id` of `table`, by `keys`. Without keys, a warning gives the reason: Smeltr cannot sort by the order the
    /// table declares.
    pub(crate) fn declared(id: i32, keys: Result<Arc<[SortKey]>, String>, table: &str) -> SortOrder {
        let keys = keys.unwrap_or_else(|why| {
            tracing::warn!(name: "files_not_sorted", target: "destinations", table, error = %why, "the table's sort order cannot be applied, so its files are written unsorted");
            Arc::default()
        });
        SortOrder {
            id,
            keys,
            ..SortOrder::default()
        }
    }

    /// This order, on the curve through the ranges that `stored`, the table's property `curve::PROPERTY`, gives an order
    /// that the table's format calls `name`. Without such ranges, the order's columns sort in turn.
    pub(crate) fn on_curve(self, stored: Option<&str>, name: &str) -> SortOrder {
        let named = SortOrder {
            name: name.into(),
            ranges: None,
            ..self
        };
        let property = (stored.filter(|_| named.takes_curve())).and_then(|stored| Property::read(stored, &named));
        SortOrder {
            ranges: property.map(|property| Arc::new(property.ranges)),
            ..named
        }
    }

    /// Whether ranges put its rows on a curve. A curve through one column is a plain sort.
    pub(crate) fn takes_curve(&self) -> bool {
        self.keys.len() > 1
    }

    /// The order's columns in `batch`.
    fn columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, String> {
        self.keys.iter().map(|key| key.of(batch)).collect()
    }

    /// What the names of the files in this order call its ranges.
    pub(crate) fn ranges_id(&self) -> Option<&str> {
        self.ranges.as_ref().map(|ranges| ranges.id.as_str())
    }

    /// The order's id when its columns sort rows in turn, as a table's format means a sort order; None on a curve.
    pub(crate) fn declared_id(&self) -> Option<i32> {
        self.applied().filter(|_| self.ranges.is_none())
    }

    /// The order's id when it sorts files, None when it has no keys.
    pub(crate) fn applied(&self) -> Option<i32> {
        (!self.keys.is_empty()).then_some(self.id)
    }
}

/// How a table stands after a destination asked it for a sort order.
pub(crate) enum Asked {
    /// The destination gave the table the order.
    Set,
    /// The table already had the order.
    Had,
    /// The table has another order, or the destination may not give it one.
    Kept,
}

/// Logs how `destination` asked `table` for the sort order `columns`. The order only speeds up queries, so when it cannot
/// be set, files are written without it.
pub(crate) fn log_asked(destination: &str, table: &str, columns: &[String], asked: Result<Asked, String>) {
    match asked {
        Ok(Asked::Set) => {
            tracing::info!(name: "sort_order_set", target: "destinations", destination, table, columns = ?columns, "a table was given a sort order, so its new files are sorted by these columns")
        }
        Ok(Asked::Had) => {}
        Ok(Asked::Kept) => {
            tracing::warn!(name: "sort_order_kept", target: "destinations", destination, table, columns = ?columns, "a table was not given this sort order, because it already has one, it is clustered, or evolve schema is off")
        }
        Err(why) => {
            tracing::warn!(name: "sort_order_not_set", target: "destinations", destination, table, columns = ?columns, error = %why, "a table could not be given a sort order, so its new files are written unsorted; the destination tries again when it next opens the table")
        }
    }
}

/// One column an order sorts by.
#[derive(Debug)]
pub(crate) struct SortKey {
    /// The column's names from the root.
    pub(crate) names: Vec<String>,
    pub(crate) options: SortOptions,
    /// What the column's values are sorted by; None for the values themselves.
    pub(crate) transform: Option<Box<dyn KeyTransform>>,
}

/// What a sort order makes of a column before it compares its values.
pub(crate) trait KeyTransform: std::fmt::Debug + Send + Sync {
    /// Returns what `column`'s rows are sorted by, always of one type for a column of one type.
    fn apply(&self, column: &ArrayRef) -> Result<ArrayRef, String>;
}

impl SortKey {
    /// The key's value in each row of `batch`. It is null in every row when `batch` lacks the column, which then reads as
    /// one value in all of them.
    fn of(&self, batch: &RecordBatch) -> Result<ArrayRef, String> {
        let mut names = self.names.iter();
        let mut column = names.next().and_then(|name| batch.column_by_name(name)).cloned();
        for name in names {
            column = column.and_then(|parent| child(&parent, name));
        }
        match (column, &self.transform) {
            (None, _) => Ok(new_null_array(&Arrow::Boolean, batch.num_rows())),
            (Some(column), None) => Ok(column),
            (Some(column), Some(transform)) => transform.apply(&column),
        }
    }
}

/// The field `name` of the struct column `parent`, null in each row whose struct is.
fn child(parent: &ArrayRef, name: &str) -> Option<ArrayRef> {
    let parent = parent.as_struct_opt()?;
    let child = parent.column_by_name(name)?;
    let nulls = NullBuffer::union(parent.nulls(), child.nulls());
    let data = child.to_data().into_builder().nulls(nulls);
    Some(arrow_array::make_array(
        data.build().expect("the column's own values, with more of them null"),
    ))
}

/// Sorts and merges batches of one schema by an order.
#[derive(Debug)]
pub(crate) struct Sorter {
    order: SortOrder,
    converter: RowConverter,
}

/// Where a row is: its batch among those at hand, and its place in it.
type At = (usize, usize);

impl Sorter {
    /// Sorts batches of `schema` by `order`. Err when a key's type has no order.
    pub(crate) fn new(order: &SortOrder, schema: &Arc<ArrowSchema>) -> Result<Sorter, String> {
        let none = RecordBatch::new_empty(schema.clone());
        let place = (order.ranges.iter()).map(|ranges| Ok(SortField::new(ranges.place_type())));
        let columns = (order.keys.iter()).map(|key| {
            Ok(SortField::new_with_options(
                key.of(&none)?.data_type().clone(),
                key.options,
            ))
        });
        let fields = place.chain(columns).collect::<Result<_, String>>()?;
        Ok(Sorter {
            order: order.clone(),
            converter: RowConverter::new(fields).map_err(|e| e.to_string())?,
        })
    }

    /// The order it sorts by.
    pub(crate) fn order(&self) -> &SortOrder {
        &self.order
    }

    fn keys(&self, batch: &RecordBatch) -> Result<Rows, String> {
        let mut columns = self.order.columns(batch)?;
        if let Some(ranges) = &self.order.ranges {
            columns.insert(0, ranges.places(&columns)?);
        }
        self.converter.convert_columns(&columns).map_err(|e| e.to_string())
    }

    /// Calls `each` with the rows of `batches`, sorted, a batch at a time. Rows of one key stay in the order they came in.
    pub(crate) fn sort(&self, batches: &[RecordBatch], mut each: impl FnMut(RecordBatch)) -> Result<(), String> {
        let keys = batches.iter().map(|b| self.keys(b)).collect::<Result<Vec<_>, _>>()?;
        // Each row's key is kept beside it, so that a comparison does not look up two keys.
        let mut rows: Vec<(&[u8], At)> = Vec::with_capacity(keys.iter().map(Rows::num_rows).sum());
        rows.extend((keys.iter().enumerate()).flat_map(|(batch, keys)| {
            keys.iter()
                .enumerate()
                .map(move |(row, key)| (key.data(), (batch, row)))
        }));
        rows.sort_by_key(|(key, _)| *key);
        let rows: Vec<At> = rows.into_iter().map(|(_, at)| at).collect();
        let batches: Vec<&RecordBatch> = batches.iter().collect();
        for batch in gather(&batches, &rows) {
            each(batch?);
        }
        Ok(())
    }

    /// Calls `each` with the rows of `inputs` inputs, each sorted, as one sorted run. `next` gives an input's next batch.
    /// One batch of each input is held at a time.
    ///
    /// Returns whether the rows came out sorted. They do not when an input was not: every row still comes out, once.
    pub(crate) fn merge<E: From<String>>(
        &self,
        inputs: usize,
        mut next: impl FnMut(usize) -> Result<Option<RecordBatch>, E>,
        mut each: impl FnMut(RecordBatch) -> Result<(), E>,
    ) -> Result<bool, E> {
        let mut head = |input| -> Result<Option<Head>, E> {
            while let Some(batch) = next(input)? {
                if batch.num_rows() > 0 {
                    let keys = self.keys(&batch)?;
                    return Ok(Some(Head {
                        input,
                        batch,
                        keys,
                        at: 0,
                    }));
                }
            }
            Ok(None)
        };
        let mut heads = Vec::with_capacity(inputs);
        for input in 0..inputs {
            heads.extend(head(input)?);
        }
        let mut sorted = true;
        let mut written: Option<OwnedRow> = None;
        // No row still to be read comes before the least of the batches' last rows, so every row up to it can go.
        while let Some(least) = (0..heads.len()).min_by(|&a, &b| heads[a].last().cmp(&heads[b].last())) {
            let bound = heads[least].last().owned();
            let mut rows: Vec<At> = Vec::new();
            for (i, head) in heads.iter_mut().enumerate() {
                let from = head.at;
                head.at = match i == least {
                    // Whatever its input's order, so that each round finishes a batch.
                    true => head.batch.num_rows(),
                    false => {
                        from + head
                            .keys
                            .iter()
                            .skip(from)
                            .take_while(|key| *key <= bound.row())
                            .count()
                    }
                };
                rows.extend((from..head.at).map(|row| (i, row)));
            }
            let key = |at: &At| heads[at.0].keys.row(at.1);
            rows.sort_by(|a, b| key(a).cmp(&key(b)));
            sorted &= written.is_none_or(|last| last.row() <= key(&rows[0]));
            written = rows.last().map(|at| key(at).owned());
            let batches: Vec<&RecordBatch> = heads.iter().map(|head| &head.batch).collect();
            for batch in gather(&batches, &rows) {
                each(batch?)?;
            }
            let mut left = Vec::with_capacity(heads.len());
            for h in heads {
                match h.at < h.batch.num_rows() {
                    true => left.push(h),
                    false => left.extend(head(h.input)?),
                }
            }
            heads = left;
        }
        Ok(sorted)
    }
}

/// An input's batch at hand in a merge, and its first row not yet written.
struct Head {
    input: usize,
    batch: RecordBatch,
    keys: Rows,
    at: usize,
}

impl Head {
    fn last(&self) -> arrow_row::Row<'_> {
        self.keys.row(self.keys.num_rows() - 1)
    }
}

/// The memory that [`Sorter::sort`] uses for each row: its key and place, and half as much again to sort them.
pub(crate) const SORTED_ROW_BYTES: usize = size_of::<(&[u8], At)>() * 3 / 2;

/// The rows of `batches` that `rows` names, in its order, a batch at a time.
fn gather<'a>(batches: &'a [&RecordBatch], rows: &'a [At]) -> impl Iterator<Item = Result<RecordBatch, String>> + 'a {
    rows.chunks(ROWS_PER_BATCH)
        .map(|rows| arrow_select::interleave::interleave_record_batch(batches, rows).map_err(|e| e.to_string()))
}

#[cfg(test)]
pub(crate) mod tests {
    use arrow_array::types::Int64Type;
    use arrow_array::{Float64Array, Int64Array, StringArray, StructArray};
    use arrow_schema::Field;

    use super::*;
    use crate::fuzz::Rng;

    /// The order `id` that sorts by the column at `names`, its least values and its nulls first.
    pub(crate) fn ascending(id: i32, names: &[&str]) -> SortOrder {
        order(id, &[(names, SortOptions::new(false, true))])
    }

    /// The order that sorts by each of the root columns `names` in turn, its least values and its nulls first.
    pub(crate) fn in_turn(names: &[&str]) -> SortOrder {
        let keys: Vec<[&str; 1]> = names.iter().map(|name| [*name]).collect();
        let keys: Vec<(&[&str], SortOptions)> = (keys.iter())
            .map(|names| (&names[..], SortOptions::new(false, true)))
            .collect();
        order(0, &keys)
    }

    fn order(id: i32, keys: &[(&[&str], SortOptions)]) -> SortOrder {
        let key = |(names, options): &(&[&str], SortOptions)| SortKey {
            names: names.iter().map(|name| name.to_string()).collect(),
            options: *options,
            transform: None,
        };
        SortOrder {
            id,
            keys: keys.iter().map(key).collect(),
            ..SortOrder::default()
        }
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, column)| (name, column, true)))
            .unwrap()
    }

    fn longs(values: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from(values))
    }

    fn sorted(sorter: &Sorter, batches: &[RecordBatch]) -> RecordBatch {
        let mut out = Vec::new();
        sorter.sort(batches, |batch| out.push(batch)).unwrap();
        arrow_select::concat::concat_batches(&batches[0].schema(), &out).unwrap()
    }

    #[test]
    fn rows_are_sorted_by_each_key_in_turn_as_its_options_say_and_ties_keep_their_order() {
        let rows = |v: &[Option<i64>], at: &[i64]| {
            batch(vec![
                ("v", longs(v.to_vec())),
                ("s", Arc::new(StringArray::from(vec!["x", "a", "x"]))),
                ("at", longs(at.iter().copied().map(Some).collect())),
            ])
        };
        let batches = [
            rows(&[Some(1), None, Some(2)], &[0, 1, 2]),
            rows(&[Some(2), Some(1), Some(2)], &[3, 4, 5]),
        ];
        let at = |keys: &[(&[&str], SortOptions)]| {
            let sorter = Sorter::new(&order(1, keys), &batches[0].schema()).unwrap();
            let rows = sorted(&sorter, &batches);
            rows.column(2).as_primitive::<Int64Type>().values().to_vec()
        };
        assert_eq!(at(&[(&["v"], SortOptions::new(false, true))]), [1, 0, 4, 2, 3, 5]);
        assert_eq!(at(&[(&["v"], SortOptions::new(true, false))]), [2, 3, 5, 0, 4, 1]);
        let both: &[(&[&str], SortOptions)] = &[
            (&["s"], SortOptions::new(false, true)),
            (&["v"], SortOptions::new(true, true)),
        ];
        assert_eq!(at(both), [1, 4, 2, 3, 5, 0]);
    }

    /// The order the Iceberg specification gives floats (https://iceberg.apache.org/spec/#sorting).
    #[test]
    fn floats_sort_from_negative_nan_to_nan() {
        let expected = [
            -f64::NAN,
            f64::NEG_INFINITY,
            -1.0,
            -0.0,
            0.0,
            1.0,
            f64::INFINITY,
            f64::NAN,
        ];
        let mut values = expected.to_vec();
        values.reverse();
        let rows = batch(vec![("v", Arc::new(Float64Array::from(values)))]);
        let sorter = Sorter::new(&ascending(1, &["v"]), &rows.schema()).unwrap();
        let sorted = sorted(&sorter, &[rows]);
        let bits: Vec<u64> = (sorted.column(0).as_primitive::<arrow_array::types::Float64Type>())
            .values()
            .iter()
            .map(|v| v.to_bits())
            .collect();
        assert_eq!(bits, expected.map(f64::to_bits));
    }

    #[test]
    fn a_nested_key_is_null_where_its_struct_is_and_a_column_a_file_lacks_sorts_nothing() {
        let field = Arc::new(Field::new("n", Arrow::Int64, true));
        // The second row's struct is null over a value of its own.
        let nested = StructArray::new(
            vec![field].into(),
            vec![longs(vec![Some(3), Some(1), Some(2)])],
            Some(vec![true, false, true].into()),
        );
        let rows = batch(vec![
            ("s", Arc::new(nested)),
            ("at", longs(vec![Some(0), Some(1), Some(2)])),
        ]);
        let at = |names: &[&str]| {
            let sorter = Sorter::new(&ascending(1, names), &rows.schema()).unwrap();
            let rows = sorted(&sorter, std::slice::from_ref(&rows));
            rows.column(1).as_primitive::<Int64Type>().values().to_vec()
        };
        assert_eq!(at(&["s", "n"]), [1, 2, 0]);
        assert_eq!(at(&["gone"]), [0, 1, 2]);
        assert_eq!(at(&["s", "gone"]), [0, 1, 2]);
    }

    /// The rows `merge` gives of `inputs`, each a list of batches, and whether it says they are sorted.
    fn merged(sorter: &Sorter, inputs: &[Vec<RecordBatch>]) -> (Vec<(Option<i64>, i64)>, bool) {
        let mut left: Vec<_> = inputs.iter().map(|batches| batches.iter()).collect();
        let mut out = Vec::new();
        let next = |input: usize| Ok::<_, String>(left[input].next().cloned());
        let each = |batch: RecordBatch| {
            let (v, at) = (batch.column(0).as_primitive::<Int64Type>(), batch.column(1));
            out.extend(v.iter().zip(at.as_primitive::<Int64Type>().values().iter().copied()));
            Ok(())
        };
        let sorted = sorter.merge(inputs.len(), next, each).unwrap();
        (out, sorted)
    }

    /// Random inputs, their batches of random sizes, some empty and many of their keys alike.
    fn inputs(rng: &mut Rng) -> Vec<Vec<RecordBatch>> {
        let mut at = 0;
        (0..rng.below(6))
            .map(|_| {
                let mut values: Vec<Option<i64>> = (0..rng.below(60))
                    .map(|_| (!rng.chance(8)).then(|| rng.below(20) as i64))
                    .collect();
                values.sort();
                let mut batches = Vec::new();
                while !values.is_empty() || rng.chance(3) {
                    let rest = values.split_off(rng.below(20).min(values.len()));
                    let from = at;
                    at += values.len() as i64;
                    batches.push(batch(vec![
                        ("v", longs(std::mem::replace(&mut values, rest))),
                        ("at", longs((from..at).map(Some).collect())),
                    ]));
                }
                batches
            })
            .collect()
    }

    #[test]
    fn sorted_inputs_merge_into_one_sorted_run_of_every_row() {
        let empty = batch(vec![("v", longs(vec![])), ("at", longs(vec![]))]);
        let sorter = Sorter::new(&ascending(1, &["v"]), &empty.schema()).unwrap();
        for seed in 0..500 {
            let inputs = inputs(&mut Rng::seeded(seed));
            let (rows, sorted) = merged(&sorter, &inputs);
            assert!(sorted, "seed {seed}");
            assert!(rows.is_sorted_by_key(|(v, _)| *v), "seed {seed}: {rows:?}");
            let mut at: Vec<i64> = rows.into_iter().map(|(_, at)| at).collect();
            at.sort();
            let count: usize = inputs.iter().flatten().map(RecordBatch::num_rows).sum();
            assert_eq!(at, (0..count as i64).collect::<Vec<_>>(), "seed {seed}");
        }
    }

    #[test]
    fn an_input_that_is_not_sorted_keeps_every_row_and_the_merge_says_so() {
        let empty = batch(vec![("v", longs(vec![])), ("at", longs(vec![]))]);
        let sorter = Sorter::new(&ascending(1, &["v"]), &empty.schema()).unwrap();
        let of = |v: &[i64], at: &[i64]| {
            let some = |values: &[i64]| longs(values.iter().copied().map(Some).collect());
            batch(vec![("v", some(v)), ("at", some(at))])
        };
        let ordered = vec![of(&[1, 5], &[0, 1]), of(&[9], &[2])];
        // Out of order from one batch to the next, and within a batch.
        for unordered in [
            vec![of(&[7], &[3]), of(&[2, 3], &[4, 5])],
            vec![of(&[7, 2, 3], &[3, 4, 5])],
        ] {
            let (rows, sorted) = merged(&sorter, &[ordered.clone(), unordered]);
            let mut at: Vec<i64> = rows.iter().map(|(_, at)| *at).collect();
            at.sort();
            assert_eq!(at, [0, 1, 2, 3, 4, 5]);
            assert_eq!(sorted, rows.is_sorted_by_key(|(v, _)| *v), "{rows:?}");
        }
    }
}
