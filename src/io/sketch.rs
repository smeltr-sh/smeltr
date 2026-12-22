//! Distinct-value sketches of a file's columns, taken as the file is written, so that a table's distinct-value counts
//! grow with each commit instead of a read of the whole table.
//!
//! Each sketch is a DataSketches theta sketch of each value's Iceberg single-value serialization, with the library's
//! default seed: what the Puffin spec's `apache-datasketches-theta-v1` blob holds
//! (https://iceberg.apache.org/puffin-spec/#apache-datasketches-theta-v1-blob-type), so one table's sketches union
//! with those another engine wrote.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type, Time64MicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType as Arrow, Schema as ArrowSchema};
use datasketches::hash::value::raw_bytes;
use datasketches::theta::{CompactThetaSketch, ThetaSketch, ThetaSketchBuilder};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// The most one column's sketch holds while its file is written. A sketch keeps at most twice its 4096 entries (the
/// library's default) before it drops the largest. Each entry is a `u64`.
pub(crate) const SKETCH_BYTES: usize = 2 * 4096 * size_of::<u64>();

/// One column's distinct values in one file, or in a whole table once unioned.
#[derive(Clone, Debug)]
pub(crate) struct Sketch {
    pub(crate) field_id: i32,
    pub(crate) theta: CompactThetaSketch,
}

/// The sketches of the columns a file being written sketches.
#[derive(Default)]
pub(crate) struct Sketching {
    /// Each sketched column's place in the file's top-level columns, its field id, and its sketch so far.
    columns: Vec<(usize, i32, ThetaSketch)>,
}

impl Sketching {
    /// Sketches of the top-level columns of `schema` whose field ids are among `field_ids` and whose type has a
    /// single-value serialization.
    pub(crate) fn of(schema: &ArrowSchema, field_ids: &[i32]) -> Sketching {
        let columns = (schema.fields().iter().enumerate())
            .filter(|(_, field)| serialized(field.data_type()))
            .filter_map(|(at, field)| {
                let id = field.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()?;
                field_ids.contains(&id).then(|| (at, id, new_sketch()))
            })
            .collect();
        Sketching { columns }
    }

    /// What the sketches may hold at most.
    pub(crate) fn bytes(&self) -> usize {
        self.columns.len() * SKETCH_BYTES
    }

    /// Adds the values of `batch`, of the file's schema, to the sketches. A null is no value.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        for (at, _, sketch) in &mut self.columns {
            update(sketch, batch.column(*at).as_ref());
        }
    }

    /// The finished sketches, one per sketched column.
    pub(crate) fn finish(self) -> Vec<Sketch> {
        (self.columns.into_iter())
            .map(|(_, field_id, sketch)| Sketch {
                field_id,
                theta: sketch.compact(true),
            })
            .collect()
    }
}

pub(crate) fn new_sketch() -> ThetaSketch {
    ThetaSketchBuilder::default()
        .build()
        .expect("the library's default size and seed")
}

/// Whether a column of `ty` has an Iceberg single-value serialization that `update` writes.
fn serialized(ty: &Arrow) -> bool {
    use arrow_schema::TimeUnit::Microsecond;
    matches!(
        ty,
        Arrow::Boolean
            | Arrow::Int32
            | Arrow::Int64
            | Arrow::Float32
            | Arrow::Float64
            | Arrow::Date32
            | Arrow::Time64(Microsecond)
            | Arrow::Timestamp(..)
            | Arrow::Decimal128(..)
            | Arrow::Utf8
            | Arrow::Binary
            | Arrow::FixedSizeBinary(_)
    )
}

/// Adds each value of `array`, a column of a type `serialized` admits, to `sketch` as its single-value serialization.
fn update(sketch: &mut ThetaSketch, array: &dyn Array) {
    let mut add = |bytes: &[u8]| sketch.update(raw_bytes::from_slice(bytes));
    let valid = |row: usize| array.is_valid(row);
    match array.data_type() {
        Arrow::Boolean => (array.as_boolean().iter().flatten()).for_each(|b| add(&[u8::from(b)])),
        Arrow::Int32 => (array.as_primitive::<Int32Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes())),
        Arrow::Date32 => (array.as_primitive::<Date32Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes())),
        Arrow::Int64 => (array.as_primitive::<Int64Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes())),
        Arrow::Time64(_) => {
            (array.as_primitive::<Time64MicrosecondType>().iter().flatten()).for_each(|v| add(&v.to_le_bytes()))
        }
        // Every unit of timestamp is an `i64` of its own unit, as Iceberg serializes `timestamp` and `timestamp_ns`.
        Arrow::Timestamp(..) => {
            let values = arrow_cast::cast(array, &Arrow::Int64).expect("a timestamp is an i64");
            (values.as_primitive::<Int64Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes()))
        }
        Arrow::Float32 => (array.as_primitive::<Float32Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes())),
        Arrow::Float64 => (array.as_primitive::<Float64Type>().iter().flatten()).for_each(|v| add(&v.to_le_bytes())),
        Arrow::Decimal128(..) => {
            (array.as_primitive::<Decimal128Type>().iter().flatten()).for_each(|v| add(unscaled(&v.to_be_bytes())))
        }
        Arrow::Utf8 => (array.as_string::<i32>().iter().flatten()).for_each(|s| add(s.as_bytes())),
        Arrow::Binary => (array.as_binary::<i32>().iter().flatten()).for_each(&mut add),
        Arrow::FixedSizeBinary(_) => {
            let values = array.as_fixed_size_binary();
            (0..values.len())
                .filter(|&row| valid(row))
                .for_each(|row| add(values.value(row)))
        }
        other => unreachable!("`serialized` admits no column of {other}"),
    }
}

/// A decimal's unscaled value as Iceberg serializes it: the fewest big-endian two's-complement bytes that hold it.
fn unscaled(bytes: &[u8; 16]) -> &[u8] {
    let sign_only = |at: usize| {
        let (byte, next) = (bytes[at], bytes[at + 1]);
        (byte == 0x00 && next & 0x80 == 0) || (byte == 0xff && next & 0x80 != 0)
    };
    let start = (0..15).find(|&at| !sign_only(at)).unwrap_or(15);
    &bytes[start..]
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::Field;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn with_id(field: Field, id: i32) -> Field {
        field.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]))
    }

    fn estimate(sketches: &[Sketch], field_id: i32) -> f64 {
        sketches
            .iter()
            .find(|s| s.field_id == field_id)
            .expect("a sketch of the column")
            .theta
            .estimate()
    }

    #[test]
    fn a_files_sketch_counts_each_columns_distinct_values_and_no_null() {
        let schema = Arc::new(ArrowSchema::new(vec![
            with_id(Field::new("n", Arrow::Int64, true), 1),
            with_id(Field::new("s", Arrow::Utf8, true), 2),
            with_id(Field::new("b", Arrow::Boolean, true), 3),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(2), None])),
            Arc::new(StringArray::from(vec![Some("a"), Some("a"), None, None])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), Some(true), None])),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut sketching = Sketching::of(&schema, &[1, 2, 3]);
        sketching.update(&batch);
        sketching.update(&batch);
        let sketches = sketching.finish();
        assert_eq!(
            (estimate(&sketches, 1), estimate(&sketches, 2), estimate(&sketches, 3)),
            (2.0, 1.0, 2.0)
        );
    }

    #[test]
    fn only_the_named_columns_with_a_serialization_are_sketched() {
        let list = Arrow::List(Arc::new(Field::new_list_field(Arrow::Int64, true)));
        let schema = ArrowSchema::new(vec![
            with_id(Field::new("named", Arrow::Int64, true), 1),
            with_id(Field::new("unnamed", Arrow::Int64, true), 2),
            with_id(Field::new("list", list, true), 3),
            Field::new("no_id", Arrow::Int64, true),
        ]);
        let sketches = Sketching::of(&schema, &[1, 3]).finish();
        assert_eq!(sketches.iter().map(|s| s.field_id).collect::<Vec<_>>(), vec![1]);
    }

    /// Each type's value is sketched as its single-value serialization (the spec's appendix D), the bytes Iceberg's
    /// own writers hash: the same value sketched from its bytes counts once.
    #[test]
    fn each_value_is_sketched_as_its_single_value_serialization() {
        let cases: Vec<(ArrayRef, Vec<u8>)> = vec![
            (Arc::new(BooleanArray::from(vec![true])), vec![1]),
            (Arc::new(Int64Array::from(vec![-2])), (-2i64).to_le_bytes().to_vec()),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![7]).with_timezone("UTC")),
                7i64.to_le_bytes().to_vec(),
            ),
            (Arc::new(StringArray::from(vec!["é"])), "é".as_bytes().to_vec()),
            (Arc::new(BinaryArray::from(vec![&b"\x00\x01"[..]])), vec![0, 1]),
            (
                Arc::new(FixedSizeBinaryArray::try_from_iter([[9u8; 16]].into_iter()).unwrap()),
                vec![9; 16],
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![-129])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                vec![0xff, 0x7f],
            ),
        ];
        for (array, bytes) in cases {
            let mut sketch = new_sketch();
            update(&mut sketch, array.as_ref());
            sketch.update(raw_bytes::from_slice(&bytes));
            assert_eq!(sketch.estimate(), 1.0, "{}", array.data_type());
        }
    }

    #[test]
    fn a_decimal_keeps_the_fewest_bytes_that_hold_its_sign() {
        for (value, bytes) in [
            (0i128, vec![0x00]),
            (127, vec![0x7f]),
            (128, vec![0x00, 0x80]),
            (-1, vec![0xff]),
            (-128, vec![0x80]),
            (-129, vec![0xff, 0x7f]),
        ] {
            assert_eq!(unscaled(&value.to_be_bytes()), &bytes[..], "{value}");
        }
    }

    #[test]
    fn a_sketch_holds_no_more_than_its_bound() {
        let mut sketch = new_sketch();
        (0..1_000_000u64).for_each(|v| sketch.update(raw_bytes::from_slice(&v.to_le_bytes())));
        assert!(sketch.estimated_size() <= SKETCH_BYTES, "{}", sketch.estimated_size());
    }
}
