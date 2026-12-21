//! Compaction, as every table format does it: which of a table's small data files to rewrite together, and the rewrite
//! itself. A rewrite reads each file a row group at a time, leaves out its deleted rows, fills in the row lineage its
//! rows inherit, conforms its columns to the table's, and writes the rows through the destination's own Parquet writer.
//! Each format finds the files, reads their deletes and commits the files that replace them.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, StructArray, new_null_array,
};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use object_store::path::Path;
use parquet::file::metadata::ParquetMetaData;
use roaring::RoaringTreemap;

use crate::io::files::Upload;
use crate::io::objects::Objects;
use crate::io::parquet::FileWriter;
use crate::io::table::{self, Chore, ROW_GROUP_BYTES};
use crate::memory_bank::{Claim, Refused};

/// The data files to rewrite together, each group into one file of about `target` bytes, from `files`: each one's
/// partition, size in bytes and name. A file under three quarters of the target is small, as in Iceberg's own
/// compaction (https://iceberg.apache.org/docs/latest/maintenance/#compact-data-files). A partition's small files are
/// rewritten once they add up to the target or, on the daily chore, once there are two.
pub(crate) fn rewrites<P: Ord, F>(
    files: impl IntoIterator<Item = (P, u64, F)>,
    target: u64,
    chore: Chore,
) -> Vec<Vec<F>> {
    let mut small: BTreeMap<P, Vec<(u64, F)>> = BTreeMap::new();
    for (partition, bytes, file) in files {
        if bytes < target / 4 * 3 {
            small.entry(partition).or_default().push((bytes, file));
        }
    }
    let mut groups = Vec::new();
    for mut files in small.into_values() {
        let due = match chore {
            Chore::Daily => files.len() >= 2,
            Chore::Hourly => files.iter().map(|(bytes, _)| bytes).sum::<u64>() >= target,
        };
        if !due {
            continue;
        }
        files.sort_by_key(|(bytes, _)| *bytes);
        let mut group: Vec<F> = Vec::new();
        let mut filled = 0;
        for (bytes, file) in files {
            if filled + bytes > target && group.len() >= 2 {
                groups.push(std::mem::take(&mut group));
                filled = 0;
            }
            filled += bytes;
            group.push(file);
        }
        // A file alone is rewritten as it is.
        if group.len() >= 2 {
            groups.push(group);
        }
    }
    groups
}

/// How a file's column is found among the table's: Delta's by its physical name.
#[derive(Clone, Copy, Debug)]
pub(crate) enum By {
    Name,
}

impl By {
    fn key(self, field: &Field) -> Option<&str> {
        match self {
            By::Name => Some(field.name()),
        }
    }
}

/// `array` as a column of type `to`: a struct's fields matched `by`, one it lacks null and one `to` lacks left out.
/// Any other difference of type is `differ`'s to settle.
pub(crate) fn conform(
    array: &ArrayRef,
    to: &Arrow,
    by: By,
    differ: &impl Fn(&ArrayRef, &Arrow) -> Result<ArrayRef, String>,
) -> Result<ArrayRef, String> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    match (array.data_type(), to) {
        (Arrow::Struct(from), Arrow::Struct(fields)) => {
            let s = array.as_struct();
            let children = (fields.iter())
                .map(
                    |f| match from.iter().position(|c| by.key(c).is_some() && by.key(c) == by.key(f)) {
                        Some(at) => conform(s.column(at), f.data_type(), by, differ),
                        None => Ok(new_null_array(f.data_type(), s.len())),
                    },
                )
                .collect::<Result<Vec<_>, String>>()?;
            let conformed = StructArray::try_new_with_length(fields.clone(), children, s.nulls().cloned(), s.len())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        _ => differ(array, to),
    }
}

/// A column a table fills in for each row that holds null: Iceberg's row lineage, or Delta's row tracking.
#[derive(Clone, Debug)]
pub(crate) struct Inherited {
    /// The column's place in the table's schema.
    pub(crate) column: usize,
    /// What a null takes: `base` plus the row's position in its file, or `base` alone.
    pub(crate) base: i64,
    pub(crate) by_position: bool,
}

/// One data file a rewrite reads.
pub(crate) struct Input {
    pub(crate) path: Path,
    pub(crate) size: u64,
    /// The positions of the file's deleted rows.
    pub(crate) deleted: RoaringTreemap,
    /// The columns whose nulls the file's rows inherit a value for.
    pub(crate) inherited: Vec<Inherited>,
}

/// A file a rewrite wrote: its size, rows and Parquet metadata.
pub(crate) struct Rewritten {
    pub(crate) size: u64,
    pub(crate) rows: u64,
    pub(crate) metadata: ParquetMetaData,
}

/// The file a rewrite writes: the writer that encodes its rows, and the upload that puts them.
pub(crate) struct Output {
    pub(crate) writer: FileWriter,
    pub(crate) upload: Upload,
}

/// Why a rewrite failed.
#[derive(Debug, PartialEq)]
pub(crate) enum Failed {
    /// The destination's memory had no room now for the rewrite to hold `need` bytes: it gave back what it held, and
    /// may wait with a claim for `need` before it starts again.
    NoRoom { need: usize },
    /// A file could not be read or written, or a column's type differs from the table's.
    Other(String),
}

impl From<String> for Failed {
    fn from(why: String) -> Failed {
        Failed::Other(why)
    }
}

/// Writes the rows of `inputs` that are not deleted, and that `kept` keeps, to `output`, as rows of `schema`, their
/// columns matched `by`. What it holds it takes from `claim`'s room first.
pub(crate) fn rewrite(
    objects: &Objects,
    inputs: &[Input],
    schema: &Arc<ArrowSchema>,
    by: By,
    kept: impl Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>,
    output: Output,
    mut claim: Option<&mut Claim>,
) -> Result<Rewritten, Failed> {
    let Output { mut writer, mut upload } = output;
    let table = Arrow::Struct(schema.fields().clone());
    let differ = |array: &ArrayRef, to: &Arrow| -> Result<ArrayRef, String> {
        Err(format!(
            "a column is {} in a file and {to} in the table",
            array.data_type()
        ))
    };
    let mut held = objects.memory.grant();
    let mut refused = None;
    let mut size = 0;
    for input in inputs {
        let mut position = 0u64;
        let read = table::for_each_batch(objects, &input.path, input.size, None, |batch| {
            let rows = batch.num_rows() as u64;
            let from = position;
            position += rows;
            let batch = conform(&(Arc::new(StructArray::from(batch)) as ArrayRef), &table, by, &differ)?;
            let mut columns = batch.as_struct().columns().to_vec();
            for inherited in &input.inherited {
                columns[inherited.column] = filled(&columns[inherited.column], inherited, from);
            }
            let options = RecordBatchOptions::new().with_row_count(Some(batch.len()));
            let batch =
                RecordBatch::try_new_with_options(schema.clone(), columns, &options).map_err(|e| e.to_string())?;
            let kept = kept(&batch)?;
            let live: BooleanArray = (0..batch.num_rows())
                .map(|row| {
                    let deleted = input.deleted.contains(from + row as u64);
                    Some(!deleted && kept.as_ref().is_none_or(|k| k.value(row)))
                })
                .collect();
            let batch = arrow_select::filter::filter_record_batch(&batch, &live).map_err(|e| e.to_string())?;
            writer.write_batch(&batch);
            if writer.in_progress_bytes() >= ROW_GROUP_BYTES {
                let group = writer.take_row_group();
                size += group.len();
                upload.write(group)?;
            }
            let holds = writer.in_progress_bytes() + writer.codec_bytes() + upload.pending();
            match holds.checked_sub(held.bytes()) {
                None => drop(held.split(held.bytes() - holds)),
                Some(more) => match held.try_grow_from(claim.as_deref_mut(), more) {
                    Ok(()) => {}
                    Err(Refused::NoRoom { need }) => {
                        refused = Some(need);
                        return Err(format!("no memory free for {need} bytes now"));
                    }
                    Err(Refused::TooLarge(e)) => return Err(e.to_string()),
                },
            }
            Ok(())
        });
        if let Some(need) = refused {
            return Err(Failed::NoRoom { need });
        }
        read?;
    }
    let rows = writer.rows();
    let (tail, metadata) = writer.finish();
    size += tail.len();
    upload.write(tail)?;
    upload.finish()?;
    Ok(Rewritten {
        size: size as u64,
        rows,
        metadata,
    })
}

/// `column`, a long, its nulls filled as `inherited` says for rows from position `from` of their file on.
fn filled(column: &ArrayRef, inherited: &Inherited, from: u64) -> ArrayRef {
    let longs = column.as_primitive::<Int64Type>();
    let values: Int64Array = (0..longs.len())
        .map(|row| match longs.is_valid(row) {
            true => Some(longs.value(row)),
            false if inherited.by_position => Some(inherited.base + (from + row as u64) as i64),
            false => Some(inherited.base),
        })
        .collect();
    Arc::new(values)
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt;

    use super::*;

    #[test]
    fn small_files_are_rewritten_by_partition_hourly_once_they_fill_the_target_and_daily_once_there_are_two() {
        let files = [
            // Small, filling the target of 100 between them, packed smallest first.
            ("a", 40, "a1"),
            ("a", 30, "a2"),
            ("a", 20, "a3"),
            ("a", 10, "a4"),
            // Not small.
            ("a", 75, "a5"),
            // Two small files short of the target.
            ("b", 10, "b1"),
            ("b", 20, "b2"),
            // A small file alone.
            ("c", 10, "c1"),
        ];
        assert_eq!(rewrites(files, 100, Chore::Hourly), [vec!["a4", "a3", "a2", "a1"]]);
        assert_eq!(
            rewrites(files, 100, Chore::Daily),
            [vec!["a4", "a3", "a2", "a1"], vec!["b1", "b2"]]
        );
        // A group closes before the file that would take it past the target, and a file left alone stays.
        let files = [("a", 60, "a1"), ("a", 60, "a2"), ("a", 60, "a3")];
        assert_eq!(rewrites(files, 100, Chore::Hourly), [vec!["a1", "a2"]]);
    }

    fn objects() -> Objects {
        Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: std::time::Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        }
    }

    fn put(objects: &Objects, name: &str, batch: &RecordBatch) -> Input {
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        let size = bytes.len() as u64;
        let path = Path::from(name);
        objects
            .runtime
            .block_on(objects.store.put(&path, bytes.into()))
            .unwrap();
        Input {
            path,
            size,
            deleted: RoaringTreemap::new(),
            inherited: Vec::new(),
        }
    }

    fn longs(name: &str) -> Field {
        Field::new(name, Arrow::Int64, true)
    }

    #[test]
    fn a_rewrite_keeps_live_rows_in_the_tables_columns_with_their_inherited_values() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id"), longs("added")]));
        let older = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![longs("v")])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let newer = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![4, 5, 6])),
                Arc::new(Int64Array::from(vec![Some(40), None, None])),
                Arc::new(Int64Array::from(vec![Some(7), Some(7), None])),
            ],
        )
        .unwrap();
        // The older file lacks the lineage columns, so every row inherits; its second row is deleted.
        let mut older = put(&objects, "t/a.parquet", &older);
        older.deleted.insert(1);
        older.inherited = vec![
            Inherited {
                column: 1,
                base: 100,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 3,
                by_position: false,
            },
        ];
        let mut newer = put(&objects, "t/b.parquet", &newer);
        newer.inherited = vec![
            Inherited {
                column: 1,
                base: 200,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 8,
                by_position: false,
            },
        ];
        let upload = Upload::new(
            objects.store.clone(),
            objects.runtime.clone(),
            objects.stall_after,
            1,
            Default::default(),
            "lake",
            "t/c.parquet",
        )
        .unwrap();
        let writer = FileWriter::of_table(schema.clone(), &crate::io::settings::Compression::Snappy.into(), &[]);
        // Equality deletes, say, drop v = 5.
        let kept = |batch: &RecordBatch| {
            let v = batch.column(0).as_primitive::<Int64Type>();
            Ok(Some(v.iter().map(|v| Some(v != Some(5))).collect()))
        };
        let inputs = [older, newer];
        let written = rewrite(
            &objects,
            &inputs,
            &schema,
            By::Name,
            kept,
            Output { writer, upload },
            None,
        )
        .unwrap();
        assert_eq!(written.rows, 4);
        let bytes = objects
            .runtime
            .block_on(async { objects.store.get(&Path::from("t/c.parquet")).await?.bytes().await })
            .unwrap();
        assert_eq!(written.size, bytes.len() as u64);
        let read: Vec<RecordBatch> = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let column = |i: usize| -> Vec<i64> {
            read.iter()
                .flat_map(|b| b.column(i).as_primitive::<Int64Type>().values().to_vec())
                .collect()
        };
        assert_eq!(column(0), [1, 3, 4, 6]);
        assert_eq!(column(1), [100, 102, 40, 202]);
        assert_eq!(column(2), [3, 3, 7, 8]);
    }

    #[test]
    fn a_column_whose_type_differs_from_the_tables_fails_the_rewrite() {
        let objects = objects();
        let file = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Int32, true)])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        let inputs = [put(&objects, "t/a.parquet", &file)];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let upload = Upload::new(
            objects.store.clone(),
            objects.runtime.clone(),
            objects.stall_after,
            1,
            Default::default(),
            "lake",
            "t/c.parquet",
        )
        .unwrap();
        let writer = FileWriter::of_table(schema.clone(), &crate::io::settings::Compression::Snappy.into(), &[]);
        let failed = rewrite(
            &objects,
            &inputs,
            &schema,
            By::Name,
            |_| Ok(None),
            Output { writer, upload },
            None,
        );
        assert_eq!(
            failed.err().unwrap(),
            Failed::Other("a column is Int32 in a file and Int64 in the table".into())
        );
    }
}
