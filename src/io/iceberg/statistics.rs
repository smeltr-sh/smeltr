//! A table's distinct-value counts: one theta sketch per column, kept in the Puffin file of the newest snapshot's
//! statistics entry (https://iceberg.apache.org/spec/#table-statistics). Each data commit unions its files' sketches
//! with the counts the table holds and writes the result for its own snapshot, so the counts grow with what is
//! written and no reader goes back over the table.
//!
//! ```mermaid
//! flowchart LR
//!   files[the commit's files' sketches] --> union
//!   held[the newest statistics along the snapshot's parents] --> union
//!   union --> puffin[a Puffin file for the new snapshot] --> commit[set-statistics, with the snapshot]
//! ```

use std::collections::BTreeMap;

use datasketches::theta::{CompactThetaSketch, ThetaUnionBuilder};
use serde_json::{Value, json};

use super::metadata::TableMetadata;
use super::puffin::{self, Blob, BlobMetadata};
use crate::io::files::DataFile;
use crate::io::sketch::Sketch;

/// The blob type of a column's theta sketch
/// (https://iceberg.apache.org/puffin-spec/#apache-datasketches-theta-v1-blob-type).
const THETA: &str = "apache-datasketches-theta-v1";

/// The blob property that holds the sketch's estimate, which a reader takes without opening the sketch.
const NDV: &str = "ndv";

/// Where the statistics file of snapshot `snapshot_id` is, when the table has one for it.
pub(crate) fn path_of(metadata: &TableMetadata, snapshot_id: i64) -> Option<&str> {
    let entries = metadata.other.get("statistics")?.as_array()?;
    (entries.iter())
        .find(|e| e.get("snapshot-id").and_then(Value::as_i64) == Some(snapshot_id))?
        .get("statistics-path")?
        .as_str()
}

/// Where the newest statistics file is, from snapshot `from` back through its parents.
pub(crate) fn newest(metadata: &TableMetadata, from: Option<i64>) -> Option<&str> {
    let mut at = from;
    while let Some(id) = at {
        if let Some(path) = path_of(metadata, id) {
            return Some(path);
        }
        at = (metadata.snapshots.iter())
            .find(|s| s.snapshot_id == id)?
            .parent_snapshot_id;
    }
    None
}

/// One sketch per column of the sketches `files` carry.
pub(crate) fn of_files(files: &[DataFile]) -> Vec<Sketch> {
    let mut columns: BTreeMap<i32, Vec<&CompactThetaSketch>> = BTreeMap::new();
    for sketch in files.iter().flat_map(|f| &f.sketches) {
        columns.entry(sketch.field_id).or_default().push(&sketch.theta);
    }
    (columns.into_iter())
        .map(|(field_id, sketches)| Sketch {
            field_id,
            theta: union(sketches),
        })
        .collect()
}

fn union<'a>(sketches: impl IntoIterator<Item = &'a CompactThetaSketch>) -> CompactThetaSketch {
    let mut union = ThetaUnionBuilder::default()
        .build()
        .expect("the library's default size and seed");
    for sketch in sketches {
        union
            .update(sketch)
            .expect("sketches of the default seed, which `sketch_of` checks of a blob's");
    }
    union.to_sketch(true)
}

/// The column a theta blob counts, when `blob` is one of a single column.
fn column(blob: &Blob) -> Option<i32> {
    match blob.metadata.fields[..] {
        [field_id] if blob.metadata.kind == THETA => Some(field_id),
        _ => None,
    }
}

fn sketch_of(blob: &Blob) -> Result<CompactThetaSketch, String> {
    CompactThetaSketch::deserialize(&puffin::uncompressed(blob)?).map_err(|e| format!("its sketch: {e}"))
}

/// The blobs of the statistics of snapshot `snapshot_id`: each of `sketches` unioned with its column's sketch in each
/// file of `held`, then every other blob of the first of `held`, the counts the snapshot builds on, as it is.
pub(crate) fn merge(
    held: &[Vec<Blob>],
    sketches: Vec<Sketch>,
    snapshot_id: i64,
    sequence_number: i64,
) -> Result<Vec<Blob>, String> {
    let mut blobs = Vec::with_capacity(sketches.len());
    for Sketch { field_id, theta } in &sketches {
        let before = (held.iter().flatten())
            .filter(|blob| column(blob) == Some(*field_id))
            .map(sketch_of)
            .collect::<Result<Vec<_>, String>>()?;
        let theta = union(before.iter().chain([theta]));
        // An estimate is a count of values, far under 2^63, so the cast keeps it whole.
        let ndv = theta.estimate().round() as u64;
        blobs.push(Blob {
            metadata: BlobMetadata {
                kind: THETA.to_string(),
                fields: vec![*field_id],
                snapshot_id,
                sequence_number,
                offset: 0,
                length: 0,
                compression_codec: None,
                properties: BTreeMap::from([(NDV.to_string(), ndv.to_string())]),
            },
            bytes: theta.serialize(),
        });
    }
    let merged = |blob: &&Blob| column(blob).is_some_and(|id| sketches.iter().any(|s| s.field_id == id));
    blobs.extend(held.first().into_iter().flatten().filter(|blob| !merged(blob)).cloned());
    Ok(blobs)
}

/// The table's statistics entry for the Puffin `file`, written at `path`, of snapshot `snapshot_id`.
pub(crate) fn entry(snapshot_id: i64, path: &str, file: &puffin::File) -> Value {
    json!({
        "snapshot-id": snapshot_id,
        "statistics-path": path,
        "file-size-in-bytes": file.bytes.len(),
        "file-footer-size-in-bytes": file.footer_bytes,
        "blob-metadata": file.blobs.iter().map(|blob| json!({
            "type": blob.kind,
            "snapshot-id": blob.snapshot_id,
            "sequence-number": blob.sequence_number,
            "fields": blob.fields,
            "properties": blob.properties,
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::files::Partition;
    use crate::io::sketch::new_sketch;
    use datasketches::hash::value::raw_bytes;

    fn sketch(field_id: i32, values: std::ops::Range<u64>) -> Sketch {
        let mut theta = new_sketch();
        values.for_each(|v| theta.update(raw_bytes::from_slice(&v.to_le_bytes())));
        Sketch {
            field_id,
            theta: theta.compact(true),
        }
    }

    fn file(sketches: Vec<Sketch>) -> DataFile {
        DataFile {
            path: "f".into(),
            partition: Partition {
                table: None,
                part: 0,
                path: Vec::new(),
                values: Vec::new(),
            },
            size_bytes: 1,
            record_count: 1,
            metadata: None,
            sketches,
        }
    }

    fn ndv(blobs: &[Blob], field_id: i32) -> Option<&str> {
        let blob = blobs.iter().find(|b| b.metadata.fields == [field_id])?;
        blob.metadata.properties.get(NDV).map(String::as_str)
    }

    fn metadata(statistics: Value, parents: &[(i64, Option<i64>)]) -> TableMetadata {
        let snapshots: Vec<Value> = (parents.iter())
            .map(|(id, parent)| {
                json!({"snapshot-id": id, "parent-snapshot-id": parent, "timestamp-ms": 0, "manifest-list": "l",
                    "summary": {"operation": "append"}})
            })
            .collect();
        serde_json::from_value(json!({
            "format-version": 2, "table-uuid": "u", "location": "s3://b/t", "last-sequence-number": 0,
            "last-updated-ms": 0, "last-column-id": 1, "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "snapshots": snapshots, "statistics": statistics,
        }))
        .unwrap()
    }

    #[test]
    fn a_commits_files_count_each_value_once_per_column() {
        let files = [
            file(vec![sketch(1, 0..10), sketch(2, 0..3)]),
            file(vec![sketch(1, 5..20)]),
        ];
        let sketches = of_files(&files);
        let counts: Vec<(i32, f64)> = sketches.iter().map(|s| (s.field_id, s.theta.estimate())).collect();
        assert_eq!(counts, vec![(1, 20.0), (2, 3.0)]);
    }

    #[test]
    fn a_commit_adds_its_values_to_the_counts_the_table_holds() {
        let first = merge(&[], vec![sketch(1, 0..10), sketch(2, 0..5)], 7, 1).unwrap();
        assert_eq!((ndv(&first, 1), ndv(&first, 2)), (Some("10"), Some("5")));
        // The file is read back as a reader finds it.
        let held = puffin::read(&puffin::write(first).bytes).unwrap();
        let second = merge(&[held], vec![sketch(1, 5..30)], 8, 2).unwrap();
        // Column 1 counts both commits; column 2, which this commit did not sketch, keeps its blob.
        assert_eq!((ndv(&second, 1), ndv(&second, 2)), (Some("30"), Some("5")));
        let ids: Vec<i64> = second.iter().map(|b| b.metadata.snapshot_id).collect();
        assert_eq!(ids, vec![8, 7]);
    }

    #[test]
    fn counts_another_writer_put_on_the_parent_are_unioned_too() {
        let held = merge(&[], vec![sketch(1, 0..10)], 7, 1).unwrap();
        let missed = merge(&[], vec![sketch(1, 0..1000)], 7, 1).unwrap();
        let merged = merge(&[held, missed], vec![sketch(1, 1000..1010)], 8, 2).unwrap();
        assert_eq!(ndv(&merged, 1), Some("1010"));
        assert_eq!(merged.len(), 1);
    }

    #[test]
    fn a_compressed_sketch_another_engine_wrote_is_unioned() {
        let mut held = merge(&[], vec![sketch(1, 0..10)], 7, 1).unwrap();
        held[0].bytes = zstd::encode_all(&held[0].bytes[..], 3).unwrap();
        held[0].metadata.compression_codec = Some("zstd".into());
        let merged = merge(&[held], vec![sketch(1, 10..15)], 8, 2).unwrap();
        assert_eq!(ndv(&merged, 1), Some("15"));
    }

    #[test]
    fn a_sketch_that_cannot_be_read_is_an_error() {
        let mut held = merge(&[], vec![sketch(1, 0..10)], 7, 1).unwrap();
        held[0].bytes = b"no sketch".to_vec();
        assert!(merge(&[held], vec![sketch(1, 10..15)], 8, 2).is_err());
    }

    #[test]
    fn the_newest_statistics_are_the_nearest_ancestors() {
        let statistics = json!([
            {"snapshot-id": 1, "statistics-path": "s3://b/t/1.stats"},
            {"snapshot-id": 2, "statistics-path": "s3://b/t/2.stats"},
            {"snapshot-id": 9, "statistics-path": "s3://b/t/branch.stats"},
        ]);
        // 3 and 4 have no statistics; 9 is on no parent of 4.
        let table = metadata(
            statistics,
            &[(1, None), (2, Some(1)), (3, Some(2)), (4, Some(3)), (9, Some(1))],
        );
        assert_eq!(newest(&table, Some(4)), Some("s3://b/t/2.stats"));
        assert_eq!(newest(&table, Some(1)), Some("s3://b/t/1.stats"));
        assert_eq!(newest(&table, None), None);
        assert_eq!(newest(&metadata(json!([]), &[(1, None)]), Some(1)), None);
    }

    #[test]
    fn an_entry_names_each_blob_as_the_spec_does() {
        let written = puffin::write(merge(&[], vec![sketch(3, 0..4)], 7, 2).unwrap());
        let entry = entry(7, "s3://b/t/metadata/x.stats", &written);
        assert_eq!(
            entry,
            json!({
                "snapshot-id": 7,
                "statistics-path": "s3://b/t/metadata/x.stats",
                "file-size-in-bytes": written.bytes.len(),
                "file-footer-size-in-bytes": written.footer_bytes,
                "blob-metadata": [{"type": THETA, "snapshot-id": 7, "sequence-number": 2, "fields": [3],
                    "properties": {"ndv": "4"}}],
            })
        );
    }
}
