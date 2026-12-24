//! A table's distinct-value counts: one theta sketch per column, kept in the Puffin file of a snapshot's statistics
//! entry (https://iceberg.apache.org/spec/#table-statistics). A reader goes by the newest entry alone: the first it
//! finds from the current snapshot back through its ancestors.
//!
//! A listed entry is one still to be counted. Each snapshot the destination commits, a data commit's or a
//! compaction's, has an entry whose file unions the snapshot's rows with every file listed, whoever wrote it, and the
//! same commit removes the entries it read. So one entry is listed, however many workers commit, and nothing is kept
//! between commits. A snapshot has no entry when `countDistinctValues` is off or its file could not be written.
//!
//! A listed file that is missing or damaged can never be counted, so its entry is removed too, with a warning to
//! recompute. After any other failure to read a file, its entry stays listed for the next commit.
//!
//! The catalog removes an entry by its snapshot, whatever file it names by then. A query engine may set a recomputed
//! file on that snapshot after the destination read the table, so the commit then checks what it replaced.
//!
//! ```mermaid
//! flowchart LR
//!   listed[every listed entry's file] --> union
//!   files[the snapshot's files' sketches] --> union
//!   union --> puffin[a Puffin file for the new snapshot]
//!   puffin --> commit[set its entry and remove the ones read, with the snapshot]
//!   commit --> check{is the metadata the commit replaced the metadata read?}
//!   check -- no --> restore[set again each entry removed unread, for the next commit]
//! ```

use std::collections::{BTreeMap, HashMap};

use datasketches::theta::{CompactThetaSketch, ThetaUnionBuilder};
use serde_json::{Value, json};

use super::expiry::ancestors;
use super::metadata::{Snapshot, TableMetadata};
use super::puffin::{self, Blob, BlobMetadata};
use super::read::ReadFailure;
use crate::io::files::DataFile;
use crate::io::sketch::Sketch;

/// The blob type of a column's theta sketch
/// (https://iceberg.apache.org/puffin-spec/#apache-datasketches-theta-v1-blob-type).
const THETA: &str = "apache-datasketches-theta-v1";

/// The blob property that holds the sketch's estimate, which a reader takes without opening the sketch.
const NDV: &str = "ndv";

/// One of a table's statistics entries: the snapshot it is set on, and where its file is.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Entry {
    pub(crate) snapshot_id: i64,
    pub(crate) path: String,
}

impl Entry {
    fn of(entry: &Value) -> Option<Entry> {
        Some(Entry {
            snapshot_id: entry.get("snapshot-id")?.as_i64()?,
            path: entry.get("statistics-path")?.as_str()?.to_string(),
        })
    }
}

fn entries(metadata: &TableMetadata) -> impl Iterator<Item = &Value> {
    let entries = metadata.other.get("statistics").and_then(Value::as_array);
    entries.into_iter().flatten()
}

/// The entries of snapshot `from` and its ancestors, the newest first.
pub(crate) fn listed(metadata: &TableMetadata, from: Option<i64>) -> Vec<Entry> {
    let mut by_snapshot: HashMap<i64, Entry> = (entries(metadata).filter_map(Entry::of))
        .map(|entry| (entry.snapshot_id, entry))
        .collect();
    let by_id = metadata.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let line = from.into_iter().flat_map(|id| ancestors(&by_id, id));
    line.filter_map(|s| by_snapshot.remove(&s.snapshot_id)).collect()
}

/// Whether the table may hold rows at snapshot `from` that no listed file counts: a snapshot since the newest entry's
/// added rows, or none is listed and the table holds rows. Another engine that adds its rows to the newest file hides
/// rows a snapshot before its own left out.
pub(crate) fn uncounted_rows(metadata: &TableMetadata, from: Option<i64>) -> bool {
    let by_id = metadata.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    let says = |s: &Snapshot, key: &str, value: &str| s.summary.get(key).is_some_and(|v| v == value);
    let mut line = from.into_iter().flat_map(|id| ancestors(&by_id, id));
    match listed(metadata, from).first() {
        Some(newest) => line.take_while(|s| s.snapshot_id != newest.snapshot_id).any(|s| {
            !says(s, "operation", "replace") && !says(s, "operation", "delete") && !says(s, "added-records", "0")
        }),
        None => line.next().is_some_and(|s| !says(s, "total-records", "0")),
    }
}

/// The entries of `replaced`, the metadata a commit replaced, that the commit removed without reading: each on the
/// snapshot of an entry in `removed`, and naming another file.
pub(crate) fn unread<'a>(replaced: &'a TableMetadata, removed: &[Entry]) -> Vec<&'a Value> {
    entries(replaced)
        .filter(|entry| {
            Entry::of(entry).is_some_and(|now| {
                (removed.iter()).any(|entry| entry.snapshot_id == now.snapshot_id && entry.path != now.path)
            })
        })
        .collect()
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

/// The column `blob` counts and its sketch, when it is a theta sketch of a single column.
fn sketch_of(blob: &Blob) -> Result<Option<Sketch>, String> {
    match blob.metadata.fields[..] {
        [field_id] if blob.metadata.kind == THETA => {
            let theta = CompactThetaSketch::deserialize(&puffin::uncompressed(blob)?)
                .map_err(|e| format!("its sketch: {e}"))?;
            Ok(Some(Sketch { field_id, theta }))
        }
        _ => Ok(None),
    }
}

/// A snapshot's statistics file, before it is written.
pub(crate) struct Next {
    pub(crate) blobs: Vec<Blob>,
    /// The entries the snapshot's commit removes: those whose files the blobs were unioned from, and those whose files
    /// are lost.
    pub(crate) removed: Vec<Entry>,
    /// For each listed file that could not be read, why. One that may be read later stays listed, still to be counted.
    pub(crate) failures: Vec<ReadFailure>,
}

/// The blobs of the Puffin file `bytes`, each with its sketch if it is a theta sketch of a single column.
fn blobs_of(bytes: &[u8]) -> Result<Vec<(Option<Sketch>, Blob)>, String> {
    let blobs = puffin::read(bytes)?;
    blobs.into_iter().map(|blob| Ok((sketch_of(&blob)?, blob))).collect()
}

/// The statistics file of snapshot `snapshot_id`, whose parent is `parent`: for each column, the union of `sketches`,
/// the commit's own, and the column's sketch in each listed file `read` can read. Every other blob is kept as it is,
/// the newest where two describe the same columns.
pub(crate) fn next(
    metadata: &TableMetadata,
    parent: Option<i64>,
    mut read: impl FnMut(&str) -> Result<Vec<u8>, ReadFailure>,
    sketches: Vec<Sketch>,
    (snapshot_id, sequence_number): (i64, i64),
) -> Next {
    let (mut files, mut removed, mut failures) = (Vec::new(), Vec::new(), Vec::new());
    for entry in listed(metadata, parent) {
        let damaged = |why: String| ReadFailure::Lost(format!("{}: {why}", entry.path));
        match read(&entry.path).and_then(|bytes| blobs_of(&bytes).map_err(damaged)) {
            Ok(blobs) => {
                files.extend(blobs);
                removed.push(entry);
            }
            Err(failure) => {
                if matches!(failure, ReadFailure::Lost(_)) {
                    removed.push(entry);
                }
                failures.push(failure);
            }
        }
    }
    let mut columns: BTreeMap<i32, Vec<CompactThetaSketch>> = BTreeMap::new();
    let mut others: Vec<Blob> = Vec::new();
    for (sketch, blob) in files {
        let same =
            |other: &Blob| other.metadata.kind == blob.metadata.kind && other.metadata.fields == blob.metadata.fields;
        match sketch {
            Some(Sketch { field_id, theta }) => columns.entry(field_id).or_default().push(theta),
            None if others.iter().any(same) => {}
            None => others.push(blob),
        }
    }
    for Sketch { field_id, theta } in sketches {
        columns.entry(field_id).or_default().push(theta);
    }
    let mut blobs: Vec<Blob> = (columns.iter())
        .map(|(field_id, sketches)| {
            let theta = union(sketches);
            // An estimate is a count of values, far under 2^63, so the cast keeps it whole.
            let ndv = theta.estimate().round() as u64;
            Blob {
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
            }
        })
        .collect();
    blobs.extend(others);
    Next {
        blobs,
        removed,
        failures,
    }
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
    use std::collections::{BTreeSet, HashMap, HashSet};

    use super::*;
    use crate::io::files::Partition;
    use crate::io::sketch::new_sketch;
    use datasketches::hash::value::raw_bytes;

    fn sketch(field_id: i32, values: impl IntoIterator<Item = u64>) -> Sketch {
        let mut theta = new_sketch();
        (values.into_iter()).for_each(|v| theta.update(raw_bytes::from_slice(&v.to_le_bytes())));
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
            sort_order: None,
        }
    }

    fn ndv(blobs: &[Blob], field_id: i32) -> Option<&str> {
        let blob = blobs.iter().find(|b| b.metadata.fields == [field_id])?;
        blob.metadata.properties.get(NDV).map(String::as_str)
    }

    /// A table as its catalog and its store hold it: its snapshots, oldest first, each with its parent, the path of
    /// each snapshot's statistics file, and the files.
    #[derive(Default)]
    pub(super) struct Table {
        pub(super) snapshots: Vec<(i64, Option<i64>)>,
        pub(super) entries: BTreeMap<i64, String>,
        pub(super) files: HashMap<String, Vec<u8>>,
        /// The paths the store does not answer for.
        pub(super) unanswered: HashSet<String>,
    }

    impl Table {
        pub(super) fn current(&self) -> Option<i64> {
            self.snapshots.last().map(|(id, _)| *id)
        }

        pub(super) fn metadata(&self) -> TableMetadata {
            let snapshots: Vec<Value> = (self.snapshots.iter())
                .map(|(id, parent)| {
                    json!({"snapshot-id": id, "parent-snapshot-id": parent, "timestamp-ms": 0, "manifest-list": "l",
                        "summary": {"operation": "append"}})
                })
                .collect();
            let statistics: Vec<Value> = (self.entries.iter())
                .map(|(id, path)| json!({"snapshot-id": id, "statistics-path": path}))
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

        /// Adds snapshot `id` on the current one, without statistics, as another engine's commit may.
        pub(super) fn snapshot(&mut self, id: i64) {
            self.snapshots.push((id, self.current()));
        }

        /// The blobs of snapshot `id`'s statistics file.
        pub(super) fn blobs(&self, id: i64) -> Vec<Blob> {
            puffin::read(&self.files[&self.entries[&id]]).unwrap()
        }

        /// Sets the entry of snapshot `id` to a new file of `blobs`, as any writer may.
        pub(super) fn set(&mut self, id: i64, blobs: Vec<Blob>) -> String {
            let path = format!("s3://b/t/metadata/{}-{id}.stats", self.files.len());
            self.files.insert(path.clone(), puffin::write(blobs).bytes);
            self.entries.insert(id, path.clone());
            path
        }

        /// A data commit of `sketches` as snapshot `id` on the current one, with the statistics file `next` gives in
        /// the place of the entries it read.
        pub(super) fn commit(&mut self, id: i64, sketches: Vec<Sketch>) -> Next {
            self.commit_while(id, sketches, |_| {})
        }

        /// The same, made from the table as it was before `meanwhile`.
        pub(super) fn commit_while(
            &mut self,
            id: i64,
            sketches: Vec<Sketch>,
            meanwhile: impl FnOnce(&mut Table),
        ) -> Next {
            let read = |path: &str| match self.files.get(path) {
                _ if self.unanswered.contains(path) => Err(ReadFailure::Later(format!("{path}: no answer"))),
                Some(bytes) => Ok(bytes.clone()),
                None => Err(ReadFailure::Lost(format!("{path}: not found"))),
            };
            let next = next(&self.metadata(), self.current(), read, sketches, (id, id));
            meanwhile(self);
            let replaced = self.metadata();
            self.snapshot(id);
            self.set(id, next.blobs.clone());
            for entry in &next.removed {
                self.entries.remove(&entry.snapshot_id);
            }
            for entry in unread(&replaced, &next.removed) {
                let Entry { snapshot_id, path } = Entry::of(entry).unwrap();
                self.entries.insert(snapshot_id, path);
            }
            next
        }

        /// A statistics file of `sketches` alone, set on snapshot `id`: what another engine writes when it recomputes
        /// the statistics of a snapshot.
        pub(super) fn recompute(&mut self, id: i64, sketches: Vec<Sketch>) -> String {
            let unread = |_: &str| unreachable!("a table with no snapshot lists no file");
            let alone = next(&Table::default().metadata(), None, unread, sketches, (id, id));
            self.set(id, alone.blobs)
        }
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
        let mut table = Table::default();
        let first = table.commit(7, vec![sketch(1, 0..10), sketch(2, 0..5)]);
        assert_eq!(
            (ndv(&first.blobs, 1), ndv(&first.blobs, 2), first.removed.len()),
            (Some("10"), Some("5"), 0)
        );
        let second = table.commit(8, vec![sketch(1, 5..30)]);
        // Column 1 counts both commits; column 2, which this commit did not sketch, keeps its count.
        assert_eq!(
            (ndv(&second.blobs, 1), ndv(&second.blobs, 2), second.removed.len()),
            (Some("30"), Some("5"), 1)
        );
        assert!(second.blobs.iter().all(|b| b.metadata.snapshot_id == 8));
    }

    #[test]
    fn a_commit_takes_the_place_of_every_entry_it_reads() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 1000..1010)]);
        table.commit(2, vec![sketch(1, 1010..1020)]);
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&2]);
        // Another engine counts what the table held at snapshot 1, after a commit built on that snapshot's file.
        table.recompute(1, vec![sketch(1, 0..1010), sketch(9, 0..4)]);
        let after = table.commit(3, vec![sketch(1, 1020..1030)]);
        // It counts every column either file holds, one this destination does not sketch among them.
        assert_eq!(
            (ndv(&after.blobs, 1), ndv(&after.blobs, 9), after.removed.len()),
            (Some("1030"), Some("4"), 2)
        );
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&3]);
    }

    #[test]
    fn an_entry_set_since_the_table_was_read_is_unread() {
        let mut table = Table::default();
        table.snapshot(1);
        table.commit(2, vec![sketch(1, 0..10)]);
        let (mut one, mut other) = (String::new(), String::new());
        // Two entries are set while the commit is made: one in the place of the entry it read, and one beside it.
        table.commit_while(3, vec![sketch(1, 10..20)], |table| {
            one = table.recompute(2, vec![sketch(1, 0..50)]);
            other = table.recompute(1, vec![sketch(1, 50..60)]);
        });
        assert_eq!((&table.entries[&2], &table.entries[&1]), (&one, &other));
        assert_eq!(ndv(&table.commit(4, Vec::new()).blobs, 1), Some("60"));
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&4]);
    }

    #[test]
    fn a_snapshot_without_statistics_is_passed_over() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..10)]);
        table.snapshot(2);
        let next = table.commit(3, vec![sketch(1, 10..20)]);
        assert_eq!((ndv(&next.blobs, 1), next.removed.len()), (Some("20"), 1));
    }

    #[test]
    fn a_compressed_sketch_another_engine_wrote_is_unioned() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]);
        let mut blobs = table.blobs(7);
        blobs[0].bytes = zstd::encode_all(&blobs[0].bytes[..], 3).unwrap();
        blobs[0].metadata.compression_codec = Some("zstd".into());
        table.set(7, blobs);
        assert_eq!(ndv(&table.commit(8, vec![sketch(1, 10..15)]).blobs, 1), Some("15"));
    }

    #[test]
    fn the_newest_blob_of_each_other_kind_and_column_is_kept_as_it_is() {
        let mut table = Table::default();
        table.snapshot(6);
        table.commit(7, vec![sketch(1, 0..10)]);
        let mut blobs = table.blobs(7);
        let mut other = blobs[0].clone();
        other.metadata.kind = "another-kind".into();
        let mut older = other.clone();
        older.bytes = b"older".to_vec();
        let mut elsewhere = older.clone();
        elsewhere.metadata.fields = vec![2];
        blobs.push(other.clone());
        table.set(6, vec![older, elsewhere.clone()]);
        table.set(7, blobs);
        let next = table.commit(8, vec![sketch(1, 10..15)]);
        let kept: Vec<_> = (next.blobs[1..].iter())
            .map(|b| (&b.metadata.fields, &b.bytes))
            .collect();
        assert_eq!(
            kept,
            [
                (&other.metadata.fields, &other.bytes),
                (&elsewhere.metadata.fields, &elsewhere.bytes)
            ]
        );
    }

    #[test]
    fn a_file_the_store_does_not_answer_for_stays_listed_until_it_is_counted() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..10)]);
        let path = table.entries[&1].clone();
        table.unanswered.insert(path.clone());
        let next = table.commit(2, vec![sketch(1, 10..15)]);
        assert_eq!(ndv(&next.blobs, 1), Some("5"));
        assert!(
            matches!(&next.failures[..], [ReadFailure::Later(why)] if why.starts_with(&path)),
            "{:?}",
            next.failures
        );
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&1, &2]);

        table.unanswered.clear();
        let next = table.commit(3, vec![sketch(1, 15..20)]);
        assert_eq!((ndv(&next.blobs, 1), next.failures.len()), (Some("20"), 0));
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&3]);
    }

    #[test]
    fn a_missing_or_damaged_file_is_dropped_and_every_other_is_counted() {
        for damage in ["missing", "no Puffin file", "no sketch"] {
            let mut table = Table::default();
            table.commit(1, vec![sketch(1, 0..10)]);
            let path = table.entries[&1].clone();
            let mut blobs = table.blobs(1);
            blobs[0].bytes = b"no sketch".to_vec();
            match damage {
                "missing" => table.files.remove(&path),
                "no sketch" => table.files.insert(path.clone(), puffin::write(blobs).bytes),
                _ => table.files.insert(path.clone(), b"no Puffin file".to_vec()),
            };
            table.snapshot(2);
            table.recompute(2, vec![sketch(1, 0..15)]);
            let next = table.commit(3, vec![sketch(1, 15..20)]);
            assert_eq!(ndv(&next.blobs, 1), Some("20"), "{damage}");
            assert!(
                matches!(&next.failures[..], [ReadFailure::Lost(why)] if why.starts_with(&path)),
                "{damage}: {:?}",
                next.failures
            );
            assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&3], "{damage}");
        }
    }

    #[test]
    fn the_listed_files_are_those_of_the_snapshot_and_its_ancestors_newest_first() {
        let mut table = Table {
            snapshots: vec![(1, None), (2, Some(1)), (3, Some(2)), (4, Some(3)), (9, Some(1))],
            ..Table::default()
        };
        // 3 and 4 have no statistics; 9 is on no parent of 4.
        for id in [1, 2, 9] {
            table.entries.insert(id, format!("s3://b/t/{id}.stats"));
        }
        let metadata = table.metadata();
        let paths = |from: i64| -> Vec<String> {
            let listed = listed(&metadata, Some(from));
            listed.into_iter().map(|entry| entry.path).collect()
        };
        assert_eq!(paths(4), ["s3://b/t/2.stats", "s3://b/t/1.stats"]);
        assert_eq!(paths(9), ["s3://b/t/9.stats", "s3://b/t/1.stats"]);
        assert!(listed(&metadata, None).is_empty());
    }

    #[test]
    fn an_entry_names_each_blob_as_the_spec_does() {
        let mut table = Table::default();
        let blobs = table.commit(7, vec![sketch(3, 0..4)]).blobs;
        let written = puffin::write(blobs);
        let entry = entry(7, "s3://b/t/metadata/x.stats", &written);
        assert_eq!(
            entry,
            json!({
                "snapshot-id": 7,
                "statistics-path": "s3://b/t/metadata/x.stats",
                "file-size-in-bytes": written.bytes.len(),
                "file-footer-size-in-bytes": written.footer_bytes,
                "blob-metadata": [{"type": THETA, "snapshot-id": 7, "sequence-number": 7, "fields": [3],
                    "properties": {"ndv": "4"}}],
            })
        );
    }
    /// The rule the module keeps, checked over random orders of what happens to a table's statistics: after each data
    /// commit, the current snapshot's file covers the commit's rows and every file the commit read, and every file it
    /// did not read is still listed.
    mod fuzz {
        use super::*;
        use crate::fuzz::{self, Coverage, Rng};

        /// How many values of column 1 the file at `path` counts, exact while they are fewer than a sketch holds.
        fn counted(table: &Table, path: &str) -> usize {
            let blobs = puffin::read(&table.files[path]).unwrap();
            ndv(&blobs, 1).map_or(0, |n| n.parse().unwrap())
        }

        fn paths(table: &Table) -> Vec<String> {
            let listed = listed(&table.metadata(), table.current());
            listed.into_iter().map(|entry| entry.path).collect()
        }

        /// What each statistics file covers, and what each snapshot holds.
        #[derive(Default)]
        struct Truth {
            covers: HashMap<String, BTreeSet<u64>>,
            holds: BTreeMap<i64, BTreeSet<u64>>,
        }

        /// Another engine recomputes the statistics of one of the table's snapshots, once it has one.
        fn recompute(table: &mut Table, rng: &mut Rng, truth: &mut Truth, reached: &mut Vec<&'static str>) {
            if table.snapshots.is_empty() {
                return;
            }
            let (on, _) = table.snapshots[rng.below(table.snapshots.len())];
            let held = truth.holds[&on].clone();
            let path = table.recompute(on, vec![sketch(1, held.iter().copied())]);
            truth.covers.insert(path, held);
            reached.push(if Some(on) == table.current() {
                "the current snapshot recomputed"
            } else {
                "an older snapshot recomputed"
            });
        }

        /// Whether `uncounted_rows` says what the table's next commit must: that the listed files miss rows, as far as
        /// the newest entry's snapshot shows it.
        fn check_warning(table: &Table, truth: &Truth, reached: &mut Vec<&'static str>) -> Result<(), String> {
            let metadata = table.metadata();
            let warned = uncounted_rows(&metadata, table.current());
            let Some(current) = table.current() else {
                return if warned {
                    Err("an empty table is warned of".into())
                } else {
                    Ok(())
                };
            };
            let listed = listed(&metadata, Some(current));
            let held = &truth.holds[&current];
            let since_newest = listed
                .first()
                .is_none_or(|newest| truth.holds[&newest.snapshot_id] != *held);
            if warned != since_newest {
                return Err(format!(
                    "warned: {warned}, and rows since the newest entry: {since_newest}"
                ));
            }
            reached.push(if warned {
                "uncounted rows warned of"
            } else {
                "no uncounted rows"
            });
            Ok(())
        }

        fn check(seed: u64, reached: &mut Vec<&'static str>) -> Result<(), String> {
            let mut rng = Rng::seeded(seed);
            let mut table = Table::default();
            let mut truth = Truth::default();
            let mut value = 0..;
            for id in 1..=40 {
                let mut held = table
                    .current()
                    .map_or_else(BTreeSet::new, |id| truth.holds[&id].clone());
                let rows: BTreeSet<u64> = value.by_ref().take(1 + rng.below(20)).collect();
                match rng.below(6) {
                    // This destination's commit, from any worker: none keeps anything between commits. Another engine
                    // may recompute statistics after the table was read for it.
                    0..=2 => {
                        let mut read = paths(&table);
                        read.retain(|path| !table.unanswered.contains(path));
                        let mut expected = rows.clone();
                        read.iter()
                            .filter(|path| table.files.contains_key(*path))
                            .for_each(|path| expected.extend(&truth.covers[path]));
                        check_warning(&table, &truth, reached).map_err(|why| format!("before snapshot {id}: {why}"))?;
                        let mut unread = Vec::new();
                        let next = table.commit_while(id, vec![sketch(1, rows.iter().copied())], |table| {
                            if rng.chance(3) {
                                recompute(table, &mut rng, &mut truth, reached);
                            }
                            unread = paths(table);
                            unread.retain(|path| !read.contains(path));
                        });
                        if unread.iter().any(|path| !table.unanswered.contains(path)) {
                            reached.push("recomputed while a commit was made");
                        }
                        reached.extend(next.failures.iter().map(|failure| match failure {
                            ReadFailure::Lost(_) => "a missing file dropped",
                            ReadFailure::Later(_) => "a file without an answer kept",
                        }));
                        let own = table.entries[&id].clone();
                        let counts = counted(&table, &own);
                        if counts != expected.len() {
                            let should = expected.len();
                            return Err(format!("snapshot {id}'s file counts {counts} values, not {should}"));
                        }
                        let (now, left) = (paths(&table), [vec![own.clone()], unread].concat());
                        if now != left {
                            return Err(format!("after snapshot {id} {now:?} are listed, not {left:?}"));
                        }
                        reached.push(match next.removed.len() {
                            0 => "counts begun",
                            1 => "one file read",
                            _ => "several files read",
                        });
                        truth.covers.insert(own, expected);
                        held.extend(&rows);
                        truth.holds.insert(id, held);
                    }
                    // A listed file goes missing, or the store does not answer for it until the next such time.
                    3 if rng.chance(2) => {
                        if !table.unanswered.is_empty() {
                            reached.push("the store answers again");
                        }
                        table.unanswered.clear();
                        let Some(path) = paths(&table).into_iter().next() else {
                            continue;
                        };
                        if rng.chance(2) {
                            table.files.remove(&path);
                        } else {
                            table.unanswered.insert(path);
                        }
                    }
                    // Another engine's insert: its file is the newest one unioned with its own rows.
                    3 => {
                        let newest = paths(&table).first().map(|path| truth.covers[path].clone());
                        let mut covered = newest.unwrap_or_default();
                        covered.extend(&rows);
                        table.snapshot(id);
                        let path = table.recompute(id, vec![sketch(1, covered.iter().copied())]);
                        truth.covers.insert(path, covered);
                        held.extend(&rows);
                        truth.holds.insert(id, held);
                        reached.push("another engine's insert");
                    }
                    // Another engine's rows in a snapshot without statistics, which only recomputing counts.
                    4 => {
                        table.snapshot(id);
                        held.extend(&rows);
                        truth.holds.insert(id, held);
                        reached.push("a snapshot without statistics");
                    }
                    _ => recompute(&mut table, &mut rng, &mut truth, reached),
                }
                // Expiry removes the oldest snapshot and its entry, as a catalog does.
                if table.snapshots.len() > 2 && rng.chance(8) {
                    let (oldest, _) = table.snapshots.remove(0);
                    table.snapshots[0].1 = None;
                    table.entries.remove(&oldest);
                    reached.push("a snapshot expired");
                }
            }
            Ok(())
        }

        #[test]
        fn statistics_fuzz_a_commit_counts_every_file_it_removes() {
            let mut coverage = Coverage::new([
                "counts begun",
                "one file read",
                "several files read",
                "recomputed while a commit was made",
                "a missing file dropped",
                "a file without an answer kept",
                "the store answers again",
                "another engine's insert",
                "a snapshot without statistics",
                "the current snapshot recomputed",
                "an older snapshot recomputed",
                "a snapshot expired",
                "uncounted rows warned of",
                "no uncounted rows",
            ]);
            fuzz::run(0..200, |seed| {
                let mut reached = Vec::new();
                let result = check(seed, &mut reached);
                reached.into_iter().for_each(|name| coverage.reach(name));
                result
            });
            coverage.assert_complete();
        }
    }
}
