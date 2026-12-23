//! A table's distinct-value counts: one theta sketch per column, kept in the Puffin file of a snapshot's statistics
//! entry (https://iceberg.apache.org/spec/#table-statistics). A reader goes by the newest entry alone: the first it
//! finds from the current snapshot back through its ancestors.
//!
//! A listed entry is one still to be counted. Each snapshot the destination commits, a data commit's or a
//! compaction's, has an entry whose file unions the snapshot's rows with every file listed, whoever wrote it, and the
//! same commit removes the entries it read. So one entry is listed, however many workers commit, and nothing is kept
//! between commits. A snapshot has no entry when `countDistinctValues` is off or its file could not be written.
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

use super::metadata::TableMetadata;
use super::puffin::{self, Blob, BlobMetadata};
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
    let mut listed = Vec::new();
    let mut at = from;
    while let Some(snapshot) = at.and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id)) {
        listed.extend(by_snapshot.remove(&snapshot.snapshot_id));
        at = snapshot.parent_snapshot_id;
    }
    listed
}

/// The entries of `replaced`, the metadata a commit replaced, that the commit removed without reading: each on the
/// snapshot of an entry in `read`, and naming another file.
pub(crate) fn unread<'a>(replaced: &'a TableMetadata, read: &[Entry]) -> Vec<&'a Value> {
    entries(replaced)
        .filter(|entry| {
            Entry::of(entry).is_some_and(|now| {
                (read.iter()).any(|read| read.snapshot_id == now.snapshot_id && read.path != now.path)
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

/// A snapshot's statistics file, before it is written.
pub(crate) struct Next {
    pub(crate) blobs: Vec<Blob>,
    /// The entries whose files the blobs were unioned from, which the snapshot's commit removes. Empty means the
    /// table's counts begin with this commit.
    pub(crate) read: Vec<Entry>,
}

/// The statistics file of snapshot `snapshot_id`, whose parent is `parent`: for each column, the union of `sketches`,
/// the commit's own, and the column's sketch in each listed file, each read with `read`. Every other blob is kept as
/// it is, the newest where two describe the same columns.
pub(crate) fn next(
    metadata: &TableMetadata,
    parent: Option<i64>,
    mut read: impl FnMut(&str) -> Result<Vec<Blob>, String>,
    sketches: Vec<Sketch>,
    (snapshot_id, sequence_number): (i64, i64),
) -> Result<Next, String> {
    let listed = listed(metadata, parent);
    let files = (listed.iter())
        .map(|entry| read(&entry.path).map_err(|why| format!("{}: {why}", entry.path)))
        .collect::<Result<Vec<_>, String>>()?;
    let mut columns: BTreeMap<i32, Vec<CompactThetaSketch>> = BTreeMap::new();
    let mut others: Vec<Blob> = Vec::new();
    for blob in files.into_iter().flatten() {
        let same =
            |other: &Blob| other.metadata.kind == blob.metadata.kind && other.metadata.fields == blob.metadata.fields;
        match column(&blob) {
            Some(field_id) => columns.entry(field_id).or_default().push(sketch_of(&blob)?),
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
    Ok(Next { blobs, read: listed })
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
    use std::collections::{BTreeSet, HashMap};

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
        pub(super) fn commit(&mut self, id: i64, sketches: Vec<Sketch>) -> Result<Next, String> {
            self.commit_while(id, sketches, |_| {})
        }

        /// The same, made from the table as it was before `meanwhile`.
        pub(super) fn commit_while(
            &mut self,
            id: i64,
            sketches: Vec<Sketch>,
            meanwhile: impl FnOnce(&mut Table),
        ) -> Result<Next, String> {
            let read = |path: &str| puffin::read(&self.files[path]);
            let next = next(&self.metadata(), self.current(), read, sketches, (id, id))?;
            meanwhile(self);
            let replaced = self.metadata();
            self.snapshot(id);
            self.set(id, next.blobs.clone());
            for entry in &next.read {
                self.entries.remove(&entry.snapshot_id);
            }
            for entry in unread(&replaced, &next.read) {
                let Entry { snapshot_id, path } = Entry::of(entry).unwrap();
                self.entries.insert(snapshot_id, path);
            }
            Ok(next)
        }

        /// A statistics file of `sketches` alone, set on snapshot `id`: what another engine writes when it recomputes
        /// the statistics of a snapshot.
        pub(super) fn recompute(&mut self, id: i64, sketches: Vec<Sketch>) -> String {
            let unread = |_: &str| unreachable!("a table with no snapshot lists no file");
            let alone = next(&Table::default().metadata(), None, unread, sketches, (id, id)).unwrap();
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
        let first = table.commit(7, vec![sketch(1, 0..10), sketch(2, 0..5)]).unwrap();
        assert_eq!(
            (ndv(&first.blobs, 1), ndv(&first.blobs, 2), first.read.len()),
            (Some("10"), Some("5"), 0)
        );
        let second = table.commit(8, vec![sketch(1, 5..30)]).unwrap();
        // Column 1 counts both commits; column 2, which this commit did not sketch, keeps its count.
        assert_eq!(
            (ndv(&second.blobs, 1), ndv(&second.blobs, 2), second.read.len()),
            (Some("30"), Some("5"), 1)
        );
        assert!(second.blobs.iter().all(|b| b.metadata.snapshot_id == 8));
    }

    #[test]
    fn a_commit_takes_the_place_of_every_entry_it_reads() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 1000..1010)]).unwrap();
        table.commit(2, vec![sketch(1, 1010..1020)]).unwrap();
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&2]);
        // Another engine counts what the table held at snapshot 1, after a commit built on that snapshot's file.
        table.recompute(1, vec![sketch(1, 0..1010), sketch(9, 0..4)]);
        let after = table.commit(3, vec![sketch(1, 1020..1030)]).unwrap();
        // It counts every column either file holds, one this destination does not sketch among them.
        assert_eq!(
            (ndv(&after.blobs, 1), ndv(&after.blobs, 9), after.read.len()),
            (Some("1030"), Some("4"), 2)
        );
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&3]);
    }

    #[test]
    fn an_entry_set_since_the_table_was_read_is_unread() {
        let mut table = Table::default();
        table.snapshot(1);
        table.commit(2, vec![sketch(1, 0..10)]).unwrap();
        let (mut one, mut other) = (String::new(), String::new());
        // Two entries are set while the commit is made: one in the place of the entry it read, and one beside it.
        table
            .commit_while(3, vec![sketch(1, 10..20)], |table| {
                one = table.recompute(2, vec![sketch(1, 0..50)]);
                other = table.recompute(1, vec![sketch(1, 50..60)]);
            })
            .unwrap();
        assert_eq!((&table.entries[&2], &table.entries[&1]), (&one, &other));
        assert_eq!(ndv(&table.commit(4, Vec::new()).unwrap().blobs, 1), Some("60"));
        assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&4]);
    }

    #[test]
    fn a_snapshot_without_statistics_is_passed_over() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..10)]).unwrap();
        table.snapshot(2);
        let next = table.commit(3, vec![sketch(1, 10..20)]).unwrap();
        assert_eq!((ndv(&next.blobs, 1), next.read.len()), (Some("20"), 1));
    }

    #[test]
    fn a_compressed_sketch_another_engine_wrote_is_unioned() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
        let mut blobs = table.blobs(7);
        blobs[0].bytes = zstd::encode_all(&blobs[0].bytes[..], 3).unwrap();
        blobs[0].metadata.compression_codec = Some("zstd".into());
        table.set(7, blobs);
        assert_eq!(
            ndv(&table.commit(8, vec![sketch(1, 10..15)]).unwrap().blobs, 1),
            Some("15")
        );
    }

    #[test]
    fn the_newest_blob_of_each_other_kind_and_column_is_kept_as_it_is() {
        let mut table = Table::default();
        table.snapshot(6);
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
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
        let next = table.commit(8, vec![sketch(1, 10..15)]).unwrap();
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
    fn a_sketch_that_cannot_be_read_is_an_error_that_names_its_file() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
        let mut blobs = table.blobs(7);
        blobs[0].bytes = b"no sketch".to_vec();
        table.set(7, blobs);
        assert!(table.commit(8, vec![sketch(1, 10..15)]).is_err());
        let path = table.entries[&7].clone();
        table.files.insert(path.clone(), b"no file".to_vec());
        let why = table.commit(8, vec![sketch(1, 10..15)]).err().unwrap();
        assert!(why.starts_with(&path), "{why}");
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
        let blobs = table.commit(7, vec![sketch(3, 0..4)]).unwrap().blobs;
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
                        let read = paths(&table);
                        let mut expected = rows.clone();
                        read.iter().for_each(|path| expected.extend(&truth.covers[path]));
                        let mut unread = Vec::new();
                        let next = table.commit_while(id, vec![sketch(1, rows.iter().copied())], |table| {
                            if rng.chance(3) {
                                recompute(table, &mut rng, &mut truth, reached);
                            }
                            unread = paths(table);
                            unread.retain(|path| !read.contains(path));
                        })?;
                        if !unread.is_empty() {
                            reached.push("recomputed while a commit was made");
                        }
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
                        reached.push(match next.read.len() {
                            0 => "counts begun",
                            1 => "one file read",
                            _ => "several files read",
                        });
                        truth.covers.insert(own, expected);
                        held.extend(&rows);
                        truth.holds.insert(id, held);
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
                "another engine's insert",
                "a snapshot without statistics",
                "the current snapshot recomputed",
                "an older snapshot recomputed",
                "a snapshot expired",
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
