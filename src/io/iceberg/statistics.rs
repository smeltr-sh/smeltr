//! A table's distinct-value counts: one theta sketch per column, kept in the Puffin file of a snapshot's statistics
//! entry (https://iceberg.apache.org/spec/#table-statistics). A reader goes by the newest entry alone: the first it
//! finds from the current snapshot back through its ancestors. So each snapshot the destination commits, a data
//! commit's or a compaction's, has an entry whose file covers the rows the snapshot adds and every row a file with an
//! entry on an ancestor covers, whoever wrote that file and whenever its entry was set. A snapshot has no entry when
//! `countDistinctValues` is off or its file could not be written.
//!
//! Each file written here names, in its covered set, the files it covers, so a commit finds what is not yet covered
//! from the table's metadata alone and keeps nothing between commits.
//!
//! ```mermaid
//! flowchart LR
//!   entries[the entries on the snapshot's ancestors] --> base[the newest file that has a covered set]
//!   entries --> rest[each file that set does not name]
//!   files[the commit's files' sketches] --> union
//!   base --> union
//!   rest --> union
//!   union --> puffin[a Puffin file for the new snapshot, its covered set naming every entry's file]
//!   puffin --> commit[set-statistics, with the snapshot]
//! ```

use std::collections::{BTreeMap, HashSet};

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

/// The footer property that holds a file's covered set: the files it covers, each as the 16 hex digits of its path's
/// hash (`hashed`). It is stored, so neither its name nor the hash may change.
const COVERED: &str = "smeltr-covered";

/// The hash a covered set names the statistics file at `path` by.
fn hashed(path: &str) -> u64 {
    twox_hash::XxHash64::oneshot(0, path.as_bytes())
}

/// Where the statistics files of snapshot `from` and its ancestors are, the newest first.
pub(crate) fn listed(metadata: &TableMetadata, from: Option<i64>) -> Vec<&str> {
    let entries = metadata.other.get("statistics").and_then(Value::as_array);
    let path_of = |id: i64| {
        (entries?.iter())
            .find(|e| e.get("snapshot-id").and_then(Value::as_i64) == Some(id))?
            .get("statistics-path")?
            .as_str()
    };
    let mut paths = Vec::new();
    let mut at = from;
    while let Some(snapshot) = at.and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id)) {
        paths.extend(path_of(snapshot.snapshot_id));
        at = snapshot.parent_snapshot_id;
    }
    paths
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
    /// The file's footer properties: its covered set.
    pub(crate) properties: BTreeMap<String, String>,
    /// How many statistics files the blobs were unioned from. None means the table's counts begin with this commit.
    pub(crate) unioned: usize,
}

/// The statistics file of snapshot `snapshot_id`, whose parent is `parent`: for each column, the union of `sketches`,
/// the commit's own, and the column's sketch in each statistics file the newest covered set does not name, each
/// read with `read`. Every other blob of the newest file read is kept as it is.
pub(crate) fn next(
    metadata: &TableMetadata,
    parent: Option<i64>,
    mut read: impl FnMut(&str) -> Result<puffin::Contents, String>,
    sketches: Vec<Sketch>,
    (snapshot_id, sequence_number): (i64, i64),
) -> Result<Next, String> {
    let listed = listed(metadata, parent);
    // The newest file that has a covered set says which older files need no reading. Every file before it is read,
    // as nothing says what covers it.
    let mut covered: Option<HashSet<u64>> = None;
    let mut files = Vec::new();
    for path in &listed {
        if covered.as_ref().is_some_and(|covered| covered.contains(&hashed(path))) {
            continue;
        }
        let file = read(path).map_err(|why| format!("{path}: {why}"))?;
        if covered.is_none() {
            covered = file.properties.get(COVERED).map(|set| {
                (set.as_bytes().chunks(16))
                    .filter_map(|digits| u64::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok())
                    .collect()
            });
        }
        files.push(file.blobs);
    }
    let mut columns: BTreeMap<i32, Vec<CompactThetaSketch>> = BTreeMap::new();
    for blob in files.iter().flatten() {
        if let Some(field_id) = column(blob) {
            columns.entry(field_id).or_default().push(sketch_of(blob)?);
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
    let newest = files.first().into_iter().flatten();
    blobs.extend(newest.filter(|blob| column(blob).is_none()).cloned());
    let covered: String = listed.iter().map(|path| format!("{:016x}", hashed(path))).collect();
    Ok(Next {
        blobs,
        properties: BTreeMap::from([(COVERED.to_string(), covered)]),
        unioned: files.len(),
    })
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
    /// each snapshot's statistics file, and the files. `reads` counts the statistics files read.
    #[derive(Default)]
    pub(super) struct Table {
        pub(super) snapshots: Vec<(i64, Option<i64>)>,
        pub(super) entries: BTreeMap<i64, String>,
        pub(super) files: HashMap<String, Vec<u8>>,
        pub(super) reads: usize,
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
            puffin::read(&self.files[&self.entries[&id]]).unwrap().blobs
        }

        /// Sets the entry of snapshot `id` to a new file of `blobs` with `properties`, as any writer may.
        pub(super) fn set(&mut self, id: i64, blobs: Vec<Blob>, properties: BTreeMap<String, String>) -> String {
            let path = format!("s3://b/t/metadata/{}-{id}.stats", self.files.len());
            self.files.insert(path.clone(), puffin::write(blobs, properties).bytes);
            self.entries.insert(id, path.clone());
            path
        }

        /// A data commit of `sketches` as snapshot `id` on the current one, with the statistics file `next` gives.
        pub(super) fn commit(&mut self, id: i64, sketches: Vec<Sketch>) -> Result<Next, String> {
            let (metadata, parent) = (self.metadata(), self.current());
            let (files, mut reads) = (&self.files, 0);
            let read = |path: &str| {
                reads += 1;
                puffin::read(&files[path])
            };
            let next = next(&metadata, parent, read, sketches, (id, id))?;
            self.reads += reads;
            self.snapshot(id);
            self.set(id, next.blobs.clone(), next.properties.clone());
            Ok(next)
        }

        /// A statistics file of `sketches` alone, with no covered set, set on snapshot `id`: what another engine
        /// writes when it recomputes the statistics of a snapshot.
        pub(super) fn recompute(&mut self, id: i64, sketches: Vec<Sketch>) -> String {
            let unread = |_: &str| unreachable!("a table with no snapshot lists no file");
            let alone = next(&Table::default().metadata(), None, unread, sketches, (id, id)).unwrap();
            self.set(id, alone.blobs, BTreeMap::new())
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
            (ndv(&first.blobs, 1), ndv(&first.blobs, 2), first.unioned),
            (Some("10"), Some("5"), 0)
        );
        let second = table.commit(8, vec![sketch(1, 5..30)]).unwrap();
        // Column 1 counts both commits; column 2, which this commit did not sketch, keeps its count.
        assert_eq!(
            (ndv(&second.blobs, 1), ndv(&second.blobs, 2), second.unioned),
            (Some("30"), Some("5"), 1)
        );
        assert!(second.blobs.iter().all(|b| b.metadata.snapshot_id == 8));
    }

    #[test]
    fn statistics_recomputed_on_an_older_snapshot_are_unioned_once() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 1000..1010)]).unwrap();
        table.commit(2, vec![sketch(1, 1010..1020)]).unwrap();
        table.commit(3, vec![sketch(1, 1020..1030)]).unwrap();
        // Another engine counts what the table held at snapshot 1, after two commits built on that snapshot's file.
        table.recompute(1, vec![sketch(1, 0..1010), sketch(9, 0..4)]);
        let after = table.commit(4, vec![sketch(1, 1030..1040)]).unwrap();
        // The commit reads its parent's file and the recomputed one, which no covered set names. It counts every
        // column either holds, one this destination does not sketch among them.
        assert_eq!(
            (ndv(&after.blobs, 1), ndv(&after.blobs, 9), after.unioned),
            (Some("1040"), Some("4"), 2)
        );
        table.reads = 0;
        let later = table.commit(5, vec![sketch(1, 1040..1050)]).unwrap();
        assert_eq!((ndv(&later.blobs, 1), later.unioned, table.reads), (Some("1050"), 1, 1));
        // Recomputed again, the snapshot's entry names a new file, which is read in its turn.
        table.recompute(1, vec![sketch(1, 0..2000)]);
        assert_eq!(ndv(&table.commit(6, Vec::new()).unwrap().blobs, 1), Some("2000"));
    }

    #[test]
    fn a_newest_file_without_a_covered_set_is_read_with_the_one_behind_it() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..10)]).unwrap();
        // Another engine's commit: a snapshot whose file counts only its own rows and names nothing.
        table.snapshot(2);
        table.recompute(2, vec![sketch(1, 10..15)]);
        let next = table.commit(3, vec![sketch(1, 15..20)]).unwrap();
        assert_eq!((ndv(&next.blobs, 1), next.unioned), (Some("20"), 2));
    }

    #[test]
    fn a_snapshot_without_statistics_is_passed_over() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..10)]).unwrap();
        table.snapshot(2);
        let next = table.commit(3, vec![sketch(1, 10..20)]).unwrap();
        assert_eq!((ndv(&next.blobs, 1), next.unioned), (Some("20"), 1));
    }

    #[test]
    fn a_compressed_sketch_another_engine_wrote_is_unioned() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
        let mut blobs = table.blobs(7);
        blobs[0].bytes = zstd::encode_all(&blobs[0].bytes[..], 3).unwrap();
        blobs[0].metadata.compression_codec = Some("zstd".into());
        table.set(7, blobs, BTreeMap::new());
        assert_eq!(
            ndv(&table.commit(8, vec![sketch(1, 10..15)]).unwrap().blobs, 1),
            Some("15")
        );
    }

    #[test]
    fn a_blob_of_another_kind_in_the_newest_file_is_kept_as_it_is() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
        let mut blobs = table.blobs(7);
        let mut other = blobs[0].clone();
        other.metadata.kind = "deletion-vector-v1".into();
        blobs.push(other.clone());
        table.set(7, blobs, BTreeMap::new());
        let next = table.commit(8, vec![sketch(1, 10..15)]).unwrap();
        assert_eq!(next.blobs.len(), 2);
        assert_eq!(
            (&next.blobs[1].metadata.kind, &next.blobs[1].bytes),
            (&other.metadata.kind, &other.bytes)
        );
    }

    #[test]
    fn a_sketch_that_cannot_be_read_is_an_error_that_names_its_file() {
        let mut table = Table::default();
        table.commit(7, vec![sketch(1, 0..10)]).unwrap();
        let mut blobs = table.blobs(7);
        blobs[0].bytes = b"no sketch".to_vec();
        table.set(7, blobs, BTreeMap::new());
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
        assert_eq!(listed(&metadata, Some(4)), ["s3://b/t/2.stats", "s3://b/t/1.stats"]);
        assert_eq!(listed(&metadata, Some(9)), ["s3://b/t/9.stats", "s3://b/t/1.stats"]);
        assert!(listed(&metadata, None).is_empty());
    }

    #[test]
    fn a_covered_set_names_each_listed_file_by_a_hash_that_is_stored() {
        let mut table = Table::default();
        table.commit(1, vec![sketch(1, 0..1)]).unwrap();
        let second = table.commit(2, vec![sketch(1, 1..2)]).unwrap();
        assert_eq!(
            second.properties[COVERED],
            format!("{:016x}", hashed(&table.entries[&1]))
        );
        // The hash is in files other releases read, so it must stay what it is.
        assert_eq!(hashed("s3://b/t/metadata/x.stats"), 0x5e13_71d8_93a4_b931);
    }

    #[test]
    fn an_entry_names_each_blob_as_the_spec_does() {
        let mut table = Table::default();
        let blobs = table.commit(7, vec![sketch(3, 0..4)]).unwrap().blobs;
        let written = puffin::write(blobs, BTreeMap::new());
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

    /// The rule the module keeps, checked over random orders of what happens to a table's statistics: after each
    /// data commit, the newest file covers the commit's rows and every row a listed file covers.
    mod fuzz {
        use super::*;
        use crate::fuzz::{self, Coverage, Rng};

        /// The values of column 1 that the newest listed file counts, exact while they are fewer than a sketch holds.
        fn counted(table: &Table) -> usize {
            let metadata = table.metadata();
            let Some(newest) = listed(&metadata, table.current()).first().copied() else {
                return 0;
            };
            let blobs = puffin::read(&table.files[newest]).unwrap().blobs;
            ndv(&blobs, 1).map_or(0, |n| n.parse().unwrap())
        }

        fn check(seed: u64, reached: &mut Vec<&'static str>) -> Result<(), String> {
            let mut rng = Rng::seeded(seed);
            let mut table = Table::default();
            // What each statistics file covers, and what each snapshot holds.
            let mut covers: HashMap<String, BTreeSet<u64>> = HashMap::new();
            let mut holds: BTreeMap<i64, BTreeSet<u64>> = BTreeMap::new();
            let mut value = 0..;
            for id in 1..=40 {
                let parent = table.current();
                let held = parent.map(|p| holds[&p].clone()).unwrap_or_default();
                let rows: BTreeSet<u64> = value.by_ref().take(1 + rng.below(20)).collect();
                let listed_now = |table: &Table| -> Vec<String> {
                    let metadata = table.metadata();
                    (listed(&metadata, table.current()).iter())
                        .map(|p| p.to_string())
                        .collect()
                };
                match rng.below(6) {
                    // This destination's data commit, from any worker: none keeps anything between commits.
                    0..=2 => {
                        let mut expected = rows.clone();
                        for path in listed_now(&table) {
                            expected.extend(&covers[&path]);
                        }
                        table.reads = 0;
                        let next = table.commit(id, vec![sketch(1, rows.iter().copied())])?;
                        covers.insert(table.entries[&id].clone(), expected.clone());
                        if counted(&table) != expected.len() {
                            return Err(format!(
                                "snapshot {id}'s file counts {} values, and the listed files and its rows hold {}",
                                counted(&table),
                                expected.len()
                            ));
                        }
                        if table.reads != next.unioned {
                            return Err(format!("{} files read, {} unioned", table.reads, next.unioned));
                        }
                        reached.push(match next.unioned {
                            0 => "counts begun",
                            1 => "one file read",
                            _ => "several files read",
                        });
                        holds.insert(id, held.union(&rows).copied().collect());
                    }
                    // Another engine's insert: its file is its parent's newest unioned with its own rows.
                    3 => {
                        let before = listed_now(&table)
                            .first()
                            .map(|p| covers[p].clone())
                            .unwrap_or_default();
                        let covered: BTreeSet<u64> = before.union(&rows).copied().collect();
                        table.snapshot(id);
                        let path = table.recompute(id, vec![sketch(1, covered.iter().copied())]);
                        covers.insert(path, covered);
                        holds.insert(id, held.union(&rows).copied().collect());
                        reached.push("another engine's insert");
                    }
                    // Another engine's rows in a snapshot without statistics, which only recomputing counts.
                    4 => {
                        table.snapshot(id);
                        holds.insert(id, held.union(&rows).copied().collect());
                        reached.push("a snapshot without statistics");
                    }
                    // Another engine recomputes the statistics of a snapshot, the current one or an older.
                    _ => {
                        let ids: Vec<i64> = table.snapshots.iter().map(|(id, _)| *id).collect();
                        let Some(on) = rng.index(ids.len()).map(|at| ids[at]) else {
                            continue;
                        };
                        let path = table.recompute(on, vec![sketch(1, holds[&on].iter().copied())]);
                        covers.insert(path, holds[&on].clone());
                        reached.push(if Some(on) == table.current() {
                            "the current snapshot recomputed"
                        } else {
                            "an older snapshot recomputed"
                        });
                    }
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
        fn statistics_fuzz_the_newest_file_covers_what_every_listed_file_covers() {
            let mut coverage = Coverage::new([
                "counts begun",
                "one file read",
                "several files read",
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
