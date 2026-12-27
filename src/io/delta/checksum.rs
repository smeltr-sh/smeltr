//! The version checksum files of a table's log
//! (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#version-checksum-file). Each has the totals of the
//! table's files at one version, so a reader can check what it reads from the log against them. The totals start from a
//! checkpoint, and each later commit's adds and removes change them.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use serde::Deserialize;
use serde_json::json;

use super::checkpoint;
use super::log::{Action, Log, Snapshot, commit_name};

/// The operations whose removes are all of files in the table, and whose adds are all of files that are not. Other
/// operations may add a file again to change its statistics, or remove one that is not in the table.
const COUNTED: [&str; 7] = [
    "WRITE",
    "STREAMING UPDATE",
    "DELETE",
    "UPDATE",
    "MERGE",
    "TRUNCATE",
    "OPTIMIZE",
];

/// The name under `_delta_log/` of the checksum file of `version`.
fn name(version: i64) -> String {
    format!("{version:020}.crc")
}

/// The totals that a checksum file has.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Totals {
    num_files: i64,
    table_size_bytes: i64,
}

/// What the checksum file of `table`'s version has.
#[derive(Clone, Debug)]
pub(crate) struct Checksum {
    pub(super) table: Snapshot,
    /// How many files the table has, and their total size.
    files: i64,
    bytes: i64,
}

impl Checksum {
    /// The newest checksum file from the version `checkpoint`, a checkpoint's, through `last`. When there is none, it
    /// writes the checkpoint's.
    pub(crate) fn newest(log: &Log, checkpoint: i64, last: i64) -> Result<Checksum, String> {
        let mut newest = None;
        log.list(Some(&format!("{checkpoint:020}")), |entry| {
            let version = (entry.name.strip_suffix(".crc")).and_then(|version| version.parse().ok());
            newest = version.filter(|&version| version <= last).or(newest);
            true
        })?;
        let Some(version) = newest else {
            return Checksum::count(log, checkpoint);
        };
        let (file, _held) = log.get(&name(version))?.ok_or("a checksum file is gone")?;
        let Totals {
            num_files: files,
            table_size_bytes: bytes,
        } = serde_json::from_slice(&file).map_err(|e| format!("the checksum file of version {version}: {e}"))?;
        let table = Snapshot::load_at(log, "", version)?.ok_or("the table is gone")?;
        Ok(Checksum { table, files, bytes })
    }

    /// Writes the checksum file of `version`, whose checkpoint is read for its files.
    fn count(log: &Log, version: i64) -> Result<Checksum, String> {
        let table = Snapshot::load_at(log, "", version)?.ok_or("the table is gone")?;
        let (mut files, mut bytes) = (0, 0);
        checkpoint::for_each_file_batch(log, &table, |batch| {
            let adds = batch.column_by_name("add").expect("a column of the checkpoint");
            let sizes = adds.as_struct().column_by_name("size").expect("a field of an add");
            // The number of rows in memory fits in an i64.
            files += (adds.len() - adds.null_count()) as i64;
            bytes += sizes.as_primitive::<Int64Type>().iter().flatten().sum::<i64>();
            Ok(())
        })?;
        let checksum = Checksum { table, files, bytes };
        checksum.write(log)?;
        Ok(checksum)
    }

    /// Writes this version's checksum file, unless the log has one already.
    fn write(&self, log: &Log) -> Result<(), String> {
        let mut checksum = json!({
            "tableSizeBytes": self.bytes,
            "numFiles": self.files,
            "numMetadata": 1,
            "numProtocol": 1,
            "metadata": self.table.metadata,
            "protocol": self.table.protocol,
        });
        if self.table.in_commit_timestamps() {
            checksum["inCommitTimestampOpt"] = json!(self.table.in_commit_timestamp);
        }
        log.create(&name(self.table.version), checksum.to_string().into_bytes())
            .map(drop)
    }

    /// Writes the checksum file of each version after this one, up to `last`, and becomes the last one it wrote. It
    /// stops at a commit that the log no longer has, or whose files cannot be counted.
    pub(crate) fn write_through(&mut self, log: &Log, last: i64) -> Result<(), String> {
        while self.table.version < last {
            let mut next = self.clone();
            if !next.read_next(log)? {
                break;
            }
            next.write(log)?;
            *self = next;
        }
        Ok(())
    }

    /// Reads the commit after this version. Returns false when the log no longer has it, or when its files cannot be
    /// counted.
    fn read_next(&mut self, log: &Log) -> Result<bool, String> {
        let (mut operation, mut changes_files, mut sized) = (None, false, true);
        let version = self.table.version + 1;
        let mut state = self.table.take_state();
        let found = log.lines(&commit_name(version), |text| {
            let action = Action::parse(text)?;
            match &action {
                Action::CommitInfo(info) => operation = info.operation.clone(),
                Action::File(file) => {
                    let sign = if file.add { 1 } else { -1 };
                    changes_files = true;
                    sized &= file.size.is_some();
                    self.files += sign;
                    self.bytes += sign * file.size.unwrap_or_default();
                }
                _ => {}
            }
            state.apply(action);
            Ok(())
        })?;
        self.table.set_state(version, state);
        let counted = sized && operation.is_some_and(|operation| COUNTED.contains(&operation.as_str()));
        Ok(found && (counted || !changes_files))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;
    use crate::io::delta::checkpoint::tests::{add, commit, create, load, metadata_json, protocol, remove, table};
    use crate::io::settings::Compression;

    /// Writes a checkpoint of `log`'s newest version, and its checksum file.
    fn counted(log: &Log) -> Checksum {
        let snapshot = load(log);
        checkpoint::write(log, &snapshot, Compression::Snappy).unwrap();
        Checksum::count(log, snapshot.version).unwrap()
    }

    fn written(log: &Log, version: i64) -> Option<Value> {
        let (bytes, _held) = log.get(&format!("{version:020}.crc")).unwrap()?;
        Some(serde_json::from_slice(&bytes).unwrap())
    }

    fn info(operation: &str) -> Value {
        json!({"commitInfo": {"operation": operation, "inCommitTimestamp": 7}})
    }

    fn sized_remove(path: &str) -> Value {
        let mut action = remove(path, 1);
        action["remove"]["size"] = json!(10);
        action["remove"]["extendedFileMetadata"] = json!(true);
        action
    }

    #[test]
    fn each_version_after_a_checkpoint_gets_the_totals_its_commit_leaves() {
        let (_, log) = table();
        create(&log, &[], &["a", "b"]);
        let mut checksum = counted(&log);
        let mut with_vector = add("a");
        with_vector["add"]["deletionVector"] = json!({"storageType": "u", "pathOrInlineDv": "x"});
        commit(&log, 1, &[info("WRITE"), add("c")]);
        commit(
            &log,
            2,
            &[info("DELETE"), sized_remove("a"), with_vector, sized_remove("b")],
        );
        let timestamps = metadata_json(&[("delta.enableInCommitTimestamps", "true")]);
        commit(&log, 3, &[info("anything"), json!({"metaData": timestamps})]);
        commit(&log, 4, &[info("WRITE"), add("d")]);

        checksum.write_through(&log, 3).unwrap();

        let expected = |files: i64, metadata: Value| {
            json!({
                "tableSizeBytes": files * 10,
                "numFiles": files,
                "numMetadata": 1,
                "numProtocol": 1,
                "metadata": metadata,
                "protocol": protocol()["protocol"],
            })
        };
        assert_eq!(written(&log, 0), Some(expected(2, metadata_json(&[]))));
        assert_eq!(written(&log, 1), Some(expected(3, metadata_json(&[]))));
        assert_eq!(written(&log, 2), Some(expected(2, metadata_json(&[]))));
        let mut last = expected(2, timestamps);
        last["inCommitTimestampOpt"] = json!(7);
        assert_eq!(written(&log, 3), Some(last));
        assert_eq!(written(&log, 4), None);
    }

    #[test]
    fn a_commit_whose_files_cannot_be_counted_gets_no_checksum_file() {
        let mut unflagged = sized_remove("a");
        unflagged["remove"]["extendedFileMetadata"] = json!(false);
        for (uncounted, why) in [
            (vec![add("b")], "no operation"),
            (vec![info("COMPUTE STATS"), add("a")], "a file added again"),
            (vec![info("DELETE"), remove("a", 1)], "a remove without a size"),
            (vec![info("DELETE"), unflagged], "a remove whose size may be a default"),
        ] {
            let (_, log) = table();
            create(&log, &[], &["a"]);
            let mut checksum = counted(&log);
            commit(&log, 1, &uncounted);
            commit(&log, 2, &[info("WRITE"), add("c")]);

            checksum.write_through(&log, 2).unwrap();

            assert_eq!(checksum.table.version, 0, "{why}");
            assert_eq!([written(&log, 1), written(&log, 2)], [None, None], "{why}");
        }
    }

    #[test]
    fn a_checksum_file_already_there_is_left() {
        let (_, log) = table();
        create(&log, &[], &["a"]);
        log.put("00000000000000000000.crc", b"{}".to_vec()).unwrap();

        counted(&log);

        assert_eq!(written(&log, 0), Some(json!({})));
    }
}
