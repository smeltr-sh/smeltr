//! A table read back by Delta's Rust implementation (`delta_kernel`), so the fuzzers check the tables smeltr writes
//! with a reader smeltr did not write: the table's schema, its live files and their rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::json::WriterBuilder;
use delta_kernel::arrow::json::writer::LineDelimited;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::expressions::ColumnName;
use delta_kernel::object_store::memory::InMemory;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{ObjectStoreExt, PutPayload};
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::scan::StatsOptions;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::{Engine, Snapshot};
use futures_util::FutureExt;
use serde_json::{Map, Value};
use tokio_util::bytes::Bytes;

/// A table as `delta_kernel` reads it.
#[derive(Debug)]
pub(crate) struct ReadBack {
    /// The schema, as the log holds one.
    pub(crate) schema: Value,
    /// Each live file's path, and the row count its statistics give.
    pub(crate) files: BTreeMap<String, Option<i64>>,
    /// Whether it read a checkpoint's typed statistics where the checkpoint holds them. It reads none of a table that
    /// indexes no column (https://github.com/delta-io/delta-kernel-rs/issues/4630).
    pub(crate) typed_statistics: bool,
    /// Each row as its columns' JSON.
    pub(crate) rows: Vec<Map<String, Value>>,
}

/// Reads version `version` of the table at `root`, a URL, from a bucket that holds `objects`, by their keys.
pub(crate) fn read(objects: &BTreeMap<String, Bytes>, root: &str, version: i64) -> Result<ReadBack, String> {
    let store = InMemory::new();
    for (key, bytes) in objects {
        let put = store
            .put(
                &Path::parse(key).map_err(|e| e.to_string())?,
                PutPayload::from(bytes.clone()),
            )
            .now_or_never();
        put.expect("memory never waits").map_err(|e| e.to_string())?;
    }
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new_with_store(Arc::new(store)));
    let version = u64::try_from(version).map_err(|e| e.to_string())?;
    let snapshot = Snapshot::builder_for(root)
        .at_version(version)
        .build(engine.as_ref())
        .map_err(|e| format!("snapshot: {e}"))?;
    // Asked for JSON statistics alone, it reads none from a checkpoint that holds them only typed.
    let scan =
        (snapshot.clone().scan_builder().with_stats(StatsOptions::all()).build()).map_err(|e| format!("scan: {e}"))?;
    let mut files: Vec<ScanFile> = Vec::new();
    let mut typed_statistics = false;
    for part in scan.scan_metadata(engine.as_ref()).map_err(|e| format!("files: {e}"))? {
        let part = part.map_err(|e| format!("files: {e}"))?;
        typed_statistics |= (part.scan_files.data()).has_field(&ColumnName::new(["stats_parsed"]));
        files = part
            .visit_scan_files(files, |files, file| files.push(file))
            .map_err(|e| format!("files: {e}"))?;
    }
    let mut rows = Vec::new();
    for part in scan.execute(engine).map_err(|e| format!("rows: {e}"))? {
        let batch = part
            .map_err(|e| format!("rows: {e}"))?
            .try_into_record_batch()
            .map_err(|e| format!("rows: {e}"))?;
        rows.extend(to_json(&batch)?);
    }
    Ok(ReadBack {
        schema: serde_json::to_value(snapshot.schema().as_ref()).map_err(|e| e.to_string())?,
        files: files
            .into_iter()
            // A file's row count is never near the i64 limit, so the cast is exact.
            .map(|f: ScanFile| (f.path, f.stats.map(|s| s.num_records as i64)))
            .collect(),
        typed_statistics,
        rows,
    })
}

/// The rows of the Parquet file `bytes`, each as its columns' JSON.
pub(crate) fn file_rows(bytes: Bytes) -> Result<Vec<Map<String, Value>>, String> {
    let batches = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .and_then(|b| b.build())
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in batches {
        rows.extend(to_json(&batch.map_err(|e| e.to_string())?)?);
    }
    Ok(rows)
}

fn to_json(batch: &RecordBatch) -> Result<Vec<Map<String, Value>>, String> {
    let options = WriterBuilder::new().with_explicit_nulls(true);
    let mut writer = options.build::<_, LineDelimited>(Vec::new());
    writer.write(batch).map_err(|e| format!("rows: {e}"))?;
    writer.finish().map_err(|e| format!("rows: {e}"))?;
    (writer
        .into_inner()
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty()))
    .map(|line| serde_json::from_slice(line).map_err(|e| format!("rows: {e}")))
    .collect()
}

/// What `delta_kernel` says when it refuses a table the Delta protocol does not allow.
const NOT_ALLOWED: [&str; 10] = [
    "Unsupported minimum reader version 4",
    "Reader features should be present in writer features",
    "Writer features must be Writer-only or also listed in reader features",
    "Reader features must contain only ReaderWriter features that are also listed in writer features",
    "does not have the required 'timestampNtz' feature",
    "lacks the delta.columnMapping.physicalName annotation",
    "not found in schema",
    "field is not nullable",
    "Found unmasked nulls for non-nullable",
    "Found duplicate column(s)",
];

/// Whether `why` is `delta_kernel` refusing a table the Delta protocol does not allow.
pub(crate) fn not_allowed(why: &str) -> bool {
    NOT_ALLOWED.iter().any(|said| why.contains(said))
}

/// Whether `why` is `delta_kernel` refusing a partition value whose year is past the years its calendar has. The Delta
/// protocol sets no such limit.
pub(crate) fn far_year(why: &str) -> bool {
    let value = why.split_once("Failed to cast partition value `").map(|(_, v)| v);
    let year = value.and_then(|v| v.get(..v.get(1..)?.find('-')? + 1)?.parse::<i32>().ok());
    year.is_some_and(|year| !(-262_143..=262_142).contains(&year))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// The table of a long `n` and a time `t` that has one file, in the partition whose value of `t` is `value`.
    fn partitioned_by(value: &str) -> Result<ReadBack, String> {
        let schema = json!({"type": "struct", "fields": [
            {"name": "n", "type": "long", "nullable": true, "metadata": {}},
            {"name": "t", "type": "timestamp", "nullable": true, "metadata": {}}]});
        let commit = [
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({"metaData": {"id": "1", "format": {"provider": "parquet", "options": {}},
                                "schemaString": schema.to_string(), "partitionColumns": ["t"], "configuration": {}}}),
            json!({"add": {"path": "y.parquet", "partitionValues": {"t": value}, "size": 1, "modificationTime": 1,
                           "dataChange": true}}),
        ];
        let commit = commit.map(|action| action.to_string()).join("\n");
        let commit_0 = "t/_delta_log/00000000000000000000.json".to_string();
        read(&BTreeMap::from([(commit_0, commit.into())]), "s3://b/t/", 0)
    }

    #[test]
    fn a_partition_value_of_a_far_year_is_still_refused_by_delta_kernel() {
        let refused = |value| partitioned_by(value).err().unwrap();
        assert!(far_year(&refused("+294247-01-10T04:00:54.775807Z")));
        assert!(far_year(&refused("-290308-12-21T19:59:05.224192Z")));
        assert!(!far_year(&refused("soon")));
        // Its file is missing, which only a table it takes gets to.
        assert!(!far_year(&refused("2026-01-10T04:00:54.775807Z")));
    }
}
