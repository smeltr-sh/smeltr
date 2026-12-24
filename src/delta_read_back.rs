//! A table read back by Delta's Rust implementation (`delta_kernel`), so the fuzzers check the tables smeltr writes
//! with a reader smeltr did not write: the table's schema, its live files and their rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::scan::state::ScanFile;
use delta_kernel::{Engine, Snapshot};
use object_store::ObjectStore;
use serde_json::Value;

/// A table as `delta_kernel` reads it.
#[derive(Debug)]
pub struct ReadBack {
    /// The schema, as the log holds one.
    pub schema: Value,
    /// Each live file's path, and the row count its statistics give.
    pub files: BTreeMap<String, Option<i64>>,
    pub rows: Vec<RecordBatch>,
}

/// Reads version `version` of the table at `root`, a URL whose path `store` has the table under.
pub fn read(store: Arc<dyn ObjectStore>, root: &str, version: i64) -> Result<ReadBack, String> {
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new_with_store(store));
    let snapshot = Snapshot::builder_for(root)
        .at_version(version as u64)
        .build(engine.as_ref())
        .map_err(|e| format!("snapshot: {e}"))?;
    let scan = (snapshot.clone().scan_builder().build()).map_err(|e| format!("scan: {e}"))?;
    let mut files: Vec<ScanFile> = Vec::new();
    for part in scan.scan_metadata(engine.as_ref()).map_err(|e| format!("files: {e}"))? {
        let part = part.map_err(|e| format!("files: {e}"))?;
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
        rows.push(batch);
    }
    Ok(ReadBack {
        schema: serde_json::to_value(snapshot.schema().as_ref()).map_err(|e| e.to_string())?,
        files: files
            .into_iter()
            .map(|f: ScanFile| (f.path, f.stats.map(|s| s.num_records as i64)))
            .collect(),
        rows,
    })
}

/// Whether `why` is `delta_kernel` refusing a partition value whose year is past the years its calendar has. The Delta
/// protocol sets no such limit.
pub fn far_year(why: &str) -> bool {
    let year = why
        .split_once("Failed to cast partition value `")
        .map(|(_, value)| value);
    year.is_some_and(|value| value.starts_with(['+', '-']) && value.find('-') != Some(5))
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};
    use serde_json::json;

    use super::*;

    /// The table of one column `t`, a time, that has one file, in the partition whose value of `t` is `value`.
    fn partitioned_by(value: &str) -> Result<ReadBack, String> {
        let schema = json!({"type": "struct", "fields": [
            {"name": "n", "type": "long", "nullable": true, "metadata": {}},
            {"name": "t", "type": "timestamp", "nullable": true, "metadata": {}}]});
        let commit = [
            json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
            json!({"metaData": {"id": "1", "format": {"provider": "parquet", "options": {}},
                                "schemaString": schema.to_string(), "partitionColumns": ["t"], "configuration": {}}}),
            json!({"remove": {"path": "x.parquet", "dataChange": true}}),
            json!({"add": {"path": "y.parquet", "partitionValues": {"t": value}, "size": 1, "modificationTime": 1,
                           "dataChange": true}}),
        ];
        let commit = commit.map(|action| action.to_string()).join("\n");
        let commit_0 = Path::from("t/_delta_log/00000000000000000000.json");
        let store = Arc::new(InMemory::new());
        let put = store.put(&commit_0, PutPayload::from(commit));
        futures_util::FutureExt::now_or_never(put)
            .expect("memory never waits")
            .map_err(|e| e.to_string())?;
        read(store, "s3://b/t/", 0)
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
