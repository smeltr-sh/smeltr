//! The Delta source over a table in an S3 emulator, configured as an administrator's file has it, and the rows it
//! reads.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use smeltr::io::Source;
use smeltr::io::secrets::HeldSecrets;

use super::fake;

/// How long a test polls to show that no more rows come.
const QUIET: Duration = Duration::from_millis(500);

/// A source that reads `fields`, each a column of the table and its type, of the table `table` names by `location` or
/// `unityCatalog`, in the S3 at `s3`. It reads from the start position `start`, and looks for a commit each second.
pub fn open(s3: &str, table: Value, fields: &[(&str, &str)], start: &str) -> Box<dyn Source> {
    let fields: Vec<Value> = (fields.iter())
        .map(|(name, ty)| json!({"name": name, "type": ty}))
        .collect();
    let mut source = json!({"id": "s", "type": "delta", "region": "us-east-1", "endpoint": s3, "fields": fields,
                            "start": {"type": start}, "pollIntervalSecs": 1});
    if table.get("location").is_some() {
        source["accessKeyId"] = json!({"secret": "key-id", "version": 1});
        source["secretAccessKey"] = json!({"secret": "key", "version": 1});
    }
    let members = source.as_object_mut().expect("an object");
    members.extend(table.as_object().expect("an object").clone());
    let file = json!({"version": smeltr::config_file::CURRENT_VERSION, "sources": [source]});
    let system = smeltr::config_file::load_str(&file.to_string()).unwrap_or_else(|e| panic!("{e}: {file}"));
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("key-id".to_string(), 1, "test".to_string()),
        ("key".to_string(), 1, "test".to_string()),
        ("client-secret".to_string(), 1, "s3cr3t".to_string()),
    ]);
    smeltr::io::build_source(
        &system.topology.sources[0],
        &std::sync::Arc::new(smeltr::metrics::Metrics::new()),
        &std::sync::Arc::new(smeltr::metrics::Subjects::default()),
        &secrets,
        &smeltr::memory_bank::MemoryBank::new(1 << 30),
        &super::ledgers(),
    )
    .expect("opens")
}

/// The next rows `source` hands over, each committed: at least `rows` of them, and every one that comes soon after.
/// A row's values are in the order of `fields`, a `variant`'s left out as null. Panics when they have not come
/// `within`.
pub fn read(source: &mut dyn Source, fields: &[(&str, &str)], rows: usize, within: Duration) -> Vec<Vec<Value>> {
    let (deadline, mut quiet) = (Instant::now() + within, None);
    let mut read = Vec::new();
    let mut failed = None;
    while quiet.is_none_or(|until| Instant::now() < until) {
        assert!(
            Instant::now() < deadline,
            "{} of {rows} rows came within {within:?}; its last error: {failed:?}",
            read.len()
        );
        // The source tries again after an error, as when the table is not made yet.
        let batch = match fake::poll(source, 10_000, 8 << 20, Duration::from_millis(50)) {
            Ok(batch) => batch,
            Err(e) => {
                failed = Some(e.message);
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        let chunks = batch.records.iter().map(|r| std::sync::Arc::as_ptr(&r.chunk));
        assert!(
            chunks.collect::<std::collections::HashSet<_>>().len() <= 1,
            "a poll of one chunk"
        );
        for r in &batch.records {
            let row = r.row as usize;
            let cell = |(at, (_, ty)): (usize, &(&str, &str))| {
                let column = r.chunk.column(at);
                match *ty {
                    _ if !column.is_valid(row) => Value::Null,
                    "i64" => json!(column.i64().unwrap().values[row]),
                    "datetime" => json!(column.datetime().unwrap().values[row]),
                    "bool" => json!(column.bool().unwrap().values[row / 64] >> (row % 64) & 1 == 1),
                    "str" => json!(std::str::from_utf8(column.var().unwrap().get(row)).unwrap()),
                    _ => Value::Null,
                }
            };
            read.push(fields.iter().enumerate().map(cell).collect());
        }
        source.commit(&batch.ids).expect("committed");
        if read.len() >= rows {
            quiet.get_or_insert(Instant::now() + QUIET);
        }
    }
    read
}
