//! A source of a table in an S3 emulator, configured as an administrator's file has it, and the rows it
//! reads.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use smeltr::io::Source;
use smeltr::io::secrets::HeldSecrets;

use super::fake;

/// How long a source may take to open: until the table is made.
const OPEN_WITHIN: Duration = Duration::from_secs(60);

/// How long a test polls to show that no more rows come.
const QUIET: Duration = Duration::from_millis(500);

/// A Delta table in the S3 at `s3`, which `table` names by `location` or `unityCatalog`, as a source's file names it.
pub fn delta(s3: &str, table: Value) -> Value {
    let source = match table.get("location") {
        Some(_) => with_keys(s3, table),
        None => extended(json!({"region": "us-east-1", "endpoint": s3}), table),
    };
    extended(json!({"type": "delta"}), source)
}

/// `source`, reaching its storage at `s3` with the emulator's keys.
pub fn with_keys(s3: &str, source: Value) -> Value {
    let keys = json!({"region": "us-east-1", "endpoint": s3, "accessKeyId": {"secret": "key-id", "version": 1},
                      "secretAccessKey": {"secret": "key", "version": 1}});
    extended(keys, source)
}

fn extended(mut source: Value, more: Value) -> Value {
    let members = source.as_object_mut().expect("an object");
    members.extend(more.as_object().expect("an object").clone());
    source
}

/// A source that reads `fields`, each a column of the table and its type, of `table`, from the start position `start`,
/// and looks for a commit each second. `client_secret` signs it in to a catalog. It is opened again until its catalog
/// holds the table, as a worker does.
pub fn open(table: Value, fields: &[(&str, &str)], start: &str, client_secret: &str) -> Box<dyn Source> {
    let fields: Vec<Value> = (fields.iter())
        .map(|(name, ty)| json!({"name": name, "type": ty}))
        .collect();
    let source = extended(
        json!({"id": "s", "fields": fields, "start": {"type": start}, "pollIntervalSecs": 1}),
        table,
    );
    let file = json!({"version": smeltr::config_file::CURRENT_VERSION, "sources": [source]});
    let system = smeltr::config_file::load_str(&file.to_string()).unwrap_or_else(|e| panic!("{e}: {file}"));
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("key-id".to_string(), 1, "test".to_string()),
        ("key".to_string(), 1, "test".to_string()),
        ("client-secret".to_string(), 1, client_secret.to_string()),
    ]);
    let mut failed = String::new();
    let open = || {
        smeltr::io::build_source(
            &system.topology.sources[0],
            &std::sync::Arc::new(smeltr::metrics::Metrics::new()),
            &std::sync::Arc::new(smeltr::metrics::Subjects::default()),
            &secrets,
            &smeltr::memory_bank::MemoryBank::new(1 << 30),
            &super::ledgers(),
        )
        .map_err(|e| failed = e.message)
        .ok()
    };
    super::wait_for("the source to open", OPEN_WITHIN, open).unwrap_or_else(|late| panic!("{late}: {failed}"))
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
