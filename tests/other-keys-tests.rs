//! `otherKeys: each` end to end: a bundle loaded and compiled, its rows run through a worker's transform and egress
//! to object destinations writing Parquet, CSV and Avro into an in-memory store, and read back. A key no field declares
//! is its own column from the first row that brings it.

use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use crate::harness::fake::FakeSource;
use crate::harness::tick::{Target, TickDriver};
use smeltr::core::buffer::MemoryBudget;
use smeltr::io::SourceRecord;
use smeltr::io::settings::DestinationKind;
use smeltr::metrics::{Metrics, MetricsHandle};

/// A bundle: one Kafka source of JSON text, a pipeline that declares `n`, keeps every other key and removes `_raw`,
/// and one S3 destination for each format, each writing a column for each other key.
const BUNDLE: &str = r#"{"version":1,
    "sources":[{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"}],
    "destinations":[
        {"id":"parquet","type":"s3","bucket":"logs","prefix":"parquet/","format":"parquet","otherKeys":"each"},
        {"id":"csv","type":"s3","bucket":"logs","prefix":"csv/","format":"csv","otherKeys":"each"},
        {"id":"avro","type":"s3","bucket":"logs","prefix":"avro/","format":"avro","otherKeys":"each"}],
    "pipelines":[{"id":"p","name":"P","steps":[
        {"id":"c","type":"code","body":"n: i64; Object.assign($, json(_raw)); _raw = null;"}]}],
    "routes":[{"id":"r","source":"s","pipeline":"p","deliver":[{"to":["parquet","csv","avro"]}]}]}"#;

fn record(raw: &str, offset: i64) -> SourceRecord {
    SourceRecord {
        chunk: smeltr::io::RecordChunk::of_bytes(raw.as_bytes()),
        row: 0,
        offset,
        partition: 0,
        topic: Arc::from("t"),
        headers: None,
    }
}

/// Runs `BUNDLE` over `raws`, each destination finishing its files at once, and returns every object written, by key.
fn delivered(raws: &[&str]) -> Vec<(String, Vec<u8>)> {
    let system = smeltr::config_file::load_str(BUNDLE).expect("the bundle loads");
    let compiled = system.compile_topology().expect("the bundle compiles");
    let source = system.topology.sources[0].id;
    let store = Arc::new(InMemory::new());
    let runtime = smeltr::io::objects::runtime().unwrap();
    let targets: Vec<Target> = (system.topology.destinations.iter())
        .map(|d| {
            let DestinationKind::Objects(config) = &d.kind else {
                panic!("{} is no object destination", d.name)
            };
            let config = smeltr::io::settings::ObjectsDestinationConfig {
                file_interval: Duration::from_millis(1),
                ..config.clone()
            };
            let records = compiled.records.get(&d.id);
            let dest = smeltr::io::objects::destination(
                &config,
                d,
                &crate::harness::account(crate::harness::tick::QUEUE_BYTES),
                records,
                store.clone(),
                runtime.clone(),
            )
            .unwrap_or_else(|e| panic!("{}: {e}", d.name));
            Target::new(d.id, dest)
        })
        .collect();
    let records = (raws.iter().enumerate()).map(|(i, raw)| record(raw, i as i64));
    let mut w = TickDriver::new(
        source,
        Box::new(FakeSource::new(records)),
        compiled,
        targets,
        MemoryBudget::unlimited(),
        MetricsHandle::new(Arc::new(Metrics::new()), "t0"),
    );
    w.tick(100, 1 << 20, Duration::from_millis(1)).unwrap();
    w.settle().unwrap();
    runtime.block_on(async {
        let mut out = Vec::new();
        let mut todo = vec![None::<Path>];
        while let Some(at) = todo.pop() {
            let listed = store.list_with_delimiter(at.as_ref()).await.unwrap();
            todo.extend(listed.common_prefixes.into_iter().map(Some));
            for object in listed.objects {
                let bytes = store.get(&object.location).await.unwrap().bytes().await.unwrap();
                out.push((object.location.to_string(), bytes.to_vec()));
            }
        }
        out.sort();
        out
    })
}

fn under<'a>(objects: &'a [(String, Vec<u8>)], prefix: &str) -> Vec<&'a [u8]> {
    (objects.iter())
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(_, body)| body.as_slice())
        .collect()
}

/// Returns, for each format, each row's `n` and `k` as its files read back, ordered by `n`.
fn read_back(objects: &[(String, Vec<u8>)]) -> [Vec<(i64, Option<String>)>; 3] {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let parquet = (under(objects, "parquet/").into_iter())
        .flat_map(|body| {
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
                body.to_vec(),
            ))
            .unwrap()
            .build()
            .unwrap();
            reader
                .map(Result::unwrap)
                .flat_map(|batch| {
                    let n = batch.column_by_name("n").unwrap().as_primitive::<Int64Type>().clone();
                    let k = batch.column_by_name("k").map(|k| k.as_string::<i32>().clone());
                    (0..batch.num_rows())
                        .map(|i| {
                            let k = k.as_ref().filter(|k| k.is_valid(i)).map(|k| k.value(i).to_string());
                            (n.value(i), k)
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let csv = (under(objects, "csv/").into_iter())
        .flat_map(|body| {
            let mut text = String::new();
            match body.starts_with(&[0x1f, 0x8b]) {
                true => flate2::read::GzDecoder::new(body).read_to_string(&mut text).unwrap(),
                false => {
                    text = String::from_utf8(body.to_vec()).unwrap();
                    0
                }
            };
            let mut lines = text.lines();
            let header: Vec<&str> = lines.next().unwrap().split(',').collect();
            let n_at = header.iter().position(|h| *h == "n").expect("a column n");
            let k_at = header.iter().position(|h| *h == "k");
            lines
                .map(|line| {
                    // No cell holds a comma, so each comma splits cells.
                    let cells: Vec<&str> = line.split(',').collect();
                    let k = k_at.map(|at| cells[at]).filter(|k| !k.is_empty());
                    (cells[n_at].parse().unwrap(), k.map(str::to_string))
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let avro = (under(objects, "avro/").into_iter())
        .flat_map(|body| {
            let reader = apache_avro::Reader::new(body).unwrap();
            reader
                .map(|value| {
                    let apache_avro::types::Value::Record(fields) = value.unwrap() else {
                        panic!("an Avro row is a record")
                    };
                    let field = |name: &str| {
                        (fields.iter().find(|(f, _)| f == name)).and_then(|(_, v)| match v {
                            apache_avro::types::Value::Union(_, v) => match &**v {
                                apache_avro::types::Value::Null => None,
                                v => Some(v.clone()),
                            },
                            v => Some(v.clone()),
                        })
                    };
                    let n = match field("n") {
                        Some(apache_avro::types::Value::Long(n)) => n,
                        other => panic!("n is {other:?}"),
                    };
                    let k = field("k").map(|k| match k {
                        apache_avro::types::Value::String(s) => s,
                        apache_avro::types::Value::Bytes(b) => String::from_utf8(b).unwrap(),
                        other => panic!("k is {other:?}"),
                    });
                    (n, k)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    [parquet, csv, avro].map(|mut rows: Vec<(i64, Option<String>)>| {
        rows.sort();
        rows
    })
}

/// A key no field declares is a column of its own in Parquet, CSV and Avro, from the first row that brings it. A row
/// before it is written without the column, and a later row without the key holds null in it, an empty cell in CSV.
#[test]
fn each_other_key_is_its_own_column_in_every_object_format_end_to_end() {
    let objects = delivered(&[r#"{"n":1}"#, r#"{"n":2,"k":"x"}"#, r#"{"n":3}"#]);
    let [parquet, csv, avro] = read_back(&objects);
    let keys: Vec<&str> = objects.iter().map(|(key, _)| key.as_str()).collect();
    let want = vec![(1, None), (2, Some("\"x\"".to_string())), (3, None)];
    assert_eq!(parquet, want, "{keys:?}");
    assert_eq!(avro, want, "{keys:?}");
    // CSV quotes a cell that holds a quote, doubling each quote in it.
    let csv_want = vec![(1, None), (2, Some(r#""""x""""#.to_string())), (3, None)];
    assert_eq!(csv, csv_want, "{keys:?}");
}
