//! The Iceberg destination against a real REST catalog, Apache Polaris or Lakekeeper, keeping its tables in SeaweedFS's
//! S3, as `just live-up` runs them.
//!
//! `io::iceberg`'s unit tests cover the catalog protocol and the table's files against a fake catalog and an in-memory
//! store. This file is the contract with a real one: the destination signs in, creates the table, writes its files with
//! the credentials the catalog vends for it, the catalog takes each commit as a snapshot, and the snapshot's files are in
//! the bucket.
//!
//! `ICEBERG_TEST_CATALOG` names the catalog. Point it at `SEAWEEDFS_TEST_ENDPOINT`, `TRINO_TEST_URL`, and
//! `POLARIS_TEST_URL` or `LAKEKEEPER_TEST_URL` with `KEYCLOAK_TEST_ISSUER`. Under `SMELTR_LIVE_TESTS=required` a missing one
//! fails rather than skips.

use crate::harness;
use crate::harness::iceberg_read_back::{self, ReadBack};
use crate::live;

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use iceberg::spec::{DataContentType, PrimitiveLiteral};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use smeltr::io::parquet::Columns;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    Compression, DestinationKind, IcebergDestinationConfig, IcebergTable, SecretRef, TableChanges, WrittenRecord,
};
use smeltr::io::{Destination, ListedColumns, OwnedRecord};
use smeltr::plan::compile::Plan;

use live::iceberg::{BUCKET, Catalog, Privilege, WAREHOUSE, WRITER};

/// A destination writing `written` to `table` of `namespace`, signed in to the catalog as `principal`, a client id and
/// secret. Its files are written with the credentials the catalog vends.
fn open(
    catalog: &Catalog,
    principal: (String, String),
    namespace: &str,
    table: &str,
    partition_by: &[&str],
    format_version: u8,
    written: impl Into<WrittenRecord>,
) -> Box<dyn Destination> {
    let (client_id, secret) = principal;
    let config = IcebergDestinationConfig {
        other_keys: Default::default(),
        changes: TableChanges::ALL,
        count_distinct_values: true,
        listed: Default::default(),
        comment: None,
        table: IcebergTable {
            catalog: catalog.uri(),
            warehouse: Some(WAREHOUSE.to_string()),
            sign_in: catalog.sign_in(
                client_id,
                SecretRef::LeaderStored {
                    name: "secret".to_string(),
                    version: 1,
                },
            ),
            namespace: vec![namespace.to_string()],
            name: table.to_string(),
            storage: None,
        },
        partition_by: partition_by.iter().map(|t| t.to_string()).collect(),
        sort_order: Vec::new(),
        format_version,
        compression: Compression::Zstd(3),
        in_flight: 2,
        max_object_bytes: 1024 * 1024,
        file_interval: Duration::from_secs(60),
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("secret".to_string(), 1, secret)]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), written.into())]);
    smeltr::io::build_destination(
        &crate::harness::destination(DestinationKind::Iceberg(config)),
        &crate::harness::queue_account(),
        metrics,
        &secrets,
        Some(&records),
    )
    .expect("built")
}

/// `texts` as egress hands them over, each of `plan`'s one record type.
fn rows(plan: &Plan, texts: &[&str]) -> Vec<OwnedRecord> {
    let chunk = harness::cut(plan, texts);
    (0..texts.len() as u32)
        .map(|row| OwnedRecord {
            payload: smeltr::plan::config::Payload::Record,
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            record_of: Some(smeltr::io::RecordOf::Route(0)),
            ..OwnedRecord::default()
        })
        .collect()
}

/// Opens the table `rows` write, hands them over as batch `batch`, commits, and waits until the commit lands.
fn deliver(d: &mut dyn Destination, batch: u64, rows: Vec<OwnedRecord>) {
    let refused = harness::fake::hand_over(d, batch, &rows).expect("delivered");
    assert!(refused.is_empty(), "{refused:?}");
    d.finish();
    let done = harness::wait_for(&format!("batch {batch} to finish"), Duration::from_secs(90), || {
        d.poll_completions()
            .expect("landed")
            .into_iter()
            .find(|c| c.batch == batch)
    })
    .unwrap_or_else(|late| panic!("{late}"));
    assert!(done.rejections.is_empty(), "{:?}", done.rejections);
}

/// The table's current snapshot.
fn current(metadata: &serde_json::Value) -> &serde_json::Value {
    let id = &metadata["metadata"]["current-snapshot-id"];
    metadata["metadata"]["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| &s["snapshot-id"] == id)
        .expect("the current snapshot")
}

/// The table `metadata` names, as `iceberg` reads it from the bucket.
fn read_back(s3: &str, metadata: &serde_json::Value) -> ReadBack {
    let location = metadata["metadata"]["location"].as_str().expect("the table's location");
    let prefix = location
        .strip_prefix(&format!("s3://{BUCKET}/"))
        .expect("a table in the bucket");
    let get = |key: &str| {
        ureq::get(format!("{s3}/{BUCKET}/{key}"))
            .call()
            .expect("read")
            .body_mut()
            .read_to_vec()
            .unwrap()
    };
    let listing = ureq::get(format!("{s3}/{BUCKET}?list-type=2&prefix={prefix}/"))
        .call()
        .expect("listed")
        .body_mut()
        .read_to_string()
        .unwrap();
    let objects = (listing.split("<Key>").skip(1))
        .map(|k| &k[..k.find("</Key>").unwrap()])
        .map(|key| (format!("s3://{BUCKET}/{key}"), get(key)));
    iceberg_read_back::read(&metadata["metadata"], objects).expect("the table read back")
}

/// The current snapshot's summary.
fn summary(metadata: &serde_json::Value) -> serde_json::Value {
    current(metadata)["summary"].clone()
}

/// The destination creates the table from the route's record, and each commit is the table's next snapshot, its
/// files in the bucket.
#[test]
fn live_rows_are_committed_as_snapshots_of_a_table_it_creates() {
    let Some(catalog) = live::iceberg::catalog("live_rows_are_committed_as_snapshots_of_a_table_it_creates") else {
        return;
    };
    let s3 = catalog.s3.as_str();
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));

    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; n: i64; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(
        &catalog,
        writer,
        &namespace,
        "access",
        &["host"],
        2,
        harness::record(&plan),
    );
    deliver(
        d.as_mut(),
        1,
        rows(
            &plan,
            &[
                r#"{"host":"a","n":1}"#,
                r#"{"host":"b","n":2}"#,
                r#"{"host":"a","n":3}"#,
            ],
        ),
    );

    let first = catalog.table(std::slice::from_ref(&namespace), "access");
    let schema_id = &first["metadata"]["current-schema-id"];
    let columns: Vec<&str> = first["metadata"]["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| &s["schema-id"] == schema_id)
        .expect("the current schema")["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert!(columns.contains(&"host") && columns.contains(&"n"), "{columns:?}");
    let spec = &first["metadata"]["partition-specs"][0]["fields"][0];
    assert_eq!(spec["transform"], "identity", "{spec}");
    assert_eq!(
        first["metadata"]["properties"]["write.parquet.compression-codec"], "zstd",
        "the table says how every writer after this one writes"
    );
    let s = summary(&first);
    assert_eq!(s["added-records"], "3", "{s}");
    assert_eq!(s["added-data-files"], "2", "one file per host: {s}");

    deliver(d.as_mut(), 2, rows(&plan, &[r#"{"host":"c","n":4}"#]));

    let second = catalog.table(std::slice::from_ref(&namespace), "access");
    assert_eq!(
        second["metadata"]["snapshots"].as_array().unwrap().len(),
        2,
        "one snapshot per commit"
    );
    let s = summary(&second);
    assert_eq!(s["total-records"], "4", "{s}");
    assert_eq!(s["total-data-files"], "3", "{s}");

    // The files the snapshot's manifests name are the files in the bucket.
    let mut named: Vec<String> = read_back(s3, &second).files.into_iter().map(|f| f.path).collect();
    named.sort();
    let root = catalog.table_root(std::slice::from_ref(&namespace), "access");
    let listing = ureq::get(format!("{s3}/{BUCKET}?list-type=2&prefix={root}/data/"))
        .call()
        .expect("listed")
        .body_mut()
        .read_to_string()
        .unwrap();
    let mut keys: Vec<String> = listing
        .split("<Key>")
        .skip(1)
        .map(|k| format!("s3://{BUCKET}/{}", &k[..k.find("</Key>").unwrap()]))
        .collect();
    keys.sort();
    assert_eq!(named, keys);
}

/// Trino shows the descriptions in a pipeline's schemas as the comments of the table's columns, and its rows' table
/// description as the table's comment.
#[test]
fn live_trino_shows_the_descriptions_of_a_tables_fields_as_comments() {
    let name = "live_trino_shows_the_descriptions_of_a_tables_fields_as_comments";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let body = r#"host: str; own: str; Object.assign($, json(_raw));"#;
    let plan = harness::compile_ok(vec![harness::code(0, body)]);
    let writer = catalog.principal(&namespace, &WRITER);
    let table = catalog.in_trino(&namespace, "described");
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    // The second comment is given after an engine clears the first.
    for batch in 1..=2 {
        let written = harness::described(&plan, &[("host", "The machine's name.")]);
        let mut d = open(&catalog, writer.clone(), &namespace, "described", &[], 2, written);
        let mut sent = rows(&plan, &[r#"{"host":"a","own":"b"}"#]);
        sent[0].table_description = Some("Logins".into());
        deliver(d.as_mut(), batch, sent);
        assert_eq!(live::trino_table_comment(&trino, &table), "Logins", "opening {batch}");
        query(&format!("COMMENT ON TABLE {table} IS NULL"));
        let comments = live::trino_comments(&trino, &table);
        assert_eq!(comments["host"], "The machine's name.", "opening {batch}");
        assert_eq!(comments["own"], "");
        assert_eq!(query(&format!("SELECT count(*) FROM {table}"))[0][0], batch);
        query(&format!("COMMENT ON COLUMN {table}.host IS NULL"));
        assert_eq!(live::trino_comments(&trino, &table)["host"], "");
    }
}

/// A table created at format version 3 holds a variant as Iceberg's, which Trino reads, and its rows have row ids.
#[test]
fn live_a_table_it_creates_at_format_version_3_holds_a_variant_that_trino_reads() {
    let name = "live_a_table_it_creates_at_format_version_3_holds_a_variant_that_trino_reads";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "n: i64; doc: variant; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(&catalog, writer, &namespace, "v3", &[], 3, harness::record(&plan));
    let texts = [
        r#"{"n":1,"doc":{"user":"ada","tries":2}}"#,
        r#"{"n":2,"doc":{"user":"bob"}}"#,
    ];
    deliver(d.as_mut(), 1, rows(&plan, &texts));

    let table = catalog.table(std::slice::from_ref(&namespace), "v3");
    assert_eq!(table["metadata"]["format-version"], 3);
    assert_eq!(table["metadata"]["next-row-id"], 2);
    let table = catalog.in_trino(&namespace, "v3");
    let sql = format!("SELECT n, CAST(doc['user'] AS varchar) FROM {table} ORDER BY n");
    let read = live::trino_query(&trino, &sql).unwrap_or_else(|e| panic!("Trino reads the table: {e}"));
    let want = [
        [serde_json::json!(1), serde_json::json!("ada")],
        [serde_json::json!(2), serde_json::json!("bob")],
    ];
    assert_eq!(read, want, "the rows Trino reads");
}

/// A role that only creates and writes tables may give one bloom filters: as it creates the table, and later on a table
/// already there, for a field inside an object too. Trino finds the rows by them.
#[test]
fn live_a_table_carries_the_bloom_filters_its_rows_name() {
    let name = "live_a_table_carries_the_bloom_filters_its_rows_name";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; source: {ip: str}; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(&catalog, writer, &namespace, "searched", &[], 2, harness::record(&plan));
    let mut batch = |batch: u64, filters: &[&str], text: &str| {
        let mut rows = rows(&plan, &[text]);
        rows[0].listed = Some(Arc::new(ListedColumns {
            bloom_filters: filters.iter().map(|f| f.to_string()).collect(),
            sort_order: None,
        }));
        deliver(d.as_mut(), batch, rows);
        let table = catalog.table(std::slice::from_ref(&namespace), "searched");
        let properties = table["metadata"]["properties"].as_object().unwrap().clone();
        (properties.into_iter())
            .filter_map(|(key, on)| {
                let column = key.strip_prefix("write.parquet.bloom-filter-enabled.column.")?;
                Some((column.to_string(), on))
            })
            .collect::<Vec<_>>()
    };
    let on = |column: &str| (column.to_string(), serde_json::json!("true"));
    let first = batch(1, &["host"], r#"{"host":"a","source":{"ip":"10.0.0.1"}}"#);
    assert_eq!(first, [on("host")]);
    let second = batch(2, &["source.ip"], r#"{"host":"b","source":{"ip":"10.0.0.2"}}"#);
    assert_eq!(second, [on("host"), on("source.ip")]);

    let find = |ip: &str| {
        let table = catalog.in_trino(&namespace, "searched");
        let sql = format!("SELECT host FROM {table} WHERE source.ip = '{ip}'");
        live::trino_query(&trino, &sql).unwrap_or_else(|e| panic!("Trino reads the table: {e}"))
    };
    assert_eq!(find("10.0.0.1"), [[serde_json::json!("a")]]);
    assert_eq!(find("10.0.0.2"), [[serde_json::json!("b")]]);
    assert!(find("10.0.0.3").is_empty());
}

/// A table another engine made with columns narrower than the record types them takes the record's rows, each value
/// written as its column's type, and refuses a row whose value its column cannot hold.
#[test]
fn live_a_table_made_with_narrower_columns_takes_rows_as_its_types() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Float32Type, Int32Type, TimestampMicrosecondType};
    use arrow_schema::{DataType as Arrow, TimeUnit};
    let name = "live_a_table_made_with_narrower_columns_takes_rows_as_its_types";
    let Some(catalog) = live::iceberg::catalog(name) else {
        return;
    };
    let s3 = catalog.s3.as_str();
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    // As Spark makes it: an int, a float, a date and a timestamp without a zone, partitioned by the last two.
    let field =
        |id: i32, name: &str, ty: &str| serde_json::json!({"id": id, "name": name, "required": false, "type": ty});
    let (status, answer) = catalog.call(
        "POST",
        &format!("namespaces/{namespace}/tables"),
        serde_json::json!({
            "name": "narrow",
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                field(1, "n", "int"), field(2, "ratio", "float"), field(3, "day", "date"), field(4, "at", "timestamp"),
            ]},
            "partition-spec": {"spec-id": 0, "fields": [
                {"name": "at_day", "transform": "day", "source-id": 4, "field-id": 1000},
                {"name": "ratio", "transform": "identity", "source-id": 2, "field-id": 1001},
            ]},
            "properties": {"format-version": "2"},
        }),
    );
    assert_eq!(status, 200, "table made: {answer}");

    let plan = harness::compile_ok(vec![harness::code(
        0,
        "n: i64; ratio: f64; day: datetime; at: datetime; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let d = open(&catalog, writer, &namespace, "narrow", &[], 2, harness::record(&plan));

    let texts = [
        r#"{"n":7,"ratio":0.1,"day":"2026-10-30T23:59:59Z","at":"2026-10-30T01:02:03.000004Z"}"#,
        r#"{"n":4000000000,"ratio":1,"day":"2026-10-30T00:00:00Z","at":"2026-10-30T00:00:00Z"}"#,
    ];
    let rows = rows(&plan, &texts);
    let refused = harness::fake::hand_over(&*d, 1, &rows).expect("delivered");
    let refused: Vec<(usize, String)> = refused.into_iter().map(|r| (r.doc, r.reason)).collect();
    assert_eq!(
        refused,
        vec![(
            1,
            "n is 4000000000, which a 32-bit integer column cannot hold".to_string()
        )]
    );
    d.finish();
    harness::wait_until("the batch to finish", Duration::from_secs(90), || {
        d.poll_completions().expect("landed").iter().any(|c| c.batch == 1)
    });

    let table = catalog.table(std::slice::from_ref(&namespace), "narrow");
    let schema_id = &table["metadata"]["current-schema-id"];
    let fields = table["metadata"]["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| &s["schema-id"] == schema_id)
        .expect("the current schema")["fields"]
        .as_array()
        .unwrap();
    let types = ["n", "ratio", "day", "at"].map(|name| {
        let f = fields.iter().find(|f| f["name"] == name).expect("a column");
        f["type"].as_str().unwrap()
    });
    assert_eq!(
        types,
        ["int", "float", "date", "timestamp"],
        "the table keeps its own types"
    );
    assert_eq!(summary(&table)["added-records"], "1");

    let read = |uri: &str| {
        let key = uri.strip_prefix("s3://").expect("an S3 address");
        ureq::get(format!("{s3}/{key}"))
            .call()
            .expect("read")
            .body_mut()
            .read_to_vec()
            .unwrap()
    };
    let file = read_back(s3, &table).files.remove(0);
    use iceberg::spec::Literal;
    assert_eq!(
        file.partition,
        [Some(Literal::date(20_756)), Some(Literal::float(0.1f32))],
        "partitioned by its day and its ratio as a float"
    );
    assert!(file.path.contains("/at_day=2026-10-30/ratio=0.1/"), "{}", file.path);
    let batch =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(read(&file.path)))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
    let column = |name: &str| batch.column_by_name(name).expect("written").clone();
    let written: Vec<Arrow> = ["n", "ratio", "day", "at"]
        .map(|name| column(name).data_type().clone())
        .to_vec();
    assert_eq!(
        written,
        [
            Arrow::Int32,
            Arrow::Float32,
            Arrow::Date32,
            Arrow::Timestamp(TimeUnit::Microsecond, None)
        ]
    );
    assert_eq!(column("n").as_primitive::<Int32Type>().value(0), 7);
    assert_eq!(column("ratio").as_primitive::<Float32Type>().value(0), 0.1f32);
    // 2026-10-30, its UTC day.
    assert_eq!(column("day").as_primitive::<Date32Type>().value(0), 20_756);
    assert_eq!(
        column("at").as_primitive::<TimestampMicrosecondType>().value(0),
        1_793_322_123_000_004
    );
}

/// A destination whose principal may not create its table refuses the rows, naming what the catalog denied, and delivers
/// them once the principal is granted it, without a restart.
#[test]
fn live_a_table_it_may_not_create_is_written_once_it_may() {
    let Some(catalog) = live::iceberg::catalog("live_a_table_it_may_not_create_is_written_once_it_may") else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(0, "n: i64; Object.assign($, json(_raw));")]);
    let [create, others @ ..] = WRITER;
    let writer = catalog.principal(&namespace, &others);
    let d = open(&catalog, writer, &namespace, "t", &[], 2, harness::record(&plan));

    let rows = rows(&plan, &[r#"{"n":1}"#]);
    let refused = harness::fake::hand_over(&*d, 1, &rows).expect("answered");
    assert!(
        matches!(&refused[..], [r] if r.reason.contains("Forbidden") && r.reason.contains(&namespace)),
        "{refused:?}"
    );

    catalog.grant(&namespace, create);
    // The table is opened again at the destination's next commit, which `finish` asks for.
    harness::wait_until("the table to open", Duration::from_secs(90), || {
        d.finish();
        d.poll_completions().expect("answered");
        harness::fake::hand_over(&*d, 2, &rows).expect("answered").is_empty()
    });
    d.finish();
    harness::wait_until("the batch to finish", Duration::from_secs(90), || {
        d.poll_completions().expect("landed").iter().any(|c| c.batch == 2)
    });
    let table = catalog.table(std::slice::from_ref(&namespace), "t");
    assert_eq!(summary(&table)["total-records"], "1");
}

/// The distinct values Trino's statistics of `table` hold for each of `columns`.
fn distinct(trino: &str, table: &str, columns: &[&str]) -> Vec<Option<f64>> {
    let stats = live::trino_query(trino, &format!("SHOW STATS FOR {table}")).expect("Trino shows the statistics");
    let of = |column: &str| {
        stats
            .iter()
            .find(|row| row[0] == column)
            .and_then(|row| row[2].as_f64())
    };
    columns.iter().map(|column| of(column)).collect()
}

/// Whether the table's current snapshot has the one statistics entry the table lists.
fn only_the_current_snapshot_has_statistics(catalog: &Catalog, namespace: &str, table: &str) -> bool {
    let table = &catalog.table(&[namespace.to_string()], table)["metadata"];
    let entries = table["statistics"].as_array().expect("the table's statistics entries");
    matches!(&entries[..], [entry] if entry["snapshot-id"] == table["current-snapshot-id"])
}

/// Each commit adds its rows' distinct values to the table's statistics, as sketches a query engine reads and adds its
/// own rows to: a value the destination wrote and Trino then inserts again is counted once.
#[test]
fn live_each_commit_counts_its_distinct_values_where_trino_reads_and_adds_to_them() {
    let name = "live_each_commit_counts_its_distinct_values_where_trino_reads_and_adds_to_them";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; n: i64; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(&catalog, writer, &namespace, "counted", &[], 2, harness::record(&plan));
    let table = catalog.in_trino(&namespace, "counted");

    let first = [
        r#"{"host":"a","n":1}"#,
        r#"{"host":"b","n":2}"#,
        r#"{"host":"a","n":3}"#,
    ];
    deliver(d.as_mut(), 1, rows(&plan, &first));
    assert_eq!(distinct(&trino, &table, &["host", "n"]), [Some(2.0), Some(3.0)]);

    deliver(
        d.as_mut(),
        2,
        rows(&plan, &[r#"{"host":"c","n":3}"#, r#"{"host":"c","n":4}"#]),
    );
    assert_eq!(distinct(&trino, &table, &["host", "n"]), [Some(3.0), Some(4.0)]);

    // Trino adds its insert's values to the sketches the destination wrote: `a` and 1 are in them already.
    live::trino_query(
        &trino,
        &format!("INSERT INTO {table} (host, n) VALUES ('a', 1), ('z', 99)"),
    )
    .expect("inserted");
    assert_eq!(distinct(&trino, &table, &["host", "n"]), [Some(4.0), Some(5.0)]);

    // And the destination adds its next commit's values to the sketches Trino wrote.
    deliver(d.as_mut(), 3, rows(&plan, &[r#"{"host":"z","n":100}"#]));
    assert_eq!(distinct(&trino, &table, &["host", "n"]), [Some(4.0), Some(6.0)]);
    assert!(only_the_current_snapshot_has_statistics(
        &catalog, &namespace, "counted"
    ));
}

/// Trino recomputes the current snapshot's statistics between the destination's second and third commits. The
/// third reads the table first, so it counts what Trino counted.
#[test]
fn live_statistics_trino_recomputes_between_two_commits_are_counted_by_the_next() {
    let name = "live_statistics_trino_recomputes_between_two_commits_are_counted_by_the_next";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(0, "n: i64; Object.assign($, json(_raw));")]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(
        &catalog,
        writer,
        &namespace,
        "recounted",
        &[],
        2,
        harness::record(&plan),
    );
    let table = catalog.in_trino(&namespace, "recounted");
    let count = || distinct(&trino, &table, &["n"]);

    deliver(d.as_mut(), 1, rows(&plan, &[r#"{"n":0}"#]));
    live::trino_query(&trino, &format!("INSERT INTO {table} (n) VALUES (10), (11), (12)")).expect("inserted");
    live::trino_query(&trino, &format!("ALTER TABLE {table} EXECUTE drop_extended_stats")).expect("dropped");
    deliver(d.as_mut(), 2, rows(&plan, &[r#"{"n":1}"#]));
    assert_eq!(count(), [Some(1.0)], "the rows before the counts began are not in them");

    live::trino_query(&trino, &format!("ANALYZE {table}")).expect("analyzed");
    assert_eq!(count(), [Some(5.0)]);
    deliver(d.as_mut(), 3, rows(&plan, &[r#"{"n":2}"#]));
    assert_eq!(count(), [Some(6.0)]);

    // The rows Trino deletes stay counted until the statistics are dropped, and then recomputed.
    live::trino_query(&trino, &format!("DELETE FROM {table} WHERE n >= 10")).expect("deleted");
    live::trino_query(&trino, &format!("ANALYZE {table}")).expect("analyzed");
    deliver(d.as_mut(), 4, rows(&plan, &[r#"{"n":3}"#]));
    assert_eq!(count(), [Some(7.0)]);
    live::trino_query(&trino, &format!("ALTER TABLE {table} EXECUTE drop_extended_stats")).expect("dropped");
    live::trino_query(&trino, &format!("ANALYZE {table}")).expect("analyzed");
    deliver(d.as_mut(), 5, rows(&plan, &[r#"{"n":4}"#]));
    assert_eq!(count(), [Some(5.0)]);
    assert!(only_the_current_snapshot_has_statistics(
        &catalog,
        &namespace,
        "recounted"
    ));
}

/// Trino recomputes the statistics of a table that held rows before its counts began, while the destination keeps
/// committing. Whichever snapshot Trino sets its entry on, the destination's next commit unions that file in, so the
/// counts hold the rows Trino counted and the rows committed meanwhile.
#[test]
fn live_statistics_trino_recomputes_while_the_destination_commits_join_the_counts() {
    let name = "live_statistics_trino_recomputes_while_the_destination_commits_join_the_counts";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; n: i64; Object.assign($, json(_raw));",
    )]);
    let writer = catalog.principal(&namespace, &WRITER);
    let mut d = open(
        &catalog,
        writer,
        &namespace,
        "recomputed",
        &[],
        2,
        harness::record(&plan),
    );
    let table = catalog.in_trino(&namespace, "recomputed");
    let row = |n: u64| format!(r#"{{"host":"smeltr","n":{n}}}"#);
    let mut batch = 0..;
    let mut commit = |d: &mut dyn Destination, n: u64| {
        deliver(d, batch.next().unwrap(), rows(&plan, &[row(n).as_str()]));
    };

    // Another engine's rows, 500,000 values of `n` from 1,000,000 up, and no statistics: the destination's counts
    // begin low.
    commit(d.as_mut(), 0);
    let bulk = "SELECT 'bulk', 1000000 + a * 10000 + b FROM UNNEST(sequence(0, 49)) AS x(a) \
                CROSS JOIN UNNEST(sequence(0, 9999)) AS y(b)";
    live::trino_query(&trino, &format!("INSERT INTO {table} (host, n) {bulk}")).expect("inserted");
    live::trino_query(&trino, &format!("ALTER TABLE {table} EXECUTE drop_extended_stats")).expect("dropped");
    commit(d.as_mut(), 1);
    assert_eq!(distinct(&trino, &table, &["n"]), [Some(1.0)]);

    // The destination commits while Trino analyzes, and twice more after: the first may be made from the table as it
    // was before Trino set its entry.
    let mut committed = 2;
    std::thread::scope(|scope| {
        let analyze = scope.spawn(|| live::trino_query(&trino, &format!("ANALYZE {table}")).expect("analyzed"));
        while !analyze.is_finished() {
            commit(d.as_mut(), committed);
            committed += 1;
        }
    });
    for _ in 0..2 {
        commit(d.as_mut(), committed);
        committed += 1;
    }
    assert!(only_the_current_snapshot_has_statistics(
        &catalog,
        &namespace,
        "recomputed"
    ));

    let [Some(counted)] = distinct(&trino, &table, &["n"])[..] else {
        panic!("the table has no count of n");
    };
    let held = 500_000.0 + committed as f64;
    assert!(
        (counted - held).abs() < held * 0.05,
        "the statistics count {counted} values of n, and the table holds {held}"
    );
}

/// Trino creates a table with a sort order. Every file the destination writes to it is in that order, and says so.
/// Compaction merges those files into one, still in it, without the row Trino deleted, and Trino reads the rest.
#[test]
fn live_a_table_trino_gave_a_sort_order_is_written_and_compacted_in_it() {
    let name = "live_a_table_trino_gave_a_sort_order_is_written_and_compacted_in_it";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}: {sql}"));
    for format_version in [2, 3] {
        let namespace = harness::unique("smeltr");
        catalog.make_namespace(std::slice::from_ref(&namespace));
        let table = catalog.in_trino(&namespace, "in_order");
        query(&format!(
            "CREATE TABLE {table} (host varchar, n bigint) \
             WITH (format_version = {format_version}, sorted_by = ARRAY['host', 'n DESC NULLS LAST'])"
        ));
        let plan = harness::compile_ok(vec![harness::code(
            0,
            "host: str; n: i64; Object.assign($, json(_raw));",
        )]);
        let writer = catalog.principal(&namespace, &WRITER);
        let root = catalog.table_root(std::slice::from_ref(&namespace), "in_order");
        let mut d = open(
            &catalog,
            writer,
            &namespace,
            "in_order",
            &[],
            format_version,
            harness::record(&plan),
        );
        // Rows by host, each of `n` or null, in no order.
        let mut held: Vec<(String, Option<i64>)> = Vec::new();
        for batch in 0..4i64 {
            let texts: Vec<String> = (0..50i64)
                .map(|i| {
                    let (host, n) = (format!("h{}", (i * 7 + batch) % 5), batch * 100 + (i * 13) % 50);
                    let n = (i % 9 != 0).then_some(n);
                    held.push((host.clone(), n));
                    format!(r#"{{"host":"{host}","n":{}}}"#, serde_json::json!(n))
                })
                .collect();
            let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            deliver(d.as_mut(), batch as u64, rows(&plan, &texts));
        }
        // How many files are in the table's order, once each is checked to be in the order it says.
        let in_order = || {
            let metadata = catalog.table(std::slice::from_ref(&namespace), "in_order");
            let read = read_back(&catalog.s3, &metadata);
            let default = metadata["metadata"]["default-sort-order-id"]
                .as_i64()
                .expect("a sort order");
            let data = (read.files.iter())
                .filter(|f| f.entry.as_ref().expect("read by iceberg").content_type() == DataContentType::Data);
            let marked = (data.clone()).filter(|f| f.sort_order_id.map(i64::from) == Some(default));
            for file in marked.clone() {
                let key = file
                    .path
                    .strip_prefix(&format!("s3://{BUCKET}/"))
                    .expect("in the bucket");
                let rows = file_rows(&catalog.s3, key);
                let source = |row: usize, column: &str| match column {
                    "host" => Some(PrimitiveLiteral::String(rows[row].0.clone())),
                    _ => rows[row].1.map(PrimitiveLiteral::Long),
                };
                let order = i32::try_from(default).unwrap();
                let first = iceberg_read_back::out_of_order(&read.metadata, order, rows.len(), source).unwrap();
                assert_eq!(first, None, "the first row of {key} out of order");
            }
            (marked.count(), data.count())
        };
        assert_eq!(in_order(), (4, 4));

        // Each value of `n` is one row's.
        let deleted = held.iter().find_map(|(_, n)| *n).expect("a row with a value");
        query(&format!("DELETE FROM {table} WHERE n = {deleted}"));
        held.retain(|(_, n)| *n != Some(deleted));
        let left = held.len();
        live::maintain_in(&root, smeltr::io::table::Maintenance::Daily);
        assert_eq!(in_order(), (1, 1));

        held.sort();
        let of = |sql: &str| -> Vec<(String, Option<i64>)> {
            let rows = query(sql).into_iter();
            rows.map(|row| (row[0].as_str().expect("a host").to_string(), row[1].as_i64()))
                .collect()
        };
        assert_eq!(
            of(&format!("SELECT host, n FROM {table} ORDER BY host, n NULLS FIRST")),
            held
        );
        let h3 = of(&format!(
            "SELECT host, n FROM {table} WHERE host = 'h3' ORDER BY n NULLS FIRST"
        ));
        held.retain(|(host, _)| host == "h3");
        assert_eq!(h3, held);

        // A file Trino wrote stays apart until it is a day old or its snapshot expires. The destination's own are
        // merged.
        query(&format!(
            "INSERT INTO {table} (host, n) VALUES ('h9', 1), ('h0', 2), ('h3', 3)"
        ));
        deliver(d.as_mut(), 9, rows(&plan, &[r#"{"host":"h2","n":5}"#]));
        live::maintain_in(&root, smeltr::io::table::Maintenance::Daily);
        assert_eq!(in_order(), (2, 2));
        let keep_one = serde_json::json!({"requirements": [], "updates": [{"action": "set-properties", "updates": {
            "history.expire.max-snapshot-age-ms": "1",
            "history.expire.min-snapshots-to-keep": "1",
        }}]});
        let path = live::iceberg::table_path(std::slice::from_ref(&namespace), "in_order");
        assert_eq!(catalog.call("POST", &path, keep_one).0, 200);
        live::maintain_in(&root, smeltr::io::table::Maintenance::Daily);
        assert_eq!(in_order(), (1, 1));
        let count = query(&format!("SELECT count(*) FROM {table}"));
        assert_eq!(count[0][0].as_u64(), Some(left as u64 + 4));

        // The file is sorted in the order the table now has, and Trino reads the same rows.
        let rows = format!("SELECT host, n FROM {table} ORDER BY host, n NULLS FIRST");
        let before = of(&rows);
        query(&format!("ALTER TABLE {table} SET PROPERTIES sorted_by = ARRAY['n']"));
        assert_eq!(in_order(), (0, 1));
        live::maintain_in(&root, smeltr::io::table::Maintenance::Daily);
        assert_eq!(in_order(), (1, 1));
        assert_eq!(of(&rows), before);

        // The file is rewritten for the rows Trino deletes from it, and Trino's deletes go with the old file.
        let files = catalog.in_trino(&namespace, "in_order$files");
        let deletes = format!("SELECT count(*) FROM {files} WHERE content <> 0");
        query(&format!("DELETE FROM {table} WHERE host = 'h4'"));
        assert_eq!(query(&deletes)[0][0].as_u64(), Some(1));
        let before = of(&rows);
        live::maintain_in(&root, smeltr::io::table::Maintenance::Daily);
        assert_eq!(query(&deletes)[0][0].as_u64(), Some(0));
        assert_eq!(in_order(), (1, 1));
        assert_eq!(of(&rows), before);
    }
}

/// The host and `n` of each row of the Parquet file at `key` of the bucket.
fn file_rows(s3: &str, key: &str) -> Vec<(String, Option<i64>)> {
    let bytes = (ureq::get(format!("{s3}/{BUCKET}/{key}")).call().expect("read"))
        .body_mut()
        .read_to_vec()
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).expect("a Parquet file");
    let mut rows = Vec::new();
    for batch in reader.build().unwrap() {
        let batch = batch.expect("a readable row group");
        let host = batch.column_by_name("host").expect("a host").as_string::<i32>().clone();
        let n = batch
            .column_by_name("n")
            .expect("an n")
            .as_primitive::<Int64Type>()
            .clone();
        rows.extend(host.iter().map(|host| host.expect("a host").to_string()).zip(n.iter()));
    }
    rows
}

/// Another writer's changes, as a source that reads the table meanwhile sends them. An update marks the rows it
/// changes deleted, so the source sends only the new versions of those rows. A delete and a compaction send nothing.
#[test]
fn live_a_source_sends_what_trino_changes_in_a_table() {
    use crate::harness::table_source;
    let name = "live_a_source_sends_what_trino_changes_in_a_table";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let (id, secret) = catalog.principal(&namespace, &[Privilege::Read]);
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    const FIELDS: [(&str, &str); 4] = [("id", "i64"), ("host", "str"), ("n", "i64"), ("at", "datetime")];
    // The same in microseconds since the epoch.
    const AT: &str = "timestamp '2026-01-05 09:30:00.250 UTC'";
    const AT_MICROS: i64 = 1_767_605_400_250_000;
    for (version, rewritten) in [(2, "read"), (2, "skip"), (3, "read")] {
        let case = format!("format version {version}, rewritten files {rewritten}");
        let name = format!("changed_{version}_{rewritten}");
        let table = catalog.in_trino(&namespace, &name);
        query(&format!(
            "CREATE TABLE {table} (id bigint, host varchar, n integer, at timestamp(6) with time zone) \
             WITH (format_version = {version}, partitioning = ARRAY['host'])"
        ));
        query(&format!(
            "INSERT INTO {table} VALUES (1, 'a', 10, {AT}), (2, 'a', 20, {AT}), (3, 'a', 30, {AT}), \
             (4, 'b', NULL, NULL)"
        ));
        let mut config = catalog.source(&id, std::slice::from_ref(&namespace), &name);
        config["rewrittenFiles"] = rewritten.into();
        let mut source = table_source::open(config, &FIELDS, "earliest", &secret);
        let mut next = |rows: usize| {
            let mut read = table_source::read(source.as_mut(), &FIELDS, rows, Duration::from_secs(60));
            read.sort_by_key(|row| row[0].as_i64());
            serde_json::json!(read)
        };
        assert_eq!(
            next(4),
            serde_json::json!([
                [1, "a", 10, AT_MICROS],
                [2, "a", 20, AT_MICROS],
                [3, "a", 30, AT_MICROS],
                [4, "b", null, null]
            ]),
            "{case}"
        );

        query(&format!("UPDATE {table} SET n = 21 WHERE id = 2"));
        query(&format!("INSERT INTO {table} VALUES (5, 'c', 50, {AT})"));
        query(&format!("DELETE FROM {table} WHERE id = 3"));
        assert_eq!(
            next(2),
            serde_json::json!([[2, "a", 21, AT_MICROS], [5, "c", 50, AT_MICROS]]),
            "{case}"
        );
        query(&format!("ALTER TABLE {table} EXECUTE optimize"));
        query(&format!("INSERT INTO {table} VALUES (6, 'c', 60, {AT})"));
        assert_eq!(next(1), serde_json::json!([[6, "c", 60, AT_MICROS]]), "{case}");
        query(&format!("DROP TABLE {table}"));
    }
}

/// Twenty workers start on a table that is not there yet, and later a configuration that adds a column reaches ten
/// more while ten of the first still commit. A table takes one commit at a time, so each worker's lands after others'
/// do.
#[test]
fn live_twenty_workers_create_a_table_change_it_and_commit_at_once() {
    let name = "live_twenty_workers_create_a_table_change_it_and_commit_at_once";
    let Some(catalog) = live::iceberg::catalog(name) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let writer = catalog.principal(&namespace, &WRITER);
    let plan = |fields: &str| {
        harness::compile_ok(vec![harness::code(
            0,
            &format!("{fields} Object.assign($, json(_raw));"),
        )])
    };
    let (narrow, wide) = (plan("n: i64;"), plan("n: i64; host: str;"));
    let open = |plan: &Plan| {
        open(
            &catalog,
            writer.clone(),
            &namespace,
            "shared",
            &[],
            2,
            harness::record(plan),
        )
    };

    let first = harness::at_once(0..20, |_| open(&narrow));
    let first = harness::at_once(first, |mut d| {
        deliver(d.as_mut(), 1, rows(&narrow, &[r#"{"n":1}"#]));
        d
    });
    harness::at_once(
        first.into_iter().take(10).map(Some).chain((0..10).map(|_| None)),
        |running| match running {
            Some(mut d) => deliver(d.as_mut(), 2, rows(&narrow, &[r#"{"n":2}"#])),
            None => {
                let mut d = open(&wide);
                deliver(d.as_mut(), 1, rows(&wide, &[r#"{"n":3,"host":"a"}"#]));
            }
        },
    );

    let table = catalog.table(std::slice::from_ref(&namespace), "shared");
    assert_eq!(summary(&table)["total-records"], "40", "every row once");
}

/// Twenty workers each add a column of their own to one table at once: each change waits its turn, and none gives up.
#[test]
fn live_twenty_workers_each_add_a_column_at_once() {
    let Some(catalog) = live::iceberg::catalog("live_twenty_workers_each_add_a_column_at_once") else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let writer = catalog.principal(&namespace, &WRITER);
    let plan = |fields: &str| {
        harness::compile_ok(vec![harness::code(
            0,
            &format!("{fields} Object.assign($, json(_raw));"),
        )])
    };
    let open = |plan: &Plan| {
        open(
            &catalog,
            writer.clone(),
            &namespace,
            "columns",
            &[],
            2,
            harness::record(plan),
        )
    };
    let first = plan("n: i64;");
    deliver(open(&first).as_mut(), 1, rows(&first, &[r#"{"n":1}"#]));

    let plans: Vec<Plan> = (0..20).map(|i| plan(&format!("n: i64; c{i}: str;"))).collect();
    harness::at_once(plans, |plan| {
        let d = open(&plan);
        d.prepare(&rows(&plan, &[r#"{"n":2}"#])).expect("its column added");
    });

    let table = catalog.table(std::slice::from_ref(&namespace), "columns");
    let schemas = table["metadata"]["schemas"].as_array().unwrap();
    let current = (schemas.iter())
        .find(|s| s["schema-id"] == table["metadata"]["current-schema-id"])
        .unwrap();
    let mut names: Vec<&str> = (current["fields"].as_array().unwrap().iter())
        .map(|f| f["name"].as_str().unwrap())
        .filter(|name| name.starts_with('c'))
        .collect();
    names.sort();
    let mut added: Vec<String> = (0..20).map(|i| format!("c{i}")).collect();
    added.sort();
    assert_eq!(names, added);
}

/// A role that only creates and writes tables may give one a sort order: as it creates the table, and later on a table
/// that has none. Files written from then on are sorted, and Trino reads their rows.
#[test]
fn live_a_table_gets_the_sort_order_its_rows_name() {
    let name = "live_a_table_gets_the_sort_order_its_rows_name";
    let (Some(catalog), Some(trino)) = (live::iceberg::catalog(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    catalog.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; source: {ip: str}; Object.assign($, json(_raw));",
    )]);
    let listing = |order: &[&str], hosts: &[&str]| {
        let texts: Vec<String> = (hosts.iter())
            .map(|host| format!(r#"{{"host":"{host}","source":{{"ip":"10.0.0.1"}}}}"#))
            .collect();
        let mut rows = rows(&plan, &texts.iter().map(String::as_str).collect::<Vec<_>>());
        for row in &mut rows {
            row.listed = Some(Arc::new(ListedColumns {
                bloom_filters: Vec::new(),
                sort_order: Some(order.iter().map(|c| c.to_string()).collect()),
            }));
        }
        rows
    };
    let writer = catalog.principal(&namespace, &WRITER);
    // Each table's batches, with the order each names, and how many files are then of the table's order.
    for (table, first) in [("created", &["source.ip", "host"][..]), ("given", &[])] {
        let mut d = open(
            &catalog,
            writer.clone(),
            &namespace,
            table,
            &[],
            2,
            harness::record(&plan),
        );
        deliver(d.as_mut(), 1, listing(first, &["c", "a", "b"]));
        deliver(d.as_mut(), 2, listing(&["source.ip", "host"], &["f", "d", "e"]));

        let metadata = catalog.table(std::slice::from_ref(&namespace), table);
        let id = &metadata["metadata"]["default-sort-order-id"];
        let order = (metadata["metadata"]["sort-orders"].as_array().unwrap().iter())
            .find(|order| &order["order-id"] == id)
            .expect("the default sort order");
        assert_eq!(order["fields"].as_array().unwrap().len(), 2, "{table}: {order}");
        let files = read_back(&catalog.s3, &metadata).files;
        let marked = files
            .iter()
            .filter(|f| f.sort_order_id.map(i64::from) == id.as_i64())
            .count();
        assert_eq!(
            (files.len(), marked),
            (2, if first.is_empty() { 1 } else { 2 }),
            "{table}"
        );

        let sql = format!("SELECT host FROM {} ORDER BY host", catalog.in_trino(&namespace, table));
        let read = live::trino_query(&trino, &sql).unwrap_or_else(|e| panic!("Trino reads {table}: {e}"));
        let want: Vec<_> = ["a", "b", "c", "d", "e", "f"]
            .map(|host| [serde_json::json!(host)])
            .into();
        assert_eq!(read, want, "{table}");
    }
}
