//! The Iceberg destination against a real REST catalog: Apache Polaris, keeping its tables in SeaweedFS's S3, as
//! `just live-up` runs them.
//!
//! `io::iceberg`'s unit tests cover the catalog protocol and the table's files against a fake catalog and an in-memory
//! store. This file is the contract with a real one: the destination signs in, creates the table, writes its files with
//! the credentials Polaris vends for it, the catalog takes each commit as a snapshot, and the snapshot's files are in
//! the bucket.
//!
//! Point it at `POLARIS_TEST_URL` and `SEAWEEDFS_TEST_ENDPOINT`. Under `SMELTR_LIVE_TESTS=required` a missing one
//! fails rather than skips.

use crate::harness;
use crate::harness::iceberg_read_back::{self, ReadBack};
use crate::live;

use std::time::Duration;

use smeltr::io::parquet::Columns;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    CatalogSignIn, Compression, DestinationKind, IcebergDestinationConfig, IcebergTable, SecretRef, TableChanges,
};
use smeltr::io::{Destination, OwnedRecord};
use smeltr::plan::compile::Plan;

use live::{POLARIS_BUCKET as BUCKET, Polaris};

/// A destination writing `plan`'s record to `table` of `namespace`, signed in to Polaris as `principal`, a client id and
/// secret. Its files are written with the credentials Polaris vends.
fn open(
    polaris: &Polaris,
    principal: (String, String),
    namespace: &str,
    table: &str,
    partition_by: &[&str],
    format_version: u8,
    plan: &Plan,
) -> Box<dyn Destination> {
    let (client_id, secret) = principal;
    let config = IcebergDestinationConfig {
        other_keys: Default::default(),
        changes: TableChanges::ALL,
        table: IcebergTable {
            catalog: polaris.catalog(),
            warehouse: Some(live::POLARIS_CATALOG.to_string()),
            sign_in: CatalogSignIn::ClientCredentials {
                token_url: None,
                client_id,
                client_secret: SecretRef::LeaderStored {
                    name: "secret".to_string(),
                    version: 1,
                },
                scope: Some(live::POLARIS_SCOPE.to_string()),
            },
            namespace: vec![namespace.to_string()],
            name: table.to_string(),
            storage: None,
        },
        partition_by: partition_by.iter().map(|t| t.to_string()).collect(),
        format_version,
        compression: Compression::Zstd(3),
        in_flight: 2,
        max_object_bytes: 1024 * 1024,
        file_interval: Duration::from_secs(60),
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("secret".to_string(), 1, secret)]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), harness::record(plan))]);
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
    d.prepare(&rows).expect("opened");
    let refused = d.send(batch, &rows).expect("delivered");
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
    let Some(polaris) = live::polaris("live_rows_are_committed_as_snapshots_of_a_table_it_creates") else {
        return;
    };
    let s3 = polaris.s3.as_str();
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));

    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; n: i64; Object.assign($, json(_raw));",
    )]);
    let writer = polaris.principal(&namespace, &live::POLARIS_WRITER);
    let mut d = open(&polaris, writer, &namespace, "access", &["host"], 2, &plan);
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

    let first = polaris.table(std::slice::from_ref(&namespace), "access");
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

    let second = polaris.table(std::slice::from_ref(&namespace), "access");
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
    let listing = ureq::get(format!("{s3}/{BUCKET}?list-type=2&prefix={namespace}/access/data/"))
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

/// A table created at format version 3 holds a variant as Iceberg's, which Trino reads, and its rows have row ids.
#[test]
fn live_a_table_it_creates_at_format_version_3_holds_a_variant_that_trino_reads() {
    let name = "live_a_table_it_creates_at_format_version_3_holds_a_variant_that_trino_reads";
    let (Some(polaris), Some(trino)) = (live::polaris(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "n: i64; doc: variant; Object.assign($, json(_raw));",
    )]);
    let writer = polaris.principal(&namespace, &live::POLARIS_WRITER);
    let mut d = open(&polaris, writer, &namespace, "v3", &[], 3, &plan);
    let texts = [
        r#"{"n":1,"doc":{"user":"ada","tries":2}}"#,
        r#"{"n":2,"doc":{"user":"bob"}}"#,
    ];
    deliver(d.as_mut(), 1, rows(&plan, &texts));

    let table = polaris.table(std::slice::from_ref(&namespace), "v3");
    assert_eq!(table["metadata"]["format-version"], 3);
    assert_eq!(table["metadata"]["next-row-id"], 2);
    let sql = format!("SELECT n, CAST(doc['user'] AS varchar) FROM iceberg.\"{namespace}\".v3 ORDER BY n");
    let read = live::trino_query(&trino, &sql).unwrap_or_else(|e| panic!("Trino reads the table: {e}"));
    let want = [
        [serde_json::json!(1), serde_json::json!("ada")],
        [serde_json::json!(2), serde_json::json!("bob")],
    ];
    assert_eq!(read, want, "the rows Trino reads");
}

/// A table another engine made with columns narrower than the record types them takes the record's rows, each value
/// written as its column's type, and refuses a row whose value its column cannot hold.
#[test]
fn live_a_table_made_with_narrower_columns_takes_rows_as_its_types() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Float32Type, Int32Type, TimestampMicrosecondType};
    use arrow_schema::{DataType as Arrow, TimeUnit};
    let name = "live_a_table_made_with_narrower_columns_takes_rows_as_its_types";
    let Some(polaris) = live::polaris(name) else {
        return;
    };
    let s3 = polaris.s3.as_str();
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    // As Spark makes it: an int, a float, a date and a timestamp without a zone, partitioned by the last two.
    let field =
        |id: i32, name: &str, ty: &str| serde_json::json!({"id": id, "name": name, "required": false, "type": ty});
    let (status, answer) = polaris.call(
        "POST",
        &format!("api/catalog/v1/{}/namespaces/{namespace}/tables", live::POLARIS_CATALOG),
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
    let writer = polaris.principal(&namespace, &live::POLARIS_WRITER);
    let d = open(&polaris, writer, &namespace, "narrow", &[], 2, &plan);

    let texts = [
        r#"{"n":7,"ratio":0.1,"day":"2026-10-30T23:59:59Z","at":"2026-10-30T01:02:03.000004Z"}"#,
        r#"{"n":4000000000,"ratio":1,"day":"2026-10-30T00:00:00Z","at":"2026-10-30T00:00:00Z"}"#,
    ];
    let rows = rows(&plan, &texts);
    d.prepare(&rows).expect("opened");
    let refused = d.send(1, &rows).expect("delivered");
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

    let table = polaris.table(std::slice::from_ref(&namespace), "narrow");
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

/// A destination whose principal may not create its table refuses the rows, naming what Polaris denied, and delivers
/// them once the principal is granted it, without a restart.
#[test]
fn live_a_table_it_may_not_create_is_written_once_it_may() {
    let Some(polaris) = live::polaris("live_a_table_it_may_not_create_is_written_once_it_may") else {
        return;
    };
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    let plan = harness::compile_ok(vec![harness::code(0, "n: i64; Object.assign($, json(_raw));")]);
    let [create, others @ ..] = live::POLARIS_WRITER;
    let writer = polaris.principal(&namespace, &others);
    let d = open(&polaris, writer, &namespace, "t", &[], 2, &plan);

    let rows = rows(&plan, &[r#"{"n":1}"#]);
    d.prepare(&rows).expect("answered");
    let refused = d.send(1, &rows).expect("answered");
    assert!(
        matches!(&refused[..], [r] if r.reason.contains("ForbiddenException") && r.reason.contains(&namespace)),
        "{refused:?}"
    );

    polaris.grant(&namespace, create);
    // The table is opened again at the destination's next commit, which `finish` asks for.
    harness::wait_until("the table to open", Duration::from_secs(90), || {
        d.finish();
        d.poll_completions().expect("answered");
        d.prepare(&rows).expect("answered");
        d.send(2, &rows).expect("answered").is_empty()
    });
    d.finish();
    harness::wait_until("the batch to finish", Duration::from_secs(90), || {
        d.poll_completions().expect("landed").iter().any(|c| c.batch == 2)
    });
    let table = polaris.table(std::slice::from_ref(&namespace), "t");
    assert_eq!(summary(&table)["total-records"], "1");
}

/// Another writer's changes, as a source that reads the table meanwhile sends them. An update marks the rows it
/// changes deleted, so the source sends only the new versions of those rows. A delete and a compaction send nothing.
#[test]
fn live_a_source_sends_what_trino_changes_in_a_table() {
    use crate::harness::table_source;
    let name = "live_a_source_sends_what_trino_changes_in_a_table";
    let (Some(polaris), Some(trino)) = (live::polaris(name), live::trino(name)) else {
        return;
    };
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    let (id, secret) = polaris.principal(&namespace, &["TABLE_READ_DATA"]);
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    const FIELDS: [(&str, &str); 4] = [("id", "i64"), ("host", "str"), ("n", "i64"), ("at", "datetime")];
    // The same in microseconds since the epoch.
    const AT: &str = "timestamp '2026-01-05 09:30:00.250 UTC'";
    const AT_MICROS: i64 = 1_767_605_400_250_000;
    for (version, rewritten) in [(2, "read"), (2, "skip"), (3, "read")] {
        let case = format!("format version {version}, rewritten files {rewritten}");
        let name = format!("changed_{version}_{rewritten}");
        let table = format!("iceberg.\"{namespace}\".{name}");
        query(&format!(
            "CREATE TABLE {table} (id bigint, host varchar, n integer, at timestamp(6) with time zone) \
             WITH (format_version = {version}, partitioning = ARRAY['host'])"
        ));
        query(&format!(
            "INSERT INTO {table} VALUES (1, 'a', 10, {AT}), (2, 'a', 20, {AT}), (3, 'a', 30, {AT}), \
             (4, 'b', NULL, NULL)"
        ));
        let mut config = polaris.source(&id, std::slice::from_ref(&namespace), &name);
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
    let Some(polaris) = live::polaris(name) else { return };
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    let writer = polaris.principal(&namespace, &live::POLARIS_WRITER);
    let plan = |fields: &str| {
        harness::compile_ok(vec![harness::code(
            0,
            &format!("{fields} Object.assign($, json(_raw));"),
        )])
    };
    let (narrow, wide) = (plan("n: i64;"), plan("n: i64; host: str;"));
    let open = |plan: &Plan| open(&polaris, writer.clone(), &namespace, "shared", &[], 2, plan);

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

    let table = polaris.table(std::slice::from_ref(&namespace), "shared");
    assert_eq!(summary(&table)["total-records"], "40", "every row once");
}

/// Twenty workers each add a column of their own to one table at once: each change waits its turn, and none gives up.
#[test]
fn live_twenty_workers_each_add_a_column_at_once() {
    let Some(polaris) = live::polaris("live_twenty_workers_each_add_a_column_at_once") else {
        return;
    };
    let namespace = harness::unique("smeltr");
    polaris.make_namespace(std::slice::from_ref(&namespace));
    let writer = polaris.principal(&namespace, &live::POLARIS_WRITER);
    let plan = |fields: &str| {
        harness::compile_ok(vec![harness::code(
            0,
            &format!("{fields} Object.assign($, json(_raw));"),
        )])
    };
    let open = |plan: &Plan| open(&polaris, writer.clone(), &namespace, "columns", &[], 2, plan);
    let first = plan("n: i64;");
    deliver(open(&first).as_mut(), 1, rows(&first, &[r#"{"n":1}"#]));

    let plans: Vec<Plan> = (0..20).map(|i| plan(&format!("n: i64; c{i}: str;"))).collect();
    harness::at_once(plans, |plan| {
        let d = open(&plan);
        d.prepare(&rows(&plan, &[r#"{"n":2}"#])).expect("its column added");
    });

    let table = polaris.table(std::slice::from_ref(&namespace), "columns");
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
