//! The Delta destination against LocalStack's and SeaweedFS's S3, and through Unity Catalog against LocalStack and the
//! GCS and Azure emulators, as `just live-up` runs them.
//!
//! `io::delta`'s unit tests cover the log, its commits and its checkpoints against an in-memory store. This file is
//! the contract with a real S3 API: a commit is written only where none is, two destinations on one table take turns
//! in its log, and the log's adds name exactly the data files in the bucket.
//!
//! Point it at `S3_TEST_ENDPOINT`, `SEAWEEDFS_TEST_ENDPOINT`, `GCS_TEST_ENDPOINT` and `AZURE_TEST_ENDPOINT`. Under
//! `SMELTR_LIVE_TESTS=required` a missing one fails rather than skips.

use crate::harness;
use crate::live;

use std::time::Duration;

use smeltr::core::time::now_millis;
use smeltr::io::parquet::Columns;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    AccessKey, AwsSignIn, Compression, DeltaDestinationConfig, DeltaTable, DestinationKind, S3Access, SecretRef,
    TableChanges, WrittenRecord,
};
use smeltr::io::{Destination, OwnedRecord};
use smeltr::plan::compile::Plan;

const BUCKET: &str = "delta-live";

/// A name no earlier run used.
fn unique(prefix: &str) -> String {
    format!(
        "{prefix}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

fn stored(name: &str) -> SecretRef {
    SecretRef::LeaderStored {
        name: name.to_string(),
        version: 1,
    }
}

/// A destination writing `written` to the table at `root` in the bucket at `s3`.
fn s3_table(s3: &str, root: &str, partition_by: &[&str], written: impl Into<WrittenRecord>) -> Box<dyn Destination> {
    let config = DeltaDestinationConfig {
        other_keys: Default::default(),
        changes: TableChanges::ALL,
        table: DeltaTable {
            location: format!("s3://{BUCKET}/{root}"),
            unity_catalog: None,
            storage: S3Access {
                region: Some("us-east-1".to_string()),
                endpoint: Some(s3.to_string()),
                auth_endpoint: None,
                sign_in: AwsSignIn::Key(AccessKey {
                    id: stored("key-id"),
                    secret: stored("key"),
                }),
            },
        },
        partition_by: partition_by.iter().map(|t| t.to_string()).collect(),
        sort_order: Vec::new(),
        compression: Compression::Zstd(3),
        in_flight: 2,
        max_object_bytes: 1024 * 1024,
        file_interval: Duration::from_secs(60),
        listed: Default::default(),
        comment: None,
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("key-id".to_string(), 1, "test".to_string()),
        ("key".to_string(), 1, "test".to_string()),
    ]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), written.into())]);
    smeltr::io::build_destination(
        &crate::harness::destination(DestinationKind::Delta(config)),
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
    let landed = harness::wait_for("its completion", Duration::from_secs(90), || {
        (d.poll_completions().expect("landed").into_iter()).find(|c| c.batch == batch)
    })
    .unwrap();
    assert!(landed.rejections.is_empty(), "{:?}", landed.rejections);
}

/// The keys under `prefix` in the bucket, sorted.
fn keys(s3: &str, prefix: &str) -> Vec<String> {
    let listing = ureq::get(format!("{s3}/{BUCKET}?list-type=2&prefix={prefix}"))
        .call()
        .expect("listed")
        .body_mut()
        .read_to_string()
        .unwrap();
    let mut keys: Vec<String> = listing
        .split("<Key>")
        .skip(1)
        .map(|k| k[..k.find("</Key>").unwrap()].to_string())
        .collect();
    keys.sort();
    keys
}

fn read(s3: &str, key: &str) -> String {
    ureq::get(format!("{s3}/{BUCKET}/{key}"))
        .call()
        .expect("read")
        .body_mut()
        .read_to_string()
        .unwrap()
}

/// Each JSON line of commit `version` of the table at `root`.
fn commit(s3: &str, root: &str, version: u64) -> Vec<serde_json::Value> {
    read(s3, &format!("{root}/_delta_log/{version:020}.json"))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// A table that keeps no log entry for longer than its newest checkpoint needs loses the entries before the checkpoint
/// that the worker of a due commit writes, and is still read whole.
#[test]
fn live_the_log_before_a_new_checkpoint_is_deleted_once_it_expires() {
    live::each_s3(
        "live_the_log_before_a_new_checkpoint_is_deleted_once_it_expires",
        |s3| {
            live::bucket(s3, BUCKET);
            let root = unique("cleaned");
            let plan = harness::compile_ok(vec![harness::code(0, "n: i64; Object.assign($, json(_raw));")]);
            let mut d = s3_table(s3, &root, &[], harness::record(&plan));
            d.prepare(&rows(&plan, &[r#"{"n":0}"#])).expect("the table made");
            let mut set = commit(s3, &root, 0);
            set.retain(|action| action.get("metaData").is_some());
            for (property, value) in [
                ("checkpointInterval", "3"),
                ("logRetentionDuration", "interval 0 seconds"),
            ] {
                set[0]["metaData"]["configuration"][format!("delta.{property}")] = value.into();
            }
            ureq::put(format!("{s3}/{BUCKET}/{root}/_delta_log/{:020}.json", 1))
                .send(set[0].to_string())
                .expect("the properties set");
            for n in 2..=4 {
                deliver(d.as_mut(), n, rows(&plan, &[&format!(r#"{{"n":{n}}}"#)]));
            }
            live::maintain_in(&root, smeltr::io::table::Maintenance::EveryMinute);
            let log = keys(s3, &format!("{root}/_delta_log/"));
            let names: Vec<&str> = log.iter().map(|key| key.rsplit('/').next().unwrap()).collect();
            assert!(names.contains(&"00000000000000000004.checkpoint.parquet"), "{names:?}");
            assert!(!names.contains(&"00000000000000000003.json"), "{names:?}");
            deliver(d.as_mut(), 5, rows(&plan, &[r#"{"n":5}"#]));
            assert!(!commit(s3, &root, 5).is_empty());
        },
    );
}

/// The destination creates a plain table from the route's record, and each commit is the log's next entry, its adds
/// naming the files in the bucket under the record's own column names. A second destination on the table takes its
/// turn in the same log.
#[test]
fn live_rows_are_committed_to_a_delta_log_it_creates() {
    live::each_s3("live_rows_are_committed_to_a_delta_log_it_creates", |s3| {
        live::bucket(s3, BUCKET);
        let root = unique("access");

        let plan = harness::compile_ok(vec![harness::code(
            0,
            "host: str; n: i64; Object.assign($, json(_raw));",
        )]);
        let build = || s3_table(s3, &root, &["host"], harness::record(&plan));
        let mut d = build();
        let rows = |texts: &[&str]| rows(&plan, texts);
        deliver(
            d.as_mut(),
            1,
            rows(&[
                r#"{"host":"a","n":1}"#,
                r#"{"host":"b","n":2}"#,
                r#"{"host":"a","n":3}"#,
            ]),
        );

        let created = commit(s3, &root, 0);
        let protocol = &created.iter().find(|a| a.get("protocol").is_some()).unwrap()["protocol"];
        assert_eq!(
            *protocol,
            serde_json::json!({"minReaderVersion": 1, "minWriterVersion": 2})
        );
        let metadata = &created.iter().find(|a| a.get("metaData").is_some()).unwrap()["metaData"];
        assert_eq!(metadata["partitionColumns"], serde_json::json!(["host"]));
        let first = commit(s3, &root, 1);
        let adds: Vec<&serde_json::Value> = first.iter().filter_map(|a| a.get("add")).collect();
        assert_eq!(adds.len(), 2, "one file per host: {first:?}");
        assert!(
            adds.iter().all(|a| a["path"].as_str().unwrap().starts_with("host=")),
            "{adds:?}"
        );
        let stats: serde_json::Value = serde_json::from_str(adds[0]["stats"].as_str().unwrap()).unwrap();
        assert!(stats["numRecords"].as_u64().unwrap() >= 1, "{stats}");
        let txn = &first.iter().find(|a| a.get("txn").is_some()).unwrap()["txn"];
        assert_eq!(txn["version"], 1, "{txn}");

        // A second destination on the table: each commit lands on the other's, in one log with no gap.
        let mut other = build();
        for batch in 2..12 {
            let d = if batch % 2 == 0 { d.as_mut() } else { other.as_mut() };
            let host = if batch % 2 == 0 { "c" } else { "d" };
            deliver(d, batch, rows(&[&format!(r#"{{"host":"{host}","n":{batch}}}"#)]));
        }
        let log = keys(s3, &format!("{root}/_delta_log/"));
        let commits: Vec<&String> = log
            .iter()
            .filter(|k| k.ends_with(".json") && !k.contains(".checkpoint."))
            .collect();
        assert_eq!(commits.len(), 12, "commit 0 and eleven of rows: {log:?}");
        live::maintain_in(&root, smeltr::io::table::Maintenance::EveryMinute);
        let compacted = "00000000000000000000.00000000000000000009.compacted.json";
        let log = keys(s3, &format!("{root}/_delta_log/"));
        assert!(log.iter().any(|k| k.ends_with(compacted)), "{log:?}");

        // The log's adds are the data files in the bucket.
        let mut named = Vec::new();
        for version in 1..=11 {
            for action in commit(s3, &root, version) {
                if let Some(path) = action["add"]["path"].as_str() {
                    named.push(format!("{root}/{path}"));
                }
            }
        }
        named.sort();
        let files: Vec<String> = keys(s3, &format!("{root}/"))
            .into_iter()
            .filter(|k| !k.contains("/_delta_log/"))
            .collect();
        assert_eq!(named, files);
    });
}

/// A Databricks workspace on 127.0.0.1 whose Unity Catalog places `catalog.web.access` at `location`, any other
/// `catalog.web.<name>` but `gone`, which it does not hold, at `location_<name>`, and vends `vended` for them, with an
/// expiry, to every caller, until the test ends.
fn workspace(location: String, vended: serde_json::Value) -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let mut reader = BufReader::new(conn.unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let Some((name, value)) = header.trim_end().split_once(':') else {
                    break;
                };
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let in_an_hour = now_millis() + 3_600_000;
            let body = if line.starts_with("POST /oidc/v1/token") {
                serde_json::json!({"access_token": "t", "expires_in": 3600})
            } else if let Some(name) = line.strip_prefix("GET /api/2.1/unity-catalog/tables/catalog.web.") {
                let name = name.split(' ').next().unwrap();
                if name == "gone" {
                    let body = r#"{"error_code":"TABLE_DOES_NOT_EXIST","message":"no table catalog.web.gone"}"#;
                    let mut conn = reader.into_inner();
                    write!(
                        conn,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .unwrap();
                    continue;
                }
                serde_json::json!({
                    "table_id": format!("6f1c-{name}"),
                    "table_type": "EXTERNAL",
                    "data_source_format": "DELTA",
                    "storage_location": match name {
                        "access" => location.clone(),
                        _ => format!("{location}_{name}"),
                    },
                })
            } else {
                let mut credentials = vended.clone();
                credentials["expiration_time"] = in_an_hour.into();
                credentials
            }
            .to_string();
            let mut conn = reader.into_inner();
            write!(
                conn,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    url
}

/// LocalStack's keys, as Unity Catalog vends AWS credentials.
fn localstack_keys() -> serde_json::Value {
    serde_json::json!({
        "aws_temp_credentials": {"access_key_id": "test", "secret_access_key": "test", "session_token": "x"},
    })
}

/// Writes a row to the Unity Catalog table at `location`, its store reached at `endpoint` and signed with `vended`,
/// what the workspace vends.
fn write_through_unity(location: String, endpoint: &str, vended: serde_json::Value) {
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "host: str; n: i64; Object.assign($, json(_raw));",
    )]);
    let record = harness::record(&plan);
    let config = DeltaDestinationConfig {
        other_keys: Default::default(),
        changes: TableChanges::ALL,
        table: DeltaTable {
            location: String::new(),
            unity_catalog: Some(smeltr::io::settings::UnityCatalogTable {
                workspace: workspace(location, vended),
                table: "catalog.web.access".to_string(),
                client_id: "app".to_string(),
                client_secret: stored("client-secret"),
            }),
            storage: S3Access {
                region: Some("us-east-1".to_string()),
                endpoint: Some(endpoint.to_string()),
                auth_endpoint: None,
                sign_in: AwsSignIn::Host,
            },
        },
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        compression: Compression::Zstd(3),
        in_flight: 2,
        max_object_bytes: 1024 * 1024,
        file_interval: Duration::from_secs(60),
        listed: Default::default(),
        comment: None,
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("client-secret".to_string(), 1, "s3cr3t".to_string())]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), record.into())]);
    let mut d = smeltr::io::build_destination(
        &crate::harness::destination(DestinationKind::Delta(config)),
        &crate::harness::queue_account(),
        metrics,
        &secrets,
        Some(&records),
    )
    .expect("built");
    let chunk = harness::cut(&plan, &[r#"{"host":"a","n":1}"#]);
    let rows = vec![OwnedRecord {
        payload: smeltr::plan::config::Payload::Record,
        columns: Some(Columns { chunk, row: 0 }),
        record_of: Some(smeltr::io::RecordOf::Route(0)),
        ..OwnedRecord::default()
    }];
    deliver(d.as_mut(), 1, rows);
}

/// Of `names`, the table's first commit and its one data file under `root`.
fn one_commit_and_one_file(root: &str, names: &[String]) {
    let commit = format!("{root}/_delta_log/{:020}.json", 1);
    assert!(names.contains(&commit), "{names:?}");
    let files: Vec<_> = names.iter().filter(|n| n.ends_with(".parquet")).collect();
    assert_eq!(files.len(), 1, "{names:?}");
}

/// A table reached through Unity Catalog is found at the location it names and written with the credentials it vends:
/// no bucket key is configured.
#[test]
fn live_a_unity_catalog_table_is_written_with_the_credentials_it_vends() {
    let Some(s3) = live::s3("live_a_unity_catalog_table_is_written_with_the_credentials_it_vends") else {
        return;
    };
    live::bucket(&s3, BUCKET);
    let root = unique("unity");
    write_through_unity(format!("s3://{BUCKET}/{root}"), &s3, localstack_keys());

    let added: Vec<String> = commit(&s3, &root, 1)
        .iter()
        .filter_map(|a| a.get("add"))
        .map(|add| format!("{root}/{}", add["path"].as_str().unwrap()))
        .collect();
    assert_eq!(added.len(), 1, "{added:?}");
    assert!(keys(&s3, &root).contains(&added[0]), "{added:?}");
}

/// A Unity Catalog table in Cloud Storage is written with the token Unity Catalog vends for it.
#[test]
fn live_a_unity_catalog_table_in_gcs_is_written_with_the_token_it_vends() {
    let Some(gcs) = live::gcs("live_a_unity_catalog_table_in_gcs_is_written_with_the_token_it_vends") else {
        return;
    };
    let (bucket, root) = (unique("delta"), unique("unity"));
    ureq::post(format!("{gcs}/storage/v1/b?project=smeltr"))
        .send_json(serde_json::json!({ "name": bucket }))
        .expect("bucket made");
    let token = serde_json::json!({"gcp_oauth_token": {"oauth_token": "ya29.live"}});
    write_through_unity(format!("gs://{bucket}/{root}"), &gcs, token);

    let listing: serde_json::Value = ureq::get(format!("{gcs}/storage/v1/b/{bucket}/o?prefix={root}/"))
        .call()
        .expect("listed")
        .body_mut()
        .read_json()
        .unwrap();
    let names: Vec<String> = (listing["items"].as_array().unwrap().iter())
        .map(|o| o["name"].as_str().unwrap().to_string())
        .collect();
    one_commit_and_one_file(&root, &names);
}

/// A Unity Catalog table in Azure Blob Storage is written with the SAS token Unity Catalog vends for it.
#[test]
fn live_a_unity_catalog_table_in_azure_is_written_with_the_sas_token_it_vends() {
    let Some(azure) = live::azure("live_a_unity_catalog_table_in_azure_is_written_with_the_sas_token_it_vends") else {
        return;
    };
    use crate::store_access::{AZURE_ACCOUNT, AZURE_SAS};
    let (container, root) = (unique("delta").replace('_', "-"), unique("unity"));
    ureq::put(format!("{azure}/{container}?restype=container&{AZURE_SAS}"))
        .send_empty()
        .expect("container made");
    let sas = serde_json::json!({"azure_user_delegation_sas": {"sas_token": AZURE_SAS}});
    let location = format!("abfss://{container}@{AZURE_ACCOUNT}.dfs.core.windows.net/{root}");
    write_through_unity(location, &azure, sas);

    let listing = ureq::get(format!(
        "{azure}/{container}?restype=container&comp=list&prefix={root}/&{AZURE_SAS}"
    ))
    .call()
    .expect("listed")
    .body_mut()
    .read_to_string()
    .unwrap();
    let names: Vec<String> = (listing.split("<Name>").skip(1))
        .map(|n| n[..n.find("</Name>").unwrap()].to_string())
        .collect();
    one_commit_and_one_file(&root, &names);
}

/// Rows name Unity Catalog tables (`__destination.table`): each table a row names is opened as its first row comes and
/// holds exactly its rows, a row naming the default table goes to it, and a table Unity Catalog does not hold refuses
/// its rows.
#[test]
fn live_rows_naming_unity_catalog_tables_are_each_written_to_their_own() {
    let Some(s3) = live::s3("live_rows_naming_unity_catalog_tables_are_each_written_to_their_own") else {
        return;
    };
    live::bucket(&s3, BUCKET);
    let root = unique("tables");
    let plan = harness::compile_ok(vec![harness::code(0, "n: i64; Object.assign($, json(_raw));")]);
    let record = harness::record(&plan);
    let config = DeltaDestinationConfig {
        other_keys: Default::default(),
        changes: TableChanges::ALL,
        table: DeltaTable {
            location: String::new(),
            unity_catalog: Some(smeltr::io::settings::UnityCatalogTable {
                workspace: workspace(format!("s3://{BUCKET}/{root}"), localstack_keys()),
                table: "catalog.web.access".to_string(),
                client_id: "app".to_string(),
                client_secret: stored("client-secret"),
            }),
            storage: S3Access {
                region: Some("us-east-1".to_string()),
                endpoint: Some(s3.clone()),
                auth_endpoint: None,
                sign_in: AwsSignIn::Host,
            },
        },
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        compression: Compression::Zstd(3),
        in_flight: 2,
        max_object_bytes: 1024 * 1024,
        file_interval: Duration::from_secs(60),
        listed: Default::default(),
        comment: None,
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("client-secret".to_string(), 1, "s3cr3t".to_string())]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), record.into())]);
    let d = smeltr::io::build_destination(
        &crate::harness::destination(DestinationKind::Delta(config)),
        &crate::harness::queue_account(),
        metrics,
        &secrets,
        Some(&records),
    )
    .expect("built");
    let named = [
        None,
        Some("catalog.web.other"),
        Some("catalog.web.access"),
        Some("catalog.web.gone"),
        Some("catalog.web.other"),
    ];
    let texts: Vec<String> = (0..named.len()).map(|n| format!(r#"{{"n":{n}}}"#)).collect();
    let chunk = harness::cut(&plan, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let rows: Vec<OwnedRecord> = (named.iter().zip(0u32..))
        .map(|(table, row)| OwnedRecord {
            payload: smeltr::plan::config::Payload::Record,
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            placement: table.map(str::to_string),
            record_of: Some(smeltr::io::RecordOf::Route(0)),
            ..OwnedRecord::default()
        })
        .collect();
    assert!(
        matches!(d.send(1, &rows), Err(smeltr::io::Unsent::Waits)),
        "the named tables are opened first"
    );
    let refused = harness::fake::hand_over(&*d, 1, &rows).expect("delivered");
    let refused: Vec<(usize, &str)> = refused.iter().map(|r| (r.doc, r.reason.as_str())).collect();
    assert!(
        refused.len() == 1 && refused[0].0 == 3 && refused[0].1.contains("TABLE_DOES_NOT_EXIST"),
        "{refused:?}"
    );
    d.finish();
    harness::wait_for("its completion", Duration::from_secs(90), || {
        (d.poll_completions().expect("landed").into_iter()).find(|c| c.batch == 1)
    })
    .unwrap();

    // Each table's adds, read from its log: the default one's in version 1, after the commit that created it, and so
    // the other's.
    let rows_in = |root: &str| -> i64 {
        (commit(&s3, root, 1).iter())
            .filter_map(|a| a.get("add"))
            .map(|add| {
                let stats: serde_json::Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
                stats["numRecords"].as_i64().unwrap()
            })
            .sum()
    };
    assert_eq!(
        rows_in(&root),
        2,
        "the row naming no table and the one naming the default"
    );
    assert_eq!(rows_in(&format!("{root}_other")), 2);
    assert!(
        keys(&s3, &format!("{root}_gone")).is_empty(),
        "nothing of a table Unity Catalog does not hold"
    );
}

/// Trino shows the descriptions in a pipeline's schemas as the comments of the table's columns, and its rows' table
/// description as the table's comment.
#[test]
fn live_trino_shows_the_descriptions_of_a_tables_fields_as_comments() {
    let name = "live_trino_shows_the_descriptions_of_a_tables_fields_as_comments";
    let (Some(trino), Some(s3)) = (live::trino(name), live::seaweedfs(name)) else {
        return;
    };
    live::bucket(&s3, BUCKET);
    let table = unique("described");
    let body = r#"host: str; own: str; Object.assign($, json(_raw));"#;
    let plan = harness::compile_ok(vec![harness::code(0, body)]);
    let written = harness::described(&plan, &[("host", "The machine's name.")]);
    let mut d = s3_table(&s3, &table, &[], written);
    let mut sent = rows(&plan, &[r#"{"host":"a","own":"b"}"#]);
    sent[0].table_description = Some("Logins".into());
    deliver(d.as_mut(), 1, sent);
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    query("CREATE SCHEMA IF NOT EXISTS delta.described");
    query(&format!(
        "CALL delta.system.register_table(schema_name => 'described', table_name => '{table}', \
         table_location => 's3://{BUCKET}/{table}')"
    ));
    let name = format!("delta.described.{table}");
    assert_eq!(live::trino_table_comment(&trino, &name), "Logins");
    let comments = live::trino_comments(&trino, &name);
    assert_eq!(comments["host"], "The machine's name.");
    assert_eq!(comments["own"], "");
    let counted = query(&format!("SELECT count(*) FROM delta.described.{table}"));
    assert_eq!(counted[0][0], 1);
}

/// Another writer's changes, as a source that reads the table meanwhile sends them. Without row tracking, an update
/// that rewrites a file sends its other rows again, or with `skip` nothing; one that marks rows deleted sends the new
/// rows only, and so does one that writes change data files. A delete and a compaction send nothing.
#[test]
fn live_a_source_sends_what_trino_changes_in_a_table() {
    use crate::harness::table_source;
    let name = "live_a_source_sends_what_trino_changes_in_a_table";
    let (Some(trino), Some(s3)) = (live::trino(name), live::seaweedfs(name)) else {
        return;
    };
    live::bucket(&s3, BUCKET);
    let query = |sql: &str| live::trino_query(&trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    query("CREATE SCHEMA IF NOT EXISTS delta.source");
    const FIELDS: [(&str, &str); 4] = [("id", "i64"), ("host", "str"), ("n", "i64"), ("at", "datetime")];
    // Trino stores it in milliseconds with no zone. The same in microseconds since the epoch.
    const AT: &str = "timestamp '2026-01-05 09:30:00.250 UTC'";
    const AT_MICROS: i64 = 1_767_605_400_250_000;
    for (vectors, mapping, change_data, rewritten, updated) in [
        (true, "name", false, "read", vec![2]),
        (false, "none", false, "read", vec![1, 2, 3]),
        (false, "id", false, "skip", vec![]),
        (false, "none", true, "read", vec![2]),
        (false, "id", true, "skip", vec![2]),
    ] {
        let case = format!(
            "deletion vectors {vectors}, column mapping {mapping}, change data feed {change_data}, rewritten files \
             {rewritten}"
        );
        let table = unique("changed");
        query(&format!(
            "CREATE TABLE delta.source.{table} (id bigint, host varchar, n integer, at timestamp(3) with time zone) WITH (\
             location = 's3://{BUCKET}/{table}', partitioned_by = ARRAY['host'], \
             deletion_vectors_enabled = {vectors}, column_mapping_mode = '{mapping}', \
             change_data_feed_enabled = {change_data}, checkpoint_interval = 1)"
        ));
        query(&format!(
            "INSERT INTO delta.source.{table} VALUES (1, 'a', 10, {AT}), (2, 'a', 20, {AT}), (3, 'a', 30, {AT}), \
             (4, 'b', NULL, NULL)"
        ));
        let config = serde_json::json!({"location": format!("s3://{BUCKET}/{table}"), "rewrittenFiles": rewritten});
        let mut source = table_source::open(table_source::delta(&s3, config), &FIELDS, "earliest", "");
        let mut next = |rows: usize| {
            let mut read = table_source::read(source.as_mut(), &FIELDS, rows, Duration::from_secs(60));
            read.sort_by_key(|row| row[0].as_i64());
            read
        };
        let ids = |rows: &[Vec<serde_json::Value>]| rows.iter().map(|r| r[0].as_i64().unwrap()).collect::<Vec<_>>();
        let first = next(4);
        assert_eq!(
            serde_json::json!(first[1]),
            serde_json::json!([2, "a", 20, AT_MICROS]),
            "{case}"
        );
        assert_eq!(
            serde_json::json!(first[3]),
            serde_json::json!([4, "b", null, null]),
            "{case}"
        );
        assert_eq!(first.len(), 4, "{case}: {first:?}");

        query(&format!("UPDATE delta.source.{table} SET n = 21 WHERE id = 2"));
        query(&format!("INSERT INTO delta.source.{table} VALUES (5, 'c', 50, {AT})"));
        let changed = next(updated.len() + 1);
        assert_eq!(ids(&changed), [updated, vec![5]].concat(), "{case}: {changed:?}");
        assert!(
            changed.iter().all(|row| row[0] != 2 || row[2] == 21),
            "{case}: {changed:?}"
        );

        query(&format!("DELETE FROM delta.source.{table} WHERE id = 4"));
        query(&format!("INSERT INTO delta.source.{table} VALUES (6, 'c', 60, {AT})"));
        query(&format!("ALTER TABLE delta.source.{table} EXECUTE optimize"));
        query(&format!("INSERT INTO delta.source.{table} VALUES (7, 'c', 70, {AT})"));
        let last = next(2);
        assert_eq!(ids(&last), [6, 7], "{case}: {last:?}");
        query(&format!("DROP TABLE delta.source.{table}"));
    }
}

/// Twenty workers start on a table that is not there yet, and later a configuration that adds a column reaches ten
/// more while ten of the first still commit. A log takes one commit at a time, so each worker's lands after others' do.
#[test]
fn live_twenty_workers_create_a_table_change_it_and_commit_at_once() {
    live::each_s3(
        "live_twenty_workers_create_a_table_change_it_and_commit_at_once",
        |s3| {
            live::bucket(s3, BUCKET);
            let root = unique("shared");
            let plan = |fields: &str| {
                harness::compile_ok(vec![harness::code(
                    0,
                    &format!("{fields} Object.assign($, json(_raw));"),
                )])
            };
            let (narrow, wide) = (plan("n: i64;"), plan("n: i64; host: str;"));
            let open = |plan: &Plan| s3_table(s3, &root, &[], harness::record(plan));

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

            let versions = keys(s3, &format!("{root}/_delta_log/"))
                .into_iter()
                .filter(|k| k.ends_with(".json"))
                .count() as u64;
            let files = (0..versions)
                .flat_map(|v| commit(s3, &root, v))
                .filter(|a| a.get("add").is_some())
                .count();
            assert_eq!(files, 40, "every row once, one to a file");
        },
    );
}

/// Twenty workers each add a column of their own to one table at once: each change waits its turn, and none gives up.
#[test]
fn live_twenty_workers_each_add_a_column_at_once() {
    live::each_s3("live_twenty_workers_each_add_a_column_at_once", |s3| {
        live::bucket(s3, BUCKET);
        let root = unique("columns");
        let plan = |fields: &str| {
            harness::compile_ok(vec![harness::code(
                0,
                &format!("{fields} Object.assign($, json(_raw));"),
            )])
        };
        let first = plan("n: i64;");
        let mut d = s3_table(s3, &root, &[], harness::record(&first));
        deliver(d.as_mut(), 1, rows(&first, &[r#"{"n":1}"#]));

        let plans: Vec<Plan> = (0..20).map(|i| plan(&format!("n: i64; c{i}: str;"))).collect();
        harness::at_once(plans, |plan| {
            let d = s3_table(s3, &root, &[], harness::record(&plan));
            d.prepare(&rows(&plan, &[r#"{"n":2}"#])).expect("its column added");
        });

        let versions = keys(s3, &format!("{root}/_delta_log/"))
            .into_iter()
            .filter(|k| k.ends_with(".json") && !k.contains(".compacted."))
            .count() as u64;
        let schema = (0..versions)
            .flat_map(|v| commit(s3, &root, v))
            .filter_map(|a| Some(a.get("metaData")?["schemaString"].as_str()?.to_string()))
            .next_back()
            .unwrap();
        for i in 0..20 {
            assert!(schema.contains(&format!(r#""name":"c{i}""#)), "c{i} in {schema}");
        }
    });
}
