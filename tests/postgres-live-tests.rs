//! The SQL source against a real PostgreSQL, as `just live-up` runs it: each mode's polls, the progress a commit
//! moves and a resume from it, the read-only transaction every statement runs in, and what the database describes
//! and plans.
//!
//! The source signs in as `smeltr_reader`, which may only SELECT. The tests write as `smeltr`, the database's owner,
//! each into tables of its own, so a rerun against services left up starts clean.
//!
//! Point it at `POSTGRES_TEST_HOST`. Under `SMELTR_LIVE_TESTS=required` a missing one fails rather than skips.

use crate::harness::{
    self,
    fake::{self, Batches},
};
use crate::live;

use std::sync::Arc;
use std::time::Duration;

use smeltr::core::column::DataType;
use smeltr::io::parquet::Columns;
use smeltr::io::postgres::{PostgresConnection, PostgresDriver};
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{DestinationKind, PostgresDestinationConfig, Records};
use smeltr::io::settings::{SecretRef, Tls};
use smeltr::io::sql::{Dialect, Poll, Query, ReadFrom, Settle, Statement};
use smeltr::io::sql_connection::Encrypted;
use smeltr::io::sql_source::{Driver, Mode, Position, SqlSource, SqlSourceConfig, Start, Verdict};
use smeltr::io::trust::Side;
use smeltr::io::values::Value;
use smeltr::io::{Destination, OwnedRecord, Progress, RecordObject, RecordOf, Source, SourceRecord, Unsent};
use smeltr::plan::fields::SourceMeta;

pub(crate) const OWNER: &str = "smeltr";
pub(crate) const READER: &str = "smeltr_reader";
pub(crate) const PASSWORD: &str = "smeltr-live-1";
pub(crate) const DATABASE: &str = "smeltr";
const PLACE: &str = "postgres-live";

/// A table name no earlier run used.
pub(crate) fn unique(prefix: &str) -> String {
    format!(
        "{prefix}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}

/// A driver signed in as `user`, its password a stored secret, in the clear.
fn driver(host: &str, port: u16, user: &str) -> PostgresDriver {
    driver_with(host, port, user, Encrypted::Disable, None)
}

/// A driver signed in as `user` under `encrypted`, trusting `authorities` (PEM) alone when given, the default roots
/// otherwise.
fn driver_with(host: &str, port: u16, user: &str, encrypted: Encrypted, authorities: Option<String>) -> PostgresDriver {
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("postgres-password".to_string(), 1, PASSWORD.to_string())]);
    let connection = PostgresConnection {
        host: host.to_string(),
        port,
        database: DATABASE.to_string(),
        user: user.to_string(),
        password: Some(SecretRef::LeaderStored {
            name: "postgres-password".to_string(),
            version: 1,
        }),
        encrypted,
    };
    let tls = authorities.map(|authorities| Tls {
        of: "source \"pg\"".to_string(),
        certificate: None,
        authorities: Some(authorities),
        trust_public: false,
        side: Side::Client,
        senders: Default::default(),
    });
    PostgresDriver::new(connection, tls.as_ref(), &secrets).expect("a driver")
}

/// The database's owner, for writing the rows a source reads.
pub(crate) struct Owner {
    runtime: tokio::runtime::Runtime,
    client: tokio_postgres::Client,
}

impl Owner {
    pub(crate) fn connect(host: &str, port: u16) -> Owner {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let config = format!("host={host} port={port} dbname={DATABASE} user={OWNER} password={PASSWORD}");
        let client = runtime.block_on(async {
            let (client, connection) = tokio_postgres::connect(&config, tokio_postgres::NoTls)
                .await
                .expect("the owner signs in");
            tokio::spawn(connection);
            client
        });
        Owner { runtime, client }
    }

    pub(crate) fn run(&self, sql: &str) {
        self.runtime
            .block_on(self.client.batch_execute(sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// The first column of the first row `sql` returns, as text.
    pub(crate) fn one(&self, sql: &str) -> String {
        let messages = self
            .runtime
            .block_on(self.client.simple_query(sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        messages
            .iter()
            .find_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).expect("a value").to_string()),
                _ => None,
            })
            .expect("a row")
    }

    /// Makes `table` with `columns` and lets the reader read it.
    fn table(&self, table: &str, columns: &str) {
        self.run(&format!(
            "CREATE TABLE {table} ({columns}); GRANT SELECT ON {table} TO {READER};"
        ));
    }
}

fn config(query: &str, mode: Mode, fields: &[(&str, DataType)]) -> SqlSourceConfig {
    SqlSourceConfig {
        query: Query::parse(query, Dialect::Postgres).expect("a query"),
        mode,
        fields: fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(),
        poll_interval: Duration::from_millis(100),
        batch: 100,
        place: Arc::from(PLACE),
    }
}

fn source(host: &str, port: u16, config: SqlSourceConfig) -> SqlSource<PostgresDriver> {
    SqlSource::new(
        driver(host, port, READER),
        config,
        &smeltr::memory_bank::MemoryBank::new(0),
        &crate::harness::ledgers(),
    )
}

/// Polls until records come, failing on a poll that errs or on none within the deadline.
fn records(source: &mut dyn Source) -> Batches {
    harness::wait_for("records", Duration::from_secs(30), || {
        let got = fake::poll(source, 10_000, usize::MAX, Duration::from_millis(50)).expect("a poll");
        if let Some(e) = source.connection_error() {
            panic!("the poll failed: {e}");
        }
        (!got.is_empty()).then_some(got)
    })
    .unwrap()
}

/// Polls, each poll sending nothing, as `quiet` says, until one fails, and answers its error.
fn failure(source: &mut dyn Source, quiet: &str) -> String {
    harness::wait_for("a poll to fail", Duration::from_secs(30), || {
        let got = fake::poll(source, 10_000, usize::MAX, Duration::from_millis(50)).expect("a poll");
        assert!(got.is_empty(), "{quiet}");
        source.connection_error()
    })
    .unwrap()
}

/// Marks every batch of `read` done.
fn commit(source: &mut SqlSource<PostgresDriver>, read: &Batches) {
    source.commit(&read.ids).expect("committed");
}

/// Each record's object, as a pipeline with no steps would see it.
fn objects(fields: &[(&str, DataType)], records: &[SourceRecord]) -> Vec<RecordObject> {
    let meta = SourceMeta::NONE
        .declaring(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect())
        .expect("a record");
    records.iter().map(|r| meta.record_object(r)).collect()
}

fn ids(objects: &[RecordObject]) -> Vec<i64> {
    objects.iter().map(|o| o["id"].as_i64().expect("an id")).collect()
}

#[test]
fn incrementing_reads_typed_rows_in_order_and_resumes_past_the_last_committed() {
    let Some((host, port)) =
        live::postgres("incrementing_reads_typed_rows_in_order_and_resumes_past_the_last_committed")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("incrementing");
    owner.table(
        &table,
        "id bigint PRIMARY KEY, name text, stamp timestamptz, amount numeric, doc jsonb, ok boolean",
    );
    owner.run(&format!(
        "INSERT INTO {table} VALUES
           (2, 'b', '2024-01-02T03:04:05Z', 12.5, '{{\"a\": 1, \"b\": [\"x\"]}}', true),
           (1, 'a', '2024-01-01T00:00:00Z', 1, '{{}}', false),
           (3, 'c', NULL, NULL, NULL, NULL);"
    ));
    let fields = [
        ("id", DataType::I64),
        ("name", DataType::Str),
        ("stamp", DataType::DateTime),
        ("amount", DataType::Str),
        ("doc", DataType::Variant),
        ("ok", DataType::Bool),
    ];
    let mode = Mode::Incrementing(Position {
        columns: vec!["id".to_string()],
        settle: None,
        start: Start::Beginning,
    });
    let query = format!("SELECT id, name, stamp, amount, doc, ok FROM {table}");
    let mut first = source(&host, port, config(&query, mode.clone(), &fields));

    let read = records(&mut first);
    let rows = objects(&fields, &read);
    assert_eq!(ids(&rows), [1, 2, 3], "in the position's order");
    let two = &rows[1];
    assert_eq!(two["name"], "b");
    assert!(
        two["stamp"]
            .as_str()
            .is_some_and(|t| t.starts_with("2024-01-02T03:04:05")),
        "a timestamptz is a time: {two:?}"
    );
    assert_eq!(two["amount"], "12.5", "a numeric read into text keeps its digits");
    assert_eq!(
        two["doc"],
        serde_json::json!({"a": 1, "b": ["x"]}),
        "jsonb is a variant"
    );
    assert_eq!(two["ok"], true);
    assert_eq!(rows[0]["ok"], false);
    assert!(
        !rows[2].contains_key("stamp") && !rows[2].contains_key("doc"),
        "a null is left out"
    );

    assert_eq!(first.take_progress(), None, "nothing committed, nothing reached");
    commit(&mut first, &read);
    let progress = first.take_progress().expect("progress");
    let cursor: serde_json::Value = serde_json::from_str(progress.cursor.as_deref().expect("a cursor")).unwrap();
    assert!(cursor.get("id").is_some(), "the cursor holds the position: {cursor}");

    owner.run(&format!("INSERT INTO {table} (id, name) VALUES (4, 'd'), (5, 'e');"));
    let mut resumed = source(&host, port, config(&query, mode, &fields));
    resumed.resume(progress).expect("resumed");
    let read = records(&mut resumed);
    assert_eq!(ids(&objects(&fields, &read)), [4, 5], "only the rows past the cursor");
}

#[test]
fn a_source_starting_now_skips_the_rows_already_there() {
    let Some((host, port)) = live::postgres("a_source_starting_now_skips_the_rows_already_there") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("start_now");
    owner.table(&table, "id bigint PRIMARY KEY, name text");
    owner.run(&format!("INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c');"));
    let fields = [("id", DataType::I64), ("name", DataType::Str)];
    let query = format!("SELECT id, name FROM {table}");
    let at = |start: Start| {
        Mode::Incrementing(Position {
            columns: vec!["id".to_string()],
            settle: None,
            start,
        })
    };

    let mut now = source(&host, port, config(&query, at(Start::Now), &fields));
    let read = records(&mut now);
    assert_eq!(
        ids(&objects(&fields, &read)),
        [3],
        "from the largest position, which may come again"
    );
    let begun = now
        .take_progress()
        .expect("where it began is kept before any row commits");
    assert_eq!(begun.cursor.as_deref(), Some(r#"{"__from":{"int":3}}"#));

    owner.run(&format!("INSERT INTO {table} VALUES (4, 'd');"));
    let mut moved = source(&host, port, config(&query, at(Start::Now), &fields));
    moved.resume(begun).expect("resumed");
    assert_eq!(
        ids(&objects(&fields, &records(&mut moved))),
        [3, 4],
        "where the first assigned worker began"
    );

    let mut from = source(&host, port, config(&query, at(Start::From(Value::Int(2))), &fields));
    assert_eq!(ids(&objects(&fields, &records(&mut from))), [2, 3, 4]);

    // A row a late commit may still join does not move the start: it is read once it settles.
    let timed = unique("start_now_settled");
    owner.table(&timed, "id bigint PRIMARY KEY, at timestamptz NOT NULL");
    owner.run(&format!(
        "INSERT INTO {timed} VALUES (1, now() - interval '1 hour'), (2, now());"
    ));
    let fields = [("id", DataType::I64), ("at", DataType::DateTime)];
    let mode = Mode::Incrementing(Position {
        columns: vec!["at".to_string(), "id".to_string()],
        settle: Some(Settle::Clock(30)),
        start: Start::Now,
    });
    let mut now = source(
        &host,
        port,
        config(&format!("SELECT id, at FROM {timed}"), mode, &fields),
    );
    assert_eq!(
        ids(&objects(&fields, &records(&mut now))),
        [1],
        "begins at the newest settled row"
    );
    let begun = now.take_progress().expect("where it began").cursor.unwrap();
    assert!(begun.starts_with(r#"{"__from":{"time":"#), "{begun}");
}

/// Two transactions take their ids in one order and commit in the other. Reading by an id waits for the first.
#[test]
fn an_id_whose_transaction_commits_after_a_higher_one_is_read() {
    let Some((host, port)) = live::postgres("an_id_whose_transaction_commits_after_a_higher_one_is_read") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let late = Owner::connect(&host, port);
    let table = unique("late_commit");
    owner.table(&table, "id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text");
    late.run(&format!("BEGIN; INSERT INTO {table} (name) VALUES ('late');"));
    owner.run(&format!("INSERT INTO {table} (name) VALUES ('quick');"));
    let fields = [("id", DataType::I64), ("name", DataType::Str)];
    let mode = Mode::Incrementing(Position {
        columns: vec!["id".to_string()],
        settle: Some(Settle::Noted(Duration::from_secs(1))),
        start: Start::Beginning,
    });
    let mut s = source(
        &host,
        port,
        config(&format!("SELECT id, name FROM {table}"), mode, &fields),
    );
    let noted = fake::poll(&mut s, 100, usize::MAX, Duration::from_secs(30)).expect("a poll");
    assert!(noted.is_empty(), "the first poll notes id 2 and waits");
    late.run("COMMIT;");
    owner.run(&format!("INSERT INTO {table} (name) VALUES ('after');"));
    let read = records(&mut s);
    assert_eq!(ids(&objects(&fields, &read)), [1, 2], "up to the id it noted");
    commit(&mut s, &read);
    assert_eq!(ids(&objects(&fields, &records(&mut s))), [3], "the next poll's");
}

#[test]
fn updated_at_sends_an_updated_row_again() {
    let Some((host, port)) = live::postgres("updated_at_sends_an_updated_row_again") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("updated_at");
    owner.table(&table, "id bigint PRIMARY KEY, updated timestamptz NOT NULL, name text");
    owner.run(&format!(
        "INSERT INTO {table} VALUES (1, now() - interval '1 minute', 'a'), (2, now() - interval '1 minute', 'b');"
    ));
    let fields = [("id", DataType::I64), ("name", DataType::Str)];
    let mode = Mode::UpdatedAt(Position {
        columns: vec!["updated".to_string(), "id".to_string()],
        settle: Some(Settle::Clock(0)),
        start: Start::Beginning,
    });
    let mut s = source(
        &host,
        port,
        config(&format!("SELECT id, updated, name FROM {table}"), mode, &fields),
    );

    let read = records(&mut s);
    assert_eq!(ids(&objects(&fields, &read)), [1, 2], "the same time, told apart by id");
    commit(&mut s, &read);
    assert!(s.take_progress().and_then(|p| p.cursor).is_some());

    owner.run(&format!(
        "UPDATE {table} SET name = 'changed', updated = now() WHERE id = 1;"
    ));
    let read = records(&mut s);
    let rows = objects(&fields, &read);
    assert_eq!(ids(&rows), [1], "only the updated row");
    assert_eq!(rows[0]["name"], "changed");
}

#[test]
fn comparing_values_sends_what_changed_and_records_what_went() {
    let Some((host, port)) = live::postgres("comparing_values_sends_what_changed_and_records_what_went") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("comparing");
    owner.table(&table, "id bigint PRIMARY KEY, name text");
    owner.run(&format!("INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c');"));
    let fields = [("id", DataType::I64), ("name", DataType::Str)];
    let mode = Mode::Comparing {
        key: vec!["id".to_string()],
    };
    let mut s = source(
        &host,
        port,
        config(&format!("SELECT id, name FROM {table}"), mode, &fields),
    );

    let read = records(&mut s);
    let mut first = ids(&objects(&fields, &read));
    first.sort();
    assert_eq!(first, [1, 2, 3], "every row, the first poll");
    commit(&mut s, &read);
    assert_eq!(
        s.take_progress().expect("progress").added.len(),
        3,
        "a ledger entry a row"
    );

    owner.run(&format!("UPDATE {table} SET name = 'changed' WHERE id = 2;"));
    let read = records(&mut s);
    let rows = objects(&fields, &read);
    assert_eq!(ids(&rows), [2], "only the changed row");
    assert_eq!(rows[0]["name"], "changed");
    commit(&mut s, &read);
    let progress = s.take_progress().expect("progress");
    assert_eq!(progress.added.len(), 1);
    assert!(progress.removed.is_empty());

    owner.run(&format!("DELETE FROM {table} WHERE id = 3;"));
    let removed = harness::wait_for("the deletion in progress", Duration::from_secs(30), || {
        let got = fake::poll(&mut s, 10_000, usize::MAX, Duration::from_millis(50)).expect("a poll");
        assert!(got.is_empty(), "a deletion sends no record");
        s.take_progress().map(|Progress { removed, .. }| removed)
    })
    .unwrap();
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert!(removed[0].contains('3'), "the gone row's key: {removed:?}");
}

#[test]
fn every_poll_sends_the_whole_result_each_poll() {
    let Some((host, port)) = live::postgres("every_poll_sends_the_whole_result_each_poll") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("every_poll");
    owner.table(&table, "id bigint PRIMARY KEY, name text");
    owner.run(&format!("INSERT INTO {table} VALUES (1, 'a'), (2, 'b');"));
    let fields = [("id", DataType::I64), ("name", DataType::Str)];
    let mut s = source(
        &host,
        port,
        config(&format!("SELECT id, name FROM {table}"), Mode::EveryPoll, &fields),
    );

    for poll in 0..2 {
        let read = records(&mut s);
        let mut got = ids(&objects(&fields, &read));
        got.sort();
        assert_eq!(got, [1, 2], "poll {poll}");
        commit(&mut s, &read);
    }
}

#[test]
fn a_write_inside_the_query_is_refused_and_writes_nothing() {
    let Some((host, port)) = live::postgres("a_write_inside_the_query_is_refused_and_writes_nothing") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("read_only");
    owner.table(&table, "id bigint PRIMARY KEY");
    owner.run(&format!("INSERT INTO {table} VALUES (1), (2);"));
    let query = format!("WITH x AS (DELETE FROM {table} RETURNING *) SELECT * FROM x");

    // Run as written, by a driver signed in as the owner, who may delete: only the read-only transaction stops it.
    let mut as_owner = driver(&host, port, OWNER);
    let statement = Statement {
        sql: query.clone(),
        binds: Vec::new(),
    };
    let err = as_owner.run(&statement, &[], &held()).expect_err("a write is refused");
    assert!(
        err.contains("read-only transaction"),
        "PostgreSQL's read-only error: {err}"
    );
    assert_eq!(
        owner.one(&format!("SELECT count(*) FROM {table}")),
        "2",
        "nothing deleted"
    );

    // Through the source, whose statement holds the query inside its own.
    let fields = [("id", DataType::I64)];
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    failure(&mut s, "a write sends no record");
    assert_eq!(
        owner.one(&format!("SELECT count(*) FROM {table}")),
        "2",
        "nothing deleted"
    );
}

/// The statement a source with no position runs for `query`.
fn plain_statement(query: &str) -> Statement {
    smeltr::io::sql::statement(
        &Query::parse(query, Dialect::Postgres).expect("a query"),
        &Poll {
            position: &[],
            from: ReadFrom::Beginning,
            settle: None,
            batch: 1000,
            fields: &[],
        },
    )
}

#[test]
fn require_tls_verifies_the_server_and_binds_the_channel_to_its_certificate() {
    let Some((host, port)) = live::postgres("require_tls_verifies_the_server_and_binds_the_channel_to_its_certificate")
    else {
        return;
    };
    // The server signs its own certificate at its first start (`tests/live/postgres/tls.sh`), which no root here trusts.
    let certificate = Owner::connect(&host, port).one("SELECT pg_read_file('server.crt')");
    let one = plain_statement("SELECT 1 AS one");
    let mut unverified = driver_with(&host, port, READER, Encrypted::Require, None);
    let err = unverified.run(&one, &[], &held()).expect_err("an unverified server");
    assert!(err.contains("invalid peer certificate"), "{err}");

    // The certificate is signed with SHA-384, so a binding hashed any other way fails the sign-in.
    let mut verified = driver_with(&host, port, READER, Encrypted::Require, Some(certificate));
    verified
        .run(&one, &[], &held())
        .expect("a server its root signed, the channel bound");
}

#[test]
fn describe_names_each_column_its_type_table_and_uniqueness() {
    let Some((host, port)) = live::postgres("describe_names_each_column_its_type_table_and_uniqueness") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("describe");
    owner.table(&table, "id bigint PRIMARY KEY, name text, stamp timestamptz");

    let mut d = driver(&host, port, READER);
    let described = d
        .describe(&plain_statement(&format!("SELECT id, name, stamp FROM {table}")))
        .expect("described");
    let names: Vec<&str> = described.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "stamp"]);
    let (id, name, at) = (&described[0], &described[1], &described[2]);
    assert_eq!(id.suggested, Some(DataType::I64), "{id:?}");
    assert_eq!(name.suggested, Some(DataType::Str), "{name:?}");
    assert_eq!(at.suggested, Some(DataType::DateTime), "{at:?}");
    assert!(described.iter().all(|c| !c.database_type.is_empty()), "{described:?}");
    for c in &described {
        assert!(
            c.table.as_deref().is_some_and(|t| t.ends_with(&table)),
            "{c:?} is read from {table}"
        );
    }
    assert!(id.unique, "the primary key is unique");
    assert!(!name.unique, "a column with no unique index is not");
}

#[test]
fn plan_tells_a_full_scan_from_an_indexed_read() {
    let Some((host, port)) = live::postgres("plan_tells_a_full_scan_from_an_indexed_read") else {
        return;
    };
    let mut d = driver(&host, port, READER);

    let scan = d
        .plan(&plain_statement("SELECT id FROM plan_big WHERE plain = 5"), &[])
        .expect("planned");
    match scan {
        Verdict::FullScan { relation, rows } => {
            assert!(relation.ends_with("plan_big"), "{relation}");
            assert!(rows >= 500_000, "the estimate is the table's size: {rows}");
        }
        other => panic!("a filter on a column with no index reads the whole table: {other:?}"),
    }
    let indexed = d
        .plan(&plain_statement("SELECT id FROM plan_big WHERE indexed = 5"), &[])
        .expect("planned");
    match indexed {
        Verdict::Indexed { indexes, rows } => {
            assert_eq!(indexes, ["plan_big_indexed"], "the index the filter reads through");
            assert!(rows >= 1, "the estimate of what the poll returns: {rows}");
        }
        other => panic!("a filter on an indexed column reads through its index: {other:?}"),
    }
}

#[test]
fn an_array_and_an_object_arrive_as_their_declared_types() {
    let Some((host, port)) = live::postgres("an_array_and_an_object_arrive_as_their_declared_types") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("shapes");
    owner.table(
        &table,
        "id bigint PRIMARY KEY, seen timestamptz[], counts int4[], doc jsonb",
    );
    owner.run(&format!(
        "INSERT INTO {table} VALUES
           (1, ARRAY['2024-01-01T00:00:00Z', NULL]::timestamptz[], ARRAY[3, 4], '{{\"name\": \"ann\", \"at\": \"2024-01-01T00:00:01Z\", \"extra\": 1}}');"
    ));
    let doc = DataType::Struct(
        [("at".into(), DataType::DateTime), ("name".into(), DataType::Str)].into(),
        false,
    );
    let fields = [
        ("id", DataType::I64),
        ("seen", DataType::Array(Box::new(DataType::DateTime))),
        ("counts", DataType::Array(Box::new(DataType::I64))),
        ("doc", doc.clone()),
    ];
    let query = format!("SELECT id, seen, counts, doc FROM {table}");
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    let read = records(&mut s);
    let chunk = &read[0].chunk;
    assert!(chunk.failed().is_empty(), "{:?}", chunk.failed());

    let seen = chunk.column(1);
    assert_eq!(seen.data_type(), DataType::Array(Box::new(DataType::DateTime)));
    let list = seen.list().unwrap();
    assert_eq!(list.offsets, [0, 2]);
    assert_eq!(list.child.datetime().unwrap().values[0], 1_704_067_200_000_000);
    assert!(!list.child.is_valid(1), "a null element stays null");

    let counts = chunk.column(2).list().unwrap();
    assert_eq!(counts.child.i64().unwrap().values, [3, 4]);

    // `doc` is declared as its leaves, `doc.at` and `doc.name`, each read from inside the column's value.
    assert_eq!(
        chunk.column(3).datetime().unwrap().values[0],
        1_704_067_201_000_000,
        "a time inside JSON is parsed as one"
    );
    assert_eq!(chunk.column(4).var().unwrap().get(0), b"ann");
}

#[test]
fn a_column_smeltr_cannot_read_arrives_as_its_text() {
    let Some((host, port)) = live::postgres("a_column_smeltr_cannot_read_arrives_as_its_text") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("odd");
    owner.table(&table, "id bigint PRIMARY KEY, price money, spot point");
    owner.run(&format!("INSERT INTO {table} VALUES (1, 12.5, '(1,2)');"));
    let fields = [("id", DataType::I64), ("price", DataType::Str)];
    let query = format!("SELECT * FROM {table}");
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    let read = records(&mut s);
    let chunk = &read[0].chunk;
    assert!(chunk.failed().is_empty(), "{:?}", chunk.failed());
    assert_eq!(chunk.column(1).var().unwrap().get(0), b"$12.50");

    let mode = Mode::Incrementing(Position {
        columns: vec!["price".to_string()],
        settle: None,
        start: Start::Beginning,
    });
    let mut s = source(&host, port, config(&query, mode, &fields));
    let e = failure(&mut s, "a position read only as text sends nothing");
    assert!(e.contains("`price` is of a type smeltr reads only as text"), "{e}");
}

#[test]
fn an_array_of_two_dimensions_arrives_nested_and_a_far_date_fails_the_poll() {
    let Some((host, port)) = live::postgres("an_array_of_two_dimensions_arrives_nested_and_a_far_date_fails_the_poll")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("grid");
    owner.table(&table, "id bigint PRIMARY KEY, grid int4[], day date");
    owner.run(&format!(
        "INSERT INTO {table} VALUES (1, ARRAY[[1, 2], [3, NULL]], '2024-01-01');"
    ));
    let grid = DataType::Array(Box::new(DataType::Array(Box::new(DataType::I64))));
    let fields = [("id", DataType::I64), ("grid", grid.clone())];
    let query = format!("SELECT id, grid FROM {table}");
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    let read = records(&mut s);
    let chunk = &read[0].chunk;
    assert!(chunk.failed().is_empty(), "{:?}", chunk.failed());
    let rows = chunk.column(1).list().unwrap();
    assert_eq!(rows.offsets, [0, 2]);
    let cells = rows.child.list().unwrap();
    assert_eq!(cells.offsets, [0, 2, 4]);
    assert_eq!(cells.child.i64().unwrap().values[..3], [1, 2, 3]);
    assert!(!cells.child.is_valid(3), "a null element stays null");

    owner.run(&format!("UPDATE {table} SET day = '5000000-01-01';"));
    let fields = [("id", DataType::I64), ("day", DataType::DateTime)];
    let query = format!("SELECT id, day FROM {table}");
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    let e = failure(&mut s, "a date smeltr cannot hold sends nothing");
    assert!(e.contains("a date past the range smeltr holds"), "{e}");
}

#[test]
fn a_bytea_column_arrives_as_bytes() {
    let Some((host, port)) = live::postgres("a_bytea_column_arrives_as_bytes") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("blob");
    owner.table(&table, "id bigint PRIMARY KEY, data bytea");
    owner.run(&format!("INSERT INTO {table} VALUES (1, '\\xdead00');"));
    let fields = [("id", DataType::I64), ("data", DataType::Bytes)];
    let query = format!("SELECT id, data FROM {table}");
    let mut s = source(&host, port, config(&query, Mode::EveryPoll, &fields));
    let read = records(&mut s);
    let chunk = &read[0].chunk;
    assert!(chunk.failed().is_empty(), "{:?}", chunk.failed());
    assert_eq!(chunk.column(1).data_type(), DataType::Bytes);
    assert_eq!(chunk.column(1).var().unwrap().get(0), [0xde, 0xad, 0x00]);
}

/// A source as a bundle declares it: loaded, opened as a worker opens it, read as its declared record, and resumed
/// from its progress by a second opening, as a worker the assignment moves to would.
#[test]
fn a_postgres_source_from_a_bundle_reads_its_record_and_resumes() {
    let Some((host, port)) = live::postgres("a_postgres_source_from_a_bundle_reads_its_record_and_resumes") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("bundle");
    owner.table(&table, "id bigint PRIMARY KEY, at timestamptz NOT NULL, who text");
    owner.run(&format!(
        "INSERT INTO {table} VALUES (1, now() - interval '1 hour', 'ana'), (2, now() - interval '1 hour', 'li');"
    ));
    let json = serde_json::json!({
        "version": 1,
        "sources": [{
            "id": "pg", "type": "postgres", "host": host, "port": port, "database": DATABASE, "user": READER,
            "password": {"secret": "postgres-password", "version": 1}, "tls": "disable",
            "query": format!("SELECT id, at, who FROM {table}"),
            "mode": {"type": "incrementing", "position": ["at", "id"], "settleSecs": 1, "start": "beginning"},
            "fields": [{"name": "id", "type": "i64"}, {"name": "at", "type": "datetime"}, {"name": "who", "type": "str"}],
            "pollIntervalSecs": 1
        }]
    })
    .to_string();
    let system = smeltr::config_file::load_str(&json).expect("loads");
    let source = system.topology.sources[0].clone();
    let kind = &source.kind;
    assert!(kind.single_worker().is_some(), "one worker reads it");
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("postgres-password".to_string(), 1, PASSWORD.to_string())]);
    let open = || crate::harness::opened(source.clone(), &secrets);
    let meta = source.meta();
    let mut first = open();
    let got = records(first.as_mut());
    let rows: Vec<RecordObject> = got.iter().map(|r| meta.record_object(r)).collect();
    assert_eq!(rows.iter().map(|o| o["who"].clone()).collect::<Vec<_>>(), ["ana", "li"]);
    assert_eq!(
        &*got[0].text("__source.database").unwrap(),
        format!("{host}:{port}/{DATABASE}"),
        "__source.database"
    );

    first.commit(&got.ids).expect("committed");
    let progress = first.take_progress().expect("progress");
    drop(first);

    owner.run(&format!(
        "INSERT INTO {table} VALUES (3, now() - interval '1 minute', 'mo');"
    ));
    let mut second = open();
    second.resume(progress).expect("resumed");
    let got = records(second.as_mut());
    let rows: Vec<RecordObject> = got.iter().map(|r| meta.record_object(r)).collect();
    assert_eq!(
        rows.iter().map(|o| o["who"].clone()).collect::<Vec<_>>(),
        ["mo"],
        "only past the progress"
    );
}

/// Run: a capture of the source as its author has it, before any field is declared, then with them. The worker
/// describes the query, reads from the beginning, and says what the database plans for a poll.
#[test]
fn run_describes_the_query_and_reads_before_any_field_is_declared() {
    let Some((host, port)) = live::postgres("run_describes_the_query_and_reads_before_any_field_is_declared") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("run");
    owner.table(&table, "id bigint PRIMARY KEY, name text, doc jsonb");
    owner.run(&format!(
        "INSERT INTO {table} SELECT n, 'n' || n, '{{}}' FROM generate_series(1, 30) AS n;"
    ));
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("postgres-password".to_string(), 1, PASSWORD.to_string())]);
    let run_query = |query: &str, mode: serde_json::Value, fields: serde_json::Value, batch: u32| {
        let source: smeltr::config_file::SourceDto = serde_json::from_value(serde_json::json!({
            "id": "pg", "type": "postgres", "host": host, "port": port, "database": DATABASE, "user": READER,
            "password": {"secret": "postgres-password", "version": 1}, "tls": "disable",
            "query": query, "mode": mode, "fields": fields, "batch": batch
        }))
        .unwrap();
        let captures = crate::harness::captures();
        let admitted = captures.admit(&[smeltr::heartbeat::CaptureInvitation {
            raw: false,
            original: false,
            session: "s1".to_string(),
            group: "g".to_string(),
            source: Some(source),
            destination: None,
            secrets: Vec::new(),
            filter: None,
            start: None,
            max_matches: 20,
            max_bytes: 1 << 20,
            deadline_secs: 30,
        }]);
        smeltr::worker::capture::cold::run_cold_capture(
            &captures,
            &admitted[0],
            &Arc::new(smeltr::metrics::Metrics::new()),
            &secrets,
        );
        captures.reports("w1").pop().expect("a report")
    };
    let whole = format!("SELECT id, name, doc FROM {table}");
    let run = |mode, fields, batch| run_query(&whole, mode, fields, batch);

    let report = run(serde_json::json!({"type": "everyPoll"}), serde_json::json!([]), 5000);
    assert_eq!(
        report.finished,
        Some(smeltr::heartbeat::CaptureEnd::Matches),
        "{report:?}"
    );
    let sql = report.sql.expect("what Run found");
    let columns: Vec<_> = sql
        .columns
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.database_type.as_str(),
                c.suggested.as_str(),
                c.unique,
            )
        })
        .collect();
    assert_eq!(
        columns,
        [
            ("id", "int8", "i64", true),
            ("name", "text", "str", false),
            ("doc", "jsonb", "variant", false)
        ]
    );
    assert!(sql.columns[0].table.as_deref().is_some_and(|t| t.ends_with(&table)));
    assert_eq!(
        sql.verdict, None,
        "a mode that reads the whole result has nothing to judge"
    );
    let rows: usize = report.batches.iter().map(|b| b.rows.len()).sum();
    assert_eq!(rows, 20, "a capture's worth, no more");
    assert_eq!(
        report.batches[0].columns[0].name, "id",
        "every column, declared as suggested"
    );

    let by_id = || serde_json::json!({"type": "incrementing", "position": ["id"]});
    let id_and_name = || serde_json::json!([{"name": "id", "type": "i64"}, {"name": "name", "type": "str"}]);
    let report = run(by_id(), id_and_name(), 20);
    let sql = report.sql.expect("what Run found");
    assert_eq!(
        sql.verdict,
        Some(smeltr::heartbeat::SqlVerdict::Indexed {
            indexes: vec![format!("{table}_pkey")],
            rows: 20
        }),
        "the primary key serves a poll of 20 rows"
    );
    // The plan is the source's own poll, not Run's 20 rows: a batch past the table reads it whole, and it is small.
    let sql = run(by_id(), id_and_name(), 5000).sql.expect("what Run found");
    assert_eq!(
        sql.verdict,
        Some(smeltr::heartbeat::SqlVerdict::Indexed {
            indexes: Vec::new(),
            rows: 810
        }),
        "a batch of 5000 plans the whole table"
    );
    let first = &report.batches[0];
    assert_eq!(
        first.rows[0].values[0],
        serde_json::json!(1),
        "from the beginning, whatever the start"
    );
    assert_eq!(
        first.columns.iter().filter(|c| !c.name.starts_with("__")).count(),
        2,
        "only the declared fields"
    );

    // A source whose poll would refuse a result past its own bound: Run reads the query's first rows instead.
    let report = run(serde_json::json!({"type": "everyPoll"}), serde_json::json!([]), 10);
    assert_eq!(
        report.finished,
        Some(smeltr::heartbeat::CaptureEnd::Matches),
        "{report:?}"
    );
    let rows: usize = report.batches.iter().map(|b| b.rows.len()).sum();
    assert_eq!(rows, 20, "a capture's worth, past the source's own bound of 10");

    let report = run(
        serde_json::json!({"type": "comparing", "key": ["id"]}),
        serde_json::json!([{"name": "id", "type": "i64"}, {"name": "name", "type": "str"}]),
        10,
    );
    assert_eq!(
        report.finished,
        Some(smeltr::heartbeat::CaptureEnd::Matches),
        "{report:?}"
    );
    assert_eq!(report.sql.expect("what Run found").verdict, None);
    let rows: usize = report.batches.iter().map(|b| b.rows.len()).sum();
    assert_eq!(rows, 20, "comparing values, Run reads a capture's worth too");

    // A query edited since its fields were declared: Run reads every column it returns now.
    let report = run(
        serde_json::json!({"type": "incrementing", "position": ["gone"]}),
        serde_json::json!([{"name": "gone", "type": "i64"}]),
        5000,
    );
    assert_eq!(
        report.finished,
        Some(smeltr::heartbeat::CaptureEnd::Matches),
        "{report:?}"
    );
    let names: Vec<_> = report.batches[0]
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| !n.starts_with("__"))
        .collect();
    assert_eq!(names, ["id", "name", "doc"]);

    // A result shorter than a capture's worth is read once: Run answers when the database does, each row once.
    let started = std::time::Instant::now();
    let report = run_query(
        &format!("SELECT id, name, doc FROM {table} WHERE id <= 3"),
        serde_json::json!({"type": "everyPoll"}),
        serde_json::json!([]),
        5000,
    );
    assert_eq!(
        report.finished,
        Some(smeltr::heartbeat::CaptureEnd::Matches),
        "{report:?}"
    );
    let rows: usize = report.batches.iter().map(|b| b.rows.len()).sum();
    assert_eq!(rows, 3, "each row once");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "not its deadline"
    );
}

/// A source that takes no more rows holds its query open only for a while, and reads on after the last it took.
#[test]
fn a_query_its_source_stops_reading_closes_and_no_row_is_lost() {
    /// Rows and their width: more than the connection's buffers hold, so the database waits to send the rest.
    const ROWS: usize = 40_000;
    const WIDTH: usize = 5_000;
    let Some((host, port)) = live::postgres("a_query_its_source_stops_reading_closes_and_no_row_is_lost") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("streamed");
    owner.table(&table, "id bigint PRIMARY KEY, line text");
    owner.run(&format!(
        "INSERT INTO {table} SELECT i, repeat('x', {WIDTH}) FROM generate_series(1, {ROWS}) i"
    ));
    let open = || {
        owner.one(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE usename = '{READER}' AND state = 'active' \
             AND query LIKE '%{table}%'"
        ))
    };
    let fields = [("id", DataType::I64), ("line", DataType::Str)];
    let mode = Mode::Incrementing(Position {
        columns: vec!["id".to_string()],
        settle: None,
        start: Start::Beginning,
    });
    let mut config = config(&format!("SELECT id, line FROM {table}"), mode, &fields);
    config.batch = 100_000;
    let mut s = source(&host, port, config);
    let mut read = ids(&objects(&fields, &records(&mut s)));
    assert_eq!(open(), "1", "the query waits on its source");
    harness::wait_for("the query to close", Duration::from_secs(30), || {
        (open() == "0").then_some(())
    })
    .unwrap();
    while read.len() < ROWS {
        read.extend(ids(&objects(&fields, &records(&mut s))));
    }
    assert!(read.iter().copied().eq(1..=ROWS as i64), "each row once, in order");
    owner.run(&format!("DROP TABLE {table}"));
}

/// The database stops a source's query when the source goes away, rather than running it to its end for no one.
#[test]
fn a_query_whose_source_is_gone_is_cancelled() {
    let Some((host, port)) = live::postgres("a_query_whose_source_is_gone_is_cancelled") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let certificate = owner.one("SELECT pg_read_file('server.crt')");
    for (encrypted, authorities) in [(Encrypted::Disable, None), (Encrypted::Require, Some(certificate))] {
        let mark = unique("gone");
        let running = || {
            owner.one(&format!(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = '{READER}' AND state = 'active' \
                 AND query LIKE '%{mark}%'"
            ))
        };
        let query = format!("SELECT 1::bigint AS id, pg_sleep(120)::text AS {mark}");
        let mut s = SqlSource::new(
            driver_with(&host, port, READER, encrypted, authorities),
            config(&query, Mode::EveryPoll, &[("id", DataType::I64)]),
            &smeltr::memory_bank::MemoryBank::new(0),
            &crate::harness::ledgers(),
        );
        harness::wait_until("the query to run", Duration::from_secs(30), || {
            let got = fake::poll(&mut s, 10_000, usize::MAX, Duration::from_millis(50)).expect("a poll");
            assert!(got.is_empty(), "the query is still running");
            running() == "1"
        });
        drop(s);
        harness::wait_until("the query to be cancelled", Duration::from_secs(10), || {
            running() == "0"
        });
    }
}

/// A grant for a driver's results, with nothing to borrow above its account's reserve.
fn held() -> smeltr::io::sql_source::DriverGrant {
    smeltr::io::sql_source::DriverGrant::of(
        &smeltr::memory_bank::MemoryBank::new(0).open(smeltr::io::PAYLOAD_RESERVE as usize),
    )
}

/// The PostgreSQL destination of `table`, signed in as `user`, built for `plan`'s record.
pub(crate) fn table_destination(
    host: &str,
    port: u16,
    user: &str,
    table: &str,
    plan: &smeltr::plan::compile::Plan,
) -> Box<dyn Destination> {
    let records = Records::from([(RecordOf::Route(0), harness::record(plan).into())]);
    destination_of(host, port, user, table, Some(&records))
}

/// `table_destination`, writing `records`.
fn destination_of(host: &str, port: u16, user: &str, table: &str, records: Option<&Records>) -> Box<dyn Destination> {
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([("postgres-password".to_string(), 1, PASSWORD.to_string())]);
    let config = PostgresDestinationConfig {
        connection: PostgresConnection {
            host: host.to_string(),
            port,
            database: DATABASE.to_string(),
            user: user.to_string(),
            password: Some(SecretRef::LeaderStored {
                name: "postgres-password".to_string(),
                version: 1,
            }),
            encrypted: Encrypted::Disable,
        },
        table: table.to_string(),
        in_flight: 2,
        other_keys: Default::default(),
    };
    let metrics = smeltr::metrics::MetricsHandle::new(Arc::new(smeltr::metrics::Metrics::new()), "live");
    smeltr::io::build_destination(
        &harness::destination(DestinationKind::Postgres(config)),
        &harness::queue_account(),
        metrics,
        &secrets,
        records,
    )
    .expect("built")
}

/// `texts` as the rows of `plan`'s record, as egress hands them to a table destination.
pub(crate) fn rows(plan: &smeltr::plan::compile::Plan, texts: &[&str]) -> Vec<OwnedRecord> {
    let chunk = harness::cut(plan, texts);
    (0..texts.len() as u32)
        .map(|row| OwnedRecord {
            payload: smeltr::plan::config::Payload::Record,
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            record_of: Some(RecordOf::Route(0)),
            ..OwnedRecord::default()
        })
        .collect()
}

/// How long a delivery unit may take to commit.
pub(crate) const COMMITTED: Duration = Duration::from_secs(60);

/// Sends `rows` as batch 1, and returns every row refused, by its place, with why: those refused at once and those
/// the database refused.
fn deliver(d: &dyn Destination, rows: &[OwnedRecord]) -> Vec<(usize, String)> {
    deliver_as(d, 1, rows)
}

/// `deliver` for the batch `batch`.
fn deliver_as(d: &dyn Destination, batch: u64, rows: &[OwnedRecord]) -> Vec<(usize, String)> {
    let mut refused: Vec<(usize, String)> = (fake::hand_over(d, batch, rows).expect("handed over").into_iter())
        .map(|r| (r.doc, r.reason))
        .collect();
    let done = harness::wait_for("the delivery unit to commit", COMMITTED, || {
        d.poll_completions().expect("polled").into_iter().next()
    })
    .expect("committed");
    assert!(done.undelivered.is_none(), "{:?}", done.undelivered);
    refused.extend(done.rejections.into_iter().map(|r| (r.doc, r.reason)));
    refused.sort();
    refused
}

#[test]
fn a_table_destination_writes_each_row_and_refuses_alone_those_the_table_cannot_hold() {
    let Some((host, port)) =
        live::postgres("a_table_destination_writes_each_row_and_refuses_alone_those_the_table_cannot_hold")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("written");
    // The writer may only insert: it reads the table's columns from the catalog.
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint NOT NULL, name text, n int4, at timestamptz, obj jsonb, tags text[], \
         code uuid UNIQUE, made date DEFAULT now(), _raw text, smeltr jsonb, rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; name: str; n: i64; at: datetime; obj: {a: i64, ...}; tags: array<str>; code: str; \
         Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let texts = [
        r#"{"id": 1, "name": "a", "n": 5, "at": "2026-01-02T03:04:05.123456Z", "obj": {"a": 1, "b": [true]}, "tags": ["x", "y"], "code": "f79c3e09-677c-4bbd-a479-3f349cb785e7"}"#,
        r#"{"id": 2, "n": 3000000000}"#,
        r#"{"name": "no id"}"#,
        r#"{"id": 4, "code": "f79c3e09-677c-4bbd-a479-3f349cb785e7"}"#,
        r#"{"id": 5, "code": "not a uuid"}"#,
        r#"{"id": 6, "tags": [], "obj": {}}"#,
    ];
    let refused = deliver(d.as_ref(), &rows(&plan, &texts));
    let docs: Vec<usize> = refused.iter().map(|(doc, _)| *doc).collect();
    assert_eq!(docs, [1, 2, 3, 4], "{refused:?}");
    assert!(refused[2].1.contains("duplicate key"), "{refused:?}");
    assert_eq!(
        owner.one(&format!(
            "SELECT string_agg(concat_ws('|', id, name, n, at, obj, tags, code, made IS NOT NULL), ';' ORDER BY id) FROM {table}"
        )),
        "1|a|5|2026-01-02 03:04:05.123456+00|{\"a\": 1, \"b\": [true]}|{x,y}|f79c3e09-677c-4bbd-a479-3f349cb785e7|t;6|{}|t"
    );
}

/// A refused try leaves no savepoint open, however many rows the database refuses.
#[test]
fn a_refused_row_leaves_no_savepoint_open() {
    let Some((host, port)) = live::postgres("a_refused_row_leaves_no_savepoint_open") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("savepoints");
    // As the good row goes in, the trigger records how many savepoints are open around it. Each has written, so each
    // counts as a subtransaction of this connection.
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint CHECK (id > 0), _raw text, smeltr jsonb, rest jsonb); \
         CREATE TABLE {table}_open (savepoints int); \
         CREATE FUNCTION {table}_count() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN \
           INSERT INTO {table}_open SELECT s.subxact_count FROM pg_stat_get_backend_idset() AS b, \
             pg_stat_get_backend_subxact(b) AS s WHERE pg_stat_get_backend_pid(b) = pg_backend_pid(); \
           RETURN NULL; END $$; \
         CREATE TRIGGER counted AFTER INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION {table}_count(); \
         GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64; Object.assign($, json(_raw));")]);
    let d = table_destination(&host, port, READER, &table, &plan);
    // The good row is last, so every refused try comes before it.
    let texts = [r#"{"id": -1}"#; 7]
        .into_iter()
        .chain([r#"{"id": 8}"#])
        .collect::<Vec<_>>();
    let refused = deliver(d.as_ref(), &rows(&plan, &texts));
    let docs: Vec<usize> = refused.iter().map(|(doc, _)| *doc).collect();
    assert_eq!(docs, [0, 1, 2, 3, 4, 5, 6], "{refused:?}");
    assert_eq!(owner.one(&format!("SELECT savepoints FROM {table}_open")), "1");
}

/// A variant's string is a JSON string in a JSON column, whatever its text spells.
#[test]
fn a_variant_keeps_its_type_in_a_json_column() {
    let Some((host, port)) = live::postgres("a_variant_keeps_its_type_in_a_json_column") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("variants");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, v jsonb, j json, obj jsonb, list jsonb, _raw text, smeltr jsonb, rest jsonb); \
         GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; v: variant; j: variant; obj: {v: variant}; list: array<variant>; Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let values = [
        r#""order placed""#,
        r#""123""#,
        r#""true""#,
        r#""null""#,
        r#""{\"a\": 1}""#,
        r#""say \"hi\"""#,
        "123",
        "true",
        r#"{"a": "1"}"#,
        r#"["1", 1]"#,
    ];
    let texts: Vec<String> = (values.iter().enumerate())
        .map(|(id, v)| format!(r#"{{"id": {id}, "v": {v}, "j": {v}, "obj": {{"v": {v}}}, "list": [{v}]}}"#))
        .collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let refused = deliver(d.as_ref(), &rows(&plan, &texts));
    let read = owner.one(&format!(
        "SELECT string_agg(concat_ws(' | ', id, v, j::jsonb, obj->'v', list->0), E'\\n' ORDER BY id) FROM {table}"
    ));
    let want: Vec<String> = (values.iter().enumerate())
        .map(|(id, v)| format!("{id} | {v} | {v} | {v} | {v}"))
        .collect();
    assert_eq!((refused, read), (Vec::new(), want.join("\n")));
}

/// A row that breaks a deferred constraint is refused alone, like one that breaks any other.
#[test]
fn a_row_that_breaks_a_deferred_constraint_is_refused_alone() {
    let Some((host, port)) = live::postgres("a_row_that_breaks_a_deferred_constraint_is_refused_alone") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("deferred");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, code text UNIQUE DEFERRABLE INITIALLY DEFERRED, _raw text, smeltr jsonb, \
         rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; code: str; Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let texts = [
        r#"{"id": 1, "code": "x"}"#,
        r#"{"id": 2, "code": "x"}"#,
        r#"{"id": 3, "code": "y"}"#,
    ];
    let refused = deliver(d.as_ref(), &rows(&plan, &texts));
    assert_eq!(
        refused.iter().map(|(doc, _)| *doc).collect::<Vec<_>>(),
        [1],
        "{refused:?}"
    );
    assert_eq!(
        owner.one(&format!("SELECT string_agg(id::text, ',' ORDER BY id) FROM {table}")),
        "1,3"
    );
}

/// A field for a generated column, which no row may write, refuses every row.
#[test]
fn a_field_for_a_generated_column_refuses_every_row() {
    let Some((host, port)) = live::postgres("a_field_for_a_generated_column_refuses_every_row") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("generated");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, twice bigint GENERATED ALWAYS AS (id * 2) STORED, _raw text, smeltr jsonb, \
         rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; twice: i64; Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let refused = deliver(d.as_ref(), &rows(&plan, &[r#"{"id": 1, "twice": 5}"#]));
    assert_eq!(refused.len(), 1);
    assert!(refused[0].1.contains("twice is generated"), "{refused:?}");
}

#[test]
fn a_table_that_lacks_a_column_for_a_field_refuses_every_row_with_what_it_lacks_until_it_is_fixed() {
    let Some((host, port)) = live::postgres(
        "a_table_that_lacks_a_column_for_a_field_refuses_every_row_with_what_it_lacks_until_it_is_fixed",
    ) else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("lacking");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, must text NOT NULL, _raw text, smeltr jsonb, rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; extra: str; Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let refused = deliver(d.as_ref(), &rows(&plan, &[r#"{"id": 1}"#]));
    assert_eq!(refused.len(), 1);
    assert!(refused[0].1.contains("extra"), "{refused:?}");
    owner.run(&format!(
        "ALTER TABLE {table} ADD COLUMN extra text, ALTER COLUMN must DROP NOT NULL"
    ));
    assert_eq!(deliver_as(d.as_ref(), 2, &rows(&plan, &[r#"{"id": 2}"#])), []);
    assert_eq!(
        owner.one(&format!("SELECT string_agg(id::text, ',') FROM {table}")),
        "2"
    );
}

#[test]
fn a_table_that_is_missing_or_in_a_schema_the_user_may_not_use_refuses_every_row() {
    let Some((host, port)) =
        live::postgres("a_table_that_is_missing_or_in_a_schema_the_user_may_not_use_refuses_every_row")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64; Object.assign($, json(_raw));")]);
    let missing = table_destination(&host, port, READER, &unique("missing"), &plan);
    let refused = deliver(missing.as_ref(), &rows(&plan, &[r#"{"id": 1}"#]));
    assert_eq!(refused.len(), 1);
    assert!(refused[0].1.contains("does not exist"), "{refused:?}");
    // The user may insert into the table but may not use its schema, so it cannot find the table.
    let schema = unique("ungranted");
    let table = format!("{schema}.t");
    owner.run(&format!(
        "CREATE SCHEMA {schema}; CREATE TABLE {table} (id bigint, _raw text, smeltr jsonb, rest jsonb); \
         GRANT INSERT ON {table} TO {READER};"
    ));
    let ungranted = table_destination(&host, port, READER, &table, &plan);
    let refused = deliver(ungranted.as_ref(), &rows(&plan, &[r#"{"id": 1}"#]));
    assert_eq!(refused.len(), 1);
    assert!(refused[0].1.contains("permission denied"), "{refused:?}");
}

#[test]
fn a_not_null_other_keys_column_takes_rows_with_other_keys() {
    let Some((host, port)) = live::postgres("a_not_null_other_keys_column_takes_rows_with_other_keys") else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("rest_required");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, _raw text, smeltr jsonb, rest jsonb NOT NULL); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64; Object.assign($, json(_raw));")]);
    let d = table_destination(&host, port, READER, &table, &plan);
    assert_eq!(deliver(d.as_ref(), &rows(&plan, &[r#"{"id": 1, "k": "v"}"#])), []);
    assert_eq!(owner.one(&format!("SELECT rest->>'k' FROM {table}")), "v");
}

/// Needs no database: with no record to write, the destination refuses every row without reading a table.
#[test]
fn a_destination_that_refused_a_whole_batch_waits_to_read_its_table_again() {
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64;")]);
    let sent = rows(&plan, &[r#"{"id": 1}"#]);
    let d = destination_of("127.0.0.1", 1, READER, "t", None);
    for batch in 1..=2 {
        assert!(matches!(d.send(batch, &sent), Err(Unsent::Waits)), "batch {batch}");
        d.prepare(&sent).expect("prepared");
        assert_eq!(d.send(batch, &sent).expect("handed over").len(), 1);
    }
}

#[test]
fn a_table_changed_under_a_running_destination_fails_the_send_and_is_read_again() {
    let Some((host, port)) =
        live::postgres("a_table_changed_under_a_running_destination_fails_the_send_and_is_read_again")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("changed");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, name text, _raw text, smeltr jsonb, rest jsonb); \
         GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(
        0,
        "id: i64; name: str; Object.assign($, json(_raw));",
    )]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let sent = rows(&plan, &[r#"{"id": 1, "name": "a"}"#]);
    assert_eq!(deliver(d.as_ref(), &sent), []);
    owner.run(&format!("ALTER TABLE {table} DROP COLUMN name"));
    assert!(d.send(2, &sent).expect("handed over").is_empty());
    let done = harness::wait_for("the delivery unit to fail", COMMITTED, || {
        d.poll_completions().expect("polled").into_iter().next()
    })
    .expect("answered");
    let failed = done.undelivered.expect("a failed send");
    assert_eq!(failed.rows, [0]);
    // The table is read again before the next send, and lacks a column for a field.
    assert!(matches!(d.send(3, &sent), Err(Unsent::Waits)));
    let refused = deliver_as(d.as_ref(), 3, &sent);
    assert_eq!(refused.len(), 1);
    assert!(refused[0].1.contains("no columns for: name"), "{refused:?}");
    assert_eq!(owner.one(&format!("SELECT count(*) FROM {table}")), "1");
}

#[test]
fn a_not_null_column_added_under_a_running_destination_fails_the_send_and_is_read_again() {
    let Some((host, port)) =
        live::postgres("a_not_null_column_added_under_a_running_destination_fails_the_send_and_is_read_again")
    else {
        return;
    };
    let owner = Owner::connect(&host, port);
    let table = unique("not_null");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, _raw text, smeltr jsonb, rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64; Object.assign($, json(_raw));")]);
    let d = table_destination(&host, port, READER, &table, &plan);
    let sent = rows(&plan, &[r#"{"id": 1}"#, r#"{"id": 2}"#]);
    assert_eq!(deliver(d.as_ref(), &sent), []);
    // The rows written so far take the default; a row written after has none to take.
    owner.run(&format!(
        "ALTER TABLE {table} ADD COLUMN must text NOT NULL DEFAULT 'x'; ALTER TABLE {table} ALTER COLUMN must DROP DEFAULT"
    ));
    assert!(d.send(2, &sent).expect("handed over").is_empty());
    let done = harness::wait_for("the delivery unit to fail", COMMITTED, || {
        d.poll_completions().expect("polled").into_iter().next()
    })
    .expect("answered");
    assert!(done.rejections.is_empty(), "{:?}", done.rejections);
    assert_eq!(done.undelivered.expect("a failed send").rows, [0, 1]);
    let refused = deliver_as(d.as_ref(), 3, &sent);
    assert_eq!(refused.len(), 2);
    assert!(refused[0].1.contains("must"), "{refused:?}");
    assert_eq!(owner.one(&format!("SELECT count(*) FROM {table}")), "2");
}

/// The resident memory this test's process holds, in KiB, as `field` of `/proc/self/status` gives it. The process is
/// this test's alone: nextest runs each test in a process of its own.
#[cfg(target_os = "linux")]
fn kib(field: &str) -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("Linux");
    let line = status.lines().find(|l| l.starts_with(field)).expect(field);
    (line.split_whitespace().nth(1))
        .and_then(|n| n.parse().ok())
        .expect("a number")
}

#[cfg(target_os = "linux")]
#[test]
fn a_table_destination_s_senders_hold_no_more_than_they_are_counted_at() {
    let Some((host, port)) = live::postgres("a_table_destination_s_senders_hold_no_more_than_they_are_counted_at")
    else {
        return;
    };
    // Enough transactions at once that what the destination holds once, its runtime and its read of the table,
    // weighs little in each sender's share.
    const SENDERS: usize = 8;
    let owner = Owner::connect(&host, port);
    let table = unique("held");
    owner.run(&format!(
        "CREATE TABLE {table} (id bigint, s text, _raw text, smeltr jsonb, rest jsonb); GRANT INSERT ON {table} TO {READER};"
    ));
    let plan = harness::compile_ok(vec![harness::code(0, "id: i64; s: str; Object.assign($, json(_raw));")]);
    let texts: Vec<String> = (0..2000)
        .map(|id| format!(r#"{{"id": {id}, "s": "{}"}}"#, "x".repeat(1000)))
        .collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    // The rows are egress's, counted in the destination's queue.
    let batches: Vec<Vec<OwnedRecord>> = (0..SENDERS).map(|_| rows(&plan, &texts)).collect();
    let before = kib("VmRSS:");
    std::fs::write("/proc/self/clear_refs", "5").expect("the peak resets");
    let d = table_destination(&host, port, READER, &table, &plan);
    for (batch, rows) in (1..).zip(&batches) {
        d.prepare(rows).expect("prepared");
        assert!(d.send(batch, rows).expect("handed over").is_empty());
    }
    let mut committed = 0;
    harness::wait_for("every batch to commit", COMMITTED, || {
        committed += d.poll_completions().expect("polled").len();
        (committed == SENDERS).then_some(())
    })
    .expect("committed");
    let each = (kib("VmHWM:").saturating_sub(before) << 10) / SENDERS;
    println!(
        "each sender held {} KiB, counted at {} KiB",
        each >> 10,
        smeltr::worker::SENDER_BYTES >> 10
    );
    assert!(
        each <= smeltr::worker::SENDER_BYTES,
        "each sender held {} KiB, counted at {} KiB",
        each >> 10,
        smeltr::worker::SENDER_BYTES >> 10
    );
}
