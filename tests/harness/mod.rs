//! What an end-to-end pipeline test needs: a plan compiled from `Step`s, a
//! batch with `_raw` seeded, and the JSON that comes back out.
//!
//! Each `tests/*.rs` file is its own crate, so this is shared the way
//! `panos` and `live` already are -- `mod harness;` at the top of the file.
//! The integration binary uses all of `harness` and `live`, so an item no test
//! calls is reported as dead code; a binary that uses only some of them allows
//! dead code on its `mod` line.

#[path = "../../src/fake.rs"]
pub mod fake;
#[path = "../../src/fuzz.rs"]
pub mod fuzz;
// The crate's unit tests use items of this file that the integration tests do not.
#[allow(dead_code)]
#[path = "../../src/iceberg_read_back.rs"]
pub mod iceberg_read_back;

pub mod destination;
pub mod docker;
pub mod elastic;
pub mod http;
pub mod http_settings;
pub mod leader_tls;
pub mod port;
pub mod real_sender;
pub mod receiver;
pub mod table_source;
// The crate's unit tests use items of this file that the integration tests do not.
#[allow(dead_code)]
pub mod registry;
pub mod remote_write;
pub mod routes;
pub mod s2s;
pub mod sender;
pub mod tick;
pub mod wait;
pub use wait::*;

use std::time::Duration;

use smeltr::core::batch::{Batch, SLOT_LIVE, SLOT_RAW};
use smeltr::core::buffer::BufferPool;
use smeltr::core::column::{Column, DataType, StrBuilder, VarType};
use smeltr::core::ctx::Ctx;
use smeltr::core::error::ErrorSink;
use smeltr::core::id::{DestId, FunctionId, SlotId, SourceId};
use smeltr::format::encoding::Encoding;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{DestinationConfig, DestinationKind, SourceConfig, SourceKind};
use smeltr::io::{IoError, Source};
use smeltr::plan::compile::{Plan, compile};
use smeltr::plan::config::Answer;
use smeltr::plan::config::{CompileError, FunctionConfig, FunctionKind, PipelineConfig, Step};
use smeltr::plan::fields::SourceMeta;
use smeltr::plan::output::run_to_json;

// What `src/fake.rs` reaches the library through.
use smeltr::{io, plan, sync};

/// The threads in `workers`, an answer of the leader's `/api/workers`. Each has sent a heartbeat.
pub fn threads(workers: &serde_json::Value) -> Vec<serde_json::Value> {
    let workers = workers["workers"].as_array();
    (workers.into_iter().flatten())
        .flat_map(|worker| worker["threads"].as_array().cloned().unwrap_or_default())
        .collect()
}

/// A name no earlier run used, fit for a bucket, a queue or a directory: lowercase letters, digits and `-`.
pub fn unique(prefix: &str) -> String {
    // The count keeps apart two names asked for within one tick of a coarse clock.
    static COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos}-{n}")
}

/// `kind` as source 0, `s`, with no TLS, reading UTF-8. A test that needs other shared settings sets them over this
/// one.
pub fn source(kind: SourceKind) -> SourceConfig {
    SourceConfig {
        refused: Default::default(),
        id: SourceId::new(0),
        name: "s".into(),
        kind,
        tls: None,
        encoding: Encoding::Fixed(encoding_rs::UTF_8),
    }
}

/// An account of `bytes` alone on its bank: one egress queue's memory, with no other destination on the worker.
pub fn account(bytes: usize) -> std::sync::Arc<smeltr::memory_bank::MemoryAccount> {
    smeltr::memory_bank::MemoryBank::new(bytes).open(bytes)
}

/// The account of a test's egress queue: [`tick::QUEUE_BYTES`] alone on its bank.
pub fn queue_account() -> std::sync::Arc<smeltr::memory_bank::MemoryAccount> {
    account(tick::QUEUE_BYTES)
}

/// The state folder of this test process's sources, empty when the process first asks for it.
pub fn ledgers() -> std::path::PathBuf {
    static EMPTIED: std::sync::LazyLock<std::path::PathBuf> = std::sync::LazyLock::new(|| {
        let folder = std::env::temp_dir().join(format!("smeltr-ledgers-{}", std::process::id()));
        // Left by an earlier process with the same id.
        let _ = std::fs::remove_dir_all(&folder);
        folder
    });
    EMPTIED.clone()
}

/// `config` opened with `secrets`, its sources' bank that of a worker whose memory is unknown.
pub fn opened(config: SourceConfig, secrets: &HeldSecrets) -> Box<dyn Source> {
    open_source(&config, secrets, smeltr::io::receiver::INBOX_BYTES).expect("opens")
}

/// `config` opened with `secrets`, its sources' bank holding `bank` bytes.
pub fn open_source(config: &SourceConfig, secrets: &HeldSecrets, bank: usize) -> Result<Box<dyn Source>, IoError> {
    smeltr::io::build_source(
        config,
        &std::sync::Arc::new(smeltr::metrics::Metrics::new()),
        &std::sync::Arc::new(smeltr::metrics::Subjects::default()),
        secrets,
        &smeltr::memory_bank::MemoryBank::new(bank),
        &ledgers(),
    )
}

/// Captures charged to a bank that always has room, for a test that is not about memory.
pub fn captures() -> std::sync::Arc<smeltr::worker::capture::session::Captures> {
    let captures = smeltr::worker::capture::session::Captures::default();
    captures.charge_to(&smeltr::memory_bank::MemoryBank::new(usize::MAX), 0);
    std::sync::Arc::new(captures)
}

/// `kind` as destination 0, `d`, with no TLS and a 30-second stall. A test that needs other shared
/// settings sets them over this one.
pub fn destination(kind: DestinationKind) -> DestinationConfig {
    DestinationConfig {
        refused: Default::default(),
        id: DestId::new(0),
        name: "d".into(),
        kind,
        on_reject: Answer::Block,
        tls: None,
        stall_after: Duration::from_secs(30),
    }
}

/// Runs `work` on each of `items` at the same moment, one thread for each, and gives what each run gave.
pub fn at_once<T: Send, R: Send>(items: impl IntoIterator<Item = T>, work: impl Fn(T) -> R + Sync) -> Vec<R> {
    let work = &work;
    std::thread::scope(|scope| {
        let running: Vec<_> = (items.into_iter())
            .map(|item| scope.spawn(move || work(item)))
            .collect();
        running.into_iter().map(|run| run.join().unwrap()).collect()
    })
}

pub fn func(id: u32, kind: FunctionKind) -> Step {
    let id = FunctionId::new(id);
    Step::Function(FunctionConfig::new(id, kind))
}

/// A code step: `body` in the code language.
pub fn code(id: u32, body: &str) -> Step {
    func(id, FunctionKind::Code { body: body.to_string() })
}

pub fn pipeline(body: Vec<Step>) -> PipelineConfig {
    PipelineConfig {
        id: 0,
        name: "test".into(),
        body,
        step_ids: Default::default(),
        lookup_tables: Default::default(),
        grok_patterns: Default::default(),
        produces: Vec::new(),
    }
}

/// Compile against a Kafka source, or say why it would not.
pub fn compile_ok(body: Vec<Step>) -> Plan {
    compile_ok_for(SourceMeta::KAFKA, body)
}

pub fn compile_ok_for(meta: SourceMeta, body: Vec<Step>) -> Plan {
    compile(&pipeline(body), &meta).unwrap_or_else(|e| {
        panic!(
            "compile failed: {}",
            e.iter().map(|x| x.to_string()).collect::<Vec<_>>().join("; ")
        )
    })
}

/// The errors a body is expected to fail with.
pub fn compile_err(body: Vec<Step>) -> Vec<CompileError> {
    compile(&pipeline(body), &SourceMeta::KAFKA).expect_err("expected this body to be refused")
}

/// The slot a source's declared field occupies, by name. `SourceMeta::column`
/// is name-keyed so a field can move within the list; keying a test to the
/// position instead makes a reorder silently retarget it rather than fail.
pub fn slot_of(meta: SourceMeta, name: &str) -> SlotId {
    let at = meta
        .source_fields()
        .iter()
        .position(|(n, _)| *n == name)
        .unwrap_or_else(|| panic!("{name} is not a field this source declares"));
    meta.source_slot(at)
}

/// The float Prometheus writes for a series that went stale: a NaN of its own bits, which must not read as any other.
pub const STALE: f64 = f64::from_bits(0x7ff0_0000_0000_0002);

/// The doubles JSON cannot hold, so that a record's JSON document leaves them out, each with the name a fuzzer's
/// coverage gives it.
pub const UNWRITABLE: [(f64, &str); 4] = [
    (STALE, "a staleness marker"),
    (f64::NAN, "NaN"),
    (f64::INFINITY, "+Inf"),
    (f64::NEG_INFINITY, "-Inf"),
];

pub struct Env {
    pub pool: BufferPool,
    pub errors: ErrorSink,
}

impl Env {
    pub fn new() -> Env {
        Env {
            pool: BufferPool::new(),
            errors: ErrorSink::new(),
        }
    }

    /// The serialized JSON, one row per output record.
    pub fn run(&mut self, plan: &Plan, batch: &mut Batch) -> Vec<Vec<u8>> {
        let mut ctx = Ctx::new(&mut self.pool, &mut self.errors);
        run_to_json(plan, batch, &mut ctx)
    }

    /// The rows transform hands a destination writing `payload`, a format with its own fields, of what `plan` makes.
    pub fn run_payloads(
        &mut self,
        plan: &Plan,
        batch: &mut Batch,
        payload: &plan::config::Payload,
    ) -> Vec<io::OwnedRecord> {
        let mut ctx = Ctx::new(&mut self.pool, &mut self.errors);
        (smeltr::plan::output::run_to_payloads(plan, batch, &mut ctx, payload).into_iter())
            .map(|encoded| handed(payload, encoded))
            .collect()
    }

    /// The same rows, parsed -- for asserting on fields rather than bytes.
    pub fn run_json(&mut self, plan: &Plan, batch: &mut Batch) -> Vec<serde_json::Value> {
        self.run(plan, batch).iter().map(|row| parsed(row)).collect()
    }

    /// The rows `plan` makes of a batch of `rows` rows that `seed` fills, as serialized JSON.
    pub fn run_seeded(&mut self, plan: &Plan, rows: usize, seed: impl FnOnce(&mut Env, &mut Batch)) -> Vec<Vec<u8>> {
        let mut batch = Batch::new(&plan.slot_layout, rows, 0);
        seed(self, &mut batch);
        let out = self.run(plan, &mut batch);
        batch.reclaim(&mut self.pool);
        out
    }

    /// The rows `plan` makes of records whose `_raw` is each of `texts`, parsed.
    pub fn run_raw(&mut self, plan: &Plan, texts: &[&str]) -> Vec<serde_json::Value> {
        let rows = self.run_seeded(plan, texts.len(), |env, batch| seed_raw(env, batch, texts));
        rows.iter().map(|row| parsed(row)).collect()
    }

    /// The rows `plan` makes of Kafka records at each of `offsets`, with no `_raw`, parsed.
    pub fn run_offsets(&mut self, plan: &Plan, offsets: &[i64]) -> Vec<serde_json::Value> {
        let rows = self.run_seeded(plan, offsets.len(), |env, batch| seed_offset(env, batch, offsets));
        rows.iter().map(|row| parsed(row)).collect()
    }

    /// Run the plan without serializing: for tests that read the batch after.
    pub fn exec(&mut self, plan: &Plan, batch: &mut Batch) {
        let mut ctx = Ctx::new(&mut self.pool, &mut self.errors);
        smeltr::plan::exec::run(plan, batch, &mut ctx);
    }
}

impl Default for Env {
    fn default() -> Env {
        Env::new()
    }
}

/// What `run` makes of `records`, a receiver's of `meta`, through `plan`. A batch is one chunk's records, as a poll
/// ends where what they came under changes.
pub fn carry<T>(
    meta: &SourceMeta,
    plan: &Plan,
    records: &[io::SourceRecord],
    run: impl Fn(&mut Env, &Plan, &mut Batch) -> Vec<T>,
) -> Vec<T> {
    let mut env = Env::new();
    let mut rows = Vec::new();
    for batch in records.chunk_by(|a, b| std::sync::Arc::ptr_eq(&a.chunk, &b.chunk)) {
        let mut columns = Batch::new(&plan.slot_layout, batch.len(), 0);
        meta.ingest(&mut columns, batch, None, None, Some("in"), &mut env.pool);
        rows.extend(run(&mut env, plan, &mut columns));
        columns.reclaim(&mut env.pool);
    }
    rows
}

/// Seed `_raw` with one record's text per row.
///
/// `Str`, as `core::batch` declares it and as ingest builds it: a record is
/// decoded once from its source's encoding, so everything downstream reads
/// UTF-8. Seeding `Bytes` here would exercise an arm production never takes.
pub fn seed_raw(env: &mut Env, batch: &mut Batch, texts: &[&str]) {
    put_raw(&mut env.pool, batch, texts);
}

pub fn put_raw(pool: &mut BufferPool, batch: &mut Batch, texts: &[&str]) {
    let mut b = StrBuilder::new(pool, VarType::Str, texts.len());
    b.reserve(pool, texts.iter().map(|d| d.len()).sum());
    for d in texts {
        b.push(d.as_bytes());
    }
    let col = b.finish();
    batch.put(SLOT_RAW, col, pool);
}

/// A batch laid out for `plan` as a run hands its rows over (`Plan::delivery_layout`), with `_raw` seeded and nothing
/// else bound.
pub fn raw_batch(plan: &Plan, texts: &[&str], pool: &mut BufferPool) -> Batch {
    let mut batch = Batch::new(&plan.delivery_layout(), texts.len(), 0);
    put_raw(pool, &mut batch, texts);
    batch
}

/// Seed a Kafka record's `__source.offset`, one per row: input that varies by row and needs no parser.
pub fn seed_offset(env: &mut Env, batch: &mut Batch, offsets: &[i64]) {
    let mut c = Column::alloc(&mut env.pool, &DataType::I64, offsets.len());
    c.i64_mut().unwrap().values.copy_from_slice(offsets);
    batch.put(slot_of(SourceMeta::KAFKA, "__source.offset"), c, &mut env.pool);
}

/// `rows` rows whose `_raw` is empty -- for a pipeline that never reads it.
pub fn seed_raw_empty(env: &mut Env, batch: &mut Batch, rows: usize) {
    seed_raw(env, batch, &vec![""; rows]);
}

/// Each of `documents`, one record's JSON each, as transform encodes it for a destination writing `payload`, a
/// format with its own fields: the record a pipeline makes reading the document into its fields, encoded, or why the
/// format cannot hold it.
pub fn payloads(payload: &plan::config::Payload, documents: &[&str]) -> Vec<Result<Vec<u8>, String>> {
    thread_local! {
        static READS: Plan = compile_ok(vec![code(0, "Object.assign($, json(_raw));")]);
    }
    READS.with(|plan| {
        let mut env = Env::new();
        let mut batch = raw_batch(plan, documents, &mut env.pool);
        let mut ctx = Ctx::new(&mut env.pool, &mut env.errors);
        let encoded = smeltr::plan::output::run_to_payloads(plan, &mut batch, &mut ctx, payload);
        batch.reclaim(&mut env.pool);
        encoded
    })
}

/// The row transform hands a destination writing `payload` for the record that is `document` and nothing else: its
/// payload, or no value and why it has none. Unlike [`encoded`]'s record, it keeps no `_raw` the document lacks.
pub fn written(payload: &plan::config::Payload, document: &str) -> io::OwnedRecord {
    thread_local! {
        static DOCUMENT: Plan = compile_ok(vec![code(0, "$ := json(_raw);")]);
    }
    DOCUMENT.with(|plan| {
        let mut env = Env::new();
        let mut batch = raw_batch(plan, &[document], &mut env.pool);
        let mut ctx = Ctx::new(&mut env.pool, &mut env.errors);
        let encoded = smeltr::plan::output::run_to_payloads(plan, &mut batch, &mut ctx, payload).remove(0);
        batch.reclaim(&mut env.pool);
        handed(payload, encoded)
    })
}

/// The row transform hands a destination writing `payload`, a format with its own fields, for the record `document`
/// is: its payload, or no value and why the format cannot hold it.
pub fn encoded(payload: &plan::config::Payload, document: &str) -> io::OwnedRecord {
    handed(payload, payloads(payload, &[document]).remove(0))
}

/// The row transform hands a destination writing `payload` of `value`: for text or bytes, `value` held as the payload's
/// wrap says, or no value and why it cannot be; for any other payload, `value` as it is, the record already written in
/// that form.
pub fn wrapped(payload: &plan::config::Payload, value: &[u8]) -> io::OwnedRecord {
    use plan::config::Payload;
    let form = match payload {
        Payload::Text { wrap, .. } | Payload::Bytes { wrap, .. } => smeltr::io::forms::wrap(wrap, value.to_vec()),
        _ => Ok(value.to_vec()),
    };
    handed(payload, form)
}

/// The row transform hands a destination writing `payload` of a record `encoded` into it: its payload, or no value
/// and why the format cannot hold the record.
fn handed(payload: &plan::config::Payload, encoded: Result<Vec<u8>, String>) -> io::OwnedRecord {
    let (value, unfit) = match encoded {
        Ok(value) => (value, None),
        Err(why) => (Vec::new(), Some(why)),
    };
    io::OwnedRecord {
        value,
        payload: payload.clone(),
        unfit,
        ..io::OwnedRecord::default()
    }
}

pub fn parsed(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap()
}

/// `plan` run over `texts`, its live rows cut into Parquet columns as its record, as egress cuts them for a Parquet
/// destination: a row's place in the chunk is its place among the live rows.
pub fn cut(plan: &Plan, texts: &[&str]) -> std::sync::Arc<smeltr::io::parquet::Chunk> {
    use smeltr::io::parquet::{Chunk, Schema};
    let mut env = Env::new();
    let mut batch = raw_batch(plan, texts, &mut env.pool);
    env.exec(plan, &mut batch);
    let live = batch.peek(SLOT_LIVE).bool().unwrap();
    let rows: Vec<u32> = (0..batch.rows() as u32)
        .filter(|&r| live.validity.is_valid(r as usize) && smeltr::core::bits::get_row(live.values, r as usize))
        .collect();
    let schema = Schema::new(&record(plan)).unwrap();
    let view = smeltr::format::record::RecordView::new(&plan.tree, |s| batch.peek(s));
    let chunk = Chunk::cut(&schema, &[(&view, &rows)], 0, &mut env.pool);
    drop(view);
    batch.reclaim(&mut env.pool);
    std::sync::Arc::new(chunk)
}

/// The record `plan` writes, its tag field the default's.
pub fn record(plan: &Plan) -> smeltr::core::column::DataType {
    smeltr::plan::dictionary::record_type(plan, smeltr::plan::config::DEFAULT_TAG_FIELD)
}

/// The record `plan` writes, of a pipeline whose schema gives each of `fields`, a text field, its description.
pub fn described(plan: &Plan, fields: &[(&str, &str)]) -> smeltr::io::settings::WrittenRecord {
    let fields: Vec<_> = (fields.iter())
        .map(|(field, description)| serde_json::json!({"field": field, "type": "str", "description": description}))
        .collect();
    let system = serde_json::json!({
        "version": 1,
        "sources": [{"id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
        "schemas": [{"id": "x", "title": "X", "fields": fields}],
        "destinations": [{"id": "lake", "type": "iceberg", "catalog": "http://c:8181", "namespace": "db", "table": "t"}],
        "pipelines": [{"id": "p", "name": "p", "produces": ["x"], "steps": []}],
        "routes": [{"id": "r", "source": "s", "pipeline": "p", "deliver": [{"to": ["lake"]}]}],
    });
    let system = smeltr::config_file::load_str(&system.to_string()).unwrap();
    let compiled = system.compile_topology().unwrap();
    let mut written = compiled.records.values().next().unwrap()[&smeltr::io::RecordOf::Route(0)].clone();
    written.record = record(plan);
    written
}

/// `Ok` when `records`, decoded as a source with `meta` decodes them, are what `encoding` reads; otherwise why not.
/// With `none` there is no text. With `utf-8` the text is the bytes without their byte-order mark, any bytes that do
/// not decode are replaced, and the record is marked. With `auto`, bytes with no NUL and no byte-order mark are read
/// as UTF-8 when they are UTF-8, and otherwise as Windows-1252, marked as a guess; other bytes `auto` reads are
/// `format::encoding`'s to test.
pub fn check_decoded(
    records: &[smeltr::io::SourceRecord],
    meta: &SourceMeta,
    encoding: Encoding,
) -> Result<(), String> {
    use smeltr::core::error::ExceptionKind;
    let mut pool = smeltr::core::buffer::BufferPool::new();
    let decoded = meta.decode(records, None::<&[&str]>, None, None, &mut pool);
    for (row, record) in records.iter().enumerate() {
        let bytes = record.bytes().unwrap();
        let object = decoded.record_object(meta, row);
        let text = object.get("_raw").and_then(|raw| raw.as_str()).unwrap_or_default();
        let marks: Vec<&ExceptionKind> = (decoded.repairs.iter())
            .filter(|(r, _)| *r as usize == row)
            .map(|(_, k)| k)
            .collect();
        let wanted = match encoding {
            Encoding::None => Some((String::new(), None)),
            Encoding::Fixed(cs) if cs == encoding_rs::UTF_8 => {
                let unmarked = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes);
                let replaced = std::str::from_utf8(unmarked)
                    .is_err()
                    .then_some(ExceptionKind::InvalidUtf8);
                Some((String::from_utf8_lossy(unmarked).to_string(), replaced))
            }
            Encoding::Auto if !bytes.contains(&0) && encoding_rs::Encoding::for_bom(bytes).is_none() => {
                Some(match std::str::from_utf8(bytes) {
                    Ok(read) => (read.to_string(), None),
                    Err(_) => (
                        encoding_rs::WINDOWS_1252
                            .decode_without_bom_handling(bytes)
                            .0
                            .to_string(),
                        Some(ExceptionKind::GuessedEncoding {
                            encoding: encoding_rs::WINDOWS_1252.name(),
                        }),
                    ),
                })
            }
            _ => None,
        };
        let Some((read, mark)) = wanted else { continue };
        if text != read || marks != mark.iter().collect::<Vec<_>>() {
            let why = format!("{encoding:?} read {bytes:?} as {text:?} marked {marks:?}, not {read:?} marked {mark:?}");
            decoded.batch.reclaim(&mut pool);
            return Err(why);
        }
    }
    decoded.batch.reclaim(&mut pool);
    Ok(())
}

/// What a receiver's record is filed under, each key as its sender named it, in the order host, source, sourcetype,
/// index, time, the time as microseconds.
pub fn filed(record: &smeltr::io::SourceRecord) -> Vec<(String, Vec<u8>)> {
    let mut filed = Vec::new();
    for key in ["host", "source", "sourcetype", "index"] {
        if let Some(text) = record.text(&format!("__source.{key}")) {
            filed.push((key.to_string(), text.into_owned().into_bytes()));
        }
    }
    if let Some(micros) = record.int("__source.time") {
        filed.push(("time".to_string(), micros.to_string().into_bytes()));
    }
    filed
}

/// A Kafka record's headers, each key and its value, in key order; `None` where its source kept none.
pub fn headers(record: &smeltr::io::SourceRecord) -> Option<Vec<(String, Vec<u8>)>> {
    use smeltr::core::variant::{Value, read};
    // Read from the record rather than its JSON, which leaves out an empty object: a record kept with no headers.
    let Value::Object(entries) = read(record.variant("__source.headers")?) else {
        return None;
    };
    let text = |v| match read(v) {
        Value::Str(s) => s.as_bytes().to_vec(),
        other => panic!("a header's value is text: {other:?}"),
    };
    let mut headers: Vec<_> = entries.map(|(k, v)| (k.to_string(), text(v))).collect();
    headers.sort();
    Some(headers)
}

/// The object an object source's record was read from, as `bucket/key`.
pub fn object_of(record: &smeltr::io::SourceRecord) -> String {
    let (bucket, key) = (record.text("__source.bucket"), record.text("__source.key"));
    format!("{}/{}", bucket.unwrap_or_default(), key.unwrap_or_default())
}

/// The partition a Kafka source's record was read from.
pub fn partition(record: &smeltr::io::SourceRecord) -> i32 {
    let partition = record
        .int("__source.partition")
        .expect("a record read from a partition");
    i32::try_from(partition).expect("a partition Kafka numbers")
}

/// The place of a source's record among the records of its partition or object.
pub fn offset(record: &smeltr::io::SourceRecord) -> i64 {
    record.int("__source.offset").expect("a record read at an offset")
}

/// How long a Kafka source may take to be assigned its partitions, or to report that the broker refused it.
pub const ASSIGNED_WITHIN: Duration = Duration::from_secs(60);
/// How long one poll of a Kafka source waits for records.
pub const KAFKA_POLL: Duration = Duration::from_millis(100);

/// Polls `source` until it is assigned `partitions` partitions, and panics once [`ASSIGNED_WITHIN`] has passed.
pub fn wait_assigned(source: &mut smeltr::io::kafka::KafkaSource, partitions: usize) {
    wait_until(
        &format!("the source to be assigned {partitions} partitions"),
        ASSIGNED_WITHIN,
        || {
            fake::poll(source, 1, 1 << 20, KAFKA_POLL).unwrap();
            smeltr::io::Source::assigned_partitions(source).len() == partitions
        },
    );
}
