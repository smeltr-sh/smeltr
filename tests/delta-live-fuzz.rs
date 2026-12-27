//! Generated cases against the Delta destination on LocalStack's and on SeaweedFS's S3, as `just live-up` runs them.
//!
//! Each seed draws a record, the table's partitioning, the file settings and the batches, and one or two destinations
//! write them at once to a new table, found by its location or through a Unity Catalog workspace. The table is then
//! read back from the bucket, and must hold:
//!
//! - a log of consecutive versions, each readable;
//! - each delivered row in exactly one added file, under the row's own partition values, and no file added twice;
//! - every added file in the bucket, and every data file in the bucket added or removed;
//! - each partition column in every file, unless the table leaves them out;
//! - each checkpoint what replaying the commits up to it gives;
//! - where the table has an identity column, a value of it in every row, on its grid, within the mark the row's
//!   commit leaves, and in no other row;
//! - where the table keeps in-commit timestamps, each commit opening with one later than the commit's before it;
//! - where another writer makes columns not nullable, no row that leaves one of them null, or empty in a partition
//!   column, and every such row refused;
//! - after maintenance beside the writers, nothing deleted, of the table's files or the files planted beside them;
//! - once the table keeps no removed file and no log entry, after maintenance, only the planted files under its root
//!   that no add or remove names deleted, and no log entry from its newest checkpoint on;
//! - every row once when Trino reads it, on SeaweedFS.
//!
//! A Delta source reads the table from its first commit on, beside the writers and the maintenance. It must send each
//! delivered row once, with the integers, booleans and text the row was written with.
//!
//! Point it at `S3_TEST_ENDPOINT`, `SEAWEEDFS_TEST_ENDPOINT` and `TRINO_TEST_URL`. Under `SMELTR_LIVE_TESTS=required` a missing one
//! fails rather than skips.

use crate::harness;
use crate::harness::fuzz::{self, Coverage, Rng};
use crate::harness::table_source;
use crate::live;
use smeltr::core::time::now_millis;
use smeltr::io::settings::GzipLevel;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::SortOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value, json};
use smeltr::io::parquet::Columns;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    AccessKey, AwsSignIn, Compression, DeltaDestinationConfig, DeltaTable, DestinationKind, S3Access, SecretRef,
    TableChanges, UnityCatalogTable,
};
use smeltr::io::table::Maintenance;
use smeltr::io::{Destination, ListedColumns, OwnedRecord};
use tokio_util::bytes::Bytes;

const BUCKET: &str = "delta-live";

/// Each seed makes a table and writes a few commits to it; this many run against each store.
const SEEDS: std::ops::Range<u64> = 0..48;

/// A multipart upload's part, as the destination cuts them: a file past it goes up in parts.
const PART_BYTES: u64 = 8 * 1024 * 1024;

/// Partition values that a path or a log escapes, or reads as null.
const ODD: [&str; 22] = [
    "",
    "a",
    "A",
    " ",
    "a b",
    "é",
    "日本語",
    "🦀",
    "/",
    "a/b",
    "=",
    "k=v",
    "%",
    "100%",
    "%2F",
    "+",
    ".",
    "..",
    "x?y#z",
    "\"q\"",
    "back\\slash",
    "tab\there",
];

const LONGS: [i64; 6] = [0, 1, -1, 42, i64::MIN, i64::MAX];
const DOUBLES: [f64; 6] = [0.0, 1.5, -2.25, 1e300, -1e-300, 3.0];
const TIMES: [&str; 3] = [
    "2024-01-01T00:00:00.000000Z",
    "1999-12-31T23:59:59.999999Z",
    "2030-06-15T12:30:45.123456Z",
];

/// The table properties that say how its files are written, and the values each is drawn from.
const FILE_PROPERTIES: [(&str, &[&str]); 3] = [
    (
        "delta.parquet.compression.codec",
        &["none", "uncompressed", "snappy", "GZIP", "lz4", "lz4_raw", "zstd"],
    ),
    ("delta.parquet.format.version", &["1.0.0", "2.12.0"]),
    ("delta.writePartitionColumnsToParquet", &["true", "false"]),
];

const COMPRESSIONS: [(Compression, &str); 5] = [
    (Compression::None, "none"),
    (Compression::Snappy, "snappy"),
    (Compression::Gzip(GzipLevel::Zlib(6)), "gzip"),
    (Compression::Lz4(0), "lz4"),
    (Compression::Zstd(1), "zstd"),
];

/// A field's declared type.
#[derive(Clone, Debug)]
enum Ty {
    Bool,
    Long,
    Double,
    Str,
    Time,
    Struct { fields: Vec<(String, Ty)>, open: bool },
    Array(Box<Ty>),
    Variant,
}

impl Ty {
    fn declared(&self) -> String {
        match self {
            Ty::Bool => "bool".into(),
            Ty::Long => "i64".into(),
            Ty::Double => "f64".into(),
            Ty::Str => "str".into(),
            Ty::Time => "datetime".into(),
            Ty::Struct { fields, open } => {
                let mut parts: Vec<String> = fields.iter().map(|(n, t)| format!("{n}: {}", t.declared())).collect();
                if *open {
                    parts.push("...".into());
                }
                format!("{{{}}}", parts.join(", "))
            }
            Ty::Array(element) => format!("array<{}>", element.declared()),
            Ty::Variant => "variant".into(),
        }
    }

    /// Its name in the coverage.
    fn name(&self) -> &'static str {
        match self {
            Ty::Bool => "bool",
            Ty::Long => "i64",
            Ty::Double => "f64",
            Ty::Str => "str",
            Ty::Time => "datetime",
            Ty::Struct { open: false, .. } => "struct",
            Ty::Struct { open: true, .. } => "open struct",
            Ty::Array(_) => "array",
            Ty::Variant => "variant",
        }
    }

    /// Whether the destination writes a partition value of it.
    fn partitionable(&self) -> bool {
        matches!(self, Ty::Bool | Ty::Long | Ty::Str | Ty::Time)
    }
}

fn ty(rng: &mut Rng, depth: usize, coverage: &mut Coverage) -> Ty {
    let t = match rng.below(if depth < 2 { 10 } else { 6 }) {
        0 => Ty::Bool,
        1 => Ty::Long,
        2 => Ty::Double,
        3 | 4 => Ty::Str,
        5 => Ty::Time,
        6 => Ty::Variant,
        7 | 8 => Ty::Struct {
            fields: (0..1 + rng.below(3))
                .map(|i| (format!("s{i}"), ty(rng, depth + 1, coverage)))
                .collect(),
            open: rng.chance(2),
        },
        _ => Ty::Array(Box::new(ty(rng, depth + 1, coverage))),
    };
    coverage.reach(format!("type {}", t.name()));
    t
}

/// Any JSON, for a variant or an open struct's other keys.
fn any(rng: &mut Rng, depth: usize) -> Value {
    match rng.below(if depth < 2 { 7 } else { 5 }) {
        0 => Value::Null,
        1 => json!(rng.chance(2)),
        2 => json!(*rng.pick(&LONGS)),
        3 => json!(*rng.pick(&DOUBLES)),
        4 => json!(text(rng)),
        5 => Value::Array((0..rng.below(3)).map(|_| any(rng, depth + 1)).collect()),
        _ => Value::Object(
            (0..rng.below(3))
                .map(|_| (rng.pick(&ODD).to_string(), any(rng, depth + 1)))
                .collect(),
        ),
    }
}

/// A string: one of `ODD`, or up to a few hundred characters drawn from ASCII and beyond.
fn text(rng: &mut Rng) -> String {
    if rng.chance(2) {
        return rng.pick(&ODD).to_string();
    }
    const CHARS: [char; 12] = ['a', 'Z', '0', ' ', '"', '\\', '/', '\n', '\u{1}', 'é', '中', '😀'];
    (0..rng.below(300)).map(|_| *rng.pick(&CHARS)).collect()
}

/// `len` letters and digits that no codec shrinks much.
fn noise(rng: &mut Rng, len: usize) -> String {
    const ALNUM: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    (0..len).map(|_| *rng.pick(ALNUM) as char).collect()
}

fn time(rng: &mut Rng) -> String {
    format!(
        "{}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        1970 + rng.below(100),
        1 + rng.below(12),
        1 + rng.below(28),
        rng.below(24),
        rng.below(60),
        rng.below(60),
        rng.below(1_000_000)
    )
}

/// A value of `ty`, or null one time in six.
fn value(rng: &mut Rng, ty: &Ty) -> Value {
    if rng.chance(6) {
        return Value::Null;
    }
    match ty {
        Ty::Bool => json!(rng.chance(2)),
        Ty::Long => json!(if rng.chance(2) {
            *rng.pick(&LONGS)
        } else {
            rng.next_u64() as i64
        }),
        Ty::Double => json!(*rng.pick(&DOUBLES)),
        Ty::Str => json!(text(rng)),
        Ty::Time => json!(time(rng)),
        Ty::Struct { fields, open } => {
            let mut object = Map::new();
            for (name, t) in fields {
                if !rng.chance(5) {
                    object.insert(name.clone(), value(rng, t));
                }
            }
            if *open && rng.chance(2) {
                object.insert(rng.pick(&ODD).to_string(), any(rng, 1));
            }
            Value::Object(object)
        }
        Ty::Array(element) => Value::Array((0..rng.below(4)).map(|_| value(rng, element)).collect()),
        Ty::Variant => any(rng, 0),
    }
}

/// A partition column's value, from a few per type so rows share partitions.
fn partition_value(rng: &mut Rng, ty: &Ty) -> Value {
    if rng.chance(8) {
        return Value::Null;
    }
    match ty {
        Ty::Bool => json!(rng.chance(2)),
        Ty::Long => json!(*rng.pick(&LONGS)),
        Ty::Str => json!(rng.pick(&ODD)),
        Ty::Time => json!(rng.pick(&TIMES)),
        other => unreachable!("{other:?} is no partition column"),
    }
}

/// The partition value the log holds for a row's `value`: null for a missing, null or empty one.
fn expected_partition(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// What a writer does after handing over a batch.
#[derive(Clone, Copy, Debug)]
enum Then {
    Nothing,
    /// Waits out the file interval, so the commit that ends it is the writer's own.
    WaitInterval,
}

struct Batch {
    id: u64,
    rows: Vec<String>,
    then: Then,
    /// The rows, by their place in `rows`, that a column made not nullable refuses.
    refused: BTreeSet<usize>,
}

/// A batch as a writer hands it over.
struct Sent {
    id: u64,
    rows: Vec<OwnedRecord>,
    then: Then,
    refused: BTreeSet<usize>,
}

struct Case {
    fields: Vec<(String, Ty)>,
    partition_by: Vec<String>,
    unity: bool,
    compression: Compression,
    max_object_bytes: usize,
    file_interval: Duration,
    /// The table properties another writer sets right after the table is made.
    properties: Vec<(&'static str, String)>,
    /// The start and step of the identity column `seq` another writer adds before any row is written.
    identity: Option<(i64, i64)>,
    /// Whether another writer enables in-commit timestamps before any row is written.
    in_commit_timestamps: bool,
    /// The columns another writer makes not nullable before any row is written.
    not_nullable: Vec<String>,
    /// Whether the writers may add columns. The table they create needs none.
    evolve_schema: bool,
    /// Whether the writers may maintain the table.
    maintain_table: bool,
    /// Whether another writer, once the writers are done, sets the table to keep no removed file and no log entry.
    keep_nothing: bool,
    /// The columns the table is sorted by; none when it is empty.
    order: Vec<String>,
    /// Whether `order` is the destination's `sortOrder`, and not what the rows name.
    order_by_default: bool,
    writers: Vec<Vec<Batch>>,
    /// Each row's partition values by its id, in `partition_by`'s order.
    rows: BTreeMap<i64, Vec<Option<String>>>,
}

impl Case {
    /// Whether the table asks for files without its partition columns.
    fn leaves_out_partitions(&self) -> bool {
        let asked = ("delta.writePartitionColumnsToParquet", "false".to_string());
        self.properties.contains(&asked)
    }

    /// The case without its rows, for a failure's message.
    fn summary(&self) -> String {
        let fields: Vec<String> = self
            .fields
            .iter()
            .map(|(n, t)| format!("{n}: {}", t.declared()))
            .collect();
        let writers: Vec<Vec<String>> = (self.writers.iter())
            .map(|w| {
                w.iter()
                    .map(|b| format!("{}x{} {:?}", b.id, b.rows.len(), b.then))
                    .collect()
            })
            .collect();
        format!(
            "fields [{}], partitionBy {:?}, unity {}, {:?}, maxObjectBytes {}, fileInterval {:?}, \
             properties {:?}, identity {:?}, inCommitTimestamps {}, not nullable {:?}, maintain {}, keep nothing {}, \
             sort order {:?}, the destination's {}, batches {writers:?}",
            fields.join("; "),
            self.partition_by,
            self.unity,
            self.compression,
            self.max_object_bytes,
            self.file_interval,
            self.properties,
            self.identity,
            self.in_commit_timestamps,
            self.not_nullable,
            self.maintain_table,
            self.keep_nothing,
            self.order,
            self.order_by_default
        )
    }
}

/// The case of `seed`. Every eighth is big, since each costs a dozen megabytes.
fn case(seed: u64, rng: &mut Rng, orders: &mut Rng, coverage: &mut Coverage) -> Case {
    // A big case writes files past a multipart part; a wide one rolls files at their size.
    let size = if seed.is_multiple_of(8) {
        "big"
    } else if rng.chance(3) {
        "wide"
    } else {
        "narrow"
    };
    coverage.reach(format!("rows {size}"));
    let mut fields = Vec::new();
    for i in 0..1 + rng.below(5) {
        let t = if i == 0 && !rng.chance(3) {
            coverage.reach("type str");
            Ty::Str
        } else {
            ty(rng, 0, coverage)
        };
        fields.push((format!("f{i}"), t));
    }
    let mut partition_by = Vec::new();
    if size != "big" {
        for (name, t) in &fields {
            if t.partitionable() && partition_by.len() < 2 && !rng.chance(3) {
                coverage.reach(format!("partition by {}", t.name()));
                partition_by.push(name.clone());
            }
        }
    }
    coverage.reach(format!("partition columns {}", partition_by.len()));
    let pad = match size {
        "big" => {
            fields.push(("pad".into(), Ty::Str));
            Some(6000..6001)
        }
        "wide" => {
            fields.push(("pad".into(), Ty::Str));
            Some(1000..2000)
        }
        _ => None,
    };
    let unity = rng.chance(3);
    coverage.reach(if unity { "unity catalog" } else { "location" });
    let (compression, codec) = if size == "big" {
        COMPRESSIONS[0]
    } else {
        *rng.pick(&COMPRESSIONS)
    };
    coverage.reach(format!("compression {codec}"));
    let compression = match compression.level() {
        Some(_) if codec != "lz4" && rng.chance(2) => {
            coverage.reach("compression level");
            // The parquet writer's levels.
            let level = 1 + rng.below(9) as u8;
            match compression {
                Compression::Gzip(_) => Compression::Gzip(GzipLevel::Zlib(level)),
                Compression::Zstd(_) => Compression::Zstd(level),
                other => other,
            }
        }
        _ => compression,
    };
    let max_object_bytes = if size == "big" {
        64 << 20
    } else {
        *rng.pick(&[64 << 10, 80 << 10, 128 << 10, 1 << 20])
    };
    let file_interval = Duration::from_secs(5 + rng.below(3) as u64);
    let mut properties = Vec::new();
    let mut checkpoint_interval = (!rng.chance(2)).then(|| 2 + rng.below(3));
    coverage.reach(match checkpoint_interval {
        Some(_) => "checkpoint interval set",
        None => "checkpoint interval default",
    });
    let writer_count = if size == "big" { 1 } else { 1 + rng.below(2) };
    coverage.reach(format!("writers {writer_count}"));
    let wait_once = rng.chance(6);
    let mut rows = BTreeMap::new();
    let mut writers = Vec::new();
    let mut batch_id = 0;
    for w in 0..writer_count {
        let mut batches = Vec::new();
        let count = if size == "big" {
            1 + rng.below(4)
        } else {
            1 + rng.below(6)
        };
        for b in 0..count {
            batch_id += 1;
            let row_count = if size == "big" { 2000 / count } else { 1 + rng.below(60) };
            let mut texts = Vec::new();
            for _ in 0..row_count {
                let id = rows.len() as i64 + 1;
                let mut object = Map::new();
                object.insert("id".into(), json!(id));
                for (name, t) in &fields {
                    if name == "pad" {
                        let range = pad.clone().unwrap();
                        let len = range.start + rng.below(range.end - range.start);
                        object.insert(name.clone(), json!(noise(rng, len)));
                        continue;
                    }
                    // A field left out reads as null.
                    if rng.chance(10) {
                        continue;
                    }
                    let v = if partition_by.contains(name) {
                        partition_value(rng, t)
                    } else {
                        value(rng, t)
                    };
                    object.insert(name.clone(), v);
                }
                rows.insert(
                    id,
                    (partition_by.iter())
                        .map(|p| expected_partition(object.get(p)))
                        .collect(),
                );
                texts.push(Value::Object(object).to_string());
            }
            let then = if wait_once && w == 0 && b == 0 {
                Then::WaitInterval
            } else {
                Then::Nothing
            };
            coverage.reach(format!("then {then:?}"));
            batches.push(Batch {
                id: batch_id,
                rows: texts,
                then,
                refused: BTreeSet::new(),
            });
        }
        writers.push(batches);
    }
    let identity = rng
        .chance(2)
        .then(|| (*rng.pick(&[1, -100, 1 << 40]), *rng.pick(&[1, 3, -2])));
    coverage.reach(match identity {
        Some(_) if writer_count == 2 => "identity two writers",
        Some(_) => "identity one writer",
        None => "no identity column",
    });
    let in_commit_timestamps = rng.chance(2);
    coverage.reach(if in_commit_timestamps {
        "in-commit timestamps"
    } else {
        "no in-commit timestamps"
    });
    let evolve_schema = rng.chance(2);
    coverage.reach(if evolve_schema {
        "evolve schema on"
    } else {
        "evolve schema off"
    });
    let maintain_table = rng.chance(2);
    coverage.reach(if maintain_table {
        "table maintenance on"
    } else {
        "table maintenance off"
    });
    // Drawn last, so the draws before it are each seed's as they were.
    let not_nullable: Vec<String> = match rng.chance(3) {
        true => (fields.iter())
            .filter(|(name, t)| name != "pad" && (t.partitionable() || matches!(t, Ty::Double)))
            .filter(|_| rng.chance(2))
            .map(|(name, _)| name.clone())
            .collect(),
        false => Vec::new(),
    };
    coverage.reach(match not_nullable.iter().any(|n| partition_by.contains(n)) {
        true => "not nullable partition column",
        false if not_nullable.is_empty() => "every column nullable",
        false => "not nullable column",
    });
    let keep_nothing = rng.chance(2);
    coverage.reach(if keep_nothing {
        "keep nothing"
    } else {
        "keep the defaults"
    });
    // A short interval commits nearly every batch on its own, so a partition gathers the small files compaction
    // rewrites.
    let short_interval = rng.chance(3);
    let file_interval = if short_interval {
        coverage.reach("file interval short");
        Duration::from_millis(20)
    } else {
        file_interval
    };
    for batch in writers.iter_mut().flatten() {
        for (i, text) in batch.rows.iter().enumerate() {
            let object: Map<String, Value> = serde_json::from_str(text).unwrap();
            let refusing = not_nullable.iter().find_map(|name| match object.get(name) {
                None | Some(Value::Null) => Some("row null in a not nullable column"),
                Some(Value::String(s)) if s.is_empty() && partition_by.contains(name) => {
                    Some("row empty in a not nullable partition column")
                }
                Some(_) => None,
            });
            if let Some(reach) = refusing {
                coverage.reach(reach);
                batch.refused.insert(i);
                rows.remove(&object["id"].as_i64().unwrap());
            }
        }
    }
    let mut order = Vec::new();
    if orders.chance(2) {
        for (name, t) in &fields {
            if (t.partitionable() || matches!(t, Ty::Double)) && order.len() < 2 && orders.chance(2) {
                order.push(name.clone());
            }
        }
    }
    // Compaction then has the small files of a clustered table to merge. It takes only those a checkpoint holds, so one
    // is due at every version: the last run finds every file, whenever the runs beside the writers came.
    if order.is_empty() && partition_by.is_empty() && short_interval && maintain_table {
        order.push("id".to_string());
        checkpoint_interval = Some(1);
    }
    properties.extend(checkpoint_interval.map(|commits| ("delta.checkpointInterval", commits.to_string())));
    coverage.reach(format!("sort order of {}", order.len()));
    let order_by_default = !order.is_empty() && orders.chance(2);
    if order_by_default {
        coverage.reach("sort order of the destination");
    }
    for (property, values) in FILE_PROPERTIES {
        if orders.chance(2) {
            let value = *orders.pick(values);
            coverage.reach(format!("{property} {value}"));
            properties.push((property, value.to_string()));
        }
    }
    Case {
        order,
        order_by_default,
        fields,
        partition_by,
        unity,
        compression,
        max_object_bytes,
        file_interval,
        properties,
        identity,
        in_commit_timestamps,
        not_nullable,
        evolve_schema,
        maintain_table,
        keep_nothing,
        writers,
        rows,
    }
}

/// What the run saw, for the coverage.
#[derive(Default)]
struct Seen {
    checkpoints: usize,
    multipart: bool,
    rolled: bool,
    compacted: bool,
    /// A file of several rows is in the table's sort order.
    sorted: bool,
    /// The table was created clustered.
    clustered: bool,
    /// A file of a clustered table names Smeltr as its clustering provider.
    provider: bool,
    /// A file of a clustered table names no clustering provider.
    no_provider: bool,
    cleaned: bool,
    orphans_removed: bool,
    /// The log's last version.
    latest: i64,
    /// The key of each file the table holds at its last version.
    files: BTreeSet<String>,
}

#[test]
fn live_generated_tables_hold_every_row_once_in_a_consistent_log() {
    let name = "live_generated_tables_hold_every_row_once_in_a_consistent_log";
    let (Some(trino), seaweedfs) = (live::trino(name), live::seaweedfs(name)) else {
        return;
    };
    live::each_s3(name, |s3| {
        live::bucket(s3, BUCKET);
        // Trino's catalog reads SeaweedFS (`tests/live/trino/delta.properties`).
        let trino = (seaweedfs.as_deref() == Some(s3)).then_some(trino.as_str());
        let mut coverage = Coverage::new(
            [
                "type bool",
                "type i64",
                "type f64",
                "type str",
                "type datetime",
                "type struct",
                "type open struct",
                "type array",
                "type variant",
                "partition by bool",
                "partition by i64",
                "partition by str",
                "partition by datetime",
                "partition columns 0",
                "partition columns 1",
                "partition columns 2",
                "rows big",
                "rows wide",
                "rows narrow",
                "unity catalog",
                "location",
                "compression none",
                "compression snappy",
                "compression gzip",
                "compression lz4",
                "compression zstd",
                "compression level",
                "checkpoint interval set",
                "checkpoint interval default",
                "identity one writer",
                "identity two writers",
                "no identity column",
                "in-commit timestamps",
                "no in-commit timestamps",
                "every column nullable",
                "not nullable column",
                "not nullable partition column",
                "row null in a not nullable column",
                "row empty in a not nullable partition column",
                "evolve schema on",
                "evolve schema off",
                "table maintenance on",
                "table maintenance off",
                "writers 1",
                "writers 2",
                "then Nothing",
                "then WaitInterval",
                "checkpoint written",
                "multipart upload",
                "file rolled",
                "keep nothing",
                "keep the defaults",
                "file interval short",
                "files compacted",
                "sort order of 0",
                "sort order of 1",
                "sort order of 2",
                "sort order of the destination",
                "file in the sort order",
                "created clustered",
                "file naming a clustering provider",
                "file naming no clustering provider",
                "log cleaned",
                "orphans removed",
                "comments given again",
                "comments with evolve schema off",
            ]
            .map(String::from)
            .into_iter()
            .chain((FILE_PROPERTIES.iter()).flat_map(|(p, values)| values.iter().map(move |v| format!("{p} {v}")))),
        );
        fuzz::run(SEEDS, |seed| {
            let mut rng = Rng::seeded(seed);
            // Drawn apart, so that this draw does not change what each seed reaches.
            let mut orders = Rng::seeded(!seed);
            let case = case(seed, &mut rng, &mut orders, &mut coverage);
            let seen = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(s3, trino, seed, &case))).map_err(
                |panic| {
                    let why = (panic.downcast_ref::<String>().cloned())
                        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    format!("{why}\n  case: {}", case.summary())
                },
            )?;
            if seen.checkpoints > 0 {
                coverage.reach("checkpoint written");
            }
            if seen.multipart {
                coverage.reach("multipart upload");
            }
            if seen.rolled {
                coverage.reach("file rolled");
            }
            if seen.compacted {
                coverage.reach("files compacted");
            }
            if seen.sorted {
                coverage.reach("file in the sort order");
            }
            if seen.clustered {
                coverage.reach("created clustered");
            }
            if seen.provider {
                coverage.reach("file naming a clustering provider");
            }
            if seen.no_provider {
                coverage.reach("file naming no clustering provider");
            }
            if seen.cleaned {
                coverage.reach("log cleaned");
            }
            if !case.keep_nothing {
                coverage.reach(match case.evolve_schema {
                    true => "comments given again",
                    false => "comments with evolve schema off",
                });
            }
            if seen.orphans_removed {
                coverage.reach("orphans removed");
            }
            Ok(())
        });
        coverage.assert_complete();
    });
}

fn stored(name: &str) -> SecretRef {
    SecretRef::LeaderStored {
        name: name.to_string(),
        version: 1,
    }
}

/// Writes `case` to a new table, maintaining it beside the writers, and checks what the bucket then holds. Trino reads
/// the table back where `trino` is given.
fn run(s3: &str, trino: Option<&str>, seed: u64, case: &Case) -> Seen {
    let root = format!(
        "fuzz{seed}_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let declarations: String = (case.fields.iter())
        .map(|(n, t)| format!("{n}: {}; ", t.declared()))
        .collect();
    let plan = harness::compile_ok(vec![harness::code(
        0,
        &format!("id: i64; {declarations}Object.assign($, json(_raw));"),
    )]);
    let described: Vec<(&str, String)> = (case.fields.iter())
        .map(|(name, _)| (name.as_str(), format!("the {name}\n of a row")))
        .collect();
    let described: Vec<(&str, &str)> = described.iter().map(|(name, text)| (*name, text.as_str())).collect();
    let record = harness::described(&plan, &described);
    let config = DeltaDestinationConfig {
        other_keys: Default::default(),
        table: DeltaTable {
            location: if case.unity {
                String::new()
            } else {
                format!("s3://{BUCKET}/{root}")
            },
            unity_catalog: case.unity.then(|| UnityCatalogTable {
                workspace: workspace(format!("s3://{BUCKET}/{root}")),
                table: "catalog.web.access".to_string(),
                client_id: "app".to_string(),
                client_secret: stored("client-secret"),
            }),
            storage: S3Access {
                region: Some("us-east-1".to_string()),
                endpoint: Some(s3.to_string()),
                auth_endpoint: None,
                sign_in: if case.unity {
                    AwsSignIn::Host
                } else {
                    AwsSignIn::Key(AccessKey {
                        id: stored("key-id"),
                        secret: stored("key"),
                    })
                },
            },
        },
        partition_by: case.partition_by.clone(),
        sort_order: match case.order_by_default {
            true => case.order.clone(),
            false => Vec::new(),
        },
        compression: case.compression,
        in_flight: 2,
        max_object_bytes: case.max_object_bytes,
        file_interval: case.file_interval,
        changes: TableChanges {
            // Opened first with auto-create off, which the missing table refuses.
            auto_create: false,
            evolve_schema: case.evolve_schema,
            maintain_table: case.maintain_table,
            sorted_file_cluster_bytes: None,
        },
        listed: Default::default(),
        comment: None,
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("key-id".to_string(), 1, "test".to_string()),
        ("key".to_string(), 1, "test".to_string()),
        ("client-secret".to_string(), 1, "s3cr3t".to_string()),
    ]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), record)]);
    let uncreated = smeltr::io::build_destination(
        &crate::harness::destination(DestinationKind::Delta(config.clone())),
        &crate::harness::queue_account(),
        metrics.clone(),
        &secrets,
        Some(&records),
    )
    .expect("built");
    let config = DeltaDestinationConfig {
        changes: TableChanges {
            auto_create: true,
            ..config.changes
        },
        ..config
    };
    let build = || {
        smeltr::io::build_destination(
            &crate::harness::destination(DestinationKind::Delta(config.clone())),
            &crate::harness::queue_account(),
            metrics.clone(),
            &secrets,
            Some(&records),
        )
        .expect("built")
    };
    let listed = (!case.order.is_empty() && !case.order_by_default).then(|| {
        std::sync::Arc::new(ListedColumns {
            sort_order: Some(case.order.clone()),
            ..Default::default()
        })
    });
    // What the source must send: each row the table takes, by its id.
    let delivered: BTreeMap<i64, Map<String, Value>> = (case.writers.iter().flatten())
        .flat_map(|batch| {
            batch
                .rows
                .iter()
                .enumerate()
                .filter(|(i, _)| !batch.refused.contains(i))
        })
        .map(|(_, text)| {
            let row: Map<String, Value> = serde_json::from_str(text).unwrap();
            (row["id"].as_i64().unwrap(), row)
        })
        .collect();
    let writers: Vec<Vec<Sent>> = (case.writers.iter())
        .map(|batches| {
            (batches.iter())
                .map(|b| {
                    let texts: Vec<&str> = b.rows.iter().map(String::as_str).collect();
                    let chunk = harness::cut(&plan, &texts);
                    let rows = (0..texts.len() as u32)
                        .map(|row| OwnedRecord {
                            payload: smeltr::plan::config::Payload::Record,
                            columns: Some(Columns {
                                chunk: chunk.clone(),
                                row,
                            }),
                            // Through Unity Catalog, every other row names the default table, which takes it as the
                            // rows naming none.
                            placement: (case.unity && row % 2 == 0).then(|| "catalog.web.access".to_string()),
                            record_of: Some(smeltr::io::RecordOf::Route(0)),
                            listed: listed.clone(),
                            ..OwnedRecord::default()
                        })
                        .collect();
                    Sent {
                        id: b.id,
                        rows,
                        then: b.then,
                        refused: b.refused.clone(),
                    }
                })
                .collect()
        })
        .collect();
    let some_rows = writers[0][0].rows.clone();
    let rows = &some_rows;
    let refused = harness::fake::hand_over(&*uncreated, 0, rows).expect("answered");
    assert!(
        refused.len() == rows.len() && refused.iter().all(|r| r.reason.contains("`auto-create` is off")),
        "a missing table is refused with auto-create off: {refused:?}"
    );
    drop(uncreated);
    // A table is made when its first rows are prepared.
    let made = || {
        let d = build();
        d.prepare(rows).expect("made");
        d
    };
    // Setting the properties needs the table: the first writer makes it, and finds the change on its first commit.
    // An identity column, in-commit timestamps, columns not nullable and files without partition columns are there
    // before any writer opens the table, as they are for a table another engine made. Otherwise the writers race to
    // make it.
    let before = case.identity.is_some()
        || case.in_commit_timestamps
        || !case.not_nullable.is_empty()
        || case.leaves_out_partitions();
    let mut first = match (before, case.properties.is_empty()) {
        (true, _) => {
            drop(made());
            amend(
                s3,
                &root,
                &case.properties,
                case.identity,
                case.in_commit_timestamps,
                &case.not_nullable,
            );
            None
        }
        (false, false) => {
            let d = made();
            amend(s3, &root, &case.properties, None, false, &[]);
            Some(d)
        }
        (false, true) => None,
    };
    // Each writer is built here and opens the table when it first prepares rows, so the writers still race to make it.
    let mut destinations: Vec<_> = writers.iter().map(|_| first.take().unwrap_or_else(build)).collect();
    let written = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let driving: Vec<_> = (destinations.iter_mut().zip(writers))
            .map(|(d, batches)| scope.spawn(move || drive(d.as_mut(), batches, case.file_interval)))
            .collect();
        // Maintenance runs on a thread of its own, as the worker's does, beside the writers' commits.
        let maintaining = scope.spawn(|| {
            for run in 0.. {
                if written.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                live::maintain(if run % 2 == 0 {
                    Maintenance::Hourly
                } else {
                    Maintenance::Daily
                });
                std::thread::sleep(live::MAINTAIN_EVERY);
            }
        });
        let reading = scope.spawn(|| read_by_source(s3, &config, &case.fields, &delivered));
        let driven: Vec<_> = driving.into_iter().map(|d| d.join()).collect();
        let read = reading.join();
        // Before a failure is raised: the scope waits for the maintenance to end.
        written.store(true, std::sync::atomic::Ordering::Release);
        for d in driven {
            d.expect("the writer delivered");
        }
        read.expect("the source read the table");
        maintaining.join().expect("maintained");
    });
    // With the writers still open, so the table is listed: every file is days younger than the table's retention, so
    // nothing in the bucket may go, the table's or not.
    let planted = planted(&root);
    for key in &planted {
        put(s3, key, b"0");
    }
    let before = keys(s3, &root);
    live::maintain(Maintenance::Hourly);
    live::maintain(Maintenance::Daily);
    let after = keys(s3, &root);
    let gone: Vec<_> = before.difference(&after).collect();
    assert!(
        gone.is_empty(),
        "maintenance deleted {gone:?}, each younger than the table's retention"
    );
    for key in &planted {
        delete(s3, key);
    }
    let mut seen = verify(s3, &root, case);
    if let Some(trino) = trino {
        read_by_trino(trino, &root, case);
    }
    if case.keep_nothing {
        keep_nothing(s3, &root, &mut seen, case);
        if let Some(trino) = trino {
            read_by_trino(trino, &root, case);
        }
    }
    drop(destinations);
    // With no removed log entry kept, the commit that has the table's columns may be gone.
    if !case.keep_nothing {
        let given: BTreeMap<String, String> = (case.fields.iter())
            .map(|(name, _)| (name.clone(), format!("the {name} of a row")))
            .collect();
        // Only these rows give the table a comment.
        let mut commenting = rows.to_vec();
        commenting[0].table_description = Some("Rows of one kind".into());
        let made = || build().prepare(&commenting).expect("made");
        made();
        let table_expected = case.evolve_schema.then_some("Rows of one kind");
        assert_eq!(
            metadata(s3, &root)["description"].as_str(),
            table_expected,
            "the table's comment"
        );
        let expected = match case.evolve_schema {
            true => given,
            false => BTreeMap::new(),
        };
        assert_eq!(comments(s3, &root), expected, "the columns' comments");
        clear_comments(s3, &root, case.in_commit_timestamps);
        made();
        assert_eq!(comments(s3, &root), expected, "the comments given again");
        let given_again = metadata(s3, &root);
        assert_eq!(
            given_again["description"].as_str(),
            table_expected,
            "the table's comment given again"
        );
    }
    seen
}

/// The newest metadata in the log of the table at `root`.
fn metadata(s3: &str, root: &str) -> Value {
    let versions = log_versions(&keys(s3, &format!("{root}/_delta_log/")), root);
    let mut commits = versions
        .iter()
        .rev()
        .filter_map(|version| commit(s3, root, *version).ok());
    let held = |actions: Vec<Value>| actions.iter().find_map(|a| a.get("metaData").cloned());
    commits.find_map(held).expect("a commit holds the table's metadata")
}

/// The comment of each of the table's columns that has one, by the column's name.
fn comments(s3: &str, root: &str) -> BTreeMap<String, String> {
    let schema: Value = serde_json::from_str(metadata(s3, root)["schemaString"].as_str().unwrap()).unwrap();
    let text = |value: &Value| value.as_str().map(str::to_string);
    (schema["fields"].as_array().unwrap().iter())
        .filter_map(|f| Some((text(&f["name"])?, text(&f["metadata"]["comment"])?)))
        .collect()
}

/// Clears the table's comment and every column's, as another writer would.
fn clear_comments(s3: &str, root: &str, timestamps: bool) {
    let mut metadata = metadata(s3, root);
    let mut schema: Value = serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    for field in schema["fields"].as_array_mut().unwrap() {
        field["metadata"].as_object_mut().unwrap().remove("comment");
    }
    metadata["schemaString"] = json!(schema.to_string());
    metadata.as_object_mut().unwrap().remove("description");
    let mut info = json!({"timestamp": 0, "operation": "CHANGE COLUMN", "engineInfo": "fuzz"});
    if timestamps {
        // A time later than that of every earlier commit. Each of those is this clock's time or one more than the
        // commit before it.
        info["inCommitTimestamp"] = json!(now_millis() + 1000);
    }
    let actions = [json!({"commitInfo": info}), json!({"metaData": metadata})];
    put_next(s3, root, &actions);
}

/// Reads the table of `config`, which writers are filling, with a Delta source, and checks that it sends each of
/// `delivered` once: a row's fields by its id.
fn read_by_source(
    s3: &str,
    config: &DeltaDestinationConfig,
    fields: &[(String, Ty)],
    delivered: &BTreeMap<i64, Map<String, Value>>,
) {
    let table = match &config.table.unity_catalog {
        Some(unity) => json!({"unityCatalog": {
            "workspace": unity.workspace, "table": unity.table, "clientId": unity.client_id,
            "clientSecret": {"secret": "client-secret", "version": 1}}}),
        None => json!({"location": config.table.location}),
    };
    let read_as = |ty: &Ty| match ty {
        Ty::Bool => "bool",
        Ty::Long => "i64",
        Ty::Double => "f64",
        Ty::Str => "str",
        Ty::Time => "datetime",
        Ty::Struct { .. } | Ty::Array(_) | Ty::Variant => "variant",
    };
    let fields: Vec<(&str, &str)> = std::iter::once(("id", "i64"))
        .chain(fields.iter().map(|(name, ty)| (name.as_str(), read_as(ty))))
        .collect();
    let mut source = table_source::open(table_source::delta(s3, table), &fields, "earliest", "s3cr3t");
    let mut rows = table_source::read(source.as_mut(), &fields, delivered.len(), REACH_DESTINATION);
    rows.sort_by_key(|row| row[0].as_i64());
    let ids: Vec<i64> = rows.iter().map(|row| row[0].as_i64().expect("an id")).collect();
    assert_eq!(
        ids,
        delivered.keys().copied().collect::<Vec<_>>(),
        "the rows the source sent"
    );
    for (row, sent) in rows.iter().zip(delivered.values()) {
        for (value, (name, ty)) in row.iter().zip(&fields) {
            // An empty string in a partition column is null in the table.
            let partition = config.partition_by.iter().any(|p| p == name);
            let sent = sent.get(*name).filter(|v| !(partition && *v == ""));
            if ["i64", "bool", "str"].contains(ty) {
                assert_eq!(value, sent.unwrap_or(&Value::Null), "{name} of row {}", row[0]);
            }
        }
    }
}

/// Files beside the table at `root` and under it that no add or remove names.
fn planted(root: &str) -> [String; 6] {
    [
        format!("{root}2/x.parquet"),
        format!("{root}/_other/x.parquet"),
        format!("{root}/.hidden/x.parquet"),
        format!("{root}/p=1/.x.crc"),
        format!("{root}/orphan.parquet"),
        format!("{root}/p=1/q=2/orphan.parquet"),
    ]
}

/// Sets the table to keep no removed file and no log entry, as another writer would, plants files no add or remove
/// names, and maintains the table. A maintained table then loses the planted files under its root, except those of a
/// path part starting with `_` or `.`, and the log entries before its newest checkpoint. It keeps every file of the
/// version it had, and each commit maintenance adds is a compaction. A table not maintained loses nothing and gains no
/// commit.
fn keep_nothing(s3: &str, root: &str, seen: &mut Seen, case: &Case) {
    let mut metadata = (0..=seen.latest)
        .rev()
        .find_map(|v| (commit(s3, root, v).ok()?.into_iter()).find_map(|a| a.get("metaData").cloned()))
        .expect("a metaData");
    for key in ["delta.deletedFileRetentionDuration", "delta.logRetentionDuration"] {
        metadata["configuration"][key] = json!("interval 0 seconds");
    }
    let mut info = json!({"commitInfo": {"timestamp": now_millis(), "operation": "SET TBLPROPERTIES",
                                          "engineInfo": "fuzz"}});
    if case.in_commit_timestamps {
        info["commitInfo"]["inCommitTimestamp"] = json!(now_millis());
    }
    seen.latest += 1;
    put_commit(s3, root, seen.latest, &[info, json!({"metaData": metadata})]);
    let planted = planted(root);
    for key in &planted {
        put(s3, key, b"0");
    }
    let before = keys(s3, root);
    live::maintain(Maintenance::Daily);
    let after = keys(s3, root);
    let lost: Vec<_> = seen.files.difference(&after).collect();
    assert!(
        lost.is_empty(),
        "maintenance deleted {lost:?}, each a file of the table's last version"
    );
    let orphans: BTreeSet<&String> = planted.iter().filter(|k| k.ends_with("/orphan.parquet")).collect();
    let deleted: BTreeSet<&String> = planted.iter().filter(|k| !after.contains(*k)).collect();
    let versions = log_versions(&after, root);
    if !case.maintain_table {
        let gone: Vec<_> = before.difference(&after).collect();
        assert!(
            gone.is_empty(),
            "maintenance deleted {gone:?} from a table not maintained"
        );
    } else {
        assert_eq!(deleted, orphans, "the planted files maintenance deleted");
        seen.orphans_removed = true;
        let first = *versions.first().expect("a version");
        seen.cleaned = first > 0;
        assert!(
            first == 0 || after.contains(&format!("{root}/_delta_log/{first:020}.checkpoint.parquet")),
            "the log starts at {first}, where it has no checkpoint"
        );
    }
    let last = seen.latest.max(*versions.last().expect("a version"));
    assert_eq!(
        versions,
        (versions[0]..=last).collect::<Vec<_>>(),
        "the log's versions are not consecutive to its last"
    );
    // Maintenance writes the checkpoint that is due, then may compact files that no earlier checkpoint held.
    assert!(
        case.maintain_table || last == seen.latest,
        "maintenance committed to a table not maintained"
    );
    for version in seen.latest + 1..=last {
        let actions = commit(s3, root, version).unwrap_or_else(|e| panic!("version {version}: {e}"));
        let mut files = actions.iter().filter_map(|a| a.get("add").or(a.get("remove")));
        assert!(
            files.all(|f| f["dataChange"] == json!(false)),
            "maintenance changed the table's rows in version {version}: {actions:?}"
        );
    }
    for key in planted.iter().filter(|k| after.contains(*k)) {
        delete(s3, key);
    }
}

/// The versions of the commits in `keys`, the bucket's keys under the table at `root`, in order.
fn log_versions(keys: &BTreeSet<String>, root: &str) -> Vec<i64> {
    let log_prefix = format!("{root}/_delta_log/");
    let mut versions: Vec<i64> = (keys.iter())
        .filter_map(|k| k.strip_prefix(&log_prefix)?.strip_suffix(".json"))
        .filter(|v| v.len() == 20)
        .map(|v| v.parse().unwrap_or_else(|_| panic!("{v} is no version")))
        .collect();
    versions.sort();
    versions
}

/// Registers the table at `root` with Trino and checks that it reads every row sent, once.
fn read_by_trino(trino: &str, root: &str, case: &Case) {
    // Trino 484 refuses LZ4_RAW pages: "Codec not supported in Parquet: LZ4_RAW".
    if matches!(case.compression, Compression::Lz4(_)) {
        return;
    }
    let query = |sql: &str| live::trino_query(trino, sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    query("CREATE SCHEMA IF NOT EXISTS delta.fuzz");
    let registered = query(&format!("SHOW TABLES FROM delta.fuzz LIKE '{root}'"));
    if registered.is_empty() {
        query(&format!(
            "CALL delta.system.register_table(schema_name => 'fuzz', table_name => '{root}', \
             table_location => 's3://{BUCKET}/{root}')"
        ));
    }
    let rows = query(&format!("SELECT id FROM delta.fuzz.\"{root}\""));
    let mut ids: Vec<i64> = rows.iter().map(|r| r[0].as_i64().expect("an id")).collect();
    ids.sort();
    let want: Vec<i64> = case.rows.keys().copied().collect();
    assert_eq!(ids, want, "the rows Trino reads");
}

/// Sets the table's `properties` in a commit, adds the identity column `seq` of `identity`'s start and
/// step, enables in-commit timestamps where `timestamps` says, and makes the columns `not_nullable` not nullable, as
/// another writer would.
fn amend(
    s3: &str,
    root: &str,
    properties: &[(&str, String)],
    identity: Option<(i64, i64)>,
    timestamps: bool,
    not_nullable: &[String],
) {
    let created = commit(s3, root, 0).expect("commit 0");
    let mut metadata = metadata(s3, root);
    let mut actions = vec![json!({"commitInfo": {"timestamp": 0, "operation": "SET TBLPROPERTIES",
                                                  "engineInfo": "fuzz"}})];
    for (property, value) in properties {
        metadata["configuration"][property] = json!(value);
    }
    let made: Vec<String> = (created.iter().find_map(|a| a["protocol"].get("writerFeatures")))
        .map_or_else(Vec::new, |features| serde_json::from_value(features.clone()).unwrap());
    let mut features: Vec<&str> = made.iter().map(String::as_str).collect();
    if timestamps {
        let now = now_millis();
        actions[0]["commitInfo"]["inCommitTimestamp"] = json!(now);
        metadata["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
        features.push("inCommitTimestamp");
    }
    let mut schema: Value = serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    let fields = schema["fields"].as_array_mut().unwrap();
    for field in fields
        .iter_mut()
        .filter(|f| not_nullable.iter().any(|n| f["name"] == n.as_str()))
    {
        field["nullable"] = json!(false);
    }
    if let Some((start, step)) = identity {
        fields.push(json!({"name": "seq", "type": "long", "nullable": false,
            "metadata": {"delta.identity.start": start, "delta.identity.step": step,
                         "delta.identity.allowExplicitInsert": false}}));
        features.push("identityColumns");
    }
    metadata["schemaString"] = json!(schema.to_string());
    if features.len() > made.len() {
        actions.push(json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": features}}));
    }
    actions.push(json!({"metaData": metadata}));
    put_next(s3, root, &actions);
}

/// Writes `actions` as the next commit of the table at `root`. No other writer may be writing to the table.
fn put_next(s3: &str, root: &str, actions: &[Value]) {
    let versions = log_versions(&keys(s3, &format!("{root}/_delta_log/")), root);
    put_commit(s3, root, versions.last().expect("the table has a commit") + 1, actions);
}

/// Writes `actions` as commit `version` of the table at `root`, which must not be there yet.
fn put_commit(s3: &str, root: &str, version: i64, actions: &[Value]) {
    let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
    ureq::put(object_url(s3, &format!("{root}/_delta_log/{version:020}.json")))
        .header("If-None-Match", "*")
        .send(body)
        .unwrap_or_else(|e| panic!("commit {version}: {e}"));
}

fn put(s3: &str, key: &str, body: &[u8]) {
    ureq::put(object_url(s3, key))
        .send(body)
        .unwrap_or_else(|e| panic!("{key}: {e}"));
}

fn delete(s3: &str, key: &str) {
    ureq::delete(object_url(s3, key))
        .call()
        .unwrap_or_else(|e| panic!("{key}: {e}"));
}

/// How long the batches handed over may take to reach the destination.
const REACH_DESTINATION: Duration = Duration::from_secs(120);

/// Hands `batches` to `d` as egress would, and waits until every one has landed.
fn drive(d: &mut dyn Destination, batches: Vec<Sent>, interval: Duration) {
    let mut waiting = HashSet::new();
    let take = |d: &mut dyn Destination, waiting: &mut HashSet<u64>| {
        for c in d.poll_completions().expect("landed") {
            assert!(c.rejections.is_empty(), "{:?}", c.rejections);
            assert!(waiting.remove(&c.batch), "batch {} completed unasked", c.batch);
        }
    };
    for Sent {
        id: batch,
        rows,
        then,
        refused: expected,
    } in batches
    {
        let refused = harness::fake::hand_over(d, batch, &rows).expect("delivered");
        let docs: BTreeSet<usize> = refused.iter().map(|r| r.doc).collect();
        assert_eq!(docs, expected, "batch {batch}'s refused rows: {refused:?}");
        waiting.insert(batch);
        match then {
            Then::Nothing => {}
            Then::WaitInterval => std::thread::sleep(interval + Duration::from_millis(500)),
        }
        take(d, &mut waiting);
    }
    d.finish();
    harness::wait_for("every batch to reach the destination", REACH_DESTINATION, || {
        take(d, &mut waiting);
        waiting.is_empty().then_some(())
    })
    .unwrap_or_else(|late| panic!("{late}: batches {waiting:?} have not"));
}

/// The table's state at one version.
#[derive(Clone, Debug, Default, PartialEq)]
struct State {
    protocol: (i64, i64),
    metadata_id: String,
    schema: String,
    partition_columns: Vec<String>,
    txns: BTreeMap<String, i64>,
    files: BTreeSet<String>,
}

/// Reads the table at `root` back from the bucket and checks it against `case`.
fn verify(s3: &str, root: &str, case: &Case) -> Seen {
    let mut seen = Seen::default();
    let keys = keys(s3, &format!("{root}/"));
    let log_prefix = format!("{root}/_delta_log/");
    let mut versions = Vec::new();
    let mut checkpoints = Vec::new();
    for name in keys.iter().filter_map(|k| k.strip_prefix(&log_prefix)) {
        if let Some(v) = name.strip_suffix(".json").filter(|v| v.len() == 20) {
            versions.push(v.parse::<i64>().unwrap_or_else(|_| panic!("{name} is no version")));
        } else if let Some(v) = name.strip_suffix(".checkpoint.parquet") {
            checkpoints.push(v.parse::<i64>().unwrap_or_else(|_| panic!("{name} is no checkpoint")));
        }
    }
    versions.sort();
    assert_eq!(
        versions,
        (0..versions.len() as i64).collect::<Vec<_>>(),
        "the log's versions are not consecutive from 0"
    );

    // A sort order and no partition columns make a table clustered by the order's columns.
    let created = commit(s3, root, 0).expect("commit 0");
    let features = created.iter().find_map(|a| a["protocol"].get("writerFeatures"));
    let domain = created.iter().find_map(|a| a.get("domainMetadata"));
    seen.clustered = !case.order.is_empty() && case.partition_by.is_empty();
    if seen.clustered {
        let features = features.and_then(Value::as_array).expect("writer features");
        assert!(
            ["clustering", "domainMetadata"]
                .iter()
                .all(|f| features.contains(&json!(f))),
            "{features:?}"
        );
        let domain = domain.expect("the clustering domain");
        assert_eq!(domain["domain"], "delta.clustering");
        let configuration: Value = serde_json::from_str(domain["configuration"].as_str().unwrap()).unwrap();
        let columns: Vec<[&String; 1]> = case.order.iter().map(|column| [column]).collect();
        assert_eq!(configuration, json!({"clusteringColumns": columns}));
    } else {
        assert_eq!((features, domain), (None, None), "created clustered");
    }

    // Replay, keeping the state at each checkpoint's version.
    let mut state = State::default();
    let mut at = BTreeMap::new();
    let mut ever = HashSet::new();
    let mut adds: BTreeMap<String, (i64, Value)> = BTreeMap::new();
    let mut removed = BTreeSet::new();
    // `seq`'s high-water mark as each version leaves it.
    let mut marks: BTreeMap<i64, Option<i64>> = BTreeMap::new();
    let mut timestamp = None;
    for &version in &versions {
        let actions = commit(s3, root, version).unwrap_or_else(|e| panic!("version {version} unreadable: {e}"));
        assert!(!actions.is_empty(), "version {version} is empty");
        // From the commit that enables them on.
        let enables = |a: &Value| a["metaData"]["configuration"]["delta.enableInCommitTimestamps"] == "true";
        if timestamp.is_some() || actions.iter().any(enables) {
            let t = actions[0]["commitInfo"]["inCommitTimestamp"].as_i64();
            let t = t.unwrap_or_else(|| panic!("version {version} opens with no inCommitTimestamp: {actions:?}"));
            assert!(
                timestamp < Some(t),
                "version {version}'s inCommitTimestamp {t} is not after {timestamp:?}"
            );
            timestamp = Some(t);
        }
        for action in actions {
            if let Some(p) = action.get("protocol") {
                state.protocol = (
                    p["minReaderVersion"].as_i64().unwrap(),
                    p["minWriterVersion"].as_i64().unwrap(),
                );
            }
            if let Some(m) = action.get("metaData") {
                state.metadata_id = m["id"].as_str().unwrap().to_string();
                state.schema = m["schemaString"].as_str().unwrap().to_string();
                state.partition_columns = serde_json::from_value(m["partitionColumns"].clone()).unwrap();
            }
            if let Some(t) = action.get("txn") {
                (state.txns).insert(t["appId"].as_str().unwrap().to_string(), t["version"].as_i64().unwrap());
            }
            if let Some(add) = action.get("add") {
                let path = add["path"].as_str().unwrap().to_string();
                assert!(
                    ever.insert(path.clone()),
                    "{path} added twice, again in version {version}"
                );
                state.files.insert(path.clone());
                adds.insert(path, (version, add.clone()));
            }
            if let Some(remove) = action.get("remove") {
                let path = remove["path"].as_str().unwrap();
                state.files.remove(path);
                adds.remove(path);
                removed.insert(format!("{root}/{}", percent_decode(path)));
            }
        }
        let schema: Value = serde_json::from_str(&state.schema).unwrap();
        let seq = (schema["fields"].as_array().unwrap().iter()).find(|f| f["name"] == "seq");
        marks.insert(
            version,
            seq.and_then(|f| f["metadata"]["delta.identity.highWaterMark"].as_i64()),
        );
        if checkpoints.contains(&version) {
            at.insert(version, state.clone());
        }
    }
    assert_eq!(timestamp.is_some(), case.in_commit_timestamps, "in-commit timestamps");
    assert_eq!(state.partition_columns, case.partition_by);

    for &version in &checkpoints {
        let replayed = at
            .get(&version)
            .unwrap_or_else(|| panic!("checkpoint {version} is past the log's last version"));
        let key = format!("{log_prefix}{version:020}.checkpoint.parquet");
        let read = checkpoint(&get(s3, &key));
        assert_eq!(
            &read, replayed,
            "checkpoint {version} differs from replaying the commits"
        );
        seen.checkpoints += 1;
    }
    if !checkpoints.is_empty() {
        let last: Value = serde_json::from_slice(&get(s3, &format!("{log_prefix}_last_checkpoint"))).unwrap();
        let named = last["version"].as_i64().unwrap();
        assert!(
            checkpoints.contains(&named),
            "_last_checkpoint names {named}, of {checkpoints:?}"
        );
    }

    // Each delivered row is in exactly one added file, under its own partition values.
    let mut found: BTreeMap<i64, usize> = BTreeMap::new();
    let mut per_commit_partition = HashSet::new();
    let mut sequence = HashSet::new();
    for (path, (version, add)) in &adds {
        let key = format!("{root}/{}", percent_decode(path));
        assert!(keys.contains(&key), "{path} is added and not in the bucket");
        let bytes = get(s3, &key);
        assert_eq!(add["size"].as_u64(), Some(bytes.len() as u64), "{path}'s size");
        if bytes.len() as u64 > PART_BYTES {
            seen.multipart = true;
        }
        let values = &add["partitionValues"];
        let mut count = 0;
        let read = batches(bytes);
        for column in &case.partition_by {
            let held = read[0].column_by_name(column).is_some();
            assert_eq!(held, !case.leaves_out_partitions(), "{path} has the column {column}");
        }
        // The name of a file on a Hilbert curve gives its ranges, after its cluster and its place there.
        let on_curve = path.rsplit('/').next().is_some_and(|name| name.split('-').count() == 3);
        if on_curve {
            assert!(case.order.len() > 1, "{path} is on a curve of {:?}", case.order);
            assert!(add["tags"]["smeltr.sortOrder"].is_null(), "{path}'s tags");
        } else if !case.order.is_empty() {
            let paths: Vec<[&String; 1]> = case.order.iter().map(|column| [column]).collect();
            assert_eq!(
                add["tags"],
                json!({"smeltr.sortOrder": json!(paths).to_string()}),
                "{path}'s tags"
            );
            // A partition column left out has one value in the whole file.
            let left_out = |column: &String| case.leaves_out_partitions() && case.partition_by.contains(column);
            let held: Vec<String> = (case.order.iter().filter(|c| !left_out(c)).cloned()).collect();
            assert!(in_order(&read, &held), "{path} is not in its sort order");
            seen.sorted |= read.iter().map(RecordBatch::num_rows).sum::<usize>() > 1;
        }
        let provider = add["clusteringProvider"].as_str();
        let merged = (seen.clustered && add["dataChange"] == false).then_some("smeltr");
        // Every file is written in the table's order and no reader deletes a row, so compaction only merges, but for a
        // file that it sorts onto a curve, which names no provider.
        assert!(
            provider == merged || (on_curve && provider.is_none()),
            "{path}'s clustering provider is {provider:?}"
        );
        seen.provider |= provider.is_some();
        seen.no_provider |= seen.clustered && provider.is_none();
        for batch in read {
            let ids = (batch.column_by_name("id"))
                .unwrap_or_else(|| panic!("{path} has no id column"))
                .as_primitive::<Int64Type>();
            for id in ids.iter() {
                let id = id.unwrap_or_else(|| panic!("{path} has a row with no id"));
                let expected = case
                    .rows
                    .get(&id)
                    .unwrap_or_else(|| panic!("{path} holds row {id}, never sent"));
                for (column, value) in case.partition_by.iter().zip(expected) {
                    assert_eq!(
                        values[column].as_str(),
                        value.as_deref(),
                        "{path} holds row {id}, whose {column} is {value:?}: {values}"
                    );
                }
                *found.entry(id).or_default() += 1;
                count += 1;
            }
            if let Some((start, step)) = case.identity {
                let seq = (batch.column_by_name("seq"))
                    .unwrap_or_else(|| panic!("{path} has no seq column"))
                    .as_primitive::<Int64Type>();
                let mark = marks[version].unwrap_or_else(|| panic!("version {version} adds seq values and no mark"));
                for v in seq.iter() {
                    let v = v.unwrap_or_else(|| panic!("{path} has a row with no seq"));
                    let k = (v as i128 - start as i128) / step as i128;
                    assert!(
                        k >= 0 && start as i128 + k * step as i128 == v as i128,
                        "{path}'s seq {v} is off its grid"
                    );
                    assert!(
                        (v as i128 - mark as i128) * (step.signum() as i128) <= 0,
                        "{path}'s seq {v} is past {mark}"
                    );
                    assert!(sequence.insert(v), "seq {v} is in two rows");
                }
            }
        }
        if let Some(stats) = add["stats"].as_str() {
            let stats: Value = serde_json::from_str(stats).unwrap();
            assert_eq!(stats["numRecords"].as_u64(), Some(count), "{path}'s numRecords");
        }
        // Two files of one partition in one commit: the first rolled at its size.
        let dir = path.rsplit_once('/').map_or("", |(d, _)| d);
        if add["dataChange"] == json!(false) {
            seen.compacted = true;
        } else if !per_commit_partition.insert((*version, dir)) {
            seen.rolled = true;
        }
    }
    let twice: Vec<_> = found.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "rows in more than one file: {twice:?}");
    let missing: Vec<_> = case.rows.keys().filter(|id| !found.contains_key(id)).collect();
    assert!(missing.is_empty(), "rows delivered and in no added file: {missing:?}");

    // And the bucket holds no data file the log neither adds nor removes. A file compaction removes stays until it is
    // older than the table's retention.
    let added: BTreeSet<String> = adds.keys().map(|p| format!("{root}/{}", percent_decode(p))).collect();
    let data: BTreeSet<String> = keys.iter().filter(|k| !k.starts_with(&log_prefix)).cloned().collect();
    let kept: BTreeSet<String> = data.difference(&added).cloned().collect();
    let unnamed: Vec<_> = kept.difference(&removed).collect();
    assert!(
        unnamed.is_empty(),
        "the bucket holds data files the log never names: {unnamed:?}"
    );
    assert!(
        case.maintain_table || !seen.compacted,
        "a table not maintained was compacted"
    );
    seen.latest = *versions.last().expect("a version");
    seen.files = added;
    seen
}

/// A checkpoint's state, as the Parquet file holds it.
fn checkpoint(bytes: &[u8]) -> State {
    let mut state = State::default();
    for batch in batches(bytes.to_vec()) {
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap_or_else(|| panic!("the checkpoint has no {name}"))
                .as_struct()
                .clone()
        };
        let (add, remove, txn, metadata, protocol) = (
            column("add"),
            column("remove"),
            column("txn"),
            column("metaData"),
            column("protocol"),
        );
        let string = |s: &arrow_array::StructArray, field: &str, i: usize| {
            s.column_by_name(field).unwrap().as_string::<i32>().value(i).to_string()
        };
        for i in 0..batch.num_rows() {
            if add.is_valid(i) {
                state.files.insert(string(&add, "path", i));
            }
            if remove.is_valid(i) {
                // A tombstone: the file is not in the table.
                state.files.remove(&string(&remove, "path", i));
            }
            if txn.is_valid(i) {
                let version = txn
                    .column_by_name("version")
                    .unwrap()
                    .as_primitive::<Int64Type>()
                    .value(i);
                state.txns.insert(string(&txn, "appId", i), version);
            }
            if metadata.is_valid(i) {
                state.metadata_id = string(&metadata, "id", i);
                state.schema = string(&metadata, "schemaString", i);
                let columns = metadata
                    .column_by_name("partitionColumns")
                    .unwrap()
                    .as_list::<i32>()
                    .value(i);
                state.partition_columns = (columns.as_string::<i32>().iter())
                    .map(|c| c.unwrap().to_string())
                    .collect();
            }
            if protocol.is_valid(i) {
                let int = |field: &str| {
                    protocol
                        .column_by_name(field)
                        .unwrap()
                        .as_primitive::<Int32Type>()
                        .value(i) as i64
                };
                state.protocol = (int("minReaderVersion"), int("minWriterVersion"));
            }
        }
    }
    state
}

fn batches(bytes: Vec<u8>) -> Vec<RecordBatch> {
    ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .expect("a Parquet file")
        .build()
        .unwrap()
        .map(|b| b.expect("a readable row group"))
        .collect()
}

/// Whether the rows of `batches`, one after another, are sorted by `columns`, each from its nulls and least values up.
fn in_order(batches: &[RecordBatch], columns: &[String]) -> bool {
    let held = |name: &String| {
        batches[0]
            .column_by_name(name)
            .expect("a column of the sort order")
            .data_type()
    };
    let fields = (columns.iter())
        .map(|name| SortField::new_with_options(held(name).clone(), SortOptions::new(false, true)))
        .collect();
    let converter = RowConverter::new(fields).unwrap();
    let mut rows = converter.empty_rows(0, 0);
    for batch in batches {
        let keys: Vec<_> = (columns.iter())
            .map(|name| batch.column_by_name(name).expect("a column of the sort order").clone())
            .collect();
        converter.append(&mut rows, &keys).unwrap();
    }
    rows.iter().is_sorted()
}

/// `key`'s URL. Every byte past the unreserved is escaped: LocalStack reads a `+` in a path as a space.
fn object_url(s3: &str, key: &str) -> String {
    format!("{s3}/{BUCKET}/{}", escaped(key, b"/"))
}

/// `s` with every byte but the unreserved and `keep` percent-escaped.
fn escaped(s: &str, keep: &[u8]) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) || keep.contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

fn get(s3: &str, key: &str) -> Vec<u8> {
    ureq::get(object_url(s3, key))
        .call()
        .unwrap_or_else(|e| panic!("{key}: {e}"))
        .body_mut()
        .with_config()
        .limit(256 << 20)
        .read_to_vec()
        .unwrap()
}

/// Each JSON line of commit `version` of the table at `root`, or why it is not readable.
fn commit(s3: &str, root: &str, version: i64) -> Result<Vec<Value>, String> {
    let body =
        String::from_utf8(get(s3, &format!("{root}/_delta_log/{version:020}.json"))).map_err(|e| e.to_string())?;
    (body.lines())
        .map(|l| serde_json::from_str(l).map_err(|e| format!("{e}: {l}")))
        .collect()
}

/// The keys under `prefix` in the bucket, every page of them.
fn keys(s3: &str, prefix: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let mut token: Option<String> = None;
    loop {
        let mut url = format!("{s3}/{BUCKET}?list-type=2&prefix={prefix}");
        if let Some(t) = &token {
            url.push_str("&continuation-token=");
            url.push_str(&escaped(t, b""));
        }
        let listing = ureq::get(url)
            .call()
            .expect("listed")
            .body_mut()
            .read_to_string()
            .unwrap();
        for k in listing.split("<Key>").skip(1) {
            keys.insert(xml_text(&k[..k.find("</Key>").unwrap()]));
        }
        token = listing
            .split_once("<NextContinuationToken>")
            .map(|(_, rest)| xml_text(&rest[..rest.find("</NextContinuationToken>").unwrap()]));
        if token.is_none() {
            return keys;
        }
    }
}

fn xml_text(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// A Databricks workspace on 127.0.0.1 whose Unity Catalog places `catalog.web.access` at `location` and vends
/// LocalStack's keys for it, to every caller, until the test ends.
fn workspace(location: String) -> String {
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
                json!({"access_token": "t", "expires_in": 3600})
            } else if line.starts_with("GET /api/2.1/unity-catalog/tables/catalog.web.access") {
                json!({
                    "table_id": "6f1c",
                    "table_type": "EXTERNAL",
                    "data_source_format": "DELTA",
                    "storage_location": location,
                })
            } else {
                json!({
                    "aws_temp_credentials": {"access_key_id": "test", "secret_access_key": "test", "session_token": "x"},
                    "expiration_time": in_an_hour,
                })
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
