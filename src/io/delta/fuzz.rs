//! A seeded run of the Delta committer against an in-memory bucket that fails as armed.
//!
//! Each seed makes a record, a partitioning and maybe an existing table of random protocol and properties, opens the
//! writer on it, then runs a random sequence of steps: commits of files partitioned from random rows, lost answers
//! that land or do not, other writers' commits and checkpoints, and restarts. After every step the log is read back
//! from the bucket and held to what the writer acknowledged:
//!
//! - a writer that refuses the table appends no commit;
//! - a commit, once in the bucket, is never replaced, and every line of it reads;
//! - every checkpoint holds the state the commits up to it replay to;
//! - at the end the log loads at its newest version, every acknowledged file is added exactly once, no file of this
//!   writer's is added twice, and each add's path and partition values are the file's;
//! - a column an earlier table holds narrower, as another engine may have made it, is written as that type, and a
//!   partition value of it reads as that type or its row is refused;
//! - a column the record writes is written required where the table holds it not nullable;
//! - every identity value a file of this writer's holds is on its column's grid, within the mark its commit leaves,
//!   and no other row's, this writer's or another's, and a row past a long's range is refused;
//! - a column the record does not write whose default is a literal of its type is written as that value, a partition
//!   column's in its partition value too, and any other default refuses the table;
//! - a table is given a sort order only where it has none, is not clustered, and may change, a file of a clustered
//!   table is tagged only with its clustering columns, and each file tagged with an order holds its rows in it.
//!
//! It draws from `crate::fuzz`: a failure names its seed, `SMELTR_FUZZ_SEED=n` replays seed `n`, and the run fails
//! when its seeds leave a data type, protocol feature, table property or fault in `COVERED` unreached.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use ::parquet::arrow::ArrowWriter;
use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as Arrow, Fields};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use std::time::{Duration, SystemTime};
use tokio_util::bytes::Bytes;

use super::tests::{Table, config, str_col};
use super::*;
use crate::core::buffer::BufferPool;
use crate::core::column::Column;
use crate::core::time::now_millis;
use crate::delta_read_back;
use crate::format::bytes_text::BytesForm;
use crate::format::record::RecordView;
use crate::fuzz::{self, Coverage, Rng};
use crate::io::compact::{self, FileOrder};
use crate::io::delta::fake_store::Fault;
use crate::io::delta::log::{
    DeletionVector, FileAction, Name, compacted_name, each_sidecar, each_since, file_key, reconciled,
};
use crate::io::parquet::{Chunk, Columns};
use crate::io::sort::curve::{self, tests::property_for};
use crate::io::sort::{SortKey, SortOrder, Sorter};
use crate::io::table::TableKey;
use crate::io::table::tests::{as_described, describing_some, table_as_described};
use crate::io::writers::{WriterId, file_id_at, started};
use crate::plan::config::OtherKeys;

/// The seeds a run takes.
const SEEDS: std::ops::Range<u64> = 1..4001;

/// What a run must reach over its seeds: every data type, protocol version and feature, table property, fault, other
/// writer's change and commit outcome it draws.
const COVERED: &[&str] = &[
    "read back by delta_kernel",
    "rows read back by delta_kernel",
    "deletion vector read back by delta_kernel",
    "compacted commit read back by delta_kernel",
    "another writer's table refused by delta_kernel",
    "far partition year refused by delta_kernel",
    "type null",
    "type bool",
    "type i64",
    "type f64",
    "type datetime",
    "type duration",
    "type str",
    "type bytes",
    "type variant",
    "type array",
    "type struct",
    "type open struct",
    "new table",
    "existing table",
    "auto-create off",
    "auto-create refused",
    "evolve schema off",
    "evolve schema refused",
    "comments given",
    "table comment given",
    "table comment kept",
    "other table comment",
    "comments given again",
    "comments with evolve schema off",
    "other comment",
    "other comment cleared",
    "new key added",
    "new key refused",
    "narrowed byte",
    "narrowed short",
    "narrowed integer",
    "narrowed float",
    "narrowed date",
    "narrowed timestamp_ntz",
    "narrowed written as its type",
    "narrowed partition",
    "narrowed partition refused",
    "partitioned",
    "partitioning refused",
    "partition null",
    "partition key too long",
    "partition key near the limit",
    "reader v1",
    "reader v2",
    "reader v3",
    "reader v4",
    "writer v2",
    "writer v3",
    "writer v4",
    "writer v5",
    "writer v6",
    "writer v7",
    "writer v8",
    "writer appendOnly",
    "writer invariants",
    "writer checkConstraints",
    "writer changeDataFeed",
    "writer columnMapping",
    "writer v2Checkpoint",
    "writer domainMetadata",
    "writer deletionVectors",
    "writer vacuumProtocolCheck",
    "writer timestampNtz",
    "writer rowTracking",
    "writer identityColumns",
    "writer generatedColumns",
    "writer clustering",
    "writer typeWidening",
    "writer inCommitTimestamp",
    "writer materializePartitionColumns",
    "writer icebergCompatV2",
    "writer variantType",
    "writer variantShredding",
    "reader columnMapping",
    "reader deletionVectors",
    "reader v2Checkpoint",
    "reader timestampNtz",
    "reader typeWidening",
    "reader variantType",
    "enableVariantShredding",
    "variant written as variant",
    "variant written as text",
    "mapping none",
    "mapping name",
    "mapping id",
    "field ids checked",
    "element ids checked",
    "map of a struct",
    "map of a variant",
    "map written as a map",
    "iceberg map without ids",
    "ids unique",
    "iceberg enabled",
    "iceberg unmapped",
    "iceberg deletion vectors",
    "iceberg missing nested id",
    "iceberg type change refused",
    "mapping name without maxColumnId",
    "mapping without maxColumnId written",
    "mapping unsupported",
    "mapping ignored",
    "check constraint",
    "checkpointInterval",
    "writeStatsAsJson",
    "writeStatsAsStruct",
    "checkpointPolicy",
    "compression codec",
    "page version",
    "page version refused",
    "writePartitionColumnsToParquet",
    "logRetentionDuration",
    "enableExpiredLogCleanup",
    "dataSkippingNumIndexedCols",
    "dataSkippingStatsColumns",
    "clustering column stats",
    "clustering past the indexed columns",
    "row tracking enabled",
    "row tracking suspended",
    "row ids above the high-water mark",
    "other row ids",
    "type widening enabled",
    "type widening disabled",
    "widened",
    "date widened to a time",
    "date kept without timestampNtz",
    "type changes kept",
    "other widen",
    "partition on a key",
    "partition on a key the row lacks",
    "identity generated",
    "identity written",
    "identity written refused",
    "identity not nullable",
    "not nullable written",
    "identity step 0",
    "identity negative step",
    "identity mark",
    "identity mark off the grid",
    "identity explicit",
    "identity exhausted",
    "identity values checked",
    "identity mark raised",
    "identity changed refused",
    "other identity values",
    "other identity column",
    "unhonoured delta.generationExpression",
    "unhonoured CURRENT_DEFAULT",
    "unhonoured delta.invariants",
    "unhonoured nested identity",
    "other identity change",
    "writer allowColumnDefaults",
    "default boolean",
    "default byte",
    "default short",
    "default integer",
    "default long",
    "default float",
    "default double",
    "default date",
    "default timestamp",
    "default timestamp_ntz",
    "default string",
    "default binary",
    "default null",
    "default not nullable",
    "default null not nullable",
    "default unreadable",
    "default written",
    "default partition value",
    "default on a valueless field",
    "default partition on a valueless field",
    "other default change",
    "default changed refused",
    "in-commit timestamps enabled",
    "in-commit timestamp ahead",
    "in-commit timestamps checked",
    "orc",
    "fault Lost",
    "fault Resent",
    "fault Dropped",
    "fault Late",
    "late landed",
    "commit ok",
    "commit conflict",
    "commit unknown",
    "commit unfit",
    "table read again",
    "footer",
    "other add",
    "other remove",
    "other checkpointInterval",
    "other add column",
    "other drop column",
    "other restore column",
    "other protocol",
    "other table id",
    "other partitioning",
    "other txn",
    "other checkpoint",
    "open refused",
    "restart",
    "checkpoint checked",
    "checksum file checked",
    "checksum file with a timestamp",
    "checkpoint by maintenance",
    "V2 checkpoint checked",
    "sidecar in two checkpoints",
    "named sidecar kept",
    "log cleaned",
    "commits compacted",
    "other compacted commit",
    "compacted commit checked",
    "table read from a compacted commit",
    "files compacted",
    "other deletion vector",
    "compacted after a deletion vector",
    "one file compacted for its deleted rows",
    "several groups in one commit",
    "orphans removed",
    "old file the table names kept",
    "orphans kept, the table not maintained here",
    "table maintenance off",
    "another worker's files left to it",
    "another worker's old file compacted",
    "orphans left to the caretaker",
    "sorted file cluster size",
    "created with a sort order",
    "sort order set",
    "sort order kept",
    "sort order on a clustered table",
    "created clustered",
    "file sorted by the clustering columns",
    "file clustered by compaction",
    "other sort order",
    "other sort order unreadable",
    "other sort order removed",
    "other sort ranges",
    "file on a curve",
    "file on a curve compacted",
    "sorted file checked",
    "sorted file compacted",
];

thread_local! {
    /// What the seeds on this thread reached. The generators take only the PRNG, so they note what they draw here.
    static REACHED: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}

fn reach(name: impl Into<String>) {
    REACHED.with(|r| r.borrow_mut().insert(name.into()));
}

/// Steps after the writer opens.
const STEPS: usize = 24;

/// The name another writer's transactions carry.
const OTHER: &str = "other";

/// Field names: plain, differing only in case, with spaces, unicode and URL escapes, and `rest`, which an open record
/// writes its unclaimed fields under.
const NAMES: [&str; 14] = [
    "a", "b", "n", "ts", "msg", "host", "Host", "x y", "ünï", "a/b=c%", "dt", "rest", "_c", "123",
];

/// Strings that break paths and escapes, and some near the 1024 bytes an S3 key holds.
fn odd_string(rng: &mut Rng) -> String {
    match rng.below(14) {
        0 => String::new(),
        1 => "/".into(),
        2 => "=".into(),
        3 => "%".into(),
        4 => "%2F".into(),
        5 => "a b+c".into(),
        6 => "ünï日本🦀".into(),
        7 => "__HIVE_DEFAULT_PARTITION__".into(),
        8 => "\u{0}\n\t\"\\".into(),
        9 => "x".repeat(900 + rng.below(200)),
        10 => "é".repeat(150 + rng.below(400)),
        11 => "/=%".repeat(rng.below(400)),
        _ => format!("v{}", rng.below(5)),
    }
}

fn odd_i64(rng: &mut Rng) -> i64 {
    let random = rng.next_u64() as i64;
    *rng.pick(&[0, -1, 1, i64::MIN, i64::MAX, random, 42])
}

fn odd_f64(rng: &mut Rng) -> f64 {
    *rng.pick(&[0.0, -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e308, 0.1, -5.5])
}

/// Microseconds since the epoch: the protocol's example, either end of the years ISO 8601 writes in four digits,
/// and either end of the type.
fn odd_micros(rng: &mut Rng) -> i64 {
    *rng.pick(&[
        0,
        -1,
        1_510_871_468_123_456,
        253_402_300_799_999_999,
        -62_135_596_800_000_000,
        i64::MIN,
        i64::MAX,
    ])
}

fn data_type(rng: &mut Rng, depth: usize) -> DataType {
    let t = match rng.below(if depth < 2 { 16 } else { 13 }) {
        0 => DataType::Null,
        1 => DataType::Bool,
        2 | 3 => DataType::I64,
        4 => DataType::F64,
        5 | 6 => DataType::DateTime,
        7 => DataType::Duration,
        8..=10 => DataType::Str,
        11 => DataType::Bytes,
        12 => DataType::Variant,
        13 => DataType::Array(Box::new(data_type(rng, depth + 1))),
        _ => DataType::Struct(fields(rng, 3, depth + 1).into_iter().collect(), rng.chance(4)),
    };
    match &t {
        DataType::Array(_) => reach("type array"),
        t => reach(format!("type {t}")),
    }
    if matches!(t, DataType::Struct(_, true)) {
        reach("type open struct");
    }
    t
}

/// One to `most` fields of distinct names.
fn fields(rng: &mut Rng, most: usize, depth: usize) -> Vec<(String, DataType)> {
    let mut names: Vec<&str> = NAMES.to_vec();
    (0..1 + rng.below(most))
        .map(|_| {
            let name = names.remove(rng.below(names.len()));
            (name.to_string(), data_type(rng, depth))
        })
        .collect()
}

fn record(rng: &mut Rng, other_keys: &OtherKeys) -> DataType {
    // Under `each` an open record is drawn more often: only an open record has keys.
    let open = rng.chance(4) || (*other_keys == OtherKeys::Each && rng.chance(2));
    if open {
        reach("type open struct");
    }
    DataType::Struct(fields(rng, 5, 0).into_iter().collect(), open)
}

/// The record's top-level columns and their types, including its other keys' column when it is open and writes them.
fn top_level(record: &DataType, other_keys: &OtherKeys) -> Vec<(String, DataType)> {
    let DataType::Struct(fields, open) = record else {
        return Vec::new();
    };
    let mut columns: Vec<_> = fields.clone().into_iter().collect();
    if let (true, OtherKeys::Column(name)) = (*open, other_keys) {
        columns.push((name.to_string(), DataType::Str));
    }
    columns
}

/// One or two columns of `record` to sort a table by, each of one value.
fn sort_order(rng: &mut Rng, record: &DataType) -> Vec<String> {
    fn walk(fields: &std::collections::BTreeMap<String, DataType>, path: &str, out: &mut Vec<String>) {
        for (name, t) in fields {
            match t {
                DataType::Struct(fields, _) => walk(fields, &format!("{path}{name}."), out),
                DataType::Null | DataType::Variant | DataType::Array(_) => {}
                _ => out.push(format!("{path}{name}")),
            }
        }
    }
    let DataType::Struct(fields, _) = record else {
        return Vec::new();
    };
    let mut columns = Vec::new();
    walk(fields, "", &mut columns);
    (0..1 + rng.below(2))
        .filter_map(|_| Some(columns.remove(rng.index(columns.len())?)))
        .collect()
}

/// The `commitInfo` another writer's commit on `snapshot` opens with.
fn other_info(snapshot: &Snapshot) -> Value {
    let mut info = json!({"commitInfo": {"operation": "WRITE", "engineInfo": OTHER}});
    if snapshot.in_commit_timestamps() {
        let now = now_millis();
        info["commitInfo"]["inCommitTimestamp"] = json!(snapshot.in_commit_timestamp.map_or(now, |t| now.max(t + 1)));
    }
    info
}

/// What a seed's writer writes of an object's other keys.
fn other_keys(rng: &mut Rng) -> OtherKeys {
    match rng.below(3) {
        0 => {
            reach("other keys in rest");
            OtherKeys::default()
        }
        1 => {
            reach("other keys named");
            OtherKeys::Column("extra".into())
        }
        // Neither adds a column the partitioning draws from, so the seeds draw the same partitioning either way.
        _ if rng.chance(2) => {
            reach("other keys each");
            OtherKeys::Each
        }
        _ => {
            reach("other keys dropped");
            OtherKeys::Drop
        }
    }
}

/// Up to three distinct names of the record's columns, sometimes one it does not have.
fn partition_by(rng: &mut Rng, record: &DataType) -> Vec<String> {
    // The other keys' column is a map, which no table is partitioned by.
    let columns = top_level(record, &OtherKeys::Drop);
    let mut by: Vec<String> = Vec::new();
    if columns.is_empty() {
        return by;
    }
    for _ in 0..rng.below(4) {
        let name = rng.pick(&columns).0.clone();
        if !by.contains(&name) {
            by.push(name);
        }
    }
    if rng.chance(12) {
        by.push("missing".into());
    }
    by
}

/// Whether the writer must refuse to partition `record` by `by`: a name that is no top-level column, or one of a
/// type no partition value is written of.
fn partitioning_refused(record: &DataType, other_keys: &OtherKeys, by: &[String]) -> bool {
    let columns = top_level(record, other_keys);
    by.iter().any(|name| {
        !columns.iter().any(|(n, t)| {
            n == name
                && matches!(
                    t,
                    DataType::Bool
                        | DataType::I64
                        | DataType::Duration
                        | DataType::F64
                        | DataType::DateTime
                        | DataType::Str
                        | DataType::Variant
                )
        })
    })
}

/// The writer features of tables made here: the ones the writer supports, and some it does not.
const FEATURES: [&str; 21] = [
    "appendOnly",
    "invariants",
    "checkConstraints",
    "changeDataFeed",
    "columnMapping",
    "v2Checkpoint",
    "domainMetadata",
    "deletionVectors",
    "vacuumProtocolCheck",
    "timestampNtz",
    "rowTracking",
    "identityColumns",
    "generatedColumns",
    "clustering",
    "typeWidening",
    "inCommitTimestamp",
    "materializePartitionColumns",
    "icebergCompatV2",
    "variantType",
    "variantShredding",
    "allowColumnDefaults",
];

const READER_FEATURES: [&str; 6] = [
    "columnMapping",
    "deletionVectors",
    "v2Checkpoint",
    "timestampNtz",
    "typeWidening",
    "variantType",
];

/// A random protocol, and whether the writer must refuse it.
fn protocol(rng: &mut Rng) -> (Value, bool) {
    let reader = *rng.pick(&[1, 1, 2, 3, 4]);
    let writer = *rng.pick(&[2, 3, 4, 5, 6, 7, 7, 7, 7, 8]);
    let mut p = json!({"minReaderVersion": reader, "minWriterVersion": writer});
    let mut refused = reader > 3 || writer > 7;
    reach(format!("reader v{reader}"));
    reach(format!("writer v{writer}"));
    if writer == 7 {
        let mut features = Vec::new();
        for feature in FEATURES {
            if rng.chance(if WRITER_FEATURES.contains(&feature) { 3 } else { 6 }) {
                features.push(feature);
                reach(format!("writer {feature}"));
            }
        }
        refused |= features.iter().any(|f| !WRITER_FEATURES.contains(f));
        p["writerFeatures"] = json!(features);
    }
    if reader == 3 {
        let features: Vec<&str> = READER_FEATURES.into_iter().filter(|_| rng.chance(3)).collect();
        features.iter().for_each(|f| reach(format!("reader {f}")));
        p["readerFeatures"] = json!(features);
    }
    (p, refused)
}

/// The features that the protocol requires both readers and writers to implement.
const READER_WRITER_FEATURES: [&str; 8] = [
    "columnMapping",
    "deletionVectors",
    "typeWidening",
    "timestampNtz",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "variantShredding",
    "variantType",
];

/// Makes `protocol` one the Delta protocol allows: under the versions that have feature lists, each reader feature is
/// listed for writers too, and each feature for both is listed for readers.
fn conform(protocol: &mut Value) {
    if protocol["minReaderVersion"].as_i64() > Some(3) || protocol["minWriterVersion"].as_i64() > Some(7) {
        return;
    }
    let listed = |of: &str| protocol[of].as_array().cloned().unwrap_or_default();
    let (mut readers, mut writers) = (listed("readerFeatures"), listed("writerFeatures"));
    let both = |f: &&Value| READER_WRITER_FEATURES.contains(&f.as_str().unwrap());
    if protocol["minReaderVersion"] != 3 && !writers.iter().any(|f| both(&f)) {
        return;
    }
    if protocol["minReaderVersion"] == 2 {
        readers.push(json!("columnMapping"));
    }
    readers.extend(writers.iter().filter(both).cloned().collect::<Vec<_>>());
    writers.extend(readers.iter().cloned());
    for features in [&mut readers, &mut writers] {
        let mut seen = BTreeSet::new();
        features.retain(|f| seen.insert(f.to_string()));
    }
    *protocol = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                       "readerFeatures": readers, "writerFeatures": writers});
}

/// Random table properties, and whether the writer must refuse them. An `iceberg` table is IcebergCompatV2, and
/// mostly maps its columns as one must. A mode is ignored where the table's `protocol` maps no columns.
fn configuration(
    rng: &mut Rng,
    metadata: &mut Value,
    record: &DataType,
    other_keys: &OtherKeys,
    iceberg: bool,
    maps: bool,
) -> bool {
    let mut refused = false;
    let set = |metadata: &mut Value, key: &str, value: &str| {
        metadata["configuration"][key] = json!(value);
        if let Some(property) = key.strip_prefix("delta.").and_then(|k| k.rsplit('.').next()) {
            reach(property);
        }
    };
    let draw = if iceberg && !rng.chance(8) { 1 } else { rng.below(8) };
    match draw {
        0 => {
            set(metadata, "delta.columnMapping.mode", "none");
            reach("mapping none");
        }
        1 | 2 => {
            let mapped = schema::table_schema(
                record,
                other_keys,
                None,
                Mapping::Name {
                    max_column_id: 0,
                    iceberg,
                },
                None,
                schema::Variants::Json,
            )
            .unwrap();
            let Mapping::Name { max_column_id, .. } = mapped.mapping else {
                unreachable!("a mapped schema counts its ids")
            };
            metadata["schemaString"] = json!(mapped.schema.to_json());
            let mode = *rng.pick(&["name", "id"]);
            reach(format!("mapping {mode}"));
            set(metadata, "delta.columnMapping.mode", mode);
            if rng.chance(6) {
                reach("mapping name without maxColumnId");
            } else {
                set(metadata, "delta.columnMapping.maxColumnId", &max_column_id.to_string());
            }
            if iceberg && rng.chance(4) {
                let stripped = metadata["schemaString"]
                    .as_str()
                    .unwrap()
                    .replace("delta.columnMapping.nested.ids", "x");
                if stripped != metadata["schemaString"] {
                    reach("iceberg missing nested id");
                    refused = true;
                }
                metadata["schemaString"] = json!(stripped);
            }
        }
        3 => {
            set(metadata, "delta.columnMapping.mode", rng.pick(&["ID", "Name", "other"]));
            reach(if maps { "mapping unsupported" } else { "mapping ignored" });
            refused = maps;
        }
        _ => {}
    }
    if iceberg {
        set(metadata, "delta.enableIcebergCompatV2", "true");
        reach("iceberg enabled");
        if !maps || !matches!(draw, 1..=3) {
            reach("iceberg unmapped");
            refused = true;
        }
    }
    if rng.chance(8) {
        set(metadata, "delta.constraints.positive", "n > 0");
        reach("check constraint");
        refused = true;
    }
    if rng.chance(2) {
        set(
            metadata,
            "delta.checkpointInterval",
            rng.pick(&["1", "2", "3", "0", "-1", " 2 ", "x"]),
        );
    }
    if rng.chance(4) {
        let value = rng.pick(&["true", "TRUE", "false"]);
        set(metadata, "delta.checkpoint.writeStatsAsJson", value);
    }
    if rng.chance(4) {
        let value = rng.pick(&["false", "False", "true"]);
        set(metadata, "delta.checkpoint.writeStatsAsStruct", value);
    }
    if rng.chance(2) {
        let retention = [
            "interval 0 seconds",
            "interval 1 millisecond",
            "interval 30 days",
            "1 month",
            "soon",
        ];
        set(metadata, "delta.logRetentionDuration", rng.pick(&retention));
    }
    if rng.chance(6) {
        set(metadata, "delta.enableExpiredLogCleanup", "false");
    }
    if rng.chance(4) {
        set(
            metadata,
            "delta.dataSkippingNumIndexedCols",
            rng.pick(&["-1", "0", "1", "x"]),
        );
    }
    if rng.chance(6) {
        set(metadata, "delta.dataSkippingStatsColumns", "n, msg ,x y");
    }
    if rng.chance(20) {
        metadata["format"]["provider"] = json!("orc");
        reach("orc");
        refused = true;
    }
    refused
}

/// Narrows some of `record`'s top-level columns in `metadata`'s schema, makes others not nullable, or makes a struct or
/// a variant a map of strings, as another engine may have. A partition column is left as it is: its random rows' values
/// do not all fit, and the run partitions every one. Returns whether it made a map, whose key and value have no ids.
fn narrow(rng: &mut Rng, apart: &mut Rng, metadata: &mut Value, record: &DataType) -> bool {
    let DataType::Struct(fields, _) = record else {
        unreachable!("a record is a struct")
    };
    let Some(mut schema) = metadata["schemaString"]
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
    else {
        return false;
    };
    let Some(columns) = schema["fields"].as_array_mut() else {
        return false;
    };
    let mut mapped = false;
    let partitions = metadata["partitionColumns"].as_array().cloned().unwrap_or_default();
    for column in columns {
        let Some((_, t)) = fields.iter().find(|(name, _)| column["name"] == name.as_str()) else {
            continue;
        };
        // An identity column is a long.
        if column["metadata"].get("delta.identity.step").is_some() {
            continue;
        }
        if let DataType::Struct(..) | DataType::Variant = t {
            // A struct with an identity below the top level stays one, so the writer must still refuse the table.
            let identity = (column["type"]["fields"].as_array().into_iter().flatten())
                .any(|f| f["metadata"].get("delta.identity.step").is_some());
            if !partitions.contains(&column["name"]) && rng.chance(3) && !identity {
                column["type"] = json!({"type": "map", "keyType": "string", "valueType": "string",
                    "valueContainsNull": true});
                reach(format!(
                    "map of a {}",
                    if t == &DataType::Variant { "variant" } else { "struct" }
                ));
                mapped = true;
            }
            continue;
        }
        // Not nullable, as a type the random footers fill. Drawn apart, so the seeds reach what they reached before the
        // move existed.
        let filled = matches!(
            column["type"].as_str(),
            Some("long" | "double" | "string" | "boolean" | "timestamp")
        );
        if filled && !partitions.contains(&column["name"]) && apart.chance(5) {
            column["nullable"] = json!(false);
            reach("not nullable written");
            continue;
        }
        // An array's element narrows as a column does.
        let (slot, t, within) = match (column["type"].is_object(), t) {
            (true, DataType::Array(element)) => (&mut column["type"]["elementType"], &**element, Some("element")),
            _ => (&mut column["type"], t, None),
        };
        let to = match (slot.as_str(), t) {
            (Some("long"), DataType::I64) => *rng.pick(&["byte", "short", "integer"]),
            (Some("double"), DataType::F64) => "float",
            (Some("timestamp"), DataType::DateTime) => *rng.pick(&["date", "timestamp_ntz"]),
            _ => continue,
        };
        if rng.chance(4) {
            continue;
        }
        *slot = json!(to);
        reach(format!("narrowed {to}"));
        // An earlier change, as a table that widened the column once already records it.
        let from = match to {
            "short" => Some("byte"),
            "integer" => Some("short"),
            "timestamp_ntz" => Some("date"),
            _ => None,
        };
        if let Some(from) = from.filter(|_| rng.chance(2)) {
            let mut change = json!({"fromType": from, "toType": to});
            if let Some(within) = within {
                change["fieldPath"] = json!(within);
            }
            column["metadata"]["delta.typeChanges"] = json!([change]);
        }
    }
    metadata["schemaString"] = json!(schema.to_string());
    mapped
}

/// Makes `actions` create a table that lets its columns widen. Each top-level column in which `record` has a time is a
/// date in that table, partition columns aside. With `widens`, the table has the feature for a time without a zone, so
/// the writer must widen those columns. Without it, the writer must keep them dates.
fn hold_times_as_dates(actions: &mut [Value], record: &DataType, widens: bool) {
    let DataType::Struct(fields, _) = record else {
        unreachable!("a record is a struct")
    };
    let metadata = (actions.iter_mut().find_map(|a| a.get_mut("metaData"))).expect("a create holds metaData");
    let mut schema: Value = serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    let mut held = false;
    for column in schema["fields"].as_array_mut().unwrap() {
        let time = (fields.iter()).any(|(name, t)| column["name"] == name.as_str() && *t == DataType::DateTime);
        let partition = (metadata["partitionColumns"].as_array()).is_some_and(|p| p.contains(&column["name"]));
        if time && !partition && column["type"] == "timestamp" {
            column["type"] = json!("date");
            held = true;
        }
    }
    if !held {
        return;
    }
    metadata["schemaString"] = json!(schema.to_string());
    metadata["configuration"]["delta.enableTypeWidening"] = json!("true");
    let protocol = (actions.iter_mut().find_map(|a| a.get_mut("protocol"))).expect("a create holds a protocol");
    if !protocol["readerFeatures"].is_array() {
        // The features of the protocol versions that have no feature lists.
        let mapped = protocol["minReaderVersion"] == 2;
        let readers = if mapped { vec!["columnMapping"] } else { Vec::new() };
        let writers = [&readers[..], &["appendOnly", "invariants", "identityColumns"]].concat();
        *protocol = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                           "readerFeatures": readers, "writerFeatures": writers});
    }
    for list in ["readerFeatures", "writerFeatures"] {
        let features = protocol[list].as_array_mut().unwrap();
        features.retain(|f| f != "timestampNtz" && f != "typeWidening");
        features.push(json!("typeWidening"));
        if widens {
            features.push(json!("timestampNtz"));
        }
    }
}

/// The domain an engine that clusters the table writes, over one or two of `metadata`'s top-level primitive columns
/// that do not partition it, and those columns' physical paths. None when it has no such column.
fn clustering(rng: &mut Rng, metadata: &Value) -> Option<(Value, Vec<Vec<String>>)> {
    let schema: Value = serde_json::from_str(metadata["schemaString"].as_str()?).ok()?;
    let partitions = metadata["partitionColumns"].as_array()?;
    let mut columns: Vec<String> = (schema["fields"].as_array()?.iter())
        .filter(|f| f["type"].is_string() && !partitions.contains(&f["name"]))
        .filter_map(|f| {
            let physical = &f["metadata"]["delta.columnMapping.physicalName"];
            physical.as_str().or(f["name"].as_str()).map(str::to_string)
        })
        .collect();
    if columns.is_empty() {
        return None;
    }
    let mut chosen = Vec::new();
    for _ in 0..1 + rng.below(2).min(columns.len() - 1) {
        chosen.push(vec![columns.remove(rng.below(columns.len()))]);
    }
    let configuration = json!({"clusteringColumns": chosen});
    let domain = json!({"domainMetadata": {"domain": "delta.clustering", "configuration": configuration.to_string(),
                                           "removed": false}});
    Some((domain, chosen))
}

/// Whether the protocol's type widening allows a column of type `from` to become `to`.
fn widens_to(from: &str, to: &str) -> bool {
    let integers = ["byte", "short", "integer", "long"];
    let rank = |t: &str| integers.iter().position(|i| *i == t);
    match (rank(from), rank(to)) {
        (Some(from), Some(to)) => from < to,
        _ => matches!(
            (from, to),
            ("float", "double") | ("byte" | "short" | "integer", "double") | ("date", "timestamp_ntz")
        ),
    }
}

/// The type another writer widens a column of type `p` to.
fn widened(p: &str) -> Option<&'static str> {
    match p {
        "byte" | "short" | "integer" => Some("long"),
        "float" => Some("double"),
        "date" => Some("timestamp_ntz"),
        _ => None,
    }
}

/// The type changes of `field`, a field of a schema's JSON.
fn type_changes(field: &Value) -> Vec<Value> {
    field["metadata"]["delta.typeChanges"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// Moves each field out of `ty`, a type in a schema's JSON, into `out` by its path, at any depth of structs and of
/// arrays' elements. A struct's own type is then the same whatever its fields.
fn fields_by_path(ty: &mut Value, path: &str, out: &mut BTreeMap<String, Value>) {
    if ty["type"] == "array" {
        fields_by_path(&mut ty["elementType"], &format!("{path}[]"), out);
    }
    let Some(Value::Array(fields)) = ty.get_mut("fields").map(Value::take) else {
        return;
    };
    for mut field in fields {
        let path = crate::io::parquet::at(path, field["name"].as_str().expect("a field has a name"));
        fields_by_path(&mut field["type"], &path, out);
        out.insert(path, field);
    }
}

/// The domain that holds a row-tracking table's highest row id, `high`.
fn row_tracking(high: i64) -> Value {
    let configuration = json!({"rowIdHighWaterMark": high}).to_string();
    json!({"domainMetadata": {"domain": "delta.rowTracking", "configuration": configuration, "removed": false}})
}

/// The row ids a table tracking them gives its next rows: one above its high-water mark. None when it does not.
fn next_row_id(protocol: &Value, metadata: &Value, high: Option<i64>) -> Option<i64> {
    let tracked = (protocol["writerFeatures"].as_array()).is_some_and(|f| f.contains(&json!("rowTracking")));
    let suspended = metadata["configuration"]["delta.rowTrackingSuspended"] == "true";
    (tracked && !suspended).then(|| high.map_or(0, |high| high + 1))
}

/// The high-water mark `domain`, an action's domainMetadata, sets, if it is row tracking's.
fn high_water_mark(domain: &Value) -> Option<i64> {
    if domain["domain"] != "delta.rowTracking" {
        return None;
    }
    let configuration: Value = serde_json::from_str(domain["configuration"].as_str()?).ok()?;
    configuration["rowIdHighWaterMark"].as_i64()
}

/// Whether `text`, a partition value of a `kind` column, reads as that type. A column the record types alike is true.
fn narrow_text(kind: &Kind, text: &str) -> bool {
    let fits = match kind {
        Kind::Byte => text.parse::<i8>().is_ok(),
        Kind::Short => text.parse::<i16>().is_ok(),
        Kind::Int => text.parse::<i32>().is_ok(),
        Kind::Float => text.parse::<f32>().is_ok(),
        // The protocol's form of a time without zone: a space before the time, and no zone. A year past 9999 takes
        // more digits and a sign.
        Kind::Timestamp => text.contains(' ') && !text.contains('T') && !text.ends_with('Z'),
        _ => return true,
    };
    if fits {
        reach("narrowed partition");
    }
    fits
}

/// Err when a column `committer`'s table holds narrower is not written as that type.
/// Makes a long column of `metadata`'s that the record writes an identity column, or adds one it does not write, as an
/// engine that generates their values made it. Gives whether the writer must refuse the table.
fn identity_column(rng: &mut Rng, metadata: &mut Value, record: &DataType, other_keys: &OtherKeys) -> bool {
    let Some(mut schema) = (metadata["schemaString"].as_str()).and_then(|s| serde_json::from_str::<Value>(s).ok())
    else {
        return false;
    };
    let longs: Vec<String> = (top_level(record, other_keys).into_iter())
        .filter(|(_, t)| *t == DataType::I64)
        .map(|(n, _)| n)
        .collect();
    let fields = schema["fields"].as_array_mut().expect("a schema has fields");
    let candidates: Vec<usize> = (0..fields.len())
        .filter(|&i| fields[i]["type"] == "long" && longs.iter().any(|n| fields[i]["name"] == n.as_str()))
        .collect();
    let written = !candidates.is_empty() && rng.chance(2);
    let at = if written {
        reach("identity written");
        *rng.pick(&candidates)
    } else {
        reach("identity generated");
        let mut field = json!({"name": "ident", "type": "long", "nullable": true, "metadata": {}});
        let max = &metadata["configuration"]["delta.columnMapping.maxColumnId"];
        if let Some(max) = max.as_str().and_then(|m| m.parse::<i64>().ok()) {
            field["metadata"]["delta.columnMapping.id"] = json!(max + 1);
            field["metadata"]["delta.columnMapping.physicalName"] = json!(format!("col-i{}", max + 1));
            metadata["configuration"]["delta.columnMapping.maxColumnId"] = json!((max + 1).to_string());
        }
        fields.push(field);
        fields.len() - 1
    };
    let field = &mut fields[at];
    let nullable = !rng.chance(3);
    if !nullable {
        reach("identity not nullable");
    }
    field["nullable"] = json!(nullable);
    let start = *rng.pick(&[1, 0, -5, 1_000, i64::MAX - 4, i64::MIN + 4]);
    let step: i64 = *rng.pick(&[1, 1, 2, -1, -7, 1 << 40, 0]);
    if step == 0 {
        reach("identity step 0");
    }
    if step < 0 {
        reach("identity negative step");
    }
    let meta = &mut field["metadata"];
    meta["delta.identity.start"] = json!(start);
    meta["delta.identity.step"] = json!(step);
    let mark = match rng.below(5) {
        0 => None,
        1 => start.checked_add(step.saturating_mul(rng.below(5) as i64)),
        2 => start
            .checked_add(step.saturating_mul(rng.below(5) as i64))
            .map(|m| m.saturating_add(1)),
        _ if step > 0 => Some(i64::MAX - rng.below(3) as i64),
        _ => Some(i64::MIN + rng.below(3) as i64),
    };
    if let Some(mark) = mark {
        reach("identity mark");
        if step != 0 && (mark as i128 - start as i128) % step as i128 != 0 {
            reach("identity mark off the grid");
        }
        meta["delta.identity.highWaterMark"] = json!(mark);
    }
    let explicit = rng.chance(2);
    if explicit {
        reach("identity explicit");
        meta["delta.identity.allowExplicitInsert"] = json!(true);
    } else if rng.chance(2) {
        meta["delta.identity.allowExplicitInsert"] = json!(false);
    }
    metadata["schemaString"] = json!(schema.to_string());
    // A row that leaves a column the record writes null is refused alone, so the table is refused only for an identity
    // column the writer may not write.
    let refused = written && !explicit;
    if refused {
        reach("identity written refused");
    }
    refused || step == 0
}

/// A column the record does not write and its default: the SQL the table holds, and the value it reads as.
struct Defaulting {
    name: String,
    /// The column's type, as the log names it.
    delta: String,
    sql: String,
    /// One row of the column's type as the files carry it.
    value: ArrayRef,
}

impl Defaulting {
    /// A random literal of the type the log names `delta`.
    fn of(rng: &mut Rng, delta: &str) -> Defaulting {
        use crate::ops::civil::{MICROS_PER_DAY, civil_from_days};
        use arrow_array::{BinaryArray, Date32Array, Float32Array, Int8Array, Int16Array, Int32Array};
        let kind = schema::kind(delta).expect("a primitive this writer reads");
        // A keyword in either case, as SQL reads it.
        fn cased(rng: &mut Rng, keyword: &str) -> String {
            match rng.chance(2) {
                true => keyword.to_string(),
                false => keyword.to_ascii_lowercase(),
            }
        }
        let (sql, value): (String, ArrayRef) = if rng.chance(8) {
            reach("default null");
            (
                cased(rng, "NULL"),
                new_null_array(&crate::io::delta::default::arrow(&kind), 1),
            )
        } else {
            let date = |days: i64| {
                let (y, m, d) = civil_from_days(days);
                format!("{y:04}-{m:02}-{d:02}")
            };
            let time = |micros: i64| {
                let (days, of_day) = (micros.div_euclid(MICROS_PER_DAY), micros.rem_euclid(MICROS_PER_DAY));
                let secs = of_day / 1_000_000;
                format!(
                    "{} {:02}:{:02}:{:02}.{:06}",
                    date(days),
                    secs / 3600,
                    secs / 60 % 60,
                    secs % 60,
                    of_day % 1_000_000
                )
            };
            match kind {
                Kind::Boolean => {
                    let v = rng.chance(2);
                    (
                        cased(rng, &v.to_string().to_ascii_uppercase()),
                        Arc::new(BooleanArray::from(vec![v])),
                    )
                }
                Kind::Byte => {
                    let v = *rng.pick(&[i8::MIN, -1, 0, 7, i8::MAX]);
                    let suffix = *rng.pick(&["", "Y"]);
                    (format!("{v}{suffix}"), Arc::new(Int8Array::from(vec![v])))
                }
                Kind::Short => {
                    let v = *rng.pick(&[i16::MIN, -300, 0, 300, i16::MAX]);
                    let suffix = *rng.pick(&["", "S", "s"]);
                    (format!("{v}{suffix}"), Arc::new(Int16Array::from(vec![v])))
                }
                Kind::Int => {
                    let v = *rng.pick(&[i32::MIN, -70_000, 0, 70_000, i32::MAX]);
                    (format!("{v}"), Arc::new(Int32Array::from(vec![v])))
                }
                Kind::Long => {
                    let v = *rng.pick(&[i64::MIN, -5_000_000_000, 0, 42, i64::MAX]);
                    let suffix = *rng.pick(&["", "L"]);
                    (format!("{v}{suffix}"), Arc::new(Int64Array::from(vec![v])))
                }
                Kind::Float => {
                    let v = *rng.pick(&[-2.5f32, 0.0, 0.1, 1e10]);
                    let suffix = *rng.pick(&["", "F"]);
                    (format!("{v:?}{suffix}"), Arc::new(Float32Array::from(vec![v])))
                }
                Kind::Double => {
                    let v = *rng.pick(&[-2.5, 0.0, 0.1, 1e300]);
                    let suffix = *rng.pick(&["", "D", "BD"]);
                    (format!("{v:?}{suffix}"), Arc::new(Float64Array::from(vec![v])))
                }
                Kind::Date => {
                    let days = *rng.pick(&[-719_162, -1, 0, 19_782, 2_932_896]);
                    let keyword = cased(rng, "DATE");
                    let gap = *rng.pick(&["", " "]);
                    (
                        format!("{keyword}{gap}'{}'", date(days)),
                        Arc::new(Date32Array::from(vec![days as i32])),
                    )
                }
                Kind::Timestamp | Kind::Timestamptz => {
                    let micros = *rng.pick(&[-1, 0, 1_500_000, 1_700_000_000_123_456]);
                    let ntz = kind == Kind::Timestamp;
                    let keyword = match ntz && rng.chance(2) {
                        true => cased(rng, "TIMESTAMP_NTZ"),
                        false => cased(rng, "TIMESTAMP"),
                    };
                    let (text, zone) = match ntz {
                        true => (time(micros), String::new()),
                        // An hour east, its wall clock an hour on.
                        false if rng.chance(2) => (time(micros + 3_600_000_000), "+01:00".to_string()),
                        false => (time(micros), "Z".to_string()),
                    };
                    let value = TimestampMicrosecondArray::from(vec![micros]);
                    let value: ArrayRef = match ntz {
                        true => Arc::new(value),
                        false => Arc::new(value.with_timezone("UTC")),
                    };
                    (format!("{keyword} '{text}{zone}'"), value)
                }
                Kind::String => {
                    let v = *rng.pick(&["", "a", "it's", "x y", "ü/%"]);
                    let sql = match rng.chance(2) {
                        true => format!("'{}'", v.replace('\'', "''")),
                        false => format!("\"{v}\""),
                    };
                    (sql, Arc::new(StringArray::from(vec![v])))
                }
                Kind::Binary => {
                    let v: &[u8] = rng.pick(&[&[][..], &[0, 255][..], &[0xab][..]]);
                    let hex = BytesForm::Hex.text(v);
                    (format!("X'{hex}'"), Arc::new(BinaryArray::from(vec![v])))
                }
                Kind::Uuid | Kind::Fixed(_) => unreachable!("`schema::kind` reads no Delta type as Iceberg's"),
            }
        };
        Defaulting {
            name: String::new(),
            delta: delta.to_string(),
            sql,
            value,
        }
    }

    fn data_type(&self) -> schema::Type {
        schema::Type::Primitive(self.delta.clone())
    }

    /// Whether `committer`'s table holds the column as it was made, its type and default unchanged.
    fn current(&self, committer: &DeltaCommitter) -> bool {
        committer.schema.fields.iter().any(|f| {
            f.name == self.name
                && f.data_type == self.data_type()
                && f.metadata.get("CURRENT_DEFAULT") == Some(&json!(self.sql))
        })
    }

    /// Err when `committer` does not write the column, unchanged in its table, with its default in every row.
    fn written(&self, committer: &DeltaCommitter) -> Result<(), String> {
        if !self.current(committer) {
            return Ok(());
        }
        let field = committer
            .schema
            .fields
            .iter()
            .find(|f| f.name == self.name)
            .expect("current");
        let at = committer
            .written
            .index_of(field.physical_name())
            .map_err(|_| format!("the files leave out {}, whose default is {}", self.name, self.sql))?;
        match committer.defaults().get(at) {
            Some(parquet::WriteDefault::Value(v)) if v.to_data() == self.value.to_data() => {
                reach("default written");
                Ok(())
            }
            other => Err(format!("{}'s default {} is written as {other:?}", self.name, self.sql)),
        }
    }

    /// The column's partition value: its default's text, empty for null.
    fn partition_text(&self) -> String {
        let kind = schema::kind(&self.delta).expect("a primitive this writer reads");
        (read(&self.value, 0, &kind, std::slice::from_ref(&self.name))
            .ok()
            .flatten())
        .map(|v| partition_text(&v, &kind))
        .unwrap_or_default()
    }
}

/// Adds a column of `metadata`'s that the record does not write, with a default: a literal of its type, or one the
/// writer cannot read. The column is named `name`, a top-level field of the record that never holds a value, when `name`
/// is given, and otherwise a name the record lacks. Gives the column where the writer must write its default, and
/// whether it must refuse the table.
fn default_column(
    rng: &mut Rng,
    metadata: &mut Value,
    name: Option<&str>,
    record: &DataType,
    other_keys: &OtherKeys,
) -> (Option<Defaulting>, bool) {
    const NAME: &str = "dflt";
    let Some(mut schema) = (metadata["schemaString"].as_str()).and_then(|s| serde_json::from_str::<Value>(s).ok())
    else {
        return (None, false);
    };
    let valueless = name.is_some();
    let name = name.unwrap_or(NAME);
    let held = |fields: &Value| (fields.as_array()).is_some_and(|f| f.iter().any(|f| f["name"] == name));
    let writes = |(n, t): &(String, DataType)| n == name && parquet::holds_values(t);
    if top_level(record, other_keys).iter().any(writes) || held(&schema["fields"]) {
        return (None, false);
    }
    let each = *other_keys == OtherKeys::Each;
    let delta = *rng.pick(&[
        "boolean",
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double",
        "date",
        "timestamp",
        "timestamp_ntz",
        "string",
        "binary",
    ]);
    let delta = if each && rng.chance(2) { "string" } else { delta };
    let mut field = json!({"name": name, "type": delta, "nullable": true, "metadata": {}});
    let max = &metadata["configuration"]["delta.columnMapping.maxColumnId"];
    if let Some(max) = max.as_str().and_then(|m| m.parse::<i64>().ok()) {
        field["metadata"]["delta.columnMapping.id"] = json!(max + 1);
        field["metadata"]["delta.columnMapping.physicalName"] = json!(format!("col-d{}", max + 1));
        metadata["configuration"]["delta.columnMapping.maxColumnId"] = json!((max + 1).to_string());
    }
    let (default, mut refused) = if rng.chance(6) {
        reach("default unreadable");
        let (t, sql) = *rng.pick(&[("decimal(10,2)", "1.5"), (delta, "current_date()"), (delta, "1 + 1")]);
        field["type"] = json!(t);
        field["metadata"]["CURRENT_DEFAULT"] = json!(sql);
        (None, true)
    } else {
        reach(format!("default {delta}"));
        let default = Defaulting {
            name: name.to_string(),
            ..Defaulting::of(rng, delta)
        };
        field["metadata"]["CURRENT_DEFAULT"] = json!(default.sql);
        (Some(default), false)
    };
    if rng.chance(3) {
        field["nullable"] = json!(false);
        match &default {
            Some(d) if d.value.is_null(0) => {
                reach("default null not nullable");
                refused = true;
            }
            _ => reach("default not nullable"),
        }
    }
    // A binary column partitions no table this writer writes.
    let partitioned = rng.chance(4) || (each && rng.chance(2)) || (valueless && !rng.chance(4));
    if partitioned && delta != "binary" {
        metadata["partitionColumns"]
            .as_array_mut()
            .expect("partition columns")
            .push(json!(name));
    }
    schema["fields"]
        .as_array_mut()
        .expect("a schema has fields")
        .push(field);
    metadata["schemaString"] = json!(schema.to_string());
    (default, refused)
}

/// Gives a column of `metadata`'s, or a struct's field, what the writer does not fill or check: a generated value, a
/// default, an invariant, or an identity below the top level. Gives whether it did, so the writer must refuse the
/// table.
fn unhonoured(rng: &mut Rng, metadata: &mut Value) -> bool {
    let Some(mut schema) = (metadata["schemaString"].as_str()).and_then(|s| serde_json::from_str::<Value>(s).ok())
    else {
        return false;
    };
    let fields = schema["fields"].as_array_mut().expect("a schema has fields");
    match rng.below(4) {
        0 => {
            let nested = (fields.iter_mut()).find_map(|f| {
                f.get_mut("type")?
                    .get_mut("fields")?
                    .as_array_mut()
                    .filter(|c| !c.is_empty())
            });
            let Some(children) = nested else {
                return false;
            };
            reach("unhonoured nested identity");
            children[0]["metadata"]["delta.identity.start"] = json!(1);
            children[0]["metadata"]["delta.identity.step"] = json!(1);
        }
        _ if fields.is_empty() => return false,
        n => {
            let key = ["delta.generationExpression", "CURRENT_DEFAULT", "delta.invariants"][n - 1];
            reach(format!("unhonoured {key}"));
            let at = rng.below(fields.len());
            // An expression, which no literal default is.
            fields[at]["metadata"][key] = json!("1 + 1");
        }
    }
    metadata["schemaString"] = json!(schema.to_string());
    true
}

/// The values `step` from `start` beyond `mark`, `n` of them; None when a long holds fewer.
fn identity_values(start: i64, step: i64, mark: Option<i64>, n: usize) -> Option<Vec<i64>> {
    let (start, step) = (start as i128, step as i128);
    let past = |k: i128| mark.is_none_or(|m| (start + k * step - m as i128) * step.signum() > 0);
    // The first value past the mark is within a step of where the mark's own quotient falls.
    let near = mark.map_or(0, |m| ((m as i128 - start) / step - 1).max(0));
    let first = (near..near + 3).find(|&k| past(k))?;
    (0..n as i128)
        .map(|k| i64::try_from(start + (first + k) * step).ok())
        .collect()
}

/// Each column the table gives an id is written with it as its field id, at any depth.
/// Err when a top-level column the record holds a variant in is not written as the table holds it: Parquet's variant
/// group for a `variant`, the variant as a string for a `string` column.
fn variants(record: &DataType, table: &[schema::StructField], written: &Fields) -> Result<(), String> {
    let DataType::Struct(fields, _) = record else {
        return Ok(());
    };
    for (name, _) in fields.iter().filter(|(_, t)| **t == DataType::Variant) {
        let Some(column) = table.iter().find(|c| c.name == *name) else {
            continue;
        };
        let Some(field) = written.iter().find(|f| f.name() == column.physical_name()) else {
            return Err(format!("{name} is not written"));
        };
        let held = match &column.data_type {
            schema::Type::Primitive(p) => p.as_str(),
            // Checked as every map is (`written_as_held`).
            schema::Type::Map { .. } => continue,
            _ => "",
        };
        let fits = match (held, field.data_type()) {
            ("variant", Arrow::Struct(group)) => {
                reach("variant written as variant");
                group.iter().map(|f| f.name().as_str()).eq(["metadata", "value"])
            }
            ("string", Arrow::Utf8) => {
                reach("variant written as text");
                true
            }
            _ => false,
        };
        if !fits {
            return Err(format!("{name}, a {held} column, is written as {}", field.data_type()));
        }
    }
    Ok(())
}

fn field_ids(table: &[schema::StructField], written: &Fields) -> Result<(), String> {
    for column in table {
        let Some(field) = written.iter().find(|f| f.name() == column.physical_name()) else {
            continue;
        };
        if let Some(id) = column.column_id() {
            reach("field ids checked");
            let carried = field.metadata().get(::parquet::arrow::PARQUET_FIELD_ID_META_KEY);
            if carried != Some(&id.to_string()) {
                return Err(format!(
                    "{} is written with field id {carried:?}, not {id}",
                    column.name
                ));
            }
        }
        let element = |t: &Arrow| match t {
            Arrow::List(f) | Arrow::LargeList(f) => Some(f.data_type().clone()),
            _ => None,
        };
        match (&column.data_type, field.data_type()) {
            (schema::Type::Struct(s), Arrow::Struct(f)) => field_ids(&s.fields, f)?,
            (schema::Type::Array { element: e, .. }, t) => {
                if let (schema::Type::Struct(s), Some(Arrow::Struct(f))) = (&**e, element(t)) {
                    field_ids(&s.fields, &f)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Each array's element, and each map's key and value, is written with the id the table gives it under
/// `delta.columnMapping.nested.ids` as its field id, and with none where it gives none.
fn element_ids(table: &[schema::StructField], written: &Fields) -> Result<(), String> {
    fn walk(t: &schema::Type, arrow: &Arrow, ids: Option<&Value>, key: &str, name: &str) -> Result<(), String> {
        let part = |t: &schema::Type, field: &Field, part: &str| {
            let key = format!("{key}.{part}");
            let given = ids
                .and_then(|ids| ids.get(&key))
                .and_then(Value::as_i64)
                .map(|id| id.to_string());
            if given.is_some() {
                reach("element ids checked");
            }
            let carried = field
                .metadata()
                .get(::parquet::arrow::PARQUET_FIELD_ID_META_KEY)
                .cloned();
            if carried != given {
                return Err(format!(
                    "{name}'s {key} is written with field id {carried:?}, not {given:?}"
                ));
            }
            walk(t, field.data_type(), ids, &key, name)
        };
        match (t, arrow) {
            (schema::Type::Struct(s), Arrow::Struct(f)) => element_ids(&s.fields, f),
            (schema::Type::Array { element, .. }, Arrow::List(e)) => part(element, e, "element"),
            (schema::Type::Map { key, value, .. }, Arrow::Map(entries, _)) => {
                let Arrow::Struct(entry) = entries.data_type() else {
                    return Err(format!("{name}'s map entries are written as {}", entries.data_type()));
                };
                part(key, &entry[0], "key")?;
                part(value, &entry[1], "value")
            }
            _ => Ok(()),
        }
    }
    for column in table {
        let Some(field) = written.iter().find(|f| f.name() == column.physical_name()) else {
            continue;
        };
        let ids = column.metadata.get("delta.columnMapping.nested.ids");
        walk(
            &column.data_type,
            field.data_type(),
            ids,
            column.physical_name(),
            &column.name,
        )?;
    }
    Ok(())
}

/// No two of the table's columns, nor of its arrays' elements, share an id.
fn unique_ids(schema: &StructType) -> Result<(), String> {
    let ids = ids(schema);
    let distinct: BTreeSet<i64> = ids.iter().copied().collect();
    if distinct.len() != ids.len() {
        return Err(format!("the table's ids {ids:?} repeat"));
    }
    if ids.len() > 1 {
        reach("ids unique");
    }
    Ok(())
}

/// Every id `schema` gives, its columns' and its arrays' elements'.
fn ids(schema: &StructType) -> Vec<i64> {
    let json: Value = serde_json::from_str(&schema.to_json()).unwrap();
    fn collect(v: &Value, out: &mut Vec<i64>) {
        match v {
            Value::Object(m) => {
                if let Some(id) = m.get("delta.columnMapping.id").and_then(Value::as_i64) {
                    out.push(id);
                }
                if let Some(ids) = m.get("delta.columnMapping.nested.ids").and_then(Value::as_object) {
                    out.extend(ids.values().filter_map(Value::as_i64));
                }
                m.values().for_each(|v| collect(v, out));
            }
            Value::Array(a) => a.iter().for_each(|v| collect(v, out)),
            _ => {}
        }
    }
    let mut ids = Vec::new();
    collect(&json, &mut ids);
    ids
}

/// Whether the files write each column the record writes as the table holds it: narrower, as a map, or not nullable.
fn written_as_held(committer: &DeltaCommitter) -> Result<(), String> {
    for column in &committer.schema.fields {
        // A row that leaves a column that is not nullable null is refused before its file is written.
        if let Ok(at) = committer.arrow.index_of(&column.name)
            && committer.written.field(at).is_nullable() != column.nullable
        {
            return Err(format!(
                "{} is nullable {} in the table, and its files write it nullable {}",
                column.name,
                column.nullable,
                committer.written.field(at).is_nullable()
            ));
        }
        if let (schema::Type::Map { .. }, Ok(at)) = (&column.data_type, committer.arrow.index_of(&column.name)) {
            let written = committer.written.field(at).data_type();
            if !matches!(written, Arrow::Map(..)) {
                return Err(format!(
                    "{} is a map in the table, and its files write it as {written}",
                    column.name
                ));
            }
            reach("map written as a map");
        }
        let schema::Type::Primitive(p) = &column.data_type else {
            continue;
        };
        let (Some(want), Some(at)) = (schema::narrow(p), committer.arrow.index_of(&column.name).ok()) else {
            continue;
        };
        let written = committer.written.field(at).data_type();
        if *written != want {
            return Err(format!(
                "{} is {p} in the table, and its files write it as {written}",
                column.name
            ));
        }
        reach("narrowed written as its type");
    }
    Ok(())
}

/// `record` with fields left out, and sometimes one of another type: the record of an earlier writer.
fn earlier(rng: &mut Rng, record: &DataType) -> DataType {
    let DataType::Struct(fields, open) = record else {
        unreachable!("a record is a struct")
    };
    let mut kept: Vec<_> = fields.clone().into_iter().filter(|_| !rng.chance(3)).collect();
    if !kept.is_empty() && rng.chance(8) {
        let at = rng.below(kept.len());
        kept[at].1 = data_type(rng, 1);
    }
    DataType::Struct(kept.into_iter().collect(), *open && !rng.chance(3))
}

/// Random rows' arrays of type `t`, nulls only where `nullable`.
fn array(rng: &mut Rng, t: &Arrow, nullable: bool, rows: usize) -> ArrayRef {
    let valid: Vec<bool> = (0..rows).map(|_| !nullable || !rng.chance(4)).collect();
    let nulls = nullable.then(|| NullBuffer::from(valid.clone()));
    fn each<T>(rng: &mut Rng, valid: &[bool], mut value: impl FnMut(&mut Rng) -> T) -> Vec<Option<T>> {
        valid.iter().map(|&v| v.then(|| value(rng))).collect()
    }
    match t {
        Arrow::Boolean => Arc::new(BooleanArray::from(each(rng, &valid, |r| r.chance(2)))),
        Arrow::Int64 => Arc::new(Int64Array::from(each(rng, &valid, odd_i64))),
        Arrow::Float64 => Arc::new(Float64Array::from(each(rng, &valid, odd_f64))),
        Arrow::Timestamp(_, tz) => {
            // arrow-json writes no time past the year 262143, and the rows are compared as JSON.
            let micros = |r: &mut Rng| odd_micros(r).clamp(-8_000_000_000_000_000_000, 8_000_000_000_000_000_000);
            Arc::new(TimestampMicrosecondArray::from(each(rng, &valid, micros)).with_timezone_opt(tz.clone()))
        }
        Arrow::Utf8 => Arc::new(StringArray::from(each(rng, &valid, odd_string))),
        Arrow::Binary => Arc::new(BinaryArray::from_iter(each(rng, &valid, |r| {
            odd_string(r).into_bytes()
        }))),
        Arrow::List(element) => {
            let lengths: Vec<usize> = valid.iter().map(|&v| if v { rng.below(3) } else { 0 }).collect();
            let values = array(rng, element.data_type(), element.is_nullable(), lengths.iter().sum());
            Arc::new(ListArray::new(
                element.clone(),
                OffsetBuffer::from_lengths(lengths),
                values,
                nulls,
            ))
        }
        Arrow::Struct(fields) => {
            let children = (fields.iter())
                .map(|f| array(rng, f.data_type(), f.is_nullable(), rows))
                .collect();
            Arc::new(StructArray::new(fields.clone(), children, nulls))
        }
        Arrow::Int8 | Arrow::Int16 | Arrow::Int32 | Arrow::Float32 | Arrow::Date32 => {
            let small = |(row, &v): (usize, &bool)| v.then_some((row % 100) as i32);
            let numbers = Int32Array::from_iter(valid.iter().enumerate().map(small));
            arrow_cast::cast(&numbers, t).expect("each holds a small number")
        }
        other => new_null_array(other, rows),
    }
}

/// The schema of `committer`'s files, with no null in a column that is not nullable in the table: the writer fills such
/// a column's default, and random rows would not.
fn random_rows_schema(committer: &DeltaCommitter) -> Arc<ArrowSchema> {
    let required = |name: &str| (committer.schema.fields.iter()).any(|c| c.physical_name() == name && !c.nullable);
    let fields = (committer.written.fields().iter()).map(|f| match required(f.name()) {
        true => f.as_ref().clone().with_nullable(false),
        false => f.as_ref().clone(),
    });
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

/// `rows` random rows of `schema`.
fn random_rows(rng: &mut Rng, schema: &Arc<ArrowSchema>, rows: usize) -> RecordBatch {
    let columns = (schema.fields().iter())
        .map(|f| array(rng, f.data_type(), f.is_nullable(), rows))
        .collect();
    RecordBatch::try_new(schema.clone(), columns).expect("the arrays are of the schema's types")
}

/// A Parquet file of `batch`, and its footer.
fn parquet_file(batch: &RecordBatch) -> (Vec<u8>, Arc<ParquetMetaData>) {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    let footer = Arc::new(writer.close().unwrap());
    (bytes, footer)
}

/// The order that a property or a tag stores as `text`.
fn ascending(text: &str) -> Result<SortOrder, String> {
    let paths: Vec<Vec<String>> = serde_json::from_str(text).map_err(|e| format!("{text}: {e}"))?;
    let key = |names| SortKey {
        names,
        options: arrow_schema::SortOptions::new(false, true),
        transform: None,
    };
    Ok(SortOrder {
        id: 0,
        keys: paths.into_iter().map(key).collect(),
        ..SortOrder::default()
    })
}

/// `file` with its rows in `order`; None when they cannot be sorted so.
fn sorted_file(file: &[u8], order: &SortOrder) -> Option<(Vec<u8>, Arc<ParquetMetaData>)> {
    order.applied()?;
    let rows = rows_of(file.to_vec().into());
    let sorter = Sorter::new(order, &rows.schema()).ok()?;
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, rows.schema(), None).unwrap();
    sorter.sort(&[rows], |batch| writer.write(&batch).unwrap()).unwrap();
    let footer = Arc::new(writer.close().unwrap());
    Some((bytes, footer))
}

/// The rows of a Parquet file.
fn rows_of(file: Bytes) -> RecordBatch {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let schema = reader.schema().clone();
    let batches: Vec<RecordBatch> = reader.build().unwrap().map(|batch| batch.unwrap()).collect();
    arrow_select::concat::concat_batches(&schema, &batches).unwrap()
}

/// A column of `rows` random values of `t`, or None for a type no row is built of here.
fn column(rng: &mut Rng, pool: &mut BufferPool, t: &DataType, rows: usize) -> Option<Column> {
    let nulls: Vec<bool> = (0..rows).map(|_| rng.chance(6)).collect();
    let mut column = match t {
        DataType::Str => {
            let values: Vec<String> = (0..rows).map(|_| odd_string(rng)).collect();
            let values: Vec<Option<&str>> = (values.iter().zip(&nulls))
                .map(|(v, &null)| (!null).then_some(v.as_str()))
                .collect();
            return Some(str_col(pool, &values));
        }
        DataType::I64 | DataType::Duration | DataType::DateTime | DataType::F64 | DataType::Bool => {
            Column::alloc(pool, t, rows)
        }
        _ => return None,
    };
    for (row, &null) in nulls.iter().enumerate() {
        match t {
            DataType::I64 => column.i64_mut().unwrap().values[row] = odd_i64(rng),
            DataType::Duration => column.duration_mut().unwrap().values[row] = odd_i64(rng),
            DataType::DateTime => column.datetime_mut().unwrap().values[row] = odd_micros(rng),
            DataType::F64 => column.f64_mut().unwrap().values[row] = odd_f64(rng),
            _ => {
                if rng.chance(2) {
                    column.bool_mut().unwrap().values[row / 64] |= 1 << (row % 64);
                }
            }
        }
        if null {
            match t {
                DataType::I64 => column.i64_mut().unwrap().validity.set_valid(row, false),
                DataType::Duration => column.duration_mut().unwrap().validity.set_valid(row, false),
                DataType::DateTime => column.datetime_mut().unwrap().validity.set_valid(row, false),
                DataType::F64 => column.f64_mut().unwrap().validity.set_valid(row, false),
                _ => column.bool_mut().unwrap().validity.set_valid(row, false),
            }
        }
    }
    Some(column)
}

/// Returns `s` with its percent escapes undone, and each `+` read as a space when `plus` is true, as `URLEncoder`
/// writes `+`. `None` when an escape is bad or the bytes are not UTF-8.
fn decoded(s: &str, plus: bool) -> Option<String> {
    String::from_utf8(crate::ops::webops::percent_decode(s.as_bytes(), plus, false)?).ok()
}

/// The table's state as its actions replay.
#[derive(Debug, Default, PartialEq)]
struct Replay {
    protocol: Option<Value>,
    metadata: Option<Value>,
    /// Each application's last transaction.
    txns: BTreeMap<String, i64>,
    /// Each domain the table has.
    domains: BTreeMap<String, String>,
    /// Each file by its key, as its last action has it.
    files: BTreeMap<String, Replayed>,
}

/// What a file's last action has.
#[derive(Clone, Debug, PartialEq)]
struct Replayed {
    add: bool,
    /// Its size, and the row count of its statistics. None for a remove.
    size: Option<i64>,
    records: Option<i64>,
}

impl Replay {
    fn apply(&mut self, action: Action) {
        match action {
            Action::Protocol(p) => self.protocol = Some(serde_json::to_value(p).unwrap()),
            Action::Metadata(m) => self.metadata = Some(serde_json::to_value(m).unwrap()),
            Action::Txn(t) => {
                self.txns.insert(t.app_id, t.version);
            }
            Action::Domain(d) if d.removed => {
                self.domains.remove(&d.domain);
            }
            Action::Domain(d) => {
                self.domains.insert(d.domain, d.configuration);
            }
            Action::File(f) => {
                let action: Value = serde_json::from_str(f.json.get()).unwrap();
                let replayed = Replayed {
                    add: f.add,
                    size: f.size.filter(|_| f.add),
                    records: records(&action["stats"]).filter(|_| f.add),
                };
                self.files.insert(f.key, replayed);
            }
            _ => {}
        }
    }
}

impl Replay {
    /// Whether the table's checkpoints are V2.
    fn asks_v2(&self) -> bool {
        let feature = |p: &Value| {
            p["readerFeatures"]
                .as_array()
                .is_some_and(|f| f.contains(&json!("v2Checkpoint")))
        };
        self.protocol.as_ref().is_some_and(feature)
            && (self.metadata.as_ref()).is_some_and(|m| m["configuration"]["delta.checkpointPolicy"] == "v2")
    }
}

/// Whether the checkpoints of a table in the state `replay` hold statistics as JSON, and typed.
fn statistics_as(replay: &Replay) -> (bool, bool) {
    let metadata = replay.metadata.as_ref().expect("a table has metadata");
    let set = |key: &str| metadata["configuration"][key].as_str().map(str::to_lowercase);
    (
        set("delta.checkpoint.writeStatsAsJson").as_deref() != Some("false"),
        set("delta.checkpoint.writeStatsAsStruct").as_deref() == Some("true"),
    )
}

/// The row count in `stats`, an add's statistics as JSON's text.
fn records(stats: &Value) -> Option<i64> {
    serde_json::from_str::<Value>(stats.as_str()?).ok()?["numRecords"].as_i64()
}

/// What one of this writer's files must be added as.
struct Expected {
    /// The add's path, its escapes undone.
    relative: String,
    partition_values: Value,
    /// The physical paths of the clustering columns its stats must count.
    clustering: Vec<Vec<String>>,
    records: u64,
    /// The values of each identity column it generates, by the column's physical name.
    identity: Vec<(String, Vec<i64>)>,
}

/// One seed's table and what has been seen of it.
struct Run {
    rng: Rng,
    /// A random stream of its own for a move added after the seeds were chosen, so the seeds still reach what they
    /// reached before the move existed.
    apart: Rng,
    /// What sort orders are drawn from, apart for the same reason.
    sorts: Rng,
    /// What column comments are drawn from, apart for the same reason.
    comments: Rng,
    /// The pipeline's schemas, whose descriptions the columns take as comments; none for some seeds.
    schemas: Vec<Arc<crate::schema::Schema>>,
    /// Whether another writer cleared a column's comment that no opening has given again.
    cleared: bool,
    /// What the worker that opens the table and the names of old files are drawn from, apart for the same reason.
    workers: Rng,
    /// A second worker that writes the table.
    second: WriterId,
    table: Table,
    log: Log,
    record: DataType,
    /// The destination's config: its other keys, partition columns, and what the writer may change of the table.
    config: DeltaDestinationConfig,
    committer: Option<DeltaCommitter>,
    /// Every commit the bucket has held, by version, as first read.
    history: BTreeMap<i64, Vec<u8>>,
    /// The checkpoints already held to the commits.
    checked: BTreeSet<String>,
    /// The first and the last version of each compacted commit already held to the commits.
    compacted: BTreeSet<(i64, i64)>,
    /// The sidecars those name.
    sidecars: BTreeSet<String>,
    /// Files whose commit failed, to be committed again.
    pending: Option<Vec<DataFile>>,
    /// The keys of files a commit acknowledged.
    acked: BTreeSet<String>,
    /// Each of this writer's files, acknowledged or not, by its key.
    ours: BTreeMap<String, Expected>,
    /// Another writer's files in the table, and its last transaction.
    other_files: Vec<String>,
    /// Each of another writer's files, by path: how many rows it holds, and its size.
    other_records: BTreeMap<String, (i64, usize)>,
    other_txn: i64,
    /// A column another writer dropped, to add again.
    dropped: Option<schema::StructField>,
    /// The physical paths of the table's clustering columns.
    clustering: Vec<Vec<String>>,
    /// The identity values of another writer's files, by file key and column name.
    other_identity: BTreeMap<String, Vec<(String, Vec<i64>)>>,
    /// The table's column the record does not write that has a default.
    default: Option<Defaulting>,
    /// That column's default as it was when the writer last opened.
    opened_default: Option<ArrayRef>,
}

/// Runs seed `seed`. Err names the property it breaks.
fn run(seed: u64) -> Result<(), String> {
    let mut rng = Rng::seeded(seed);
    // Drawn apart, so the seeds reach what they reached before the setting existed.
    let other_keys = other_keys(&mut Rng::seeded(!seed));
    let record = record(&mut rng, &other_keys);
    let partition_by = partition_by(&mut rng, &record);
    // Drawn apart too.
    let mut apart = Rng::seeded(seed.rotate_left(17));
    let changes = TableChanges {
        auto_create: !apart.chance(5),
        evolve_schema: !apart.chance(5),
        maintain_table: !apart.chance(5),
        // By the seed, not a draw, so the seeds' other draws stay as they were.
        sorted_file_cluster_bytes: seed.is_multiple_of(2).then_some(1 << 20),
    };
    if changes.sorted_file_cluster_bytes.is_some() {
        reach("sorted file cluster size");
    }
    if !changes.auto_create {
        reach("auto-create off");
    }
    if !changes.evolve_schema {
        reach("evolve schema off");
    }
    let mut sorts = Rng::seeded(seed.rotate_left(41));
    let sort_order = match sorts.chance(3) {
        true => Some(sort_order(&mut sorts, &record)),
        false => None,
    };
    let mut comments = Rng::seeded(seed.rotate_left(11));
    let schemas = match comments.chance(2) {
        true => describing_some(&mut comments, &record),
        false => Vec::new(),
    };
    let comment = Rng::seeded(comments.0.rotate_left(11))
        .chance(2)
        .then(|| "Rows of one kind".to_string());
    let table = Table::new();
    let log = table.log();
    let mut config = config(&[]);
    // A bucket of its own, because maintenance runs on every table this process lists at a location.
    config.table.location = format!("s3://b{seed}/tbl");
    let mut workers = Rng::seeded(seed.rotate_left(29));
    let mut run = Run {
        rng,
        apart,
        sorts,
        comments,
        schemas,
        cleared: false,
        second: worker(&mut workers),
        workers,
        log,
        table,
        record,
        config: DeltaDestinationConfig {
            other_keys,
            partition_by,
            changes,
            listed: ListedColumns {
                sort_order,
                ..ListedColumns::default()
            },
            comment,
            ..config
        },
        committer: None,
        history: BTreeMap::new(),
        checked: BTreeSet::new(),
        compacted: BTreeSet::new(),
        sidecars: BTreeSet::new(),
        pending: None,
        acked: BTreeSet::new(),
        ours: BTreeMap::new(),
        other_files: Vec::new(),
        other_records: BTreeMap::new(),
        other_txn: 0,
        dropped: None,
        clustering: Vec::new(),
        other_identity: BTreeMap::new(),
        default: None,
        opened_default: None,
    };
    let must_refuse = run.existing()?;
    run.harvest()?;
    let opened = run.open(None)?;
    if !opened {
        return run.finish();
    }
    if must_refuse {
        return Err("the writer opened a table it must refuse".into());
    }
    // Drawn apart too.
    let mut compacting = Rng::seeded(seed.rotate_left(37));
    for _ in 0..STEPS {
        match run.rng.below(20) {
            0..=8 => run.commit()?,
            9 | 10 => run.land(),
            11..=15 => {
                run.other_commit()?;
                if compacting.chance(4) {
                    run.other_compacted_commit(&mut compacting)?;
                }
            }
            16 => {
                run.other_checkpoint()?;
                // Compaction reads the checkpoint's files, and a commit soon after it leaves some of them out.
                if compacting.chance(2) {
                    run.maintain()?;
                }
            }
            17 => run.maintain()?,
            _ => {
                reach("restart");
                run.open(None)?;
            }
        }
        run.harvest()?;
    }
    run.key_arrives()?;
    if run.apart.chance(3) {
        run.orphans_removed()?;
    }
    run.finish()
}

impl Run {
    /// The table's location, as the name of each of its files starts.
    fn root(&self) -> String {
        format!("{}/", self.config.table.location)
    }

    /// Runs maintenance on the table once, as a worker does every day, every hour and every minute.
    fn maintain(&mut self) -> Result<(), String> {
        let (before, checked, compacted) = (self.latest(), self.checked.len(), self.compacted.len());
        let maintenance = *(self.rng).pick(&[Maintenance::Daily, Maintenance::Hourly, Maintenance::EveryMinute]);
        crate::io::table::maintain_now(maintenance, &self.config.table.location, &crate::memory_bank::ample());
        self.harvest()?;
        if self.latest() > before {
            reach("files compacted");
        }
        if self.compacted.len() > compacted {
            reach("commits compacted");
        }
        if self.checked.len() > checked {
            reach("checkpoint by maintenance");
        }
        Ok(())
    }

    /// Ages the table's files as the seed draws, plants files that are not the table's (in a table whose name starts
    /// with this one's, and under names starting with `_` or `.`), then runs the day's maintenance. Afterwards:
    /// - every file a commit added or removed is still there;
    /// - the planted files are still there;
    /// - the worker deleted each unreferenced file older than the table's
    ///   `delta.deletedFileRetentionDuration`, unless another worker's files are in the table, and kept each younger
    ///   one;
    /// - a worker that may not maintain the table deleted none.
    fn orphans_removed(&mut self) -> Result<(), String> {
        use futures_util::TryStreamExt;
        use object_store::ObjectStoreExt;
        let Some(root) = self.committer.as_ref().map(|c| c.root.clone()) else {
            return Ok(());
        };
        let store = self.table.store.clone();
        let runtime = self.table.runtime.clone();
        let keys = || -> Result<BTreeSet<String>, String> {
            let listed = runtime.block_on(store.inner.list(None).try_collect::<Vec<_>>());
            Ok(listed
                .map_err(|e| e.to_string())?
                .into_iter()
                .map(|m| m.location.to_string())
                .collect())
        };
        let others = [
            "tbl2/x.parquet",
            "tbl/_other/x.parquet",
            "tbl/.hidden/x.parquet",
            "tbl/p=1/.x.crc",
        ];
        let unreached = [
            ("tbl/orphan.parquet", 8),
            ("tbl/p=1/q=2/orphan.parquet", 30),
            ("tbl/young.parquet", 6),
            ("tbl/p=1/young.parquet", 0),
        ];
        for key in others.iter().chain(unreached.iter().map(|(k, _)| k)) {
            (runtime.block_on(store.inner.put(&Path::from(*key), vec![0u8].into())))
                .map_err(|e| format!("{key}: {e}"))?;
        }
        let before = keys()?;
        let (old, young): (Vec<&str>, Vec<&str>) = {
            let mut ages = store.aged.lock();
            for key in &before {
                ages.insert(key.clone(), self.apart.below(15) as u64);
            }
            for key in others {
                ages.insert(key.to_string(), 30);
            }
            for (key, days) in unreached {
                ages.insert(key.to_string(), days);
            }
            unreached.iter().map(|(k, _)| *k).partition(|k| ages[*k] > 7)
        };
        // The files in the bucket that a commit added or removed.
        let named: BTreeSet<String> = (self.replay(self.latest())?.files.keys())
            .map(|key| checkpoint::object(&root, key.split('\0').next().unwrap_or_default()))
            .map(|key| key.map(|k| k.to_string()))
            .collect::<Result<_, _>>()?;
        let named_old = (named.iter()).any(|k| before.contains(k) && store.aged.lock().get(k).is_some_and(|d| *d > 7));

        crate::io::table::maintain_now(
            Maintenance::Daily,
            &self.config.table.location,
            &crate::memory_bank::ample(),
        );
        self.harvest()?;

        let after = keys()?;
        each_sidecar(&self.log, |sidecar| {
            let key = self.log.path(&checkpoint::sidecar_name(&sidecar.path))?;
            reach("named sidecar kept");
            match after.contains(key.as_ref()) {
                true => Ok(()),
                false => Err(format!("maintenance deleted {key}, which a checkpoint names")),
            }
        })?;
        let maintains = self.config.changes.maintain_table;
        for key in named
            .iter()
            .filter(|k| before.contains(*k))
            .chain(others.iter().map(|k| k.to_string()).collect::<Vec<_>>().iter())
        {
            if !after.contains(key) {
                return Err(format!(
                    "orphan removal deleted {key}, which the table names or is not the table's"
                ));
            }
        }
        for key in young {
            if !after.contains(key) {
                return Err(format!(
                    "orphan removal deleted {key}, younger than the table's retention"
                ));
            }
        }
        // Another worker with files in the table may be its caretaker, which alone removes orphan files.
        let writer = self.committer.as_ref().map(|c| &c.writer);
        let is_alone = (named.iter())
            .filter_map(|key| named_for(&json!({"path": key})))
            .all(|(by, _)| Some(&by) == writer);
        let kept = old.iter().filter(|key| after.contains(**key)).count();
        match (kept, maintains) {
            (0, true) => {}
            (kept, true) if kept == old.len() && !is_alone => {
                reach("orphans left to the caretaker");
                return Ok(());
            }
            (_, true) => return Err(format!("{kept} of {old:?}, old and named by no commit, were kept")),
            (kept, false) if kept < old.len() => {
                return Err(format!(
                    "{kept} of {old:?} are left, and this worker may not maintain the table"
                ));
            }
            _ => {}
        }
        if maintains {
            reach("orphans removed");
            if named_old {
                reach("old file the table names kept");
            }
        } else {
            reach("orphans kept, the table not maintained here");
        }
        Ok(())
    }

    /// Under `each`, a row brings a key no column holds: the writer adds its column, or with `evolve schema` off refuses
    /// the row and commits nothing.
    fn key_arrives(&mut self) -> Result<(), String> {
        let DataType::Struct(fields, true) = &self.record else {
            return Ok(());
        };
        let before = self.latest();
        let no_max = self.ids_without_max().is_some();
        let Some(committer) = self
            .committer
            .as_mut()
            .filter(|_| self.config.other_keys == OtherKeys::Each)
        else {
            return Ok(());
        };
        let mut widened = fields.clone();
        widened.insert("zz_new_key".into(), DataType::Variant);
        match committer.widen(&DataType::Struct(widened, true)).map_err(String::from) {
            Ok(_)
                if self.config.changes.evolve_schema
                    && committer.schema.fields.iter().any(|f| f.name == "zz_new_key") =>
            {
                reach("new key added")
            }
            Err(why) if !self.config.changes.evolve_schema && why.contains("has no columns for: zz_new_key.") => {
                if self.latest() != before {
                    return Err(format!("refusing a new key ({why}) appended commits"));
                }
                reach("new key refused");
            }
            Ok(_) => return Err("a new key added its column with evolve schema off".into()),
            Err(why) if no_max && why.contains("lacks `delta.columnMapping.maxColumnId`") => {}
            // Another writer's change refuses any row first.
            Err(why)
                if why.starts_with("another ")
                    || (self.dropped.as_ref())
                        .is_some_and(|f| why.contains(&format!("partitioned by {}, which is no column", f.name))) => {}
            Err(why) => return Err(format!("a new key was refused: {why}")),
        }
        self.harvest()
    }

    /// Whether the writer must refuse to make a table of its partitioning.
    fn partitioning_refused(&self) -> bool {
        let refused = partitioning_refused(&self.record, &self.config.other_keys, &self.config.partition_by);
        match refused {
            true => reach("partitioning refused"),
            false if !self.config.partition_by.is_empty() => reach("partitioned"),
            false => {}
        }
        refused
    }

    /// Makes the table an earlier writer left, or none. Gives whether the writer must refuse it.
    fn existing(&mut self) -> Result<bool, String> {
        let rng = &mut self.rng;
        if rng.chance(3) {
            reach("new table");
            return Ok(self.partitioning_refused());
        }
        let earlier = earlier(rng, &self.record);
        let earlier_config = DeltaDestinationConfig {
            partition_by: partition_by(rng, &earlier),
            ..self.config.clone()
        };
        let Ok(body) = create(&earlier, &earlier_config) else {
            reach("new table");
            return Ok(self.partitioning_refused());
        };
        reach("existing table");
        let mut actions: Vec<Value> = body.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let mut refused = false;
        let mut iceberg = false;
        let mut maps = false;
        // Some draws leave an earlier writer's protocol that the Delta protocol does not allow.
        let conforms = !Rng::seeded(self.apart.0.rotate_left(7)).chance(4);
        for action in &mut actions {
            if let Some(p) = action.get_mut("protocol") {
                let (mut random, refuses) = protocol(rng);
                // Often enough that the seeds reach an Iceberg table that holds arrays.
                if let Some(features) = random["writerFeatures"].as_array_mut() {
                    if !features.contains(&json!("icebergCompatV2")) && rng.chance(2) {
                        features.push(json!("icebergCompatV2"));
                    }
                    iceberg = features.contains(&json!("icebergCompatV2")) && !rng.chance(4);
                }
                // Most tables map columns by a protocol that lets them. Drawn from a copy, so the seeds reach what they
                // reached before the move existed.
                if !Rng::seeded(self.apart.0).chance(4) {
                    if let Some(features) = random.get_mut("readerFeatures").and_then(Value::as_array_mut) {
                        if !features.contains(&json!("columnMapping")) {
                            features.push(json!("columnMapping"));
                        }
                    } else if random["minReaderVersion"] == 1 {
                        random["minReaderVersion"] = json!(2);
                    }
                }
                if conforms {
                    conform(&mut random);
                }
                let read: Protocol = serde_json::from_value(random.clone()).unwrap();
                maps = read.min_reader_version == 2 || read.reads("columnMapping");
                *p = random;
                refused |= refuses;
            }
            if let Some(m) = action.get_mut("metaData") {
                refused |= configuration(rng, m, &earlier, &self.config.other_keys, iceberg, maps);
            }
        }
        // A table of writer features gets type widening, deletion vectors and identity columns more often than the
        // protocol draw alone gives, so the seeds reach a table that widens and one that does not, a compaction of
        // deleted rows, and every kind of identity column.
        for action in &mut actions {
            let features = action.get_mut("protocol").and_then(|p| p.get_mut("writerFeatures"));
            if let Some(features) = features.and_then(Value::as_array_mut) {
                if !features.contains(&json!("typeWidening")) && !self.rng.chance(4) {
                    features.push(json!("typeWidening"));
                }
                if !features.contains(&json!("deletionVectors")) && self.apart.chance(2) {
                    features.push(json!("deletionVectors"));
                }
                if !features.contains(&json!("identityColumns")) && self.rng.chance(2) {
                    features.push(json!("identityColumns"));
                }
                if !features.contains(&json!("inCommitTimestamp")) && self.rng.chance(3) {
                    features.push(json!("inCommitTimestamp"));
                }
            }
            if let Some(p) = action.get_mut("protocol").filter(|_| conforms) {
                conform(p);
            }
        }
        let features: Vec<Value> = (actions.iter())
            .find_map(|a| a["protocol"]["writerFeatures"].as_array().cloned())
            .unwrap_or_default();
        let writer = (actions.iter())
            .find_map(|a| a["protocol"]["minWriterVersion"].as_i64())
            .unwrap_or(0);
        let metadata = actions
            .iter_mut()
            .find_map(|a| a.get_mut("metaData"))
            .expect("a create holds metaData");
        if (writer == 6 || features.contains(&json!("identityColumns"))) && self.rng.chance(2) {
            refused |= identity_column(&mut self.rng, metadata, &self.record, &self.config.other_keys);
        }
        if self.rng.chance(8) {
            refused |= unhonoured(&mut self.rng, metadata);
        }
        // Under `each`, a column with a default may be one a row's key fills, and a partition on that column reads the
        // key.
        let drawn = self.rng.chance(4) || (self.config.other_keys == OtherKeys::Each && self.rng.chance(2));
        // A field that never holds a value writes no column, so a column of its name takes the default. The draw uses
        // the stream of its own, so the seeds reach what they reached before the move existed.
        let top = top_level(&self.record, &self.config.other_keys);
        let valueless: Vec<&str> = (top.iter())
            .filter(|(_, t)| !parquet::holds_values(t))
            .map(|(n, _)| n.as_str())
            .collect();
        let valueless =
            (!drawn && !valueless.is_empty() && !self.apart.chance(3)).then(|| *self.apart.pick(&valueless));
        if drawn || valueless.is_some() {
            let rng = if drawn { &mut self.rng } else { &mut self.apart };
            let (default, refuses) = default_column(rng, metadata, valueless, &self.record, &self.config.other_keys);
            if valueless.is_some() && default.is_some() {
                reach("default on a valueless field");
            }
            if default.is_some() && features.contains(&json!("allowColumnDefaults")) {
                reach("writer allowColumnDefaults");
            }
            self.default = default;
            refused |= refuses;
        }
        // A table that knows type widening is narrowed more often: the writer must widen it if it enables widening,
        // and leave it as it is if not.
        let knows = features.contains(&json!("typeWidening"));
        let widening = knows && self.rng.chance(2);
        if knows {
            metadata["configuration"]["delta.enableTypeWidening"] = json!(widening.to_string());
            reach(if widening {
                "type widening enabled"
            } else {
                "type widening disabled"
            });
        }
        if (knows || !self.rng.chance(3)) && narrow(&mut self.rng, &mut self.apart, metadata, &earlier) && iceberg {
            reach("iceberg map without ids");
            refused = true;
        }
        if iceberg {
            // Iceberg changes no date to a time.
            let schema = metadata["schemaString"].as_str().unwrap_or_default();
            if schema.contains(r#""fromType":"date""#) {
                reach("iceberg type change refused");
                refused = true;
            }
            if features.contains(&json!("deletionVectors")) && self.rng.chance(3) {
                metadata["configuration"]["delta.enableDeletionVectors"] = json!("true");
                reach("iceberg deletion vectors");
                refused = true;
            }
        }
        // Drawn from a copy, so that this draw does not change what each seed reaches.
        if let Some(policy) = Rng::seeded(self.apart.0).pick(&[None, Some("classic"), Some("v2"), Some("v2")]) {
            metadata["configuration"]["delta.checkpointPolicy"] = json!(policy);
            reach("checkpointPolicy");
        }
        // Drawn from a copy, as the policy is.
        if features.contains(&json!("variantShredding")) && Rng::seeded(self.apart.0.rotate_left(19)).chance(2) {
            metadata["configuration"]["delta.enableVariantShredding"] = json!("true");
            reach("enableVariantShredding");
        }
        // Drawn from a copy, as the policy is.
        let mut written = Rng::seeded(self.apart.0.rotate_left(37));
        if written.chance(2) {
            let codecs = [
                "uncompressed",
                "SNAPPY",
                "gzip",
                "lz4",
                "lz4_raw",
                "zstd",
                "brotli",
                "odd",
            ];
            metadata["configuration"]["delta.parquet.compression.codec"] = json!(written.pick(&codecs));
            reach("compression codec");
        }
        if written.chance(3) {
            let valid = !written.chance(8);
            let version = if valid {
                *written.pick(&["1.0.0", "2.12.0"])
            } else {
                "1.2.0"
            };
            metadata["configuration"]["delta.parquet.format.version"] = json!(version);
            reach(if valid { "page version" } else { "page version refused" });
            refused |= !valid;
        }
        if written.chance(2) {
            metadata["configuration"]["delta.writePartitionColumnsToParquet"] = json!(written.chance(3).to_string());
            reach("writePartitionColumnsToParquet");
        }
        // Every file is then full-size, and compacted only for its deleted rows.
        if features.contains(&json!("deletionVectors")) && self.apart.chance(2) {
            metadata["configuration"]["delta.targetFileSize"] = json!("1");
        }
        if features.contains(&json!("rowTracking")) {
            match self.rng.below(3) {
                0 => {}
                1 => {
                    metadata["configuration"]["delta.enableRowTracking"] = json!("true");
                    reach("row tracking enabled");
                }
                _ => {
                    metadata["configuration"]["delta.rowTrackingSuspended"] = json!("true");
                    reach("row tracking suspended");
                }
            }
        }
        let clustered = features.contains(&json!("clustering"));
        if let Some((domain, columns)) = clustered.then(|| clustering(&mut self.rng, metadata)).flatten() {
            // With no column indexed, only being clustered takes a column stats.
            if self.rng.chance(2) {
                metadata["configuration"]["delta.dataSkippingNumIndexedCols"] = json!("0");
                reach("clustering past the indexed columns");
            }
            actions.push(domain);
            self.clustering = columns;
        }
        if features.contains(&json!("rowTracking")) && self.rng.chance(2) {
            actions.push(row_tracking(self.rng.below(1000) as i64));
        }
        if features.contains(&json!("inCommitTimestamp")) && self.rng.chance(2) {
            reach("in-commit timestamps enabled");
            // An earlier writer's clock may run ahead of this writer's.
            let ahead = if self.rng.chance(3) {
                reach("in-commit timestamp ahead");
                1_000_000_000
            } else {
                0
            };
            for action in &mut actions {
                if let Some(m) = action.get_mut("metaData") {
                    m["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
                }
                if let Some(info) = action.get_mut("commitInfo") {
                    info["inCommitTimestamp"] = json!(now_millis() + ahead);
                }
            }
        }
        // This writer's code made these actions, but they stand for a table that another writer made, so commit 0 names
        // that writer.
        for info in actions.iter_mut().filter_map(|action| action.get_mut("commitInfo")) {
            info["engineInfo"] = json!(OTHER);
        }
        // On their own, too few seeds draw a table whose dates the writer must widen, or must keep, so this makes some.
        // The draws are from copies, so they do not change what each seed reaches.
        if !refused && !iceberg && conforms && !Rng::seeded(self.apart.0.rotate_left(13)).chance(4) {
            let widens = Rng::seeded(self.apart.0.rotate_left(23)).chance(2);
            hold_times_as_dates(&mut actions, &earlier, widens);
        }
        self.put(0, &actions);
        // Another writer's commit could make a table the writer must refuse one it may write.
        if !refused && self.rng.chance(3) {
            self.other_commit()?;
        }
        if self.rng.chance(4) {
            self.other_checkpoint()?;
        }
        Ok(refused)
    }

    /// Writes commit `version` of `actions` where none is, as another writer. False when one is.
    fn put(&self, version: i64, actions: &[Value]) -> bool {
        let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
        self.create(&commit_name(version), body.into_bytes())
    }

    /// Writes the log's file `name` where none is, as another writer. False when one is.
    fn create(&self, name: &str, bytes: Vec<u8>) -> bool {
        let path = Path::from(format!("tbl/_delta_log/{name}"));
        let put = (self.table.store.inner).put_opts(&path, PutPayload::from(bytes), PutMode::Create.into());
        match self.table.runtime.block_on(put) {
            Ok(_) => true,
            Err(object_store::Error::AlreadyExists { .. }) => false,
            Err(e) => panic!("{e}"),
        }
    }

    /// The newest version the bucket has held.
    fn latest(&self) -> i64 {
        self.history.keys().next_back().copied().unwrap_or(-1)
    }

    /// The table's column ids, when it maps columns and has no `maxColumnId`.
    fn ids_without_max(&self) -> Option<Vec<i64>> {
        let snapshot = self.load().ok()?;
        let mapped = matches!(
            schema::mapping_mode(&snapshot.protocol, &snapshot.metadata),
            "name" | "id"
        );
        let counted = (snapshot.metadata.property("delta.columnMapping.maxColumnId")).is_some();
        let schema = StructType::parse(&snapshot.metadata.schema_string).ok()?;
        (mapped && !counted).then(|| ids(&schema))
    }

    /// Opens the writer, as a destination start does, or reads the table again for the writer `from`, as the file
    /// writer does after a commit is refused as unfit. It arms a fault now and then, and returns whether it opened; a
    /// refusal must leave the log as it was.
    fn open(&mut self, from: Option<DeltaCommitter>) -> Result<bool, String> {
        if self.rng.chance(3) {
            self.arm();
        }
        // A restart writes the batches again in files of their own.
        self.pending = None;
        let before = self.latest();
        let no_max = self.ids_without_max();
        let missing = self.load().is_err();
        let opened = match from {
            Some(mut committer) => committer.reopen().map(|()| committer),
            None => (self.table)
                .open_as(&self.record, &self.config)
                .map_err(|e| e.to_string()),
        };
        self.harvest()?;
        match opened {
            // A table it may not change keeps its log, and one it may not create is refused for that.
            _ if missing && !self.config.changes.auto_create => {
                let Err(why) = opened else {
                    return Err("the writer opened a missing table with auto-create off".into());
                };
                if self.latest() != before {
                    return Err(format!("refusing a missing table ({why}) appended commits"));
                }
                // A record Parquet cannot hold is refused first.
                if why.contains("`auto-create` is off") {
                    reach("auto-create refused");
                }
                self.committer = None;
                Ok(false)
            }
            Ok(_) if !missing && !self.config.changes.evolve_schema && self.latest() != before => {
                Err("the writer changed the table's schema with evolve schema off".into())
            }
            Err(why) if why.contains("`evolve schema` is off") => {
                if self.config.changes.evolve_schema {
                    return Err(format!("refused for evolve schema, which is on: {why}"));
                }
                reach("evolve schema refused");
                self.committer = None;
                Ok(false)
            }
            Ok(_) if no_max.is_some() && self.ids_without_max() != no_max => {
                Err("the writer gave a new column an id in a table without maxColumnId".to_string())
            }
            Ok(mut committer) => {
                if self.workers.chance(8) {
                    committer.writer = self.second.clone();
                    committer.list();
                }
                if no_max.is_some() {
                    reach("mapping without maxColumnId written");
                }
                written_as_held(&committer)?;
                variants(&self.record, &committer.schema.fields, committer.written.fields())?;
                field_ids(&committer.schema.fields, committer.written.fields())?;
                element_ids(&committer.schema.fields, committer.written.fields())?;
                unique_ids(&committer.schema)?;
                if let Some(default) = &self.default {
                    default.written(&committer)?;
                }
                self.opened_default = self.default_value();
                self.date_kept(&committer)?;
                self.committer = Some(committer);
                self.describe()?;
                self.ask(missing)?;
                Ok(true)
            }
            Err(why) if self.latest() != before => Err(format!(
                "an open of {:?} refused ({why}) appended commits {} to {}",
                self.record,
                before + 1,
                self.latest()
            )),
            Err(_) => {
                reach("open refused");
                self.committer = None;
                Ok(false)
            }
        }
    }

    /// Reaches a table that lets its columns widen and has no feature for a time without a zone, opened for a time in a
    /// column it has as a date.
    fn date_kept(&self, committer: &DeltaCommitter) -> Result<(), String> {
        let snapshot = self.load()?;
        let DataType::Struct(fields, _) = &self.record else {
            unreachable!("a record is a struct")
        };
        let kept = committer.schema.fields.iter().any(|column| {
            matches!(&column.data_type, schema::Type::Primitive(p) if p == "date")
                && !snapshot.metadata.partition_columns.contains(&column.name)
                && fields
                    .iter()
                    .any(|(name, t)| *name == column.name && *t == DataType::DateTime)
        });
        let widens = snapshot.protocol.writes("typeWidening")
            && snapshot.metadata.flag("delta.enableTypeWidening") == Some(true);
        let iceberg = snapshot.metadata.flag("delta.enableIcebergCompatV2") == Some(true);
        if kept && widens && !iceberg && self.config.changes.evolve_schema && !snapshot.protocol.reads("timestampNtz") {
            reach("date kept without timestampNtz");
        }
        Ok(())
    }

    /// The comment of each of the table's columns, at any depth, by its path; empty for a column without one.
    fn column_comments(&self) -> Result<BTreeMap<String, String>, String> {
        let text = self.load()?.metadata.schema_string;
        let mut fields = BTreeMap::new();
        fields_by_path(&mut serde_json::from_str(&text).unwrap(), "", &mut fields);
        let comment = |f: &Value| f["metadata"]["comment"].as_str().unwrap_or_default().to_string();
        Ok((fields.iter())
            .map(|(path, field)| (path.replace("[]", ""), comment(field)))
            .collect())
    }

    /// Gives the open table its rows' comment and its columns the descriptions of the pipeline's schemas, as the
    /// destination does after each opening.
    fn describe(&mut self) -> Result<(), String> {
        let (before, had) = (self.latest(), self.column_comments()?);
        let table_had = self.load()?.metadata.description.unwrap_or_default();
        let committer = self.committer.as_mut().expect("the table is open");
        committer.describe(&self.schemas);
        self.harvest()?;
        let has = self.column_comments()?;
        if !self.config.changes.evolve_schema {
            if self.latest() != before {
                return Err("the writer gave comments with evolve schema off".into());
            }
            if !self.schemas.is_empty() {
                reach("comments with evolve schema off");
            }
            return Ok(());
        }
        // The destination commits again after a fault, so every comment is there.
        as_described(&self.schemas, &had, &has)?;
        let table_has = self.load()?.metadata.description.unwrap_or_default();
        table_as_described(self.config.comment.as_deref(), &table_had, &table_has)?;
        if table_has != table_had {
            reach("table comment given");
        } else if table_has == "another writer's" && self.config.comment.is_some() {
            reach("table comment kept");
        }
        if has != had {
            reach("comments given");
            if std::mem::take(&mut self.cleared) {
                reach("comments given again");
            }
        }
        Ok(())
    }

    /// Asks the open table for the sort order that the rows name. `created` says whether the open made the table.
    fn ask(&mut self, created: bool) -> Result<(), String> {
        let columns = self.config.listed.sort_order.as_deref().unwrap_or_default();
        if columns.is_empty() {
            return Ok(());
        }
        let before = self.latest();
        let committer = self.committer.as_mut().expect("the table is open");
        if created && committer.order.applied().is_some() {
            reach("created with a sort order");
            self.clustering = clustering_columns(&committer.snapshot).unwrap();
            if !self.clustering.is_empty() {
                reach("created clustered");
            }
        }
        let said = crate::logs::said(|| committer.ask(columns));
        if said.iter().any(|(_, _, name, _)| name == "sort_order_set") {
            reach("sort order set");
        }
        if said.iter().any(|(_, _, name, _)| name == "sort_order_kept") {
            reach("sort order kept");
        }
        if !self.config.changes.evolve_schema && self.latest() != before {
            return Err("the writer gave the table a sort order with evolve schema off".into());
        }
        self.harvest()
    }

    fn arm(&mut self) {
        let fault = *self
            .rng
            .pick(&[Fault::Lost, Fault::Resent, Fault::Dropped, Fault::Late]);
        reach(format!("fault {fault:?}"));
        self.table.arm(fault);
    }

    /// Writes the create whose answer was lost, where none is.
    fn land(&mut self) {
        let late = self.table.store.late.lock().take();
        if let Some((path, payload)) = late {
            // A version the bucket held and no longer does was expired by cleanup, past what any reader reads.
            if let Name::Commit(version) = Name::of(path.filename().unwrap_or_default())
                && self.history.contains_key(&version)
            {
                return;
            }
            reach("late landed");
            let put = (self.table.store.inner).put_opts(&path, payload, PutMode::Create.into());
            match self.table.runtime.block_on(put) {
                Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(e) => panic!("{e}"),
            }
        }
    }

    /// The value of the default of the column the record does not write.
    fn default_value(&self) -> Option<ArrayRef> {
        self.default.as_ref().map(|default| default.value.clone())
    }

    /// Commits the files that failed, or new ones, a fault armed now and then.
    fn commit(&mut self) -> Result<(), String> {
        if self.committer.is_none() {
            return Ok(());
        }
        let files = match self.pending.take() {
            Some(files) if !self.rng.chance(5) => files,
            _ => self.files()?,
        };
        if self.rng.chance(3) {
            self.arm();
        }
        if self.rng.chance(4) {
            self.table.take_next(&[other_info(&self.load()?)]);
        }
        let before = self.latest();
        let committer = self.committer.as_mut().expect("checked above");
        let committed = committer.commit(&files);
        // A commit refused before it wrote leaves the other writer's unwritten, and its timestamp would go stale.
        *self.table.store.taken.lock() = None;
        self.harvest()?;
        // Files that leave out the default another writer gave a column no longer fit the table.
        if committed.is_ok()
            && !files.is_empty()
            && self.default_value() != self.opened_default
            && self.latest() > before
        {
            return Err("a commit landed after another writer changed a column's default".into());
        }
        reach(match &committed {
            Ok(()) => "commit ok",
            Err(CommitError::Conflict) => "commit conflict",
            Err(CommitError::Unknown(_)) => "commit unknown",
            Err(CommitError::Transient(_)) => "commit transient",
            Err(CommitError::Unfit(_)) => "commit unfit",
        });
        if matches!(&committed, Err(CommitError::Unfit(why)) if why.contains("changed the default")) {
            reach("default changed refused");
        }
        match committed {
            Ok(()) => {
                for file in &files {
                    self.acked.insert(key(file));
                }
                // As the file writer does.
                self.committer.as_mut().expect("checked above").ask(&[]);
            }
            // As the file writer does, but the fuzzer has no files to delete: the table is read again, and the batches
            // are written again.
            Err(CommitError::Unfit(_)) => {
                let committer = self.committer.take();
                if self.open(committer)? {
                    reach("table read again");
                }
            }
            Err(_) => self.pending = Some(files),
        }
        Ok(())
    }

    /// One to three new files, each of a partition random rows fall in. A row whose partition makes too long a key is
    /// refused; any other must be taken.
    fn files(&mut self) -> Result<Vec<DataFile>, String> {
        let committer = self.committer.as_ref().expect("a writer is open");
        // The file writer would refuse every row, because a file would have no column.
        if committer.written.fields().is_empty() {
            return Ok(Vec::new());
        }
        let rows = 1 + self.rng.below(3);
        let columns = top_level(&self.record, &self.config.other_keys);
        let mut pool = BufferPool::new();
        let mut built: Vec<(String, Column)> = Vec::new();
        let mut types: Vec<(String, DataType)> = Vec::new();
        for partition in &committer.partitions {
            let Some((name, t)) = columns
                .iter()
                .find(|(n, _)| *n == partition.name && self.config.other_keys != OtherKeys::Column(n.as_str().into()))
            else {
                continue;
            };
            if built.iter().any(|(n, _)| n == name) {
                continue;
            }
            if let Some(c) = column(&mut self.rng, &mut pool, t, rows) {
                built.push((name.clone(), c));
                types.push((name.clone(), t.clone()));
            }
        }
        // Under `each`, a partition on a string column the record lacks reads the row's key named like the column, as
        // a string.
        let keyed = (self.default.as_ref())
            .filter(|d| d.delta == "string" && committer.partitions.iter().any(|p| p.name == d.name))
            .filter(|_| self.config.other_keys == OtherKeys::Each && matches!(self.record, DataType::Struct(_, true)))
            .filter(|d| !columns.iter().any(|(n, _)| *n == d.name))
            .map(|d| d.name.clone());
        let mut keys: Vec<Option<&str>> = vec![None; rows];
        if let Some(name) = &keyed {
            let texts: Vec<Option<String>> = keys
                .iter_mut()
                .map(|key| match self.rng.below(5) {
                    0 => None,
                    1 => Some("{}".to_string()),
                    2 => Some(json!({ name: null }).to_string()),
                    _ => {
                        // A key that is a string is written as itself, any other key as its JSON.
                        let (json, text) =
                            *self
                                .rng
                                .pick(&[(r#""us""#, "us"), (r#""x y""#, "x y"), ("5", "5"), ("true", "true")]);
                        *key = Some(text);
                        Some(format!("{{{}:{json}}}", json!(name)))
                    }
                })
                .collect();
            let texts: Vec<Option<&str>> = texts.iter().map(Option::as_deref).collect();
            built.push((parquet::OTHER_KEYS.into(), str_col(&mut pool, &texts)));
            types.push((parquet::OTHER_KEYS.into(), DataType::Str));
        }
        if built.is_empty() {
            built.push(("zz".into(), Column::alloc(&mut pool, &DataType::I64, rows)));
            types.push(("zz".into(), DataType::I64));
        }
        let schema = parquet::Schema::new(&DataType::Struct(types.into_iter().collect(), false)).unwrap();
        let chunk = {
            let view = RecordView::from_named(built.iter().map(|(n, c)| (n.as_str(), c)));
            let at: Vec<u32> = (0..rows as u32).collect();
            Arc::new(Chunk::cut(&schema, &[(&view, &at)], 0, &mut pool))
        };
        for (_, c) in built {
            c.reclaim(&mut pool);
        }
        let partitioner = committer.partitioner().unwrap();
        let mut files = Vec::new();
        for row in 0..rows as u32 {
            let owned = OwnedRecord {
                columns: Some(Columns {
                    chunk: chunk.clone(),
                    row,
                }),
                ..Default::default()
            };
            let partition = match partitioner.partition(&owned) {
                Ok(p) => p,
                Err(why) if why.contains("a key may hold") => {
                    reach("partition key too long");
                    continue;
                }
                // This happens with a column that is not nullable and whose default is an empty string.
                Err(why)
                    if why.contains("Delta reads an empty partition value as null")
                        && committer.partitions.iter().any(|p| !p.nullable) =>
                {
                    continue;
                }
                // A value of the record's wider type that the table's narrower column cannot hold.
                Err(why) if why.contains("column cannot hold") || why.contains("float column's range") => {
                    let narrowed =
                        |p: &PartitionColumn| matches!(p.kind, Kind::Byte | Kind::Short | Kind::Int | Kind::Float);
                    if !committer.partitions.iter().any(narrowed) {
                        return Err(format!("a row's partition was refused: {why}"));
                    }
                    reach("narrowed partition refused");
                    continue;
                }
                Err(why) => return Err(format!("a row's partition was refused: {why}")),
            };
            for (segment, (column, (_, text))) in partition
                .path
                .iter()
                .zip(committer.partitions.iter().zip(&partition.values))
            {
                let (name, value) = segment.split_once('=').ok_or("a partition directory has no =")?;
                // The string `__HIVE_DEFAULT_PARTITION__` names the same directory as null, as Spark writes it: a
                // reader takes the value from the log.
                let value = match value {
                    NULL_PARTITION if text == NULL_PARTITION => text.clone(),
                    NULL_PARTITION => String::new(),
                    value => decoded(value, true).unwrap_or_default(),
                };
                if decoded(name, true).as_deref() != Some(column.name.as_str()) || value != *text {
                    return Err(format!("the directory {segment} is not {}={text:?}", column.name));
                }
            }
            for (column, (_, text)) in committer.partitions.iter().zip(&partition.values) {
                if let Some(key) = keys[row as usize].filter(|_| keyed.as_ref() == Some(&column.name)) {
                    if text != key {
                        return Err(format!(
                            "{}'s partition value is {text:?}, and the row's key is {key}",
                            column.name
                        ));
                    }
                    reach("partition on a key");
                    continue;
                }
                if keyed.as_ref() == Some(&column.name) {
                    reach("partition on a key the row lacks");
                }
                if let Some(default) = (self.default.as_ref()).filter(|d| d.name == column.name && d.current(committer))
                {
                    let expected = default.partition_text();
                    if *text != expected {
                        return Err(format!(
                            "{}'s partition value is {text:?}, and its default {:?} is {expected:?}",
                            column.name, default.sql
                        ));
                    }
                    reach("default partition value");
                    if columns.iter().any(|(n, _)| *n == column.name) {
                        reach("default partition on a valueless field");
                    }
                }
                if !text.is_empty() && !narrow_text(&column.kind, text) {
                    return Err(format!(
                        "{}'s partition value {text:?} is no {}",
                        column.name, column.kind
                    ));
                }
            }
            let path = committer.file_path(&partition, &compact::name_alone(Some(&committer.order)));
            if partition.values.iter().any(|(_, text)| text.is_empty()) {
                reach("partition null");
            }
            if path.len() > 900 {
                reach("partition key near the limit");
            }
            if path.len() > objects::MAX_KEY_BYTES {
                return Err(format!("a file's key is {} bytes", path.len()));
            }
            let mut record_count = 1 + self.rng.below(3) as u64;
            let computed = committer.sequences.computed(&committer.schema);
            let mut identity = Vec::new();
            if !computed.is_empty() {
                let any = Columns {
                    chunk: chunk.clone(),
                    row,
                };
                let mut admitted = 0;
                for _ in 0..record_count {
                    computed.iter().for_each(|c| c.prepare(record_count));
                    match computed.iter().try_for_each(|c| c.admit(&any)) {
                        Ok(()) => admitted += 1,
                        Err(Refused::Row(why)) if why.contains("no value left in a long's range") => {
                            reach("identity exhausted")
                        }
                        Err(Refused::Unfit(why)) if why.contains("changed the identity column") => {
                            reach("identity changed refused")
                        }
                        Err(why) => return Err(format!("a row was refused its identity: {why:?}")),
                    }
                }
                if admitted == 0 {
                    continue;
                }
                record_count = admitted;
                let rows = RecordBatch::try_new_with_options(
                    Arc::new(ArrowSchema::empty()),
                    Vec::new(),
                    &arrow_array::RecordBatchOptions::new().with_row_count(Some(admitted as usize)),
                )
                .unwrap();
                for c in &computed {
                    let values = c.fill(&rows);
                    let values = values.as_primitive::<arrow_array::types::Int64Type>().values().to_vec();
                    identity.push((c.field().name().clone(), values));
                }
            }
            // The file is put, for compaction to read; its footer is given to the commit or not, by the draw.
            let batch = random_rows(&mut self.rng, &random_rows_schema(committer), record_count as usize);
            // As in the file writer's files, the values the writer computes come after the record's columns.
            let (schema, mut columns, _) = batch.into_parts();
            let mut fields = schema.fields().to_vec();
            for (c, (_, values)) in computed.iter().zip(&identity) {
                fields.push(c.field());
                columns.push(Arc::new(Int64Array::from(values.clone())));
            }
            let batch =
                RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).expect("a value for each row");
            let (bytes, footer) = parquet_file(&batch);
            let sorted = sorted_file(&bytes, &committer.order);
            let sort_order = sorted.is_some().then(|| committer.order.clone());
            let (bytes, footer) = sorted.unwrap_or((bytes, footer));
            let size_bytes = bytes.len() as u64;
            let object = Path::parse(&path).map_err(|e| e.to_string())?;
            let put = (self.table.store.inner).put_opts(&object, PutPayload::from(bytes), PutMode::Create.into());
            self.table.runtime.block_on(put).map_err(|e| e.to_string())?;
            let metadata = (!self.rng.chance(4)).then(|| {
                reach("footer");
                footer
            });
            let partition_values: Map<String, Value> = (partition.values.iter())
                .map(|(physical, text)| {
                    (
                        physical.clone(),
                        if text.is_empty() { Value::Null } else { json!(text) },
                    )
                })
                .collect();
            let file = DataFile {
                path,
                partition,
                size_bytes,
                record_count,
                metadata,
                sketches: Vec::new(),
                sort_order,
            };
            self.ours.insert(
                key(&file),
                Expected {
                    relative: file.path.trim_start_matches("tbl/").to_string(),
                    partition_values: Value::Object(partition_values),
                    clustering: (self.clustering.iter())
                        .filter(|c| committer.written.field_with_name(&c[0]).is_ok())
                        .cloned()
                        .collect(),
                    records: record_count,
                    identity,
                },
            );
            files.push(file);
        }
        Ok(files)
    }

    /// The table as another writer reads it now.
    fn load(&self) -> Result<Snapshot, String> {
        Snapshot::load(&self.log, OTHER)
            .map_err(|e| format!("the log does not load: {e}"))?
            .ok_or_else(|| "the log has no commit".to_string())
    }

    /// Another writer's commit: files added or removed, or the table's properties, columns, protocol or id changed.
    fn other_commit(&mut self) -> Result<(), String> {
        let snapshot = self.load()?;
        let mut metadata = snapshot.metadata.clone();
        let mut schema = StructType::of(&snapshot.protocol, &metadata)?;
        let rng = &mut self.rng;
        let mut lines = vec![other_info(&snapshot)];
        // A column another writer may widen: one not partitioning a table that knows type widening.
        let knows = snapshot.protocol.writes("typeWidening");
        let widenable = schema.fields.iter().position(|f| {
            let schema::Type::Primitive(p) = &f.data_type else {
                return false;
            };
            knows && !metadata.partition_columns.contains(&f.name) && widened(p).is_some()
        });
        let identity = schema
            .fields
            .iter()
            .position(|f| f.metadata.contains_key("delta.identity.step"));
        let defaulted = (self.default.as_ref()).and_then(|d| {
            schema
                .fields
                .iter()
                .position(|f| f.name == d.name && f.data_type == d.data_type())
        });
        // The columns another writer may drop. Without column mapping, the table's files keep a dropped column's values
        // under its name, and a later column of that name reads them. A partition column is never dropped.
        let maps = matches!(mapping(&snapshot.protocol, &metadata), Ok(Mapping::Name { .. }));
        let droppable: Vec<usize> = (0..schema.fields.len())
            .filter(|&i| maps && !metadata.partition_columns.contains(&schema.fields[i].name))
            .collect();
        let vectors = snapshot.protocol.writes("deletionVectors");
        // A file whose rows took identity values is left out, since adding it again would give those values a second
        // time.
        let deletable: Vec<usize> = (0..self.other_files.len())
            .filter(|&i| !self.other_identity.contains_key(&file_key(&self.other_files[i], None)))
            .collect();
        let sorts = self.config.listed.sort_order.is_some();
        let order = sort::order(&snapshot, &schema, "t");
        match rng.below(12) {
            _ if !self.schemas.is_empty() && !schema.fields.is_empty() && self.comments.chance(8) => {
                let field = self.comments.index(schema.fields.len()).expect("a table has columns");
                let comments = &mut schema.fields[field].metadata;
                match self.comments.chance(2) {
                    true => {
                        reach("other comment");
                        comments.insert("comment".into(), json!("another writer's"));
                    }
                    false => {
                        reach("other comment cleared");
                        self.cleared |= comments.remove("comment").is_some();
                    }
                }
                // The table's comment changes in this same commit, drawn from a copy of the random stream, so each seed
                // still makes the same commits by other writers.
                let mut table = Rng::seeded(self.comments.0.rotate_left(11));
                if self.config.comment.is_some() && table.chance(2) {
                    reach("other table comment");
                    metadata.description = table.chance(2).then(|| "another writer's".into());
                }
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            _ if order.keys.len() > 1 && self.sorts.chance(3) => {
                reach("other sort ranges");
                let fields = (schema.fields.iter())
                    .map(schema::file_field)
                    .collect::<Result<Vec<_>, _>>()?;
                let rows = random_rows(&mut self.sorts, &Arc::new(ArrowSchema::new(fields)), 40);
                let ranges = property_for(&order, &rows);
                metadata.configuration.insert(curve::PROPERTY.into(), ranges);
                lines.push(json!({"metaData": metadata}));
            }
            _ if sorts && !schema.fields.is_empty() && self.sorts.chance(8) => {
                reach("other sort order");
                let columns: Vec<&str> = schema.fields.iter().map(|f| f.physical_name()).collect();
                let order = match self.sorts.below(6) {
                    0 => {
                        reach("other sort order unreadable");
                        "a".to_string()
                    }
                    1 => {
                        reach("other sort order removed");
                        "[]".to_string()
                    }
                    2 if columns.len() > 1 => {
                        json!([[self.sorts.pick(&columns)], [self.sorts.pick(&columns)]]).to_string()
                    }
                    _ => json!([[self.sorts.pick(&columns)]]).to_string(),
                };
                metadata.configuration.insert(sort::SORT_ORDER.into(), order);
                lines.push(json!({"metaData": metadata}));
            }
            // Drawn from a seed of its own, so the seeds reach what they reached before this move existed.
            _ if vectors && !deletable.is_empty() && self.apart.chance(2) => {
                reach("other deletion vector");
                // Deletes rows of a file by a deletion vector in a file of its own: a version, then the vector's
                // size, its magic number and bitmap, and a checksum.
                let path = self.other_files.remove(deletable[self.apart.below(deletable.len())]);
                let (records, size) = self.other_records[&path];
                let mut deleted: roaring::RoaringTreemap =
                    (0..records as u64).filter(|_| self.apart.chance(2)).collect();
                deleted.insert(self.apart.below(records as usize) as u64);
                let mut vector = 1681511377u32.to_le_bytes().to_vec();
                deleted.serialize_into(&mut vector).unwrap();
                let mut bytes = vec![1];
                bytes.extend((vector.len() as u32).to_be_bytes());
                bytes.extend(&vector);
                bytes.extend(crc32fast::hash(&vector).to_be_bytes());
                let name = format!("dv-{}.bin", crate::io::objects::object_id());
                let key = Path::from(format!("tbl/{name}"));
                let put = (self.table.store.inner).put_opts(&key, PutPayload::from(bytes), PutMode::Create.into());
                self.table.runtime.block_on(put).map_err(|e| e.to_string())?;
                let add = json!({"path": path, "partitionValues": {}, "size": size, "modificationTime": 0,
                                 "dataChange": true, "stats": json!({"numRecords": records}).to_string(),
                                 "deletionVector": {"storageType": "p", "pathOrInlineDv": format!("{}{name}", self.root()),
                                                    "offset": 1, "sizeInBytes": vector.len(), "cardinality": deleted.len()}});
                lines.push(json!({"remove": {"path": path, "deletionTimestamp": now_millis(), "dataChange": true}}));
                lines.push(json!({"add": add}));
            }
            _ if defaulted.is_some() && rng.chance(8) => {
                reach("other default change");
                let field = &mut schema.fields[defaulted.expect("checked above")];
                let changed = Defaulting::of(rng, &self.default.as_ref().expect("checked above").delta);
                field.metadata.insert("CURRENT_DEFAULT".into(), json!(changed.sql));
                // A column another writer leaves null where the record writes no value can no longer be not nullable.
                field.nullable = true;
                self.default = Some(Defaulting {
                    name: field.name.clone(),
                    ..changed
                });
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            _ if identity.is_some() && rng.chance(10) => {
                reach("other identity change");
                let field = &mut schema.fields[identity.expect("checked above")];
                // Keep the step's sign: with the other sign, the column would repeat values it already gave.
                let step = field.metadata["delta.identity.step"]
                    .as_i64()
                    .expect("a step is a long");
                field
                    .metadata
                    .insert("delta.identity.step".into(), json!(3 * step.signum()));
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            0..=4 => {
                reach("other add");
                self.other_txn += 1;
                // Now and then a file that a worker started two days ago, which has stopped since.
                let path = match self.workers.chance(8) {
                    true => {
                        let started = SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60);
                        format!("{}.parquet", worker(&mut self.workers).name(&file_id_at(started)))
                    }
                    false => format!("other-{}.parquet", self.other_txn),
                };
                lines.push(json!({"txn": {"appId": OTHER, "version": self.other_txn}}));
                let records = 1 + rng.below(5) as i64;
                // A file whose only column is one the table lacks, for compaction to read.
                let other = Arc::new(ArrowSchema::new(vec![Field::new("zz_other", Arrow::Int64, true)]));
                let batch = RecordBatch::try_new(other.clone(), vec![new_null_array(&Arrow::Int64, records as usize)])
                    .expect("a column of the schema's type");
                let mut writer = ArrowWriter::try_new(Vec::new(), other, None).unwrap();
                writer.write(&batch).unwrap();
                let bytes = writer.into_inner().unwrap();
                let size = bytes.len();
                let key = Path::from(format!("tbl/{path}"));
                let put = (self.table.store.inner).put_opts(&key, PutPayload::from(bytes), PutMode::Create.into());
                self.table.runtime.block_on(put).map_err(|e| e.to_string())?;
                let mut add = json!({"path": path, "partitionValues": {}, "size": size, "modificationTime": 0,
                                     "dataChange": true, "stats": json!({"numRecords": records}).to_string()});
                let high = (snapshot.domains.values()).find_map(|d| high_water_mark(&serde_json::to_value(d).unwrap()));
                let protocol = serde_json::to_value(&snapshot.protocol).unwrap();
                if let Some(base) = next_row_id(&protocol, &serde_json::to_value(&metadata).unwrap(), high) {
                    reach("other row ids");
                    add["baseRowId"] = json!(base);
                    add["defaultRowCommitVersion"] = json!(snapshot.version + 1);
                    // Now and then it reserves ids past those it gives.
                    lines.push(row_tracking(base + records - 1 + rng.below(3) as i64));
                }
                // It gives its rows identity values past each column's mark, and raises the mark to the last.
                let mut given = Vec::new();
                for field in schema.fields.iter_mut() {
                    let Ok(Some(column)) = Identity::of(field) else {
                        continue;
                    };
                    let mark = field
                        .metadata
                        .get("delta.identity.highWaterMark")
                        .and_then(Value::as_i64);
                    let Some(values) = identity_values(column.start, column.step, mark, records as usize) else {
                        continue;
                    };
                    reach("other identity values");
                    let last = *values.last().expect("a file has rows");
                    field
                        .metadata
                        .insert("delta.identity.highWaterMark".into(), json!(last));
                    given.push((column.name, values));
                }
                if !given.is_empty() {
                    metadata.schema_string = schema.to_json();
                    lines.push(json!({"metaData": metadata}));
                    self.other_identity.insert(file_key(&path, None), given);
                }
                lines.push(json!({"add": add}));
                self.other_records.insert(path.clone(), (records, size));
                self.other_files.push(path);
            }
            5 if !self.other_files.is_empty() => {
                reach("other remove");
                let path = self.other_files.remove(rng.below(self.other_files.len()));
                lines.push(json!({"remove": {"path": path, "deletionTimestamp": now_millis(), "dataChange": true}}));
            }
            6 => {
                reach("other checkpointInterval");
                (metadata.configuration).insert("delta.checkpointInterval".into(), (1 + rng.below(3)).to_string());
                lines.push(json!({"metaData": metadata}));
            }
            7 => {
                reach("other add column");
                let mut field = schema::StructField {
                    name: format!("other{}", rng.below(1000)),
                    // Now and then narrower, for a later writer to widen.
                    data_type: schema::Type::Primitive((*rng.pick(&["long", "integer"])).into()),
                    nullable: true,
                    metadata: Map::new(),
                };
                if let Ok(Mapping::Name { max_column_id, .. }) = mapping(&snapshot.protocol, &metadata) {
                    // A table without maxColumnId has its highest id in its schema, as this other writer drops none.
                    let id = max_column_id.max(ids(&schema).into_iter().max().unwrap_or(0)) + 1;
                    field.metadata.insert("delta.columnMapping.id".into(), json!(id));
                    field
                        .metadata
                        .insert("delta.columnMapping.physicalName".into(), json!(format!("col-o{id}")));
                    (metadata.configuration).insert("delta.columnMapping.maxColumnId".into(), id.to_string());
                }
                if rng.chance(4) {
                    reach("other identity column");
                    field.data_type = schema::Type::Primitive("long".into());
                    field.metadata.insert("delta.identity.start".into(), json!(1));
                    field.metadata.insert("delta.identity.step".into(), json!(1));
                }
                if !schema.fields.iter().any(|f| f.name.eq_ignore_ascii_case(&field.name)) {
                    schema.fields.push(field);
                }
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            8 if schema.fields.len() > 1 && !droppable.is_empty() && self.dropped.is_none() => {
                reach("other drop column");
                self.dropped = Some(schema.fields.remove(*rng.pick(&droppable)));
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            8 if self.dropped.is_some() => {
                reach("other restore column");
                let field = self.dropped.take().expect("checked above");
                if !schema.fields.iter().any(|f| f.name.eq_ignore_ascii_case(&field.name)) {
                    schema.fields.push(field);
                }
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            9 => {
                reach("other protocol");
                let mut protocol = snapshot.protocol.clone();
                if protocol.min_writer_version == 7 && rng.chance(2) {
                    let features = protocol.writer_features.get_or_insert_with(Vec::new);
                    features.retain(|f| WRITER_FEATURES.contains(&f.as_str()));
                } else {
                    protocol.min_writer_version = 7;
                    protocol.min_reader_version = protocol.min_reader_version.max(1);
                    let features = protocol.writer_features.get_or_insert_with(Vec::new);
                    features.push((*rng.pick(&["rowTracking", "appendOnly", "domainMetadata"])).into());
                }
                lines.push(json!({"protocol": protocol}));
            }
            10 if rng.chance(4) => {
                reach("other table id");
                metadata.id = uuid();
                lines.push(json!({"metaData": metadata}));
            }
            10 => {
                reach("other partitioning");
                metadata.partition_columns.reverse();
                lines.push(json!({"metaData": metadata}));
            }
            11 if widenable.is_some() => {
                reach("other widen");
                let field = &mut schema.fields[widenable.expect("checked above")];
                let schema::Type::Primitive(from) = &field.data_type else {
                    unreachable!("a widenable column is primitive")
                };
                let to = widened(from).expect("a widenable column widens");
                let change = json!({"fromType": from, "toType": to});
                let changes = field.metadata.entry("delta.typeChanges").or_insert_with(|| json!([]));
                changes.as_array_mut().expect("type changes are a list").push(change);
                field.data_type = schema::Type::Primitive(to.into());
                metadata.schema_string = schema.to_json();
                lines.push(json!({"metaData": metadata}));
            }
            _ => {
                reach("other txn");
                lines.push(json!({"txn": {"appId": OTHER, "version": self.other_txn}}));
            }
        }
        let version = snapshot.version + 1;
        self.put(version, &lines);
        Ok(())
    }

    /// Another writer's compacted commit of some of the commits in the log.
    fn other_compacted_commit(&mut self, rng: &mut Rng) -> Result<(), String> {
        let latest = self.latest();
        let commits: Vec<i64> = (self.history.keys().copied())
            .filter(|&v| v < latest && matches!(self.log.get(&commit_name(v)), Ok(Some(_))))
            .collect();
        if commits.is_empty() {
            return Ok(());
        }
        let first = *rng.pick(&commits);
        // `below(n)` is less than n, so the last version is at most the newest.
        let last = first + 1 + rng.below((latest - first) as usize) as i64;
        if self.create(&compacted_name(first, last), reconciled(&self.log, first, last)?.0) {
            reach("other compacted commit");
        }
        self.harvest()
    }

    /// Another writer's checkpoint of the table as it reads it now.
    fn other_checkpoint(&mut self) -> Result<(), String> {
        let snapshot = self.load()?;
        // A checkpoint the table's properties keep from being written is no concern here: the log reads without it.
        // That checkpoint cleans no log, so a log cleaned is this writer's doing, and `finish` can tell whether it may
        // have been.
        // Its sidecars are full at once, so its next checkpoint can keep them.
        if let Ok(written) = checkpoint::write_split(&self.log, &snapshot, self.config.compression, 1) {
            reach("other checkpoint");
            self.put_unknown_fields(&written.files[0].name)?;
        }
        Ok(())
    }

    /// Adds to the actions of the checkpoint `name` a field the protocol does not name. Adds typed statistics and
    /// partition values too, of types this writer does not write, where the checkpoint has none.
    fn put_unknown_fields(&self, name: &str) -> Result<(), String> {
        let (bytes, _held) = self.log.get(name)?.ok_or_else(|| format!("{name} is gone"))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .and_then(|b| b.build())
            .map_err(|e| format!("{name}: {e}"))?;
        let mut writer: Option<ArrowWriter<Vec<u8>>> = None;
        for batch in reader {
            let batch = batch.map_err(|e| format!("{name}: {e}"))?;
            let rows = batch.num_rows();
            let typed: Vec<(&str, ArrayRef)> = vec![
                ("at", Arc::new(TimestampMillisecondArray::from(vec![1; rows]))),
                ("day", Arc::new(Date32Array::from(vec![1; rows]))),
                ("price", Arc::new(Decimal128Array::from(vec![1; rows]))),
                ("ratio", Arc::new(Float64Array::from(vec![1.5; rows]))),
            ];
            let typed: ArrayRef = Arc::new(StructArray::try_from(typed).unwrap());
            let schema = batch.schema();
            let columns = schema.fields().iter().zip(batch.columns()).map(|(action, column)| {
                let (fields, mut values, nulls) = column.as_struct().clone().into_parts();
                let mut fields = fields.to_vec();
                let unknown: &[&str] = match action.name().as_str() {
                    "add" => &["stats_parsed", "partitionValues_parsed", "unknown"],
                    _ => &["unknown"],
                };
                for name in unknown
                    .iter()
                    .filter(|name| column.as_struct().column_by_name(name).is_none())
                {
                    fields.push(Arc::new(Field::new(*name, typed.data_type().clone(), true)));
                    values.push(typed.clone());
                }
                let wider: ArrayRef = Arc::new(StructArray::new(fields.into(), values, nulls));
                (action.name().clone(), wider, true)
            });
            let wider = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
            let writer = writer.get_or_insert_with(|| ArrowWriter::try_new(Vec::new(), wider.schema(), None).unwrap());
            writer.write(&wider).unwrap();
        }
        let bytes = writer.expect("a checkpoint has a row").into_inner().unwrap();
        self.log.put(name, bytes).map(drop)
    }

    /// Reads what the log holds now: each new commit is kept, each kept one must be unchanged, and each new
    /// checkpoint must hold the state the commits up to it replay to.
    fn harvest(&mut self) -> Result<(), String> {
        let mut entries = Vec::new();
        self.log.list(None, |e| {
            entries.push(e);
            true
        })?;
        for entry in &entries {
            if let Name::Commit(version) = Name::of(&entry.name) {
                let Some((bytes, _held)) = self.log.get(&entry.name)? else {
                    continue;
                };
                match self.history.get(&version) {
                    Some(held) if *held != bytes => return Err(format!("commit {version} was replaced")),
                    Some(_) => {}
                    None => {
                        for line in std::str::from_utf8(&bytes).map_err(|e| e.to_string())?.lines() {
                            Action::parse(line).map_err(|e| format!("commit {version} does not read: {e}"))?;
                        }
                        self.history.insert(version, bytes.to_vec());
                    }
                }
            }
        }
        for entry in &entries {
            if let Name::Compacted(first, last) = Name::of(&entry.name)
                && self.compacted.insert((first, last))
            {
                reach("compacted commit checked");
                let mut read = self.replay(first - 1)?;
                self.log.lines(&entry.name, |line| {
                    read.apply(Action::parse(line)?);
                    Ok(())
                })?;
                let replayed = self.replay(last)?;
                if read != replayed {
                    return Err(format!(
                        "{} gives {read:?}, and the commits to {last} replay to {replayed:?}",
                        entry.name
                    ));
                }
            }
        }
        for name in entries.iter().map(|e| &e.name).filter(|name| name.ends_with(".crc")) {
            if self.checked.insert(name.clone()) {
                reach("checksum file checked");
                self.check_checksum(name)?;
            }
        }
        for entry in &entries {
            if let Name::Checkpoint(version) = Name::of(&entry.name)
                && self.checked.insert(entry.name.clone())
            {
                reach("checkpoint checked");
                let read = self.read_checkpoint(&entry.name, entry.size)?;
                let mut replayed = self.replay(version)?;
                if statistics_as(&replayed) == (false, false) {
                    replayed.files.values_mut().for_each(|file| file.records = None);
                }
                if read != replayed {
                    return Err(format!(
                        "checkpoint {version} holds {read:?}, and the commits to it replay to {replayed:?}"
                    ));
                }
            }
        }
        Ok(())
    }

    /// The state the commits through `version` replay to.
    fn replay(&self, version: i64) -> Result<Replay, String> {
        let mut replay = Replay::default();
        for v in 0..=version {
            let bytes = self
                .history
                .get(&v)
                .ok_or_else(|| format!("commit {v} was never seen"))?;
            for line in std::str::from_utf8(bytes).unwrap().lines() {
                replay.apply(Action::parse(line)?);
            }
        }
        Ok(replay)
    }

    /// The checksum file `name` has the totals, the protocol and the metadata that the commits up to it replay to.
    fn check_checksum(&self, name: &str) -> Result<(), String> {
        let version = name[..20].parse::<i64>().map_err(|e| format!("{name}: {e}"))?;
        let (bytes, _held) = self.log.get(name)?.ok_or_else(|| format!("{name} is gone"))?;
        let read: Value = serde_json::from_slice(&bytes).map_err(|e| format!("{name}: {e}"))?;
        let replayed = self.replay(version)?;
        let sizes: Vec<i64> = replayed.files.values().filter_map(|file| file.size).collect();
        let mut expected = json!({
            "tableSizeBytes": sizes.iter().sum::<i64>(),
            "numFiles": sizes.len(),
            "numMetadata": 1,
            "numProtocol": 1,
            "metadata": replayed.metadata,
            "protocol": replayed.protocol,
        });
        if replayed
            .metadata
            .as_ref()
            .is_some_and(|m| m["configuration"]["delta.enableInCommitTimestamps"] == "true")
        {
            reach("checksum file with a timestamp");
            let commit = std::str::from_utf8(&self.history[&version]).unwrap();
            let mut actions = commit.lines().map(|line| serde_json::from_str::<Value>(line).unwrap());
            let timestamp = actions.find_map(|action| action["commitInfo"]["inCommitTimestamp"].as_i64());
            expected["inCommitTimestampOpt"] = json!(timestamp);
        }
        if read != expected {
            return Err(format!("{name} is {read}, and the commits to it replay to {expected}"));
        }
        Ok(())
    }

    /// The state a checkpoint has, in its one top-level file and its sidecars.
    fn read_checkpoint(&mut self, name: &str, size: u64) -> Result<Replay, String> {
        let mut replay = Replay::default();
        let (mut files, mut v2) = (vec![name.to_string()], false);
        for action in checkpoint::top_level(&self.log, name, size)? {
            match action {
                Action::Sidecar(sidecar) => files.push(checkpoint::sidecar_name(&sidecar.path)),
                Action::CheckpointMetadata(_) => v2 = true,
                action => replay.apply(action),
            }
        }
        if v2 != replay.asks_v2() {
            return Err(format!("{name} is a V2 checkpoint: {v2}"));
        }
        if v2 {
            reach("V2 checkpoint checked");
        }
        if files[1..].iter().any(|sidecar| !self.sidecars.insert(sidecar.clone())) {
            reach("sidecar in two checkpoints");
        }
        let mut batches = Vec::new();
        for file in &files {
            let (bytes, _held) = self.log.get(file)?.ok_or_else(|| format!("{file} is gone"))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .and_then(|b| b.build())
                .map_err(|e| format!("{file}: {e}"))?;
            batches.extend(reader);
        }
        for batch in batches {
            let batch = batch.map_err(|e| format!("{name}: {e}"))?;
            for (column, add) in [("add", true), ("remove", false)] {
                let Some(actions) = batch.column_by_name(column) else {
                    continue;
                };
                let unknown = actions.as_struct().column_by_name("unknown").is_some();
                let holds = |name: &str| actions.as_struct().column_by_name(name).is_some();
                let form = (holds("stats"), holds("stats_parsed"));
                if add && !unknown && form != statistics_as(&replay) {
                    return Err(format!("{name} holds statistics as JSON and typed: {form:?}"));
                }
                for action in checkpoint::to_json(actions)?.iter().filter(|action| !action.is_null()) {
                    let path = action["path"].as_str().ok_or("a file action has no path")?;
                    let dv: Option<DeletionVector> = serde_json::from_value(action["deletionVector"].clone()).ok();
                    let typed = action["stats_parsed"]["numRecords"].as_i64();
                    let records = match (records(&action["stats"]), typed) {
                        (Some(json), Some(typed)) if json != typed => {
                            return Err(format!("{name} adds {path} with {json} rows and with {typed}"));
                        }
                        (json, typed) => json.or(typed).filter(|_| add),
                    };
                    let size = action["size"].as_i64().filter(|_| add);
                    let replayed = Replayed { add, size, records };
                    replay.files.insert(file_key(path, dv.as_ref()), replayed);
                }
            }
        }
        Ok(replay)
    }

    /// Every row id a commit gives is fresh: above the high-water mark it commits over, in no other file's ids, and
    /// under the mark it leaves. This writer's files take ids, and their commit's version, exactly when the table
    /// tracks rows.
    fn check_row_ids(&self) -> Result<(), String> {
        let (mut protocol, mut metadata, mut high) = (Value::Null, Value::Null, None);
        let mut given: Vec<(String, i64, i64)> = Vec::new();
        for (version, bytes) in &self.history {
            let actions: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let next = next_row_id(&protocol, &metadata, high);
            let mut highest = None;
            for add in actions.iter().filter_map(|a| a.get("add")) {
                let key = file_key(add["path"].as_str().unwrap(), None);
                let ours = self.ours.get(&key);
                let records = match ours {
                    Some(expected) => expected.records as i64,
                    None => (add["stats"].as_str())
                        .and_then(|s| serde_json::from_str::<Value>(s).ok())
                        .and_then(|s| s["numRecords"].as_i64())
                        .unwrap_or(0),
                };
                let base = add["baseRowId"].as_i64();
                if ours.is_some() {
                    match (next, base) {
                        (Some(_), None) => {
                            return Err(format!(
                                "commit {version} adds {key} with no row ids, though the table tracks them"
                            ));
                        }
                        (None, Some(_)) => {
                            return Err(format!(
                                "commit {version} gives {key} row ids, though the table tracks none"
                            ));
                        }
                        (Some(next), Some(base)) if base < next => {
                            return Err(format!(
                                "commit {version} gives {key} row ids from {base}, not above its high-water mark {}",
                                next - 1
                            ));
                        }
                        (Some(_), Some(_)) if add["defaultRowCommitVersion"] != json!(version) => {
                            return Err(format!(
                                "commit {version} adds {key} with the row commit version {}",
                                add["defaultRowCommitVersion"]
                            ));
                        }
                        (Some(_), Some(_)) => reach("row ids above the high-water mark"),
                        (None, None) => {}
                    }
                }
                let Some(base) = base.filter(|_| records > 0) else {
                    continue;
                };
                let end = base + records;
                if let Some((other, ..)) = given.iter().find(|(_, b, e)| base < *e && *b < end) {
                    return Err(format!(
                        "commit {version} gives {key} row ids {base}..{end}, some of {other}'s"
                    ));
                }
                given.push((key, base, end));
                highest = highest.max(Some(end - 1));
            }
            for action in &actions {
                if let Some(p) = action.get("protocol") {
                    protocol = p.clone();
                }
                if let Some(m) = action.get("metaData") {
                    metadata = m.clone();
                }
                if let Some(mark) = action.get("domainMetadata").and_then(high_water_mark) {
                    high = Some(mark);
                }
            }
            if highest.is_some() && high < highest {
                return Err(format!(
                    "commit {version} gives row ids up to {highest:?}, above its high-water mark {high:?}"
                ));
            }
        }
        Ok(())
    }

    /// This writer gives a sort order only to a table that has none and is not clustered, and only with evolve schema on.
    /// Each file it tags holds its rows in the order its tag names.
    fn check_sort_order(&self) -> Result<(), String> {
        let mut held: Option<Value> = None;
        // Every order that ranges were ever for, on the curve through them.
        let mut curves: Vec<SortOrder> = Vec::new();
        for (version, bytes) in &self.history {
            let actions: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let ours = actions.iter().any(|a| a["commitInfo"]["engineInfo"] == "smeltr");
            if let Some(metadata) = actions.iter().find_map(|a| a.get("metaData")) {
                let order = metadata["configuration"].get(sort::SORT_ORDER).cloned();
                if ours && *version > 0 && order != held {
                    let allowed = held.is_none() && self.clustering.is_empty() && self.config.changes.evolve_schema;
                    if !allowed {
                        return Err(format!("commit {version} changes the sort order {held:?} to {order:?}"));
                    }
                }
                held = order;
                if let Some(stored) = metadata["configuration"][curve::PROPERTY].as_str() {
                    let named = serde_json::from_str::<Value>(stored).unwrap()["ranges"]["order"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    curves.push(ascending(&named)?.on_curve(Some(stored), &named));
                }
            }
            if held.is_some() && !self.clustering.is_empty() {
                reach("sort order on a clustered table");
            }
            if !self.clustering.is_empty() {
                let by = json!(self.clustering).to_string();
                for add in actions.iter().filter_map(|a| a.get("add")) {
                    // Another writer's copy of a file keeps what the file's add action said.
                    if ours && add["clusteringProvider"] == sort::CLUSTERING_PROVIDER {
                        let on_curve = (curves.iter())
                            .any(|order| sort::file_order(add, order) == FileOrder::Table && sort::text(order) == by);
                        if add["dataChange"] != false || (add["tags"][sort::SORT_ORDER] != by && !on_curve) {
                            return Err(format!("commit {version} names itself the clustering provider: {add}"));
                        }
                        reach("file clustered by compaction");
                    }
                    match add["tags"].get(sort::SORT_ORDER) {
                        Some(tag) if *tag == by => reach("file sorted by the clustering columns"),
                        Some(tag) => return Err(format!("commit {version} sorts a table clustered by {by} by {tag}")),
                        None => {}
                    }
                }
            }
            for add in actions.iter().filter_map(|a| a.get("add")) {
                let tag = &add["tags"][sort::SORT_ORDER];
                let curve = curves
                    .iter()
                    .find(|order| sort::file_order(add, order) == FileOrder::Table);
                let order = match (curve, tag.as_str()) {
                    (Some(_), Some(tag)) => return Err(format!("{add} is on a curve and tagged {tag}")),
                    (Some(order), None) => {
                        reach("file on a curve");
                        order.clone()
                    }
                    (None, Some(tag)) => ascending(tag)?,
                    (None, None) => continue,
                };
                let relative = decoded(add["path"].as_str().unwrap_or_default(), false).unwrap_or_default();
                let path = Path::parse(format!("tbl/{relative}")).map_err(|e| e.to_string())?;
                let file = (self.table.runtime)
                    .block_on(async { self.table.store.inner.get(&path).await?.bytes().await })
                    .map_err(|e| e.to_string())?;
                let rows = rows_of(file);
                // Sorting keeps rows of one key as they were, so it changes nothing only where the rows are in order.
                let mut sorted = Vec::new();
                Sorter::new(&order, &rows.schema())?.sort(std::slice::from_ref(&rows), |batch| sorted.push(batch))?;
                if arrow_select::concat::concat_batches(&rows.schema(), &sorted).unwrap() != rows {
                    return Err(format!(
                        "commit {version} adds {relative}, which is not in its order {tag}"
                    ));
                }
                reach("sorted file checked");
                if add["dataChange"] == json!(false) {
                    reach(match curve {
                        Some(_) => "file on a curve compacted",
                        None => "sorted file compacted",
                    });
                }
            }
        }
        Ok(())
    }

    /// Each schema this writer commits keeps every column's earlier type changes, and changes a column's type only
    /// where the table lets it widen: to a type the protocol allows, recorded after the earlier changes.
    fn check_type_changes(&self) -> Result<(), String> {
        let (mut protocol, mut metadata) = (Value::Null, Value::Null);
        for (version, bytes) in &self.history {
            let actions: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let ours = actions.iter().any(|a| a["commitInfo"]["engineInfo"] == "smeltr");
            let changed = actions.iter().find_map(|a| a.get("metaData"));
            if let (true, Some(changed), true) = (ours, changed, metadata.is_object()) {
                // Without the physical names and ids that a table which maps no columns ignores, and a commit drops.
                let before = StructType::of(
                    &serde_json::from_value(protocol.clone()).unwrap(),
                    &serde_json::from_value(metadata.clone()).unwrap(),
                )?
                .to_json();
                let fields = |schema: &str| {
                    let mut fields = BTreeMap::new();
                    fields_by_path(&mut serde_json::from_str(schema).unwrap(), "", &mut fields);
                    fields
                };
                let widens = (protocol["writerFeatures"].as_array())
                    .is_some_and(|f| f.contains(&json!("typeWidening")))
                    && metadata["configuration"]["delta.enableTypeWidening"] == "true";
                let after = fields(changed["schemaString"].as_str().unwrap());
                for (name, old) in fields(&before) {
                    let Some(new) = after.get(&name) else {
                        return Err(format!("commit {version} drops {name}"));
                    };
                    let (was, kept) = (type_changes(&old), type_changes(new));
                    if !kept.starts_with(&was) {
                        return Err(format!("commit {version} loses {name}'s type changes {was:?}"));
                    }
                    if !was.is_empty() {
                        reach("type changes kept");
                    }
                    let (from, to, within) = match (&old["type"], &new["type"]) {
                        (from, to) if from == to && kept == was => continue,
                        (from, to) if from == to => {
                            return Err(format!(
                                "commit {version} records type changes {kept:?} of {name}, still {to}"
                            ));
                        }
                        (Value::String(from), Value::String(to)) => (from.as_str(), to.as_str(), None),
                        (from, to) => match (from["elementType"].as_str(), to["elementType"].as_str()) {
                            (Some(from), Some(to)) if from != to => (from, to, Some("element")),
                            _ => return Err(format!("commit {version} changes {name} from {from} to {to}")),
                        },
                    };
                    let partition = (metadata["partitionColumns"].as_array()).is_some_and(|p| p.contains(&json!(name)));
                    let iceberg = metadata["configuration"]["delta.enableIcebergCompatV2"] == "true";
                    let lists = |features: &str| {
                        (protocol[features].as_array()).is_some_and(|f| f.contains(&json!("timestampNtz")))
                    };
                    let unlisted = to == "timestamp_ntz" && !(lists("readerFeatures") && lists("writerFeatures"));
                    if !widens || partition || !widens_to(from, to) || (iceberg && from == "date") || unlisted {
                        return Err(format!("commit {version} changes {name} from {from} to {to}"));
                    }
                    let mut change = json!({"fromType": from, "toType": to});
                    if let Some(within) = within {
                        change["fieldPath"] = json!(within);
                    }
                    if kept[was.len()..] != [change.clone()] {
                        return Err(format!(
                            "commit {version} widens {name}, recording {:?}, not {change}",
                            &kept[was.len()..]
                        ));
                    }
                    reach("widened");
                    if from == "date" {
                        reach("date widened to a time");
                    }
                }
            }
            for action in &actions {
                if let Some(p) = action.get("protocol") {
                    protocol = p.clone();
                }
                if let Some(m) = action.get("metaData") {
                    metadata = m.clone();
                }
            }
        }
        Ok(())
    }

    /// Each commit to a table that keeps in-commit timestamps opens with a `commitInfo` whose timestamp is later than
    /// the commit's before it.
    fn check_in_commit_timestamps(&self) -> Result<(), String> {
        let (mut enabled, mut last) = (false, None);
        for (version, bytes) in &self.history {
            let actions: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            if let Some(m) = actions.iter().find_map(|a| a.get("metaData")) {
                enabled = m["configuration"]["delta.enableInCommitTimestamps"] == "true";
            }
            let timestamp = actions
                .first()
                .and_then(|a| a["commitInfo"]["inCommitTimestamp"].as_i64());
            if enabled {
                let Some(t) = timestamp else {
                    return Err(format!("commit {version} opens with no inCommitTimestamp: {actions:?}"));
                };
                if last.is_some_and(|l| t <= l) {
                    return Err(format!(
                        "commit {version}'s inCommitTimestamp {t} is not after {last:?}"
                    ));
                }
                if actions[0]["commitInfo"]["engineInfo"] == "smeltr" {
                    reach("in-commit timestamps checked");
                }
            }
            last = timestamp;
        }
        Ok(())
    }

    /// Every identity value a commit adds is on its column's grid, within the mark the commit leaves, and no other
    /// row's, and this writer's files hold one for each column the record does not write. This writer's commits never
    /// lower a mark.
    fn check_identity(&self) -> Result<(), String> {
        let written: Vec<String> = (top_level(&self.record, &self.config.other_keys).into_iter())
            .map(|(n, _)| n)
            .collect();
        let mut seen: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
        let mut schema = StructType { fields: Vec::new() };
        let (mut protocol, mut metadata) = (Value::Null, Value::Null);
        for (version, bytes) in &self.history {
            let actions: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let ours = actions.iter().any(|a| a["commitInfo"]["engineInfo"] == "smeltr");
            let before = schema.clone();
            for action in &actions {
                protocol = action.get("protocol").unwrap_or(&protocol).clone();
                metadata = action.get("metaData").unwrap_or(&metadata).clone();
            }
            let read = |e: serde_json::Error| format!("commit {version}: {e}");
            schema = StructType::of(
                &serde_json::from_value(protocol.clone()).map_err(read)?,
                &serde_json::from_value(metadata.clone()).map_err(read)?,
            )?;
            let mark = |schema: &StructType, name: &str| {
                (schema.fields.iter().find(|f| f.name == name))
                    .and_then(|f| f.metadata.get("delta.identity.highWaterMark")?.as_i64())
            };
            let Ok(columns) = identity::columns(&schema) else {
                continue;
            };
            for column in &columns {
                if let (true, Some(was), Some(now)) = (ours, mark(&before, &column.name), mark(&schema, &column.name))
                    && was != now
                {
                    if (now as i128 - was as i128) * column.step.signum() as i128 <= 0 {
                        return Err(format!(
                            "commit {version} lowers {}'s mark from {was} to {now}",
                            column.name
                        ));
                    }
                    reach("identity mark raised");
                }
            }
            for add in actions.iter().filter_map(|a| a.get("add")) {
                let key = file_key(add["path"].as_str().unwrap(), None);
                let given: Vec<(String, Vec<i64>)> = match (self.ours.get(&key), self.other_identity.get(&key)) {
                    (Some(expected), _) => {
                        let mut given = Vec::new();
                        for column in columns.iter().filter(|c| !written.contains(&c.name)) {
                            let field = schema.fields.iter().find(|f| f.name == column.name).unwrap();
                            let values = (expected.identity.iter())
                                .find(|(physical, _)| physical == field.physical_name())
                                .ok_or_else(|| {
                                    format!("commit {version} adds {key} with no values for {}", column.name)
                                })?;
                            if values.1.len() as u64 != expected.records {
                                return Err(format!(
                                    "{key} holds {} rows and {} values",
                                    expected.records,
                                    values.1.len()
                                ));
                            }
                            given.push((column.name.clone(), values.1.clone()));
                        }
                        given
                    }
                    (None, Some(other)) => other.clone(),
                    (None, None) => continue,
                };
                for (name, values) in given {
                    let Some(column) = columns.iter().find(|c| c.name == name) else {
                        continue;
                    };
                    let Some(mark) = mark(&schema, &name) else {
                        return Err(format!(
                            "commit {version} adds identity values of {name}, and leaves no mark"
                        ));
                    };
                    for v in values {
                        let k = (v as i128 - column.start as i128) / column.step as i128;
                        if column.start as i128 + k * column.step as i128 != v as i128 || k < 0 {
                            return Err(format!("commit {version} adds {name} {v}, off its grid"));
                        }
                        if (v as i128 - mark as i128) * column.step.signum() as i128 > 0 {
                            return Err(format!(
                                "commit {version} adds {name} {v}, past the mark {mark} it leaves"
                            ));
                        }
                        if !seen.entry(name.clone()).or_default().insert(v) {
                            return Err(format!("commit {version} adds {name} {v} a second time"));
                        }
                        reach("identity values checked");
                    }
                }
            }
        }
        Ok(())
    }

    /// The properties of the log as the run left it.
    fn finish(&mut self) -> Result<(), String> {
        let latest = self.latest();
        if latest < 0 {
            return Ok(());
        }
        let missing: Vec<i64> = (0..=latest).filter(|v| !self.history.contains_key(v)).collect();
        if !missing.is_empty() {
            return Err(format!("the log skipped versions {missing:?}"));
        }
        let mut held = 0;
        self.log.list(None, |e| {
            held += matches!(Name::of(&e.name), Name::Commit(_)) as i64;
            true
        })?;
        match (held <= latest, self.config.changes.maintain_table) {
            (true, false) => return Err("the log was cleaned, and this worker may not maintain the table".into()),
            (true, true) => reach("log cleaned"),
            (false, false) => reach("table maintenance off"),
            (false, true) => {}
        }
        let snapshot = self.load()?;
        if snapshot.version != latest {
            return Err(format!(
                "the log loads at {}, not its newest {latest}",
                snapshot.version
            ));
        }
        self.check_row_ids()?;
        self.check_type_changes()?;
        self.check_sort_order()?;
        self.check_identity()?;
        self.check_in_commit_timestamps()?;
        let replayed = self.replay(latest)?;
        let loaded = Replay {
            protocol: Some(serde_json::to_value(&snapshot.protocol).unwrap()),
            metadata: Some(serde_json::to_value(&snapshot.metadata).unwrap()),
            txns: snapshot.txns.iter().map(|(app, t)| (app.clone(), t.version)).collect(),
            domains: (snapshot.domains.iter())
                .map(|(name, d)| (name.clone(), d.configuration.clone()))
                .collect(),
            files: replayed.files.clone(),
        };
        if loaded != replayed {
            return Err(format!("the log loads as {loaded:?}, and replays to {replayed:?}"));
        }
        if !snapshot.compacted.0.is_empty() {
            reach("table read from a compacted commit");
        }
        let live: BTreeSet<&String> = (replayed.files.iter())
            .filter(|(_, file)| file.add)
            .map(|(key, _)| key)
            .collect();
        // Each file's last action since the checkpoint, and then the checkpoint's files that none of them is of.
        let mut last = BTreeMap::new();
        each_since(&self.log, &snapshot, |action| {
            last.insert(action.key.clone(), action.add);
            Ok(())
        })?;
        checkpoint::for_each_live(&self.log, &snapshot, |file, _| {
            last.entry(file_key(&file.path, file.deletion_vector.as_ref()))
                .or_insert(true);
            Ok(())
        })?;
        let read: BTreeSet<&String> = last.iter().filter(|(_, add)| **add).map(|(key, _)| key).collect();
        if read != live {
            return Err(format!(
                "the table reads the files {read:?}, and its commits replay to {live:?}"
            ));
        }

        let mut added: BTreeMap<String, usize> = BTreeMap::new();
        let mut transactions: BTreeMap<String, i64> = BTreeMap::new();
        for (version, bytes) in &self.history {
            for line in std::str::from_utf8(bytes).unwrap().lines() {
                match Action::parse(line)? {
                    Action::File(FileAction {
                        add: true, key, json, ..
                    }) => {
                        *added.entry(key.clone()).or_default() += 1;
                        if let Some(expected) = self.ours.get(&key) {
                            let add: Value = serde_json::from_str(json.get()).unwrap();
                            if decoded(&key, false).as_deref() != Some(expected.relative.as_str()) {
                                return Err(format!("commit {version} adds {key}, not {}", expected.relative));
                            }
                            if add["partitionValues"] != expected.partition_values {
                                return Err(format!(
                                    "commit {version} adds {key} with the partition values {}, not {}",
                                    add["partitionValues"], expected.partition_values
                                ));
                            }
                            if let Some(stats) = add["stats"].as_str() {
                                let stats: Value = serde_json::from_str(stats).unwrap();
                                if let Some(c) = (expected.clustering.iter())
                                    .find(|c| c.iter().fold(&stats["nullCount"], |at, name| &at[name]).is_null())
                                {
                                    return Err(format!(
                                        "commit {version} adds {key} with no stats for its clustering column {c:?}"
                                    ));
                                }
                                if !expected.clustering.is_empty() {
                                    reach("clustering column stats");
                                }
                            }
                        }
                    }
                    Action::Txn(t) if t.app_id != OTHER => {
                        let last = transactions.insert(t.app_id.clone(), t.version);
                        if last.is_some_and(|last| last >= t.version) {
                            return Err(format!("commit {version} repeats a transaction of {}", t.app_id));
                        }
                    }
                    _ => {}
                }
            }
        }
        for key in self.ours.keys() {
            let times = added.get(key).copied().unwrap_or(0);
            if times > 1 {
                return Err(format!("{key} is added {times} times"));
            }
        }
        // A file compaction rewrote is removed as data the table still has.
        let mut compacted = BTreeSet::new();
        for bytes in self.history.values() {
            for line in std::str::from_utf8(bytes).unwrap().lines() {
                if let Action::File(f) = Action::parse(line)?
                    && !f.add
                    && serde_json::from_str::<Value>(f.json.get()).is_ok_and(|v| v["dataChange"] == json!(false))
                {
                    compacted.insert(f.key);
                }
            }
        }
        self.check_compacted_rows()?;
        self.read_back(&snapshot, &replayed)?;
        for key in &self.acked {
            let live = replayed.files.get(key).is_some_and(|file| file.add) || compacted.contains(key);
            if added.get(key) != Some(&1) || !live {
                return Err(format!("{key} was acknowledged and is not in the table once"));
            }
        }
        Ok(())
    }
}

/// The id of one of many workers.
fn worker(rng: &mut Rng) -> WriterId {
    WriterId::of_worker(&format!("w-{}", rng.below(1000)), &TableKey::default())
}

/// The worker that the name of the file of `action` gives, and whether it started the file at least a day ago.
fn named_for(action: &Value) -> Option<(WriterId, bool)> {
    let (writer, rest) = WriterId::split(action["path"].as_str()?.rsplit('/').next()?)?;
    let age = SystemTime::now().duration_since(started(rest)?).unwrap_or_default();
    Some((writer, age >= Duration::from_secs(24 * 60 * 60)))
}

impl Run {
    /// Each file that compaction writes holds the rows of the files it replaces, except the rows their deletion vectors
    /// delete. A worker compacts its own files, and those of others only once they are a day old.
    fn check_compacted_rows(&self) -> Result<(), String> {
        let records = |file: &Value| -> Option<i64> {
            serde_json::from_str::<Value>(file["stats"].as_str()?).ok()?["numRecords"].as_i64()
        };
        let mut held: BTreeMap<String, i64> = BTreeMap::new();
        // The table's files whose names say who wrote them.
        let mut live: BTreeMap<String, (WriterId, bool)> = BTreeMap::new();
        for (version, bytes) in &self.history {
            let lines: Vec<Value> = (std::str::from_utf8(bytes).unwrap().lines())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            // Each partition's rows before the compaction less those after it.
            let mut lost: BTreeMap<String, i64> = BTreeMap::new();
            let (mut groups, mut removed) = (0, BTreeMap::<String, (usize, usize)>::new());
            let compacted_by = (lines.iter().filter_map(|l| l.get("add")))
                .filter(|add| add["dataChange"] == json!(false))
                .find_map(|add| named_for(add).map(|(writer, _)| writer));
            for line in &lines {
                if let Some(remove) = line.get("remove").filter(|r| r["dataChange"] == json!(false)) {
                    let path = remove["path"].as_str().unwrap_or_default();
                    if let (Some(by), Some((writer, is_old))) = (&compacted_by, named_for(remove))
                        && writer != *by
                    {
                        if !is_old {
                            return Err(format!("commit {version} of {by:?} compacts {path} of {writer:?}"));
                        }
                        reach("another worker's old file compacted");
                    }
                    let rows = held
                        .get(path)
                        .ok_or(format!("commit {version} compacts {path}, which held no rows"))?;
                    let deleted = remove["deletionVector"]["cardinality"].as_i64().unwrap_or(0);
                    if deleted > 0 {
                        reach("compacted after a deletion vector");
                    }
                    *lost.entry(remove["partitionValues"].to_string()).or_default() += rows - deleted;
                    let (files, worn) = removed.entry(remove["partitionValues"].to_string()).or_default();
                    *files += 1;
                    *worn += (deleted > 0) as usize;
                }
                if let Some(add) = line.get("add").filter(|a| a["dataChange"] == json!(false)) {
                    let rows =
                        records(add).ok_or(format!("commit {version} compacts into {add}, with no row count"))?;
                    *lost.entry(add["partitionValues"].to_string()).or_default() -= rows;
                    groups += 1;
                }
            }
            if groups > 1 {
                reach("several groups in one commit");
            }
            // One file is rewritten alone for its deleted rows, or to sort it.
            if removed.values().any(|files| *files == (1, 1)) {
                reach("one file compacted for its deleted rows");
            }
            for line in &lines {
                if let Some(path) = line["remove"]["path"].as_str() {
                    live.remove(path);
                }
            }
            if let Some(by) = &compacted_by
                && live.values().any(|(writer, is_old)| writer != by && !is_old)
            {
                reach("another worker's files left to it");
            }
            for add in lines.iter().filter_map(|l| l.get("add")) {
                if let (Some(path), Some(named)) = (add["path"].as_str(), named_for(add)) {
                    live.insert(path.to_string(), named);
                }
            }
            if let Some((partition, rows)) = lost.iter().find(|(_, rows)| **rows != 0) {
                return Err(format!("commit {version} compacts {partition} and loses {rows} rows"));
            }
            for add in lines.iter().filter_map(|l| l.get("add")) {
                let path = add["path"].as_str().unwrap_or_default();
                let ours = self.ours.get(path).map(|e| e.records as i64);
                if let Some(rows) = ours.or(records(add)) {
                    held.insert(path.to_string(), rows);
                }
            }
        }
        Ok(())
    }
}

impl Run {
    /// Delta's own reader reads the table as the commits leave it, through its newest checkpoint and the compacted
    /// commits after it, and from the commits alone. It may refuse the table only for a reason
    /// that `refused_by_delta` knows.
    fn read_back(&self, snapshot: &Snapshot, replayed: &Replay) -> Result<(), String> {
        let through_checkpoint = self.table.store.objects();
        let from_commits = self.without_checkpoints(&through_checkpoint);
        for (how, store) in [
            ("through its checkpoint", &through_checkpoint),
            ("from its commits", &from_commits),
        ] {
            let read = match delta_read_back::read(store, &self.root(), snapshot.version) {
                Ok(read) => read,
                Err(why) => return self.refused_by_delta(&from_commits, snapshot.version, &why),
            };
            let err = |why: String| format!("delta_kernel reads the table {how}, and {why}");
            let schema: Value = serde_json::from_str(&snapshot.metadata.schema_string).unwrap();
            if read.schema != schema {
                return Err(err(format!("its schema is {}, not {schema}", read.schema)));
            }
            let mut live: BTreeMap<&str, Option<i64>> = (replayed.files.iter())
                .filter(|(_, file)| file.add)
                .map(|(key, file)| (key.split('\0').next().unwrap_or_default(), file.records))
                .collect();
            // A checkpoint may leave the statistics out, or have only typed ones that `delta_kernel` does not read.
            let (json, typed) = statistics_as(replayed);
            if !json && !(typed && read.typed_statistics) {
                for (path, records) in &mut live {
                    *records = records.filter(|_| read.files.get(*path).is_some_and(Option::is_some));
                }
            }
            let files: BTreeMap<&str, Option<i64>> = (read.files.iter())
                .map(|(path, records)| (path.as_str(), *records))
                .collect();
            if files != live {
                return Err(err(format!(
                    "its live files and their rows are {files:?}, not {live:?}"
                )));
            }
            let expected = self.rows(snapshot)?;
            let rows = kernel_rows(&read.rows, &StructType::of(&snapshot.protocol, &snapshot.metadata)?)?;
            if rows != expected {
                let extra: Vec<_> = rows.iter().filter(|r| !expected.contains(r)).take(3).collect();
                let lost: Vec<_> = expected.iter().filter(|r| !rows.contains(r)).take(3).collect();
                return Err(err(format!(
                    "it has {} rows, not {}: {extra:?} and not {lost:?}",
                    rows.len(),
                    expected.len()
                )));
            }
            reach("read back by delta_kernel");
            if !rows.is_empty() {
                reach("rows read back by delta_kernel");
            }
            if replayed.files.iter().any(|(key, file)| file.add && key.contains('\0')) {
                reach("deletion vector read back by delta_kernel");
            }
        }
        if !snapshot.compacted.0.is_empty() {
            reach("compacted commit read back by delta_kernel");
        }
        Ok(())
    }

    /// The table's files in `objects`, with every commit the log ever had and no checkpoint.
    fn without_checkpoints(&self, objects: &BTreeMap<String, Bytes>) -> BTreeMap<String, Bytes> {
        let files = (objects.iter())
            .filter(|(key, _)| !key.contains("_delta_log/"))
            .map(|(key, bytes)| (key.clone(), bytes.clone()));
        let commits = (self.history.iter()).map(|(version, bytes)| {
            (
                format!("tbl/_delta_log/{}", commit_name(*version)),
                Bytes::from(bytes.clone()),
            )
        });
        files.chain(commits).collect()
    }

    /// Err unless `delta_kernel` refuses the table for a reason known here: a gap in `delta_kernel`, a table that
    /// has no columns yet, or something another writer did that the Delta protocol does not allow.
    fn refused_by_delta(&self, commits: &BTreeMap<String, Bytes>, latest: i64, why: &str) -> Result<(), String> {
        // The versions after the last one that `delta_kernel` reads. The oldest is the commit it refuses.
        let blamed = (0..=latest).rev().map_while(|version| {
            let refusal = delta_read_back::read(commits, &self.root(), version).err()?;
            Some((version, refusal))
        });
        let Some((version, first)) = blamed.last() else {
            return Err(format!(
                "delta_kernel reads the commits, and not the newest checkpoint: {why}"
            ));
        };
        let commit = String::from_utf8_lossy(&self.history[&version]);
        let ours = !commit.contains(&format!(r#""engineInfo":"{OTHER}""#));
        reach(match () {
            _ if delta_read_back::far_year(&first) => "far partition year refused by delta_kernel",
            // Under `each`, a table has no columns when its record type declares no field other than null ones. The
            // first key adds a column, unless `evolve schema` is off.
            _ if (!ours || self.config.other_keys == OtherKeys::Each)
                && first.contains("does not have any columns") =>
            {
                "table of no columns refused by delta_kernel"
            }
            _ if !ours && delta_read_back::not_allowed(&first) => "another writer's table refused by delta_kernel",
            _ => return Err(format!("delta_kernel refuses commit {version}: {first}")),
        });
        Ok(())
    }

    /// Every row of the table's live files, each as its columns' JSON, in order.
    fn rows(&self, snapshot: &Snapshot) -> Result<Vec<String>, String> {
        use object_store::ObjectStoreExt;
        let mut live: BTreeMap<String, Value> = BTreeMap::new();
        for commit in self.history.values() {
            for line in std::str::from_utf8(commit).unwrap().lines() {
                if let Action::File(f) = Action::parse(line)? {
                    match f.add {
                        true => live.insert(f.key, serde_json::from_str(f.json.get()).unwrap()),
                        false => live.remove(&f.key),
                    };
                }
            }
        }
        let schema = StructType::of(&snapshot.protocol, &snapshot.metadata)?;
        let mut rows = Vec::new();
        for add in live.values() {
            let path = decoded(add["path"].as_str().unwrap(), false).ok_or("an add's path is no URL")?;
            let store = &self.table.store.inner;
            let bytes = (self.table.runtime).block_on(async {
                store
                    .get(&Path::parse(format!("tbl/{path}")).unwrap())
                    .await?
                    .bytes()
                    .await
            });
            let bytes = bytes.map_err(|e| format!("{path}: {e}"))?;
            let mut kept = Vec::new();
            for held in delta_read_back::file_rows(bytes).map_err(|e| format!("{path}: {e}"))? {
                let mut row = Map::new();
                for field in &schema.fields {
                    let name = field.physical_name();
                    if snapshot.metadata.partition_columns.contains(&field.name) {
                        let text = add["partitionValues"][name].as_str().unwrap_or_default();
                        row.insert(field.name.clone(), partition_json(&field.data_type, text));
                    } else if let Some(value) = held.get(name) {
                        let value = as_read(value, &field.data_type, StructField::physical_name);
                        row.insert(field.name.clone(), value);
                    }
                }
                kept.push(row);
            }
            // The file with a deletion vector is another writer's, whose rows are all alike.
            kept.truncate(kept.len() - add["deletionVector"]["cardinality"].as_u64().unwrap_or(0) as usize);
            rows.extend(kept.into_iter().map(row_text));
        }
        rows.sort();
        Ok(rows)
    }
}

/// The rows `delta_kernel` read from the table with `schema`, as [`Run::rows`] gives them.
fn kernel_rows(read: &[Map<String, Value>], schema: &StructType) -> Result<Vec<String>, String> {
    let mut rows = Vec::new();
    for row in read {
        let mut held = Map::new();
        for field in &schema.fields {
            let value = (row.get(&field.name)).ok_or_else(|| format!("delta_kernel reads no {}", field.name))?;
            held.insert(field.name.clone(), as_read(value, &field.data_type, |f| &f.name));
        }
        rows.push(row_text(held));
    }
    rows.sort();
    Ok(rows)
}

/// A row as text, without its nulls.
fn row_text(mut row: Map<String, Value>) -> String {
    row.retain(|_, value| !value.is_null());
    Value::Object(row).to_string()
}

/// `value`, whose struct fields go by `name`, as a value of the table's type `t` under the table's own names. A value
/// that a file has in a narrower type equals the same value in the wider type.
fn as_read(value: &Value, t: &schema::Type, name: fn(&StructField) -> &str) -> Value {
    match (value, t) {
        (Value::Object(object), schema::Type::Struct(of)) => {
            let fields = of.fields.iter().filter_map(|f| {
                let value = object.get(name(f)).filter(|v| !v.is_null())?;
                Some((f.name.clone(), as_read(value, &f.data_type, name)))
            });
            Value::Object(fields.collect())
        }
        (Value::Object(object), schema::Type::Map { value: of, .. }) => {
            Value::Object(object.iter().map(|(k, v)| (k.clone(), as_read(v, of, name))).collect())
        }
        (Value::Array(items), schema::Type::Array { element, .. }) => {
            items.iter().map(|v| as_read(v, element, name)).collect()
        }
        (Value::Null, _) => Value::Null,
        (value, schema::Type::Primitive(p)) => primitive_as_read(p, value),
        (value, _) => value.clone(),
    }
}

/// `value` of the type `p`, one JSON for each value.
fn primitive_as_read(p: &str, value: &Value) -> Value {
    match (p, value) {
        // A 32-bit float's JSON is the shortest text that reads as it, and differs from that of the same value as a
        // 64-bit float: a number with such a text is taken as the 32-bit float a file had before its column widened.
        ("float" | "double", Value::Number(n)) => {
            let (wide, narrow) = (n.as_f64().unwrap_or_default(), n.as_f64().unwrap_or_default() as f32);
            json!(if narrow.to_string() == wide.to_string() {
                f64::from(narrow)
            } else {
                wide
            })
        }
        ("timestamp" | "timestamp_ntz", Value::String(text)) => {
            let time = text.trim_end_matches('Z').replace(' ', "T");
            match time.split_once('.') {
                Some((seconds, fraction)) => {
                    json!(format!("{seconds}.{}", fraction.trim_end_matches('0')).trim_end_matches('.'))
                }
                None if time.contains('T') => json!(time),
                None => json!(format!("{time}T00:00:00")),
            }
        }
        _ => value.clone(),
    }
}

/// The value of the partition column of type `t` whose text in the log is `text`.
fn partition_json(t: &schema::Type, text: &str) -> Value {
    let schema::Type::Primitive(p) = t else {
        unreachable!("a partition column is primitive")
    };
    let value = match p.as_str() {
        _ if text.is_empty() => Value::Null,
        "string" | "date" | "timestamp" | "timestamp_ntz" => json!(text),
        "float" | "double" => text.parse::<f64>().map_or(Value::Null, |v| json!(v)),
        _ => serde_json::from_str(text).unwrap_or(json!(text)),
    };
    primitive_as_read(p, &value)
}

/// The key the log knows `file` by.
fn key(file: &DataFile) -> String {
    file_key(&uri_path(file.path.trim_start_matches("tbl/")), None)
}

#[test]
fn seeded_runs_keep_the_log_whole() {
    let reached = fuzz::run_parallel(SEEDS, |seed| run(seed).map(|()| REACHED.take()));
    let mut coverage = Coverage::new(COVERED.iter().copied());
    (reached.iter().flatten()).for_each(|name| coverage.reach(name.as_str()));
    coverage.assert_complete();
}
