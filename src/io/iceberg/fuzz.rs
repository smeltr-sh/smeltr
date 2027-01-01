//! A seeded run of the Iceberg destination against a fake REST catalog and an in-memory bucket.
//!
//! Each seed draws a record, a partitioning, a sign-in, a namespace and table name, delivery limits, maybe a table
//! an earlier record made, and faults for the catalog's commits. One or two writers then deliver batches of random
//! rows, committing now and then, until every batch is acknowledged. The table is read back from the catalog and the
//! bucket and held to what was delivered:
//!
//! - a writer that cannot take the table, for a partition term its record cannot fill or a column of another type,
//!   is refused before it writes anything;
//! - every row taken is in exactly one live data file, with the values it was delivered with;
//! - every unfit row is refused in its batch, and none is written, and every row that leaves a required column null is
//!   refused too;
//! - each data file's row count and partition values are its rows', and it lies under the table's location;
//! - in a table with a sort order, each data file's rows are in it, and its entry says so;
//! - the table's schema holds every column of the record, the earlier table's ids kept;
//! - every data file holds every column the earlier table has and the record lacks, as another engine may have added
//!   it, at any depth and of any type, all null, or where a version 3 table gives it a write default, holding that in
//!   every leaf; and none holds a version 3 table's `unknown` column;
//! - a column the earlier table holds narrower, as another engine may have made it, reads back as that type, and a
//!   row with a value it cannot hold is refused; a table partitioned by such a column takes its rows' partitions in
//!   that type;
//! - in a table of format version 3, every live file has row ids of its own, none shared and all below the table's
//!   next row id;
//! - the files, manifests and snapshots of a table are as the table properties set on it ask;
//! - every call for the table carries the sign-in drawn.
//!
//! It draws from `crate::fuzz`: a failure names its seed, `SMELTR_FUZZ_SEED=n` replays seed `n`, and the run fails
//! when its seeds leave anything in `COVERED` unreached.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float32Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, StructArray};
use arrow_schema::DataType as Arrow;
use futures_util::TryStreamExt;
use iceberg::spec::PrimitiveLiteral;
use object_store::memory::InMemory;

use super::tests::{Fake, Fault, open, serve};
use super::*;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, StrBuilder, VarType};
use crate::core::variant::{self, Value};
use crate::format::json;
use crate::format::record::RecordView;
use crate::format::tag::{self, Tag};
use crate::fuzz::{self, Coverage, Rng};
use crate::iceberg_read_back as read_back;
use crate::io::iceberg::metadata::{
    ListType, NestedField, PartitionField, PartitionSpec, Primitive, StructType, Transform, Type,
};
use crate::io::parquet::{Chunk, Columns};
use crate::io::parquet_variant::tests::read as read_variant;
use crate::io::settings::{Compression, DestinationConfig, RecordOf, SecretRef, TableChanges};
use crate::io::table::tests::{as_described, describing_some, table_as_described};
use crate::io::table::{TableKey, uuid_bytes, uuid_text};
use crate::io::writers::{file_id_at, tests::named_by};
use crate::io::{Destination, OwnedRecord};
use crate::plan::config::OtherKeys;

/// The seeds a run takes.
const SEEDS: std::ops::Range<u64> = 1..241;

/// Where the fuzzed table is: in each cloud a table is written to.
const LOCATIONS: &[&str] = &[
    "s3://bucket/wh/t",
    "gs://bucket/wh/t",
    "abfss://bucket@acct.dfs.core.windows.net/wh/t",
];

/// A file interval short enough that a table takes a commit while batches are still coming.
const SHORT_INTERVAL: Duration = Duration::from_millis(20);

/// What a run must reach over its seeds.
const COVERED: &[&str] = &[
    "comments given",
    "table comment given",
    "table comment given by its rows",
    "table comment kept",
    "comments given again",
    "comments kept",
    "comments not given",
    "comments with evolve schema off",
    "location s3",
    "location gs",
    "location abfss",
    "tables named",
    "table named as the default",
    "bloom filters named",
    "sort order named",
    "second sort order named",
    "sort order named on an open table",
    "sort order of the destination",
    "destination's sort order refused by its rows",
    "named table refused",
    "named table closed and opened again",
    "open record, other keys Column(\"rest\")",
    "open record, other keys Column(\"extra\")",
    "open record, other keys Drop",
    "open record, other keys Each",
    "partition on a key",
    "partition on a key the row lacks",
    "type bool",
    "type i64",
    "type f64",
    "type datetime",
    "type duration",
    "type str",
    "type bytes",
    "type null",
    "type variant",
    "variant written as variant",
    "variant written as text",
    "type array",
    "type struct",
    "partition identity",
    "partition year",
    "partition month",
    "partition day",
    "partition hour",
    "partition bucket",
    "partition truncate",
    "partition nested",
    "spec changed by another writer",
    "sort order identity",
    "sort order year",
    "sort order month",
    "sort order day",
    "sort order hour",
    "sort order bucket",
    "sort order truncate",
    "sort order unknown",
    "sort order nested",
    "sort order of several columns",
    "sort order descending",
    "sort order nulls last",
    "file in the sort order",
    "file in no order",
    "sort order changed by another writer",
    "sorted files merged",
    "sorted files merged into several",
    "files on a curve merged",
    "ranges changed by another writer",
    "unsorted files sorted",
    "partition null",
    "partition path shortened",
    "partitioning refused",
    "new table",
    "existing table",
    "existing table evolved",
    "auto-create off",
    "auto-create refused",
    "evolve schema off",
    "evolve schema refused",
    "new key added",
    "new key refused",
    "narrowed int",
    "narrowed float",
    "narrowed date",
    "narrowed timestamp",
    "narrowed nested",
    "narrowed uuid",
    "map of a struct",
    "map of a variant",
    "row unfit for a narrowed column",
    "required written",
    "row null in a required column",
    "partition narrowed int",
    "partition narrowed float",
    "partition narrowed date",
    "partition narrowed timestamp",
    "partition narrowed uuid",
    "table codec zstd",
    "table codec gzip",
    "table codec snappy",
    "table codec lz4",
    "table codec uncompressed",
    "table codec brotli",
    "table codec level",
    "table row group size",
    "table row group size uncompressed",
    "table partition summaries",
    "table partition summaries over the limit",
    "table format not written",
    "table target file size",
    "table bloom filter",
    "table gc off",
    "snapshots expired",
    "files compacted",
    "distinct values counted",
    "compacted after a deletion vector",
    "compacted after a position delete file",
    "compacted after an equality delete",
    "a full-size file compacted for its deleted rows",
    "orphans removed",
    "old file the table reaches kept",
    "orphans removed after expiry",
    "table manifests merged at its count",
    "table manifests past its target size",
    "table data and metadata paths",
    "table object storage off",
    "compacted variants shredded as a scalar",
    "compacted variants shredded as an array",
    "compacted variants shredded as an object",
    "variants shredded as asked",
    "variants written whole as asked",
    "table object storage with partitions",
    "table object storage without partitions",
    "table snapshots kept at its count",
    "table tag expired",
    "table tag kept",
    "orphans removed under the table's own paths",
    "table maintenance off",
    "sorted file cluster size",
    "table page size",
    "table page row limit",
    "table page version v1",
    "table page version v2",
    "table dictionary",
    "table statistics off",
    "table bloom filter ndv",
    "table bloom filter fpp",
    "table bloom filter max bytes",
    "table metrics none",
    "table metrics counts",
    "table metrics truncate",
    "table metrics full",
    "table metrics count",
    "table metrics column",
    "evolution refused",
    "format version 3",
    "created at format version 3",
    "row ids assigned",
    "lacked str",
    "lacked decimal",
    "lacked uuid",
    "lacked fixed",
    "lacked time",
    "lacked list",
    "lacked map",
    "lacked struct",
    "lacked timestamp_ns",
    "lacked geometry",
    "lacked geography",
    "lacked variant",
    "lacked unknown",
    "lacked unknown_struct",
    "lacked unknown_list",
    "lacked unknown_map",
    "lacked nested",
    "lacked default",
    "lacked required default",
    "unknown typed",
    "unknown typed refused",
    "lacked default on a valueless field",
    "partition on a valueless field",
    "default partition on a valueless field",
    "sign-in none",
    "sign-in bearer",
    "sign-in client credentials",
    "sign-in client credentials at a token URL",
    "warehouse",
    "scope",
    "namespace nested",
    "compression none",
    "compression gzip",
    "compression snappy",
    "compression lz4",
    "compression zstd",
    "compression level",
    "inFlight 1",
    "inFlight several",
    "maxObjectBytes small",
    "file rolled",
    "file interval short",
    "writers 2",
    "row unfit",
    "batch all unfit",
    "batches several",
    "fault Lost",
    "fault Late",
    "fault Dropped",
    "fault Refused",
    "manifests merged",
    "manifest merging off",
    "name mapping",
    "name mapping took a column",
    "another worker's files left to it",
    "a stopped worker's old file compacted",
];

/// The types of a column the earlier table has and the record lacks.
const LACKED: &[&str] = &["str", "decimal", "uuid", "fixed", "time", "list", "map", "struct"];

/// The kinds of column only a table of format version 3 has.
const LACKED_3: &[&str] = &["timestamp_ns", "geometry", "geography", "variant", "unknown"];

/// The kinds of column no data file holds: an `unknown` one, and a struct, list or map of only such fields.
const UNKNOWN: &[&str] = &["unknown", "unknown_struct", "unknown_list", "unknown_map"];

/// What a data file holds in a column the record lacks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    /// Null in every row.
    Null,
    /// The column's write default in every row, a value in every leaf.
    Default,
    /// No column at all: a column of a kind in `UNKNOWN`.
    Nothing,
}

/// A column of `kind` (`LACKED`, `LACKED_3`, `UNKNOWN`), its children's ids drawn from `next`.
fn lacked_type(kind: &str, next: &mut impl FnMut() -> i32) -> Type {
    let other = |name: &str| Type::Primitive(Primitive::parse(name));
    match kind {
        "str" => Type::Primitive(Primitive::String),
        "decimal" => other("decimal(9, 2)"),
        "uuid" => other("uuid"),
        "fixed" => other("fixed[3]"),
        "time" => other("time"),
        "timestamp_ns" => other("timestamp_ns"),
        "geometry" => other("geometry(srid:4326)"),
        "geography" => other("geography(OGC:CRS84, vincenty)"),
        "variant" => other("variant"),
        "unknown" => other("unknown"),
        // A struct of only `unknown` fields, which no file holds.
        "unknown_struct" => Type::Struct(StructType {
            fields: vec![NestedField {
                id: next(),
                name: "u".into(),
                required: false,
                field_type: other("unknown"),
                doc: None,
                other: Default::default(),
            }],
        }),
        "unknown_list" => Type::List(ListType {
            element_id: next(),
            element_required: false,
            element: Box::new(lacked_type("unknown_struct", next)),
        }),
        "unknown_map" => {
            let (key, value) = (next(), next());
            let Type::Struct(element) = lacked_type("unknown_struct", next) else {
                unreachable!("an unknown_struct is a struct")
            };
            Type::Map(
                serde_json::json!({"type": "map", "key-id": key, "key": "string", "value-id": value,
                "value": {"type": "struct", "fields": element.fields}, "value-required": false}),
            )
        }
        "list" => Type::List(ListType {
            element_id: next(),
            element_required: false,
            element: Box::new(Type::Primitive(Primitive::Long)),
        }),
        "map" => Type::Map(serde_json::json!({"type": "map", "key-id": next(), "key": "string",
            "value-id": next(), "value": "int", "value-required": false})),
        "struct" => Type::Struct(StructType {
            fields: vec![NestedField {
                id: next(),
                name: "a".into(),
                required: false,
                field_type: Type::Primitive(Primitive::Double),
                doc: None,
                other: Default::default(),
            }],
        }),
        other => unreachable!("{other} is no lacked type"),
    }
}

/// The spec's JSON single value of a column of `kind` (`LACKED`, `LACKED_3`, `UNKNOWN`); for a struct, `{}`, whose fields take
/// their own. None for a kind whose default is always null.
fn lacked_default(kind: &str) -> Option<serde_json::Value> {
    use serde_json::json;
    Some(match kind {
        "str" => json!("d"),
        "decimal" => json!("-1.5"),
        "uuid" => json!("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
        "fixed" => json!("0a0b0c"),
        "time" => json!("01:02:03.000004"),
        "list" => json!([1, 2]),
        "map" => json!({"keys": ["k"], "values": [3]}),
        "struct" => json!({}),
        "timestamp_ns" => json!("1970-01-01T00:00:00.000000001"),
        "unknown_struct" => json!({}),
        "unknown_list" => json!([{}]),
        "unknown_map" => json!({"keys": ["k"], "values": [{}]}),
        "geometry" | "geography" | "variant" | "unknown" => return None,
        other => unreachable!("{other} is no lacked type"),
    })
}

/// Err when the data file `bytes` holds in a column of `lacked`, by id, other than it is `Held`.
fn holds_lacked(bytes: &[u8], lacked: &[(i32, Held)]) -> Result<(), String> {
    use ::parquet::file::metadata::ParquetMetaDataReader;
    use ::parquet::schema::types::Type as Node;
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&tokio_util::bytes::Bytes::copy_from_slice(bytes))
        .map_err(|e| format!("its footer does not read: {e}"))?;
    let descr = metadata.file_metadata().schema_descr();
    fn ids(node: &Node, out: &mut Vec<i32>) {
        let info = node.get_basic_info();
        if info.has_id() {
            out.push(info.id());
        }
        if node.is_group() {
            node.get_fields().iter().for_each(|f| ids(f, out));
        }
    }
    let mut held = Vec::new();
    ids(descr.root_schema(), &mut held);
    for (id, how) in lacked {
        match (how, held.contains(id)) {
            (Held::Nothing, true) => return Err(format!("it holds the unknown column of id {id}")),
            (Held::Null | Held::Default, false) => return Err(format!("it lacks the column of id {id}")),
            _ => {}
        }
    }
    for group in metadata.row_groups() {
        for (i, column) in group.columns().iter().enumerate() {
            let leaf = descr.column(i);
            let path = leaf.path().parts();
            // The leaf is of a lacked column when it or a group above it carries a lacked id.
            let mut node = descr.root_schema();
            let mut of_lacked = None;
            for part in path {
                let Some(child) = node.get_fields().iter().find(|f| f.name() == part) else {
                    break;
                };
                node = child;
                let info = node.get_basic_info();
                let at = lacked.iter().find(|(id, _)| info.has_id() && *id == info.id());
                of_lacked = of_lacked.or(at.map(|(_, how)| *how));
            }
            let nulls = column.statistics().and_then(|s| s.null_count_opt());
            match of_lacked {
                Some(Held::Null) if nulls != Some(column.num_values() as u64) => {
                    return Err(format!("{} holds a value", column.column_path()));
                }
                Some(Held::Default) if nulls != Some(0) => {
                    return Err(format!(
                        "{} holds a null, and its column has a write default",
                        column.column_path()
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// A column a record may write: its name and type. `ctx` is a struct of `region` and `zone`.
const COLUMNS: &[(&str, &str)] = &[
    ("host", "str"),
    ("msg", "str"),
    ("n", "i64"),
    ("ts", "datetime"),
    ("ok", "bool"),
    ("ratio", "f64"),
    ("dur", "duration"),
    ("ctx", "struct"),
    ("blob", "bytes"),
    ("tags", "array"),
    ("nothing", "null"),
    ("doc", "variant"),
];

fn data_type(kind: &str) -> DataType {
    match kind {
        "str" => DataType::Str,
        "i64" => DataType::I64,
        "datetime" => DataType::DateTime,
        "bool" => DataType::Bool,
        "f64" => DataType::F64,
        "duration" => DataType::Duration,
        "bytes" => DataType::Bytes,
        "variant" => DataType::Variant,
        "array" => DataType::Array(Box::new(DataType::Str)),
        "null" => DataType::Null,
        "struct" => DataType::Struct(
            vec![("region".into(), DataType::Str), ("zone".into(), DataType::I64)],
            false,
        ),
        other => unreachable!("{other}"),
    }
}

/// The leaves a row holds values in, by dotted path, and their kinds. Bytes, lists and nulls are never filled: their
/// rows hold null.
fn leaves(columns: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
    let mut leaves = vec![("id".to_string(), "i64")];
    for (name, kind) in columns {
        match *kind {
            "struct" => {
                leaves.push((format!("{name}.region"), "str"));
                leaves.push((format!("{name}.zone"), "i64"));
            }
            "bytes" | "array" | "null" => {}
            kind => leaves.push((name.to_string(), kind)),
        }
    }
    leaves
}

fn record_of(columns: &[(&str, &str)], open: bool) -> DataType {
    let mut fields = vec![("id".to_string(), DataType::I64)];
    fields.extend(columns.iter().map(|(n, k)| (n.to_string(), data_type(k))));
    DataType::Struct(fields, open)
}

/// Whether the seed's record is open, and what its writer writes of the other keys an open one holds.
fn other_keys(rng: &mut Rng, reached: &mut Vec<String>) -> (bool, OtherKeys) {
    if !rng.chance(2) {
        return (false, OtherKeys::default());
    }
    let other_keys = match rng.below(4) {
        0 => OtherKeys::default(),
        1 => OtherKeys::Column("extra".into()),
        2 => OtherKeys::Each,
        _ => OtherKeys::Drop,
    };
    reached.push(format!("open record, other keys {other_keys:?}"));
    (true, other_keys)
}

/// One value of a row, as it was delivered and as it reads back.
#[derive(Clone, Debug, PartialEq)]
enum Val {
    Null,
    Bool(bool),
    Long(i64),
    /// Its bits, so NaN equals itself.
    Double(u64),
    Micros(i64),
    Str(String),
    /// Its own bytes (`core::variant`).
    Variant(Vec<u8>),
}

impl Val {
    /// The value as a partition source holds it, in `iceberg`'s representation: a time is held as microseconds, a
    /// duration as a `long`.
    fn literal(&self) -> Option<PrimitiveLiteral> {
        Some(match self {
            Val::Null => return None,
            Val::Bool(b) => PrimitiveLiteral::Boolean(*b),
            Val::Long(v) | Val::Micros(v) => PrimitiveLiteral::Long(*v),
            Val::Double(bits) => PrimitiveLiteral::Double(f64::from_bits(*bits).into()),
            Val::Str(s) => PrimitiveLiteral::String(s.clone()),
            Val::Variant(_) => return None,
        })
    }
}

/// `v`, read back from a column narrowed to `kind`, as a partition source of that type holds it. A date
/// is its days.
fn literal_as(v: &Val, kind: &str) -> Option<PrimitiveLiteral> {
    Some(match (kind, v.literal()?) {
        ("int" | "date", PrimitiveLiteral::Long(n)) => PrimitiveLiteral::Int(i32::try_from(n).ok()?),
        ("float", PrimitiveLiteral::Double(f)) => PrimitiveLiteral::Float((f.0 as f32).into()),
        ("uuid", PrimitiveLiteral::String(s)) => {
            PrimitiveLiteral::UInt128(u128::from_be_bytes(uuid_bytes(&s)?.try_into().expect("16 bytes")))
        }
        (_, literal) => literal,
    })
}

/// What `v` reads back as from a column the table holds as `narrow`, narrower than the record types it; `None` when
/// the column cannot hold it. A date reads as its days.
fn narrowed(v: &Val, narrow: &str) -> Option<Val> {
    Some(match (narrow, v) {
        (_, Val::Null) => Val::Null,
        ("int", Val::Long(n)) => Val::Long(i32::try_from(*n).ok()?.into()),
        ("float", Val::Double(bits)) => {
            let f = f64::from_bits(*bits) as f32;
            if !f.is_finite() {
                return None;
            }
            Val::Double(f64::from(f).to_bits())
        }
        ("date", Val::Micros(us)) => Val::Long(us.div_euclid(crate::ops::civil::MICROS_PER_DAY)),
        ("timestamp", v) => v.clone(),
        ("uuid", Val::Str(s)) => Val::Str(uuid_text(&uuid_bytes(s)?)),
        // A map of strings' value: the string itself, or any other value's text.
        ("text", Val::Str(s)) => Val::Str(s.clone()),
        ("text", Val::Long(n)) => Val::Str(n.to_string()),
        // A variant's members become a map of strings: a variant with no text is null, a member with no text is left
        // out, and a variant that is no object is refused.
        ("map", Val::Variant(b)) => {
            let v = variant::Encoded::check(b);
            if !json::write_variant(v, &mut Vec::new()) {
                return Some(Val::Null);
            }
            let Value::Object(entries) = variant::read(v) else {
                return None;
            };
            Val::Str(map_text(entries.filter_map(|(key, v)| {
                let mut doc = Vec::new();
                json::write_variant(v, &mut doc).then(|| (key.to_string(), json::as_string(&doc).into_owned()))
            })))
        }
        (narrow, v) => unreachable!("{v:?} in a column held as {narrow}"),
    })
}

/// A map of strings' entries as one string, to compare.
fn map_text(entries: impl Iterator<Item = (String, String)>) -> String {
    entries.map(|(key, value)| format!("{key}={value};")).collect()
}

/// Strings that break paths and escapes.
fn odd_string(rng: &mut Rng) -> String {
    match rng.below(12) {
        0 => String::new(),
        1 => "/".into(),
        2 => "a=b/c".into(),
        3 => "%2F%".into(),
        4 => "a b+c?d#e".into(),
        5 => "ünï日本🦀".into(),
        6 => "\u{0}\n\t\"\\".into(),
        7 => "x".repeat(100 + rng.below(200)),
        8 => "null".into(),
        _ => format!("v{}", rng.below(4)),
    }
}

fn value(rng: &mut Rng, kind: &str) -> Val {
    if rng.chance(8) {
        return Val::Null;
    }
    match kind {
        "str" => Val::Str(odd_string(rng)),
        "i64" | "duration" => {
            let random = rng.next_u64() as i64;
            Val::Long(*rng.pick(&[0, -1, 1, i64::MIN, i64::MAX, 42, random]))
        }
        // Parquet holds no infinity or NaN of a row's: those are written as null.
        "f64" => match *rng.pick(&[0.0, -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e308, 0.1, -5.5]) {
            v if v.is_finite() => Val::Double(v.to_bits()),
            _ => Val::Null,
        },
        "bool" => Val::Bool(rng.chance(2)),
        "variant" => encoded(&variant_tag(rng, 2)),
        // Either side of 1970, the years ISO 8601 writes in four digits, and an hour that fits no `int` of hours.
        _ => Val::Micros(*rng.pick(&[
            0,
            -1,
            1_510_871_468_123_456,
            253_402_300_799_999_999,
            -62_135_596_800_000_000,
            i64::MAX,
        ])),
    }
}

/// The variant `tag` holds.
fn encoded(tag: &Tag) -> Val {
    let mut b = Vec::new();
    tag::encode(tag, &mut b);
    Val::Variant(b)
}

/// A variant of every type, nested no deeper than `depth`.
fn variant_tag(rng: &mut Rng, depth: usize) -> Tag<'static> {
    let scalars = 8;
    match rng.below(scalars + if depth > 0 { 2 } else { 0 }) {
        0 => Tag::Bool(rng.chance(2)),
        1 => Tag::I64(*rng.pick(&[0, -1, i64::MIN, i64::MAX, 42])),
        2 => Tag::F64(*rng.pick(&[0.0, -0.0, 1e308, -5.5, f64::NAN])),
        3 => Tag::Str(Cow::Owned(odd_string(rng))),
        4 => Tag::DateTime(*rng.pick(&[0, -1, 1_510_871_468_123_456, i64::MIN, i64::MAX])),
        5 => Tag::Duration(*rng.pick(&[0, 90, -1])),
        6 => Tag::Bytes(Cow::Owned(vec![0, 255, b'"'][..rng.below(4)].to_vec())),
        7 => Tag::Str(Cow::Borrowed("")),
        8 => Tag::Array(
            (0..rng.below(4))
                .map(|_| (!rng.chance(5)).then(|| variant_tag(rng, depth - 1)))
                .collect(),
        ),
        _ => {
            let mut keys: Vec<String> = (0..rng.below(4)).map(|_| odd_string(rng)).collect();
            keys.sort();
            keys.dedup();
            Tag::Object(
                keys.into_iter()
                    .map(|k| (Cow::Owned(k), variant_tag(rng, depth - 1)))
                    .collect(),
            )
        }
    }
}

/// The variant `b` as `parquet_variant`'s reader writes what it reads of it: the type the spec holds each value in.
fn spec_text(b: variant::Encoded) -> String {
    match variant::read(b) {
        Value::Null => "null".into(),
        Value::Bool(v) => v.to_string(),
        Value::I64(v) | Value::Duration(v) => v.to_string(),
        Value::F64(v) => format!("{v:?}"),
        Value::Str(s) => format!("{s:?}"),
        // A time, or its text if it is outside the times that `parquet_variant` reads.
        Value::DateTime(_) => {
            let (metadata, value) = crate::io::parquet_variant::encode(b);
            read_variant(&metadata, &value)
        }
        Value::Bytes(b) => format!("bin:{b:?}"),
        Value::Array(items) => format!("[{}]", items.map(spec_text).collect::<Vec<_>>().join(",")),
        Value::Object(entries) => {
            let mut fields: Vec<(&str, String)> = entries.map(|(k, v)| (k, spec_text(v))).collect();
            fields.sort();
            let fields: Vec<String> = fields.into_iter().map(|(k, v)| format!("{k}:{v}")).collect();
            format!("{{{}}}", fields.join(","))
        }
    }
}

/// A partition term over `columns`, and whether the record can fill it.
fn term(rng: &mut Rng, columns: &[(&str, &str)]) -> (String, bool) {
    let (name, kind) = *rng.pick(columns);
    match (kind, rng.below(4)) {
        ("struct", 0) => (format!("bucket(4, {name}.region)"), true),
        ("struct", _) => (format!("{name}.region"), true),
        ("datetime", 0) => (format!("year({name})"), true),
        ("datetime", 1) => (format!("month({name})"), true),
        ("datetime", 2) => (format!("day({name})"), true),
        ("datetime", _) => (format!("hour({name})"), true),
        ("str" | "i64", 0) => (format!("bucket({}, {name})", 1 + rng.below(16)), true),
        ("str" | "i64", 1) => (format!("truncate({}, {name})", 1 + rng.below(8)), true),
        ("bool" | "str" | "i64" | "f64", _) => (name.to_string(), true),
        // A duration is a `long`, which no time transform takes; a list, bytes or a column of nothing no term here.
        ("duration", 0) => (format!("day({name})"), false),
        ("duration", _) => (format!("bucket(3, {name})"), true),
        (_, 0) => ("nope".to_string(), false),
        _ => (format!("hour({name})"), false),
    }
}

/// Gives `table` the sort order `id`, of one to three of `leaves`, as another engine does. Some are of a transform no
/// version defines, which sorts nothing.
fn declare_order(
    rng: &mut Rng,
    table: &mut TableMetadata,
    id: i32,
    leaves: &[(String, &str)],
    reached: &mut Vec<String>,
) -> Result<(), String> {
    let schema = table.schema().ok_or("the table has no current schema")?;
    let columns: Vec<(&str, i32, &Primitive)> = (leaves.iter())
        .filter_map(|(leaf, _)| {
            let path: Vec<&str> = leaf.split('.').collect();
            match field_at(&schema.fields, &path).map(|f| (f.id, &f.field_type)) {
                Some((id, Type::Primitive(ty))) if ty.kind().is_some() => Some((leaf.as_str(), id, ty)),
                _ => None,
            }
        })
        .collect();
    let mut fields = Vec::new();
    for _ in 0..1 + rng.below(3) {
        let time = (columns.iter()).find(|(_, _, ty)| matches!(ty, Primitive::Timestamp | Primitive::Timestamptz));
        // A time takes the most transforms, and few seeds hold one.
        let (leaf, source, ty) = match time {
            Some(time) if rng.chance(2) => *time,
            _ => *rng.pick(&columns),
        };
        let transforms: Vec<Transform> = [
            Transform::Identity,
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour,
            Transform::Bucket(1 + rng.below(16) as u32),
            Transform::Truncate(1 + rng.below(8) as u32),
        ]
        .into_iter()
        .filter(|transform| result_type(transform, ty).is_ok())
        .collect();
        let transform = match rng.chance(12) {
            true => "unknown".to_string(),
            false => rng.pick(&transforms).to_string(),
        };
        let (descending, nulls_last) = (rng.chance(2), rng.chance(2));
        reached.push(format!(
            "sort order {}",
            transform.split('[').next().unwrap_or_default()
        ));
        for (what, drawn) in [
            ("nested", leaf.contains('.')),
            ("of several columns", !fields.is_empty()),
            ("descending", descending),
            ("nulls last", nulls_last),
        ] {
            if drawn {
                reached.push(format!("sort order {what}"));
            }
        }
        fields.push(serde_json::json!({
            "source-id": source,
            "transform": transform,
            "direction": if descending { "desc" } else { "asc" },
            "null-order": if nulls_last { "nulls-last" } else { "nulls-first" },
        }));
    }
    super::super::sort::tests::declare(table, id, fields);
    Ok(())
}

/// The table's default sort order, when smeltr sorts files by it.
fn sorted_by(table: &TableMetadata) -> Option<i32> {
    let id = super::super::sort::default_id(table);
    let orders = table.other.get("sort-orders")?.as_array()?;
    let order = orders.iter().find(|order| order["order-id"] == id)?;
    let known = !order["fields"]
        .as_array()?
        .iter()
        .any(|field| field["transform"] == "unknown");
    (id != 0 && known).then_some(id)
}

/// Err when `file` says its rows are in one of the table's sort orders, and `rows`, the file's own, are not.
fn in_its_order(
    table: &iceberg::spec::TableMetadata,
    file: &read_back::LiveFile,
    rows: &[BTreeMap<String, Val>],
    leaves: &[(String, &str)],
    reached: &mut Vec<String>,
) -> Result<(), String> {
    let Some(order) = file.sort_order_id else {
        reached.push("file in no order".into());
        return Ok(());
    };
    let kinds: BTreeMap<&str, &str> = leaves.iter().map(|(leaf, kind)| (leaf.as_str(), *kind)).collect();
    let source = |row: usize, path: &str| literal_as(rows[row].get(path)?, kinds.get(path)?);
    if let Some(row) = read_back::out_of_order(table, order, rows.len(), source)? {
        return Err(format!(
            "{} is of sort order {order}, and its row {row} comes before the one ahead of it",
            file.path
        ));
    }
    if rows.len() > 1 {
        reached.push("file in the sort order".into());
    }
    Ok(())
}

/// One writer's batches: rows by id, each refused or taken.
struct Batch {
    id: u64,
    /// `None` for a row unfit where it is cut.
    rows: Vec<Option<BTreeMap<String, Val>>>,
    /// The rows the destination refuses: the unfit ones, and those with a value a column the table holds narrower
    /// cannot hold.
    refused: Vec<usize>,
}

/// A chunk of `rows`' values of `leaves`, cut as egress cuts them, and the rows delivered from it. An unfit row
/// carries its reason.
fn delivered(record: &DataType, leaves: &[(String, &str)], rows: &[Option<BTreeMap<String, Val>>]) -> Vec<OwnedRecord> {
    let mut pool = BufferPool::new();
    let n = rows.len();
    let cell = |row: usize, leaf: &str| -> Val {
        rows[row]
            .as_ref()
            .and_then(|r| r.get(leaf).cloned())
            .unwrap_or(Val::Null)
    };
    let mut built: Vec<(String, Column)> = Vec::new();
    for (leaf, kind) in leaves {
        let column = match *kind {
            "variant" => {
                let mut b = StrBuilder::new(&mut pool, VarType::Variant, n);
                for row in 0..n {
                    match cell(row, leaf) {
                        Val::Variant(v) => b.push_grow(&mut pool, &v),
                        _ => b.push_null(),
                    }
                }
                b.finish()
            }
            "str" => {
                let values: Vec<Val> = (0..n).map(|r| cell(r, leaf)).collect();
                let mut b = StrBuilder::new(&mut pool, VarType::Str, n);
                let len = values
                    .iter()
                    .map(|v| if let Val::Str(s) = v { s.len() } else { 0 })
                    .sum();
                b.reserve(&mut pool, len);
                for v in &values {
                    match v {
                        Val::Str(s) => b.push(s.as_bytes()),
                        _ => b.push_null(),
                    }
                }
                b.finish()
            }
            kind => {
                let t = match kind {
                    "i64" => DataType::I64,
                    "duration" => DataType::Duration,
                    "datetime" => DataType::DateTime,
                    "f64" => DataType::F64,
                    _ => DataType::Bool,
                };
                let mut c = Column::alloc(&mut pool, &t, n);
                for row in 0..n {
                    let v = cell(row, leaf);
                    match (&v, kind) {
                        (Val::Long(x), "i64") => c.i64_mut().unwrap().values[row] = *x,
                        (Val::Long(x), "duration") => c.duration_mut().unwrap().values[row] = *x,
                        (Val::Micros(x), _) => c.datetime_mut().unwrap().values[row] = *x,
                        (Val::Double(bits), _) => c.f64_mut().unwrap().values[row] = f64::from_bits(*bits),
                        (Val::Bool(b), _) => {
                            let bits = c.bool_mut().unwrap();
                            if *b {
                                bits.values[row / 64] |= 1 << (row % 64);
                            } else {
                                bits.values[row / 64] &= !(1 << (row % 64));
                            }
                        }
                        _ => {}
                    }
                    if v == Val::Null {
                        match kind {
                            "i64" => c.i64_mut().unwrap().validity.set_valid(row, false),
                            "duration" => c.duration_mut().unwrap().validity.set_valid(row, false),
                            "datetime" => c.datetime_mut().unwrap().validity.set_valid(row, false),
                            "f64" => c.f64_mut().unwrap().validity.set_valid(row, false),
                            _ => c.bool_mut().unwrap().validity.set_valid(row, false),
                        }
                    }
                }
                c
            }
        };
        built.push((leaf.clone(), column));
    }
    let schema = parquet::Schema::new(record).unwrap();
    let chunk = {
        let view = RecordView::from_named(built.iter().map(|(n, c)| (n.as_str(), c)));
        let at: Vec<u32> = (0..n as u32).collect();
        Arc::new(Chunk::cut(&schema, &[(&view, &at)], 0, &mut pool))
    };
    for (_, c) in built {
        c.reclaim(&mut pool);
    }
    (0..n)
        .map(|row| OwnedRecord {
            unfit: rows[row].is_none().then(|| "no field to write".to_string()),
            columns: Some(Columns {
                chunk: chunk.clone(),
                row: row as u32,
            }),
            record_of: Some(RecordOf::Route(0)),
            ..Default::default()
        })
        .collect()
}

/// Hands `batches` to `d` as egress would, each delivered before the next when `commit_each`, and waits until every one
/// is delivered. Then runs `maintenance` on every table. Returns the rows refused, by batch.
fn drive(
    d: &mut dyn Destination,
    record: &DataType,
    leaves: &[(String, &str)],
    batches: &[Batch],
    commit_each: bool,
    maintenance: Maintenance,
) -> Result<BTreeMap<u64, Vec<usize>>, String> {
    let mut refused: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    let mut waiting = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(120);
    // Takes what has been delivered, and when `all`, waits until nothing is waiting.
    let land = |d: &mut dyn Destination, waiting: &mut Vec<u64>, refused: &mut BTreeMap<_, Vec<_>>, all: bool| loop {
        for c in d.poll_completions().map_err(|e| format!("not landed: {e:?}"))? {
            refused
                .entry(c.batch)
                .or_default()
                .extend(c.rejections.iter().map(|r| r.doc));
            waiting.retain(|b| *b != c.batch);
        }
        if !all || waiting.is_empty() {
            return Ok::<_, String>(());
        }
        if Instant::now() > deadline {
            return Err(format!("batches {waiting:?} never landed"));
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    for batch in batches {
        let rows = delivered(record, leaves, &batch.rows);
        let now = crate::fake::hand_over(d, batch.id, &rows)
            .map_err(|e| format!("batch {} not delivered: {e:?}", batch.id))?;
        refused.entry(batch.id).or_default().extend(now.iter().map(|r| r.doc));
        waiting.push(batch.id);
        land(d, &mut waiting, &mut refused, commit_each)?;
    }
    d.finish();
    land(d, &mut waiting, &mut refused, true)?;
    // The worker runs maintenance on the table, beside the other writers' commits.
    crate::io::table::maintain_now(maintenance, "", &crate::memory_bank::ample());
    Ok(refused)
}

/// A catalog client signed in as `config` says, with no proxy: the environment's would carry a loopback call away.
fn client(config: &IcebergDestinationConfig, d: &DestinationConfig, secrets: &HeldSecrets) -> Catalog {
    let auth = match &config.table.sign_in {
        CatalogSignIn::None => Auth::None,
        CatalogSignIn::Bearer(token) => Auth::Bearer(secrets.value(token).unwrap()),
        CatalogSignIn::ClientCredentials {
            token_url,
            client_id,
            client_secret,
            scope,
        } => Auth::ClientCredentials {
            token_url: token_url.clone(),
            client_id: client_id.clone(),
            client_secret: secrets.value(client_secret).unwrap(),
            scope: scope.clone(),
        },
        CatalogSignIn::SigV4 { .. } => unreachable!("never drawn"),
    };
    let agent = ureq::Agent::config_builder().proxy(None).build().new_agent();
    Catalog::new(
        config.table.catalog.clone(),
        config.table.warehouse.clone(),
        auth,
        agent,
        d.stall_after,
    )
}

/// Under `each`, partitions rows of `record` by `lacked_str`, a string column of `table` that `record` lacks. A row's
/// partition is its key named `lacked_str`, as a string, or the column's write default where the row has no such key
/// or holds null for it. Its rows are the same on every seed, one for each case; the seed draws only whether `table`
/// holds `lacked_str` and whether that column has a write default.
fn partition_by_key(table: &Schema, record: &DataType, reached: &mut Vec<String>) -> Result<(), String> {
    use crate::io::files::Partitioner as _;
    use arrow_array::{ArrayRef, RecordBatch, StringArray, new_null_array};
    let Some(column) = table.fields.iter().find(|f| f.name == "lacked_str") else {
        return Ok(());
    };
    let spec = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            name: column.name.clone(),
            transform: Transform::Identity,
            source_id: column.id,
            source_ids: None,
            field_id: 1000,
        }],
    };
    let partitioner = TablePartitioner::new(&spec, table)?.reading(record, &OtherKeys::Each);
    let lacked = match column.other.get("write-default").and_then(|d| d.as_str()) {
        Some(d) => format!("lacked_str={d}"),
        None => "lacked_str=null".to_string(),
    };
    let rows: [(Option<&str>, &str); 5] = [
        (None, &lacked),
        (Some("{}"), &lacked),
        (Some(r#"{"lacked_str":null}"#), &lacked),
        (Some(r#"{"lacked_str":"us"}"#), "lacked_str=us"),
        (Some(r#"{"lacked_str":5}"#), "lacked_str=5"),
    ];
    let schema = parquet::Schema::route(record)?;
    let columns: Vec<ArrayRef> = (schema.arrow().fields().iter())
        .map(|f| match f.name() == parquet::OTHER_KEYS {
            true => Arc::new(StringArray::from(rows.iter().map(|(k, _)| *k).collect::<Vec<_>>())) as ArrayRef,
            false => new_null_array(f.data_type(), rows.len()),
        })
        .collect();
    let batch = RecordBatch::try_new(schema.arrow().clone(), columns).map_err(|e| e.to_string())?;
    let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
    for (row, (key, want)) in rows.iter().enumerate() {
        let record = OwnedRecord {
            columns: Some(Columns {
                chunk: chunk.clone(),
                row: row as u32,
            }),
            ..Default::default()
        };
        let path = partitioner.partition(&record)?.path;
        if path != [*want] {
            return Err(format!(
                "a row whose other keys are {key:?} is partitioned as {path:?}, not {want}"
            ));
        }
    }
    reached.push("partition on a key".into());
    reached.push("partition on a key the row lacks".into());
    Ok(())
}

/// The committer of a writer of `record` to the table, as `destination` opens one, its files in `store`.
fn committer(
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    secrets: &HeldSecrets,
    record: &DataType,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<IcebergCommitter, IoError> {
    let mut catalog = client(config, d, secrets);
    let (loaded, schema) = open(&mut catalog, "d", config, record)?;
    let refused = |why: String| IoError::transient(format!("iceberg table {}: {why}", config.table.name));
    // An open record's other keys are a column of the table under the setting's name, or none.
    let names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
    let column = match (record, &config.other_keys) {
        (DataType::Struct(_, true), OtherKeys::Column(c)) => Some(&**c),
        _ => None,
    };
    let held = (["rest", "extra"].into_iter()).find(|n| names.contains(n));
    if held != column {
        return Err(refused(format!(
            "the table holds {held:?} for the other keys, not {column:?}"
        )));
    }
    let account = crate::memory_bank::MemoryBank::new(1 << 30).open(1 << 30);
    IcebergCommitter::new(
        catalog,
        d,
        config,
        loaded,
        schema,
        Objects {
            store: store.clone(),
            runtime: runtime.clone(),
            stall_after: d.stall_after,
            memory: account.clone(),
        },
    )
    .map_err(refused)
}

/// A writer of `record` to the table, as `destination` builds one, its files in `store`.
fn writer(
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    secrets: &HeldSecrets,
    record: &DataType,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<FileDestination, IoError> {
    writer_with(
        committer(config, d, secrets, record, store, runtime)?,
        config,
        d,
        secrets,
        record,
        store,
        runtime,
    )
}

/// The [`writer`] that commits with `first`, until it closes the table and opens it again.
fn writer_with(
    first: IcebergCommitter,
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    secrets: &HeldSecrets,
    record: &DataType,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<FileDestination, IoError> {
    let account = crate::memory_bank::MemoryBank::new(1 << 30).open(1 << 30);
    let (first, _) = assemble(config, record, first, store.clone())?;
    let open = {
        let (config, d, secrets, record) = (config.clone(), d.clone(), secrets.clone(), record.clone());
        let (first, store, runtime) = (Mutex::new(Some(first)), store.clone(), runtime.clone());
        move |_: &str, _: &WrittenRecord, _: &ListedColumns, _: Option<String>| {
            if let Some(first) = first.lock().take() {
                return Ok(first);
            }
            let committer = committer(&config, &d, &secrets, &record, &store, &runtime)?;
            Ok(assemble(&config, &record, committer, store.clone())?.0)
        }
    };
    let tables = Tables {
        default: config.table.name.clone(),
        sort_order: Vec::new(),
        records: Records::from([(RecordOf::Route(0), record.clone().into())]),
        open: Box::new(open),
    };
    Ok(FileDestination::new(
        "iceberg",
        "d",
        FileConfig::new(d, config.file_interval, config.in_flight),
        Writes::Tables(tables),
        runtime.clone(),
        account,
    ))
}

/// Under `each`, a row of `record` brings a key no column holds: a committer of the table adds its
/// column, or with `evolve schema` off refuses the row and commits nothing.
fn key_arrives(
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    secrets: &HeldSecrets,
    record: &DataType,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
    fake: &Mutex<Fake>,
) -> Result<&'static str, String> {
    let DataType::Struct(fields, true) = record else {
        return Err("a new key needs an open record".into());
    };
    let mut committer =
        committer(config, d, secrets, record, store, runtime).map_err(|e| format!("reopening: {e:?}"))?;
    let schemas = |fake: &Mutex<Fake>| fake.lock().table.as_ref().map(|t| t.schemas.clone());
    let before = schemas(fake);
    let mut widened = fields.clone();
    widened.push(("zz_new_key".into(), DataType::Variant));
    let added = |fake: &Mutex<Fake>| {
        (fake.lock().table.as_ref())
            .and_then(|t| t.schema().cloned())
            .is_some_and(|s| s.fields.iter().any(|f| f.name == "zz_new_key"))
    };
    match (committer.widen(config, record, &DataType::Struct(widened, true))).map_err(String::from) {
        Ok(_) if config.changes.evolve_schema && added(fake) => Ok("new key added"),
        Err(why) if !config.changes.evolve_schema && why.contains("has no columns for: zz_new_key.") => {
            match schemas(fake) == before {
                true => Ok("new key refused"),
                false => Err(format!("refusing a new key ({why}) changed the table's schemas")),
            }
        }
        Ok(_) => Err("a new key added no column, or one with evolve schema off".into()),
        Err(why) => Err(format!("a new key was refused: {why}")),
    }
}

/// A table that another writer partitions by `id` while the destination writes it unpartitioned: once the destination
/// reads the new spec, the files it writes after go by it, and every row is recorded once.
fn spec_changes(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let mut dest = writer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let (mut taken, mut resent) = (BTreeMap::new(), false);
    for batch in 1..=3u64 {
        if batch == 2 {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("no table was made")?;
            let id = table
                .schema()
                .and_then(|s| s.fields.iter().find(|f| f.name == "id"))
                .ok_or("the table has no id")?
                .id;
            table.partition_specs.push(PartitionSpec {
                spec_id: 1,
                fields: vec![PartitionField {
                    name: "id".into(),
                    transform: Transform::Identity,
                    source_id: id,
                    source_ids: None,
                    field_id: 1000,
                }],
            });
            table.default_spec_id = 1;
            table.last_partition_id = 1000;
        }
        let rows: Vec<_> = (0..1 + rng.below(8))
            .map(|i| {
                let id = batch as i64 * 100 + i as i64;
                let mut row = BTreeMap::from([("id".to_string(), Val::Long(id))]);
                for (leaf, kind) in w.leaves.iter().skip(1) {
                    row.insert(leaf.clone(), value(rng, kind));
                }
                taken.insert(id, ());
                Some(row)
            })
            .collect();
        let (refused, again) = drive_one(&mut dest, w.record, w.leaves, batch, &rows)?;
        if !refused.is_empty() {
            return Err(format!("batch {batch}: rows {refused:?} were refused"));
        }
        resent |= again;
    }
    drop(dest);
    let ids = live_ids(&fake, &store, w.runtime, w.leaves)?;
    let landed: BTreeMap<i64, ()> = ids.iter().map(|(id, _)| (*id, ())).collect();
    if ids.len() != taken.len() || landed != taken {
        return Err(format!("after the spec changed, the table holds rows {ids:?}"));
    }
    if !resent || !ids.iter().any(|(_, path)| path.contains("/id=")) {
        return Err(format!("no batch was written again by the new spec: {ids:?}"));
    }
    reached.push("spec changed by another writer".into());
    Ok(())
}

/// Sends batch `batch`, up to 20 rows of random values, and adds their ids to `taken`.
fn send_rows(
    dest: &mut FileDestination,
    rng: &mut Rng,
    w: &Writing,
    batch: u64,
    taken: &mut Vec<i64>,
) -> Result<(), String> {
    let rows: Vec<_> = (0..1 + rng.below(20))
        .map(|i| {
            let id = batch as i64 * 100 + i as i64;
            let mut row = BTreeMap::from([("id".to_string(), Val::Long(id))]);
            for (leaf, kind) in w.leaves.iter().skip(1) {
                row.insert(leaf.clone(), value(rng, kind));
            }
            taken.push(id);
            Some(row)
        })
        .collect();
    let (refused, resent) = drive_one(dest, w.record, w.leaves, batch, &rows)?;
    if !refused.is_empty() || resent {
        return Err(format!(
            "batch {batch}: rows {refused:?} were refused, or it was sent again"
        ));
    }
    Ok(())
}

/// Opens a table four times and writes to it after each. At each opening, a table without a comment takes its
/// rows' comment, and a column without one takes the description from the pipeline's schemas. Between openings another
/// writer sets or clears the comment of a column, and that of the table. An opening before the last may meet a fault,
/// and its rows are written with or without the comments.
fn comments_given(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let mut config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let schemas = describing_some(rng, w.record);
    config.comment = rng.chance(2).then(|| "Rows of one kind".to_string());
    let table_comment = || {
        let fake = fake.lock();
        let properties = &fake.table.as_ref().expect("the table is made").properties;
        properties.get("comment").cloned().unwrap_or_default()
    };
    let comments = || -> Result<BTreeMap<String, String>, String> {
        let metadata = serde_json::to_value(&fake.lock().table).map_err(|e| e.to_string())?;
        let mut found = BTreeMap::new();
        let current = (metadata["schemas"].as_array().into_iter().flatten())
            .find(|s| s["schema-id"] == metadata["current-schema-id"])
            .ok_or("the table has no current schema")?;
        docs(current, "", &mut found);
        Ok(found)
    };
    let mut taken = Vec::new();
    let mut cleared = false;
    for opening in 1..=4u64 {
        config.changes.evolve_schema = opening == 1 || opening == 4 || !rng.chance(4);
        let mut committer =
            committer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
        let (had, table_had) = (comments()?, table_comment());
        if opening < 4 && rng.chance(2) {
            let faults = [
                Fault::Lost,
                Fault::Late,
                Fault::Dropped,
                Fault::Refused,
                Fault::Denied,
                Fault::Down,
            ];
            fake.lock().faults.push(*rng.pick(&faults));
        }
        let said = crate::logs::said(|| committer.describe(&schemas));
        // A fault that no change met.
        fake.lock().faults.clear();
        let (has, table_has) = (comments()?, table_comment());
        if !config.changes.evolve_schema {
            if has != had || table_has != table_had {
                return Err("columns got comments with evolve schema off".into());
            }
            reached.push("comments with evolve schema off".into());
        } else if said.iter().any(|(_, _, name, _)| name == "comments_not_added") {
            if has != had || table_has != table_had {
                return Err(format!("the comments were refused, and are {table_has:?} and {has:?}"));
            }
            reached.push("comments not given".into());
        } else {
            as_described(&schemas, &had, &has).map_err(|e| format!("opening {opening}: {e}"))?;
            table_as_described(config.comment.as_deref(), &table_had, &table_has)?;
            if table_has != table_had {
                reached.push("table comment given".into());
            } else if table_has == "another writer's" && config.comment.is_some() {
                reached.push("table comment kept".into());
            }
            if has != had {
                reached.push("comments given".into());
                if std::mem::take(&mut cleared) {
                    reached.push("comments given again".into());
                }
            }
            if has.values().any(|comment| comment == "another writer's") {
                reached.push("comments kept".into());
            }
        }
        let mut dest = writer_with(committer, &config, w.d, w.secrets, w.record, &store, w.runtime)
            .map_err(|e| format!("{e:?}"))?;
        send_rows(&mut dest, rng, w, opening, &mut taken)?;
        drop(dest);
        let mut fake = fake.lock();
        let table = fake.table.as_mut().ok_or("no table was made")?;
        let theirs = *rng.pick(&["another writer's", ""]);
        table.properties.insert("comment".into(), theirs.into());
        // As an engine changes a comment: in a schema like the current one, which it adds where the table does not have
        // it.
        let mut schema = table.schema().ok_or("the table has no current schema")?.clone();
        let field = rng.index(schema.fields.len()).ok_or("the table has no columns")?;
        let doc = rng.chance(2).then(|| "another writer's".to_string());
        cleared |= doc.is_none() && schema.fields[field].doc.is_some();
        schema.fields[field].doc = doc;
        match table.schemas.iter().find(|s| s.fields == schema.fields) {
            Some(had) => table.current_schema_id = had.schema_id,
            None => {
                schema.schema_id = table.next_schema_id();
                table.current_schema_id = schema.schema_id;
                table.schemas.push(schema);
            }
        }
    }
    let ids: Vec<i64> = (live_ids(&fake, &store, w.runtime, w.leaves)?.into_iter())
        .map(|(id, _)| id)
        .collect();
    if ids != taken {
        return Err(format!("beside the comments, the table holds rows {ids:?}"));
    }
    Ok(())
}

/// Adds to `out` the doc of each field that `of`, a struct or a list's element as a table's metadata spells it, has at
/// any depth, by its path; empty for a field without one.
fn docs(of: &serde_json::Value, path: &str, out: &mut BTreeMap<String, String>) {
    if of["type"] == "list" {
        docs(&of["element"], path, out);
    }
    for field in of["fields"].as_array().into_iter().flatten() {
        let path = crate::io::parquet::at(path, field["name"].as_str().expect("a field has a name"));
        docs(&field["type"], &path, out);
        out.insert(path, field["doc"].as_str().unwrap_or_default().to_string());
    }
}

/// Another writer gives the table a sort order between batches, twice. No batch is written again: the files after the
/// commit that read the new order are in it, and every row is in the table once. After a compaction, every file is in
/// the table's last order, and after another they are one. After six more batches and with a smaller target file size,
/// one merge writes several files, whose rows are in order from one to the next.
fn order_changes(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let mut dest = writer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let mut taken = Vec::new();
    for batch in 1..=6u64 {
        if matches!(batch, 2 | 4) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("no table was made")?;
            declare_order(rng, table, batch as i32, w.leaves, reached)?;
        }
        send_rows(&mut dest, rng, w, batch, &mut taken)?;
    }
    drop(dest);
    let mut committer =
        committer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
    for compactions in 0..=2 {
        if compactions > 0 {
            super::tests::compaction(&mut committer, Maintenance::Daily)?;
        }
        let ids: Vec<i64> = (live_ids(&fake, &store, w.runtime, w.leaves)?.into_iter())
            .map(|(id, _)| id)
            .collect();
        if ids != taken {
            return Err(format!("after the sort order changed, the table holds rows {ids:?}"));
        }
        let table = fake.lock().table.clone().ok_or("no table was made")?;
        let objects = objects_in(&store, w.runtime, &committer.fit.location.at(""))?;
        let bytes: BTreeMap<String, Vec<u8>> = objects.iter().cloned().collect();
        let metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
        let read = read_back::read(&metadata, objects)?;
        for file in &read.files {
            let rows = file_rows(bytes[&file.path].clone(), w.leaves)?;
            in_its_order(&read.metadata, file, &rows, w.leaves, reached)?;
        }
        let last = sorted_by(&table);
        let of_last = read.files.iter().filter(|f| f.sort_order_id == last).count();
        match (last, compactions) {
            // The batch whose commit read the new order was written before it, and the two after are in it.
            (Some(_), 0) if of_last < 2 => {
                return Err(format!("{of_last} files are of the table's sort order {last:?}"));
            }
            (Some(_), 1) if of_last != read.files.len() => {
                return Err(format!("compaction sorted {of_last} of {} files", read.files.len()));
            }
            (Some(_), 1) => reached.push("unsorted files sorted".into()),
            (Some(_), 2) if read.files.len() != 1 => {
                return Err(format!("compaction left {} sorted files", read.files.len()));
            }
            (Some(_), 2) => reached.push("sorted files merged".into()),
            _ => {}
        }
    }
    let table = fake.lock().table.clone().ok_or("no table was made")?;
    if sorted_by(&table).is_some() {
        let w = Writing { config: &config, ..*w };
        merged_into_several(rng, &w, &fake, &store, &mut taken, reached)?;
        curves(&w, &fake, &store, taken, reached)?;
    }
    reached.push("sort order changed by another writer".into());
    Ok(())
}

/// Two workers write files to a table that has a file from two days ago of a worker that has stopped since. Each then
/// compacts in turn. It merges its own files, and the caretaker, the lower id of the two, also merges the old file.
/// Neither touches the other's.
fn workers_compact_apart(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let w = Writing { config: &config, ..*w };
    let first = rng.below(1000);
    let id = |worker: usize| WriterId::of_worker(&format!("w-{}", first + worker), &TableKey::default());
    let open = |worker: usize| {
        let mut committer =
            committer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
        committer.writer = id(worker);
        Ok::<_, String>(committer)
    };
    let mut taken = Vec::new();
    for batch in 0..4 {
        let mut dest = writer_with(open(batch % 2)?, &config, w.d, w.secrets, w.record, &store, w.runtime)
            .map_err(|e| format!("{e:?}"))?;
        send_rows(&mut dest, rng, &w, batch as u64 + 1, &mut taken)?;
    }
    // The stopped worker's file has the rows of one of the others, so the table has those twice.
    let mut stopped = open(2)?;
    let source = super::tests::live_files(&stopped)[0].file_path.clone();
    let key = Path::from(stopped.fit.location.key_of(&source)?.as_ref());
    let bytes = (w.runtime)
        .block_on(async { store.get(&key).await?.bytes().await })
        .map_err(|e| format!("{source}: {e}"))?;
    let rows = file_rows(bytes.to_vec(), w.leaves)?;
    let partition = Partition {
        table: None,
        part: 0,
        path: Vec::new(),
        values: Vec::new(),
    };
    let path = stopped.file_path(
        &partition,
        &file_id_at(SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60)),
    );
    let old = stopped.fit.location.at(&path);
    let file = DataFile {
        path: path.clone(),
        partition,
        size_bytes: bytes.len() as u64,
        record_count: rows.len() as u64,
        metadata: None,
        sketches: Vec::new(),
        sort_order: None,
    };
    (w.runtime)
        .block_on(store.put(&Path::from(path), bytes.into()))
        .map_err(|e| e.to_string())?;
    stopped.commit(&[file]).map_err(|e| format!("{e:?}"))?;
    for row in &rows {
        let Some(Val::Long(id)) = row.get("id") else {
            return Err(format!("a row of {source} has no id"));
        };
        taken.push(*id);
    }
    taken.sort();
    let files = |committer: &IcebergCommitter| -> BTreeSet<String> {
        let live = super::tests::live_files(committer);
        live.into_iter().map(|file| file.file_path).collect()
    };
    let mut before = files(&stopped);
    for worker in [0, 1] {
        let mut committer = open(worker)?;
        super::tests::compaction(&mut committer, Maintenance::Daily)?;
        let after = files(&committer);
        let is_caretaker = id(worker) == id(0).min(id(1));
        let (its, others): (BTreeSet<String>, _) = before
            .into_iter()
            .partition(|path| named_by(&id(worker), path) || (is_caretaker && *path == old));
        let made: Vec<&String> = after.difference(&others).collect();
        if !others.is_subset(&after) || made.len() != 1 || !named_by(&id(worker), made[0]) || its.contains(made[0]) {
            return Err(format!(
                "a worker that compacts {its:?} and leaves {others:?} left the table {after:?}"
            ));
        }
        reached.push("another worker's files left to it".into());
        if is_caretaker {
            reached.push("a stopped worker's old file compacted".into());
        }
        before = after;
    }
    let ids: Vec<i64> = (live_ids(&fake, &store, w.runtime, w.leaves)?.into_iter())
        .map(|(id, _)| id)
        .collect();
    if ids != taken {
        return Err(format!(
            "after two workers compacted, the table holds rows {ids:?}, not {taken:?}"
        ));
    }
    Ok(())
}

/// Adds six files to the one sorted file, of rows `taken`, that the table in `fake` has, and compacts them once the
/// target file size is just enough for each of them to be small.
fn merged_into_several(
    rng: &mut Rng,
    w: &Writing,
    fake: &Arc<Mutex<Fake>>,
    store: &Arc<InMemory>,
    taken: &mut Vec<i64>,
    reached: &mut Vec<String>,
) -> Result<(), String> {
    let mut dest = writer(w.config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
    for batch in 7..=12 {
        send_rows(&mut dest, rng, w, batch, taken)?;
    }
    drop(dest);
    let mut committer =
        committer(w.config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let live = |committer: &IcebergCommitter| {
        let table = fake.lock().table.clone().ok_or("no table was made")?;
        let objects = objects_in(store, w.runtime, &committer.fit.location.at(""))?;
        let bytes: BTreeMap<String, Vec<u8>> = objects.iter().cloned().collect();
        let metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
        Ok::<_, String>((read_back::read(&metadata, objects)?, bytes))
    };
    let (before, bytes) = live(&committer)?;
    let largest = before.files.iter().map(|f| bytes[&f.path].len()).max().unwrap_or(0);
    {
        let mut fake = fake.lock();
        let table = fake.table.as_mut().ok_or("no table was made")?;
        let target = (largest * 4 / 3 + 8).to_string();
        (table.properties).insert("write.target-file-size-bytes".to_string(), target);
    }
    super::tests::compaction(&mut committer, Maintenance::Daily)?;
    let (after, bytes) = live(&committer)?;
    let mut rows = Vec::new();
    for file in &after.files {
        rows.extend(file_rows(bytes[&file.path].clone(), w.leaves)?);
    }
    let mut ids: Vec<i64> = (live_ids(fake, store, w.runtime, w.leaves)?.into_iter())
        .map(|(id, _)| id)
        .collect();
    ids.sort();
    if ids != *taken {
        return Err(format!(
            "after a merge into several files, the table holds rows {ids:?}"
        ));
    }
    if let [first, _, ..] = &after.files[..] {
        in_its_order(&after.metadata, first, &rows, w.leaves, reached).map_err(|why| {
            format!(
                "the rows of {} merged files, one after another: {why}",
                after.files.len()
            )
        })?;
        reached.push("sorted files merged into several".into());
    }
    Ok(())
}

/// Another writer gives the table in `fake` ranges twice, when its sort order has several columns. The files written
/// next name them, and once compacted, so does every file. Each has its rows on the curve and names no sort order. A
/// second compaction leaves one file, with every row of `taken`.
fn curves(
    w: &Writing,
    fake: &Arc<Mutex<Fake>>,
    store: &Arc<InMemory>,
    mut taken: Vec<i64>,
    reached: &mut Vec<String>,
) -> Result<(), String> {
    use crate::io::compact;
    use crate::io::sort::{Sorter, curve};
    // A generator of its own, so this step does not change what a seed draws elsewhere.
    let rng = &mut Rng::seeded(taken.len() as u64);
    let open = || committer(w.config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"));
    let root = open()?.fit.location.at("");
    let live = || {
        let table = fake.lock().table.clone().ok_or("no table was made")?;
        let objects = objects_in(store, w.runtime, &root)?;
        let bytes: BTreeMap<String, Vec<u8>> = objects.iter().cloned().collect();
        let metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
        let files = read_back::read(&metadata, objects)?.files.into_iter();
        Ok::<_, String>(
            files
                .map(|file| (file.sort_order_id, batch_of(&bytes[&file.path]), file.path))
                .collect::<Vec<_>>(),
        )
    };
    for round in 0..2 {
        let order = open()?.fit.order.clone();
        if order.keys.len() < 2 {
            return Ok(());
        }
        let ranges = curve::tests::property_for(&order, &live()?[0].1);
        let order = order.clone().on_curve(Some(&ranges), &order.name);
        {
            let mut fake = fake.lock();
            let properties = &mut fake.table.as_mut().ok_or("no table was made")?.properties;
            properties.remove("write.target-file-size-bytes");
            properties.insert(curve::PROPERTY.to_string(), ranges);
        }
        let mut dest = writer(w.config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
        for batch in 0..2 {
            send_rows(&mut dest, rng, w, 13 + 2 * round + batch, &mut taken)?;
        }
        drop(dest);
        let mut committer = open()?;
        for compactions in 0..=2 {
            if compactions > 0 {
                super::tests::compaction(&mut committer, Maintenance::Daily)?;
            }
            let files = live()?;
            let mut on_curve = 0;
            for (mark, rows, path) in &files {
                if compact::file_order(&order, path, || false) != compact::FileOrder::Table {
                    continue;
                }
                on_curve += 1;
                let mut sorted = Vec::new();
                Sorter::new(&order, &rows.schema())?.sort(std::slice::from_ref(rows), |batch| sorted.push(batch))?;
                let sorted =
                    arrow_select::concat::concat_batches(&rows.schema(), &sorted).map_err(|e| e.to_string())?;
                if sorted != *rows || mark.is_some() {
                    return Err(format!(
                        "{path}, of sort order {mark:?}, does not hold its rows on the curve it names"
                    ));
                }
            }
            let expected = [2, files.len(), 1][compactions];
            if on_curve != expected || (compactions == 2 && files.len() != 1) {
                return Err(format!(
                    "after {compactions} compactions, {on_curve} of {} files are on the curve",
                    files.len()
                ));
            }
        }
        let mut ids: Vec<i64> = (live_ids(fake, store, w.runtime, w.leaves)?.into_iter())
            .map(|(id, _)| id)
            .collect();
        ids.sort();
        if ids != taken {
            return Err(format!("on a curve, the table holds rows {ids:?}"));
        }
        reached.push("files on a curve merged".into());
    }
    reached.push("ranges changed by another writer".into());
    Ok(())
}

/// The rows of a data file.
fn batch_of(bytes: &[u8]) -> arrow_array::RecordBatch {
    let reader = ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::copy_from_slice(bytes)).unwrap();
    let schema = reader.schema().clone();
    let batches: Vec<arrow_array::RecordBatch> = reader.build().unwrap().map(|batch| batch.unwrap()).collect();
    arrow_select::concat::concat_batches(&schema, &batches).unwrap()
}

/// Another writer deletes rows from an unpartitioned table by a deletion vector, a position delete file or an equality
/// delete, as the seed picks. Once compaction rewrites the table's files, the table holds every row that was not
/// deleted, once.
fn deletes_compacted(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    use super::compact::tests::{commit_deletes, deletion_vector, equality_delete, position_delete};
    use crate::io::iceberg::manifest::FileContent;
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    // The other writer opens the table first, which creates the table. It can then be set to format version 3 before
    // any row is written.
    let mut other = committer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let how = rng.below(3);
    // A deletion vector needs format version 3.
    if how == 0 {
        let mut fake = fake.lock();
        let table = fake.table.as_mut().ok_or("no table was made")?;
        table.format_version = 3;
        table.next_row_id = Some(0);
    }
    let mut dest = writer(&config, w.d, w.secrets, w.record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let mut taken = Vec::new();
    // A file for each batch, so compaction has small files to rewrite.
    for batch in 1..=3u64 {
        let rows: Vec<_> = (0..1 + rng.below(8))
            .map(|i| {
                let id = batch as i64 * 100 + i as i64;
                let mut row = BTreeMap::from([("id".to_string(), Val::Long(id))]);
                for (leaf, kind) in w.leaves.iter().skip(1) {
                    row.insert(leaf.clone(), value(rng, kind));
                }
                taken.push(id);
                Some(row)
            })
            .collect();
        let (refused, _) = drive_one(&mut dest, w.record, w.leaves, batch, &rows)?;
        if !refused.is_empty() {
            return Err(format!("batch {batch}: rows {refused:?} were refused"));
        }
    }
    drop(dest);
    other.reload().map_err(|e| e.to_string())?;
    // The ids of each live data file's rows, by position.
    let data_ids = |other: &IcebergCommitter| -> Result<Vec<(String, Vec<i64>)>, String> {
        let live = super::tests::live_files(other);
        let mut files = Vec::new();
        for entry in live.iter().filter(|e| e.content == FileContent::Data) {
            let key = other.fit.location.key_of(&entry.file_path)?;
            let bytes = (w.runtime)
                .block_on(async { store.get(&key).await?.bytes().await })
                .map_err(|e| format!("{}: {e}", entry.file_path))?;
            let ids = (file_rows(bytes.to_vec(), w.leaves)?.iter())
                .map(|row| match row.get("id") {
                    Some(Val::Long(id)) => Ok(*id),
                    _ => Err(format!("a row of {} has no id", entry.file_path)),
                })
                .collect::<Result<Vec<i64>, String>>()?;
            files.push((entry.file_path.clone(), ids));
        }
        Ok(files)
    };
    let files = data_ids(&other)?;
    let (path, ids) = rng.pick(&files);
    let mut positions: Vec<usize> = (0..ids.len()).filter(|_| rng.chance(2)).collect();
    if positions.is_empty() {
        positions.push(rng.below(ids.len()));
    }
    let deleted: Vec<i64> = positions.iter().map(|&p| ids[p]).collect();
    let (how, delete) = match how {
        0 => {
            let positions: Vec<u64> = positions.iter().map(|&p| p as u64).collect();
            (
                "a deletion vector",
                deletion_vector(&other, Vec::new(), path, &positions),
            )
        }
        1 => {
            let named: Vec<(&str, i64)> = positions.iter().map(|&p| (path.as_str(), p as i64)).collect();
            ("a position delete file", position_delete(&other, Vec::new(), &named))
        }
        _ => ("an equality delete", equality_delete(&other, Vec::new(), &deleted)),
    };
    commit_deletes(&mut other, &store, vec![delete]);

    // An equality delete does not say how many rows of a file it deletes, so only small files are rewritten after one.
    let full_size = how != "an equality delete" && rng.chance(2);
    if full_size {
        let mut fake = fake.lock();
        let table = fake.table.as_mut().ok_or("no table was made")?;
        (table.properties).insert("write.target-file-size-bytes".to_string(), "1".to_string());
    }
    let rewritten = super::tests::compaction(&mut other, Maintenance::Daily)?;
    if rewritten == 0 {
        return Err(format!("no files were compacted after {how}"));
    }
    let left = data_ids(&other)?;
    let untouched = files
        .iter()
        .filter(|(path, _)| left.iter().any(|(left, _)| left == path))
        .count();
    if full_size {
        if untouched != files.len() - 1 {
            return Err(format!(
                "{untouched} of {} full-size files are left after {how} of one's rows",
                files.len()
            ));
        }
        reached.push("a full-size file compacted for its deleted rows".into());
    }
    let mut kept: Vec<i64> = left.into_iter().flat_map(|(_, ids)| ids).collect();
    kept.sort();
    let mut expected: Vec<i64> = taken.into_iter().filter(|id| !deleted.contains(id)).collect();
    expected.sort();
    if kept != expected {
        return Err(format!(
            "after {how} of rows {deleted:?} and compaction, the table holds rows {kept:?}"
        ));
    }
    reached.push(format!("compacted after {how}"));
    Ok(())
}

/// smeltr writes two files of variants, each shredded if the table asks for it at the time, by the keys of its first
/// rows, as many as the table sets. Compaction makes them one, shredded if the table asks by then, and the table holds
/// each variant as it was taken.
fn shredded_compacted(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, store) = (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new()));
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        other_keys: OtherKeys::default(),
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let columns = [("doc", "variant")];
    let (record, leaves) = (record_of(&columns, false), leaves(&columns));
    let open = || committer(&config, w.d, w.secrets, &record, &store, w.runtime).map_err(|e| format!("{e:?}"));
    open()?;
    // In a third of the seeds, one key is in each sampled row and another in each row after them. In another third,
    // each row is an array.
    let (kind, sampled) = (rng.below(3), 1 + rng.below(4) as i64);
    let ask = |key: &str, value: String| {
        let mut fake = fake.lock();
        let table = fake.table.as_mut().expect("the table is made");
        table.properties.insert(format!("write.parquet.{key}"), value);
    };
    ask("variant-inference-buffer-size", sampled.to_string());
    {
        let mut fake = fake.lock();
        let table = fake.table.as_mut().ok_or("no table was made")?;
        table.format_version = 3;
        table.next_row_id = Some(0);
        // iceberg-rust cannot read a table that has bounds for a variant column
        // (https://github.com/apache/iceberg-rust/issues/3705).
        let counts = ("write.metadata.metrics.default".to_string(), "counts".to_string());
        table.properties.extend([counts]);
        let doc = table.schemas[0].fields.iter_mut().find(|f| f.name == "doc");
        doc.ok_or("the table has no doc")?.field_type = Type::Primitive(Primitive::Other("variant".into()));
    }
    // For each file, the types of the typed columns that hold `doc`. `asked` says whether the table asked for that file
    // to be shredded.
    let shapes = |asked: &[bool]| -> Result<Vec<Arrow>, String> {
        let reads = open()?;
        let shapes = (super::tests::live_files(&reads).iter())
            .map(|entry| {
                let key = reads.fit.location.key_of(&entry.file_path)?;
                let file = (w.runtime)
                    .block_on(async { store.get(&key).await?.bytes().await })
                    .map_err(|e| format!("{}: {e}", entry.file_path))?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
                let Arrow::Struct(parts) = reader.schema().field_with_name("doc").unwrap().data_type().clone() else {
                    return Err("doc is no variant group".to_string());
                };
                Ok(parts.find("typed_value").map(|(_, typed)| typed.data_type().clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let typed: Vec<_> = shapes.iter().flatten().cloned().collect();
        let shredded = asked.iter().filter(|&&shred| shred).count();
        let keyed = |ty: &Arrow| format!("{ty}").contains("\"sampled\"") && !format!("{ty}").contains("\"later\"");
        if shapes.len() != asked.len()
            || typed.len() > shredded
            || kind == 0 && (typed.len() != shredded || !typed.iter().all(keyed))
        {
            return Err(format!(
                "by {sampled} rows, shredded {asked:?}, the files hold {shapes:?}"
            ));
        }
        Ok(typed)
    };

    let asked = [rng.chance(2), rng.chance(2)];
    let mut taken = BTreeMap::new();
    for (file, shred) in asked.iter().enumerate() {
        ask("shred-variants", shred.to_string());
        let rows: Vec<_> = (1..=1 + rng.below(12) as i64)
            .map(|row| {
                let doc = match kind {
                    0 => {
                        let key = if row <= sampled { "sampled" } else { "later" };
                        let fields = [(key, Tag::I64(row)), ("value", variant_tag(rng, 2))];
                        encoded(&Tag::Object(fields.map(|(k, v)| (Cow::Borrowed(k), v)).into()))
                    }
                    1 => encoded(&Tag::Array(vec![Some(variant_tag(rng, 1))])),
                    _ if rng.chance(6) => Val::Null,
                    _ => value(rng, "variant"),
                };
                let id = file as i64 * 100 + row;
                let row = BTreeMap::from([("id".to_string(), Val::Long(id)), ("doc".to_string(), doc)]);
                taken.insert(id, row.clone());
                Some(row)
            })
            .collect();
        let mut dest = writer(&config, w.d, w.secrets, &record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
        let (refused, _) = drive_one(&mut dest, &record, &leaves, 1, &rows)?;
        if !refused.is_empty() {
            return Err(format!("rows {refused:?} were refused"));
        }
    }
    let written = shapes(&asked)?;

    let rewritten = super::tests::compaction(&mut open()?, Maintenance::Daily)?;
    if rewritten != 1 {
        return Err(format!(
            "{rewritten} groups were compacted, of files shredded as {written:?}"
        ));
    }
    shapes(&asked[1..])?;
    check_table(&fake, &store, w.runtime, &leaves, &[], &taken, reached)
        .map(drop)
        .map_err(|e| format!("after compaction of files shredded as {written:?}: {e}"))?;
    if kind == 0 {
        let how = if asked[1] { "shredded" } else { "written whole" };
        reached.push(format!("variants {how} as asked"));
    }
    reached.extend(written.iter().map(|shape| {
        let shape = match shape {
            Arrow::Struct(_) => "an object",
            Arrow::List(_) => "an array",
            _ => "a scalar",
        };
        format!("compacted variants shredded as {shape}")
    }));
    Ok(())
}

/// Ages the table's files as the seed draws, plants files that are not the table's (under a sibling of its data path,
/// in a table whose name starts with this one's, and at its root), then runs the day's maintenance. The table's files
/// may be compacted, and the table's snapshots expired, first. Afterwards:
/// - every snapshot the table keeps reads back: each of its files is in the bucket and holds the rows its manifest
///   counts;
/// - the planted files are still there;
/// - each unreferenced file under the table's data and metadata paths is deleted once it is older than `ORPHAN_AGE`,
///   and kept while it is younger.
fn orphans_removed(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let (fake, aged) = (
        Arc::new(Mutex::new(Fake::default())),
        Arc::new(crate::io::delta::fake_store::FakeStore::default()),
    );
    let config = IcebergDestinationConfig {
        table: IcebergTable {
            catalog: serve(fake.clone()),
            ..w.config.table.clone()
        },
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..w.config.clone()
    };
    let store = &aged.inner;
    let mut other = committer(&config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let own_paths = rng.chance(2);
    if own_paths {
        let mut fake = fake.lock();
        let paths = paths_beside(fake.location());
        fake.table.as_mut().ok_or("no table was made")?.properties.extend(paths);
        drop(fake);
        other = committer(&config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
    }
    let expiring = rng.chance(2);
    if expiring {
        let mut fake = fake.lock();
        fake.backdate_ms = 2 * 60 * 60 * 1000;
        let table = fake.table.as_mut().ok_or("no table was made")?;
        let mut set = |key: &str, value: &str| table.properties.insert(key.into(), value.into());
        set("history.expire.max-snapshot-age-ms", "1");
        set("history.expire.min-snapshots-to-keep", "2");
    }
    let mut dest = writer(&config, w.d, w.secrets, w.record, store, w.runtime).map_err(|e| format!("{e:?}"))?;
    let mut taken = Vec::new();
    for batch in 1..=2 + rng.below(3) as u64 {
        let rows: Vec<_> = (0..1 + rng.below(6))
            .map(|i| {
                let id = batch as i64 * 100 + i as i64;
                let mut row = BTreeMap::from([("id".to_string(), Val::Long(id))]);
                for (leaf, kind) in w.leaves.iter().skip(1) {
                    row.insert(leaf.clone(), value(rng, kind));
                }
                taken.push(id);
                Some(row)
            })
            .collect();
        let (refused, _) = drive_one(&mut dest, w.record, w.leaves, batch, &rows)?;
        if !refused.is_empty() {
            return Err(format!("batch {batch}: rows {refused:?} were refused"));
        }
    }
    drop(dest);
    other.reload().map_err(|e| e.to_string())?;
    other.fit.objects.store = aged.clone();
    // After compaction, only older snapshots reference the files it replaced.
    if rng.chance(2) {
        super::tests::compaction(&mut other, Maintenance::Daily)?;
    }

    let fit = &other.fit;
    let root = fit.location.key("");
    // Files that are not the table's, aged past `ORPHAN_AGE`. The sweep deletes none.
    let others = [
        format!("{}2/x.parquet", fit.data.key("")),
        format!("{root}2/data/x.parquet"),
        format!("{root}/x.txt"),
    ];
    // Files no snapshot references, under the table's data and metadata paths. The sweep deletes an old one and keeps
    // a young one.
    let unreached = [
        (fit.data.key("orphan.parquet"), 4),
        (fit.meta.key("00009-orphan.metadata.json"), 30),
        (fit.meta.key("snap-orphan.avro"), 3),
        (fit.data.key("young.parquet"), 2),
        (fit.meta.key("00010-young.metadata.json"), 0),
    ];
    let put = |key: &str| {
        let path = Path::from(key);
        w.runtime
            .block_on(store.put(&path, vec![0u8].into()))
            .map(drop)
            .map_err(|e| format!("{key}: {e}"))
    };
    for key in others.iter().chain(unreached.iter().map(|(k, _)| k)) {
        put(key)?;
    }
    let listed: Vec<String> = (w.runtime.block_on(store.list(None).try_collect::<Vec<_>>()))
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|m| m.location.to_string())
        .collect();
    {
        let mut ages = aged.aged.lock();
        // The table's own files, each aged 0 to 9 days as the seed draws, so some are younger and some older than
        // `ORPHAN_AGE`.
        for key in &listed {
            ages.insert(key.clone(), rng.below(10) as u64);
        }
        for key in &others {
            ages.insert(key.clone(), 30);
        }
        for (key, days) in &unreached {
            ages.insert(key.clone(), *days);
        }
    }
    let ages = aged.aged.lock().clone();
    let kept_old = (listed.iter()).any(|key| !unreached.iter().any(|(k, _)| k == key) && ages[key] >= 3);

    other
        .maintainer()
        .maintain(Maintenance::Daily, &crate::memory_bank::ample());

    let after: Vec<String> = (w.runtime.block_on(store.list(None).try_collect::<Vec<_>>()))
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|m| m.location.to_string())
        .collect();
    for key in &others {
        if !after.contains(key) {
            return Err(format!(
                "orphan removal deleted {key}, which is outside the table's paths"
            ));
        }
    }
    for (key, days) in &unreached {
        match (after.contains(key), *days >= 3) {
            (true, true) => return Err(format!("{key}, {days} days old and reached by nothing, was kept")),
            (false, false) => return Err(format!("{key}, {days} days old, was deleted before its time")),
            _ => (),
        }
    }
    // Every snapshot the table keeps reads back with all its files.
    let table = fake.lock().table.clone().ok_or("no table was made")?;
    let location = Location::parse(fake.lock().location())?;
    let objects = objects_in(store, w.runtime, &location.at(""))?;
    let bytes: BTreeMap<String, Vec<u8>> = objects.iter().cloned().collect();
    for snapshot in &table.snapshots {
        let mut metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
        metadata["current-snapshot-id"] = serde_json::json!(snapshot.snapshot_id);
        metadata["refs"] = serde_json::json!({"main": {"snapshot-id": snapshot.snapshot_id, "type": "branch"}});
        let read = read_back::read(&metadata, objects.clone())
            .map_err(|e| format!("snapshot {} no longer reads: {e}", snapshot.snapshot_id))?;
        for file in &read.files {
            let held = (bytes.get(&file.path)).ok_or(format!(
                "{} of snapshot {} was deleted",
                file.path, snapshot.snapshot_id
            ))?;
            let rows = file_rows(held.clone(), w.leaves)?;
            if rows.len() as u64 != file.record_count {
                return Err(format!(
                    "{} holds {} rows, not {}",
                    file.path,
                    rows.len(),
                    file.record_count
                ));
            }
        }
    }
    let mut ids: Vec<i64> = live_ids(&fake, store, w.runtime, w.leaves)?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ids.sort();
    taken.sort();
    if ids != taken {
        return Err(format!(
            "after orphan removal the table holds rows {ids:?}, not {taken:?}"
        ));
    }
    reached.push("orphans removed".into());
    if own_paths {
        reached.push("orphans removed under the table's own paths".into());
    }
    if kept_old {
        reached.push("old file the table reaches kept".into());
    }
    if expiring && table.snapshots.len() < usize::try_from(table.last_sequence_number).map_err(|e| e.to_string())? {
        reached.push("orphans removed after expiry".into());
    }
    Ok(())
}

/// Sends one batch of `rows` and waits until it is delivered, sending it again after a failure, as egress does.
/// Returns the rows refused, and whether the batch was sent again.
fn drive_one(
    dest: &mut FileDestination,
    record: &DataType,
    leaves: &[(String, &str)],
    batch: u64,
    rows: &[Option<BTreeMap<String, Val>>],
) -> Result<(Vec<usize>, bool), String> {
    let rows = delivered(record, leaves, rows);
    let deadline = Instant::now() + Duration::from_secs(60);
    for again in [false, true] {
        let mut refused: Vec<usize> = crate::fake::hand_over(dest, batch, &rows)
            .map_err(|e| format!("batch {batch} not delivered: {e:?}"))?
            .iter()
            .map(|r| r.doc)
            .collect();
        loop {
            match dest.poll_completions() {
                Ok(done) => {
                    if let Some(c) = done.iter().find(|c| c.batch == batch) {
                        refused.extend(c.rejections.iter().map(|r| r.doc));
                        return Ok((refused, again));
                    }
                }
                Err(_) if !again => break,
                Err(e) => return Err(format!("batch {batch} sent again did not land: {e:?}")),
            }
            if Instant::now() > deadline {
                return Err(format!("batch {batch} never landed"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    Err(format!("batch {batch} never landed"))
}

/// Every object in `store`, by its URI under `root`.
fn objects_in(
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
    root: &str,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let objects = runtime.block_on(async {
        let mut objects = Vec::new();
        for meta in store.list(None).try_collect::<Vec<_>>().await? {
            let bytes = store.get(&meta.location).await?.bytes().await?;
            objects.push((format!("{root}{}", meta.location), bytes.to_vec()));
        }
        Ok::<_, object_store::Error>(objects)
    });
    objects.map_err(|e| e.to_string())
}

/// Each row the table's live files hold: its id, and the file's path.
fn live_ids(
    fake: &Arc<Mutex<Fake>>,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
    leaves: &[(String, &str)],
) -> Result<Vec<(i64, String)>, String> {
    let (table, location) = {
        let fake = fake.lock();
        (
            fake.table.clone().ok_or("no table was made")?,
            fake.location().to_string(),
        )
    };
    let root = Location::parse(&location)?.at("");
    let objects = objects_in(store, runtime, &root)?;
    let bytes: BTreeMap<String, Vec<u8>> = objects.iter().cloned().collect();
    let metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
    let mut ids = Vec::new();
    for file in read_back::read(&metadata, objects)?.files {
        let held = bytes
            .get(&file.path)
            .ok_or(format!("{} is not in the store", file.path))?;
        for row in file_rows(held.clone(), leaves)? {
            let Some(Val::Long(id)) = row.get("id") else {
                return Err(format!("a row of {} has no id", file.path));
            };
            ids.push((*id, file.path.clone()));
        }
    }
    ids.sort();
    Ok(ids)
}

/// Each table a destination opened, by name: its catalog and its store.
type Opened = BTreeMap<String, (Arc<Mutex<Fake>>, Arc<InMemory>)>;

/// What a run writes: the destination, the secrets it signs in with, and the record and its leaves.
struct Writing<'a> {
    config: &'a IcebergDestinationConfig,
    d: &'a DestinationConfig,
    secrets: &'a HeldSecrets,
    record: &'a DataType,
    leaves: &'a [(String, &'a str)],
    runtime: &'a Arc<tokio::runtime::Runtime>,
}

/// The properties that keep a table's data files and its metadata in two folders beside its `location`.
fn paths_beside(location: &str) -> [(String, String); 2] {
    ["data", "metadata"].map(|kind| (format!("write.{kind}.path"), format!("{location}-files/{kind}")))
}

/// A table that another engine set properties on, and what a writer then committed to it.
struct Asked {
    fake: Arc<Mutex<Fake>>,
    store: Arc<InMemory>,
    committer: IcebergCommitter,
}

impl Asked {
    /// Makes a table of an id and `columns` at `location`, partitioned by `partition_by`, sets `properties` on it, and
    /// writes each of `batches` as a commit of its own, dated two hours back. `Err` when the table does not then hold
    /// each row once.
    fn written(
        w: &Writing,
        columns: &[(&str, &'static str)],
        partition_by: &[&str],
        location: &str,
        properties: &[(&str, String)],
        batches: &[Vec<Option<BTreeMap<String, Val>>>],
    ) -> Result<Asked, String> {
        let mut fake = Fake::default();
        fake.location = location.to_string();
        fake.backdate_ms = 2 * 60 * 60 * 1000;
        let fake = Arc::new(Mutex::new(fake));
        let store = Arc::new(InMemory::new());
        let config = IcebergDestinationConfig {
            table: IcebergTable {
                catalog: serve(fake.clone()),
                ..w.config.table.clone()
            },
            other_keys: OtherKeys::default(),
            changes: TableChanges::ALL,
            partition_by: partition_by.iter().map(|term| term.to_string()).collect(),
            sort_order: Vec::new(),
            // Past any size a table asks for here, so only its properties end a file.
            max_object_bytes: 64 << 20,
            file_interval: SHORT_INTERVAL,
            ..w.config.clone()
        };
        let (record, leaves) = (record_of(columns, false), leaves(columns));
        let open = || committer(&config, w.d, w.secrets, &record, &store, w.runtime).map_err(|e| format!("{e:?}"));
        open()?;
        (fake.lock().table.as_mut().ok_or("no table was made")?.properties)
            .extend(properties.iter().map(|(key, value)| (key.to_string(), value.clone())));
        let mut dest = writer(&config, w.d, w.secrets, &record, &store, w.runtime).map_err(|e| format!("{e:?}"))?;
        let mut sent = Vec::new();
        for (batch, rows) in (1..).zip(batches) {
            let (refused, _) = drive_one(&mut dest, &record, &leaves, batch, rows)?;
            if !refused.is_empty() {
                return Err(format!("batch {batch}: rows {refused:?} were refused"));
            }
            sent.extend(rows.iter().flatten().filter_map(|row| row.get("id").cloned()));
        }
        drop(dest);
        let held = live_ids(&fake, &store, w.runtime, &leaves)?;
        if !held.iter().map(|(id, _)| Val::Long(*id)).eq(sent) {
            return Err(format!("a table of {properties:?} does not hold each row once"));
        }
        let committer = open()?;
        Ok(Asked { fake, store, committer })
    }

    /// The table's data files and its metadata files, by URI.
    fn objects(&self, w: &Writing) -> Result<Vec<(String, Vec<u8>)>, String> {
        objects_in(&self.store, w.runtime, &self.committer.fit.location.at(""))
    }

    fn table(&self) -> Result<TableMetadata, String> {
        self.fake.lock().table.clone().ok_or("no table was made".into())
    }
}

/// Writes enough rows for the size properties to take effect, and holds the files to the properties the table sets:
/// - row groups and files end near their target sizes;
/// - pages, dictionaries and statistics are as `laid_out_as_asked` checks;
/// - a bloom filter is no larger than its false positive rate and distinct values call for, and no larger than its limit
///   in bytes;
/// - a higher compression level makes smaller files of the same rows.
fn files_as_asked(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    use ::parquet::file::metadata::ParquetMetaDataReader;
    let rows = vec![
        (1..=4000)
            .map(|id| {
                let words: Vec<String> = (0..12).map(|_| format!("word{}", rng.below(1000))).collect();
                Some(BTreeMap::from([
                    ("id".to_string(), Val::Long(id)),
                    ("msg".to_string(), Val::Str(words.join(" "))),
                ]))
            })
            .collect(),
    ];
    let location = *rng.pick(LOCATIONS);

    let (group_bytes, file_bytes) = (*rng.pick(&[4096, 8192]), *rng.pick(&[32768, 65536]));
    let columns = [("msg", "str")];
    let sized = Asked::written(
        w,
        &columns,
        &[],
        location,
        &[
            ("write.parquet.row-group-size-bytes", group_bytes.to_string()),
            ("write.target-file-size-bytes", file_bytes.to_string()),
        ],
        &rows,
    )?;
    let mut files = sized.objects(w)?;
    files.retain(|(uri, _)| uri.ends_with(".parquet"));
    if files.len() < 2 {
        return Err(format!(
            "the rows are in one file, and the table asks files of {file_bytes} bytes"
        ));
    }
    for (uri, bytes) in &files {
        // A file's footer is written after it reaches its target, so it adds to the size.
        if bytes.len() > 2 * file_bytes {
            return Err(format!(
                "{uri} is {} bytes, and the table asks {file_bytes}",
                bytes.len()
            ));
        }
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(&tokio_util::bytes::Bytes::copy_from_slice(bytes))
            .map_err(|e| format!("{uri}'s footer does not read: {e}"))?;
        for group in footer.row_groups() {
            if group.total_byte_size() > 2 * group_bytes {
                return Err(format!(
                    "{uri} has a row group of {} bytes, and the table asks {group_bytes}",
                    group.total_byte_size()
                ));
            }
        }
    }
    reached.push("table row group size".into());

    if rng.chance(3) {
        // One text in every row, which its dictionary holds once: compressed, a row group would hold far more rows.
        let text = "word ".repeat(12);
        let same = (1..=4000)
            .map(|id| {
                Some(BTreeMap::from([
                    ("id".to_string(), Val::Long(id)),
                    ("msg".to_string(), Val::Str(text.clone())),
                ]))
            })
            .collect();
        let properties = [
            ("write.parquet.row-group-size-bytes", group_bytes.to_string()),
            ("write.parquet.row-group-size-track-uncompressed", "true".to_string()),
        ];
        for (uri, bytes) in Asked::written(w, &columns, &[], location, &properties, &[same])?.objects(w)? {
            if !uri.ends_with(".parquet") {
                continue;
            }
            let footer = ParquetMetaDataReader::new()
                .parse_and_finish(&tokio_util::bytes::Bytes::from(bytes))
                .map_err(|e| format!("{uri}'s footer does not read: {e}"))?;
            // A row's id takes 8 bytes.
            let row_bytes = text.len() as i64 + 8;
            if let Some(group) = (footer.row_groups().iter()).find(|g| g.num_rows() * row_bytes > group_bytes) {
                return Err(format!(
                    "{uri} has a row group of {} rows, more than {group_bytes} bytes uncompressed",
                    group.num_rows()
                ));
            }
        }
        reached.push("table row group size uncompressed".into());
    }
    reached.push("table target file size".into());

    let version = *rng.pick(&["v1", "v2"]);
    let (key, limit, page) = match rng.chance(2) {
        true => (
            "write.parquet.page-size-bytes",
            *rng.pick(&["8192", "32768"]),
            "table page size",
        ),
        false => (
            "write.parquet.page-row-limit",
            *rng.pick(&["200", "500"]),
            "table page row limit",
        ),
    };
    let properties = [
        (key, limit),
        ("write.parquet.page-version", version),
        ("write.parquet.dict-size-bytes", "8192"),
        ("write.parquet.dict-encoding-enabled.column.msg", "false"),
        ("write.parquet.stats-enabled.column.id", "false"),
    ]
    .map(|(key, value)| (key, value.to_string()));
    let asked = Asked::written(w, &columns, &[], location, &properties, &rows)?;
    for (uri, bytes) in (asked.objects(w)?.iter()).filter(|(uri, _)| uri.ends_with(".parquet")) {
        laid_out_as_asked(bytes, &asked.table()?.properties).map_err(|e| format!("{uri}: {e}, of {properties:?}"))?;
    }
    reached.push(page.into());
    reached.push(format!("table page version {version}"));
    reached.push("table dictionary".into());
    reached.push("table statistics off".into());

    // A filter sized for 100 values is half as large at this rate as at Iceberg's default one.
    let (sizing, bloom) = if rng.chance(2) {
        let sizing = vec![
            ("write.parquet.bloom-filter-fpp.column.msg", "0.3".to_string()),
            ("write.parquet.bloom-filter-ndv.column.msg", "100".to_string()),
        ];
        (sizing, "table bloom filter fpp")
    } else {
        let max_bytes = rng.pick(&["64", "100", "1024"]).to_string();
        (
            vec![("write.parquet.bloom-filter-max-bytes", max_bytes)],
            "table bloom filter max bytes",
        )
    };
    let codec = *rng.pick(&["gzip", "zstd"]);
    let mut sizes = Vec::new();
    for level in ["1", "9"] {
        let mut properties = sizing.clone();
        properties.extend([
            ("write.parquet.bloom-filter-enabled.column.msg", "true".to_string()),
            (CODEC, codec.to_string()),
            (LEVEL, level.to_string()),
        ]);
        let asked = Asked::written(w, &columns, &[], location, &properties, &rows)?;
        let mut files = asked.objects(w)?;
        files.retain(|(uri, _)| uri.ends_with(".parquet"));
        for (uri, bytes) in &files {
            written_as_asked(bytes, &asked.table()?.properties).map_err(|e| format!("{uri}: {e}"))?;
        }
        sizes.push(files.iter().map(|(_, bytes)| bytes.len()).sum::<usize>());
    }
    if sizes[1] >= sizes[0] {
        return Err(format!("{codec} files at levels 1 and 9 are {sizes:?} bytes"));
    }
    reached.push(bloom.into());
    reached.push("table codec level".into());
    Ok(())
}

/// Commits several small batches to a table that keeps its files at paths of its own, then expires its snapshots, and
/// holds the table to its properties:
/// - every file is under its path, and a data file is behind a hash and under its partition as the table asks;
/// - manifests are merged once there are as many as the table asks, and no manifest is merged once each is past the
///   target size;
/// - the newest snapshots stay, as many as the table asks, though every one is past its age;
/// - a tag, and the snapshot it names, go once the tag is past its age, and stay when the table sets no age.
fn commits_as_asked(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let commits = 4 + rng.below(3);
    let batches: Vec<_> = (1..=commits as i64)
        .map(|id| vec![Some(BTreeMap::from([("id".to_string(), Val::Long(id))]))])
        .collect();
    let (min_count, kept) = (2 + rng.below(2), 2 + rng.below(2));
    let (merges, tag_expires) = (rng.chance(2), rng.chance(2));
    let location = *rng.pick(LOCATIONS);
    let paths = paths_beside(location);
    let mut properties: Vec<(&str, String)> = paths.iter().map(|(key, path)| (key.as_str(), path.clone())).collect();
    properties.extend([
        ("commit.manifest.min-count-to-merge", min_count.to_string()),
        ("history.expire.max-snapshot-age-ms", "1".to_string()),
        ("history.expire.min-snapshots-to-keep", kept.to_string()),
    ]);
    if !merges {
        properties.push(("commit.manifest.target-size-bytes", "1".to_string()));
    }
    let hashed = rng.chance(2);
    // Iceberg names the partition unless told not to.
    let named = *rng.pick(&[None, Some(true), Some(false)]);
    properties.push(("write.object-storage.enabled", hashed.to_string()));
    properties.extend(named.map(|named| ("write.object-storage.partitioned-paths", named.to_string())));
    let named = !hashed || named.unwrap_or(true);
    if tag_expires {
        properties.push(("history.expire.max-ref-age-ms", "1".to_string()));
    }
    let asked = Asked::written(w, &[], &["id"], location, &properties, &batches)?;

    let objects = asked.objects(w)?;
    let [data, metadata] = &paths;
    for (uri, _) in &objects {
        let (key, path) = if uri.ends_with(".parquet") { data } else { metadata };
        if !uri.starts_with(&format!("{path}/")) {
            return Err(format!("{uri} is written, and the table's {key} is {path}"));
        }
        if uri.ends_with(".parquet") {
            let mut name = &uri[path.len() + 1..];
            // Four folders of the hash's bits, the last of them a prefix of the file when no partition follows.
            for (bits, end) in [(4, '/'), (4, '/'), (4, '/'), (8, if named { '/' } else { '-' })] {
                let folder = name.split_once(end).filter(|_| hashed);
                name = match folder {
                    Some((hash, rest)) if hash.len() == bits && hash.bytes().all(|b| matches!(b, b'0' | b'1')) => rest,
                    None if !hashed => name,
                    _ => return Err(format!("{uri} is not behind a hash, and the table sets {properties:?}")),
                };
            }
            let partition = name.strip_prefix("id=").and_then(|name| name.split_once('/'));
            if partition.is_some() != named || partition.map_or(name, |(_, file)| file).contains('/') {
                return Err(format!("{uri} is not under its partition as {properties:?} ask"));
            }
        }
    }
    reached.push("table data and metadata paths".into());
    reached.push(match (hashed, named) {
        (false, _) => "table object storage off".into(),
        (true, true) => "table object storage with partitions".into(),
        (true, false) => "table object storage without partitions".into(),
    });

    let table = asked.table()?;
    let list = &table
        .current_snapshot()
        .ok_or("the table has no snapshot")?
        .manifest_list;
    let (_, bytes) = (objects.iter())
        .find(|(uri, _)| uri == list)
        .ok_or(format!("{list} is not in the bucket"))?;
    let manifests = manifest::read_manifest_list(bytes)?.len();
    // Each commit first merges the earlier manifests if there are enough of them, then adds its own.
    let want = (1..commits).fold(1, |held, _| if merges && held >= min_count { 2 } else { held + 1 });
    if manifests != want {
        return Err(format!(
            "{commits} commits left {manifests} manifests, not the {want} that {properties:?} make"
        ));
    }
    reached.push(match merges {
        true => "table manifests merged at its count".into(),
        false => "table manifests past its target size".into(),
    });

    let ids: Vec<i64> = table.snapshots.iter().map(|s| s.snapshot_id).collect();
    let tag = SnapshotRef {
        snapshot_id: ids[0],
        kind: "tag".into(),
        ..SnapshotRef::default()
    };
    (asked.fake.lock().table.as_mut().ok_or("no table was made")?.refs).insert("tagged".into(), tag);
    let mut maintainer = asked.committer.maintainer();
    let mut fit = maintainer.read()?;
    maintainer.expire(&mut fit)?;
    let left: Vec<i64> = asked.table()?.snapshots.iter().map(|s| s.snapshot_id).collect();
    let mut want = ids[ids.len() - kept..].to_vec();
    if !tag_expires {
        want.insert(0, ids[0]);
    }
    if left != want {
        return Err(format!(
            "expiry left snapshots {left:?} of {ids:?}, not the {want:?} that {properties:?} keep"
        ));
    }
    reached.push("table snapshots kept at its count".into());
    reached.push(match tag_expires {
        true => "table tag expired".into(),
        false => "table tag kept".into(),
    });
    Ok(())
}

/// Rows naming tables (`__destination.table`), the default among them: each table is opened as its first row comes,
/// through a catalog of its own, and holds exactly its rows; `gone`, which may not be created, refuses its rows; and a
/// table with no rows since a commit is closed, and opened again for the next.
fn tables_named(rng: &mut Rng, w: &Writing, reached: &mut Vec<String>) -> Result<(), String> {
    let Writing {
        config,
        d,
        secrets,
        record,
        leaves,
        runtime,
    } = *w;
    // New tables, unpartitioned: the run's own partitioning may be one only its earlier table could take.
    let config = IcebergDestinationConfig {
        file_interval: SHORT_INTERVAL,
        changes: TableChanges::ALL,
        partition_by: Vec::new(),
        sort_order: Vec::new(),
        ..config.clone()
    };
    let filterable: Vec<&String> = (leaves.iter())
        .filter(|(_, kind)| ["str", "i64", "f64", "datetime", "duration", "bytes"].contains(kind))
        .map(|(leaf, _)| leaf)
        .collect();
    // The sort order of a table opened for rows that name none.
    let default_order: Vec<String> = match rng.chance(3) {
        true => vec![rng.pick(&filterable).to_string()],
        false => Vec::new(),
    };
    // Whether every row asks for no sort order, so the destination's is not used.
    let refuses_default = !default_order.is_empty() && rng.chance(2);
    let opened: Arc<Mutex<Opened>> = Arc::default();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let open = {
        let (config, d, secrets, record, runtime) = (
            config.clone(),
            d.clone(),
            secrets.clone(),
            record.clone(),
            runtime.clone(),
        );
        let (opened, asked) = (opened.clone(), asked.clone());
        move |table: &str, _: &WrittenRecord, listed: &ListedColumns, comment: Option<String>| {
            asked.lock().push(table.to_string());
            let (fake, store) = (opened.lock().entry(table.to_string()))
                .or_insert_with(|| (Arc::new(Mutex::new(Fake::default())), Arc::new(InMemory::new())))
                .clone();
            let config = IcebergDestinationConfig {
                table: IcebergTable {
                    name: table.to_string(),
                    catalog: serve(fake),
                    ..config.table.clone()
                },
                changes: TableChanges {
                    auto_create: table != "gone",
                    ..config.changes
                },
                listed: listed.clone(),
                comment,
                ..config.clone()
            };
            let mut committer = committer(&config, &d, &secrets, &record, &store, &runtime)?;
            committer.describe(&[]);
            let (table, _) = assemble(&config, &record, committer, store)?;
            Ok(table)
        }
    };
    let tables = Tables {
        default: config.table.name.clone(),
        sort_order: default_order.clone(),
        records: Records::from([(RecordOf::Route(0), record.clone().into())]),
        open: Box::new(open),
    };
    let account = crate::memory_bank::MemoryBank::new(1 << 30).open(1 << 30);
    let dest = FileDestination::new(
        "iceberg",
        "d",
        FileConfig::new(d, config.file_interval, config.in_flight),
        Writes::Tables(tables),
        runtime.clone(),
        account,
    );
    // The rows each table must hold, by id.
    let mut taken: BTreeMap<String, BTreeMap<i64, BTreeMap<String, Val>>> = BTreeMap::new();
    // The bloom filters each table's rows name, and the first sort order.
    let mut filters: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut orders: BTreeMap<String, Vec<String>> = BTreeMap::new();
    // The comment each table has: the first description not blank among the rows it is opened for.
    let mut comments: BTreeMap<String, String> = BTreeMap::new();
    // The tables whose rows name one only after the table holds files.
    let mut late: BTreeSet<String> = BTreeSet::new();
    let mut next_id = 1i64;
    // The third batch names `two` again after a batch that did not, which closed it. The first names each table.
    let plans: [&[Option<&str>]; 3] = [
        &[None, Some(&config.table.name), Some("two"), Some("three"), Some("gone")],
        &[None, Some("three")],
        &[Some("two")],
    ];
    for (batch, names) in (1u64..).zip(plans) {
        let mut rows = Vec::new();
        let mut named = Vec::new();
        let mut refused = Vec::new();
        for i in 0..names.len() + rng.below(12) {
            let name = names.get(i).copied().unwrap_or_else(|| *rng.pick(names));
            let mut row = BTreeMap::from([("id".to_string(), Val::Long(next_id))]);
            for (leaf, kind) in leaves.iter().skip(1) {
                row.insert(leaf.clone(), value(rng, kind));
            }
            if name == Some("gone") {
                refused.push(i);
            } else {
                let table = taken.entry(name.unwrap_or(&config.table.name).to_string()).or_default();
                table.insert(next_id, row.clone());
            }
            next_id += 1;
            named.push(name.map(str::to_string));
            rows.push(Some(row));
        }
        let mut rows = delivered(record, leaves, &rows);
        for (row, name) in rows.iter_mut().zip(named) {
            if refuses_default || rng.chance(3) {
                let table = name.clone().unwrap_or_else(|| config.table.name.clone());
                let held = filters.entry(table.clone()).or_default();
                // A file written before a filter was added lacks it, so only the batch each table opens for adds any.
                let mut named: Vec<String> = held.iter().cloned().collect();
                if batch == 1 {
                    named = (0..rng.below(4)).map(|_| rng.pick(&filterable).to_string()).collect();
                    held.extend(named.iter().cloned());
                }
                // Repeats aside: a column twice in an order sorts nothing more.
                let mut sort_order: Vec<String> = match refuses_default {
                    true => Vec::new(),
                    false => (0..rng.below(3)).map(|_| rng.pick(&filterable).to_string()).collect(),
                };
                sort_order.dedup();
                if !sort_order.is_empty() {
                    if batch > 1 && !orders.contains_key(&table) {
                        late.insert(table.clone());
                    }
                    let first = orders.entry(table).or_insert_with(|| sort_order.clone());
                    if *first != sort_order {
                        reached.push("second sort order named".into());
                    }
                }
                row.listed = Some(Arc::new(ListedColumns {
                    bloom_filters: named,
                    sort_order: (refuses_default || !sort_order.is_empty()).then_some(sort_order),
                }));
            }
            if rng.chance(3) {
                row.table_description = Some(rng.pick(&["", "Rows of one kind", "Rows of another"]).to_string());
            }
            row.placement = name;
        }
        // The first batch opens every table, so one whose rows named no order in it has the destination's.
        for table in taken.keys().filter(|_| !default_order.is_empty() && !refuses_default) {
            orders.entry(table.clone()).or_insert_with(|| {
                reached.push("sort order of the destination".into());
                default_order.clone()
            });
        }
        let opened_before = asked.lock().len();
        let now =
            crate::fake::hand_over(&dest, batch, &rows).map_err(|e| format!("batch {batch} not delivered: {e:?}"))?;
        // A table takes its comment from the batch that opens it. Any batch can open one, because a commit closes a table
        // that had no rows since the last commit.
        for row in &rows {
            let table = row.placement.as_ref().unwrap_or(&config.table.name);
            let described = row.table_description.as_ref().filter(|text| !text.is_empty());
            if let Some(described) = described
                && asked.lock()[opened_before..].contains(table)
            {
                comments.entry(table.clone()).or_insert_with(|| described.clone());
            }
        }
        let got: Vec<usize> = now.iter().map(|r| r.doc).collect();
        if got != refused {
            return Err(format!("batch {batch}: refused rows {got:?}, not {refused:?}"));
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match dest.poll_completions() {
                Ok(done) if done.iter().any(|c| c.batch == batch) => break,
                Ok(_) => {}
                Err(e) => return Err(format!("not landed: {e:?}")),
            }
            if Instant::now() > deadline {
                return Err(format!("batch {batch} never landed"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    drop(dest);
    let asked = asked.lock().clone();
    if asked.iter().filter(|t| *t == "two").count() < 2 {
        return Err(format!(
            "`two`, closed after a batch without it, was not opened again: {asked:?}"
        ));
    }
    if asked.iter().filter(|t| **t == config.table.name).count() != 1 {
        return Err(format!("a row naming the default table opened it again: {asked:?}"));
    }
    for (table, rows) in &taken {
        let (fake, store) = opened
            .lock()
            .get(table)
            .cloned()
            .ok_or(format!("{table} was not opened"))?;
        let mut marks = check_table(&fake, &store, runtime, leaves, &[], rows, reached)
            .map_err(|e| format!("table {table}: {e}"))?;
        let table_now = fake.lock().table.clone().expect("created above");
        if let Some(order) = orders.remove(table) {
            let named = super::super::sort::ascending(&order, table_now.schema().expect("a schema"))?;
            if !super::super::sort::is_default(&table_now, &named) {
                return Err(format!(
                    "table {table} is not sorted by {order:?}, the first order it was asked for"
                ));
            }
            // The files from before an open table was given its order stay, and are marked as in none.
            if late.contains(table) {
                marks.retain(Option::is_some);
                reached.push("sort order named on an open table".into());
            }
            if marks.is_empty() || marks.iter().any(|mark| *mark != sorted_by(&table_now)) {
                return Err(format!(
                    "table {table} is sorted by {order:?}, and its files' marks are {marks:?}"
                ));
            }
            reached.push("sort order named".into());
        } else if super::super::sort::default_id(&table_now) != 0 {
            return Err(format!("table {table} is sorted, and nothing asked for an order"));
        } else if refuses_default {
            reached.push("destination's sort order refused by its rows".into());
        }
        let comment = table_now.properties.get("comment");
        if comment != comments.get(table) {
            return Err(format!(
                "table {table} has the comment {comment:?}, and its rows gave {:?}",
                comments.get(table)
            ));
        }
        if comment.is_some() {
            reached.push("table comment given by its rows".into());
        }
        let held: BTreeSet<String> = (table_now.properties.iter())
            .filter_map(|(key, on)| Some(key.strip_prefix(BLOOM_FILTER).filter(|_| on == "true")?.to_string()))
            .collect();
        let named = filters.remove(table).unwrap_or_default();
        if held != named {
            return Err(format!(
                "table {table} asks bloom filters on {held:?}, and its rows named {named:?}"
            ));
        }
        if !held.is_empty() {
            reached.push("bloom filters named".into());
        }
    }
    reached.extend(
        [
            "tables named",
            "table named as the default",
            "named table refused",
            "named table closed and opened again",
        ]
        .map(String::from),
    );
    Ok(())
}

fn stored(name: &str) -> SecretRef {
    SecretRef::LeaderStored {
        name: name.to_string(),
        version: 1,
    }
}

/// The field at `path` among `fields`, and its id.
fn field_at<'a>(fields: &'a [NestedField], path: &[&str]) -> Option<&'a NestedField> {
    let field = fields.iter().find(|f| f.name == path[0])?;
    match (&field.field_type, path.len()) {
        (_, 1) => Some(field),
        (Type::Struct(s), _) => field_at(&s.fields, &path[1..]),
        _ => None,
    }
}

/// Returns a string column's write default as a row holds it; null for any other column and for a string column with
/// no write default.
fn write_default(field: &NestedField) -> Val {
    match (&field.field_type, field.other.get("write-default")) {
        (Type::Primitive(Primitive::String), Some(serde_json::Value::String(d))) => Val::Str(d.clone()),
        _ => Val::Null,
    }
}

/// The value at `path` of `row` in a Parquet file's batch.
fn read_cell(columns: &StructArray, path: &str, kind: &str, mut row: usize) -> Result<Val, String> {
    let mut array: &dyn Array = columns;
    for name in path.split('.') {
        // A map of strings' value, by its key.
        if let Some(map) = array.as_map_opt() {
            let keys = map.keys().as_string::<i32>();
            let entries = map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize;
            match entries
                .clone()
                .find(|&e| keys.value(e) == name)
                .filter(|_| map.is_valid(row))
            {
                Some(e) => (array, row) = (map.values().as_ref(), e),
                None => return Ok(Val::Null),
            }
            continue;
        }
        let s = array.as_struct_opt().ok_or(format!("{path} is under no struct"))?;
        if s.is_null(row) {
            return Ok(Val::Null);
        }
        array = s
            .column_by_name(name)
            .ok_or(format!("the file has no column {path}"))?
            .as_ref();
    }
    if array.is_null(row) {
        return Ok(Val::Null);
    }
    Ok(match kind {
        "str" | "text" => Val::Str(array.as_string::<i32>().value(row).to_string()),
        "map" => {
            let map = array.as_map();
            let (keys, values) = (map.keys().as_string::<i32>(), map.values().as_string::<i32>());
            let entries = map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize;
            Val::Str(map_text(
                entries.map(|e| (keys.value(e).to_string(), values.value(e).to_string())),
            ))
        }
        // As `spec_text`, where the table holds a variant; else as a string.
        "variant" => match array.as_struct_opt() {
            Some(_) => {
                let whole =
                    crate::io::parquet_variant::whole(&array.slice(0, array.len())).map_err(|e| e.to_string())?;
                let v = whole.as_struct();
                let (metadata, value) = (v.column(0).as_binary::<i32>(), v.column(1).as_binary::<i32>());
                Val::Str(read_variant(metadata.value(row), value.value(row)))
            }
            None => Val::Str(array.as_string::<i32>().value(row).to_string()),
        },
        "i64" | "duration" => Val::Long(array.as_primitive::<Int64Type>().value(row)),
        "f64" => Val::Double(array.as_primitive::<Float64Type>().value(row).to_bits()),
        "datetime" | "timestamp" => Val::Micros(array.as_primitive::<TimestampMicrosecondType>().value(row)),
        "int" => Val::Long(array.as_primitive::<Int32Type>().value(row).into()),
        "float" => Val::Double(f64::from(array.as_primitive::<Float32Type>().value(row)).to_bits()),
        "date" => Val::Long(array.as_primitive::<Date32Type>().value(row).into()),
        "uuid" => Val::Str(uuid_text(array.as_fixed_size_binary().value(row))),
        _ => Val::Bool(array.as_boolean().value(row)),
    })
}

/// A file's rows, by id, read with `leaves`.
fn file_rows(bytes: Vec<u8>, leaves: &[(String, &str)]) -> Result<Vec<BTreeMap<String, Val>>, String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::from(bytes))
        .map_err(|e| format!("a data file does not read: {e}"))?
        .build()
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| format!("a data file does not read: {e}"))?;
        let columns = StructArray::from(batch);
        for row in 0..columns.len() {
            let mut values = BTreeMap::new();
            for (leaf, kind) in leaves {
                let v = match read_cell(&columns, leaf, kind, row) {
                    Ok(v) => v,
                    // A column added after the file was written reads as null.
                    Err(_) if leaf != "id" => Val::Null,
                    Err(e) => return Err(e),
                };
                values.insert(leaf.clone(), v);
            }
            rows.push(values);
        }
    }
    Ok(rows)
}

/// Returns `Err` when the entry `file`, as `iceberg` reads it, lacks the statistics the table's
/// `write.metadata.metrics.*` properties ask for each column of `leaves`: none for `none`; counts without bounds for
/// `counts`; and, for a string, a lower bound that is the least of `rows`, cut to the mode's length. The fuzzer sets a
/// default mode, a count of 0 or one column's mode, on tables of fewer than 100 columns, so the 100-column limit never
/// decides a mode here.
fn metrics_as_asked(
    file: &iceberg::spec::DataFile,
    rows: &[BTreeMap<String, Val>],
    leaves: &[(String, &str)],
    schema: &iceberg::spec::Schema,
    properties: &BTreeMap<String, String>,
) -> Result<(), String> {
    let property = |key: &str| {
        properties
            .get(&format!("write.metadata.metrics.{key}"))
            .map(String::as_str)
    };
    // A map's own id names no column of a file: its key's and its value's do.
    for (leaf, kind) in leaves.iter().filter(|(_, kind)| *kind != "map") {
        let Some(field) = schema.field_by_name(leaf) else {
            continue;
        };
        let mode = (property(&format!("column.{leaf}")).or(property("default"))).unwrap_or(
            match property("max-inferred-column-defaults") {
                Some("0") => "none",
                _ => "truncate(16)",
            },
        );
        let (sized, counted) = (
            file.column_sizes().contains_key(&field.id),
            file.value_counts().contains_key(&field.id),
        );
        let bounded = file.lower_bounds().contains_key(&field.id) || file.upper_bounds().contains_key(&field.id);
        let length = match mode {
            "none" if sized || counted || bounded => {
                return Err(format!("{leaf} has statistics, and its mode is none"));
            }
            "none" => continue,
            _ if !counted => return Err(format!("{leaf} has no counts, and its mode is {mode}")),
            _ if field.field_type.is_variant() => {
                let nulls = rows.iter().filter(|row| row.get(leaf) == Some(&Val::Null)).count();
                let want = (Some(&(rows.len() as u64)), Some(&(nulls as u64)));
                let got = (
                    file.value_counts().get(&field.id),
                    file.null_value_counts().get(&field.id),
                );
                // Iceberg's own writer gives a variant no size.
                if sized || bounded || got != want {
                    return Err(format!(
                        "{leaf} counts {got:?} values and nulls, not {want:?}, or has a size or bounds"
                    ));
                }
                continue;
            }
            _ if !sized => return Err(format!("{leaf} has no size, and its mode is {mode}")),
            "counts" if bounded => return Err(format!("{leaf} has bounds, and its mode is counts")),
            "counts" => continue,
            "full" => usize::MAX,
            truncate => (truncate.strip_prefix("truncate(").and_then(|t| t.strip_suffix(')')))
                .and_then(|n| n.parse().ok())
                .ok_or(format!("the fuzzer set no mode {truncate}"))?,
        };
        let least = (rows.iter())
            .filter_map(|row| match row.get(leaf) {
                Some(Val::Str(s)) => Some(s.as_str()),
                _ => None,
            })
            .min();
        let Some(least) = least.filter(|_| *kind == "str") else {
            continue;
        };
        let want: String = least.chars().take(length).collect();
        match file.lower_bounds().get(&field.id).map(|d| d.literal()) {
            Some(PrimitiveLiteral::String(lower)) if *lower == want => {}
            other => {
                return Err(format!(
                    "{leaf}'s lower bound is {other:?}, and its mode {mode} makes it {want:?}"
                ));
            }
        }
    }
    Ok(())
}

/// The table the fake holds, read back from it and from `store`, against the rows taken.
/// Err when the data file `bytes` is not written as the table's `write.*` properties ask: its codec, where this writer
/// has it, and a bloom filter on each column that asks for one, no larger than its sizing properties allow.
fn written_as_asked(bytes: &[u8], properties: &BTreeMap<String, String>) -> Result<(), String> {
    use ::parquet::basic::Compression as Codec;
    use ::parquet::bloom_filter::Sbbf;
    use ::parquet::file::metadata::ParquetMetaDataReader;
    let file = tokio_util::bytes::Bytes::copy_from_slice(bytes);
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .map_err(|e| format!("its footer does not read: {e}"))?;
    let codec = properties.get("write.parquet.compression-codec").map(String::as_str);
    for group in metadata.row_groups() {
        for column in group.columns() {
            let written = match column.compression() {
                Codec::UNCOMPRESSED => "uncompressed",
                Codec::GZIP(_) => "gzip",
                Codec::SNAPPY => "snappy",
                Codec::LZ4_RAW => "lz4",
                Codec::ZSTD(_) => "zstd",
                other => return Err(format!("{other:?} is no codec this writer writes")),
            };
            if codec.is_some_and(|c| c != "brotli" && c != written) {
                return Err(format!(
                    "{} is {written}, and the table asks {codec:?}",
                    column.column_path()
                ));
            }
            let path = column.column_path().string();
            let bloom = format!("write.parquet.bloom-filter-enabled.column.{path}");
            if properties.get(&bloom).is_some_and(|v| v == "true") && column.bloom_filter_offset().is_none() {
                return Err(format!("{path} has no bloom filter, and the table asks one"));
            }
            let filter = Sbbf::read_from_column_chunk(column, &file).map_err(|e| format!("{path}'s filter: {e}"))?;
            if let Some(filter) = filter {
                let property = |key: &str| properties.get(&format!("write.parquet.{key}"));
                let fpp = property(&format!("bloom-filter-fpp.column.{path}")).map_or(0.01, |v| v.parse().unwrap());
                let max_bytes: usize = property("bloom-filter-max-bytes").map_or(1 << 20, |v| v.parse().unwrap());
                let ndv_bytes = property(&format!("bloom-filter-ndv.column.{path}"))
                    .map(|v| Sbbf::new_with_ndv_fpp(v.parse().unwrap(), fpp).unwrap().num_blocks() * 32);
                // Parquet writes no filter under 32 bytes, so a smaller limit still allows 32.
                let most = ndv_bytes.unwrap_or(usize::MAX).min(max_bytes).max(32);
                let bytes = filter.num_blocks() * 32;
                if bytes > most {
                    return Err(format!(
                        "{path}'s filter is {bytes} bytes, and the table asks at most {most}"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Err when the data file `bytes` is not laid out as the table's `write.parquet.*` properties ask. It is as asked when:
/// - each data page is at most twice the size asked, plus a row, and holds at most twice the rows asked;
/// - each data page is of the version asked;
/// - each dictionary is at most twice the size asked;
/// - a column that turns off dictionaries or statistics has none.
fn laid_out_as_asked(bytes: &[u8], properties: &BTreeMap<String, String>) -> Result<(), String> {
    use ::parquet::column::page::Page;
    use ::parquet::file::reader::{FileReader, SerializedFileReader};
    let property = |key: &str| properties.get(&format!("write.parquet.{key}")).map(String::as_str);
    let most = |key: &str| property(key).map_or(usize::MAX, |v| 2 * v.parse::<usize>().unwrap());
    // A page just short of its size takes one more batch, which ends with the row that passes the size.
    let page_bytes = most("page-size-bytes").saturating_add(1024);
    let page_rows = most("page-row-limit");
    let dictionary_bytes = most("dict-size-bytes");
    let file =
        SerializedFileReader::new(tokio_util::bytes::Bytes::copy_from_slice(bytes)).map_err(|e| e.to_string())?;
    for group in 0..file.num_row_groups() {
        let group = file.get_row_group(group).map_err(|e| e.to_string())?;
        for (i, column) in group.metadata().columns().iter().enumerate() {
            let path = column.column_path().string();
            let off = |key: &str| property(&format!("{key}.column.{path}")) == Some("false");
            if off("stats-enabled") != column.statistics().is_none() {
                return Err(format!("{path}'s statistics are {:?}", column.statistics()));
            }
            for page in group.get_column_page_reader(i).map_err(|e| e.to_string())? {
                let page = page.map_err(|e| e.to_string())?;
                let (size, rows) = (page.buffer().len(), page.num_values() as usize);
                let version = match page {
                    Page::DictionaryPage { .. } if off("dict-encoding-enabled") => {
                        return Err(format!("{path} has a dictionary, and the table turns it off"));
                    }
                    Page::DictionaryPage { .. } if size > dictionary_bytes => {
                        return Err(format!(
                            "{path}'s dictionary is {size} bytes, past twice the size asked"
                        ));
                    }
                    Page::DictionaryPage { .. } => continue,
                    Page::DataPage { .. } => "v1",
                    Page::DataPageV2 { .. } => "v2",
                };
                if size > page_bytes || rows > page_rows || version != property("page-version").unwrap_or("v1") {
                    return Err(format!("{path} has a {version} page of {rows} rows and {size} bytes"));
                }
            }
        }
    }
    Ok(())
}

/// Err when the table's manifests were merged though its properties turn merging off. A merged manifest carries the
/// files of the manifests it replaced as existing, and none as deleted. A compaction that replaces some of a
/// manifest's files rewrites that manifest whether or not merging is on. It lists the replaced files as deleted and the
/// rest as existing.
fn merged_as_asked(
    table: &TableMetadata,
    objects: &[(String, Vec<u8>)],
    reached: &mut Vec<String>,
) -> Result<(), String> {
    let Some(snapshot) = table.current_snapshot() else {
        return Ok(());
    };
    let bytes = (objects.iter())
        .find(|(uri, _)| *uri == snapshot.manifest_list)
        .ok_or(format!("{} is not in the bucket", snapshot.manifest_list))?;
    let merged = manifest::read_manifest_list(&bytes.1)?
        .iter()
        .any(|m| m.existing_files_count.is_some_and(|n| n > 0) && m.deleted_files_count == Some(0));
    let off = table
        .properties
        .get("commit.manifest-merge.enabled")
        .is_some_and(|v| v == "false");
    match (merged, off) {
        (true, true) => Err("the table's manifests were merged, and its properties turn merging off".into()),
        (true, false) => {
            reached.push("manifests merged".into());
            Ok(())
        }
        (false, _) => Ok(()),
    }
}

/// Returns `Err` when a snapshot's summary counts its partitions one by one although there are more than the table's
/// limit, leaves them out although the limit allows them, or has partition counts that do not add up to its own.
fn summarized_as_asked(table: &TableMetadata, reached: &mut Vec<String>) -> Result<(), String> {
    let limit = table.properties.get("write.summary.partition-limit");
    let limit: usize = limit.map_or(Ok(0), |v| v.parse()).map_err(|e| format!("{e}"))?;
    for summary in table.snapshots.iter().map(|s| &s.summary) {
        let changed = summary.get("changed-partition-count").and_then(|n| n.parse().ok());
        let changed: usize = changed.ok_or(format!("{summary:?} does not count its partitions"))?;
        let included = summary.contains_key("partition-summaries-included");
        if included != (changed <= limit) {
            return Err(format!("{summary:?} is of a table whose partition limit is {limit}"));
        }
        let partitions: Vec<_> = (summary.iter())
            .filter_map(|(key, counts)| Some((key.strip_prefix("partitions.")?, counts)))
            .collect();
        if !included && limit > 0 {
            reached.push("table partition summaries over the limit".into());
        }
        // An unpartitioned table's one partition has no name to count under.
        if partitions.is_empty() && (!included || table.spec().is_some_and(|s| s.fields.is_empty())) {
            continue;
        }
        if !included || partitions.len() != changed {
            return Err(format!("{summary:?} counts {} partitions", partitions.len()));
        }
        let mut sums: BTreeMap<&str, i64> = BTreeMap::new();
        for (key, count) in partitions
            .iter()
            .flat_map(|(_, counts)| counts.split(','))
            .filter_map(|c| c.split_once('='))
        {
            *sums.entry(key).or_default() += count.parse::<i64>().map_err(|e| format!("{key}: {e}"))?;
        }
        for key in [
            "added-data-files",
            "added-records",
            "added-files-size",
            "deleted-data-files",
            "deleted-records",
            "removed-delete-files",
            "removed-files-size",
        ] {
            let whole = summary.get(key).map(|n| n.parse::<i64>().unwrap());
            if whole != sums.get(key).copied() {
                return Err(format!(
                    "{key} is {whole:?}, and its partitions' is {:?}",
                    sums.get(key)
                ));
            }
        }
        reached.push("table partition summaries".into());
    }
    Ok(())
}

/// Returns `Err` when a snapshot the table keeps has no manifest list, when a table that turns garbage collection off lost a
/// snapshot, or when fewer snapshots are kept than its retention asks.
fn expired_as_asked(
    table: &TableMetadata,
    objects: &[(String, Vec<u8>)],
    reached: &mut Vec<String>,
) -> Result<(), String> {
    for s in &table.snapshots {
        if !objects.iter().any(|(uri, _)| *uri == s.manifest_list) {
            return Err(format!(
                "snapshot {} is kept, and its manifest list is gone",
                s.snapshot_id
            ));
        }
    }
    // Each snapshot added took the next sequence number.
    let added = usize::try_from(table.last_sequence_number).map_err(|e| e.to_string())?;
    if table.snapshots.len() == added {
        return Ok(());
    }
    if table.properties.get("gc.enabled").is_some_and(|v| v == "false") {
        return Err(format!(
            "{} snapshots were expired, and the table turns garbage collection off",
            added - table.snapshots.len()
        ));
    }
    if table.snapshots.len() < 2 {
        return Err(format!(
            "{} snapshots are kept, and the table asks at least 2",
            table.snapshots.len()
        ));
    }
    reached.push("snapshots expired".into());
    Ok(())
}

/// Returns a name mapping of `columns` and of every column they hold, at any depth, each under its name.
fn mapping_of(columns: Vec<(i32, String, Type)>) -> serde_json::Value {
    (columns.into_iter())
        .map(|(id, name, ty)| serde_json::json!({"field-id": id, "names": [name], "fields": mapping_of(ty.held())}))
        .collect()
}

/// Returns `Err` naming a column of `columns`, or one they hold at any depth, that `mapping` does not map to its id by
/// its name, or whose name it maps to more than one id. `Ok` otherwise.
fn mapped<F: std::borrow::Borrow<iceberg::spec::MappedField>>(
    mapping: &[F],
    columns: Vec<(i32, String, Type)>,
) -> Result<(), String> {
    for (id, name, ty) in columns {
        let named: Vec<_> = (mapping.iter().map(F::borrow))
            .filter(|e| e.names().contains(&name))
            .collect();
        match named[..] {
            [entry] if entry.field_id() == Some(id) => mapped(entry.fields(), ty.held())?,
            _ => return Err(format!("the name mapping maps {name}, column {id}, as {named:?}")),
        }
    }
    Ok(())
}

/// Checks that the newest statistics count `rows` distinct values in `id`. Every row written has a different `id`, so
/// each commit added its rows' sketch to the counts before it.
fn counted_as_written(
    table: &TableMetadata,
    schema: &Schema,
    get: &impl Fn(&str) -> Result<Vec<u8>, String>,
    rows: usize,
    reached: &mut Vec<String>,
) -> Result<(), String> {
    let current = table.current_snapshot().map(|s| s.snapshot_id);
    let listed = statistics::listed(table, current);
    let Some(path) = listed.first().map(|entry| entry.path.as_str()) else {
        return Ok(());
    };
    let id = (schema.fields.iter())
        .find(|f| f.name == "id")
        .ok_or("the table has no id column")?
        .id;
    let blobs = puffin::read(&get(path)?).map_err(|e| format!("{path}: {e}"))?;
    let blob = (blobs.iter().find(|b| b.metadata.fields == [id])).ok_or(format!("{path}: no sketch of id"))?;
    let ndv: f64 = (blob.metadata.properties.get("ndv").and_then(|n| n.parse().ok()))
        .ok_or(format!("{path}: the sketch of id has no ndv"))?;
    // A sketch is exact up to its 4096 entries, and within a few percent past them.
    if (ndv - rows as f64).abs() > rows as f64 * 0.05 {
        return Err(format!(
            "the table's statistics count {ndv} distinct ids, and {rows} rows were written"
        ));
    }
    reached.push("distinct values counted".into());
    Ok(())
}

/// Whether the table's column at the dotted path `leaf` is of type `variant`.
fn holds_variant(schema: &Schema, leaf: &str) -> bool {
    let path: Vec<&str> = leaf.split('.').collect();
    field_at(&schema.fields, &path)
        .is_some_and(|f| matches!(&f.field_type, Type::Primitive(Primitive::Other(t)) if t == "variant"))
}

/// What `v` reads back as from a `variant` column when `native`, else from a column of its JSON text. A value with no
/// text, such as an empty object, reads as null from a column of JSON text.
fn variant_as_read(v: variant::Encoded, native: bool) -> Val {
    let mut doc = Vec::new();
    match native {
        true if matches!(variant::read(v), Value::Null) => Val::Null,
        true => Val::Str(spec_text(v)),
        false if json::write_variant(v, &mut doc) => Val::Str(json::as_string(&doc).into_owned()),
        false => Val::Null,
    }
}

fn check_table(
    fake: &Arc<Mutex<Fake>>,
    store: &Arc<InMemory>,
    runtime: &Arc<tokio::runtime::Runtime>,
    leaves: &[(String, &str)],
    lacked: &[(i32, Held)],
    taken: &BTreeMap<i64, BTreeMap<String, Val>>,
    reached: &mut Vec<String>,
) -> Result<Vec<Option<i32>>, String> {
    let (table, location) = {
        let fake = fake.lock();
        (
            fake.table.clone().ok_or("no table was made")?,
            fake.location().to_string(),
        )
    };
    let root = Location::parse(&location)?.at("");
    // smeltr's own schema, which says whether a column holds a variant.
    let schema = table.schema().ok_or("the table has no current schema")?;
    let objects = objects_in(store, runtime, &root)?;
    merged_as_asked(&table, &objects, reached)?;
    summarized_as_asked(&table, reached)?;
    expired_as_asked(&table, &objects, reached)?;
    // Compaction's snapshots replace files; every row they held is checked below, as any other.
    if (table.snapshots.iter()).any(|s| s.summary.get("operation").is_some_and(|o| o == "replace")) {
        reached.push("files compacted".into());
    }
    if let Some(mapping) = table.properties.get(NAME_MAPPING) {
        let mapping: iceberg::spec::NameMapping = mapping.parse().map_err(|e| format!("the name mapping: {e}"))?;
        mapped(mapping.fields(), schema.held())?;
        reached.push("name mapping".into());
    }
    let metadata = serde_json::to_value(&table).map_err(|e| e.to_string())?;
    let read = read_back::read(&metadata, objects)?;
    for gap in &read.gaps {
        reached.push(format!("iceberg gap {gap:?}"));
    }
    let theirs = read.metadata.current_schema();
    for (leaf, kind) in leaves {
        // A map's value is named by its key, which no schema names.
        let column = match *kind {
            "text" => leaf.rsplit_once('.').map_or(&**leaf, |(map, _)| map),
            _ => leaf,
        };
        if theirs.field_by_name(column).is_none() {
            return Err(format!("the table's schema has no column {leaf}"));
        }
    }
    let spec = read.metadata.default_partition_spec();
    let lineage = read.metadata.format_version() as u8 >= ROW_LINEAGE_VERSION;
    let get = |uri: &str| -> Result<Vec<u8>, String> {
        let key = uri.strip_prefix(&root).ok_or(format!("{uri} is outside the bucket"))?;
        let store = store.clone();
        let key = Path::parse(key).map_err(|e| format!("{uri}: {e}"))?;
        runtime
            .block_on(async move { store.get(&key).await?.bytes().await })
            .map(|b| b.to_vec())
            .map_err(|e| format!("{uri}: {e}"))
    };
    counted_as_written(&table, schema, &get, taken.len(), reached)?;
    let mut seen: BTreeMap<i64, usize> = BTreeMap::new();
    // Each live file's row ids, where the table tracks row lineage: [first, end).
    let mut row_ids: Vec<(i64, i64, String)> = Vec::new();
    // Two live files of one partition from one commit: the first rolled at its size.
    let mut written = std::collections::BTreeSet::new();
    for entry in &read.files {
        if !written.insert(format!("{:?} {:?}", entry.snapshot_id, entry.partition)) {
            reached.push("file rolled".into());
        }
        if lineage {
            let first = entry
                .first_row_id
                .ok_or(format!("{} has no first row id in a version 3 table", entry.path))?;
            row_ids.push((
                first,
                first + i64::try_from(entry.record_count).unwrap(),
                entry.path.clone(),
            ));
        }
        if !entry.path.starts_with(&format!("{location}/data/")) {
            return Err(format!("a data file is at {}", entry.path));
        }
        // Object keys are at most 1024 bytes.
        if entry.path.len() - root.len() > 1024 {
            return Err(format!("a data file's key is {} bytes long", entry.path.len()));
        }
        if entry.path.contains("/partition-") {
            reached.push("partition path shortened".into());
        }
        let bytes = get(&entry.path)?;
        written_as_asked(&bytes, &table.properties).map_err(|e| format!("{}: {e}", entry.path))?;
        holds_lacked(&bytes, lacked).map_err(|e| format!("{}: {e}", entry.path))?;
        let rows = file_rows(bytes, leaves)?;
        in_its_order(&read.metadata, entry, &rows, leaves, reached)?;
        if let Some(read) = &entry.entry {
            metrics_as_asked(read, &rows, leaves, theirs, &table.properties)
                .map_err(|e| format!("{}: {e}", entry.path))?;
        }
        if rows.len() as u64 != entry.record_count {
            return Err(format!(
                "{} holds {} rows, and its manifest says {}",
                entry.path,
                rows.len(),
                entry.record_count
            ));
        }
        for row in &rows {
            let Some(Val::Long(id)) = row.get("id") else {
                return Err(format!("a row of {} has no id", entry.path));
            };
            *seen.entry(*id).or_default() += 1;
            let Some(sent) = taken.get(id) else {
                return Err(format!("row {id} was never taken, and is in {}", entry.path));
            };
            for (leaf, _) in leaves {
                let mut want = sent.get(leaf).cloned().unwrap_or(Val::Null);
                if let Val::Variant(b) = &want {
                    let native = holds_variant(schema, leaf);
                    reached.push(format!(
                        "variant written as {}",
                        if native { "variant" } else { "text" }
                    ));
                    want = variant_as_read(variant::Encoded::check(b), native);
                }
                if row.get(leaf) != Some(&want) {
                    return Err(format!("row {id}'s {leaf} reads {:?}, not {want:?}", row.get(leaf)));
                }
            }
            for (i, field) in spec.fields().iter().enumerate() {
                let path = (theirs.name_by_field_id(field.source_id))
                    .ok_or(format!("partition field {} has no source", field.name))?;
                let source = match sent.get(path) {
                    Some(v) => v.clone(),
                    // Every leaf the record writes is sent, so a source missing from the row is a column the record
                    // does not write, and the expected value is its write default.
                    None => {
                        let path: Vec<&str> = path.split('.').collect();
                        let default = field_at(&schema.fields, &path).map_or(Val::Null, write_default);
                        if default != Val::Null {
                            reached.push("default partition on a valueless field".into());
                        }
                        default
                    }
                };
                let kind = leaves.iter().find(|(leaf, _)| leaf == path).map_or("", |(_, k)| *k);
                let (want, gap) = read_back::partition_value(&read.metadata, i, literal_as(&source, kind))?;
                if let Some(gap) = gap {
                    reached.push(format!("iceberg gap {gap:?}"));
                }
                if want.is_none() {
                    reached.push("partition null".into());
                }
                // A float's literal is ordered, so NaN equals itself.
                let got = entry.partition.get(i).cloned().flatten();
                if got != want {
                    return Err(format!(
                        "row {id} is in {}, whose {} is {got:?}, and its own is {want:?}",
                        entry.path, field.name
                    ));
                }
            }
        }
    }
    row_ids.sort();
    for pair in row_ids.windows(2) {
        if pair[0].1 > pair[1].0 {
            return Err(format!("{} and {} share row ids", pair[0].2, pair[1].2));
        }
    }
    if let Some((_, end, file)) = row_ids.last()
        && read.metadata.next_row_id() < u64::try_from(*end).unwrap()
    {
        return Err(format!(
            "{file} holds row ids up to {end}, past the table's next row id {}",
            read.metadata.next_row_id()
        ));
    }
    if !row_ids.is_empty() {
        reached.push("row ids assigned".into());
    }
    for id in taken.keys() {
        match seen.get(id) {
            Some(1) => {}
            n => return Err(format!("row {id} is in the table {} times", n.unwrap_or(&0))),
        }
    }
    Ok(read.files.iter().map(|f| f.sort_order_id).collect())
}

/// One seed's run: what it reached, or what went wrong.
fn run(seed: u64, reached: &mut Vec<String>) -> Result<(), String> {
    let mut rng = Rng::seeded(seed);
    // The stream that draws the kinds of column no data file holds, apart from the seed's other draws.
    let mut unknowns = Rng::seeded(seed.rotate_left(29));
    // A random stream of its own for a move added after the seeds were chosen, so the seeds still reach what they
    // reached before the move existed.
    let mut apart = Rng::seeded(seed.rotate_left(23));
    // The stream that draws an `unknown` column the record writes, apart from the seed's other draws.
    let mut typing = Rng::seeded(seed.rotate_left(31));
    // The stream that draws the table's sort orders, apart from the seed's other draws.
    let mut orders = Rng::seeded(seed.rotate_left(37));
    // The earlier table's column that the record writes and the table holds as `unknown`.
    let mut typed: Option<&str> = None;
    let mut columns: Vec<(&str, &str)> = Vec::new();
    let mut pool: Vec<(&str, &str)> = COLUMNS.to_vec();
    for _ in 0..1 + rng.below(5) {
        let at = rng.below(pool.len());
        columns.push(pool.remove(at));
    }
    for (_, kind) in &columns {
        reached.push(format!("type {kind}"));
    }
    // Drawn apart, so the seeds reach what they reached before the setting existed.
    let (open_record, other_keys) = other_keys(&mut Rng::seeded(!seed), reached);
    let record = record_of(&columns, open_record);
    let leaves = leaves(&columns);

    // Drawn apart too. Every cloud's table is written into the one store, whose keys name no bucket or container.
    let location = *Rng::seeded(seed.wrapping_add(LOCATIONS.len() as u64)).pick(LOCATIONS);
    reached.push(format!(
        "location {}",
        &location[..location.find(':').unwrap_or_default()]
    ));
    let mut table = Fake::default();
    table.location = location.to_string();
    let fake = Arc::new(Mutex::new(table));
    let url = serve(fake.clone());
    let store = Arc::new(InMemory::new());
    let runtime = objects::runtime().map_err(|e| e.message)?;

    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("token".to_string(), 1, "t0ken".to_string()),
        ("client-secret".to_string(), 1, "s3cr&t".to_string()),
    ]);
    // Credited once every call is seen to carry it.
    let (sign_in, signed_as, sign_in_reached) = match rng.below(4) {
        0 => (CatalogSignIn::Bearer(stored("token")), "Bearer t0ken", "sign-in bearer"),
        1 => {
            let at_url = rng.chance(2);
            (
                CatalogSignIn::ClientCredentials {
                    token_url: at_url.then(|| format!("{url}/v1/oauth/tokens")),
                    client_id: "app".into(),
                    client_secret: stored("client-secret"),
                    scope: rng.chance(2).then(|| "PRINCIPAL_ROLE:ALL".into()),
                },
                "Bearer fake-token",
                if at_url {
                    "sign-in client credentials at a token URL"
                } else {
                    "sign-in client credentials"
                },
            )
        }
        _ => (CatalogSignIn::None, "", "sign-in none"),
    };
    let scope = match &sign_in {
        CatalogSignIn::ClientCredentials { scope, .. } => scope.clone(),
        _ => None,
    };
    let warehouse = rng.chance(3).then(|| "wh".to_string());
    let namespace: Vec<String> = (0..1 + rng.below(3))
        .map(|_| rng.pick(&["logs", "a b", "ünï", "x/y", "%"]).to_string())
        .collect();
    if namespace.len() > 1 {
        reached.push("namespace nested".into());
    }
    let (compression, codec) = *rng.pick(&[
        (Compression::None, "none"),
        (Compression::Gzip(crate::io::settings::GzipLevel::Zlib(6)), "gzip"),
        (Compression::Snappy, "snappy"),
        (Compression::Lz4(0), "lz4"),
        (Compression::Zstd(1), "zstd"),
    ]);
    reached.push(format!("compression {codec}"));
    let compression = match compression.level() {
        Some(_) if codec != "lz4" && rng.chance(2) => {
            reached.push("compression level".into());
            // The parquet writer's levels.
            let level = 1 + rng.below(9) as u8;
            match compression {
                Compression::Gzip(_) => Compression::Gzip(crate::io::settings::GzipLevel::Zlib(level)),
                Compression::Zstd(_) => Compression::Zstd(level),
                other => other,
            }
        }
        _ => compression,
    };
    let in_flight = 1 + rng.below(4);
    reached.push(if in_flight == 1 {
        "inFlight 1".into()
    } else {
        "inFlight several".into()
    });
    // Every seventh seed writes wide rows to small files, so its files roll at their size. Chosen by the seed, not by a
    // draw, so the seeds' other draws stay as they were.
    let rolls = seed.is_multiple_of(7);
    let max_object_bytes = match *rng.pick(&[64 << 10, 100 << 10, 1 << 20, 64 << 20]) {
        _ if rolls => 64 << 10,
        drawn => drawn,
    };
    if max_object_bytes < 1 << 20 {
        reached.push("maxObjectBytes small".into());
    }

    let mut partition_by = Vec::new();
    let mut fits = true;
    let mut names = Vec::new();
    for _ in 0..rng.below(3) {
        let (term, ok) = term(&mut rng, &columns);
        // Two terms naming one partition field are refused at save.
        let (transform, path) = partition_term(&term).map_err(|e| format!("drew an unreadable term: {e}"))?;
        let name = partition_name(&transform, &path);
        if names.contains(&name) {
            continue;
        }
        names.push(name);
        fits &= ok;
        partition_by.push(term);
    }

    // A short interval commits while batches are still coming, so a table takes more than one commit. By the seed, not
    // a draw, so the seeds' other draws stay as they were.
    let file_interval = if seed.is_multiple_of(5) {
        reached.push("file interval short".into());
        SHORT_INTERVAL
    } else {
        Duration::from_secs(60)
    };
    let each = matches!(other_keys, OtherKeys::Each);
    let mut config = IcebergDestinationConfig {
        other_keys,
        table: IcebergTable {
            catalog: url.clone(),
            warehouse,
            sign_in,
            namespace,
            name: rng.pick(&["web", "t", "Web Logs", "ünï", "x+y"]).to_string(),
            storage: None,
        },
        partition_by: partition_by.clone(),
        sort_order: Vec::new(),
        // Picked by the seed's number rather than drawn, so it shifts no other draw.
        format_version: if seed.is_multiple_of(4) { 3 } else { 2 },
        compression,
        in_flight,
        max_object_bytes,
        file_interval,
        // By the seed, not a draw, so the seeds' other draws stay as they were. Off more often under `each`, so some
        // seed reaches a new key refused (`key_arrives`).
        changes: TableChanges {
            auto_create: seed % 7 != 3,
            evolve_schema: seed % 6 != 2 && !(each && seed.is_multiple_of(3)),
            // The seed turns it off for some tables that set a short retention below; such a table must keep every
            // snapshot.
            maintain_table: seed % 10 != 6,
            sorted_file_cluster_bytes: [None, Some(1), Some(1 << 20)][(seed % 3) as usize],
        },
        count_distinct_values: seed % 9 != 4,
        listed: Default::default(),
        comment: None,
    };
    let mut d = DestinationConfig {
        refused: Default::default(),
        id: crate::core::id::DestId::new(0),
        name: "d".into(),
        kind: crate::io::settings::DestinationKind::Iceberg(config.clone()),
        on_reject: crate::plan::config::Answer::Block,
        tls: None,
        stall_after: Duration::from_secs(5 + rng.below(6) as u64),
    };

    // An earlier writer's table: its record a part of this one's, maybe with a column of another type, and no
    // partitioning.
    let mut evolution_refused = None;
    // Whether the earlier table lacks a column of the record.
    let mut evolve_needed = false;
    // The leaves the earlier table holds narrower, and as what.
    let mut narrow: BTreeMap<String, &'static str> = BTreeMap::new();
    // The columns the earlier table holds required that the record writes.
    let mut required: Vec<String> = Vec::new();
    // The ids of the columns the earlier table has and the record lacks, and whether each has a write default.
    let mut lacked: Vec<(i32, Held)> = Vec::new();
    let mut version_3 = config.format_version == 3;
    if version_3 {
        reached.push("created at format version 3".into());
    }
    // Under `each` an earlier table is drawn more often: it may hold a column the record lacks, which a row's key
    // fills.
    let existing = rng.chance(3) || (each && rng.chance(2));
    // Whether each batch gets a commit of its own, so the table has the manifests a merge takes.
    let mut commit_each = false;
    // The table's last column id at the time a name mapping was set on it; `None` while it has none.
    let mut mapped_at = None;
    if existing {
        reached.push("existing table".into());
        let mut earlier: Vec<(&str, &str)> = columns.iter().copied().filter(|_| rng.chance(2)).collect();
        if let Some(first) = earlier.first_mut()
            && rng.chance(4)
            && !matches!(first.1, "null" | "variant")
        {
            first.1 = if first.1 == "str" { "i64" } else { "str" };
            evolution_refused = Some(first.0);
        }
        // A record field of type `null` adds no column to the table.
        let held = |name: &str| earlier.iter().any(|(n, _)| *n == name);
        evolve_needed = columns.iter().any(|(name, kind)| *kind != "null" && !held(name));
        if evolve_needed {
            reached.push("existing table evolved".into());
        }
        let earlier_config = IcebergDestinationConfig {
            partition_by: Vec::new(),
            sort_order: Vec::new(),
            changes: TableChanges::ALL,
            ..config.clone()
        };
        let mut catalog = client(&earlier_config, &d, &secrets);
        open(&mut catalog, "d", &earlier_config, &record_of(&earlier, open_record))
            .map_err(|e| format!("the earlier table: {e:?}"))?;
        // As an engine of format version 3 made it, or upgraded it, its row ids already counted up to somewhere.
        if rng.chance(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            table.format_version = 3;
            table.next_row_id = Some(rng.below(1000) as i64);
            version_3 = true;
            reached.push("format version 3".into());
        }
        // As another engine made it: some of its columns narrower than the record types them.
        if evolution_refused.is_none() && (earlier.iter().any(|(_, k)| *k == "datetime") || !rng.chance(4)) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let current = table.current_schema_id;
            let mut sources: Vec<(i32, &str)> = Vec::new();
            let schema = (table.schemas.iter_mut())
                .find(|s| s.schema_id == current)
                .ok_or("the earlier table has no current schema")?;
            for (name, kind) in &earlier {
                let Some(field) = schema.fields.iter_mut().find(|f| f.name == *name) else {
                    continue;
                };
                // Required, so that a row that leaves it null is refused. Drawn apart, so the seeds reach what they
                // reached before the move existed.
                let filled = matches!(
                    *kind,
                    "str" | "i64" | "datetime" | "bool" | "f64" | "duration" | "variant"
                );
                if filled && apart.chance(5) {
                    field.required = true;
                    required.push(name.to_string());
                    reached.push("required written".into());
                }
                let (field, leaf, to) = match *kind {
                    "i64" => (field, name.to_string(), (Primitive::Int, "int")),
                    "f64" => (field, name.to_string(), (Primitive::Float, "float")),
                    // By the seed, not a draw: so few seeds hold a time that a draw can miss either.
                    "datetime" if (seed / 2).is_multiple_of(2) => (field, name.to_string(), (Primitive::Date, "date")),
                    "datetime" => (field, name.to_string(), (Primitive::Timestamp, "timestamp")),
                    "str" if rng.chance(4) => (field, name.to_string(), (Primitive::Uuid, "uuid")),
                    // As a map of strings, which takes each field's or member's text.
                    "struct" | "variant" if rng.chance(3) => {
                        let (key, value) = (table.last_column_id + 1, table.last_column_id + 2);
                        table.last_column_id = value;
                        field.field_type = Type::Map(serde_json::json!({"type": "map", "key-id": key,
                            "key": "string", "value-id": value, "value-required": false, "value": "string"}));
                        match *kind {
                            "struct" => {
                                narrow.insert(format!("{name}.region"), "text");
                                narrow.insert(format!("{name}.zone"), "text");
                            }
                            _ => {
                                narrow.insert(name.to_string(), "map");
                            }
                        }
                        reached.push(format!("map of a {kind}"));
                        continue;
                    }
                    "struct" => {
                        let Type::Struct(s) = &mut field.field_type else {
                            return Err(format!("{name} is no struct in the earlier table"));
                        };
                        let zone = (s.fields.iter_mut())
                            .find(|f| f.name == "zone")
                            .ok_or(format!("{name} has no zone"))?;
                        reached.push("narrowed nested".into());
                        (zone, format!("{name}.zone"), (Primitive::Int, "int"))
                    }
                    _ => continue,
                };
                // A table seldom holds a time: one that does always narrows it.
                if *kind != "datetime" && rng.chance(5) {
                    continue;
                }
                field.field_type = Type::Primitive(to.0);
                reached.push(format!("narrowed {}", to.1));
                if !leaf.contains('.') {
                    sources.push((field.id, to.1));
                }
                narrow.insert(leaf, to.1);
            }
            // Partitioned by a column it holds narrower, as another engine may have made it.
            // A time where the table holds one, always, as so few seeds do; else by the seed, not a draw.
            let time = (sources.iter().copied()).find(|(_, to)| matches!(*to, "date" | "timestamp"));
            if time.is_some() || (!sources.is_empty() && !rng.chance(3)) {
                let (source_id, to) = time.unwrap_or(sources[(seed / 4) as usize % sources.len()]);
                let transforms: &[Transform] = match to {
                    "int" => &[Transform::Identity, Transform::Bucket(4), Transform::Truncate(10)],
                    "date" => &[
                        Transform::Identity,
                        Transform::Year,
                        Transform::Day,
                        Transform::Bucket(4),
                    ],
                    "timestamp" => &[
                        Transform::Identity,
                        Transform::Month,
                        Transform::Hour,
                        Transform::Bucket(4),
                    ],
                    "uuid" => &[Transform::Identity, Transform::Bucket(4)],
                    _ => &[Transform::Identity],
                };
                let transform = rng.pick(transforms).clone();
                table.partition_specs.push(PartitionSpec {
                    spec_id: 1,
                    fields: vec![PartitionField {
                        source_ids: None,
                        name: "narrowed".into(),
                        transform,
                        source_id,
                        field_id: 1000,
                    }],
                });
                table.default_spec_id = 1;
                table.last_partition_id = 1000;
                reached.push(format!("partition narrowed {to}"));
            }
        }
        // As another engine made it: a column the record writes that the table holds as `unknown`, which takes the
        // record's type.
        let held = |name: &str| !narrow.keys().any(|k| k == name || k.starts_with(&format!("{name}.")));
        let candidates: Vec<&str> = (earlier.iter())
            .filter(|(name, kind)| *kind != "null" && held(name))
            .map(|(name, _)| *name)
            .collect();
        if version_3 && evolution_refused.is_none() && !candidates.is_empty() && typing.chance(2) {
            let name = *typing.pick(&candidates);
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let current = table.current_schema_id;
            let schema = (table.schemas.iter_mut())
                .find(|s| s.schema_id == current)
                .ok_or("the earlier table has no current schema")?;
            let field = (schema.fields.iter_mut())
                .find(|f| f.name == name)
                .ok_or(format!("the earlier table has no {name}"))?;
            field.field_type = Type::Primitive(Primitive::Other("unknown".into()));
            typed = Some(name);
            evolve_needed = true;
        }
        // As another engine evolved it: a column the record does not write, and one in a struct it does. Always at
        // version 3, which so few seeds reach that a draw can miss one of its types.
        if version_3 || rng.chance(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let current = table.current_schema_id;
            let mut last = table.last_column_id;
            let mut next = || {
                last += 1;
                last
            };
            let schema = (table.schemas.iter_mut())
                .find(|s| s.schema_id == current)
                .ok_or("the earlier table has no current schema")?;
            let kind = match version_3 && rng.chance(2) {
                true => *rng.pick(LACKED_3),
                false => *rng.pick(LACKED),
            };
            let kind = if each && rng.chance(2) { "str" } else { kind };
            let id = next();
            let mut field_type = lacked_type(kind, &mut next);
            // A version 3 table's column may have a write default, which a struct's fields have too.
            let default = lacked_default(kind).filter(|_| version_3 && rng.chance(2));
            let defaulted = default.is_some();
            let mut other = serde_json::Map::new();
            if let Some(default) = default {
                other.insert("write-default".into(), default);
                if let (Type::Struct(s), "struct") = (&mut field_type, kind) {
                    s.fields[0].other.insert("write-default".into(), serde_json::json!(0.5));
                }
                reached.push("lacked default".into());
            }
            let required = defaulted && rng.chance(2);
            if required {
                reached.push("lacked required default".into());
            }
            schema.fields.push(NestedField {
                id,
                name: format!("lacked_{kind}"),
                required,
                field_type,
                doc: None,
                other: other.into_iter().collect(),
            });
            let held = match (kind, defaulted) {
                ("unknown", _) => Held::Nothing,
                (_, true) => Held::Default,
                (_, false) => Held::Null,
            };
            lacked.push((id, held));
            reached.push(format!("lacked {kind}"));
            // A column no data file holds, beside the lacked column. The draws use a stream of their own, so the seeds'
            // other draws stay as they were.
            let nothing = (version_3 && unknowns.chance(2)).then(|| *unknowns.pick(UNKNOWN));
            if let Some(nothing) = nothing.filter(|n| *n != kind) {
                let id = next();
                let field_type = lacked_type(nothing, &mut next);
                let default = lacked_default(nothing).filter(|_| unknowns.chance(2));
                schema.fields.push(NestedField {
                    id,
                    name: format!("lacked_{nothing}"),
                    required: false,
                    field_type,
                    doc: None,
                    other: default.map(|d| ("write-default".to_string(), d)).into_iter().collect(),
                });
                lacked.push((id, Held::Nothing));
                reached.push(format!("lacked {nothing}"));
            }
            if let Some(Type::Struct(ctx)) = (schema.fields.iter_mut())
                .find(|f| f.name == "ctx")
                .map(|f| &mut f.field_type)
                && rng.chance(2)
            {
                let id = next();
                ctx.fields.push(NestedField {
                    id,
                    name: "lacked".into(),
                    required: false,
                    field_type: Type::Primitive(Primitive::String),
                    doc: None,
                    other: Default::default(),
                });
                lacked.push((id, Held::Null));
                reached.push("lacked nested".into());
            }
            table.last_column_id = last;
        }
        // A field that never holds a value writes no column, so a column of its name takes the write default. The draw
        // uses the stream of its own, so the seeds reach what they reached before the move existed.
        if columns.iter().any(|(_, k)| *k == "null") && apart.chance(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let current = table.current_schema_id;
            table.last_column_id += 1;
            let id = table.last_column_id;
            let schema = (table.schemas.iter_mut())
                .find(|s| s.schema_id == current)
                .ok_or("the earlier table has no current schema")?;
            let defaulted = version_3 && !apart.chance(4);
            let other = match defaulted {
                true => [("write-default".to_string(), serde_json::json!("d"))].into(),
                false => Default::default(),
            };
            schema.fields.push(NestedField {
                id,
                name: "nothing".into(),
                required: defaulted && apart.chance(2),
                field_type: Type::Primitive(Primitive::String),
                doc: None,
                other,
            });
            lacked.push((id, if defaulted { Held::Default } else { Held::Null }));
            if defaulted {
                reached.push("lacked default on a valueless field".into());
            }
            // Partitions the table by that column when the table is not already partitioned.
            if table.default_spec_id == 0 && !apart.chance(4) {
                table.partition_specs.push(PartitionSpec {
                    spec_id: 1,
                    fields: vec![PartitionField {
                        source_ids: None,
                        name: "nothing".into(),
                        transform: Transform::Identity,
                        source_id: id,
                        field_id: 1000,
                    }],
                });
                table.default_spec_id = 1;
                table.last_partition_id = 1000;
                reached.push("partition on a valueless field".into());
            }
        }
        // As another engine set it: how the table's files are written.
        if rng.chance(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let mut set = |key: &str, value: &str| table.properties.insert(format!("write.{key}"), value.to_string());
            let codec = *rng.pick(&["zstd", "gzip", "snappy", "lz4", "uncompressed", "brotli"]);
            set("parquet.compression-codec", codec);
            reached.push(format!("table codec {codec}"));
            if rng.chance(2) {
                set("parquet.compression-level", &(1 + rng.below(9)).to_string());
            }
            if rng.chance(2) {
                set("parquet.row-group-size-bytes", rng.pick(&["4096", "65536", "1048576"]));
            }
            if rng.chance(3) {
                set("target-file-size-bytes", rng.pick(&["65536", "1048576"]));
            }
            let leaves: Vec<&str> = (earlier.iter())
                .filter(|(_, kind)| matches!(*kind, "str" | "i64" | "f64" | "bool" | "datetime" | "bytes"))
                .map(|(name, _)| *name)
                .collect();
            if !leaves.is_empty() && rng.chance(2) {
                let column = *rng.pick(&leaves);
                set(&format!("parquet.bloom-filter-enabled.column.{column}"), "true");
                if rng.chance(2) {
                    set(&format!("parquet.bloom-filter-fpp.column.{column}"), "0.05");
                }
                if rng.chance(2) {
                    set(&format!("parquet.bloom-filter-ndv.column.{column}"), "10");
                    reached.push("table bloom filter ndv".into());
                }
                if rng.chance(2) {
                    set("parquet.bloom-filter-max-bytes", rng.pick(&["64", "100", "4096"]));
                }
                reached.push("table bloom filter".into());
            }
            let modes = ["none", "counts", "truncate(4)", "full"];
            match rng.below(3) {
                0 => {
                    let mode = *rng.pick(&modes);
                    set("metadata.metrics.default", mode);
                    reached.push(format!("table metrics {}", mode.trim_end_matches("(4)")));
                }
                1 => {
                    set("metadata.metrics.max-inferred-column-defaults", "0");
                    reached.push("table metrics count".into());
                }
                _ => {}
            }
            if !leaves.is_empty() && rng.chance(2) {
                set(
                    &format!("metadata.metrics.column.{}", rng.pick(&leaves)),
                    rng.pick(&modes),
                );
                reached.push("table metrics column".into());
            }
        }
        // As another engine set it: the number of small manifests that triggers a merge, low enough for a seed's
        // commits to reach it. By the seed, not a draw, so the seeds' other draws stay as they were.
        if !seed.is_multiple_of(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let min_count = 2 + (seed / 2) % 3;
            table
                .properties
                .insert("commit.manifest.min-count-to-merge".into(), min_count.to_string());
            // Merging off with a count that would merge, so only the switch keeps the manifests unmerged.
            if seed % 8 == 1 {
                table
                    .properties
                    .insert("commit.manifest-merge.enabled".into(), "false".into());
                reached.push("manifest merging off".into());
            }
            commit_each = true;
        }
        // The mapping an engine that imported files without field ids would set: one entry for each column, by its
        // name. The seed decides it; it is not drawn.
        if seed.is_multiple_of(3) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let schema = table.schema().ok_or("the earlier table has no schema")?;
            let mapping = mapping_of(schema.held());
            table.properties.insert(NAME_MAPPING.into(), mapping.to_string());
            mapped_at = Some(table.last_column_id);
        }
        // As another engine set it: the most partitions a snapshot counts one by one, and a file format smeltr does not
        // write. They follow from the seed's number, so they shift no other draw.
        if !seed.is_multiple_of(4) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let limit = ["1", "2", "100"][seed as usize % 4 - 1];
            (table.properties).insert("write.summary.partition-limit".into(), limit.into());
            if seed.is_multiple_of(7) {
                (table.properties).insert("write.format.default".into(), "avro".into());
                reached.push("table format not written".into());
            }
        }
        // As another engine set it: a retention short enough for a seed's commits to pass, with garbage collection on
        // or off. The seed decides it; it is not drawn.
        if matches!(seed % 5, 1 | 2) {
            let mut fake = fake.lock();
            // Its snapshots are dated two hours back, past the hour the table keeps them.
            fake.backdate_ms = 2 * 60 * 60 * 1000;
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let mut set = |key: &str, value: &str| table.properties.insert(key.into(), value.into());
            set("history.expire.max-snapshot-age-ms", "3600000");
            set("history.expire.min-snapshots-to-keep", "2");
            if seed % 5 == 2 {
                set("gc.enabled", "false");
                reached.push("table gc off".into());
            }
        }
        // As another engine set it: a sort order, before any row is written.
        if orders.chance(2) {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().ok_or("the earlier table was not made")?;
            let held: Vec<(String, &str)> = (leaves.iter())
                .filter(|(leaf, _)| !matches!(narrow.get(leaf), Some(&"text" | &"map")))
                .cloned()
                .collect();
            declare_order(&mut orders, table, 1, &held, reached)?;
        }
    } else {
        reached.push("new table".into());
    }
    if !config.changes.auto_create {
        reached.push("auto-create off".into());
    }
    if !config.changes.evolve_schema {
        reached.push("evolve schema off".into());
    }
    if config.changes.sorted_file_cluster_bytes.is_some() {
        reached.push("sorted file cluster size".into());
    }
    // Whether the table may not take what the record needs: created, or its columns added. A column of another type
    // is refused first.
    let refused_change = match () {
        _ if !existing && !config.changes.auto_create => Some(("auto-create refused", "`auto-create` is off")),
        _ if existing && evolve_needed && evolution_refused.is_none() && !config.changes.evolve_schema => {
            Some(("evolve schema refused", "`evolve schema` is off"))
        }
        _ => None,
    };
    // A table that exists keeps its own partitioning.
    let refused_by_terms = !existing && !fits && refused_change.is_none();
    if !existing && fits {
        for t in &partition_by {
            let (transform, path) = partition_term(t).map_err(|e| format!("drew an unreadable term: {e}"))?;
            if path.len() > 1 {
                reached.push("partition nested".into());
            }
            let name = transform.to_string();
            reached.push(format!("partition {}", name.split('[').next().unwrap_or_default()));
        }
    }

    let faults: Vec<Fault> = (0..rng.below(4))
        .map(|_| *rng.pick(&[Fault::Lost, Fault::Late, Fault::Dropped, Fault::Refused, Fault::Down]))
        .collect();
    fake.lock().faults = faults.clone();

    if commit_each {
        config.file_interval = SHORT_INTERVAL;
        d.kind = crate::io::settings::DestinationKind::Iceberg(config.clone());
    }
    let writers = if rng.chance(3) { 2 } else { 1 };
    // With two writers, snapshots are not backdated, so that maintenance does not expire the snapshot by which a writer
    // finds a commit whose answer was lost.
    if writers == 2 {
        fake.lock().backdate_ms = 0;
    }
    let mut built = Vec::new();
    for _ in 0..writers {
        match writer(&config, &d, &secrets, &record, &store, &runtime) {
            Ok(d) => built.push(d),
            Err(e) if refused_by_terms || evolution_refused.is_some() || refused_change.is_some() => {
                // Refused for what was drawn, and not for anything else that went wrong.
                let (why, named) = match (evolution_refused, refused_change) {
                    (Some(column), _) => ("evolution refused", e.message.contains(column)),
                    (None, Some((why, says))) => (why, e.message.contains(says)),
                    (None, None) => ("partitioning refused", e.message.contains("`partition by`")),
                };
                if !named {
                    return Err(format!("expected {why}, and the writer was refused for: {e:?}"));
                }
                reached.push(why.into());
                if typed.is_some() && why == "evolve schema refused" {
                    reached.push("unknown typed refused".into());
                }
                let fake = fake.lock();
                if fake.table.as_ref().is_some_and(|t| t.current_snapshot().is_some()) {
                    return Err(format!("a refused writer committed: {e:?}"));
                }
                return Ok(());
            }
            Err(e) => return Err(format!("does not build: {e:?}")),
        }
    }
    if refused_by_terms || evolution_refused.is_some() || refused_change.is_some() {
        return Err(format!(
            "built a writer for {partition_by:?}, which the record cannot fill, or over a column of another type, or \
             a table it may not change: {refused_change:?}"
        ));
    }
    if typed.is_some() {
        reached.push("unknown typed".into());
    }
    if writers == 2 {
        reached.push("writers 2".into());
    }
    if matches!(config.other_keys, OtherKeys::Each) {
        let table = (fake.lock().table.as_ref()).and_then(|t| t.schema().cloned());
        partition_by_key(&table.ok_or("the table has no schema")?, &record, reached)?;
    }

    // Each writer's batches, ids unique across them. A row is None when it is unfit.
    let mut next_id = 1i64;
    let mut taken: BTreeMap<i64, BTreeMap<String, Val>> = BTreeMap::new();
    let mut plans: Vec<Vec<Batch>> = Vec::new();
    let mut batch_id = 0;
    let wide = rng.chance(3) || rolls;
    let schema = (fake.lock().table.as_ref()).and_then(|t| t.schema().cloned());
    let schema = schema.ok_or("the table has no schema")?;
    let reads_null = |leaf: &str, v: &Val| match v {
        Val::Variant(b) => variant_as_read(variant::Encoded::check(b), holds_variant(&schema, leaf)) == Val::Null,
        v => *v == Val::Null,
    };
    for _ in 0..writers {
        let count = 1 + rng.below(4);
        if count > 1 {
            reached.push("batches several".into());
        }
        let mut batches = Vec::new();
        for _ in 0..count {
            batch_id += 1;
            let all_unfit = rng.chance(12);
            let mut refused = Vec::new();
            let rows: Vec<Option<BTreeMap<String, Val>>> = (0..1 + rng.below(40))
                .map(|i| {
                    if all_unfit || rng.chance(15) {
                        reached.push("row unfit".into());
                        refused.push(i);
                        return None;
                    }
                    let id = next_id;
                    next_id += 1;
                    let mut row = BTreeMap::new();
                    row.insert("id".to_string(), Val::Long(id));
                    for (leaf, kind) in leaves.iter().skip(1) {
                        let v = if narrow.get(leaf) == Some(&"uuid") && !rng.chance(4) {
                            let uuid = crate::io::table::uuid_text(&rng.next_u64().to_be_bytes().repeat(2));
                            Val::Str(if rng.chance(2) { uuid.to_ascii_uppercase() } else { uuid })
                        } else if wide && *kind == "str" {
                            Val::Str("w".repeat(2000 + rng.below(4000)))
                        } else {
                            value(&mut rng, kind)
                        };
                        row.insert(leaf.clone(), v);
                    }
                    // What the table reads back: each value a narrower column holds as that column holds it.
                    let mut read = row.clone();
                    for (leaf, to) in &narrow {
                        match read.get(leaf).map(|v| narrowed(v, to)) {
                            Some(Some(v)) => {
                                read.insert(leaf.clone(), v);
                            }
                            Some(None) => {
                                reached.push("row unfit for a narrowed column".into());
                                refused.push(i);
                                return Some(row);
                            }
                            None => {}
                        }
                    }
                    // As the table reads it: a variant whose value is null is a null map, and one with no text is null
                    // in a column of JSON text.
                    if required
                        .iter()
                        .any(|leaf| read.get(leaf).is_some_and(|v| reads_null(leaf, v)))
                    {
                        reached.push("row null in a required column".into());
                        refused.push(i);
                        return Some(row);
                    }
                    taken.insert(id, read);
                    Some(row)
                })
                .collect();
            if all_unfit {
                reached.push("batch all unfit".into());
            }
            batches.push(Batch {
                id: batch_id,
                rows,
                refused,
            });
        }
        plans.push(batches);
    }

    let results: Vec<Result<BTreeMap<u64, Vec<usize>>, String>> = std::thread::scope(|scope| {
        // The daily run rewrites most tables' files, and with them the manifests that commits merged.
        let maintenance = match seed % 4 {
            3 => Maintenance::Hourly,
            _ => Maintenance::Daily,
        };
        let handles: Vec<_> = (built.into_iter().zip(&plans))
            .map(|(mut d, batches)| {
                let (record, leaves) = (&record, &leaves);
                scope.spawn(move || drive(&mut d, record, leaves, batches, commit_each, maintenance))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|_| Err("a writer panicked".into())))
            .collect()
    });
    for (refused, batches) in results.into_iter().zip(&plans) {
        let refused = refused?;
        for batch in batches {
            let want = batch.refused.clone();
            let mut got = refused.get(&batch.id).cloned().unwrap_or_default();
            got.sort();
            if got != want {
                return Err(format!("batch {}: refused rows {got:?}, not {want:?}", batch.id));
            }
        }
    }

    // A leaf the table holds narrower reads back as that type.
    let read: Vec<(String, &str)> = (leaves.iter())
        .map(|(leaf, kind)| (leaf.clone(), narrow.get(leaf).copied().unwrap_or(kind)))
        .collect();
    let marks = check_table(&fake, &store, &runtime, &read, &lacked, &taken, reached)?;
    let order = fake.lock().table.as_ref().and_then(sorted_by);
    if marks.iter().any(|mark| *mark != order) {
        return Err(format!(
            "the table's files are of sort orders {marks:?}, and the table's is {order:?}"
        ));
    }
    if config.count_distinct_values && !taken.is_empty() {
        let fake = fake.lock();
        let table = fake.table.as_ref().ok_or("no table was made")?;
        // Every snapshot the destination commits has an entry, a compaction's too, and its commit removes the entry
        // it read.
        let current = table.current_snapshot().map(|s| s.snapshot_id);
        let entries = table.other.get("statistics").and_then(serde_json::Value::as_array);
        let on: Vec<Option<i64>> = (entries.into_iter().flatten())
            .map(|entry| entry["snapshot-id"].as_i64())
            .collect();
        if on != [current] {
            return Err(format!(
                "the table's statistics entries are on the snapshots {on:?}, and only the current one, {current:?}, \
                 should have one"
            ));
        }
    }
    if !config.changes.maintain_table {
        let fake = fake.lock();
        let table = fake.table.as_ref().ok_or("no table was made")?;
        // Each snapshot added took the next sequence number.
        if table.snapshots.len() != usize::try_from(table.last_sequence_number).map_err(|e| e.to_string())? {
            return Err("snapshots were expired, and this worker may not maintain the table".into());
        }
        if !config.changes.maintain_table {
            reached.push("table maintenance off".into());
        }
    }
    let last = fake.lock().table.as_ref().map(|t| t.last_column_id);
    if mapped_at.is_some_and(|at| last > Some(at)) {
        reached.push("name mapping took a column".into());
    }
    if each && open_record {
        // Its commits meet no fault, so the faults the rows met are counted as before.
        let faults = std::mem::take(&mut fake.lock().faults);
        reached.push(key_arrives(&config, &d, &secrets, &record, &store, &runtime, &fake)?.into());
        fake.lock().faults = faults;
    }
    let w = Writing {
        config: &config,
        d: &d,
        secrets: &secrets,
        record: &record,
        leaves: &leaves,
        runtime: &runtime,
    };
    if rng.chance(4) {
        spec_changes(&mut rng, &w, reached)?;
    }
    if rng.chance(4) {
        deletes_compacted(&mut rng, &w, reached)?;
    }
    if orders.chance(4) {
        order_changes(&mut orders, &w, reached)?;
    }
    let mut comments = Rng::seeded(seed.rotate_left(11));
    if comments.chance(4) {
        comments_given(&mut comments, &w, reached)?;
    }
    if seed % 4 == 1 {
        // Drawn apart, so the seeds reach what they reached before this existed.
        workers_compact_apart(&mut Rng::seeded(seed.rotate_left(29)), &w, reached)?;
    }
    if seed.is_multiple_of(4) {
        shredded_compacted(&mut apart, &w, reached)?;
    }
    if rng.chance(4) {
        tables_named(&mut rng, &w, reached)?;
    }
    if rng.chance(4) {
        orphans_removed(&mut rng, &w, reached)?;
    }
    if seed.is_multiple_of(4) {
        files_as_asked(&mut apart, &w, reached)?;
        commits_as_asked(&mut apart, &w, reached)?;
    }
    let fake = fake.lock();
    if let Some(wrong) = fake.signed.iter().find(|s| *s != signed_as) {
        return Err(format!(
            "a call for the table signed in as {wrong:?}, not {signed_as:?}"
        ));
    }
    if signed_as == "Bearer fake-token" && !fake.token_asks.iter().any(|a| a.contains("client_id=app")) {
        return Err(format!("no token was asked for as the client: {:?}", fake.token_asks));
    }
    reached.push(sign_in_reached.into());
    if let Some(scope) = scope {
        // Form-encoded, as the token request carries it.
        let asked = scope.replace(':', "%3A");
        if !fake.token_asks.iter().all(|a| a.contains(&format!("scope={asked}"))) {
            return Err(format!(
                "a token was asked for without the scope {scope:?}: {:?}",
                fake.token_asks
            ));
        }
        reached.push("scope".into());
    }
    if let Some(warehouse) = &config.table.warehouse {
        if !fake
            .configs
            .iter()
            .all(|c| c.contains(&format!("warehouse={warehouse}")))
        {
            return Err(format!(
                "the catalog's config was asked for without the warehouse: {:?}",
                fake.configs
            ));
        }
        reached.push("warehouse".into());
    }
    // A fault is reached once a commit has met it.
    for f in &faults[..faults.len() - fake.faults.len()] {
        reached.push(format!("fault {f:?}"));
    }
    Ok(())
}

#[test]
fn seeded_runs_write_every_row_once() {
    let mut coverage = Coverage::new(COVERED.iter().copied());
    fuzz::run(SEEDS, |seed| {
        let mut reached = Vec::new();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(seed, &mut reached)));
        match outcome {
            Ok(Ok(())) => {
                for name in reached {
                    coverage.reach(name);
                }
                Ok(())
            }
            Ok(Err(why)) => Err(why),
            Err(panic) => Err(format!(
                "panicked: {}",
                (panic.downcast_ref::<String>().cloned())
                    .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default()
            )),
        }
    });
    coverage.assert_complete();
}
