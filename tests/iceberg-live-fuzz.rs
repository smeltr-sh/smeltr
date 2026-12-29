//! Generated cases against the Iceberg destination, through Apache Polaris or Lakekeeper, keeping its tables in
//! SeaweedFS's S3, as `just live-up` runs them.
//!
//! Each seed draws a record, a partitioning, a namespace and table name, what signs for storage, the file settings and
//! the batches, and maybe a table an earlier record made. One or two destinations write the batches at once, so their
//! commits race at the catalog. The table is then read back from the catalog and the bucket, and must hold:
//!
//! - every column of the record, and the partitioning drawn, or the earlier table's own;
//! - each delivered row in exactly one live data file, with the values it was delivered with;
//! - each data file's row count and partition values its rows';
//! - every live data file in the bucket, and every data file in the bucket live;
//! - a current snapshot whose summary counts every row.
//!
//! Unless the case expires snapshots, an Iceberg source reads the table from its first commit on, beside the writers
//! and the maintenance. It must send each delivered row once, with the values it was delivered with.
//!
//! `ICEBERG_TEST_CATALOG` names the catalog. Point it at `SEAWEEDFS_TEST_ENDPOINT`, `TRINO_TEST_URL`, and
//! `POLARIS_TEST_URL` or `LAKEKEEPER_TEST_URL` with `KEYCLOAK_TEST_ISSUER`. Under `SMELTR_LIVE_TESTS=required` a missing one
//! fails rather than skips.

use crate::harness;
use crate::harness::fuzz::{self, Coverage, Rng};
use crate::harness::iceberg_read_back;
use crate::harness::table_source;
use crate::live;
use smeltr::io::settings::GzipLevel;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, StructArray};
use iceberg::spec::PrimitiveLiteral;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value, json};
use smeltr::io::iceberg::transform::{partition_name, partition_term};
use smeltr::io::parquet::Columns;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    AccessKey, AwsSignIn, Compression, DestinationKind, IcebergDestinationConfig, IcebergTable, S3Access, SecretRef,
    TableChanges,
};
use smeltr::io::table::Maintenance;
use smeltr::io::{Destination, OwnedRecord};
use smeltr::ops::civil::{MICROS_PER_DAY, civil_from_days, days_from_civil};
use tokio_util::bytes::Bytes;

use live::iceberg::{BUCKET, Catalog, Kind, WAREHOUSE, WRITER};

/// Each seed makes a table and writes a few commits to it; this many run in under two minutes against Polaris.
const SEEDS: std::ops::Range<u64> = 0..64;

/// A column a record may write: its name and its type, as the code step declares it.
const COLUMNS: &[(&str, &str)] = &[
    ("host", "str"),
    ("n", "i64"),
    ("ratio", "f64"),
    ("ok", "bool"),
    ("ts", "datetime"),
    ("ctx", "{region: str, zone: i64}"),
    ("tags", "array<str>"),
];

const COMPRESSIONS: [(Compression, &str); 5] = [
    (Compression::None, "none"),
    (Compression::Snappy, "snappy"),
    (Compression::Gzip(GzipLevel::Zlib(6)), "gzip"),
    (Compression::Lz4(0), "lz4"),
    (Compression::Zstd(1), "zstd"),
];

/// Table and namespace names that a path or a URL escapes. Polaris refuses a name that holds any of `"#*+/:<>?|`, a
/// backtick or a backslash.
const NAMES: [&str; 5] = ["web", "Web Logs", "ünï", "a%b", "x&y"];

/// The leaves a row holds values in, by dotted path, and their kinds. A list's are never read back.
fn leaves(columns: &[(&str, &str)]) -> Vec<(String, &'static str)> {
    let mut leaves = vec![("id".to_string(), "i64")];
    for (name, kind) in columns {
        match *kind {
            "str" => leaves.push((name.to_string(), "str")),
            "i64" => leaves.push((name.to_string(), "i64")),
            "f64" => leaves.push((name.to_string(), "f64")),
            "bool" => leaves.push((name.to_string(), "bool")),
            "datetime" => leaves.push((name.to_string(), "datetime")),
            "array<str>" => {}
            _ => {
                leaves.push((format!("{name}.region"), "str"));
                leaves.push((format!("{name}.zone"), "i64"));
            }
        }
    }
    leaves
}

/// One value of a row, as it was delivered and as it reads back.
#[derive(Clone, Debug, PartialEq)]
enum Val {
    Null,
    Bool(bool),
    Long(i64),
    /// Its bits, so values compare exactly.
    Double(u64),
    Micros(i64),
    Str(String),
}

impl Val {
    /// The value as a partition source holds it, in `iceberg`'s representation: a time is held as microseconds.
    fn literal(&self) -> Option<PrimitiveLiteral> {
        Some(match self {
            Val::Null => return None,
            Val::Bool(b) => PrimitiveLiteral::Boolean(*b),
            Val::Long(v) | Val::Micros(v) => PrimitiveLiteral::Long(*v),
            Val::Double(bits) => PrimitiveLiteral::Double(f64::from_bits(*bits).into()),
            Val::Str(s) => PrimitiveLiteral::String(s.clone()),
        })
    }

    fn json(&self) -> Value {
        match self {
            Val::Null => Value::Null,
            Val::Bool(b) => json!(b),
            Val::Long(v) => json!(v),
            Val::Double(bits) => json!(f64::from_bits(*bits)),
            Val::Micros(us) => json!(iso(*us)),
            Val::Str(s) => json!(s),
        }
    }
}

/// `us` as the ISO 8601 text a row carries it in.
fn iso(us: i64) -> String {
    let days = us.div_euclid(MICROS_PER_DAY);
    let rest = us.rem_euclid(MICROS_PER_DAY);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:06}Z",
        rest / 3_600_000_000,
        rest / 60_000_000 % 60,
        rest / 1_000_000 % 60,
        rest % 1_000_000
    )
}

/// Strings that break paths, URLs and escapes, and a few that repeat so rows share partitions.
fn odd_string(rng: &mut Rng) -> String {
    match rng.below(12) {
        0 => String::new(),
        1 => "/".into(),
        2 => "a=b/c".into(),
        3 => "%2F%".into(),
        4 => "a b+c?d#e".into(),
        5 => "ünï日本🦀".into(),
        6 => "\u{1}\n\t\"\\".into(),
        7 => "x".repeat(100 + rng.below(200)),
        8 => "null".into(),
        _ => format!("v{}", rng.below(4)),
    }
}

/// A value of `kind`, or null one time in eight.
fn value(rng: &mut Rng, kind: &str) -> Val {
    if rng.chance(8) {
        return Val::Null;
    }
    match kind {
        "str" => Val::Str(odd_string(rng)),
        "i64" => {
            let random = rng.next_u64() as i64;
            Val::Long(*rng.pick(&[0, -1, 1, i64::MIN, i64::MAX, 42, random]))
        }
        "f64" => Val::Double(rng.pick(&[0.0f64, 1.5, -2.25, 1e300, -1e-300, 0.1]).to_bits()),
        "bool" => Val::Bool(rng.chance(2)),
        // Either side of 1970, so the time transforms floor rather than truncate.
        _ => {
            let day = days_from_civil(
                1900 + rng.below(200) as i64,
                1 + rng.below(12) as u32,
                1 + rng.below(28) as u32,
            );
            Val::Micros(day * MICROS_PER_DAY + rng.below(86_400) as i64 * 1_000_000 + rng.below(1_000_000) as i64)
        }
    }
}

/// A partition term over `columns` the record can fill.
fn term(rng: &mut Rng, columns: &[(&str, &str)]) -> Option<String> {
    // A time column takes four transforms, so it is drawn more often.
    let times: Vec<_> = columns.iter().filter(|(_, k)| *k == "datetime").collect();
    let (name, kind) = match times.first() {
        Some(time) if rng.chance(2) => **time,
        _ => *rng.pick(columns),
    };
    Some(match (kind, rng.below(4)) {
        ("datetime", 0) => format!("year({name})"),
        ("datetime", 1) => format!("month({name})"),
        ("datetime", 2) => format!("day({name})"),
        ("datetime", _) => format!("hour({name})"),
        ("str" | "i64", 0) => format!("bucket({}, {name})", 1 + rng.below(16)),
        ("str" | "i64", 1) => format!("truncate({}, {name})", 1 + rng.below(8)),
        ("str" | "i64" | "bool" | "f64", _) => name.to_string(),
        ("array<str>", _) => return None,
        (_, 0) => format!("bucket(4, {name}.zone)"),
        _ => format!("{name}.region"),
    })
}

struct Batch {
    id: u64,
    /// Each row's values by leaf, `id` among them.
    rows: Vec<BTreeMap<String, Val>>,
}

struct Case {
    columns: Vec<(&'static str, &'static str)>,
    partition_by: Vec<String>,
    format_version: u8,
    namespace: Vec<String>,
    table: String,
    /// The columns of an earlier record that made the table, and the batch it wrote.
    earlier: Option<(Vec<(&'static str, &'static str)>, Batch)>,
    compression: Compression,
    /// Whether the destination names its storage keys, rather than writing with the credentials the catalog vends.
    names_keys: bool,
    in_flight: usize,
    max_object_bytes: usize,
    /// Short, so a writer commits while its batches are still coming.
    file_interval: Duration,
    /// Off only where nothing needs it, so the writers build; a missing table is first opened with auto-create off,
    /// which is refused.
    changes: TableChanges,
    writers: Vec<Vec<Batch>>,
    /// Whether the table keeps 2 snapshots and lets any older go, so maintenance expires snapshots.
    expire: bool,
    /// The sort order another engine gives the table; none when it is empty.
    order: Vec<SortTerm>,
    /// The destination's `sortOrder`, drawn only where no other engine gives the table one.
    default_order: Vec<String>,
}

/// One field of a sort order: the leaf it sorts by, its transform, and how it orders the leaf's values.
#[derive(Clone, Debug)]
struct SortTerm {
    leaf: String,
    transform: String,
    descending: bool,
    nulls_last: bool,
}

/// Up to three fields of `leaves` to sort by, or none.
fn sort_order(rng: &mut Rng, leaves: &[(String, &str)], coverage: &mut Coverage) -> Vec<SortTerm> {
    let fields = rng.below(4);
    (0..fields)
        .map(|_| {
            let (leaf, kind) = rng.pick(leaves);
            let transform = match (*kind, rng.below(4)) {
                ("datetime", at) => ["year", "month", "day", "hour"][at].to_string(),
                ("str" | "i64", 0) => format!("bucket[{}]", 1 + rng.below(16)),
                ("str" | "i64", 1) => format!("truncate[{}]", 1 + rng.below(8)),
                _ => "identity".to_string(),
            };
            coverage.reach(format!("sort order {}", transform.split('[').next().unwrap()));
            SortTerm {
                leaf: leaf.clone(),
                transform,
                descending: rng.chance(2),
                nulls_last: rng.chance(2),
            }
        })
        .collect()
}

impl Case {
    /// The case without its rows, for a failure's message.
    fn summary(&self) -> String {
        let writers: Vec<Vec<String>> = (self.writers.iter())
            .map(|w| w.iter().map(|b| format!("{}x{}", b.id, b.rows.len())).collect())
            .collect();
        format!(
            "columns {:?}, partitionBy {:?}, formatVersion {}, namespace {:?}, table {:?}, earlier {:?}, {:?}, namesKeys {}, inFlight {}, \
             maxObjectBytes {}, batches {writers:?}, maintain {}, expire {}, sort order {:?}, sortOrder {:?}",
            self.columns,
            self.partition_by,
            self.format_version,
            self.namespace,
            self.table,
            self.earlier.as_ref().map(|(c, _)| c),
            self.compression,
            self.names_keys,
            self.in_flight,
            self.max_object_bytes,
            self.changes.maintain_table,
            self.expire,
            self.order,
            self.default_order
        )
    }
}

fn case(rng: &mut Rng, orders: &mut Rng, coverage: &mut Coverage) -> Case {
    let mut pool = COLUMNS.to_vec();
    let mut columns = Vec::new();
    for _ in 0..1 + rng.below(5) {
        let at = rng.below(pool.len());
        columns.push(pool.remove(at));
    }
    for (name, _) in &columns {
        coverage.reach(format!("column {name}"));
    }
    let leaves = leaves(&columns);

    let earlier = rng.chance(3).then(|| {
        let keep_all = rng.chance(2);
        let earlier: Vec<_> = columns.iter().copied().filter(|_| keep_all || rng.chance(2)).collect();
        coverage.reach(if earlier.len() < columns.len() {
            "existing table evolved"
        } else {
            "existing table"
        });
        earlier
    });
    if earlier.is_none() {
        // `run` opens it first with auto-create off.
        coverage.reach("new table");
        coverage.reach("auto-create refused");
    }
    let mut changes = TableChanges {
        auto_create: earlier.is_none() || rng.chance(2),
        evolve_schema: earlier.as_ref().is_some_and(|e| e.len() < columns.len()) || rng.chance(2),
        maintain_table: rng.chance(2),
        sorted_file_cluster_bytes: None,
    };
    for (off, name) in [
        (changes.auto_create, "auto-create off"),
        (changes.evolve_schema, "evolve schema off"),
        (changes.maintain_table, "table maintenance off"),
    ] {
        if !off {
            coverage.reach(name);
        }
    }
    let mut partition_by = Vec::new();
    let mut names = Vec::new();
    for _ in 0..rng.below(4) {
        let Some(term) = term(rng, &columns) else {
            continue;
        };
        let (transform, path) = partition_term(&term).unwrap();
        // Two terms naming one partition field are refused at save.
        let name = partition_name(&transform, &path);
        if names.contains(&name) {
            continue;
        }
        names.push(name);
        // An existing table keeps its own partitioning.
        if earlier.is_none() {
            coverage.reach(format!(
                "partition {}",
                transform.to_string().split('[').next().unwrap()
            ));
            if path.len() > 1 {
                coverage.reach("partition nested");
            }
        }
        partition_by.push(term);
    }
    let format_version = if rng.chance(3) { 3 } else { 2 };
    coverage.reach(format!("format version {format_version}"));
    let namespace: Vec<String> = (0..1 + rng.below(2)).map(|_| rng.pick(&NAMES).to_string()).collect();
    if namespace.len() > 1 {
        coverage.reach("namespace nested");
    }
    let table = rng.pick(&NAMES).to_string();
    coverage.reach(format!("table {table}"));
    let (compression, codec) = *rng.pick(&COMPRESSIONS);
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
    let names_keys = rng.chance(4);
    coverage.reach(if names_keys {
        "storage keys named"
    } else {
        "storage keys vended"
    });
    let in_flight = 1 + rng.below(4);
    coverage.reach(if in_flight == 1 {
        "inFlight 1"
    } else {
        "inFlight several"
    });
    let max_object_bytes = *rng.pick(&[64 << 10, 100 << 10, 1 << 20, 64 << 20]);

    let wide = rng.chance(3);
    if wide {
        coverage.reach("rows wide");
    }
    let mut next_id = 0i64;
    let mut batch_id = 0;
    let mut row = |rng: &mut Rng, leaves: &[(String, &str)]| {
        next_id += 1;
        let mut row = BTreeMap::new();
        row.insert("id".to_string(), Val::Long(next_id));
        for (leaf, kind) in leaves.iter().skip(1) {
            let v = if wide && *kind == "str" && !rng.chance(4) {
                Val::Str(
                    (0..2000 + rng.below(4000))
                        .map(|_| *rng.pick(&['a', 'Z', '0', 'é']))
                        .collect(),
                )
            } else {
                value(rng, kind)
            };
            row.insert(leaf.clone(), v);
        }
        row
    };
    let earlier = earlier.map(|earlier| {
        batch_id += 1;
        let rows = (0..1 + rng.below(20))
            .map(|_| row(rng, &self::leaves(&earlier)))
            .collect();
        (earlier, Batch { id: batch_id, rows })
    });
    let writer_count = 1 + rng.below(2);
    coverage.reach(format!("writers {writer_count}"));
    let writers = (0..writer_count)
        .map(|_| {
            let count = 1 + rng.below(4);
            if count > 1 {
                coverage.reach("batches several");
            }
            (0..count)
                .map(|_| {
                    batch_id += 1;
                    Batch {
                        id: batch_id,
                        rows: (0..1 + rng.below(40)).map(|_| row(rng, &leaves)).collect(),
                    }
                })
                .collect()
        })
        .collect();
    let file_interval = if rng.chance(3) {
        coverage.reach("file interval short");
        Duration::from_millis(20)
    } else {
        Duration::from_secs(60)
    };
    let expire = changes.maintain_table && rng.chance(2);
    let order = sort_order(orders, &leaves, coverage);
    let sortable: Vec<&String> = (leaves.iter())
        .filter(|(_, kind)| ["str", "i64", "f64", "datetime", "bool"].contains(kind))
        .map(|(leaf, _)| leaf)
        .collect();
    let default_order = match order.is_empty() && earlier.is_none() {
        true => vec![orders.pick(&sortable).to_string()],
        false => Vec::new(),
    };
    if !default_order.is_empty() {
        coverage.reach("sort order of the destination");
    }
    changes.sorted_file_cluster_bytes = *orders.pick(&[None, Some(1), Some(256 << 20)]);
    if changes.sorted_file_cluster_bytes.is_some() {
        coverage.reach("sorted file cluster size");
    }
    Case {
        columns,
        partition_by,
        format_version,
        namespace,
        table,
        earlier,
        compression,
        names_keys,
        in_flight,
        max_object_bytes,
        file_interval,
        changes,
        writers,
        expire,
        order,
        default_order,
    }
}

/// What the run saw, for the coverage.
#[derive(Default)]
struct Seen {
    rolled: bool,
    /// A partition too long for a key, its files under its digest.
    shortened: bool,
    null_partition: bool,
    /// Maintenance replaced files with a compacted one.
    compacted: bool,
    /// Maintenance expired snapshots.
    expired: bool,
    /// A file of several rows is in the table's sort order.
    sorted: bool,
}

#[test]
fn live_generated_tables_hold_every_row_once() {
    let name = "live_generated_tables_hold_every_row_once";
    let Some(catalog) = live::iceberg::catalog(name) else {
        return;
    };
    let Some(trino) = live::trino(name) else {
        return;
    };
    // Every seed's tables are written as one principal, which may do no more than a writer needs to.
    let principal = catalog.principal(&harness::unique("fuzz"), &WRITER);
    let mut expected: Vec<String> = COLUMNS.iter().map(|(n, _)| format!("column {n}")).collect();
    expected.extend(NAMES.iter().map(|n| format!("table {n}")));
    expected.extend(COMPRESSIONS.iter().map(|(_, c)| format!("compression {c}")));
    expected.push("compression level".into());
    expected.extend(
        [
            "partition identity",
            "partition year",
            "partition month",
            "partition day",
            "partition hour",
            "partition bucket",
            "partition truncate",
            "partition nested",
            "partition null",
            "partition path shortened",
            "format version 2",
            "format version 3",
            "new table",
            "existing table",
            "existing table evolved",
            "auto-create off",
            "auto-create refused",
            "evolve schema off",
            "table maintenance off",
            "namespace nested",
            "storage keys named",
            "storage keys vended",
            "inFlight 1",
            "inFlight several",
            "rows wide",
            "file rolled",
            "writers 1",
            "writers 2",
            "batches several",
            "file interval short",
            "table maintained",
            "files compacted",
            "snapshots expired",
            "read by a source",
            "sort order identity",
            "sort order year",
            "sort order month",
            "sort order day",
            "sort order hour",
            "sort order bucket",
            "sort order truncate",
            "sort order of the destination",
            "file in the sort order",
            "sorted file cluster size",
            "comments given again",
            "comments with evolve schema off",
        ]
        .map(String::from),
    );
    let mut coverage = Coverage::new(expected);
    fuzz::run(SEEDS, |seed| {
        let mut rng = Rng::seeded(seed);
        // Drawn apart, so the seeds reach what they reached before tables had sort orders.
        let mut orders = Rng::seeded(!seed);
        let mut case = case(&mut rng, &mut orders, &mut coverage);
        if matches!(catalog.kind, Kind::Lakekeeper { .. }) {
            keep_one_time_partition(&mut case.partition_by);
        }
        let seen = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run(&catalog, &principal, &trino, seed, &case)
        }))
        .map_err(|panic| {
            let why = (panic.downcast_ref::<String>().cloned())
                .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            format!("{why}\n  case: {}", case.summary())
        })?;
        if seen.rolled {
            coverage.reach("file rolled");
        }
        if seen.shortened {
            coverage.reach("partition path shortened");
        }
        if seen.null_partition {
            coverage.reach("partition null");
        }
        if case.changes.maintain_table {
            coverage.reach("table maintained");
        }
        if seen.compacted {
            coverage.reach("files compacted");
        }
        if !case.expire {
            coverage.reach("read by a source");
        }
        if seen.expired {
            coverage.reach("snapshots expired");
        }
        coverage.reach(match case.changes.evolve_schema {
            true => "comments given again",
            false => "comments with evolve schema off",
        });
        if seen.sorted {
            coverage.reach("file in the sort order");
        }
        Ok(())
    });
    coverage.assert_complete();
}

fn stored(name: &str) -> SecretRef {
    SecretRef::LeaderStored {
        name: name.to_string(),
        version: 1,
    }
}

/// Writes `case` to a new table and checks what the catalog and the bucket then hold.
fn run(catalog: &Catalog, principal: &(String, String), trino: &str, seed: u64, case: &Case) -> Seen {
    let s3 = catalog.s3.as_str();
    // A namespace no earlier run used, its levels made one by one.
    let mut namespace = vec![harness::unique(&format!("fuzz{seed}"))];
    namespace.extend(case.namespace.iter().cloned());
    for depth in 1..=namespace.len() {
        catalog.make_namespace(&namespace[..depth]);
    }

    let config = IcebergDestinationConfig {
        other_keys: Default::default(),
        table: IcebergTable {
            catalog: catalog.uri(),
            warehouse: Some(WAREHOUSE.to_string()),
            sign_in: catalog.sign_in(principal.0.clone(), stored("client-secret")),
            namespace: namespace.clone(),
            name: case.table.clone(),
            storage: case.names_keys.then(|| S3Access {
                region: Some("us-east-1".to_string()),
                endpoint: Some(s3.to_string()),
                auth_endpoint: None,
                sign_in: AwsSignIn::Key(AccessKey {
                    id: stored("key-id"),
                    secret: stored("key"),
                }),
            }),
        },
        partition_by: case.partition_by.clone(),
        sort_order: case.default_order.clone(),
        format_version: case.format_version,
        compression: case.compression,
        in_flight: case.in_flight,
        max_object_bytes: case.max_object_bytes,
        file_interval: case.file_interval,
        changes: case.changes,
        count_distinct_values: true,
        listed: Default::default(),
        comment: None,
    };
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("key-id".to_string(), 1, "test".to_string()),
        ("key".to_string(), 1, "test".to_string()),
        ("client-secret".to_string(), 1, principal.1.clone()),
    ]);
    let metrics = smeltr::metrics::MetricsHandle::new(std::sync::Arc::new(smeltr::metrics::Metrics::new()), "live");
    let build = |config: &IcebergDestinationConfig, columns: &[(&str, &str)]| {
        let plan = plan(columns);
        let texts: Vec<(String, String)> = (leaves(columns).into_iter())
            .map(|(leaf, _)| (leaf.clone(), format!("the {leaf}\n of a row")))
            .collect();
        let described: Vec<(&str, &str)> = texts
            .iter()
            .map(|(leaf, text)| (leaf.as_str(), text.as_str()))
            .collect();
        let written = harness::described(&plan, &described);
        let records = smeltr::io::settings::Records::from([(smeltr::io::RecordOf::Route(0), written)]);
        let destination = smeltr::io::build_destination(
            &crate::harness::destination(DestinationKind::Iceberg(config.clone())),
            &crate::harness::queue_account(),
            metrics.clone(),
            &secrets,
            Some(&records),
        )
        .expect("built");
        (destination, plan)
    };

    let mut sent: BTreeMap<i64, BTreeMap<String, Val>> = BTreeMap::new();
    if case.earlier.is_none() {
        let uncreated = IcebergDestinationConfig {
            changes: TableChanges {
                auto_create: false,
                ..case.changes
            },
            ..config.clone()
        };
        let (d, plan) = build(&uncreated, &case.columns);
        let rows = handed(&plan, has_tags(&case.columns), &case.writers[0][0]);
        let refused = harness::fake::hand_over(&*d, 0, &rows).expect("answered");
        assert!(
            refused.len() == rows.len() && refused.iter().all(|r| r.reason.contains("`auto-create` is off")),
            "a missing table is refused with auto-create off: {refused:?}"
        );
    }
    if let Some((columns, batch)) = &case.earlier {
        let unpartitioned = IcebergDestinationConfig {
            partition_by: Vec::new(),
            sort_order: Vec::new(),
            changes: TableChanges::ALL,
            ..config.clone()
        };
        let (mut d, plan) = build(&unpartitioned, columns);
        drive(d.as_mut(), &plan, has_tags(columns), std::slice::from_ref(batch));
        sent.extend(batch.rows.iter().map(|r| (id_of(r), r.clone())));
    }
    // The columns the earlier table lacks are not there to sort by yet, so such an order is set beside the writers.
    let ordered = case.order.is_empty() || set_sort_order(catalog, &namespace, &case.table, &case.order);
    for batch in case.writers.iter().flatten() {
        sent.extend(batch.rows.iter().map(|r| (id_of(r), r.clone())));
    }
    let mut writers: Vec<_> = case.writers.iter().map(|_| build(&config, &case.columns)).collect();
    let written = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let driving: Vec<_> = (writers.iter_mut().zip(&case.writers))
            .map(|((d, plan), batches)| scope.spawn(move || drive(d.as_mut(), plan, has_tags(&case.columns), batches)))
            .collect();
        // Maintenance runs on a thread of its own, as the worker's does, beside the writers' commits.
        let maintaining = scope.spawn(|| {
            let mut retention_set = !case.expire;
            let mut ordered = ordered;
            for run in 0.. {
                if written.load(std::sync::atomic::Ordering::Acquire) {
                    break;
                }
                retention_set = retention_set || keep_two_snapshots(catalog, &namespace, &case.table);
                ordered = ordered || set_sort_order(catalog, &namespace, &case.table, &case.order);
                live::maintain(if run % 2 == 0 {
                    Maintenance::Hourly
                } else {
                    Maintenance::Daily
                });
                std::thread::sleep(live::MAINTAIN_EVERY);
            }
            retention_set || keep_two_snapshots(catalog, &namespace, &case.table)
        });
        // A source stops when a snapshot it has yet to read has expired.
        let reading = (!case.expire).then(|| {
            let table = catalog.source(&principal.0, &namespace, &case.table);
            let table = if case.names_keys {
                table_source::with_keys(s3, table)
            } else {
                table
            };
            let sent = &sent;
            scope.spawn(move || read_by_source(table, &principal.1, &case.columns, sent))
        });
        let drove: Vec<_> = (driving.into_iter().map(|d| d.join()))
            .chain(reading.map(|r| r.join()))
            .collect();
        // Set before a writer's failure is raised, since the scope waits for maintenance to end.
        written.store(true, std::sync::atomic::Ordering::Release);
        for result in drove {
            result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        }
        assert!(maintaining.join().expect("maintained"), "the table's retention was set");
    });
    // With the writers still open, so the table is listed: every file is days younger than orphan removal's margin, so
    // nothing in the bucket may go, the table's or not.
    let root = catalog.table_root(&namespace, &case.table);
    let planted = [
        format!("{root}2/data/x.parquet"),
        format!("{root}/data2/x.parquet"),
        format!("{root}/x.txt"),
        format!("{root}/data/young.parquet"),
        format!("{root}/metadata/00099-young.metadata.json"),
    ];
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
        "maintenance deleted {gone:?}, each younger than the orphan margin"
    );
    drop(writers);
    for key in &planted {
        delete(s3, key);
    }
    let seen = verify(catalog, &namespace, case, &sent);
    // Trino 484 refuses LZ4_RAW pages: "Codec not supported in Parquet: LZ4_RAW".
    if !matches!(case.compression, Compression::Lz4(_)) {
        read_by_trino(catalog, trino, &namespace, &case.table, &sent);
    }
    let reopened = || {
        let (d, plan) = build(&config, &case.columns);
        let mut rows = handed(&plan, has_tags(&case.columns), &case.writers[0][0]);
        rows[0].table_description = Some("Rows of one kind".into());
        d.prepare(&rows).expect("opened");
        comments(catalog, &namespace, &case.table)
    };
    let given: BTreeMap<String, String> = (leaves(&case.columns).into_iter())
        .map(|(leaf, _)| (leaf.clone(), format!("the {leaf} of a row")))
        .collect();
    let table_comment = || {
        let metadata = &catalog.table(&namespace, &case.table)["metadata"];
        metadata["properties"]["comment"].as_str().map(str::to_string)
    };
    let before = comments(catalog, &namespace, &case.table);
    let after = reopened();
    let table_given = case.changes.evolve_schema.then(|| "Rows of one kind".to_string());
    assert_eq!(table_comment(), table_given, "the table's comment");
    if case.changes.evolve_schema {
        assert_eq!(after, given, "the columns' comments");
        let (name, _) = case
            .columns
            .iter()
            .find(|(name, _)| given.contains_key(*name))
            .unwrap_or(&("id", "i64"));
        let table = catalog.in_trino(&namespace.join("."), &case.table);
        live::trino_query(trino, &format!("COMMENT ON COLUMN {table}.\"{name}\" IS NULL"))
            .unwrap_or_else(|e| panic!("Trino clears a comment: {e}"));
        live::trino_query(trino, &format!("COMMENT ON TABLE {table} IS NULL"))
            .unwrap_or_else(|e| panic!("Trino clears the table's comment: {e}"));
        assert_eq!(table_comment(), None);
        assert!(!comments(catalog, &namespace, &case.table).contains_key(*name));
        assert_eq!(reopened(), given, "the comments given again");
        assert_eq!(table_comment(), table_given, "the table's comment given again");
    } else {
        assert_eq!(after, before, "the comments with evolve schema off");
    }
    seen
}

/// Keeps the first term of `partition_by` that partitions each column by time. Lakekeeper refuses a table that has two
/// for one column, such as `year(ts)` and `day(ts)`.
fn keep_one_time_partition(partition_by: &mut Vec<String>) {
    let mut held = Vec::new();
    partition_by.retain(|term| {
        let (transform, path) = partition_term(term).unwrap();
        if !["year", "month", "day", "hour"].contains(&transform.to_string().as_str()) {
            return true;
        }
        let first = !held.contains(&path);
        held.push(path);
        first
    });
}

/// Sets the table to keep 2 snapshots and let any older one go, as another engine would. False while the table is not
/// made yet, or when another commit took the catalog's version first.
fn keep_two_snapshots(catalog: &Catalog, namespace: &[String], table: &str) -> bool {
    let updates = json!({"requirements": [], "updates": [{"action": "set-properties", "updates": {
        "history.expire.max-snapshot-age-ms": "1",
        "history.expire.min-snapshots-to-keep": "2",
    }}]});
    catalog
        .call("POST", &live::iceberg::table_path(namespace, table), updates)
        .0
        == 200
}

/// Gives the table the sort order `order`, as another engine would. False while the table is not made yet or lacks a
/// column of it, or when another commit took the catalog's version first.
fn set_sort_order(catalog: &Catalog, namespace: &[String], table: &str, order: &[SortTerm]) -> bool {
    let path = live::iceberg::table_path(namespace, table);
    let (200, answer) = catalog.call("GET", &path, Value::Null) else {
        return false;
    };
    let current = &answer["metadata"]["current-schema-id"];
    let schemas = answer["metadata"]["schemas"].as_array().expect("schemas");
    let schema = (schemas.iter().find(|s| s["schema-id"] == *current)).expect("the current schema");
    let id_of = |leaf: &str| {
        let mut held = schema;
        for name in leaf.split('.') {
            let fields = held.get("fields").or_else(|| held["type"].get("fields"))?.as_array()?;
            held = fields.iter().find(|f| f["name"] == name)?;
        }
        held["id"].as_i64()
    };
    let fields: Option<Vec<Value>> = (order.iter())
        .map(|term| {
            Some(json!({
                "source-id": id_of(&term.leaf)?,
                "transform": term.transform,
                "direction": if term.descending { "desc" } else { "asc" },
                "null-order": if term.nulls_last { "nulls-last" } else { "nulls-first" },
            }))
        })
        .collect();
    let Some(fields) = fields else {
        return false;
    };
    let updates = json!({"requirements": [], "updates": [
        {"action": "add-sort-order", "sort-order": {"order-id": 1, "fields": fields}},
        {"action": "set-default-sort-order", "sort-order-id": -1},
    ]});
    catalog.call("POST", &path, updates).0 == 200
}

/// The comment of each of the table's columns that has one, at any depth, by the column's path.
fn comments(catalog: &Catalog, namespace: &[String], table: &str) -> BTreeMap<String, String> {
    fn walk(of: &Value, path: &str, out: &mut BTreeMap<String, String>) {
        for field in of["fields"].as_array().into_iter().flatten() {
            let path = format!("{path}{}", field["name"].as_str().expect("a field has a name"));
            out.extend(field["doc"].as_str().map(|doc| (path.clone(), doc.to_string())));
            walk(&field["type"], &format!("{path}."), out);
        }
    }
    let metadata = &catalog.table(namespace, table)["metadata"];
    let schemas = metadata["schemas"].as_array().expect("schemas");
    let current = (schemas.iter().find(|s| s["schema-id"] == metadata["current-schema-id"])).expect("a current schema");
    let mut found = BTreeMap::new();
    walk(current, "", &mut found);
    found
}

/// Trino reads the table through the catalog, and finds each row sent once.
fn read_by_trino(
    catalog: &Catalog,
    trino: &str,
    namespace: &[String],
    table: &str,
    sent: &BTreeMap<i64, BTreeMap<String, Val>>,
) {
    let sql = format!("SELECT id FROM {}", catalog.in_trino(&namespace.join("."), table));
    let rows = live::trino_query(trino, &sql).unwrap_or_else(|e| panic!("Trino reads the table: {e}"));
    let mut ids: Vec<i64> = rows.iter().map(|r| r[0].as_i64().expect("an id")).collect();
    ids.sort();
    let want: Vec<i64> = sent.keys().copied().collect();
    assert_eq!(ids, want, "the rows Trino reads");
}

/// Reads the table that a source's file names as `table`, which writers are filling, and checks that the source sends
/// each row of `sent` once.
fn read_by_source(
    table: Value,
    client_secret: &str,
    columns: &[(&str, &str)],
    sent: &BTreeMap<i64, BTreeMap<String, Val>>,
) {
    let fields: Vec<(&str, &str)> = std::iter::once(("id", "i64"))
        .chain((columns.iter()).map(|(name, kind)| match *kind {
            "str" | "i64" | "f64" | "bool" | "datetime" => (*name, *kind),
            _ => (*name, "variant"),
        }))
        .collect();
    let mut source = table_source::open(table, &fields, "earliest", client_secret);
    let mut rows = table_source::read(source.as_mut(), &fields, sent.len(), REACH_DESTINATION);
    rows.sort_by_key(|row| row[0].as_i64());
    let ids: Vec<i64> = rows.iter().map(|row| row[0].as_i64().expect("an id")).collect();
    assert_eq!(
        ids,
        sent.keys().copied().collect::<Vec<_>>(),
        "the rows the source sent"
    );
    for (row, sent) in rows.iter().zip(sent.values()) {
        for (value, (name, kind)) in row.iter().zip(&fields) {
            let sent = match sent.get(*name) {
                Some(Val::Micros(us)) => json!(us),
                Some(sent) => sent.json(),
                None => Value::Null,
            };
            if !["f64", "variant"].contains(kind) {
                assert_eq!(*value, sent, "{name} of row {}", row[0]);
            }
        }
    }
}

fn has_tags(columns: &[(&str, &str)]) -> bool {
    columns.iter().any(|(n, _)| *n == "tags")
}

fn id_of(row: &BTreeMap<String, Val>) -> i64 {
    match row["id"] {
        Val::Long(id) => id,
        _ => unreachable!("every row has an id"),
    }
}

/// The plan reading a row of `columns` from its JSON.
fn plan(columns: &[(&str, &str)]) -> smeltr::plan::compile::Plan {
    let declarations: String = columns.iter().map(|(n, t)| format!("{n}: {t}; ")).collect();
    harness::compile_ok(vec![harness::code(
        0,
        &format!("id: i64; {declarations}Object.assign($, json(_raw));"),
    )])
}

/// A row's JSON: each leaf at its path, and a list of a few strings when the record has one. An even row leaves its
/// nulls out, which read as null all the same.
fn row_json(row: &BTreeMap<String, Val>, tags: bool) -> String {
    let mut object = Map::new();
    let even = id_of(row) % 2 == 0;
    for (leaf, v) in row {
        if *v == Val::Null && even {
            continue;
        }
        match leaf.split_once('.') {
            Some((parent, child)) => {
                let parent = object.entry(parent).or_insert_with(|| json!({}));
                parent[child] = v.json();
            }
            None => {
                object.insert(leaf.clone(), v.json());
            }
        }
    }
    if tags {
        object.insert("tags".into(), json!(["a", "", "ü"]));
    }
    Value::Object(object).to_string()
}

/// How long a batch handed over may take to find room, and how long the batches handed over may take to reach the
/// destination.
const REACH_DESTINATION: Duration = Duration::from_secs(120);

/// Hands `batches` over as egress would, and waits until every one has landed.
fn drive(d: &mut dyn Destination, plan: &smeltr::plan::compile::Plan, tags: bool, batches: &[Batch]) {
    let mut waiting = HashSet::new();
    let take = |d: &mut dyn Destination, waiting: &mut HashSet<u64>| {
        for c in d.poll_completions().expect("landed") {
            assert!(c.rejections.is_empty(), "{:?}", c.rejections);
            assert!(waiting.remove(&c.batch), "batch {} completed unasked", c.batch);
        }
    };
    for batch in batches {
        let rows = handed(plan, tags, batch);
        let refused = harness::fake::hand_over(d, batch.id, &rows).expect("delivered");
        assert!(refused.is_empty(), "{refused:?}");
        waiting.insert(batch.id);
        take(d, &mut waiting);
    }
    d.finish();
    harness::wait_for("every batch to reach the destination", REACH_DESTINATION, || {
        take(d, &mut waiting);
        waiting.is_empty().then_some(())
    })
    .unwrap_or_else(|late| panic!("{late}: batches {waiting:?} have not"));
}

/// `batch`'s rows as egress hands them over, each of the one route's record type.
fn handed(plan: &smeltr::plan::compile::Plan, tags: bool, batch: &Batch) -> Vec<OwnedRecord> {
    let texts: Vec<String> = batch.rows.iter().map(|r| row_json(r, tags)).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let chunk = harness::cut(plan, &texts);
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

/// The value at `path` of `row` in a Parquet file's batch. A column the file has not is null.
fn read_cell(columns: &StructArray, path: &str, kind: &str, row: usize) -> Val {
    let mut array: &dyn Array = columns;
    for name in path.split('.') {
        let s = array.as_struct();
        if s.is_null(row) {
            return Val::Null;
        }
        match s.column_by_name(name) {
            Some(c) => array = c.as_ref(),
            None => return Val::Null,
        }
    }
    if array.is_null(row) {
        return Val::Null;
    }
    match kind {
        "str" => Val::Str(array.as_string::<i32>().value(row).to_string()),
        "i64" => Val::Long(array.as_primitive::<Int64Type>().value(row)),
        "f64" => Val::Double(array.as_primitive::<Float64Type>().value(row).to_bits()),
        "datetime" => Val::Micros(array.as_primitive::<TimestampMicrosecondType>().value(row)),
        _ => Val::Bool(array.as_boolean().value(row)),
    }
}

/// The table read back from the catalog and the bucket, against the rows sent.
fn verify(catalog: &Catalog, namespace: &[String], case: &Case, sent: &BTreeMap<i64, BTreeMap<String, Val>>) -> Seen {
    let mut seen = Seen::default();
    let s3 = catalog.s3.as_str();
    let answer = catalog.table(namespace, &case.table);
    let location = answer["metadata"]["location"].as_str().expect("the table's location");
    let location = location.trim_end_matches('/').to_string();
    let prefix = format!("s3://{BUCKET}/");
    let key_of = |uri: &str| {
        uri.strip_prefix(&prefix)
            .unwrap_or_else(|| panic!("{uri} is outside the bucket"))
            .to_string()
    };
    let objects: Vec<(String, Vec<u8>)> = (keys(s3, &format!("{}/", key_of(&location))).into_iter())
        .map(|key| (format!("{prefix}{key}"), get(s3, &key)))
        .collect();
    let read = iceberg_read_back::read(&answer["metadata"], objects.iter().cloned()).expect("the table read back");
    let schema = read.metadata.current_schema();
    let leaves = leaves(&case.columns);
    for (leaf, _) in &leaves {
        assert!(schema.field_by_name(leaf).is_some(), "the schema has no column {leaf}");
    }
    let spec = read.metadata.default_partition_spec();
    let drawn: Vec<(String, String)> = if case.earlier.is_some() {
        Vec::new()
    } else {
        (case.partition_by.iter())
            .map(|t| {
                let (transform, path) = partition_term(t).unwrap();
                (partition_name(&transform, &path), transform.to_string())
            })
            .collect()
    };
    let held: Vec<(String, String)> = (spec.fields().iter())
        .map(|f| (f.name.clone(), f.transform.to_string()))
        .collect();
    assert_eq!(held, drawn, "the table's partitioning");
    if !case.default_order.is_empty() {
        let sorted_by: Vec<&str> = (read.metadata.default_sort_order().fields.iter())
            .map(|field| schema.name_by_field_id(field.source_id).expect("a column"))
            .collect();
        assert_eq!(sorted_by, case.default_order, "the table's sort order");
    }

    let snapshot = read.metadata.current_snapshot().expect("a current snapshot");
    let total = snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .cloned()
        .unwrap_or_default();
    assert_eq!(total, sent.len().to_string(), "the snapshot's total-records");
    let mut found: BTreeMap<i64, usize> = BTreeMap::new();
    let mut live = BTreeSet::new();
    let mut partitions = BTreeSet::new();
    for entry in &read.files {
        let path = &entry.path;
        assert!(
            path.starts_with(&format!("{location}/data/")),
            "{path} is outside the table's data"
        );
        assert!(live.insert(key_of(path)), "{path} is live twice");
        seen.shortened |= path.contains("/partition-");
        let mut ids = Vec::new();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(get(s3, &key_of(path))))
            .expect("a Parquet file")
            .build()
            .unwrap();
        for batch in reader {
            let columns = StructArray::from(batch.expect("a readable row group"));
            for row in 0..columns.len() {
                let Val::Long(id) = read_cell(&columns, "id", "i64", row) else {
                    panic!("{path} has a row with no id");
                };
                ids.push(id);
                *found.entry(id).or_default() += 1;
                let want = sent
                    .get(&id)
                    .unwrap_or_else(|| panic!("{path} holds row {id}, never sent"));
                for (leaf, kind) in &leaves {
                    let got = read_cell(&columns, leaf, kind, row);
                    let expected = want.get(leaf).cloned().unwrap_or(Val::Null);
                    assert_eq!(got, expected, "row {id}'s {leaf} in {path}");
                }
                for (i, field) in spec.fields().iter().enumerate() {
                    let source = schema.name_by_field_id(field.source_id).expect("a partition source");
                    let value = want.get(source).cloned().unwrap_or(Val::Null);
                    let (expected, _) = iceberg_read_back::partition_value(&read.metadata, i, value.literal()).unwrap();
                    seen.null_partition |= expected.is_none();
                    let got = entry.partition.get(i).cloned().flatten();
                    // A float's literal is ordered, so NaN equals itself.
                    assert_eq!(
                        got, expected,
                        "row {id} is in {path}, whose {} is not its own",
                        field.name
                    );
                }
            }
        }
        assert_eq!(entry.record_count, ids.len() as u64, "{path}'s record_count");
        if let Some(order) = entry.sort_order_id {
            let source = |row: usize, leaf: &str| sent[&ids[row]].get(leaf)?.literal();
            let first = iceberg_read_back::out_of_order(&read.metadata, order, ids.len(), source).unwrap();
            assert_eq!(first, None, "the first row of {path} out of its sort order");
            seen.sorted |= ids.len() > 1;
        }
        // Two files of one partition from one commit: the first rolled at its size.
        if !partitions.insert(format!("{:?} {:?}", entry.snapshot_id, entry.partition)) {
            seen.rolled = true;
        }
    }
    let twice: Vec<_> = found.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "rows in more than one file: {twice:?}");
    let missing: Vec<_> = sent.keys().filter(|id| !found.contains_key(id)).collect();
    assert!(missing.is_empty(), "rows sent and in no live file: {missing:?}");
    let data = keys(s3, &format!("{}/data/", key_of(&location)));
    if case.changes.maintain_table {
        // Files compaction replaced stay until orphan removal finds them old enough.
        let lost: Vec<_> = live.difference(&data).collect();
        assert!(lost.is_empty(), "live files not in the bucket: {lost:?}");
    } else {
        assert_eq!(data, live, "the bucket's data files and the table's live files differ");
    }
    // Every snapshot the table keeps reads back, each of its files in the bucket.
    let mut kept = BTreeSet::new();
    for snapshot in answer["metadata"]["snapshots"].as_array().expect("snapshots") {
        let id = snapshot["snapshot-id"].clone();
        let mut metadata = answer["metadata"].clone();
        metadata["current-snapshot-id"] = id.clone();
        metadata["refs"] = json!({"main": {"snapshot-id": id, "type": "branch"}});
        let read = iceberg_read_back::read(&metadata, objects.iter().cloned())
            .unwrap_or_else(|e| panic!("snapshot {id} does not read back: {e}"));
        for entry in &read.files {
            assert!(
                objects.iter().any(|(uri, _)| *uri == entry.path),
                "{} of snapshot {id} is not in the bucket",
                entry.path
            );
            kept.insert(key_of(&entry.path));
        }
    }
    // The destination made every snapshot, a compaction's too: each commit removes the statistics entry it read, so
    // the current snapshot has the only one.
    let statistics = answer["metadata"]["statistics"].as_array().expect("statistics");
    let [entry] = &statistics[..] else {
        panic!("the table lists {} statistics entries", statistics.len());
    };
    assert_eq!(entry["snapshot-id"], answer["metadata"]["current-snapshot-id"]);
    assert!(
        objects.iter().any(|(uri, _)| entry["statistics-path"] == uri.as_str()),
        "the statistics file is not in the bucket: {entry}"
    );
    // With no snapshot expired, every data file is one a kept snapshot references.
    let unreferenced: Vec<_> = data.difference(&kept).collect();
    assert!(
        case.expire || unreferenced.is_empty(),
        "data files no snapshot references: {unreferenced:?}"
    );
    let snapshots = answer["metadata"]["snapshots"].as_array().map_or(0, Vec::len);
    let sequence = answer["metadata"]["last-sequence-number"].as_u64().unwrap_or(0);
    seen.expired = (snapshots as u64) < sequence;
    seen.compacted = (answer["metadata"]["snapshots"].as_array().into_iter().flatten())
        .any(|s| s["summary"]["operation"] == "replace");
    if !case.changes.maintain_table {
        assert!(
            !seen.expired && !seen.compacted,
            "the table was maintained with maintenance off"
        );
    }
    seen
}

/// `key`'s URL. Every byte outside the unreserved set is escaped, because an S3 server may read a `+` in a path as a
/// space.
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

/// The keys under `prefix` in the bucket, every page of them.
fn keys(s3: &str, prefix: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let mut token: Option<String> = None;
    loop {
        let mut url = format!("{s3}/{BUCKET}?list-type=2&prefix={}", escaped(prefix, b""));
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
