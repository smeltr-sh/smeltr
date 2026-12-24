//! A table read back by Apache Iceberg's Rust implementation (`iceberg`), so the fuzzers hold the tables smeltr writes
//! to a reader smeltr did not write: the table's metadata, its current snapshot's manifest list and manifests, each
//! entry with what it inherits from its manifest, and each partition value as Iceberg's own transform makes it.
//!
//! Where `iceberg` cannot yet read what Java's Iceberg reads, a [`Gap`] names it, and smeltr's own reader stands in for
//! that part alone. Each gap has a test that `iceberg` still falls short there, so the release that closes one fails
//! its test, and its stand-in goes.
//!
//! Test-only: the crate's unit tests reach it as `crate::iceberg_read_back`, and `tests/harness` compiles this same
//! file as its own `iceberg_read_back`. It names smeltr's modules through `super::io`, so whichever module holds it
//! must have `io` in scope: the crate root defines it, and `tests/harness` imports it from `smeltr`.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, Datum, Literal, ManifestStatus, NullOrder, PartitionField, PrimitiveLiteral, PrimitiveType,
    SortDirection, SortField, TableMetadata, Transform, Type,
};
use iceberg::table::Table;
use iceberg::transform::create_transform_function;
use iceberg::{NamespaceIdent, Runtime, TableIdent};
use tokio_util::bytes::Bytes;

use super::io::iceberg::manifest::{Status, read_manifest, read_manifest_list};
use super::io::iceberg::metadata::{Literal as Ours, Transform as OurTransform};
use super::io::iceberg::transform::apply;

/// A part of a table smeltr writes that `iceberg` cannot yet read as Java's Iceberg reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gap {
    /// A schema with a column of a type format version 3 adds and `iceberg` cannot parse ([`UNPARSED_TYPES`]). Only
    /// another engine adds such a column; smeltr writes none. It is left out of the schema `iceberg` reads, and since
    /// every manifest carries the schema too, smeltr's own reader reads the manifests.
    V3Type,
    /// A partition field whose name is no Avro name, such as `ctx.region`. Java names its value in a manifest by the
    /// name Avro can hold, as smeltr does, and `iceberg` looks for it by the field's own name, so it reads none.
    AvroName,
    /// A year or month of a time too far from 1970 for the calendar `iceberg` computes it with.
    FarTime,
    /// A partition spec with more than one of year, month, day and hour of one column, which Java's REST catalog
    /// takes and `iceberg` refuses to read a manifest of; smeltr reads the manifests.
    TwoTimes,
    /// A truncated number whose floor is below its type's minimum, which Java wraps and `iceberg` overflows on.
    TruncateWraps,
    /// A partition field of uuids. A manifest holds its values as the spec's 16 bytes, but `iceberg` reads them as a
    /// string and refuses the manifest, so smeltr reads the manifests itself.
    UuidPartition,
}

/// The types of [`Gap::V3Type`], by the start of their names.
pub const UNPARSED_TYPES: [&str; 3] = ["unknown", "geometry", "geography"];

/// A live data file of the table's current snapshot, as its manifest records it.
pub struct LiveFile {
    pub path: String,
    pub record_count: u64,
    /// The snapshot that added it.
    pub snapshot_id: Option<i64>,
    /// The file's first row id, when the table tracks row lineage: its own, or the one its manifest assigns.
    pub first_row_id: Option<i64>,
    /// One value for each field of the table's default partition spec, in its order.
    pub partition: Vec<Option<Literal>>,
    /// The sort order its entry says its rows are in; None for order 0, which is of no fields.
    pub sort_order_id: Option<i32>,
    /// The file's entry as `iceberg` reads it, its column statistics included. `None` when smeltr's own reader stood
    /// in for the manifests.
    pub entry: Option<DataFile>,
}

/// A table as `iceberg` reads it.
pub struct ReadBack {
    pub metadata: TableMetadata,
    /// Empty when the table has no snapshot.
    pub files: Vec<LiveFile>,
    /// The gaps smeltr's own reader stood in for.
    pub gaps: Vec<Gap>,
}

/// Reads the table whose metadata is `metadata`, as a catalog answers it. `objects` holds, by URI, every object the
/// metadata's current snapshot names.
pub fn read(
    metadata: &serde_json::Value,
    objects: impl IntoIterator<Item = (String, Vec<u8>)>,
) -> Result<ReadBack, String> {
    let mut gaps = Vec::new();
    let mut metadata = metadata.clone();
    if let Some(schemas) = metadata.get_mut("schemas").and_then(|s| s.as_array_mut()) {
        for schema in schemas {
            if let Some(fields) = schema.get_mut("fields").and_then(|f| f.as_array_mut())
                && drop_unparsed(fields)
                && !gaps.contains(&Gap::V3Type)
            {
                gaps.push(Gap::V3Type);
            }
        }
    }
    let metadata: TableMetadata =
        serde_json::from_value(metadata).map_err(|e| format!("iceberg reads the metadata: {e}"))?;
    let objects: HashMap<String, Vec<u8>> = objects.into_iter().collect();
    let spec = metadata.default_partition_spec();
    let types: Vec<PrimitiveType> = (spec.fields().iter())
        .map(|f| result_type(&metadata, f))
        .collect::<Result<_, _>>()?;
    let mut ours = our_files(&metadata, &objects, &types)?;
    let mut timed = HashSet::new();
    let time = |t: &Transform| matches!(t, Transform::Year | Transform::Month | Transform::Day | Transform::Hour);
    if (spec.fields().iter()).any(|f| time(&f.transform) && !timed.insert(f.source_id)) {
        gaps.push(Gap::TwoTimes);
    }
    if types.contains(&PrimitiveType::Uuid) {
        gaps.push(Gap::UuidPartition);
    }
    if [Gap::V3Type, Gap::TwoTimes, Gap::UuidPartition]
        .iter()
        .any(|g| gaps.contains(g))
    {
        let files = ours.into_values().collect();
        return Ok(ReadBack { metadata, files, gaps });
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| e.to_string())?;
    let io = FileIO::new_with_memory();
    let table = Table::builder()
        .file_io(io.clone())
        .metadata(metadata.clone())
        .identifier(TableIdent::new(NamespaceIdent::new("read_back".into()), "t".into()))
        .runtime(Runtime::new(&runtime))
        .readonly(true)
        .build()
        .map_err(|e| e.to_string())?;
    let read = runtime.block_on(async {
        for (uri, bytes) in &objects {
            io.new_output(uri)?.write(Bytes::from(bytes.clone())).await?;
        }
        let mut read = Vec::new();
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(read);
        };
        let list = table.manifest_list_reader(snapshot).load().await?;
        for m in list.entries() {
            let manifest = table.manifest_reader().read(m).await?;
            for entry in manifest.entries() {
                if entry.status() != ManifestStatus::Deleted {
                    read.push(entry.clone());
                }
            }
        }
        Ok::<_, iceberg::Error>(read)
    });
    let read = read.map_err(|e| format!("iceberg reads the table: {e}"))?;

    // The fields `iceberg` reads no value of, whose values are smeltr's own.
    let unnamed: Vec<usize> = (spec.fields().iter().enumerate())
        .filter(|(_, f)| !is_avro_name(&f.name))
        .map(|(i, _)| i)
        .collect();
    if !unnamed.is_empty() {
        gaps.push(Gap::AvroName);
    }
    let mut files = Vec::new();
    for entry in read {
        let mut partition: Vec<Option<Literal>> = entry.data_file().partition().iter().map(|v| v.cloned()).collect();
        if !unnamed.is_empty() {
            let mine =
                (ours.remove(entry.file_path())).ok_or(format!("smeltr reads no live file {}", entry.file_path()))?;
            for &i in &unnamed {
                partition[i] = mine.partition[i].clone();
            }
        }
        files.push(LiveFile {
            path: entry.file_path().to_string(),
            record_count: entry.record_count(),
            snapshot_id: entry.snapshot_id(),
            first_row_id: entry.data_file().first_row_id(),
            partition,
            sort_order_id: entry.data_file().sort_order_id().filter(|id| *id != 0),
            entry: Some(entry.data_file().clone()),
        });
    }
    Ok(ReadBack { metadata, files, gaps })
}

/// Field `field` of the table's default partition spec, as Iceberg's own transform makes it from its source's value
/// `source`, in the representation of the source's type. `None` is a null source, or a null the transform makes.
/// Where `iceberg` cannot make it, the gap is said, and the value is smeltr's own.
pub fn partition_value(
    metadata: &TableMetadata,
    field: usize,
    source: Option<PrimitiveLiteral>,
) -> Result<(Option<Literal>, Option<Gap>), String> {
    let field = (metadata.default_partition_spec().fields().get(field)).ok_or(format!("no partition field {field}"))?;
    field_value(metadata, field, source)
}

/// The first of `rows` rows that the table's sort order `id` puts before the row ahead of it, or None when they are in
/// that order. `source` gives a row's value of the column at a path, as [`partition_value`] takes it.
pub fn out_of_order(
    metadata: &TableMetadata,
    id: i32,
    rows: usize,
    source: impl Fn(usize, &str) -> Option<PrimitiveLiteral>,
) -> Result<Option<usize>, String> {
    let order = (metadata.sort_order_by_id(id.into())).ok_or(format!("the table has no sort order {id}"))?;
    let mut fields = Vec::new();
    for sorted in &order.fields {
        let path = (metadata.current_schema().name_by_field_id(sorted.source_id))
            .ok_or(format!("sort order {id} is of column id {}", sorted.source_id))?;
        let field = PartitionField {
            source_id: sorted.source_id,
            field_id: 0,
            name: path.to_string(),
            transform: sorted.transform,
        };
        let values = (0..rows)
            .map(|row| Ok(field_value(metadata, &field, source(row, path))?.0))
            .collect::<Result<Vec<_>, String>>()?;
        fields.push((sorted, values));
    }
    let before = |a: usize, b: usize| {
        let each = fields
            .iter()
            .map(|(sorted, values)| compared(sorted, &values[a], &values[b]));
        each.fold(Ordering::Equal, Ordering::then)
    };
    Ok((1..rows).find(|&row| before(row, row - 1) == Ordering::Less))
}

/// How `a` and `b` compare as `sorted` orders them.
fn compared(sorted: &SortField, a: &Option<Literal>, b: &Option<Literal>) -> Ordering {
    use PrimitiveLiteral as P;
    let ordering = match (a, b) {
        (Some(Literal::Primitive(a)), Some(Literal::Primitive(b))) => match (a, b) {
            (P::Boolean(a), P::Boolean(b)) => a.cmp(b),
            (P::Int(a), P::Int(b)) => a.cmp(b),
            (P::Long(a), P::Long(b)) => a.cmp(b),
            (P::Float(a), P::Float(b)) => a.0.total_cmp(&b.0),
            (P::Double(a), P::Double(b)) => a.0.total_cmp(&b.0),
            (P::String(a), P::String(b)) => a.cmp(b),
            (P::Binary(a), P::Binary(b)) => a.cmp(b),
            (P::UInt128(a), P::UInt128(b)) => a.cmp(b),
            (a, b) => panic!("{a:?} and {b:?} are of one column"),
        },
        (a, b) => {
            return match sorted.null_order {
                NullOrder::First => a.is_some().cmp(&b.is_some()),
                NullOrder::Last => a.is_none().cmp(&b.is_none()),
            };
        }
    };
    match sorted.direction {
        SortDirection::Ascending => ordering,
        SortDirection::Descending => ordering.reverse(),
    }
}

/// `field`'s value, as [`partition_value`] says.
fn field_value(
    metadata: &TableMetadata,
    field: &PartitionField,
    source: Option<PrimitiveLiteral>,
) -> Result<(Option<Literal>, Option<Gap>), String> {
    let Some(source) = source else {
        return Ok((None, None));
    };
    let held = source_type(metadata, field)?;
    let datum = match (&held, source) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(b)) => Datum::bool(b),
        (PrimitiveType::Int, PrimitiveLiteral::Int(n)) => Datum::int(n),
        (PrimitiveType::Long, PrimitiveLiteral::Long(n)) => Datum::long(n),
        (PrimitiveType::Float, PrimitiveLiteral::Float(f)) => Datum::float(f.0),
        (PrimitiveType::Double, PrimitiveLiteral::Double(f)) => Datum::double(f.0),
        (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => Datum::date(days),
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(us)) => Datum::timestamp_micros(us),
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(us)) => Datum::timestamptz_micros(us),
        (PrimitiveType::String, PrimitiveLiteral::String(s)) => Datum::string(s),
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(b)) => Datum::binary(b),
        (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(b)) => Datum::fixed(b),
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(u)) => {
            Datum::try_from_bytes(&u.to_be_bytes(), PrimitiveType::Uuid).map_err(|e| e.to_string())?
        }
        (held, source) => return Err(format!("{source:?} is no {held} for partition field {}", field.name)),
    };
    let transform = create_transform_function(&field.transform).map_err(|e| e.to_string())?;
    if let Some((source, gap)) = unmade(&field.transform, &datum) {
        let transform: OurTransform = field.transform.to_string().parse().unwrap();
        let made = apply(&transform, &source)
            .map(|v| theirs(&v, &result_type(metadata, field)?))
            .transpose()?;
        return Ok((made, Some(gap)));
    }
    let made = (transform.transform_literal(&datum)).map_err(|e| format!("{} of {datum:?}: {e}", field.name))?;
    Ok((made.map(|d| Literal::Primitive(d.literal().clone())), None))
}

/// `datum` as smeltr holds it, with its gap, when `iceberg` fails to transform it or panics: the year or month of a
/// date or a time too far from 1970 for the calendar it computes them with, or a truncated number whose floor is below
/// its type's minimum.
fn unmade(transform: &Transform, datum: &Datum) -> Option<(Ours, Gap)> {
    /// A date or a time farther than this many days from 1970 takes smeltr's own year or month. The constant is set
    /// short of the end of `iceberg`'s calendar, past which `iceberg` fails or panics.
    const NEAR_DAYS: i64 = 259_000 * 365;
    const NEAR_MICROS: i64 = NEAR_DAYS * 86_400 * 1_000_000;
    let far = Gap::FarTime;
    match (transform, datum.data_type(), datum.literal()) {
        (Transform::Year | Transform::Month, PrimitiveType::Date, PrimitiveLiteral::Int(days))
            if (*days as i64).abs() > NEAR_DAYS =>
        {
            Some((Ours::Date(*days), far))
        }
        (
            Transform::Year | Transform::Month,
            PrimitiveType::Timestamp | PrimitiveType::Timestamptz,
            PrimitiveLiteral::Long(us),
        ) if us.unsigned_abs() > NEAR_MICROS as u64 => Some((Ours::Micros(*us), far)),
        (Transform::Truncate(w), PrimitiveType::Int, PrimitiveLiteral::Int(v))
            if v.checked_sub(v.rem_euclid(i32::try_from(*w).ok()?)).is_none() =>
        {
            Some((Ours::Int(*v), Gap::TruncateWraps))
        }
        (Transform::Truncate(w), PrimitiveType::Long, PrimitiveLiteral::Long(v))
            if v.checked_sub(v.rem_euclid(i64::from(*w))).is_none() =>
        {
            Some((Ours::Long(*v), Gap::TruncateWraps))
        }
        _ => None,
    }
}

/// Drops from `fields`, at any depth, every field that holds a type of [`UNPARSED_TYPES`]. Returns whether it dropped
/// one.
fn drop_unparsed(fields: &mut Vec<serde_json::Value>) -> bool {
    let before = fields.len();
    fields.retain(|f| !holds_unparsed(&f["type"]));
    let mut dropped = fields.len() < before;
    for field in fields {
        dropped |= drop_nested(&mut field["type"]);
    }
    dropped
}

/// Applies [`drop_unparsed`] to the fields of every struct `t` is, or holds as a list's element or a map's key or value.
/// Returns whether it dropped one.
fn drop_nested(t: &mut serde_json::Value) -> bool {
    let mut dropped = (t.get_mut("fields").and_then(|f| f.as_array_mut())).is_some_and(drop_unparsed);
    for part in ["element", "key", "value"] {
        if let Some(nested) = t.get_mut(part) {
            dropped |= drop_nested(nested);
        }
    }
    dropped
}

/// Whether the type `t` is, or holds as a list's element or a map's key or value, one of [`UNPARSED_TYPES`]. A struct's
/// own fields are [`drop_unparsed`]'s.
fn holds_unparsed(t: &serde_json::Value) -> bool {
    match t {
        serde_json::Value::String(name) => UNPARSED_TYPES.iter().any(|u| name.starts_with(u)),
        _ => ["element", "key", "value"]
            .iter()
            .any(|k| t.get(k).is_some_and(holds_unparsed)),
    }
}

/// Whether Avro takes `name` as a field's name: a letter or `_`, then letters, digits and `_`.
fn is_avro_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The type of the column partition field `field` takes its values from.
fn source_type(metadata: &TableMetadata, field: &PartitionField) -> Result<PrimitiveType, String> {
    match metadata
        .current_schema()
        .field_by_id(field.source_id)
        .map(|f| f.field_type.as_ref())
    {
        Some(Type::Primitive(held)) => Ok(held.clone()),
        _ => Err(format!("partition field {} has no primitive source", field.name)),
    }
}

/// The type of partition field `field`'s values.
fn result_type(metadata: &TableMetadata, field: &PartitionField) -> Result<PrimitiveType, String> {
    let source = Type::Primitive(source_type(metadata, field)?);
    match field.transform.result_type(&source) {
        Ok(Type::Primitive(made)) => Ok(made),
        _ => Err(format!("partition field {} has no primitive type", field.name)),
    }
}

/// Smeltr's own reading of each live file of the current snapshot, by its path; `types` are its partition fields'
/// types.
fn our_files(
    metadata: &TableMetadata,
    objects: &HashMap<String, Vec<u8>>,
    types: &[PrimitiveType],
) -> Result<HashMap<String, LiveFile>, String> {
    let get = |uri: &str| objects.get(uri).ok_or(format!("no object {uri}"));
    let mut files = HashMap::new();
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(files);
    };
    for m in read_manifest_list(get(snapshot.manifest_list())?)? {
        for entry in read_manifest(get(&m.manifest_path)?, &m)? {
            if entry.status == Status::Deleted {
                continue;
            }
            let partition = (entry.partition.iter().zip(types))
                .map(|(value, held)| value.as_ref().map(|v| theirs(v, held)).transpose())
                .collect::<Result<_, _>>()?;
            let file = LiveFile {
                path: entry.file_path.clone(),
                record_count: u64::try_from(entry.record_count).map_err(|e| e.to_string())?,
                snapshot_id: entry.snapshot_id,
                first_row_id: entry.first_row_id,
                partition,
                sort_order_id: entry.sort_order_id.filter(|id| *id != 0),
                entry: None,
            };
            if let Some(twice) = files.insert(entry.file_path, file) {
                return Err(format!(
                    "{} is live twice in snapshot {}",
                    twice.path,
                    snapshot.snapshot_id()
                ));
            }
        }
    }
    Ok(files)
}

/// Smeltr's value `ours`, of the type `held`, as `iceberg` holds it.
fn theirs(ours: &Ours, held: &PrimitiveType) -> Result<Literal, String> {
    Ok(Literal::Primitive(match (ours, held) {
        (Ours::Boolean(b), _) => PrimitiveLiteral::Boolean(*b),
        (Ours::Int(n) | Ours::Date(n), _) => PrimitiveLiteral::Int(*n),
        (Ours::Long(n) | Ours::Micros(n), _) => PrimitiveLiteral::Long(*n),
        // smeltr holds a float as the double it widens to; `iceberg` holds it as a float.
        (Ours::Double(f), PrimitiveType::Float) => PrimitiveLiteral::Float((*f as f32).into()),
        (Ours::Double(f), _) => PrimitiveLiteral::Double((*f).into()),
        (Ours::String(s), _) => PrimitiveLiteral::String(s.clone()),
        (Ours::Binary(b), PrimitiveType::Uuid) => PrimitiveLiteral::UInt128(u128::from_be_bytes(
            b.as_slice()
                .try_into()
                .map_err(|_| format!("a uuid of {} bytes", b.len()))?,
        )),
        (Ours::Binary(b), _) => PrimitiveLiteral::Binary(b.clone()),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A version 3 table's metadata whose one column is of `column`'s type.
    fn metadata(column: &str) -> serde_json::Value {
        serde_json::json!({
            "format-version": 3, "table-uuid": "6f1c3c2e-8d4a-4b7e-9f1d-2a5b8c7e4d10", "location": "s3://b/t",
            "last-sequence-number": 0, "last-updated-ms": 0, "last-column-id": 1, "next-row-id": 0,
            "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "c", "required": false, "type": column}
            ]}],
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
        })
    }

    /// `datum` as `iceberg` transforms it, or `None` when it fails or panics.
    fn made(transform: &Transform, datum: Datum) -> Option<Datum> {
        let make = || create_transform_function(transform).unwrap().transform_literal(&datum);
        // Nothing a panic leaves behind is used again.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(make))
            .ok()
            .and_then(|r| r.ok().flatten())
    }

    /// `iceberg` still cannot parse a schema holding one of these types; the release that can fails this, and
    /// `Gap::V3Type` goes.
    #[test]
    fn iceberg_cannot_yet_parse_every_version_3_type() {
        assert!(serde_json::from_value::<TableMetadata>(metadata("string")).is_ok());
        for column in ["unknown", "geometry(srid:4326)", "geography(OGC:CRS84, vincenty)"] {
            assert!(
                serde_json::from_value::<TableMetadata>(metadata(column)).is_err(),
                "iceberg parses {column}: remove it from UNPARSED_TYPES"
            );
            let read = read(&metadata(column), []).unwrap();
            assert_eq!(read.gaps, [Gap::V3Type]);
            assert!(read.metadata.current_schema().field_by_name("c").is_none());
        }
        // The same holds below a list's element and a map's value.
        let unknown = serde_json::json!({"type": "struct", "fields": [{"id": 4, "name": "u", "required": false,
            "type": "unknown"}]});
        for column in [
            serde_json::json!({"type": "list", "element-id": 2, "element": unknown, "element-required": false}),
            serde_json::json!({"type": "map", "key-id": 2, "key": "string", "value-id": 3, "value": unknown,
                "value-required": false}),
        ] {
            let mut metadata = metadata("string");
            metadata["schemas"][0]["fields"][0]["type"] = column;
            assert!(serde_json::from_value::<TableMetadata>(metadata.clone()).is_err());
            assert_eq!(read(&metadata, []).unwrap().gaps, [Gap::V3Type]);
        }
    }

    /// `iceberg` still fails to make the year or month of a far date or time, or panics making it; the release that
    /// makes them fails this, and `Gap::FarTime` goes.
    #[test]
    fn iceberg_cannot_yet_transform_a_far_time() {
        for transform in [Transform::Year, Transform::Month] {
            for (near, far) in [
                (Datum::timestamp_micros(0), Datum::timestamp_micros(i64::MAX)),
                (Datum::timestamptz_micros(0), Datum::timestamptz_micros(i64::MIN)),
                (Datum::date(0), Datum::date(i32::MAX)),
            ] {
                assert!(made(&transform, near.clone()).is_some(), "{near:?}");
                assert!(unmade(&transform, &near).is_none(), "{near:?}");
                assert!(
                    made(&transform, far.clone()).is_none(),
                    "iceberg makes the {transform} of {far:?}: remove Gap::FarTime"
                );
                assert!(unmade(&transform, &far).is_some(), "{far:?}");
            }
        }
    }

    /// `iceberg` still overflows truncating a number whose floor is below its type's minimum, in a build that checks
    /// overflow, as tests are built; one that does not, as an optimized build, wraps as Java does. The release that
    /// wraps it in every build fails this, and `Gap::TruncateWraps` goes.
    #[test]
    fn iceberg_cannot_yet_truncate_below_the_minimum() {
        let transform = Transform::Truncate(10);
        for (near, far, java) in [
            (Datum::int(i32::MIN + 8), Datum::int(i32::MIN), Datum::int(i32::MAX - 1)),
            (
                Datum::long(i64::MIN + 8),
                Datum::long(i64::MIN),
                Datum::long(i64::MAX - 1),
            ),
        ] {
            assert!(made(&transform, near.clone()).is_some(), "{near:?}");
            assert!(unmade(&transform, &near).is_none(), "{near:?}");
            let wrapped = (!cfg!(debug_assertions)).then_some(java);
            assert_eq!(
                made(&transform, far.clone()),
                wrapped,
                "iceberg truncates {far:?}: remove Gap::TruncateWraps"
            );
            assert!(unmade(&transform, &far).is_some(), "{far:?}");
        }
    }

    #[test]
    fn an_avro_name_starts_with_a_letter_or_underscore() {
        for name in ["ts_day", "_x", "a1"] {
            assert!(is_avro_name(name), "{name}");
        }
        for name in ["ctx.region", "1a", "", "ünï", "a-b"] {
            assert!(!is_avro_name(name), "{name}");
        }
    }
}
