//! Avro on Kafka, as Confluent frames it: a zero byte, the id of the schema it was written with as four big-endian
//! bytes, then the value in Avro's binary encoding. The schema is the registry's, by that id (`registry`).
//!
//! Reading, a payload is read with the schema its writer named, and each field its source declares is taken from it
//! by name, as the declared type (`io::values::column`): what a payload holds is the writer's to say, and what a
//! pipeline reads is the bundle's. A schema is asked for once per id and kept for as long as the source.
//!
//! Writing, a route's record type is made into an Avro schema through Parquet's columns (`io::parquet::Schema`).
//! Transform writes each row in that schema from the batch (`row`). A Kafka destination registers the schema under
//! `<topic>-value` the first time a row of the route goes to that topic, and frames each row with the schema's id. A
//! file destination writes the rows into container files whose header holds the schema (`container`). The types are
//! written as Parquet writes them:
//!
//! | record | Avro |
//! |---|---|
//! | `bool`, `i64`, `f64`, `str`, `bytes` | `boolean`, `long`, `double`, `string`, `bytes` |
//! | `datetime` | `long`, `timestamp-micros` |
//! | `duration` | `long`, its microseconds |
//! | a variant | `string`: a string variant as itself, any other value as its JSON |
//! | an array, a struct | an `array`, a `record`; an open struct's unclaimed fields its `rest`, a JSON object |
//!
//! Every field is a union with `null`, defaulting to it. A record field's name must be one Avro allows.

pub(crate) mod container;
pub mod registry;
pub(crate) mod row;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::{NamesRef, RecordField, ResolvedSchema};
use apache_avro::types::Value as Avro;
use arrow_schema::{DataType as Arrow, Fields, Schema as ArrowSchema};

use self::registry::{Registry, Unread};
use crate::core::column::DataType;
use crate::core::time::DateTime;
use crate::core::variant::{self, Encoded};
use crate::format::row_value::RowValue;
use crate::io::IoError;
use crate::io::other_keys::{self, Widening};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{AvroRead, AvroWrite, RecordOf, Records, Tls};
use crate::io::values::{self, Value};
use crate::plan::config::OtherKeys;

/// The byte a framed payload starts with.
const MAGIC: u8 = 0;

/// What a framed payload carries before its value: the magic byte and the schema's id.
pub(crate) const HEADER: usize = 5;

/// A writer's schema, by the id a framed payload names it with: its registry's, or the one its source gave the container
/// file it came from.
#[derive(Copy, Clone, PartialEq, Eq, Hash, Debug, serde::Deserialize)]
#[serde(transparent)]
pub struct SchemaId(u32);

impl SchemaId {
    pub const fn new(n: u32) -> SchemaId {
        SchemaId(n)
    }
}

impl std::fmt::Display for SchemaId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// `payload`'s schema id and its value's bytes. Err says why it is not Confluent-framed Avro.
fn unframe(payload: &[u8]) -> Result<(SchemaId, &[u8]), String> {
    match payload {
        [MAGIC, a, b, c, d, value @ ..] => Ok((SchemaId(u32::from_be_bytes([*a, *b, *c, *d])), value)),
        [] => Err("an empty payload, which holds no Avro".to_string()),
        [first, ..] if *first != MAGIC => Err(format!(
            "a payload starting with byte {first:#04x}, not the zero byte Confluent's Avro starts with"
        )),
        _ => Err(format!(
            "a payload of {} bytes, shorter than the 5 Avro's header takes",
            payload.len()
        )),
    }
}

/// `value` written with schema `id`, framed.
pub(crate) fn frame(id: SchemaId, value: &[u8]) -> Vec<u8> {
    [&prefix(id)[..], value].concat()
}

/// What a payload carries before a value written with schema `id`: the magic byte and the id.
pub(crate) fn prefix(id: SchemaId) -> [u8; HEADER] {
    let [a, b, c, d] = id.0.to_be_bytes();
    [MAGIC, a, b, c, d]
}

/// A writer's schema: the schema itself and every named schema it references.
pub struct Parsed {
    schema: Schema,
    referenced: Vec<Schema>,
}

impl Parsed {
    /// `text` and the texts of what it references, which may reference each other.
    pub(crate) fn new(text: &str, referenced: &[String]) -> Result<Parsed, String> {
        let (schema, referenced) = Schema::parse_str_with_list(text, referenced).map_err(|e| e.to_string())?;
        referenced.iter().chain([&schema]).try_for_each(precise)?;
        let parsed = Parsed { schema, referenced };
        match endless(parsed.resolved()?.get_names()) {
            true => Err(concat!(
                "a record that holds itself, directly or through other records, with no union, array or map between, ",
                "so no value of it ends; make one of those fields a union with null"
            )
            .into()),
            false => Ok(parsed),
        }
    }

    /// The schema itself, without what it references.
    #[cfg(test)]
    pub(crate) fn schema(&self) -> &Schema {
        &self.schema
    }

    fn resolved(&self) -> Result<ResolvedSchema<'_>, String> {
        // What it references first: each is resolved against those before it.
        let all = self.referenced.iter().chain(std::iter::once(&self.schema)).collect();
        ResolvedSchema::new_with_schemata(all).map_err(|e| e.to_string())
    }
}

/// Err names a decimal in `schema`, at any depth, whose precision is over `MAX_PRECISION`.
fn precise(schema: &Schema) -> Result<(), String> {
    match schema {
        Schema::Decimal(d) if d.precision > MAX_PRECISION => Err(format!(
            "a decimal of precision {}, past the {MAX_PRECISION} digits a decimal may have",
            d.precision
        )),
        Schema::Record(r) => r.fields.iter().try_for_each(|f| precise(&f.schema)),
        Schema::Array(a) => precise(&a.items),
        Schema::Map(m) => precise(&m.types),
        Schema::Union(u) => u.variants().iter().try_for_each(precise),
        _ => Ok(()),
    }
}

/// Whether a record in `names` holds itself with no union, array or map between: decoding it would never end.
fn endless(names: &NamesRef<'_>) -> bool {
    let mut ended = HashSet::new();
    // A record whose fields hold only records already known to end itself ends. Repeat until no more do; each record
    // left never ends.
    let ends = |ended: &HashSet<_>, f: &RecordField| match resolve(&f.schema, names) {
        Schema::Record(inner) => ended.contains(&inner.name),
        _ => true,
    };
    while let Some((name, _)) = names.iter().find(|(name, s)| {
        !ended.contains(name) && !matches!(s, Schema::Record(r) if !r.fields.iter().all(|f| ends(&ended, f)))
    }) {
        ended.insert(name);
    }
    ended.len() < names.len()
}

/// The schema `id` names, with every schema it references, asked of `registry`.
fn fetch(registry: &Registry, id: SchemaId) -> Result<Parsed, Unread> {
    let text = registry.schema(id)?;
    let mut seen: Vec<(String, i64)> = Vec::new();
    let mut referenced: Vec<String> = Vec::new();
    for r in &text.references {
        fetch_reference(registry, id, r, &mut seen, &mut referenced)?;
    }
    Parsed::new(&text.schema, &referenced).map_err(|e| Unread::Refused(format!("schema {id} does not parse: {e}")))
}

/// Adds `r`'s schema to `referenced` after every schema it references, each subject and version once: the parser
/// resolves each against those before it.
fn fetch_reference(
    registry: &Registry,
    id: SchemaId,
    r: &registry::Reference,
    seen: &mut Vec<(String, i64)>,
    referenced: &mut Vec<String>,
) -> Result<(), Unread> {
    if seen.iter().any(|(s, v)| *s == r.subject && *v == r.version) {
        return Ok(());
    }
    // A bound on the references also bounds the depth.
    if seen.len() == registry::MAX_REFERENCES {
        return Err(Unread::Refused(format!(
            "schema {id} references more than {} schemas",
            registry::MAX_REFERENCES
        )));
    }
    seen.push((r.subject.clone(), r.version));
    let got = registry.version(&r.subject, r.version)?;
    for inner in &got.references {
        fetch_reference(registry, id, inner, seen, referenced)?;
    }
    referenced.push(got.schema);
    Ok(())
}

/// The writers' schemas a registry holds for a source's payloads, by the id each payload is framed with. The source
/// fills it before a payload naming a new id leaves it, and transform decodes with it. It keeps every schema, as a
/// batch on its way may name any, and up to `MAX_REFUSED` refusals (`insert`). A container file's schema is not one of
/// them: it comes with the file's chunks (`RecordChunk::avro_schema`).
#[derive(Default)]
pub struct Writers {
    held: crate::sync::RwLock<Schemas>,
}

#[derive(Default)]
struct Schemas {
    by_id: HashMap<SchemaId, Result<Arc<Parsed>, String>>,
}

/// Its ids: a schema's text is its registry's to show.
impl std::fmt::Debug for Writers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.held.read().by_id.keys()).finish()
    }
}

impl Writers {
    /// Takes `answer` as schema `id`'s. Past `MAX_REFUSED` refusals it forgets them all, so the registry is asked again.
    pub(crate) fn insert(&self, id: SchemaId, answer: Result<Arc<Parsed>, String>) {
        let mut held = self.held.write();
        if answer.is_err() && held.by_id.values().filter(|a| a.is_err()).count() >= MAX_REFUSED {
            held.by_id.retain(|_, a| a.is_ok());
        }
        held.by_id.insert(id, answer);
    }

    /// The entries of every id in `ids`.
    fn of(&self, ids: impl Iterator<Item = SchemaId>) -> HashMap<SchemaId, Result<Arc<Parsed>, String>> {
        let held = self.held.read();
        ids.filter_map(|id| Some((id, held.by_id.get(&id)?.clone()))).collect()
    }
}

/// The most refusals `Writers` keeps, which bounds the memory they take.
const MAX_REFUSED: usize = 1024;

/// How a source asks for the writers' schemas its payloads name: the registry it asks, and where it keeps each answer.
pub struct AvroReader {
    registry: Option<Registry>,
    writers: Arc<Writers>,
}

/// The ids of the schemas `Writers` holds, which it never forgets. A reader of payloads reads this for every payload,
/// so without the writers' lock.
#[derive(Default)]
pub(crate) struct Known(std::collections::HashSet<SchemaId>);

impl Known {
    /// The schema id `payload` names that `writers` holds no entry for yet. `None` for a payload whose schema is
    /// known, or that names none.
    pub(crate) fn unasked(&mut self, writers: &Writers, payload: &[u8]) -> Option<SchemaId> {
        let (id, _) = unframe(payload).ok()?;
        if self.0.contains(&id) {
            return None;
        }
        let held = writers.held.read().by_id.get(&id).map(Result::is_ok);
        if held == Some(true) {
            self.0.insert(id);
        }
        held.is_none().then_some(id)
    }
}

impl AvroReader {
    pub fn new(config: &AvroRead, tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<AvroReader, IoError> {
        Ok(AvroReader {
            registry: (config.registry.as_ref())
                .map(|r| Registry::new(r, tls, secrets))
                .transpose()?,
            writers: config.writers.clone(),
        })
    }

    /// Asks the registry for schema `id`. An error means the registry may answer later, and leaves the schema unasked; a
    /// refusal is kept, and every payload naming it is read as one that does not read.
    pub(crate) fn ask(&mut self, id: SchemaId) -> Result<(), IoError> {
        let answer = match self.registry.as_ref().map(|r| fetch(r, id)) {
            Some(Ok(parsed)) => Ok(Arc::new(parsed)),
            Some(Err(Unread::Refused(why))) => Err(why),
            Some(Err(Unread::Transient(e))) => return Err(e),
            None => Err(format!("schema {id}, which no registry holds")),
        };
        self.writers.insert(id, answer);
        Ok(())
    }
}

/// One field of the record a payload is read into.
struct Field {
    /// The keys of its path, or of the object whose unclaimed fields it is.
    keys: Vec<String>,
    /// Whether it is an object's unclaimed fields: the members no declared field claims.
    unclaimed: bool,
    ty: DataType,
}

/// Payloads decoded into a record's fields: a column for each, in the record's order.
pub(crate) struct Read {
    pub columns: Vec<crate::core::column::Column>,
    /// Each value that is not of its field's type, null in its column: its row, its field's index, and the value
    /// itself.
    pub failed: Vec<(u32, usize, serde_json::Value)>,
    /// Each row whose payload did not read at all, and why. Its every field is null.
    pub unread: Vec<(u32, String)>,
    /// The writer's schema of the last payload that read: what a capture of the source declares from.
    pub newest: Option<Arc<Parsed>>,
}

/// Each of `payloads`, Confluent-framed, read with the writer's schema it names, in `carried` or else in `writers`, into
/// the fields of `record`, each taken by name and as its declared type (`io::values::column`). A payload that does not
/// read is a row of nulls with the reason; a value that is not its field's type is null and failed. Its columns come
/// from `pool`.
pub(crate) fn decode<'p>(
    record: &[(crate::plan::fields::Entry, DataType)],
    writers: &Writers,
    carried: impl Iterator<Item = (SchemaId, Arc<Parsed>)>,
    payloads: impl ExactSizeIterator<Item = &'p [u8]> + Clone,
    pool: &mut crate::core::buffer::BufferPool,
) -> Read {
    let fields: Vec<Field> = (record.iter())
        .map(|(entry, ty)| Field {
            keys: entry.keys(),
            unclaimed: entry.field().is_none(),
            ty: ty.clone(),
        })
        .collect();
    // Each schema once: a batch names few, under many payloads.
    let ids: std::collections::HashSet<SchemaId> = payloads.clone().filter_map(|p| Some(unframe(p).ok()?.0)).collect();
    let mut schemas = writers.of(ids.into_iter());
    schemas.extend(carried.map(|(id, schema)| (id, Ok(schema))));
    let rows = payloads.len();
    // A payload's values may hold far more than its bytes, as a long array of small items: they are held to the
    // budget as they are read, so a batch past it unwinds rather than overruns.
    let _scratch = crate::core::buffer::Scratch::begin(pool.budget());
    let mut columns: Vec<Vec<Value>> = vec![Vec::with_capacity(rows); fields.len()];
    let (mut failed, mut unread, mut newest) = (Vec::new(), Vec::new(), None);
    // One datum reader per schema per batch: building one resolves the schema's names.
    let mut readers: HashMap<SchemaId, Result<(GenericDatumReader<'_>, NamesRef<'_>), String>> = HashMap::new();
    for (row, payload) in payloads.enumerate() {
        match read_one(&fields, &schemas, payload, &mut readers) {
            Ok((id, read)) => {
                newest = Some(id);
                for (f, (column, value)) in columns.iter_mut().zip(read).enumerate() {
                    column.push(value.unwrap_or_else(|unfit| {
                        failed.push((row as u32, f, unfit));
                        Value::Null
                    }));
                }
            }
            Err(why) => {
                unread.push((row as u32, why));
                columns.iter_mut().for_each(|c| c.push(Value::Null));
            }
        }
        crate::core::buffer::check();
    }
    let mut built = Vec::with_capacity(columns.len());
    for (f, (field, values)) in fields.iter().zip(&columns).enumerate() {
        let (column, refused) =
            values::column(pool, &field.ty, values).expect("no declaration names a type no column is built as");
        failed.extend(
            refused
                .into_iter()
                .map(|row| (row as u32, f, values::as_json(&values[row]))),
        );
        built.push(column);
    }
    failed.sort_by_key(|(row, field, _)| (*row, *field));
    Read {
        columns: built,
        failed,
        unread,
        newest: newest.and_then(|id| schemas.get(&id)?.as_ref().ok().cloned()),
    }
}

/// The record's fields of one payload, in their order, and the id of the schema it was read with. A field that is
/// itself a decimal is held to its precision; a decimal nested in an object, to `MAX_PRECISION`. Err is a field that
/// sits under a value that is no object, with that value.
fn read_one<'s>(
    fields: &[Field],
    schemas: &'s HashMap<SchemaId, Result<Arc<Parsed>, String>>,
    payload: &[u8],
    readers: &mut HashMap<SchemaId, Result<(GenericDatumReader<'s>, NamesRef<'s>), String>>,
) -> Result<(SchemaId, Vec<Result<Value, serde_json::Value>>), String> {
    let (id, mut body) = unframe(payload)?;
    let reader = readers.entry(id).or_insert_with(|| {
        let parsed = match schemas.get(&id) {
            Some(Ok(parsed)) => parsed,
            Some(Err(why)) => return Err(why.clone()),
            None => return Err(format!("schema {id}, which the registry has not been asked for")),
        };
        let resolved = parsed.resolved()?;
        let names = resolved.get_names().clone();
        let reader = GenericDatumReader::builder(&parsed.schema)
            .resolved_writer_schemata(resolved)
            .build()
            .map_err(|e| e.to_string())?;
        Ok((reader, names))
    });
    let (reader, names) = reader.as_ref().map_err(String::clone)?;
    let value =
        read_value(reader, &mut body).map_err(|e| format!("an Avro value that does not read with schema {id}: {e}"))?;
    if !body.is_empty() {
        return Err(format!("an Avro value with {} bytes after it", body.len()));
    }
    let parsed = schemas[&id].as_ref().expect("read only with a schema");
    if !matches!(resolve(&parsed.schema, names), Schema::Record(_)) {
        return Err(format!("schema {id} is no record, so it has no fields to read"));
    }
    let read = fields.iter().map(|field| {
        let held = member(&value, &parsed.schema, names, &field.keys);
        match field.unclaimed {
            true => unclaimed(fields, &field.keys, held, names),
            false => match held {
                Ok(Some((value, schema))) => match unwrapped(value, schema, names) {
                    (Avro::Decimal(d), Schema::Decimal(s)) => {
                        Ok(Value::Str(decimal(d.clone().into(), s.precision, s.scale)?))
                    }
                    _ => Ok(to_value(value, schema, names)?),
                },
                Ok(None) => Ok(Value::Null),
                Err((below, value, schema)) => {
                    values::at(&to_value(value, schema, names)?, below).map_err(values::as_json)
                }
            },
        }
    });
    Ok((id, read.collect()))
}

/// A value's bytes as the Avro decoder reads them. Each read checks the memory budget, then fails once decoding has
/// used more than `STACK_ALLOWANCE` of stack, so a value nested too deep fails with an error and does not overflow the
/// stack.
struct Guarded<'r, 'b> {
    bytes: &'r mut &'b [u8],
    /// The stack's address when decoding began.
    base: usize,
}

/// The most stack decoding one value may use.
const STACK_ALLOWANCE: usize = 1024 * 1024;

impl std::io::Read for Guarded<'_, '_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        crate::core::buffer::check();
        if self.base.abs_diff(stack()) > STACK_ALLOWANCE {
            return Err(std::io::Error::other("an Avro value nested too deep"));
        }
        self.bytes.read(buf)
    }
}

/// Decodes the value at the front of `bytes` with `reader` and advances `bytes` past it. It checks the memory budget as
/// it reads, and fails with an error where the value is nested too deep for the stack.
pub(crate) fn read_value(reader: &GenericDatumReader<'_>, bytes: &mut &[u8]) -> apache_avro::AvroResult<Avro> {
    reader.read_value(&mut Guarded { bytes, base: stack() })
}

/// The stack's current address: a local in this function's own frame, so it is never inlined into a caller's.
#[inline(never)]
fn stack() -> usize {
    let here = 0u8;
    std::hint::black_box(&here) as *const u8 as usize
}

/// The members of the object at `keys` that no field of the record claims by its key there, as one object; `held` is
/// what `member` found at `keys`. Null where there are none.
fn unclaimed(
    fields: &[Field],
    keys: &[String],
    held: Held<'_, '_, '_>,
    names: &NamesRef<'_>,
) -> Result<Value, serde_json::Value> {
    let claimed = |name: &str| {
        let under = |f: &&Field| f.keys.len() > keys.len() && f.keys.starts_with(keys);
        fields.iter().filter(under).any(|f| f.keys[keys.len()] == name)
    };
    let (value, schema) = match held {
        Ok(Some((value, schema))) => unwrapped(value, schema, names),
        Ok(None) => return Ok(Value::Null),
        Err((below, value, schema)) => {
            let object = to_value(value, schema, names)?;
            let object = values::at(&object, below).map_err(values::as_json)?;
            return values::rest(&object, claimed).map_err(values::as_json);
        }
    };
    // A map, or any other value that reads as an object, is an object from here on.
    let (Avro::Record(members), Schema::Record(record)) = (value, schema) else {
        return values::rest(&to_value(value, schema, names)?, claimed).map_err(values::as_json);
    };
    let mut out = Vec::new();
    let open = variant::begin_object(&mut out);
    let mut count = 0;
    for ((name, v), field) in members.iter().zip(&record.fields) {
        if claimed(name) || is_null(v) {
            continue;
        }
        variant::put_key(&mut out, name);
        put(v, &field.schema, names, &mut out)?;
        count += 1;
    }
    variant::end(&mut out, open, count);
    Ok(match count {
        0 => Value::Null,
        _ => values::from_variant(Encoded::check(&out)),
    })
}

/// Where a path leads from a value: the member there with its schema, or `None` where a value on the way is null or
/// holds no such member. Err is the value on the way that is neither a record nor a map, with its schema and the keys
/// still to take from it.
type Held<'v, 's, 'p> = Result<Option<(&'v Avro, &'s Schema)>, (&'p [String], &'v Avro, &'s Schema)>;

/// The member of `value` at `path`: at each step a record's field or a map's entry of that name.
fn member<'v, 's, 'p>(
    mut value: &'v Avro,
    mut schema: &'s Schema,
    names: &NamesRef<'s>,
    path: &'p [String],
) -> Held<'v, 's, 'p> {
    for (taken, key) in path.iter().enumerate() {
        (value, schema) = unwrapped(value, schema, names);
        let below = match (value, schema) {
            (Avro::Record(members), Schema::Record(record)) => {
                (record.lookup.get(key)).and_then(|&at| Some((&members.get(at)?.1, &record.fields[at].schema)))
            }
            (Avro::Map(entries), Schema::Map(map)) => entries.get(key).map(|v| (v, &*map.types)),
            (Avro::Null, _) => None,
            _ => return Err((&path[taken..], value, schema)),
        };
        let Some(below) = below else {
            return Ok(None);
        };
        (value, schema) = below;
    }
    Ok(Some((value, schema)))
}

/// `value` and its schema, through any union and named reference: what the value is.
fn unwrapped<'v, 's>(mut value: &'v Avro, schema: &'s Schema, names: &NamesRef<'s>) -> (&'v Avro, &'s Schema) {
    let mut schema = resolve(schema, names);
    while let (Avro::Union(i, inner), Schema::Union(u)) = (value, schema) {
        let Some(s) = u.variants().get(*i as usize) else {
            break;
        };
        (value, schema) = (inner, resolve(s, names));
    }
    (value, schema)
}

/// `schema`, or the schema it names.
fn resolve<'s>(schema: &'s Schema, names: &NamesRef<'s>) -> &'s Schema {
    match schema {
        Schema::Ref { name } => names.get(name).copied().unwrap_or(schema),
        other => other,
    }
}

/// An Avro value as a source's value: a record or a map is an object, a union the value it holds. Err is the text of
/// a decimal with more than `MAX_PRECISION` digits, or says how many bits a decimal too long to spell has.
fn to_value(value: &Avro, schema: &Schema, names: &NamesRef<'_>) -> Result<Value, String> {
    let schema = resolve(schema, names);
    Ok(match value {
        Avro::Union(i, inner) => match schema {
            Schema::Union(u) => u
                .variants()
                .get(*i as usize)
                .map_or(Ok(Value::Null), |s| to_value(inner, s, names))?,
            _ => to_value(inner, &Schema::Null, names)?,
        },
        Avro::Array(items) => {
            let item = match schema {
                Schema::Array(a) => &*a.items,
                _ => &Schema::Null,
            };
            let items: Result<_, _> = items.iter().map(|v| to_value(v, item, names)).collect();
            Value::Array(items?)
        }
        Avro::Record(_) | Avro::Map(_) | Avro::Duration(_) => {
            let mut out = Vec::new();
            put(value, schema, names, &mut out)?;
            values::from_variant(Encoded::check(&out))
        }
        Avro::Null => Value::Null,
        Avro::Boolean(b) => Value::Bool(*b),
        Avro::Int(i) => Value::Int(*i as i64),
        Avro::Long(i) => Value::Int(*i),
        Avro::Float(f) => Value::Float(*f as f64),
        Avro::Double(f) => Value::Float(*f),
        Avro::Bytes(b) | Avro::Fixed(_, b) => Value::Bytes(b.clone()),
        Avro::String(s) | Avro::Enum(_, s) => Value::Str(s.clone()),
        Avro::Uuid(u) => Value::Str(u.as_hyphenated().to_string()),
        Avro::Decimal(d) => {
            let scale = if let Schema::Decimal(s) = schema { s.scale } else { 0 };
            Value::Str(decimal(d.clone().into(), MAX_PRECISION, scale)?)
        }
        Avro::BigDecimal(d) => Value::Str(d.to_string()),
        Avro::Date(days) => Value::Time(*days as i64 * MICROS_PER_DAY),
        Avro::TimeMillis(ms) => Value::Duration(*ms as i64 * 1000),
        Avro::TimeMicros(us) => Value::Duration(*us),
        Avro::TimestampMillis(ms) | Avro::LocalTimestampMillis(ms) => Value::Time(ms.saturating_mul(1000)),
        Avro::TimestampMicros(us) | Avro::LocalTimestampMicros(us) => Value::Time(*us),
        Avro::TimestampNanos(ns) | Avro::LocalTimestampNanos(ns) => Value::Time(ns.div_euclid(1000)),
    })
}

const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;

/// The most digits a schema may give a decimal. A decimal's text is at least its scale long and its scale is at most
/// its precision, so this bounds the text.
const MAX_PRECISION: usize = 1000;

/// How deep `fields_of` follows nested records before it declares one whole, as a variant.
const NESTED_RECORDS: usize = 64;

/// The fields `writer`'s schema declares, as a source declares them: each leaf of its record, a nested record's
/// named with dots, each typed as `to_value` reads it. A record nested in itself, or past `NESTED_RECORDS`, is one
/// variant field. Empty for a schema that is no record.
pub(crate) fn fields_of(writer: &Parsed) -> Vec<crate::heartbeat::AvroField> {
    let Ok(resolved) = writer.resolved() else {
        return Vec::new();
    };
    let names = resolved.get_names();
    let mut out = Vec::new();
    if let Schema::Record(record) = resolve(&writer.schema, names) {
        leaves(record, "", names, &mut vec![&record.name], &mut out);
    }
    out
}

/// `record`'s leaves into `out`; `within` is every record from the root down to it.
fn leaves<'s>(
    record: &'s apache_avro::schema::RecordSchema,
    prefix: &str,
    names: &NamesRef<'s>,
    within: &mut Vec<&'s apache_avro::schema::Name>,
    out: &mut Vec<crate::heartbeat::AvroField>,
) {
    for field in &record.fields {
        let name = format!("{prefix}{}", field.name);
        match present(&field.schema, names) {
            Some(Schema::Record(inner)) if within.len() <= NESTED_RECORDS && !within.contains(&&inner.name) => {
                within.push(&inner.name);
                leaves(inner, &format!("{name}."), names, within, out);
                within.pop();
            }
            _ => out.push(crate::heartbeat::AvroField {
                name,
                avro_type: spelled(&field.schema),
                suggested: suggested(&field.schema, names).spell(),
            }),
        }
    }
}

/// What `schema` holds where it holds anything: itself, or the one schema a union holds beside `null`.
fn present<'s>(schema: &'s Schema, names: &NamesRef<'s>) -> Option<&'s Schema> {
    match resolve(schema, names) {
        Schema::Null => None,
        Schema::Union(u) => match u
            .variants()
            .iter()
            .filter(|v| !matches!(v, Schema::Null))
            .collect::<Vec<_>>()[..]
        {
            [only] => present(only, names),
            _ => Some(resolve(schema, names)),
        },
        other => Some(other),
    }
}

/// The type a value of `schema` reads as (`to_value`).
fn suggested(schema: &Schema, names: &NamesRef<'_>) -> DataType {
    match present(schema, names) {
        Some(Schema::Boolean) => DataType::Bool,
        Some(Schema::Int | Schema::Long) => DataType::I64,
        Some(Schema::Float | Schema::Double) => DataType::F64,
        Some(Schema::Bytes | Schema::Fixed(_)) => DataType::Bytes,
        Some(Schema::String | Schema::Enum(_) | Schema::Uuid(_) | Schema::Decimal(_) | Schema::BigDecimal) => {
            DataType::Str
        }
        Some(
            Schema::Date
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos,
        ) => DataType::DateTime,
        Some(Schema::TimeMillis | Schema::TimeMicros) => DataType::Duration,
        Some(Schema::Array(a)) => DataType::Array(Box::new(suggested(&a.items, names))),
        // A map, a record `fields_of` declares whole, a union of several, a duration: an object, or a shape only
        // the value knows.
        _ => DataType::Variant,
    }
}

/// `schema` as its schema spells it, briefly: `long`, `long (timestamp-millis)`, `union[null, string]`.
fn spelled(schema: &Schema) -> String {
    let logical = |base: &str, logical: &str| format!("{base} ({logical})");
    match schema {
        Schema::Null => "null".into(),
        Schema::Boolean => "boolean".into(),
        Schema::Int => "int".into(),
        Schema::Long => "long".into(),
        Schema::Float => "float".into(),
        Schema::Double => "double".into(),
        Schema::Bytes => "bytes".into(),
        Schema::String => "string".into(),
        Schema::Array(a) => format!("array<{}>", spelled(&a.items)),
        Schema::Map(m) => format!("map<{}>", spelled(&m.types)),
        Schema::Union(u) => {
            let each: Vec<String> = u.variants().iter().map(spelled).collect();
            format!("union[{}]", each.join(", "))
        }
        Schema::Record(r) => r.name.name().to_string(),
        Schema::Enum(e) => e.name.name().to_string(),
        Schema::Fixed(f) => f.name.name().to_string(),
        Schema::Ref { name } => name.name().to_string(),
        Schema::Decimal(_) => logical("bytes", "decimal"),
        Schema::BigDecimal => logical("bytes", "big-decimal"),
        Schema::Uuid(_) => logical("string", "uuid"),
        Schema::Date => logical("int", "date"),
        Schema::TimeMillis => logical("int", "time-millis"),
        Schema::TimeMicros => logical("long", "time-micros"),
        Schema::TimestampMillis => logical("long", "timestamp-millis"),
        Schema::TimestampMicros => logical("long", "timestamp-micros"),
        Schema::TimestampNanos => logical("long", "timestamp-nanos"),
        Schema::LocalTimestampMillis => logical("long", "local-timestamp-millis"),
        Schema::LocalTimestampMicros => logical("long", "local-timestamp-micros"),
        Schema::LocalTimestampNanos => logical("long", "local-timestamp-nanos"),
        Schema::Duration(_) => logical("fixed", "duration"),
    }
}

/// An Avro value in `core::variant`'s encoding, as `to_value` reads each kind. A null member of a record or map is
/// no entry. Err as `to_value`'s.
fn put(value: &Avro, schema: &Schema, names: &NamesRef<'_>, out: &mut Vec<u8>) -> Result<(), String> {
    // What a part of the value is read under where the schema does not say: nothing a decoded value can meet, since
    // it was decoded with this schema, but a mismatch reads on rather than failing the row.
    let any = Schema::Null;
    let schema = resolve(schema, names);
    match value {
        Avro::Union(i, inner) => {
            let s = match schema {
                Schema::Union(u) => u.variants().get(*i as usize).unwrap_or(&any),
                _ => &any,
            };
            put(inner, s, names, out)?;
        }
        Avro::Record(members) => {
            let open = variant::begin_object(out);
            let mut count = 0;
            for (i, (name, v)) in members.iter().enumerate() {
                if is_null(v) {
                    continue;
                }
                let s = match schema {
                    Schema::Record(r) => r.fields.get(i).map_or(&any, |f| &f.schema),
                    _ => &any,
                };
                variant::put_key(out, name);
                put(v, s, names, out)?;
                count += 1;
            }
            variant::end(out, open, count);
        }
        Avro::Map(entries) => {
            // In key order: a map's own is its encoder's, and the same value is then always the same bytes.
            let mut sorted: Vec<_> = entries.iter().filter(|(_, v)| !is_null(v)).collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let s = match schema {
                Schema::Map(m) => &*m.types,
                _ => &any,
            };
            let open = variant::begin_object(out);
            for (key, v) in &sorted {
                variant::put_key(out, key);
                put(v, s, names, out)?;
            }
            variant::end(out, open, sorted.len());
        }
        Avro::Array(items) => {
            let s = match schema {
                Schema::Array(a) => &*a.items,
                _ => &any,
            };
            let open = variant::begin_array(out);
            for item in items {
                put(item, s, names, out)?;
            }
            variant::end(out, open, items.len());
        }
        Avro::Duration(d) => {
            let open = variant::begin_object(out);
            for (key, n) in [
                ("months", u32::from(d.months())),
                ("days", u32::from(d.days())),
                ("millis", u32::from(d.millis())),
            ] {
                variant::put_key(out, key);
                variant::put_i64(out, n as i64);
            }
            variant::end(out, open, 3);
        }
        scalar => match to_value(scalar, schema, names)? {
            Value::Null => variant::put_null(out),
            Value::Bool(b) => variant::put_bool(out, b),
            Value::Int(i) => variant::put_i64(out, i),
            Value::Float(f) => variant::put_f64(out, f),
            Value::Str(s) => variant::put_str(out, &s),
            Value::Bytes(b) => variant::put_bytes(out, &b),
            Value::Time(t) => variant::put_datetime(out, t),
            Value::Duration(d) => variant::put_duration(out, d),
            Value::Json(_) | Value::Array(_) => unreachable!("a container is put above"),
        },
    }
    Ok(())
}

fn is_null(value: &Avro) -> bool {
    match value {
        Avro::Null => true,
        Avro::Union(_, inner) => is_null(inner),
        _ => false,
    }
}

/// A decimal's text, exact: `unscaled` over ten to the `scale`. Err is the text of a decimal with more digits than
/// `precision`, or says how many bits a decimal too long to spell has.
fn decimal(unscaled: num_bigint::BigInt, precision: usize, scale: usize) -> Result<String, String> {
    // Ten to the `precision` is below two to the `4 * precision`, so a value of more bits is refused unspelled.
    if unscaled.bits() > 4 * precision as u64 {
        return Err(format!("a decimal of {} bits", unscaled.bits()));
    }
    let digits = format!("{:0>width$}", unscaled.magnitude(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let negative = unscaled.sign() == num_bigint::Sign::Minus;
    let (sign, point) = (if negative { "-" } else { "" }, if scale == 0 { "" } else { "." });
    let text = format!("{sign}{whole}{point}{fraction}");
    match digits.trim_start_matches('0').len() > precision {
        true => Err(text),
        false => Ok(text),
    }
}

/// Why `name` cannot name an Avro field, if it cannot: Avro's names are a letter or `_`, then letters, digits and `_`.
fn refuse_name(name: &str) -> Option<String> {
    let mut chars = name.chars();
    let starts = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    (!starts || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')).then(|| {
        format!("`{name}` is no Avro name: it starts with a letter or `_`, and holds only letters, digits and `_`")
    })
}

/// A route's record, as Parquet's columns, as an Avro record schema's text. Err names a field Avro cannot name.
pub(crate) fn schema_of(arrow: &ArrowSchema) -> Result<String, String> {
    let mut taken = Vec::new();
    let record = record_of(arrow.fields(), "Row", &mut taken)?;
    Ok(record.to_string())
}

fn record_of(fields: &Fields, name: &str, taken: &mut Vec<String>) -> Result<serde_json::Value, String> {
    let mut unique = name.to_string();
    let mut n = 1;
    while taken.contains(&unique) {
        n += 1;
        unique = format!("{name}{n}");
    }
    taken.push(unique.clone());
    let mut members = Vec::with_capacity(fields.len());
    for f in fields {
        if let Some(why) = refuse_name(f.name()) {
            return Err(why);
        }
        let ty = type_of(f.data_type(), &format!("{unique}_{}", f.name()), taken)?;
        members.push(serde_json::json!({ "name": f.name(), "type": nullable(ty), "default": null }));
    }
    Ok(serde_json::json!({ "type": "record", "name": unique, "fields": members }))
}

fn nullable(ty: serde_json::Value) -> serde_json::Value {
    if ty == "null" {
        ty
    } else {
        serde_json::json!(["null", ty])
    }
}

fn type_of(arrow: &Arrow, name: &str, taken: &mut Vec<String>) -> Result<serde_json::Value, String> {
    Ok(match arrow {
        Arrow::Null => "null".into(),
        Arrow::Boolean => "boolean".into(),
        Arrow::Int64 => "long".into(),
        Arrow::Float64 => "double".into(),
        Arrow::Utf8 => "string".into(),
        Arrow::Binary => "bytes".into(),
        Arrow::Timestamp(..) => serde_json::json!({ "type": "long", "logicalType": "timestamp-micros" }),
        Arrow::List(item) => {
            serde_json::json!({ "type": "array", "items": nullable(type_of(item.data_type(), name, taken)?) })
        }
        Arrow::Struct(fields) => record_of(fields, name, taken)?,
        other => unreachable!("`io::parquet::Schema` cuts no {other} column"),
    })
}

/// How a Kafka destination frames the rows transform wrote as Avro (`row`): the registry it registers each record
/// type's schema with, and the id each schema took under each topic. Under `each`, a row arrives as one variant and is
/// written here, with its record type widened by its keys (`other_keys::Widening`); each widening is a schema of its
/// own, registered the first time a row of that schema goes to a topic.
pub(crate) struct AvroWriter {
    registry: Registry,
    /// Each distinct schema's text, as it is registered.
    texts: Vec<String>,
    /// By whose record type it is: its schema's place in `texts`, or why Avro cannot write it.
    routes: HashMap<RecordOf, Result<usize, String>>,
    /// Under `each`, by whose record type it is: its widening, and each of its versions' places in `texts`.
    widenings: HashMap<RecordOf, RouteWidening>,
    /// By place in `texts` and topic: the id, or why the registry refused it there.
    ids: HashMap<(usize, String), Result<SchemaId, String>>,
}

impl AvroWriter {
    /// A writer for the record types the destination writes (`CompiledTopology::records`), registering with `config`'s
    /// registry.
    pub(crate) fn new(
        config: &AvroWrite,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        records: Option<&Records>,
    ) -> Result<AvroWriter, IoError> {
        let mut writer = AvroWriter {
            registry: Registry::new(&config.registry, tls, secrets)?,
            texts: Vec::new(),
            routes: HashMap::new(),
            widenings: HashMap::new(),
            ids: HashMap::new(),
        };
        for (&of, written) in records.into_iter().flatten() {
            let record = &written.record;
            if config.other_keys == OtherKeys::Each {
                let widening = Widening::new(record, schema_of_widened);
                let route_widening = RouteWidening {
                    record: record.clone(),
                    widening,
                    places: HashMap::new(),
                };
                writer.widenings.insert(of, route_widening);
                continue;
            }
            let at =
                row::RowSchema::of(record, &config.other_keys).map(|schema| place(&mut writer.texts, schema.text()));
            writer.routes.insert(of, at);
        }
        Ok(writer)
    }

    /// `value`, a row of the record type `of` as transform wrote it: in Avro's binary encoding, or under `each` as one
    /// variant. Returns the row in Avro's binary encoding and the place of its schema, which under `each` is the record
    /// type widened by the row's keys. Err is why the row is refused.
    pub(crate) fn encoded<'v>(
        &mut self,
        of: Option<RecordOf>,
        value: &'v [u8],
    ) -> Result<(usize, std::borrow::Cow<'v, [u8]>), String> {
        let Some(RouteWidening {
            record,
            widening,
            places,
        }) = of.and_then(|of| self.widenings.get_mut(&of))
        else {
            return match of.and_then(|of| self.routes.get(&of)) {
                Some(Ok(at)) => Ok((*at, std::borrow::Cow::Borrowed(value))),
                Some(Err(why)) => Err(why.clone()),
                None => Err("this row's record type cannot be written as Avro".to_string()),
            };
        };
        let row = Encoded::check(value);
        let keys = other_keys::keys_of(record, row);
        let keys = keys.iter().map(|(p, k)| (p.as_str(), k.as_str()));
        let (version, schema) = widening.take(keys, |w| Ok(schema_of_widened(w)?))?;
        let written = schema.write(RowValue::Variant(row), DateTime::now().as_micros())?;
        let at = *places
            .entry(version)
            .or_insert_with(|| place(&mut self.texts, schema.text()));
        Ok((at, std::borrow::Cow::Owned(written)))
    }

    /// Whether the schema at `at` is registered for `topic`, or refused there, so `register` would not ask the registry.
    pub(crate) fn registered(&self, topic: &str, at: usize) -> bool {
        self.ids.contains_key(&(at, topic.to_string()))
    }

    /// Makes sure the schema at `at` is registered for `topic`. An error means the registry may answer later; a refusal is
    /// kept, and every row of that schema to that topic is refused for it.
    pub(crate) fn register(&mut self, topic: &str, at: usize) -> Result<(), IoError> {
        let key = (at, topic.to_string());
        if self.ids.contains_key(&key) {
            return Ok(());
        }
        // Its own text, not its canonical form, which leaves out the logical types and defaults.
        let id = match self.registry.register(&subject(topic), &self.texts[at]) {
            Ok(id) => Ok(id),
            Err(Unread::Refused(why)) => Err(why),
            Err(Unread::Transient(e)) => return Err(e),
        };
        self.ids.insert(key, id);
        Ok(())
    }

    /// `value`, a row in Avro's binary encoding of the schema at `at`, framed for `topic` once `register` has
    /// registered that schema there. Err is why the row is refused.
    pub(crate) fn framed(&self, topic: &str, at: usize, value: &[u8]) -> Result<Vec<u8>, String> {
        match self.ids.get(&(at, topic.to_string())) {
            Some(Ok(id)) => Ok(frame(*id, value)),
            Some(Err(why)) => Err(why.clone()),
            None => unreachable!("registered for its topic before it is framed"),
        }
    }
}

/// A route's record widening under `each`, and each of its versions' places in the writer's schema texts.
struct RouteWidening {
    record: DataType,
    widening: Widening<row::RowSchema>,
    /// By version of the widening.
    places: HashMap<usize, usize>,
}

/// The place of the schema `text` in `texts`: routes whose record types make one schema share its registration.
fn place(texts: &mut Vec<String>, text: &str) -> usize {
    (texts.iter().position(|t| t == text)).unwrap_or_else(|| {
        texts.push(text.to_string());
        texts.len() - 1
    })
}

/// The schema of a route's record widened by its keys (`OtherKeys::Each`); Err for a record that writes nothing yet.
fn schema_of_widened(widened: &DataType) -> Result<row::RowSchema, String> {
    match other_keys::writes_nothing(widened) {
        true => Err(other_keys::NOTHING.to_string()),
        false => row::RowSchema::of(widened, &OtherKeys::Each),
    }
}

/// The subject a topic's values are registered under: Confluent's topic name strategy.
fn subject(topic: &str) -> String {
    format!("{topic}-value")
}

#[cfg(test)]
mod tests;
