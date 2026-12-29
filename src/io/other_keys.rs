//! A destination whose other keys are `OtherKeys::Each` writes each key an open struct holds that no field declares as
//! a variant column of its own, named by the key, which a destination with no variant type writes as a string. The
//! destination keeps the keys it has seen, and the record it writes is the route's record widened by them (`widened`):
//! each open struct holds a variant field for each of its keys, after its own fields. A row that brings a key not seen
//! before widens it once more (`Widening`), and the writer takes the wider record through the path it already has for a
//! record that gains a field.
//!
//! ```mermaid
//! flowchart LR
//!   row["a row"] --> keys["its other keys, at each open struct"]
//!   keys -->|all seen| write["written with the current record"]
//!   keys -->|one is new| widen["the record widened by it"]
//!   widen --> file["a file: the next opens with the new column"]
//!   widen --> table["a table: the column is added first"]
//!   widen --> stream["a stream: the wider schema is registered"]
//!   file & table & stream --> write
//! ```
//!
//! A column, once added, stays: the record only widens. Its cost is a file closed early, a table commit or a schema
//! registration for each new key, and a table that keeps every key it was ever sent as a column.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::core::column::DataType;
use crate::core::variant::{self, Encoded, Value};
use crate::format::row_value::RowValue;
use crate::io::files::{FileRow, Partition, Refused, admit_line};
use crate::io::parquet::{OTHER_KEYS, at};
use crate::io::{IoError, OwnedRecord};
use crate::plan::config::{OtherKeys, Payload};
use crate::sync::Mutex;

/// The keys a destination has seen, at each open struct by its path (`parquet::at`, `[]` for a list's element), each
/// in the order it first arrived.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seen {
    at: Vec<(String, Vec<String>)>,
}

impl Seen {
    /// The keys seen at the open struct at `path`.
    pub(crate) fn keys(&self, path: &str) -> &[String] {
        (self.at.iter().find(|(p, _)| p == path)).map_or(&[], |(_, keys)| keys)
    }

    /// Adds `key` at `path`. True if it is new there; false if it was added there already, or is never written: a
    /// `__` key of the record itself, or one named `OTHER_KEYS`.
    pub(crate) fn add(&mut self, path: &str, key: &str) -> bool {
        if (path.is_empty() && crate::plan::tree::is_internal(key))
            || key == OTHER_KEYS
            || self.keys(path).iter().any(|k| k == key)
        {
            return false;
        }
        match self.at.iter_mut().find(|(p, _)| p == path) {
            Some((_, keys)) => keys.push(key.to_string()),
            None => self.at.push((path.to_string(), vec![key.to_string()])),
        }
        true
    }
}

/// `record`, each open struct holding a variant field for each key `seen` holds at it, after its own fields.
pub(crate) fn widened(record: &DataType, seen: &Seen) -> DataType {
    fn widen(ty: &DataType, seen: &Seen, path: &str) -> DataType {
        match ty {
            DataType::Array(element) => DataType::Array(Box::new(widen(element, seen, &format!("{path}[]")))),
            DataType::Struct(fields, open) => {
                let mut fields: Vec<(String, DataType)> = (fields.iter())
                    .map(|(name, t)| (name.clone(), widen(t, seen, &at(path, name))))
                    .collect();
                if *open {
                    fields.extend(seen.keys(path).iter().map(|key| (key.clone(), DataType::Variant)));
                }
                DataType::Struct(fields, *open)
            }
            other => other.clone(),
        }
    }
    widen(record, seen, "")
}

/// Each other key of `value`, a row of `record` as one variant, by the path of the open struct that holds it: a member
/// of an object at an open struct that no field of it names.
pub(crate) fn keys_of_variant<'v>(record: &DataType, value: Encoded<'v>, found: &mut impl FnMut(&str, &'v str)) {
    fn walk<'v>(ty: &DataType, value: Encoded<'v>, path: &str, found: &mut impl FnMut(&str, &'v str)) {
        match (ty, variant::read(value)) {
            (DataType::Array(element), Value::Array(items)) => {
                let path = format!("{path}[]");
                for item in items {
                    walk(element, item, &path, found);
                }
            }
            (DataType::Struct(fields, open), Value::Object(entries)) => {
                for (key, member) in entries {
                    match fields.iter().find(|(name, _)| name == key) {
                        Some((name, t)) => walk(t, member, &at(path, name), found),
                        None if *open && !matches!(variant::read(member), Value::Null) => found(path, key),
                        None => {}
                    }
                }
            }
            _ => {}
        }
    }
    walk(record, value, "", found)
}

/// How long a refused set of new keys stays refused without a new build.
const RETRY_REFUSED: Duration = Duration::from_secs(5 * 60);

/// A destination's record, widened as keys arrive, and what its writer builds of each widening: a file's schema, a
/// stream's registered schema. One per record type the destination writes.
pub(crate) struct Widening<T> {
    record: DataType,
    seen: Seen,
    /// Built from the record widened by `seen`; Err where it cannot be written, which the next new key may change, or
    /// where the build still waits.
    current: Result<Arc<T>, Refused>,
    /// How many times it has widened.
    version: usize,
    /// Each set of new keys a build refused. A row whose new keys include every key of a set is refused again
    /// without a build until `RETRY_REFUSED` has passed since the refusal, whatever the reason, so the table is asked
    /// once in that time.
    refused: Vec<Refusal>,
}

/// A set of new keys, each by its open struct's path, that a build refused, with why and the time the refusal ends.
struct Refusal {
    keys: Vec<(String, String)>,
    why: Refused,
    until: Instant,
}

impl<T> Widening<T> {
    /// `record` before any key arrives, built by `build`.
    pub(crate) fn new(record: &DataType, build: impl FnOnce(&DataType) -> Result<T, Refused>) -> Widening<T> {
        let seen = Seen::default();
        Widening {
            current: build(&widened(record, &seen)).map(Arc::new),
            record: record.clone(),
            seen,
            version: 0,
            refused: Vec::new(),
        }
    }

    /// The record's schema as it is now, and how many times it has widened.
    pub(crate) fn current(&self) -> Result<(usize, Arc<T>), Refused> {
        (self.current.clone()).map(|schema| (self.version, schema))
    }

    /// What a row whose other keys are `keys`, each by its open struct's path, is written with: the current schema, or
    /// one built by `build` from the record widened by the keys not seen before. Err is why the row is refused: the
    /// record widened by its keys cannot be written; its new keys are not added, and are refused again without a build
    /// until `RETRY_REFUSED` has passed (`refused`).
    pub(crate) fn take<'k>(
        &mut self,
        keys: impl IntoIterator<Item = (&'k str, &'k str)>,
        build: impl FnOnce(&DataType) -> Result<T, Refused>,
    ) -> Result<(usize, Arc<T>), Refused> {
        let mut seen = self.seen.clone();
        let mut new = Vec::new();
        for (path, key) in keys {
            if seen.add(path, key) {
                new.push((path.to_string(), key.to_string()));
            }
        }
        if new.is_empty() && !matches!(self.current, Err(Refused::Waits(_))) {
            return self.current();
        }
        let now = Instant::now();
        self.refused.retain(|r| now < r.until);
        if let Some(r) = (self.refused.iter()).find(|r| r.keys.iter().all(|k| new.contains(k))) {
            return Err(r.why.clone());
        }
        let schema = match build(&widened(&self.record, &seen)) {
            Ok(schema) => Arc::new(schema),
            Err(waits @ Refused::Waits(_)) => return Err(waits),
            Err(why) => {
                self.refused.push(Refusal {
                    keys: new,
                    why: why.clone(),
                    until: now + RETRY_REFUSED,
                });
                return Err(why);
            }
        };
        self.seen = seen;
        self.current = Ok(schema.clone());
        self.version += 1;
        Ok((self.version, schema))
    }
}

/// A file format's parts as its record types widen: each part one schema its files are written with. Part `i` is the
/// `i`th record type's at first; a widening adds a part, and that record type's rows go to the new part from then on,
/// so a file never changes its columns. A part a file was opened with stays until the destination ends.
pub(crate) struct Parts<T> {
    held: Mutex<Held<T>>,
}

struct Held<T> {
    /// Every part's schema, or why its record type cannot be written yet.
    schemas: Vec<Result<Arc<T>, Refused>>,
    /// Each record type's widening and the part its rows go to now; `None` for a destination that widens nothing.
    types: Vec<Option<(Widening<T>, usize)>>,
}

impl<T> Parts<T> {
    /// One part for each of `records`, built by `build`; each widens as keys arrive when `widens`.
    pub(crate) fn new(
        records: &[&DataType],
        widens: bool,
        mut build: impl FnMut(&DataType) -> Result<T, Refused>,
    ) -> Parts<T> {
        let mut schemas = Vec::with_capacity(records.len());
        let mut types = Vec::with_capacity(records.len());
        for (part, record) in records.iter().enumerate() {
            match widens {
                true => {
                    let widening = Widening::new(record, &mut build);
                    schemas.push(widening.current.clone());
                    types.push(Some((widening, part)));
                }
                false => {
                    schemas.push(build(record).map(Arc::new));
                    types.push(None);
                }
            }
        }
        Parts {
            held: Mutex::new(Held { schemas, types }),
        }
    }

    /// One part for each of `schemas`, which never widen.
    pub(crate) fn fixed(schemas: Vec<T>) -> Parts<T> {
        Parts {
            held: Mutex::new(Held {
                types: schemas.iter().map(|_| None).collect(),
                schemas: schemas.into_iter().map(|s| Ok(Arc::new(s))).collect(),
            }),
        }
    }

    /// The number of record types: the parts a partition names before any widening.
    pub(crate) fn types(&self) -> usize {
        self.held.lock().types.len()
    }

    /// Part `part`'s schema. Err where its record type cannot be written yet, or no such part exists.
    pub(crate) fn schema(&self, part: usize) -> Result<Arc<T>, Refused> {
        let held = self.held.lock();
        match held.schemas.get(part) {
            Some(schema) => schema.clone(),
            None => Err(format!("there is no part {part}, of {} parts", held.schemas.len()).into()),
        }
    }

    /// The part a row of record type `record` is written to, and its schema: under widening, the record type's newest
    /// part, after a widening by the row's `keys` not seen before (`Widening::take`), each by its open struct's path.
    /// Err is why the row is refused.
    pub(crate) fn place(
        &self,
        record: usize,
        keys: &[(String, String)],
        build: impl FnOnce(&DataType) -> Result<T, Refused>,
    ) -> Result<(usize, Arc<T>), Refused> {
        let mut held = self.held.lock();
        let held = &mut *held;
        let Some(of) = held.types.get_mut(record) else {
            return Err(format!("there is no record type {record}, of {}", held.types.len()).into());
        };
        let Some((widening, part)) = of else {
            return Ok((record, held.schemas[record].clone()?));
        };
        let before = widening.version;
        let (version, schema) = widening.take(keys.iter().map(|(p, k)| (p.as_str(), k.as_str())), build)?;
        if version != before {
            held.schemas.push(Ok(schema.clone()));
            *part = held.schemas.len() - 1;
        }
        Ok((*part, schema))
    }

    /// The part a row of record type `record` is written to, and its schema, as `place` gives them once no key of
    /// `keys` is new. Err is `Refused::Waits` when one is.
    pub(crate) fn current(&self, record: usize, keys: &[(String, String)]) -> Result<(usize, Arc<T>), Refused> {
        let waits = "there is no column yet for a key of the row";
        self.place(record, keys, |_| Err(Refused::Waits(waits.to_string())))
    }

    /// Widens record type `record` by `keys`, so that `place` takes a row with them, or says why it cannot. `build`
    /// may wait on the network: rows are placed meanwhile. Only one call at a time. Err is what `build` still waits
    /// for.
    pub(crate) fn widen(
        &self,
        record: usize,
        keys: &[(String, String)],
        build: impl FnOnce(&DataType) -> Result<T, Refused>,
    ) -> Result<(), IoError> {
        let mut wider = None;
        let _ = self.place(record, keys, |widened| {
            wider = Some(widened.clone());
            Err(Refused::Waits(String::new()))
        });
        let Some(wider) = wider else { return Ok(()) };
        let built = build(&wider);
        match self.place(record, keys, |_| built) {
            Err(Refused::Waits(why)) => Err(IoError::transient(why)),
            _ => Ok(()),
        }
    }
}

/// The other keys of `value`, a row of `record` as one variant, as `Parts::place` takes them.
pub(crate) fn keys_of(record: &DataType, value: Encoded<'_>) -> Vec<(String, String)> {
    let mut keys = Vec::new();
    keys_of_variant(record, value, &mut |path, key| {
        keys.push((path.to_string(), key.to_string()))
    });
    keys
}

/// Why a row of a record type with no field, which brings no other key, is refused.
pub(crate) const NOTHING: &str =
    "the record declares no field, and the row holds no other key, so there is nothing to write";

/// Whether `record`, widened, has no field at its root: under `each`, a record with none before any key arrives.
pub(crate) fn writes_nothing(record: &DataType) -> bool {
    matches!(record, DataType::Struct(fields, _) if fields.is_empty())
}

/// A row format's parts, Avro's or CSV's: one schema `T` for each part. Under `each` a row arrives from transform as
/// one variant, its keys all its own (`RowValue::write_variant`), and is written here with its record type's newest
/// part; otherwise transform wrote it whole, with its part's schema.
pub(crate) struct RowParts<T> {
    parts: Parts<T>,
    /// Under `each`, each record type.
    records: Option<Vec<DataType>>,
    /// What each row was written as on transform.
    payload: Payload,
}

impl<T> RowParts<T> {
    /// A part for each of `records`, built by `build` with its other keys as `other_keys` says. Err is why one of the
    /// record types cannot be written.
    pub(crate) fn new(
        records: &[&DataType],
        other_keys: &OtherKeys,
        payload: Payload,
        build: impl Fn(&DataType, &OtherKeys) -> Result<T, String>,
    ) -> Result<RowParts<T>, String> {
        let each = *other_keys == OtherKeys::Each;
        let parts = Parts::new(records, each, |record| match each && writes_nothing(record) {
            true => Err(NOTHING.to_string().into()),
            false => Ok(build(record, other_keys)?),
        });
        // A record type with no field writes once its first key arrives.
        for (part, record) in records.iter().enumerate() {
            if !(each && writes_nothing(record)) {
                parts.schema(part)?;
            }
        }
        Ok(RowParts {
            parts,
            records: each.then(|| records.iter().map(|&r| r.clone()).collect()),
            payload,
        })
    }

    /// Part `part`'s schema, which `admit` let a row through to.
    pub(crate) fn schema(&self, part: usize) -> Arc<T> {
        self.parts
            .schema(part)
            .expect("`admit` let through only parts with a schema")
    }

    /// `row` as its file takes it. Under `each`: written by `write` with its record type's newest part, widened by
    /// `build` when the row brings a key not seen before, and `partition` moved to that part.
    pub(crate) fn admit(
        &self,
        row: &OwnedRecord,
        partition: &mut Partition,
        build: impl FnOnce(&DataType) -> Result<T, String>,
        write: impl FnOnce(&T, RowValue<'_>) -> Result<Vec<u8>, String>,
    ) -> Result<FileRow, String> {
        let Some(records) = &self.records else {
            return admit_line(row, partition, &self.payload, self.parts.types());
        };
        if row.payload != self.payload {
            return Err(format!(
                "the row is written as {:?}, not {:?}",
                row.payload, self.payload
            ));
        }
        let Some(record) = records.get(partition.part) else {
            return Err(format!(
                "the row's partition is of part {}, and the destination has {} record types",
                partition.part,
                records.len()
            ));
        };
        let value = Encoded::check(&row.value);
        let keys = keys_of(record, value);
        let (part, schema) = self
            .parts
            .place(partition.part, &keys, |widened| match writes_nothing(widened) {
                true => Err(NOTHING.to_string().into()),
                false => Ok(build(widened)?),
            })?;
        let line = write(&schema, RowValue::Variant(value))?;
        partition.part = part;
        Ok(FileRow::Line(line))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::row_value::variant_of;

    fn st(fields: &[(&str, DataType)], open: bool) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), open)
    }

    #[test]
    fn a_record_widens_by_each_key_at_its_open_struct_in_the_order_it_arrived() {
        let record = st(
            &[
                ("a", DataType::Str),
                ("o", st(&[("k", DataType::I64)], true)),
                ("l", DataType::Array(Box::new(st(&[], true)))),
            ],
            true,
        );
        let mut seen = Seen::default();
        assert!(seen.add("", "z"));
        assert!(seen.add("", "b"));
        assert!(!seen.add("", "z"));
        assert!(!seen.add("", "__hidden"));
        assert!(!seen.add("o", OTHER_KEYS));
        assert!(seen.add("o", "m"));
        assert!(
            seen.add("o", "__trace"),
            "below the record itself, a `__` key is a key like any other"
        );
        assert!(seen.add("l[]", "e"));
        assert_eq!(
            widened(&record, &seen),
            st(
                &[
                    ("a", DataType::Str),
                    (
                        "o",
                        st(
                            &[
                                ("k", DataType::I64),
                                ("m", DataType::Variant),
                                ("__trace", DataType::Variant)
                            ],
                            true,
                        ),
                    ),
                    ("l", DataType::Array(Box::new(st(&[("e", DataType::Variant)], true)))),
                    ("z", DataType::Variant),
                    ("b", DataType::Variant),
                ],
                true,
            )
        );
        assert_eq!(widened(&record, &Seen::default()), record);
    }

    #[test]
    fn a_rows_other_keys_are_its_members_no_field_names_at_each_open_struct() {
        let record = st(
            &[
                ("a", DataType::Str),
                ("o", st(&[("k", DataType::I64)], true)),
                ("c", st(&[], false)),
                ("l", DataType::Array(Box::new(st(&[], true)))),
            ],
            true,
        );
        let row = variant_of(r#"{"a":"x","z":1,"n":null,"o":{"k":2,"m":[1]},"c":{"q":1},"l":[{"e":1},{"f":2}]}"#);
        let mut found = Vec::new();
        keys_of_variant(&record, row.get(), &mut |path, key| {
            found.push((path.to_string(), key.to_string()))
        });
        let found: Vec<(&str, &str)> = found.iter().map(|(p, k)| (p.as_str(), k.as_str())).collect();
        assert_eq!(found, [("", "z"), ("o", "m"), ("l[]", "e"), ("l[]", "f")]);
    }

    /// A first build that waits is made again. One that refuses is not, and its refusal keeps its kind.
    #[test]
    fn a_first_build_that_waits_is_made_again_for_the_next_row() {
        let record = st(&[("a", DataType::Str)], true);
        let waits = || Refused::Waits("away".to_string());
        let mut widening = Widening::new(&record, |_| Err(waits()));
        assert_eq!(widening.take([], |_| Err(waits())), Err(waits()));
        assert_eq!(
            widening.take([], |ty| Ok(ty.clone())),
            Ok((1, Arc::new(record.clone())))
        );

        let unfit = Refused::Unfit("changed".to_string());
        let mut widening = Widening::<DataType>::new(&record, |_| Err(unfit.clone()));
        assert_eq!(widening.take([], |ty| Ok(ty.clone())), Err(unfit));
    }

    /// A refused key is refused again without a build, alone or with other new keys, until `RETRY_REFUSED` has passed.
    #[test]
    fn a_widening_builds_each_new_key_once_and_a_refused_key_is_built_again_only_after_the_retry_time() {
        let record = st(&[("a", DataType::Str)], true);
        let built = std::cell::Cell::new(0);
        let build = |ty: &DataType| {
            built.set(built.get() + 1);
            match ty {
                DataType::Struct(fields, _) if fields.iter().any(|(name, _)| name == "bad") => {
                    Err(Refused::Row("no".to_string()))
                }
                ty => Ok(ty.clone()),
            }
        };
        let mut widening = Widening::new(&record, build);
        assert_eq!(widening.current().unwrap(), (0, Arc::new(record.clone())));
        let (version, ty) = widening.take([("", "z")], build).unwrap();
        assert_eq!(
            (version, &*ty),
            (1, &st(&[("a", DataType::Str), ("z", DataType::Variant)], true))
        );
        assert_eq!(widening.take([("", "z")], build).unwrap().0, 1);
        assert_eq!(widening.take([("", "bad")], build), Err(Refused::Row("no".to_string())));
        assert_eq!(widening.current().unwrap().0, 1);
        assert_eq!(widening.take([("", "y"), ("", "z")], build).unwrap().0, 2);
        assert_eq!(built.get(), 4);
        assert_eq!(widening.take([("", "bad")], build), Err(Refused::Row("no".to_string())));
        assert_eq!(
            widening.take([("", "x"), ("", "bad")], build),
            Err(Refused::Row("no".to_string()))
        );
        assert_eq!(built.get(), 4, "a refused key is not built again");
        widening.refused[0].until = Instant::now();
        assert_eq!(widening.take([("", "bad")], build), Err(Refused::Row("no".to_string())));
        assert_eq!(
            built.get(),
            5,
            "a refused key is built again once the retry time has passed"
        );
    }
}
