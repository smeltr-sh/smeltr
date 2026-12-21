//! The PostgreSQL table destination's offline fuzzer. Each seed draws a record, how it writes its other keys, and a
//! table for it: each field's column of a type that takes it or one that does not, with or without a domain, required
//! or optional, or missing, by the draw, and columns of the table's own beside them. Then:
//!
//! - the shape check refuses the table exactly when a column is missing, a column does not take its field, or a
//!   required column has no field, and names what it lacks;
//! - for a table it takes, rows of the record's values, edges included, are refused before they are sent exactly
//!   when a value does not fit its column's narrower type or leaves a required column null;
//! - every other row encodes, unless a value is one its column's type cannot hold, and then the refusal names the
//!   column;
//! - every cell that encodes reads back, through the PostgreSQL source's reader, as the value written: a narrower
//!   column's as its type holds it, a JSON column's as the field's JSON, an open struct's other keys among its members.
//!
//! It draws from `crate::fuzz`: a failure names its seed, `SMELTR_FUZZ_SEED=n` replays seed `n`, and the run fails
//! when its seeds leave anything in `COVERED` unreached.

use std::cell::RefCell;
use std::collections::BTreeSet;

use arrow_array::{
    BinaryArray, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};

use super::super::{EPOCH_OFFSET, decode};
use super::*;
use crate::fuzz::{self, Coverage, Rng};
use crate::io::parquet::Chunk;
use crate::ops::civil::MICROS_PER_DAY;

/// The seeds a run takes.
const SEEDS: std::ops::Range<u64> = 1..2001;

/// What a run must reach over its seeds.
const COVERED: &[&str] = &[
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
    "other keys dropped",
    "other keys in rest",
    "other keys named",
    "rest as text",
    "rest as json",
    "rest as jsonb",
    "missing column",
    "wrong type",
    "domain",
    "enum",
    "required column unwritten",
    "table taken",
    "column bool",
    "column int2",
    "column int4",
    "column int8",
    "column oid",
    "column float4",
    "column float8",
    "column text",
    "column varchar",
    "column bpchar",
    "column name",
    "column numeric",
    "column uuid",
    "column inet",
    "column cidr",
    "column timestamptz",
    "column timestamp",
    "column date",
    "column time",
    "column interval",
    "column bytea",
    "column json",
    "column jsonb",
    "column array",
    "refused null in a required column",
    "refused narrower",
    "refused float beyond float4",
    "refused not a uuid",
    "refused in an array",
    "failed oid",
    "failed numeric",
    "failed inet",
    "failed timestamp",
    "read back",
    "read back null",
    "read back json",
    "json other keys merged",
    "json NaN",
    "float4 NaN",
    "date beyond the reader",
];

thread_local! {
    /// What the seeds on this thread reached. The generators take only the PRNG, so they note what they draw here.
    static REACHED: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}

fn reach(name: impl Into<String>) {
    REACHED.with(|r| r.borrow_mut().insert(name.into()));
}

/// Field names: plain, mixed case, with a space and a quote, and unicode.
const NAMES: [&str; 8] = ["id", "name", "Mixed", "with space", "we\"ird", "ünï", "n2", "level"];

/// A value the fuzzer draws for a field.
#[derive(Clone, Debug)]
enum M {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Time(i64),
    Duration(i64),
    Str(String),
    Bytes(Vec<u8>),
    /// A variant's JSON text.
    Variant(&'static str),
    List(Vec<M>),
    /// A struct's fields' values, in its fields' order, and the JSON text of its other keys.
    Obj(Vec<M>, String),
}

/// Strings a column other than text takes, each with what it reads back as there: a numeric, a uuid, an inet and a
/// cidr.
struct Spelled {
    text: &'static str,
    numeric: Option<&'static str>,
    uuid: Option<&'static str>,
    inet: Option<&'static str>,
    cidr: Option<&'static str>,
}

const SPELLED: [Spelled; 8] = [
    Spelled {
        text: "12.50",
        numeric: Some("12.50"),
        uuid: None,
        inet: None,
        cidr: None,
    },
    Spelled {
        text: "-7",
        numeric: Some("-7"),
        uuid: None,
        inet: None,
        cidr: None,
    },
    Spelled {
        text: "NaN",
        numeric: Some("NaN"),
        uuid: None,
        inet: None,
        cidr: None,
    },
    Spelled {
        text: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        numeric: None,
        uuid: Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        inet: None,
        cidr: None,
    },
    Spelled {
        text: "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
        numeric: None,
        uuid: Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        inet: None,
        cidr: None,
    },
    Spelled {
        text: "10.1.2.3",
        numeric: None,
        uuid: None,
        inet: Some("10.1.2.3"),
        cidr: Some("10.1.2.3/32"),
    },
    Spelled {
        text: "10.1.0.0/16",
        numeric: None,
        uuid: None,
        inet: Some("10.1.0.0/16"),
        cidr: Some("10.1.0.0/16"),
    },
    Spelled {
        text: "",
        numeric: None,
        uuid: None,
        inet: None,
        cidr: None,
    },
];

fn spelled(s: &str) -> Option<&'static Spelled> {
    SPELLED.iter().find(|p| p.text == s)
}

const VARIANTS: [&str; 6] = ["1", r#""s""#, r#"[1,{"a":null}]"#, r#"{"a":[true]}"#, "null", "1.5e300"];

const OTHER_KEYS_TEXT: [&str; 3] = ["{}", r#"{"k":1}"#, r#"{"x y":"z","n":[1,2]}"#];

fn data_type(rng: &mut Rng, depth: usize) -> DataType {
    let leaves = [
        DataType::Bool,
        DataType::I64,
        DataType::F64,
        DataType::DateTime,
        DataType::Duration,
        DataType::Str,
        DataType::Bytes,
        DataType::Variant,
    ];
    match rng.below(if depth < 2 { 12 } else { 8 }) {
        8 | 9 => DataType::Array(Box::new(data_type(rng, depth + 1))),
        10 | 11 => DataType::Struct(fields(rng, 3, depth + 1), rng.chance(3)),
        n => leaves[n].clone(),
    }
}

/// One to `most` fields of distinct names.
fn fields(rng: &mut Rng, most: usize, depth: usize) -> Vec<(String, DataType)> {
    let mut names: Vec<&str> = NAMES.to_vec();
    (0..1 + rng.below(most))
        .map(|_| (names.remove(rng.below(names.len())).to_string(), data_type(rng, depth)))
        .collect()
}

fn note_types(t: &DataType) {
    match t {
        DataType::Array(e) => {
            reach("type array");
            note_types(e);
        }
        DataType::Struct(fields, open) => {
            reach(if *open { "type open struct" } else { "type struct" });
            fields.iter().for_each(|(_, t)| note_types(t));
        }
        t => reach(format!("type {}", t.spell())),
    }
}

/// The types a column must be of to take a field of type `t`, `rest` when it holds an open record's other keys.
fn takers(t: &DataType, rest: bool) -> Vec<Type> {
    match t {
        DataType::Bool => vec![Type::BOOL],
        DataType::I64 => vec![Type::INT2, Type::INT4, Type::INT8, Type::OID],
        DataType::F64 => vec![Type::FLOAT4, Type::FLOAT8],
        DataType::Str if rest => vec![
            Type::TEXT,
            Type::VARCHAR,
            Type::BPCHAR,
            Type::NAME,
            Type::JSON,
            Type::JSONB,
        ],
        DataType::Str => vec![
            Type::TEXT,
            Type::VARCHAR,
            Type::BPCHAR,
            Type::NAME,
            Type::NUMERIC,
            Type::UUID,
            Type::INET,
            Type::CIDR,
            mood(),
        ],
        DataType::DateTime => vec![Type::TIMESTAMPTZ, Type::TIMESTAMP, Type::DATE],
        DataType::Duration => vec![Type::TIME, Type::INTERVAL],
        DataType::Bytes => vec![Type::BYTEA],
        DataType::Variant | DataType::Struct(..) => [Type::JSON, Type::JSONB].to_vec(),
        DataType::Array(element) => {
            let members = takers(element, false).into_iter().filter(|t| !is_json(t));
            let mut takers: Vec<Type> = members.filter_map(|t| array_of(&t)).collect();
            takers.extend([Type::JSON, Type::JSONB]);
            takers
        }
        DataType::Null => Vec::new(),
    }
}

/// An enum: a type of the table's own.
fn mood() -> Type {
    Type::new("mood".into(), 90_001, Kind::Enum(vec!["ok".into()]), "public".into())
}

fn array_of(member: &Type) -> Option<Type> {
    Some(match *member {
        Type::BOOL => Type::BOOL_ARRAY,
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::OID => Type::OID_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::TEXT => Type::TEXT_ARRAY,
        Type::VARCHAR => Type::VARCHAR_ARRAY,
        Type::BPCHAR => Type::BPCHAR_ARRAY,
        Type::NAME => Type::NAME_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        Type::INET => Type::INET_ARRAY,
        Type::CIDR => Type::CIDR_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::TIME => Type::TIME_ARRAY,
        Type::INTERVAL => Type::INTERVAL_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        Type::JSON => Type::JSON_ARRAY,
        Type::JSONB => Type::JSONB_ARRAY,
        _ => return None,
    })
}

/// Every type a column may be drawn with when it does not take its field: the types that take it, and types the
/// PostgreSQL source does not read.
fn any_type(rng: &mut Rng) -> Type {
    let mut all: Vec<Type> = [
        DataType::Bool,
        DataType::I64,
        DataType::F64,
        DataType::Str,
        DataType::DateTime,
        DataType::Duration,
        DataType::Bytes,
        DataType::Variant,
        DataType::Array(Box::new(DataType::I64)),
        DataType::Array(Box::new(DataType::Str)),
    ]
    .iter()
    .flat_map(|t| takers(t, false))
    .collect();
    all.extend([Type::POINT, Type::XML, Type::MONEY, Type::JSON_ARRAY, Type::JSONB_ARRAY]);
    rng.pick(&all).clone()
}

fn base(ty: &Type) -> &Type {
    match ty.kind() {
        Kind::Domain(base) => base,
        _ => ty,
    }
}

fn note_column(ty: &Type) {
    let ty = base(ty);
    match ty.kind() {
        Kind::Array(_) => reach("column array"),
        Kind::Enum(_) => reach("enum"),
        _ => reach(format!("column {}", ty.name())),
    }
}

/// One column the record writes: its name, the record's type, and whether it holds the other keys.
struct Written {
    name: String,
    t: DataType,
    rest: bool,
}

/// What a table does with one cell.
#[derive(Debug)]
enum Expect {
    /// Refused before it is sent.
    Refused,
    /// Refused as it is encoded.
    Fails,
    /// Read back as this value.
    Reads(Value),
    /// Read back as this JSON.
    Json(String),
    /// Written, as a value the database refuses: a date before any the PostgreSQL source reads.
    Beyond,
}

fn run(seed: u64) -> Result<(), String> {
    let mut rng = Rng::seeded(seed);
    let fields = fields(&mut rng, 5, 0);
    let open = rng.chance(3);
    let record = DataType::Struct(fields.clone(), open);
    note_types(&record);
    let other_keys = match rng.below(3) {
        0 => {
            reach("other keys dropped");
            OtherKeys::Drop
        }
        1 => {
            reach("other keys in rest");
            OtherKeys::default()
        }
        _ => {
            reach("other keys named");
            OtherKeys::Column("extra".into())
        }
    };
    let mut written: Vec<Written> = (fields.iter())
        .map(|(name, t)| Written {
            name: name.clone(),
            t: t.clone(),
            rest: false,
        })
        .collect();
    if let (true, OtherKeys::Column(name)) = (open, &other_keys) {
        written.push(Written {
            name: name.to_string(),
            t: DataType::Str,
            rest: true,
        });
    }

    // The table: each written column, or none for it, and columns of its own.
    let mut table = Vec::new();
    let mut takes_all = None;
    let mut missing = Vec::new();
    for w in &written {
        if rng.chance(15) {
            missing.push(w.name.clone());
            continue;
        }
        let takers = takers(&w.t, w.rest);
        let mut ty = match rng.chance(8) {
            true => any_type(&mut rng),
            false => rng.pick(&takers).clone(),
        };
        let takes = takers.contains(&ty);
        if !takes && takes_all.is_none() {
            takes_all = Some((w.name.clone(), ty.name().to_string()));
        }
        if rng.chance(6) {
            reach("domain");
            ty = Type::new("label".into(), 90_002, Kind::Domain(ty), "public".into());
            if let Some((name, said)) = &mut takes_all
                && *name == w.name
            {
                *said = "label".into();
            }
        }
        if w.rest && takes {
            match *base(&ty) {
                Type::JSON => reach("rest as json"),
                Type::JSONB => reach("rest as jsonb"),
                _ => reach("rest as text"),
            }
        }
        table.push(Column {
            name: w.name.clone(),
            ty,
            required: rng.chance(4),
        });
    }
    let mut unwritten_required = None;
    for i in 0..rng.below(3) {
        let required = rng.chance(5);
        let name = format!("own{i}");
        if required && unwritten_required.is_none() {
            unwritten_required = Some(name.clone());
        }
        table.push(Column {
            name: format!("own{i}"),
            ty: any_type(&mut rng),
            required,
        });
    }
    for i in (1..table.len()).rev() {
        table.swap(i, rng.below(i + 1));
    }
    let unwritten_required = (table.iter())
        .find(|c| c.required && c.name.starts_with("own"))
        .map(|c| c.name.clone());

    let shaped = shape("public.t", &record, &other_keys, &table);
    // The first column, in the record's order, that does not take its field, then any missing, then a required
    // column no field writes.
    let expected = match (takes_all, missing.is_empty(), unwritten_required) {
        (Some((name, ty)), ..) => Err(format!("{name} is {ty} in the table")),
        (None, false, _) => Err(format!("no columns for: {}", missing.join(", "))),
        (None, true, Some(name)) => Err(format!("the table's column {name} is NOT NULL with no default")),
        (None, true, None) => Ok(()),
    };
    let shape = match (shaped, expected) {
        (Ok(shape), Ok(())) => shape,
        (Err(why), Err(expected)) if why.contains(&expected) => {
            match expected {
                e if e.contains("in the table") => reach("wrong type"),
                e if e.contains("no columns") => reach("missing column"),
                _ => reach("required column unwritten"),
            }
            return Ok(());
        }
        (Ok(_), Err(expected)) => return Err(format!("took a table it should refuse: {expected}")),
        (Err(why), expected) => return Err(format!("refused the table: {why}; expected {expected:?}")),
    };
    reach("table taken");
    table.iter().for_each(|c| note_column(&c.ty));

    let names: Vec<&str> = shape
        .schema
        .named()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let want: Vec<&str> = written.iter().map(|w| w.name.as_str()).collect();
    if names != want {
        return Err(format!("the record's columns are {names:?}, the fuzzer's {want:?}"));
    }
    let quoted: Vec<String> = written.iter().map(|w| quote(Dialect::Postgres, &w.name)).collect();
    let copy = format!("COPY public.t ({}) FROM STDIN (FORMAT binary)", quoted.join(", "));
    if shape.copy != copy {
        return Err(format!("COPY is {:?}, expected {copy:?}", shape.copy));
    }

    let rows = 1 + rng.below(8);
    let cells: Vec<Vec<M>> = (written.iter())
        .map(|w| {
            (0..rows)
                .map(|_| match (rng.chance(6), w.rest) {
                    (true, _) => M::Null,
                    (false, true) => M::Str(rng.pick(&OTHER_KEYS_TEXT).to_string()),
                    (false, false) => value(&mut rng, &w.t),
                })
                .collect()
        })
        .collect();
    let arrow = shape.schema.arrow().clone();
    // The chunk's columns are the record's, in the order the fuzzer wrote them.
    let arrays = (arrow.fields().iter().enumerate())
        .map(|(i, f)| match cells.get(i) {
            Some(cells) => array(f.data_type(), &cells.iter().collect::<Vec<_>>()),
            // The other keys of an open record that drops them.
            None => Arc::new(StringArray::from(vec!["{}"; rows])),
        })
        .collect();
    let batch = RecordBatch::try_new(arrow.clone(), arrays).map_err(|e| e.to_string())?;
    let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
    let keep = other_keys != OtherKeys::Drop;

    for at in 0..rows {
        let columns = Columns {
            chunk: chunk.clone(),
            row: at as u32,
        };
        let expect: Vec<(usize, Expect)> = (shape.columns.iter())
            .map(|(i, name, t, ty)| {
                let w = written.iter().position(|w| w.name == *name).expect("a written column");
                let rest = written[w].rest;
                let required = table.iter().any(|c| c.name == *name && c.required);
                let m = &cells[w][at];
                let e = match (m, required) {
                    // The other keys' column is the batch's `OTHER_KEYS` column, which the database refuses null in.
                    (M::Null, true) if rest => Expect::Reads(Value::Null),
                    (M::Null, true) => {
                        reach("refused null in a required column");
                        Expect::Refused
                    }
                    _ => expect(m, t, ty, arrow.field(*i).data_type(), keep),
                };
                (*i, e)
            })
            .collect();
        let expect: Vec<(String, Expect)> = (shape.columns.iter().zip(expect))
            .map(|((_, name, t, ty), (_, e))| (format!("{name}: {t} as {}", ty.name()), e))
            .collect();
        let fitted = fits(&shape, &columns);
        let refused = expect.iter().any(|(_, e)| matches!(e, Expect::Refused));
        match (fitted, refused) {
            (Ok(()), false) => {}
            (Err(_), true) => continue,
            (Ok(()), true) => return Err(format!("row {at} was sent, and should be refused: {expect:?}")),
            (Err(why), false) => return Err(format!("row {at} was refused: {why}; expected {expect:?}")),
        }
        let encoded = row(&shape, &columns);
        let fails = expect.iter().any(|(_, e)| matches!(e, Expect::Fails));
        let raw = match (encoded, fails) {
            (Ok(cells), false) => cells,
            (Err(why), true) if why.contains("the column ") => continue,
            (Ok(_), true) => return Err(format!("row {at} encoded, and should fail: {expect:?}")),
            (Err(why), _) => return Err(format!("row {at} did not encode: {why}; expected {expect:?}")),
        };
        for ((_, name, _, ty), (Raw(cell), (_, e))) in shape.columns.iter().zip(raw.iter().zip(&expect)) {
            if matches!(e, Expect::Beyond) {
                continue;
            }
            let read = match cell {
                None => Value::Null,
                Some(bytes) => decode(ty, bytes).map_err(|e| format!("{name} does not read back: {e}"))?,
            };
            let same = match (e, &read) {
                (Expect::Reads(want), read) => {
                    reach(if *want == Value::Null {
                        "read back null"
                    } else {
                        "read back"
                    });
                    same(want, read)
                }
                (Expect::Json(want), Value::Json(read)) => {
                    reach("read back json");
                    json_of(want) == text_of(read.get())
                }
                (Expect::Json(_), Value::Null) => false,
                _ => false,
            };
            if !same {
                return Err(format!("{name} of row {at} read back as {read:?}, expected {e:?}"));
            }
        }
    }
    Ok(())
}

/// A value of type `t`, edges included.
fn value(rng: &mut Rng, t: &DataType) -> M {
    if rng.chance(8) {
        return M::Null;
    }
    match t {
        DataType::Null => M::Null,
        DataType::Bool => M::Bool(rng.chance(2)),
        DataType::I64 => M::Int(match rng.chance(3) {
            true => rng.next_u64() as i64,
            false => *rng.pick(&[
                0,
                -1,
                i64::from(i16::MAX),
                i64::from(i16::MAX) + 1,
                i64::from(i16::MIN) - 1,
                i64::from(i32::MAX) + 1,
                i64::from(u32::MAX),
                i64::from(u32::MAX) + 1,
                i64::MIN,
                i64::MAX,
            ]),
        }),
        DataType::F64 => M::Float(match rng.chance(3) {
            true => f64::from_bits(rng.next_u64()),
            false => *rng.pick(&[
                0.0,
                -0.0,
                1.5,
                -2.25e-10,
                f64::from(f32::MAX),
                1e39,
                -1e300,
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
            ]),
        }),
        DataType::DateTime => M::Time(match rng.chance(3) {
            true => (rng.next_u64() as i64) >> 8,
            false => *rng.pick(&[
                0,
                EPOCH_OFFSET,
                EPOCH_OFFSET - 1,
                EPOCH_OFFSET + MICROS_PER_DAY * 400 + 1,
                i64::MIN,
                i64::MIN + EPOCH_OFFSET,
                i64::MIN + EPOCH_OFFSET + 1,
                i64::MAX,
            ]),
        }),
        DataType::Duration => M::Duration(match rng.chance(3) {
            true => rng.next_u64() as i64,
            false => *rng.pick(&[0, -1, MICROS_PER_DAY, i64::MIN, i64::MAX]),
        }),
        DataType::Str => M::Str(match rng.chance(3) {
            true => (0..rng.below(6))
                .map(|_| *rng.pick(&['a', 'z', 'ü', '✓', ' ', '"']))
                .collect(),
            false => rng.pick(&SPELLED).text.to_string(),
        }),
        DataType::Bytes => M::Bytes((0..rng.below(6)).map(|_| rng.next_u64() as u8).collect()),
        DataType::Variant => M::Variant(rng.pick(&VARIANTS)),
        DataType::Array(element) => M::List((0..rng.below(4)).map(|_| value(rng, element)).collect()),
        DataType::Struct(fields, _) => M::Obj(
            fields.iter().map(|(_, t)| value(rng, t)).collect(),
            rng.pick(&OTHER_KEYS_TEXT).to_string(),
        ),
    }
}

/// `cells` as an array of type `arrow`.
fn array(arrow: &Arrow, cells: &[&M]) -> ArrayRef {
    let valid = || NullBuffer::from(cells.iter().map(|m| !matches!(m, M::Null)).collect::<Vec<bool>>());
    match arrow {
        Arrow::Boolean => Arc::new(BooleanArray::from(
            cells
                .iter()
                .map(|m| if let M::Bool(b) = m { Some(*b) } else { None })
                .collect::<Vec<_>>(),
        )),
        Arrow::Int64 => Arc::new(Int64Array::from(
            (cells.iter())
                .map(|m| match m {
                    M::Int(i) | M::Duration(i) => Some(*i),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        Arrow::Float64 => Arc::new(Float64Array::from(
            cells
                .iter()
                .map(|m| if let M::Float(f) = m { Some(*f) } else { None })
                .collect::<Vec<_>>(),
        )),
        Arrow::Timestamp(_, tz) => Arc::new(
            TimestampMicrosecondArray::from(
                cells
                    .iter()
                    .map(|m| if let M::Time(t) = m { Some(*t) } else { None })
                    .collect::<Vec<_>>(),
            )
            .with_timezone_opt(tz.clone()),
        ),
        Arrow::Utf8 => Arc::new(StringArray::from(
            (cells.iter())
                .map(|m| match m {
                    M::Str(s) => Some(s.as_str()),
                    M::Variant(s) => Some(*s),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        Arrow::Binary => Arc::new(BinaryArray::from_opt_vec(
            cells
                .iter()
                .map(|m| if let M::Bytes(b) = m { Some(b.as_slice()) } else { None })
                .collect(),
        )),
        Arrow::List(field) => {
            let mut offsets = vec![0i32];
            let mut items = Vec::new();
            for m in cells {
                if let M::List(list) = m {
                    items.extend(list.iter());
                }
                offsets.push(i32::try_from(items.len()).expect("a few items"));
            }
            Arc::new(ListArray::new(
                field.clone(),
                OffsetBuffer::new(offsets.into()),
                array(field.data_type(), &items),
                Some(valid()),
            ))
        }
        Arrow::Struct(fields) => {
            let mut at = 0;
            let children = (fields.iter())
                .map(|f| {
                    if f.name() == OTHER_KEYS {
                        return Arc::new(StringArray::from(
                            (cells.iter())
                                .map(|m| {
                                    if let M::Obj(_, rest) = m {
                                        Some(rest.as_str())
                                    } else {
                                        None
                                    }
                                })
                                .collect::<Vec<_>>(),
                        )) as ArrayRef;
                    }
                    let members: Vec<&M> = (cells.iter())
                        .map(|m| match m {
                            M::Obj(values, _) => &values[at],
                            _ => &M::Null,
                        })
                        .collect();
                    at += 1;
                    array(f.data_type(), &members)
                })
                .collect();
            Arc::new(StructArray::new(fields.clone(), children, Some(valid())))
        }
        other => unreachable!("no record column is {other}"),
    }
}

/// What a column of the table's `ty` does with the record's value `m` of type `t`, held as `arrow`; `keep` when an
/// open struct's other keys are written.
fn expect(m: &M, t: &DataType, ty: &Type, arrow: &Arrow, keep: bool) -> Expect {
    let ty = base(ty);
    if matches!(m, M::Null) {
        return Expect::Reads(Value::Null);
    }
    if let (true, M::Str(rest)) = (is_json(ty), m) {
        // Only the other keys' column is a string a JSON column takes: their JSON text.
        return Expect::Json(rest.clone());
    }
    if is_json(ty) {
        let mut out = Vec::new();
        json(m, t, arrow, keep, &mut out);
        return Expect::Json(String::from_utf8(out).expect("JSON is UTF-8"));
    }
    if let (Kind::Array(member), M::List(items), DataType::Array(element), Arrow::List(field)) =
        (ty.kind(), m, t, arrow)
    {
        let items: Vec<Expect> = (items.iter())
            .map(|item| expect(item, element, member, field.data_type(), keep))
            .collect();
        // The row is refused before it is encoded, and fails as it is encoded, before the database refuses it.
        for worst in [Expect::Refused, Expect::Fails, Expect::Beyond] {
            if items
                .iter()
                .any(|e| std::mem::discriminant(e) == std::mem::discriminant(&worst))
            {
                reach("refused in an array");
                return worst;
            }
        }
        let values = items.into_iter().map(|e| match e {
            Expect::Reads(v) => v,
            e => unreachable!("an element reads as no {e:?}"),
        });
        return Expect::Reads(Value::Array(values.collect()));
    }
    let refused = |what: &str| {
        reach(format!("refused {what}"));
        Expect::Refused
    };
    let fails = |what: &str| {
        reach(format!("failed {what}"));
        Expect::Fails
    };
    Expect::Reads(match (m, ty) {
        (M::Bool(b), _) => Value::Bool(*b),
        (M::Int(i), &Type::INT2) if i16::try_from(*i).is_err() => return refused("narrower"),
        (M::Int(i), &Type::INT4) if i32::try_from(*i).is_err() => return refused("narrower"),
        (M::Int(i), &Type::OID) if u32::try_from(*i).is_err() => return fails("oid"),
        (M::Int(i), _) => Value::Int(*i),
        (M::Float(f), &Type::FLOAT4) if f.is_finite() && !(*f as f32).is_finite() => {
            return refused("float beyond float4");
        }
        (M::Float(f), &Type::FLOAT4) => {
            if f.is_nan() {
                reach("float4 NaN");
            }
            Value::Float(f64::from(*f as f32))
        }
        (M::Float(f), _) => Value::Float(*f),
        // i64::MIN is a timestamp's -infinity.
        (M::Time(t), ty)
            if t.checked_sub(EPOCH_OFFSET)
                .is_none_or(|m| m == i64::MIN && *ty != Type::DATE) =>
        {
            return fails("timestamp");
        }
        (M::Time(t), &Type::DATE) => {
            let day = (t - EPOCH_OFFSET).div_euclid(MICROS_PER_DAY);
            match day
                .checked_mul(MICROS_PER_DAY)
                .and_then(|d| d.checked_add(EPOCH_OFFSET))
            {
                Some(midnight) => Value::Time(midnight),
                None => {
                    reach("date beyond the reader");
                    return Expect::Beyond;
                }
            }
        }
        (M::Time(t), _) => Value::Time(*t),
        (M::Duration(d), _) => Value::Duration(*d),
        (M::Bytes(b), _) => Value::Bytes(b.clone()),
        (M::Str(s), &Type::NUMERIC) => match spelled(s).and_then(|p| p.numeric) {
            Some(n) => Value::Str(n.to_string()),
            None => return fails("numeric"),
        },
        (M::Str(s), &Type::UUID) => match spelled(s).and_then(|p| p.uuid) {
            Some(u) => Value::Str(u.to_string()),
            None => return refused("not a uuid"),
        },
        (M::Str(s), &Type::INET) => match spelled(s).and_then(|p| p.inet) {
            Some(a) => Value::Str(a.to_string()),
            None => return fails("inet"),
        },
        (M::Str(s), &Type::CIDR) => match spelled(s).and_then(|p| p.cidr) {
            Some(a) => Value::Str(a.to_string()),
            None => return fails("inet"),
        },
        (M::Str(s), _) => Value::Str(s.clone()),
        (m, ty) => unreachable!("a {ty} column takes no {m:?}"),
    })
}

/// `m`, of type `t`, held as `arrow`, as JSON: a struct without its null members, with its other keys when `keep`
/// and the struct holds them, and a float JSON cannot hold as null.
fn json(m: &M, t: &DataType, arrow: &Arrow, keep: bool, out: &mut Vec<u8>) {
    match (m, t, arrow) {
        (M::Null, ..) => out.extend_from_slice(b"null"),
        (M::Variant(text), ..) => out.extend_from_slice(text.as_bytes()),
        (M::List(items), DataType::Array(element), Arrow::List(field)) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                json(item, element, field.data_type(), keep, out);
            }
            out.push(b']');
        }
        (M::Obj(values, rest), DataType::Struct(fields, open), Arrow::Struct(arrows)) => {
            out.push(b'{');
            let mut first = true;
            for ((name, t), (value, arrow)) in fields.iter().zip(values.iter().zip(arrows.iter())) {
                if matches!(value, M::Null) {
                    continue;
                }
                if !std::mem::take(&mut first) {
                    out.push(b',');
                }
                json::write_json_string(name.as_bytes(), out);
                out.push(b':');
                json(value, t, arrow.data_type(), keep, out);
            }
            let holds = arrows.iter().any(|f| f.name() == OTHER_KEYS);
            if *open && keep && holds && rest.len() > 2 {
                reach("json other keys merged");
                if !first {
                    out.push(b',');
                }
                out.extend_from_slice(&rest.as_bytes()[1..rest.len() - 1]);
            }
            out.push(b'}');
        }
        (M::Str(s), ..) => json::write_json_string(s.as_bytes(), out),
        (M::Float(f), ..) if !f.is_finite() => {
            reach("json NaN");
            out.extend_from_slice(b"null");
        }
        (m, ..) => {
            let scalar = match m {
                M::Bool(b) => Scalar::Bool(*b),
                M::Int(i) => Scalar::I64(*i),
                M::Float(f) => Scalar::F64(*f),
                M::Time(t) => Scalar::DateTime(*t),
                M::Duration(d) => Scalar::Duration(*d),
                M::Bytes(b) => Scalar::Bytes(b.clone()),
                m => unreachable!("{m:?} is no leaf"),
            };
            assert!(json::write_scalar(&scalar, out), "{m:?} writes as JSON");
        }
    }
}

/// JSON text in the canonical form the reader gives it.
fn json_of(text: &str) -> String {
    match crate::io::values::json(text.as_bytes()) {
        Ok(Value::Json(j)) => text_of(j.get()),
        other => format!("not JSON: {text} ({other:?})"),
    }
}

fn text_of(j: crate::core::variant::Encoded) -> String {
    let mut out = Vec::new();
    crate::io::values::json_text(j, &mut out);
    String::from_utf8(out).expect("JSON is UTF-8")
}

/// Whether two values are the same, a NaN the same as any NaN.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(a), Value::Float(b)) => a == b || (a.is_nan() && b.is_nan()),
        (Value::Array(a), Value::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b)),
        (a, b) => a == b,
    }
}

#[test]
fn seeded_tables_take_what_they_hold_and_read_back_what_was_written() {
    REACHED.with(|r| r.borrow_mut().clear());
    fuzz::run(SEEDS, run);
    let mut coverage = Coverage::new(COVERED.iter().copied());
    REACHED.with(|r| r.borrow().iter().for_each(|name| coverage.reach(name.as_str())));
    coverage.assert_complete();
}
