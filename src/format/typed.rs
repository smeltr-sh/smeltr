//! `TypedBuilder` writes a declared type's column a row at a time, as each value arrives, converting by the one table a
//! declared type means everywhere: at a parser's declared field, at a declaration downstream of one
//! (`tag::decode_column`), and at a source's declared field where the source reads typed values (`io::values`).
//!
//! A scalar is converted as it is written, by the table `as` converts by (`ops::convert`): `1.9` under `i64` is `2`,
//! and an `i64` under `f64` is the nearest `f64`. An array's elements
//! are written into a child builder as the array arrives, and an object's declared fields into one builder each, its
//! other keys into its unclaimed fields. Nothing is staged as a variant and narrowed afterward.

use std::borrow::Cow;

use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType, StrBuilder, Validity, VarType};
use crate::core::tally::TagCounts;
use crate::core::variant::{self, Encoded};
use crate::format::bytes_text::BytesForm;
use crate::format::tag::{self, Bytes, Emit, Tag};
use crate::ops::convert::{parse_bool, parse_f64, parse_i64, read_time, whole_i64};
use crate::ops::datetime::parse_duration_text;
use crate::ops::timeparse::parse_epoch_digits;
use crate::plan::config::TimeSource;

/// The key an object type keeps text under, when text arrives in the object's place.
pub(crate) const TEXT: &str = "#text";

/// Whether an object type takes text in its place, as its `#text`: an `open` one, or one whose field `names` hold
/// `#text`. A closed object without it refuses the text instead of dropping it. The one rule for the table and for a
/// parse, which lays a declared object as its leaves (`spread::Spread::enter`).
pub(crate) fn takes_text<'n>(open: bool, mut names: impl Iterator<Item = &'n str>) -> bool {
    open || names.any(|name| name == TEXT)
}

/// One value on its way into a column: a text parser's field, a tag another parser typed already, or a value's
/// encoded bytes (`core::variant`).
#[derive(Clone, Copy)]
pub(crate) enum Cell<'a, 'd> {
    /// `quoted` is the author's "this is text". The column coerces it all the same; the tally counts it as text.
    Text {
        text: &'a str,
        quoted: bool,
    },
    Tag(&'a Tag<'d>),
    Variant(Encoded<'a>),
}

/// The kinds `TagCounts` tallies.
#[derive(Clone, Copy)]
enum Kind {
    Bool,
    Int,
    Float,
    Str,
    Array,
    Object,
}

/// A row whose value did not fit, with the value as the pipeline language spells it where it arrived whole.
pub(crate) type Failed = (usize, Option<String>);

/// A column of one declared type, written in row order. A row never written is null; a row written twice keeps the
/// later value.
pub(crate) struct TypedBuilder {
    store: Store,
    /// Rows written so far, nulls included.
    filled: usize,
    /// Whether blank text is nothing here: true for a number, a bool, a time and a span. A blank under one is an empty
    /// cell, not a value that failed to be one, so the row stays null and clean, and the tally does not count it
    /// present. A declared `Str` keeps its `""`: it is text.
    blank_is_null: bool,
    /// Rows whose value did not fit the type, ascending.
    failed: Vec<Failed>,
    /// What the rows held, for the preview tally: the kind each row's value arrived as.
    counts: TagCounts,
    /// The kind counted for the row last written, taken back if that row is written again.
    last_kind: Option<Kind>,
    /// An object's unclaimed fields, or a container read whole, as a `Slot` writes them; reused row to row.
    bytes: Vec<u8>,
}

enum Store {
    Bool(Vec<Option<bool>>),
    I64(Vec<Option<i64>>),
    F64(Vec<Option<f64>>),
    /// Microseconds since the epoch. Text reads in `format`, or by the automatic reading (`convert::read_time`),
    /// which tries first the shape that matched last (`hint`); a reading with no year takes it from `now`.
    DateTime {
        values: Vec<Option<i64>>,
        format: Option<String>,
        hint: usize,
        now: i64,
    },
    /// Microseconds.
    Duration(Vec<Option<i64>>),
    Str(StrBuilder),
    /// Nothing is made bytes but bytes.
    Bytes(StrBuilder),
    /// `offsets` has one entry more than the rows written: row `r`'s elements are the child's rows
    /// `offsets[r]..offsets[r + 1]`. A row that failed is null, its elements kept in the child.
    List {
        offsets: Vec<u32>,
        valid: Vec<bool>,
        child: Box<TypedBuilder>,
    },
    /// Each declared field's builder, and the keys it does not name, one variant object per row. A closed object has
    /// none: it drops each.
    Struct {
        fields: Vec<(String, TypedBuilder)>,
        unclaimed: StrBuilder,
        open: bool,
    },
    /// Each value as it arrived, one encoded variant per row: a `variant` takes any value.
    Variant(StrBuilder),
    /// A type no value is written as: every value present fails.
    Refused(DataType),
}

impl TypedBuilder {
    /// A builder for `ty`, with room for `rows` rows. A `datetime` reads text as `time` says, by the automatic
    /// reading when it says nothing, and a reading with no year takes its year from `now`. Each field and element of
    /// `ty` takes its own branch of `time`.
    pub(crate) fn new(
        ty: &DataType,
        time: Option<&TimeSource>,
        now: i64,
        rows: usize,
        pool: &mut BufferPool,
    ) -> TypedBuilder {
        let (each, times) = match time {
            Some(TimeSource::Each(t)) => (Some(&**t), &[][..]),
            Some(TimeSource::Fields(f)) => (None, f.as_slice()),
            _ => (None, &[][..]),
        };
        let store = match ty {
            DataType::Bool => Store::Bool(Vec::with_capacity(rows)),
            DataType::I64 => Store::I64(Vec::with_capacity(rows)),
            DataType::F64 => Store::F64(Vec::with_capacity(rows)),
            DataType::DateTime => Store::DateTime {
                values: Vec::with_capacity(rows),
                format: match time {
                    Some(TimeSource::Format(f)) => Some(f.clone()),
                    _ => None,
                },
                hint: usize::MAX,
                now,
            },
            DataType::Duration => Store::Duration(Vec::with_capacity(rows)),
            DataType::Str => Store::Str(StrBuilder::growing_with(pool, VarType::Str, rows, 0)),
            DataType::Bytes => Store::Bytes(StrBuilder::growing_with(pool, VarType::Bytes, rows, 0)),
            DataType::Array(elem) => Store::List {
                offsets: vec![0],
                valid: Vec::new(),
                // How many elements the rows hold is not known until they are read.
                child: Box::new(TypedBuilder::new(elem, each, now, 0, pool)),
            },
            DataType::Struct(fields, open) => Store::Struct {
                fields: fields
                    .iter()
                    .map(|(name, ty)| {
                        let time = times.iter().find(|(k, _)| k == name).map(|(_, t)| t);
                        (name.clone(), TypedBuilder::new(ty, time, now, rows, pool))
                    })
                    .collect(),
                unclaimed: StrBuilder::growing_with(pool, VarType::Variant, rows, 0),
                open: *open,
            },
            DataType::Variant => Store::Variant(StrBuilder::growing_with(pool, VarType::Variant, rows, 0)),
            other => Store::Refused(other.clone()),
        };
        TypedBuilder {
            store,
            filled: 0,
            blank_is_null: matches!(
                ty,
                DataType::Bool | DataType::I64 | DataType::F64 | DataType::DateTime | DataType::Duration
            ),
            failed: Vec::new(),
            counts: TagCounts::default(),
            last_kind: None,
            bytes: Vec::new(),
        }
    }

    /// Write `cell` at `row`. Rows arrive in order; a row written twice keeps the later value. Unwinds with
    /// `OverBudget` when `pool`'s budget refuses what the cell stages.
    pub(crate) fn set(&mut self, row: usize, cell: Cell<'_, '_>, pool: &mut BufferPool) {
        match cell {
            // Bytes are walked into the column, as any walk writes it, unless the column keeps them as they are.
            Cell::Variant(b) if !matches!(self.store, Store::Variant(_)) => {
                tag::emit(b, &mut Slot::new(self, row, pool))
            }
            Cell::Tag(t @ (Tag::Array(_) | Tag::Object(_))) => {
                self.set(row, Cell::Variant(tag::encoded(t).get()), pool);
            }
            cell => self.put(row, cell, pool),
        }
    }

    /// `set`, for a scalar, text, or a container the column reads whole.
    fn put(&mut self, row: usize, cell: Cell<'_, '_>, pool: &mut BufferPool) {
        if is_empty(cell, self.blank_is_null) {
            return self.set_null(row, pool);
        }
        // Text under an object type that takes it becomes that `#text`, as XML writes an element that has attributes.
        let text = match cell {
            Cell::Text { text, .. } => Some(Cow::Borrowed(text)),
            Cell::Tag(Tag::Str(s)) => Some(Cow::Borrowed(s.as_ref())),
            _ => None,
        };
        if let (Store::Struct { fields, open, .. }, Some(t)) = (&self.store, text)
            && takes_text(*open, fields.iter().map(|(name, _)| name.as_str()))
        {
            let object = Tag::Object(vec![(Cow::Borrowed(TEXT), Tag::Str(t))]);
            return self.set(row, Cell::Tag(&object), pool);
        }
        self.open_row(row, pool);
        let (fits, kind) = self.write(row, cell, pool);
        self.close_row(row, fits, kind);
        if !fits {
            let text = match cell {
                Cell::Text { text, .. } => tag::json_text(tag::encoded(&Tag::Str(text.into())).get()),
                Cell::Tag(t) => tag::json_text(tag::encoded(t).get()),
                Cell::Variant(b) => tag::json_text(b),
            };
            self.failed.last_mut().expect("close_row kept it").1 = Some(text);
        }
    }

    /// Write nothing at `row`: no kind, no count.
    fn set_null(&mut self, row: usize, pool: &mut BufferPool) {
        self.open_row(row, pool);
        self.pad(row + 1, pool);
        self.last_kind = None;
    }

    /// Ready row `row` to be written: the row last written is taken back, and the rows before it padded.
    fn open_row(&mut self, row: usize, pool: &mut BufferPool) {
        if row + 1 == self.filled {
            self.take_back(row);
        }
        debug_assert!(row >= self.filled, "a parser writes rows in order");
        self.pad(row, pool);
    }

    /// Row `row` is written: whether it fit, and the kind it arrived as.
    fn close_row(&mut self, row: usize, fits: bool, kind: Kind) {
        self.filled = row + 1;
        if !fits {
            self.failed.push((row, None));
        }
        self.counts.present += 1;
        bump(&mut self.counts, kind, true);
        self.last_kind = Some(kind);
    }

    /// What the rows held.
    pub(crate) fn counts(&self) -> TagCounts {
        self.counts
    }

    /// The column, `rows` long, every row not written null, and the rows whose value did not fit.
    pub(crate) fn finish(mut self, rows: usize, pool: &mut BufferPool) -> (Column, Vec<Failed>) {
        self.pad(rows, pool);
        let failed = std::mem::take(&mut self.failed);
        (self.into_column(pool), failed)
    }

    /// Append row `row` (`self.filled`) holding `cell`, null where it does not fit. Whether it fit, and the kind it
    /// arrived as.
    fn write(&mut self, row: usize, cell: Cell<'_, '_>, pool: &mut BufferPool) -> (bool, Kind) {
        self.filled = row + 1;
        match &mut self.store {
            Store::Bool(values) => {
                let parsed = bool_of(cell);
                values.push(parsed);
                (parsed.is_some(), arrived(cell, parsed.is_some(), Kind::Bool))
            }
            Store::I64(values) => {
                let parsed = i64_of(cell);
                values.push(parsed);
                (parsed.is_some(), arrived(cell, parsed.is_some(), Kind::Int))
            }
            Store::F64(values) => {
                let parsed = f64_of(cell);
                values.push(parsed);
                (parsed.is_some(), arrived(cell, parsed.is_some(), Kind::Float))
            }
            Store::DateTime {
                values,
                format,
                hint,
                now,
            } => {
                let parsed = time_of(cell, format.as_deref(), hint, *now);
                values.push(parsed);
                (parsed.is_some(), arrived(cell, false, Kind::Str))
            }
            Store::Duration(values) => {
                let parsed = duration_of(cell);
                values.push(parsed);
                (parsed.is_some(), arrived(cell, false, Kind::Str))
            }
            // A scalar renders as `toString` renders it, bytes in base64, and a container as its JSON text.
            Store::Str(texts) => {
                let text: Cow<'_, str> = match cell {
                    Cell::Text { text, .. } => (*text).into(),
                    Cell::Tag(t) => tag::stringify_scalar(t),
                    Cell::Variant(b) => tag::json_text(b).into(),
                };
                texts.push_text_grow(pool, &text);
                (true, arrived(cell, false, Kind::Str))
            }
            // Text reads as `parseBytes` reads it, in base64.
            Store::Bytes(texts) => {
                let mut read = Vec::new();
                let bytes = match cell {
                    Cell::Tag(Tag::Bytes(b)) => Some(b.as_ref()),
                    Cell::Text { text, .. } => BytesForm::Base64.read(text.as_bytes(), &mut read).then_some(&read[..]),
                    Cell::Tag(Tag::Str(s)) => BytesForm::Base64.read(s.as_bytes(), &mut read).then_some(&read[..]),
                    _ => None,
                };
                match bytes {
                    Some(bytes) => texts.push_grow(pool, bytes),
                    None => texts.push_null_grow(pool),
                }
                (bytes.is_some(), arrived(cell, false, Kind::Str))
            }
            // An array arrives through `Slot`. Any other value is the list's one element.
            Store::List { offsets, valid, child } => {
                let before = child.failed.len();
                child.set(child.filled, cell, pool);
                let fits = end_list(offsets, valid, child, before);
                (fits, arrived(cell, false, Kind::Array))
            }
            // An object arrives through `Slot`, and text or a scalar as an object holding it. An array does not fit.
            Store::Struct { unclaimed, .. } => {
                unclaimed.push_null_grow(pool);
                (false, arrived(cell, false, Kind::Object))
            }
            Store::Variant(texts) => {
                match cell {
                    Cell::Variant(b) => texts.push_encoded(pool, b),
                    Cell::Tag(t) => texts.push_encoded(pool, tag::encoded(t).get()),
                    Cell::Text { text, .. } => texts.push_encoded(pool, tag::encoded(&Tag::Str(text.into())).get()),
                }
                (true, arrived(cell, false, Kind::Str))
            }
            Store::Refused(_) => (false, arrived(cell, false, Kind::Str)),
        }
    }

    /// Null rows up to `rows`.
    fn pad(&mut self, rows: usize, pool: &mut BufferPool) {
        let Some(n) = rows.checked_sub(self.filled).filter(|n| *n > 0) else {
            return;
        };
        match &mut self.store {
            Store::Bool(v) => v.resize(rows, None),
            Store::I64(v) | Store::Duration(v) | Store::DateTime { values: v, .. } => v.resize(rows, None),
            Store::F64(v) => v.resize(rows, None),
            Store::Str(t) | Store::Bytes(t) | Store::Variant(t) => t.push_nulls_grow(pool, n),
            Store::List { offsets, valid, child } => {
                offsets.resize(rows + 1, child.filled as u32);
                valid.resize(rows, false);
            }
            // A field not written on a row is null there, so the fields are padded when they are next written.
            Store::Struct { unclaimed, .. } => unclaimed.push_nulls_grow(pool, n),
            Store::Refused(_) => {}
        }
        self.filled = rows;
    }

    /// Undo the write at `row`, the row last written, so the next write replaces it.
    fn take_back(&mut self, row: usize) {
        if let Some(kind) = self.last_kind.take() {
            self.counts.present -= 1;
            bump(&mut self.counts, kind, false);
        }
        self.truncate(row);
    }

    /// Only the first `rows` rows.
    fn truncate(&mut self, rows: usize) {
        if self.filled <= rows {
            return;
        }
        while self.failed.last().is_some_and(|&(r, _)| r >= rows) {
            self.failed.pop();
        }
        match &mut self.store {
            Store::Bool(v) => v.truncate(rows),
            Store::I64(v) | Store::Duration(v) | Store::DateTime { values: v, .. } => v.truncate(rows),
            Store::F64(v) => v.truncate(rows),
            Store::Str(t) | Store::Bytes(t) | Store::Variant(t) => t.truncate(rows),
            Store::List { offsets, valid, child } => {
                child.truncate(offsets[rows] as usize);
                offsets.truncate(rows + 1);
                valid.truncate(rows);
            }
            Store::Struct { fields, unclaimed, .. } => {
                for (_, f) in fields {
                    f.truncate(rows);
                }
                unclaimed.truncate(rows);
            }
            Store::Refused(_) => {}
        }
        self.filled = rows;
    }

    fn into_column(self, pool: &mut BufferPool) -> Column {
        let rows = self.filled;
        match self.store {
            Store::Bool(values) => {
                let mut c = Column::alloc(pool, &DataType::Bool, rows);
                let b = c.bool_mut().expect("a Bool column");
                for (row, v) in values.into_iter().enumerate() {
                    bits::set_row(b.values, row, v.unwrap_or(false));
                    b.validity.set_valid(row, v.is_some());
                }
                c
            }
            Store::I64(values) => words(&DataType::I64, values, pool),
            Store::DateTime { values, .. } => words(&DataType::DateTime, values, pool),
            Store::Duration(values) => words(&DataType::Duration, values, pool),
            Store::F64(values) => {
                let mut c = Column::alloc(pool, &DataType::F64, rows);
                let f = c.f64_mut().expect("an F64 column");
                for (row, v) in values.into_iter().enumerate() {
                    f.values[row] = v.unwrap_or(0.0);
                    f.validity.set_valid(row, v.is_some());
                }
                c
            }
            Store::Str(texts) | Store::Bytes(texts) | Store::Variant(texts) => texts.finish_growing(),
            Store::List { offsets, valid, child } => {
                let children = child.filled;
                let (child, _) = child.finish(children, pool);
                let mut validity = Validity::alloc_null(pool, rows);
                for (row, &v) in valid.iter().enumerate() {
                    validity.set_valid(row, v);
                }
                let mut buf = pool.take((rows + 1) * 4);
                buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
                Column::list_from_parts(buf, child, validity, rows)
            }
            Store::Struct {
                fields,
                unclaimed,
                open,
            } => {
                let columns = fields
                    .into_iter()
                    .map(|(name, f)| (name, f.finish(rows, pool).0))
                    .collect();
                let unclaimed = unclaimed.finish_growing();
                let unclaimed = match unclaimed.validity().is_some_and(|v| v.valid_count() > 0) {
                    true => unclaimed,
                    false => {
                        unclaimed.reclaim(pool);
                        Column::empty(DataType::Variant, rows)
                    }
                };
                Column::struct_with_unclaimed_fields(columns, open.then_some(unclaimed), rows)
            }
            Store::Refused(ty) => Column::empty(ty, rows),
        }
    }
}

/// A declared column's value at one row, written as a walk reads it (`tag::Emit`). An array or an object the column
/// takes apart goes straight into its builders, element by element and field by field; any other container is
/// collected as bytes and read whole when it ends.
pub(crate) enum Slot<'b> {
    Row(Row<'b>),
    /// Inside a container read whole, or an open object's unclaimed field.
    Bytes(Bytes<&'b mut Vec<u8>>),
    /// A closed object's other keys.
    Skip,
}

/// One row of one builder, and what of its value has arrived.
pub(crate) struct Row<'b> {
    b: &'b mut TypedBuilder,
    row: usize,
    pool: &'b mut BufferPool,
    state: State,
}

/// The bytes a `Row` writes are the builder's `bytes`, taken while the row writes them, so each row reuses the last
/// one's buffer.
enum State {
    Value,
    /// An array going into a list's child: how many element rows had failed before it.
    List {
        before: usize,
    },
    /// An object going into a struct: its unclaimed fields so far, and whether the field opened last is one of them.
    Struct {
        rest: Bytes<Vec<u8>>,
        count: usize,
        unclaimed: bool,
    },
    /// A container the column reads whole.
    Whole(Bytes<Vec<u8>>),
}

impl<'b> Slot<'b> {
    pub(crate) fn new(b: &'b mut TypedBuilder, row: usize, pool: &'b mut BufferPool) -> Self {
        Slot::Row(Row {
            b,
            row,
            pool,
            state: State::Value,
        })
    }
}

impl Row<'_> {
    /// The builder's `bytes`, emptied, to write.
    fn take_bytes(&mut self) -> Bytes<Vec<u8>> {
        let mut out = std::mem::take(&mut self.b.bytes);
        out.clear();
        Bytes::new(out)
    }

    /// The container read whole ends: it is written now, and its buffer goes back to the builder.
    fn end_whole(&mut self) {
        if let State::Whole(bytes) = std::mem::replace(&mut self.state, State::Value) {
            self.b
                .put(self.row, Cell::Variant(Encoded::check(&bytes.out)), self.pool);
            self.b.bytes = bytes.out;
        }
    }
}

impl Emit for Slot<'_> {
    type Child<'a>
        = Slot<'a>
    where
        Self: 'a;

    fn scalar(&mut self, tag: &Tag<'_>) {
        match self {
            Slot::Row(c) => c.b.put(c.row, Cell::Tag(tag), c.pool),
            Slot::Bytes(b) => b.scalar(tag),
            Slot::Skip => {}
        }
    }

    fn null(&mut self) {
        match self {
            Slot::Row(c) => c.b.set_null(c.row, c.pool),
            Slot::Bytes(b) => b.null(),
            Slot::Skip => {}
        }
    }

    fn begin_array(&mut self) {
        match self {
            Slot::Row(c) => match &c.b.store {
                Store::List { child, .. } => {
                    c.state = State::List {
                        before: child.failed.len(),
                    };
                    c.b.open_row(c.row, c.pool);
                }
                _ => {
                    let mut bytes = c.take_bytes();
                    bytes.begin_array();
                    c.state = State::Whole(bytes);
                }
            },
            Slot::Bytes(b) => b.begin_array(),
            Slot::Skip => {}
        }
    }

    fn element(&mut self) -> Slot<'_> {
        match self {
            Slot::Row(c) => match (&mut c.state, &mut c.b.store) {
                (State::List { .. }, Store::List { child, .. }) => Slot::new(child, child.filled, c.pool),
                (State::Whole(bytes), _) => Slot::Bytes(bytes.element()),
                _ => unreachable!("an element is inside an array"),
            },
            Slot::Bytes(b) => Slot::Bytes(b.element()),
            Slot::Skip => Slot::Skip,
        }
    }

    fn end_array(&mut self, count: usize) {
        match self {
            Slot::Row(c) => match (&mut c.state, &mut c.b.store) {
                (State::List { before }, Store::List { offsets, valid, child }) => {
                    let fits = end_list(offsets, valid, child, *before);
                    c.b.close_row(c.row, fits, Kind::Array);
                }
                (State::Whole(bytes), _) => {
                    bytes.end_array(count);
                    c.end_whole();
                }
                _ => unreachable!("an array was begun"),
            },
            Slot::Bytes(b) => b.end_array(count),
            Slot::Skip => {}
        }
    }

    fn begin_object(&mut self) {
        match self {
            Slot::Row(c) => {
                let mut bytes = c.take_bytes();
                match &c.b.store {
                    Store::Struct { .. } => {
                        bytes.begin_object();
                        c.state = State::Struct {
                            rest: bytes,
                            count: 0,
                            unclaimed: false,
                        };
                        c.b.open_row(c.row, c.pool);
                    }
                    _ => {
                        bytes.begin_object();
                        c.state = State::Whole(bytes);
                    }
                }
            }
            Slot::Bytes(b) => b.begin_object(),
            Slot::Skip => {}
        }
    }

    // Each declared field fits or fails on its own, so one failing field does not null its siblings. The keys the
    // declaration does not name are an open object's unclaimed fields, in the order the row had them; a closed object
    // drops each, and the row keeps its fields.
    fn field(&mut self, key: &str) -> Slot<'_> {
        match self {
            Slot::Row(c) => match (&mut c.state, &mut c.b.store) {
                (State::Struct { rest, count, unclaimed }, Store::Struct { fields, open, .. }) => {
                    *unclaimed = false;
                    if let Some((_, field)) = fields.iter_mut().find(|(n, _)| n == key) {
                        Slot::new(field, c.row, c.pool)
                    } else if *open {
                        *count += 1;
                        *unclaimed = true;
                        Slot::Bytes(rest.field(key))
                    } else {
                        Slot::Skip
                    }
                }
                (State::Whole(bytes), _) => Slot::Bytes(bytes.field(key)),
                _ => unreachable!("a field is inside an object"),
            },
            Slot::Bytes(b) => Slot::Bytes(b.field(key)),
            Slot::Skip => Slot::Skip,
        }
    }

    fn unfield(&mut self) {
        match self {
            Slot::Row(c) => match &mut c.state {
                State::Struct {
                    rest,
                    count,
                    unclaimed: true,
                } => {
                    rest.unfield();
                    *count -= 1;
                }
                State::Whole(bytes) => bytes.unfield(),
                _ => {}
            },
            Slot::Bytes(b) => b.unfield(),
            Slot::Skip => {}
        }
    }

    // A declared field written twice keeps the later value, as a row written twice does.
    fn end_object(&mut self, count: usize, repeats: bool) {
        match self {
            Slot::Row(c) => match (&mut c.state, &mut c.b.store) {
                (State::Struct { rest, count, .. }, Store::Struct { fields, unclaimed, .. }) => {
                    let row = c.row;
                    let fits = fields
                        .iter()
                        .all(|(_, f)| f.failed.last().is_none_or(|&(r, _)| r != row));
                    if *count > 0 {
                        rest.end_object(*count, repeats);
                        unclaimed.push_grow(c.pool, &rest.out);
                    } else {
                        unclaimed.push_null_grow(c.pool);
                    }
                    c.b.bytes = std::mem::take(&mut rest.out);
                    c.b.close_row(row, fits, Kind::Object);
                }
                (State::Whole(bytes), _) => {
                    bytes.end_object(count, repeats);
                    c.end_whole();
                }
                _ => unreachable!("an object was begun"),
            },
            Slot::Bytes(b) => b.end_object(count, repeats),
            Slot::Skip => {}
        }
    }
}

/// A column of `ty` holding one 64-bit word per row: an `i64`, a time or a span.
fn words(ty: &DataType, values: Vec<Option<i64>>, pool: &mut BufferPool) -> Column {
    let mut c = Column::alloc(pool, ty, values.len());
    let f = match ty {
        DataType::DateTime => c.datetime_mut(),
        DataType::Duration => c.duration_mut(),
        _ => c.i64_mut(),
    }
    .expect("a column of 64-bit words");
    for (row, v) in values.into_iter().enumerate() {
        f.values[row] = v.unwrap_or(0);
        f.validity.set_valid(row, v.is_some());
    }
    c
}

/// Whether `cell` holds nothing: a null, or, where `blank_is_null`, text with nothing in it, which under a typed column
/// is an empty cell rather than a value.
#[inline(always)]
pub(crate) fn is_empty(cell: Cell<'_, '_>, blank_is_null: bool) -> bool {
    match cell {
        Cell::Text { text, .. } => blank_is_null && text.trim().is_empty(),
        Cell::Tag(Tag::Str(s)) => blank_is_null && s.trim().is_empty(),
        Cell::Tag(_) => false,
        Cell::Variant(b) => b.bytes()[0] == variant::NULL,
    }
}

#[inline(always)]
pub(crate) fn bool_of(cell: Cell<'_, '_>) -> Option<bool> {
    match cell {
        Cell::Text { text, .. } => parse_bool(text),
        Cell::Tag(Tag::Str(s)) => parse_bool(s),
        Cell::Tag(Tag::Bool(x)) => Some(*x),
        _ => None,
    }
}

#[inline(always)]
pub(crate) fn i64_of(cell: Cell<'_, '_>) -> Option<i64> {
    match cell {
        Cell::Text { text, .. } => parse_i64(text),
        Cell::Tag(Tag::Str(s)) => parse_i64(s),
        Cell::Tag(Tag::I64(x)) => Some(*x),
        Cell::Tag(Tag::F64(x)) => whole_i64(*x),
        _ => None,
    }
}

/// Widening is always a coercion.
#[inline(always)]
pub(crate) fn f64_of(cell: Cell<'_, '_>) -> Option<f64> {
    match cell {
        Cell::Text { text, .. } => parse_f64(text),
        Cell::Tag(Tag::Str(s)) => parse_f64(s),
        Cell::Tag(Tag::F64(x)) => Some(*x),
        Cell::Tag(Tag::I64(x)) => Some(*x as f64),
        _ => None,
    }
}

/// A number is an epoch, its unit by magnitude.
#[inline(always)]
pub(crate) fn time_of(cell: Cell<'_, '_>, format: Option<&str>, hint: &mut usize, now: i64) -> Option<i64> {
    match cell {
        Cell::Text { text, .. } => read_time(text, format, hint, now),
        Cell::Tag(Tag::Str(s)) => read_time(s, format, hint, now),
        Cell::Tag(Tag::DateTime(x)) => Some(*x),
        Cell::Tag(Tag::I64(x)) => parse_epoch_digits(&x.to_string()),
        Cell::Tag(Tag::F64(x)) => parse_epoch_digits(&x.to_string()),
        _ => None,
    }
}

/// A number is a count of microseconds. `None` for text that is no duration, a number outside `i64`, and a value of any
/// other type.
#[inline(always)]
pub(crate) fn duration_of(cell: Cell<'_, '_>) -> Option<i64> {
    match cell {
        Cell::Text { text, .. } => parse_duration_text(text),
        Cell::Tag(Tag::Str(s)) => parse_duration_text(s),
        Cell::Tag(Tag::Duration(x) | Tag::I64(x)) => Some(*x),
        Cell::Tag(Tag::F64(x)) => whole_i64(*x),
        _ => None,
    }
}

/// Encode `tag` into `out` as a value of `to`, one of the types a parse reads text as (`schema::read_as`), by the
/// table a declared field converts by. Returns whether it fit; where it did not, `out` holds null. Blank text under a
/// type that is not `str` is null, and fits. `hint` and `now` are a `datetime`'s, as `TypedBuilder` keeps them.
pub(crate) fn encode_as(tag: &Tag<'_>, to: &DataType, hint: &mut usize, now: i64, out: &mut Vec<u8>) -> bool {
    let cell = Cell::Tag(tag);
    if *to != DataType::Str && is_empty(cell, true) {
        variant::put_null(out);
        return true;
    }
    let fit = match to {
        DataType::Str => match tag {
            Tag::Array(_) | Tag::Object(_) => None,
            t => {
                variant::put_str(out, &tag::stringify_scalar(t));
                Some(())
            }
        },
        DataType::I64 => i64_of(cell).map(|v| variant::put_i64(out, v)),
        DataType::F64 => f64_of(cell).map(|v| variant::put_f64(out, v)),
        DataType::Bool => bool_of(cell).map(|v| variant::put_bool(out, v)),
        DataType::DateTime => time_of(cell, None, hint, now).map(|v| variant::put_datetime(out, v)),
        _ => None,
    };
    if fit.is_none() {
        variant::put_null(out);
    }
    fit.is_some()
}

/// The kind a value arrived as, for the tally: a value's own kind; quoted text, a string; other text, the type it
/// parsed to, or a string where it did not parse.
fn arrived(cell: Cell<'_, '_>, parsed: bool, sink: Kind) -> Kind {
    match cell {
        Cell::Text { quoted: false, .. } if parsed => sink,
        Cell::Text { .. } => Kind::Str,
        Cell::Tag(t) => match t {
            Tag::Bool(_) => Kind::Bool,
            // A time, a span and bytes as JSON writes them.
            Tag::I64(_) | Tag::Duration(_) => Kind::Int,
            Tag::F64(_) => Kind::Float,
            Tag::Str(_) | Tag::DateTime(_) | Tag::Bytes(_) => Kind::Str,
            Tag::Array(_) => Kind::Array,
            Tag::Object(_) => Kind::Object,
        },
        // The tag byte alone, as `Tag`'s discriminant above.
        Cell::Variant(b) => match b.bytes()[0] {
            variant::FALSE | variant::TRUE => Kind::Bool,
            variant::I64 | variant::DURATION => Kind::Int,
            variant::F64 => Kind::Float,
            variant::ARRAY => Kind::Array,
            variant::OBJECT => Kind::Object,
            _ => Kind::Str,
        },
    }
}

fn bump(counts: &mut TagCounts, kind: Kind, up: bool) {
    let slot = match kind {
        Kind::Bool => &mut counts.bools,
        Kind::Int => &mut counts.ints,
        Kind::Float => &mut counts.floats,
        Kind::Str => &mut counts.strings,
        Kind::Array => &mut counts.arrays,
        Kind::Object => &mut counts.objects,
    };
    if up {
        *slot += 1;
    } else {
        *slot -= 1;
    }
}

/// Ends a list's row. `before` is the length of the child's failures when the row's elements began. Every element
/// must fit, or the row fails whole. Returns whether the row fits.
fn end_list(offsets: &mut Vec<u32>, valid: &mut Vec<bool>, child: &mut TypedBuilder, before: usize) -> bool {
    let fits = child.failed.len() == before;
    child.failed.truncate(before);
    offsets.push(child.filled as u32);
    valid.push(fits);
    fits
}

/// `values` written into a builder for `ty`, row by row: a column of `ty`, and the rows that did not fit.
pub(crate) fn build<'a, 'd: 'a>(
    values: impl Iterator<Item = Option<Cell<'a, 'd>>>,
    rows: usize,
    ty: &DataType,
    time: Option<&TimeSource>,
    now: i64,
    pool: &mut BufferPool,
) -> (Column, Vec<Failed>) {
    let mut b = TypedBuilder::new(ty, time, now, rows, pool);
    for (row, v) in values.enumerate() {
        if let Some(v) = v {
            b.set(row, v, pool);
        }
    }
    b.finish(rows, pool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;

    /// Rows of tags, the way a parser hands them over: `None` where a row holds nothing.
    struct Rows<'d>(Vec<Option<Tag<'d>>>);

    impl<'d> Rows<'d> {
        fn new(rows: usize) -> Rows<'d> {
            Rows(vec![None; rows])
        }

        fn set(&mut self, row: usize, tag: Tag<'d>) {
            self.0[row] = Some(tag);
        }
    }

    fn built(rows: Rows<'_>, ty: &DataType) -> (Column, Vec<usize>, BufferPool) {
        let mut pool = BufferPool::new();
        let n = rows.0.len();
        let (c, failed) = build(
            rows.0.iter().map(|t| t.as_ref().map(Cell::Tag)),
            n,
            ty,
            None,
            0,
            &mut pool,
        );
        (c, failed.into_iter().map(|(row, _)| row).collect(), pool)
    }

    fn object_tag<'d>(fields: Vec<(&'d str, Tag<'d>)>) -> Tag<'d> {
        Tag::Object(fields.into_iter().map(|(k, v)| (Cow::Borrowed(k), v)).collect())
    }

    fn text(s: &str) -> Cell<'_, 'static> {
        Cell::Text { text: s, quoted: false }
    }

    /// A quoted number under a declared `I64` still coerces, and the tally still calls it text.
    #[test]
    fn quoted_text_coerces_and_is_tallied_as_text() {
        let mut pool = BufferPool::new();
        let mut d = TypedBuilder::new(&DataType::I64, None, 0, 0, &mut pool);
        d.set(
            0,
            Cell::Text {
                text: "42",
                quoted: true,
            },
            &mut pool,
        );
        assert_eq!((d.counts().ints, d.counts().strings), (0, 1));
        let (col, failed) = d.finish(1, &mut pool);
        assert!(failed.is_empty());
        assert_eq!(col.i64().unwrap().values, &[42]);
        col.reclaim(&mut pool);
    }

    #[test]
    fn a_string_column_fills_the_rows_it_skips_and_pads_the_end() {
        let mut pool = BufferPool::new();
        let mut d = TypedBuilder::new(&DataType::Str, None, 0, 0, &mut pool);
        d.set(1, text("a"), &mut pool);
        d.set(3, text("b"), &mut pool);
        let (col, failed) = d.finish(5, &mut pool);
        let v = col.var().unwrap();
        assert!(failed.is_empty());
        let valid: Vec<bool> = (0..5).map(|r| v.validity.is_valid(r)).collect();
        assert_eq!(valid, [false, true, false, true, false]);
        assert_eq!(v.get(1), b"a");
        assert_eq!(v.get(3), b"b");
        col.reclaim(&mut pool);
    }

    /// The room a builder is given for rows is a guess: a batch with fewer or more rows makes the same column.
    #[test]
    fn a_builder_holds_its_rows_whatever_room_it_started_with() {
        let mut pool = BufferPool::new();
        for rows in [0, 2, 5, 200] {
            let mut s = TypedBuilder::new(&DataType::Str, None, 0, rows, &mut pool);
            let mut i = TypedBuilder::new(&DataType::I64, None, 0, rows, &mut pool);
            for row in [0, 1, 4] {
                s.set(row, text(&"x".repeat(row * 40)), &mut pool);
                i.set(row, Cell::Tag(&Tag::I64(row as i64)), &mut pool);
            }
            let ((s, _), (i, _)) = (s.finish(5, &mut pool), i.finish(5, &mut pool));
            let (v, n) = (s.var().unwrap(), i.i64().unwrap());
            for row in 0..5 {
                let held = [0, 1, 4].contains(&row);
                assert_eq!(v.validity.is_valid(row), held, "room for {rows}, row {row}");
                assert_eq!(n.validity.is_valid(row), held, "room for {rows}, row {row}");
                if held {
                    assert_eq!(
                        v.get(row),
                        "x".repeat(row * 40).as_bytes(),
                        "room for {rows}, row {row}"
                    );
                    assert_eq!(n.values[row], row as i64, "room for {rows}, row {row}");
                }
            }
            s.reclaim(&mut pool);
            i.reclaim(&mut pool);
        }
    }

    #[test]
    fn the_last_write_to_a_row_wins() {
        let mut pool = BufferPool::new();
        let mut d = TypedBuilder::new(&DataType::Str, None, 0, 0, &mut pool);
        d.set(0, text("first"), &mut pool);
        d.set(0, text("second"), &mut pool);
        d.set(1, Cell::Tag(&Tag::I64(7)), &mut pool);
        assert_eq!(d.counts().present, 2);
        assert_eq!(d.counts().strings, 1);
        assert_eq!(d.counts().ints, 1);
        let (col, failed) = d.finish(2, &mut pool);
        let v = col.var().unwrap();
        assert!(failed.is_empty());
        assert_eq!(v.get(0), b"second");
        assert_eq!(v.get(1), b"7");
        col.reclaim(&mut pool);
    }

    #[test]
    fn a_failure_is_taken_back_by_a_later_write_to_the_same_row() {
        let mut pool = BufferPool::new();
        let mut d = TypedBuilder::new(&DataType::I64, None, 0, 0, &mut pool);
        d.set(0, text("abc"), &mut pool);
        d.set(0, text(" 42 "), &mut pool);
        d.set(1, Cell::Tag(&Tag::F64(1e300)), &mut pool);
        d.set(2, Cell::Tag(&Tag::Str(Cow::Borrowed("9"))), &mut pool);
        assert_eq!((d.counts().ints, d.counts().floats, d.counts().strings), (1, 1, 1));
        let (col, failed) = d.finish(3, &mut pool);
        let f = col.i64().unwrap();
        assert_eq!(failed, vec![(1, Some("1e+300".into()))]);
        assert_eq!(f.values[0], 42);
        assert!(!f.validity.is_valid(1));
        assert_eq!(f.values[2], 9);
        col.reclaim(&mut pool);
    }

    #[test]
    fn a_float_column_widens_an_integer_and_a_bool_column_reads_text() {
        let mut pool = BufferPool::new();
        let mut f = TypedBuilder::new(&DataType::F64, None, 0, 0, &mut pool);
        f.set(0, Cell::Tag(&Tag::I64(3)), &mut pool);
        f.set(1, text("2.5"), &mut pool);
        let (fc, failed) = f.finish(2, &mut pool);
        assert!(failed.is_empty());
        assert_eq!(fc.f64().unwrap().values, &[3.0, 2.5]);
        fc.reclaim(&mut pool);

        let mut b = TypedBuilder::new(&DataType::Bool, None, 0, 0, &mut pool);
        b.set(0, text("true"), &mut pool);
        b.set(2, text("maybe"), &mut pool);
        let (bc, failed) = b.finish(3, &mut pool);
        assert_eq!(failed, vec![(2, Some("\"maybe\"".into()))]);
        let view = bc.bool().unwrap();
        assert!(bits::get_row(view.values, 0));
        assert!(!view.validity.is_valid(1));
        assert!(!view.validity.is_valid(2));
        bc.reclaim(&mut pool);
    }

    #[test]
    fn pinned_matching_tags_all_succeed() {
        let mut vb = Rows::new(2);
        vb.set(0, Tag::I64(1));
        vb.set(1, Tag::I64(2));
        let (c, failed, mut pool) = built(vb, &DataType::I64);
        assert!(failed.is_empty());
        assert_eq!(c.i64().unwrap().values, &[1, 2]);
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_mismatched_tag_fails_that_row_only() {
        let mut vb = Rows::new(2);
        vb.set(0, Tag::I64(1));
        vb.set(1, Tag::Str("nope".into()));
        let (c, failed, mut pool) = built(vb, &DataType::I64);
        assert_eq!(failed, vec![1]);
        {
            let f = c.i64().unwrap();
            assert_eq!(f.values[0], 1);
            assert!(!f.validity.is_valid(1));
        }
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_missing_row_is_null_not_a_failure() {
        let mut vb = Rows::new(2);
        vb.set(0, Tag::I64(1));
        let (c, failed, mut pool) = built(vb, &DataType::I64);
        assert!(failed.is_empty());
        assert!(!c.i64().unwrap().validity.is_valid(1));
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_f64_accepts_i64_tags_by_widening() {
        let mut vb = Rows::new(1);
        vb.set(0, Tag::I64(5));
        let (c, failed, mut pool) = built(vb, &DataType::F64);
        assert!(failed.is_empty());
        assert_eq!(c.f64().unwrap().values[0], 5.0);
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_i64_takes_a_whole_f64_tag_and_refuses_any_other() {
        let mut vb = Rows::new(3);
        vb.set(0, Tag::F64(5.0));
        vb.set(1, Tag::F64(5.5));
        vb.set(2, Tag::F64(1e300));
        let (c, failed, mut pool) = built(vb, &DataType::I64);
        assert_eq!(failed, vec![1, 2]);
        assert_eq!(c.i64().unwrap().values[0], 5);
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_scalar_coerces_a_quoted_rendering_and_str_stringifies() {
        let mut vb = Rows::new(1);
        vb.set(0, Tag::Str("40".into()));
        let (c, failed, mut pool) = built(vb, &DataType::I64);
        assert!(failed.is_empty());
        assert_eq!(c.i64().unwrap().values, &[40]);
        c.reclaim(&mut pool);

        let mut vb = Rows::new(1);
        vb.set(0, Tag::I64(40));
        let (c, failed, mut pool) = built(vb, &DataType::Str);
        assert!(failed.is_empty());
        assert_eq!(c.var().unwrap().get(0), b"40");
        c.reclaim(&mut pool);
    }

    #[test]
    fn a_declared_datetime_reads_as_parse_time_does() {
        let mut vb = Rows::new(4);
        vb.set(0, Tag::Str("2024-01-01T00:00:00Z".into()));
        vb.set(1, Tag::I64(1_700_000_000));
        vb.set(2, Tag::Str("soon".into()));
        vb.set(3, Tag::Str(" ".into()));
        let (c, failed, mut pool) = built(vb, &DataType::DateTime);
        assert_eq!(failed, vec![2]);
        let t = c.datetime().unwrap();
        assert_eq!(t.values[0], 1_704_067_200_000_000);
        assert_eq!(t.values[1], 1_700_000_000_000_000);
        assert!(!t.validity.is_valid(2) && !t.validity.is_valid(3));
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_struct_coerces_declared_fields_and_leaves_missing_ones_null() {
        let mut vb = Rows::new(2);
        vb.set(0, object_tag(vec![("x", Tag::I64(1)), ("y", Tag::Bool(true))]));
        vb.set(1, object_tag(vec![("x", Tag::I64(2))]));
        let ty = DataType::Struct(vec![("x".into(), DataType::I64), ("y".into(), DataType::Bool)], false);
        let (c, failed, mut pool) = built(vb, &ty);
        assert!(failed.is_empty());
        assert_eq!(c.field("x").unwrap().i64().unwrap().values, &[1, 2]);
        let y = c.field("y").unwrap().bool().unwrap();
        assert!(y.validity.is_valid(0));
        assert!(!y.validity.is_valid(1));
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_struct_one_bad_field_fails_the_row_without_nulling_its_siblings() {
        let mut vb = Rows::new(1);
        vb.set(0, object_tag(vec![("x", Tag::I64(1)), ("y", Tag::Str("nope".into()))]));
        let ty = DataType::Struct(vec![("x".into(), DataType::I64), ("y".into(), DataType::I64)], false);
        let (c, failed, mut pool) = built(vb, &ty);
        assert_eq!(failed, vec![0]);
        assert!(c.field("x").unwrap().i64().unwrap().validity.is_valid(0));
        assert!(!c.field("y").unwrap().i64().unwrap().validity.is_valid(0));
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_struct_rejects_a_row_thats_not_an_object_at_all() {
        let mut vb = Rows::new(1);
        vb.set(0, Tag::I64(5));
        let ty = DataType::Struct(vec![("x".into(), DataType::I64)], false);
        let (c, failed, mut pool) = built(vb, &ty);
        assert_eq!(failed, vec![0]);
        c.reclaim(&mut pool);
    }

    #[test]
    fn pinned_array_missing_row_is_null_not_a_failure() {
        let vb = Rows::new(1);
        let (c, failed, mut pool) = built(vb, &DataType::Array(Box::new(DataType::I64)));
        assert!(failed.is_empty());
        assert!(!c.list().unwrap().validity.is_valid(0));
        c.reclaim(&mut pool);
    }

    /// Staged text is charged to the budget as it arrives, so a field past the limit is refused, not held.
    #[test]
    fn staged_text_past_the_budget_is_refused() {
        use crate::core::buffer::{MemoryBudget, catch_over_budget};
        let big = "x".repeat(1 << 16);
        for ty in [DataType::Str, DataType::Struct(vec![], true)] {
            let mut pool = BufferPool::with_budget(MemoryBudget::new(1 << 12));
            let mut b = TypedBuilder::new(&ty, None, 0, 0, &mut pool);
            let tag = object_tag(vec![("k", Tag::Str(Cow::Borrowed(big.as_str())))]);
            let cell = match ty {
                DataType::Str => text(&big),
                _ => Cell::Tag(&tag),
            };
            assert!(catch_over_budget(|| b.set(0, cell, &mut pool)).is_err());
        }
    }

    /// A closed object keeps its fields and drops each other key, at any depth, and the row still fits.
    #[test]
    fn a_closed_object_drops_the_keys_it_does_not_name() {
        let elem = DataType::Struct(vec![("x".into(), DataType::I64)], false);
        let ty = DataType::Struct(vec![("a".into(), DataType::Array(Box::new(elem)))], false);
        let inner = object_tag(vec![("x", Tag::I64(1)), ("y", Tag::I64(2))]);
        let row = object_tag(vec![("a", Tag::Array(vec![Some(inner)])), ("z", Tag::I64(3))]);
        let mut pool = BufferPool::new();
        let mut b = TypedBuilder::new(&ty, None, 0, 0, &mut pool);
        b.set(0, Cell::Tag(&row), &mut pool);
        b.set(1, Cell::Tag(&object_tag(vec![("z", Tag::I64(4))])), &mut pool);
        let (c, failed) = b.finish(2, &mut pool);
        assert!(failed.is_empty());
        let v = tag::to_variant(&c, &mut pool);
        let want = object_tag(vec![(
            "a",
            Tag::Array(vec![Some(object_tag(vec![("x", Tag::I64(1))]))]),
        )]);
        assert_eq!(tag::decode(v.variant().unwrap().get(0)), Some(want));
        v.reclaim(&mut pool);
        c.reclaim(&mut pool);
    }

    /// A single value or object under an array type is the array's one element, converted as an element is: text, a
    /// scalar and an object alike, at the top or inside an object. An element that does not fit fails its row.
    #[test]
    fn a_single_value_is_an_arrays_one_element() {
        let elem = DataType::Struct(vec![("n".into(), DataType::I64)], false);
        let ty = DataType::Struct(
            vec![
                ("a".into(), DataType::Array(Box::new(DataType::I64))),
                ("o".into(), DataType::Array(Box::new(elem))),
            ],
            false,
        );
        let row = object_tag(vec![
            ("a", Tag::Str("7".into())),
            ("o", object_tag(vec![("n", Tag::I64(1))])),
        ]);
        let mut pool = BufferPool::new();
        let mut b = TypedBuilder::new(&ty, None, 0, 0, &mut pool);
        b.set(0, Cell::Tag(&row), &mut pool);
        b.set(1, Cell::Tag(&object_tag(vec![("a", Tag::Str("x".into()))])), &mut pool);
        let (c, failed) = b.finish(2, &mut pool);
        assert_eq!(failed.iter().map(|f| f.0).collect::<Vec<_>>(), vec![1]);
        let v = tag::to_variant(&c, &mut pool);
        let rows = v.variant().unwrap();
        let want = object_tag(vec![
            ("a", Tag::Array(vec![Some(Tag::I64(7))])),
            ("o", Tag::Array(vec![Some(object_tag(vec![("n", Tag::I64(1))]))])),
        ]);
        assert_eq!(tag::decode(rows.get(0)), Some(want));
        v.reclaim(&mut pool);
        c.reclaim(&mut pool);

        let (c, failed, mut pool) = {
            let mut vb = Rows::new(2);
            vb.set(0, Tag::I64(5));
            vb.set(1, Tag::Str("x".into()));
            built(vb, &DataType::Array(Box::new(DataType::I64)))
        };
        assert_eq!(failed, vec![1]);
        let v = tag::to_variant(&c, &mut pool);
        assert_eq!(
            tag::decode(v.variant().unwrap().get(0)),
            Some(Tag::Array(vec![Some(Tag::I64(5))]))
        );
        v.reclaim(&mut pool);
        c.reclaim(&mut pool);
    }

    /// An object takes text when it is open or names `#text`, whatever else it names.
    #[test]
    fn an_open_object_or_one_naming_text_takes_text() {
        assert!(takes_text(true, std::iter::empty()));
        assert!(takes_text(false, ["@a", TEXT].into_iter()));
        assert!(!takes_text(false, ["@a", "text"].into_iter()));
    }

    /// Text under an object type is the object's `#text`: a declared `#text` converts it, an open object without one
    /// keeps it among its unclaimed fields, and a closed one without one refuses it. At the top and inside an object
    /// alike. Any other scalar does not fit.
    #[test]
    fn text_under_an_object_type_is_its_text() {
        let elem = DataType::Struct(vec![(TEXT.into(), DataType::I64), ("@a".into(), DataType::Str)], false);
        let ty = DataType::Struct(
            vec![("d".into(), elem), ("o".into(), DataType::Struct(vec![], true))],
            false,
        );
        let row = object_tag(vec![("d", Tag::Str("42".into())), ("o", Tag::Str("x".into()))]);
        let mut pool = BufferPool::new();
        let mut b = TypedBuilder::new(&ty, None, 0, 0, &mut pool);
        b.set(0, Cell::Tag(&row), &mut pool);
        b.set(1, text("bob"), &mut pool);
        b.set(2, Cell::Tag(&object_tag(vec![("d", Tag::I64(5))])), &mut pool);
        let (c, failed) = b.finish(3, &mut pool);
        assert_eq!(failed.iter().map(|f| f.0).collect::<Vec<_>>(), vec![1, 2]);
        let v = tag::to_variant(&c, &mut pool);
        let rows = v.variant().unwrap();
        let want = object_tag(vec![
            ("d", object_tag(vec![(TEXT, Tag::I64(42))])),
            ("o", object_tag(vec![(TEXT, Tag::Str("x".into()))])),
        ]);
        assert_eq!(tag::decode(rows.get(0)), Some(want));
        assert!(!rows.validity.is_valid(1));
        v.reclaim(&mut pool);
        c.reclaim(&mut pool);
    }

    /// An array of open objects keeps each element's keys its declaration does not name, and a row written twice
    /// keeps only the later array: one failing element fails that row whole.
    #[test]
    fn an_array_of_objects_written_twice_keeps_the_later_one() {
        let ty = DataType::Array(Box::new(DataType::Struct(vec![("a".into(), DataType::I64)], true)));
        let first = Tag::Array(vec![Some(object_tag(vec![("a", Tag::I64(1)), ("z", Tag::I64(9))]))]);
        let second = Tag::Array(vec![
            Some(object_tag(vec![("a", Tag::I64(2))])),
            None,
            Some(object_tag(vec![("a", Tag::Str("x".into()))])),
        ]);
        let mut pool = BufferPool::new();
        let mut b = TypedBuilder::new(&ty, None, 0, 0, &mut pool);
        b.set(0, Cell::Tag(&first), &mut pool);
        b.set(0, Cell::Tag(&second), &mut pool);
        b.set(1, Cell::Tag(&first), &mut pool);
        assert_eq!(b.counts().arrays, 2);
        let (c, failed) = b.finish(3, &mut pool);
        assert_eq!(failed, vec![(0, None)]);
        let v = tag::to_variant(&c, &mut pool);
        let rows = v.variant().unwrap();
        assert!(!rows.validity.is_valid(0));
        assert_eq!(tag::decode(rows.get(1)), Some(first));
        assert!(!rows.validity.is_valid(2));
        v.reclaim(&mut pool);
        c.reclaim(&mut pool);
    }
}
