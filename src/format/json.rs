//! Batch → JSON serialization.
//!
//! Columns are flat, one per leaf (design doc, Columnar data model). Nesting happens once, here: the serializer walks
//! the plan's name tree (`plan::tree`), which gives each object its fields and the slot of its unclaimed fields. At
//! every object it writes the fields, then the unclaimed fields' keys that no field claims and no rename took away.
//! `Struct` columns nest structurally, a field's name split at its dots as a path is.
//!
//! Every non-null field is serialized; nulling a field is how a pipeline excludes it. A null field is omitted from its
//! object, and an object all of whose fields are null disappears too. Array elements are the exception: a null element
//! is written as `null`, since omitting it would shift every later index.
//!
//! A row is written by a program of steps: fixed text, a leaf's value, an object's unclaimed fields. The program
//! follows from the row's pattern, which says which leaves and which unclaimed fields hold a value, so it holds no
//! null field and no object with nothing under it. A `Writer` makes each pattern's program once per batch and every
//! row of that pattern runs it.
//!
//! A variant writes each row's value as it is.
//!
//! `DateTime` writes as ISO 8601 (`"1970-01-01T00:00:00.000000Z"`);
//! `Duration` writes as an integer count of microseconds, the unit it is held in.
//! `Bytes` writes as a base64 string ([`BytesForm`]).

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write as _;

use crate::core::bits;
use crate::core::column::{Column, DataType, Fixed, Scalar, Validity, VarLen};
use crate::core::variant::{self, Encoded, Value};
use crate::format::bytes_text::BytesForm;
use crate::format::record::{At, Field, Key, Leaf, Object, RecordView, View};

/// How deep a key sits in a document before a dotted name stops nesting, counted from the row's own object: the
/// objects the data nests and the objects a dotted name makes count alike. A name reaching this level keeps its
/// remaining segments as one key. Half of `json_scan`'s bound on the input, so a document this writes reads back
/// through that scanner with room for the nesting the data itself had; and it is what keeps a key a producer
/// controls from recursing the writer off its stack, however many structs and arrays it sits inside.
pub(crate) const MAX_NESTING: usize = 64;

impl RecordView<'_> {
    /// The text of the value at `name`, a dotted name, on `row`, as `scalar_text` gives it: a field's, or a key of
    /// the unclaimed fields of the deepest object on the way to it. For a field used as an identity.
    pub(crate) fn text(&self, name: &str, row: usize) -> Option<String> {
        match self.at(name, row)? {
            At::Leaf(col) => scalar_text(col, row),
            At::Unclaimed(value) => scalar(|out| write_variant(value, out)),
        }
    }

    /// Writes `row`'s JSON document into `out`, clearing it first. A batch's rows are written by a `Writer`.
    pub(crate) fn write_row(&self, row: usize, out: &mut Vec<u8>) {
        out.clear();
        if !write_object(&self.root, None, &self.leaves, row, out) {
            out.extend_from_slice(b"{}");
        }
    }

    pub(crate) fn row(&self, row: usize) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_row(row, &mut out);
        out
    }
}

/// Writes a batch's rows as JSON documents, a program per pattern (see the module doc). The patterns are made when
/// the writer is made, a column at a time; each program at the first row of its pattern.
pub(crate) struct Writer<'r> {
    view: &'r RecordView<'r>,
    /// Each row's pattern, `words` words per row: a bit per validity `pattern_columns` names, set when it holds a value.
    patterns: Vec<u64>,
    words: usize,
    programs: Vec<Program<'r>>,
    /// Each pattern's program, by its index in `programs`.
    by_pattern: HashMap<Box<[u64]>, usize>,
    /// The row written last, and the index in `programs` of its program, as `(row, index)`. `None` before any row is
    /// written.
    last: Option<(usize, usize)>,
    stack: Vec<Frame<'r>>,
}

impl<'r> Writer<'r> {
    /// A writer of the first `rows` rows of `view`.
    pub(crate) fn new(view: &'r RecordView<'r>, rows: usize) -> Writer<'r> {
        let mut columns = Vec::new();
        pattern_columns(&view.root, &mut columns);
        let words = columns.len().div_ceil(64).max(1);
        let mut patterns = vec![0u64; rows * words];
        for (n, validity) in columns.iter().enumerate() {
            let (word, bit) = (n / 64, 1u64 << (n % 64));
            for (i, mut valid) in validity.bits().iter().copied().enumerate() {
                while valid != 0 {
                    let row = i * 64 + valid.trailing_zeros() as usize;
                    valid &= valid - 1;
                    if row < rows {
                        patterns[row * words + word] |= bit;
                    }
                }
            }
        }
        Writer {
            view,
            patterns,
            words,
            programs: Vec::new(),
            by_pattern: HashMap::new(),
            last: None,
            stack: Vec::new(),
        }
    }

    /// Writes `row`'s JSON document into `out`, clearing it first.
    pub(crate) fn write_row(&mut self, row: usize, out: &mut Vec<u8>) {
        out.clear();
        let words = self.words;
        let pattern = |row: usize| row * words..(row + 1) * words;
        let index = match self.last {
            // Rows of one pattern come in runs, so a row with the same pattern as the last row needs no lookup.
            Some((previous, index)) if self.patterns[pattern(previous)] == self.patterns[pattern(row)] => index,
            _ => match self.by_pattern.get(&self.patterns[pattern(row)]) {
                Some(&index) => index,
                None => {
                    let mut program = Program::new();
                    compile(&self.view.root, None, false, &self.view.leaves, row, 1, &mut program);
                    let index = self.programs.len();
                    self.programs.push(program);
                    self.by_pattern.insert(self.patterns[pattern(row)].into(), index);
                    index
                }
            },
        };
        self.last = Some((row, index));
        run(&self.programs[index], None, row, &mut self.stack, out);
        // The comma that follows the object, or `{}` when it wrote nothing.
        if out.pop().is_none() {
            out.extend_from_slice(b"{}");
        }
    }
}

/// The validities that tell one row's pattern from another's: the validities of each leaf and of each object's
/// unclaimed fields that hold a null on some row. Any other holds a value on every row or on none, the same for every
/// pattern.
fn pattern_columns<'v>(o: &'v Object, out: &mut Vec<&'v Validity>) {
    out.extend(o.unclaimed_validity().filter(|v| v.has_nulls()));
    for (_, field) in &o.fields {
        match field {
            Field::Leaf(col, _) => out.extend(col.validity().filter(|v| v.has_nulls())),
            Field::Object(child) => pattern_columns(child, out),
        }
    }
}

/// A pattern's program: its steps, and the fixed text they write.
pub(crate) struct Program<'r> {
    steps: Vec<Step<'r>>,
    text: Vec<u8>,
}

/// One step of a program. Every member it writes ends in a comma, so the text between two values is fixed; the end
/// of an object takes the last comma back.
enum Step<'r> {
    /// Fixed text: keys, braces, quotes and commas.
    Text(std::ops::Range<usize>),
    /// A string leaf's characters, escaped unless no row of its column holds a byte JSON escapes.
    Str {
        rows: &'r VarLen<'r>,
        plain: bool,
    },
    I64 {
        rows: &'r Fixed<'r, i64>,
    },
    /// A leaf of another type that always writes a value.
    Value {
        col: &'r Column,
        ty: &'r DataType,
        depth: usize,
    },
    /// A leaf that can write nothing: a float JSON cannot hold, an empty struct, a null variant. Its key, its value
    /// and a comma, or nothing.
    Maybe {
        key: &'r [u8],
        col: &'r Column,
        ty: &'r DataType,
        depth: usize,
    },
    /// An object that can write nothing, or holds unclaimed fields: its key, unless it is the program's own object,
    /// then `{`. Its unclaimed fields are read here.
    Open {
        key: Option<&'r Key>,
        object: &'r Object<'r>,
        unclaimed: bool,
    },
    /// The object that the latest unclosed `Open` opened: its unclaimed fields' keys, then `}`.
    Close,
    /// The end of an object whose last member can write nothing.
    End,
}

/// An object `run` has opened.
struct Frame<'r> {
    object: &'r Object<'r>,
    /// What its unclaimed fields hold on the row.
    own: Option<Encoded<'r>>,
    /// Where its key starts, and where its `{` is.
    before: usize,
    brace: usize,
}

impl<'r> Program<'r> {
    fn new() -> Program<'r> {
        Program {
            steps: Vec::new(),
            text: Vec::new(),
        }
    }

    fn text(&mut self, text: &[u8]) {
        let start = self.text.len();
        self.text.extend_from_slice(text);
        match self.steps.last_mut() {
            Some(Step::Text(range)) if range.end == start => range.end = self.text.len(),
            _ => self.steps.push(Step::Text(start..self.text.len())),
        }
    }

    /// `}` after an object's last member, in place of its comma when the program knows it wrote one.
    fn end(&mut self) {
        match self.steps.last_mut() {
            Some(Step::Text(range)) if self.text[range.end - 1] == b',' => {
                self.text.truncate(range.end - 1);
                range.end -= 1;
                self.text(b"},");
            }
            _ => self.steps.push(Step::End),
        }
    }
}

/// Whether `col` always writes a value when it holds one.
fn always_writes(col: &Column, ty: &DataType) -> bool {
    match col.constant_value() {
        Some(Scalar::F64(_) | Scalar::Variant(_)) => false,
        Some(_) => true,
        None => !matches!(
            ty,
            DataType::Null | DataType::F64 | DataType::Struct(..) | DataType::Variant
        ),
    }
}

/// Whether `o` writes a member on `row` whatever its values are.
fn certain(o: &Object, leaves: &[Leaf], row: usize) -> bool {
    o.fields.iter().any(|(_, field)| match field {
        Field::Leaf(col, idx) => match &leaves[*idx].view {
            View::Str(rows, _) => rows.validity.is_valid(row),
            View::I64(rows) => rows.validity.is_valid(row),
            View::Other => !col.is_unbound() && col.is_valid(row) && always_writes(col, &leaves[*idx].ty),
        },
        Field::Object(child) => certain(child, leaves, row),
    })
}

/// The steps that write `o` on `row`, and on every row of its pattern, followed by a comma. Nothing if `o` can
/// write nothing on it. `key` is `o`'s key, `None` for the program's own object. `inherits` says whether `o`'s
/// parent's unclaimed fields can hold a value on the row. `depth` is the level of `o`'s keys, 1 at the row's own
/// object.
fn compile<'r>(
    o: &'r Object<'r>,
    key: Option<&'r Key>,
    inherits: bool,
    leaves: &'r [Leaf<'r>],
    row: usize,
    depth: usize,
    p: &mut Program<'r>,
) {
    let unclaimed = o.may_hold_unclaimed(row, inherits);
    // An object that may write nothing, or holds unclaimed fields, is settled as it runs; any other is fixed text.
    let open = unclaimed || !certain(o, leaves, row);
    let start = p.steps.len();
    if open {
        p.steps.push(Step::Open {
            key,
            object: o,
            unclaimed,
        });
    } else {
        p.text(key.map_or(&b""[..], |k| &k.quoted));
        p.text(b"{");
    }
    for (key, field) in &o.fields {
        let k = key.quoted.as_slice();
        match field {
            Field::Leaf(col, idx) => match &leaves[*idx].view {
                View::Str(rows, plain) if rows.validity.is_valid(row) => {
                    p.text(k);
                    p.text(b"\"");
                    p.steps.push(Step::Str {
                        rows,
                        plain: *plain.get_or_init(|| needs_no_escape(rows)),
                    });
                    p.text(b"\",");
                }
                View::I64(rows) if rows.validity.is_valid(row) => {
                    p.text(k);
                    p.steps.push(Step::I64 { rows });
                    p.text(b",");
                }
                View::Other if !col.is_unbound() && col.is_valid(row) => {
                    let ty = &leaves[*idx].ty;
                    if always_writes(col, ty) {
                        p.text(k);
                        p.steps.push(Step::Value { col, ty, depth });
                        p.text(b",");
                    } else {
                        p.steps.push(Step::Maybe { key: k, col, ty, depth });
                    }
                }
                View::Str(..) | View::I64(_) | View::Other => {}
            },
            Field::Object(child) => compile(child, Some(key), unclaimed, leaves, row, depth + 1, p),
        }
    }
    match open {
        true if p.steps.len() == start + 1 && !unclaimed => p.steps.truncate(start),
        true => p.steps.push(Step::Close),
        false => p.end(),
    }
}

/// Runs `p` on `row`, writing its object followed by a comma. `inherited` is what the unclaimed fields of that
/// object's parent hold at its key.
fn run<'r>(p: &Program<'r>, inherited: Option<Encoded<'r>>, row: usize, stack: &mut Vec<Frame<'r>>, out: &mut Vec<u8>) {
    stack.clear();
    for step in &p.steps {
        match step {
            Step::Text(range) => out.extend_from_slice(&p.text[range.clone()]),
            Step::Str { rows, plain: true } => out.extend_from_slice(rows.get(row)),
            Step::Str { rows, plain: false } => write_json_chars(rows.get(row), out),
            Step::I64 { rows } => out.extend_from_slice(itoa::Buffer::new().format(rows.values[row]).as_bytes()),
            Step::Value { col, ty, depth } => {
                write_value_at(col, ty, row, *depth, out);
            }
            Step::Maybe { key, col, ty, depth } => {
                let before = out.len();
                out.extend_from_slice(key);
                if write_value_at(col, ty, row, *depth, out) {
                    out.push(b',');
                } else {
                    out.truncate(before);
                }
            }
            Step::Open { key, object, unclaimed } => {
                let before = out.len();
                let inherited = match (key, stack.last()) {
                    // Only an object that inherits reads what its parent's unclaimed fields hold at its key.
                    (Some(_), Some(_)) if !*unclaimed || !object.inherits() => None,
                    (Some(key), Some(parent)) => {
                        let own = parent.own.filter(|v| variant::is_object(*v));
                        parent.object.member(own, &key.raw)
                    }
                    _ => inherited,
                };
                if let Some(key) = key {
                    out.extend_from_slice(&key.quoted);
                }
                let brace = out.len();
                out.push(b'{');
                stack.push(Frame {
                    object,
                    own: if *unclaimed {
                        object.unclaimed_at(row, inherited)
                    } else {
                        None
                    },
                    before,
                    brace,
                });
            }
            Step::Close => {
                let f = stack.pop().expect("an object is open");
                if out.last() == Some(&b',') {
                    out.pop();
                }
                let mut wrote = out.len() > f.brace + 1;
                if let Some(Value::Object(entries)) = f.own.filter(|v| variant::is_object(*v)).map(variant::read) {
                    wrote = write_members(entries, |key| f.object.claims(key), wrote, out);
                }
                if wrote {
                    out.extend_from_slice(b"},");
                    continue;
                }
                // When nothing is written and the unclaimed fields hold a value that is no object, that value is
                // written instead.
                out.truncate(f.brace);
                if f.own.is_some_and(|v| !variant::is_object(v) && write_variant(v, out)) {
                    out.push(b',');
                } else {
                    out.truncate(f.before);
                }
            }
            Step::End => {
                if out.last() == Some(&b',') {
                    out.pop();
                }
                out.extend_from_slice(b"},");
            }
        }
    }
}

/// Writes `o` for `row`: its fields, then its unclaimed fields' keys no field claims. Returns whether anything was
/// written; `false` means every field under it was null, and the caller omits it. When nothing is written and the
/// unclaimed fields hold a value that is no object, that value is written instead. `inherited` is what the parent's
/// unclaimed fields hold at this object's key.
pub(crate) fn write_object(
    o: &Object,
    inherited: Option<Encoded>,
    leaves: &[Leaf],
    row: usize,
    out: &mut Vec<u8>,
) -> bool {
    let mut p = Program::new();
    compile(o, None, inherited.is_some(), leaves, row, 1, &mut p);
    let start = out.len();
    run(&p, inherited, row, &mut Vec::new(), out);
    // The comma that follows the object.
    out.pop();
    out.len() > start
}

/// One variant as JSON, as it arrived. `false`, writing nothing, where there is nothing to write: a null, a
/// float JSON cannot hold, or an object with nothing in it, as an object of null fields is omitted.
pub(crate) fn write_variant(v: Encoded, out: &mut Vec<u8>) -> bool {
    match variant::read(v) {
        Value::Null => false,
        Value::Bool(v) => {
            out.extend_from_slice(if v { b"true" } else { b"false" });
            true
        }
        Value::I64(v) => {
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            true
        }
        Value::F64(v) => write_f64(v, out),
        Value::Str(s) => {
            write_json_string(s.as_bytes(), out);
            true
        }
        // A time, a span and bytes as their columns write them.
        Value::DateTime(v) => {
            write_iso8601_micros(v, out);
            true
        }
        Value::Duration(v) => {
            crate::ops::datetime::write_duration_micros_bare(v, out);
            true
        }
        Value::Bytes(b) => {
            write_base64_string(b, out);
            true
        }
        Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                if !write_variant(item, out) {
                    out.extend_from_slice(b"null");
                }
            }
            out.push(b']');
            true
        }
        Value::Object(entries) => write_members_object(entries, |_| false, out),
    }
}

/// The members of a variant object `claimed` leaves, as one JSON object. `false`, writing nothing, where none has a
/// value.
pub(crate) fn write_members_object<'v>(
    entries: impl Iterator<Item = (&'v str, Encoded<'v>)>,
    claimed: impl Fn(&str) -> bool,
    out: &mut Vec<u8>,
) -> bool {
    let start = out.len();
    out.push(b'{');
    if write_members(entries, claimed, false, out) {
        out.push(b'}');
        return true;
    }
    out.truncate(start);
    false
}

/// The members of a variant object `claimed` leaves, each `"key":value`, a comma before each where `wrote_any` or one
/// came before it. A member with no value is left out. Whether anything was written, counting `wrote_any`.
fn write_members<'v>(
    entries: impl Iterator<Item = (&'v str, Encoded<'v>)>,
    claimed: impl Fn(&str) -> bool,
    mut wrote_any: bool,
    out: &mut Vec<u8>,
) -> bool {
    for (key, value) in entries {
        if claimed(key) {
            continue;
        }
        let before = out.len();
        if wrote_any {
            out.push(b',');
        }
        write_json_string(key.as_bytes(), out);
        out.push(b':');
        if write_variant(value, out) {
            wrote_any = true;
        } else {
            out.truncate(before);
        }
    }
    wrote_any
}

/// `write_object` over a `Struct`'s fields, whose names are literal keys rather than dotted paths. `depth` is the
/// level of the fields.
fn write_object_fields<'a>(
    fields: impl IntoIterator<Item = (&'a str, &'a Column, &'a DataType)>,
    row: usize,
    depth: usize,
    out: &mut Vec<u8>,
) -> bool {
    let start = out.len();
    out.push(b'{');
    let mut wrote_any = false;
    for (key, col, ty) in fields {
        let before = out.len();
        if wrote_any {
            out.push(b',');
        }
        write_json_string(key.as_bytes(), out);
        out.push(b':');
        if write_value_at(col, ty, row, depth, out) {
            wrote_any = true;
        } else {
            out.truncate(before);
        }
    }
    if wrote_any {
        out.push(b'}');
        true
    } else {
        out.truncate(start);
        false
    }
}

// ---------------------------------------------------------------------------
// Scalar / recursive value writing
// ---------------------------------------------------------------------------

/// Write `col[row]` as JSON, as its own document: a struct's fields are the document's own keys, at level 1. Returns
/// `false`, writing nothing, when the value is null. `ty` is `col`'s own type, which every caller already has.
pub(crate) fn write_value(col: &Column, ty: &DataType, row: usize, out: &mut Vec<u8>) -> bool {
    write_value_at(col, ty, row, 0, out)
}

/// `write_value` for a value whose key sits `depth` levels into a document. The level bounds how far a dotted name
/// inside a struct still nests (`MAX_NESTING`).
#[inline(always)]
fn write_value_at(col: &Column, ty: &DataType, row: usize, depth: usize, out: &mut Vec<u8>) -> bool {
    if col.is_unbound() {
        return false;
    }
    // A constant column is written from its value; nothing here needs it as rows.
    if let Some(value) = col.constant_value() {
        return write_scalar(value, out);
    }
    match ty {
        // A null column holds no value.
        DataType::Null => false,
        DataType::Bool => {
            let b = col.bool().unwrap();
            if !b.validity.is_valid(row) {
                return false;
            }
            out.extend_from_slice(if bits::get_row(b.values, row) {
                b"true"
            } else {
                b"false"
            });
            true
        }
        DataType::I64 => {
            let f = col.i64().unwrap();
            if !f.validity.is_valid(row) {
                return false;
            }
            out.extend_from_slice(itoa::Buffer::new().format(f.values[row]).as_bytes());
            true
        }
        DataType::F64 => {
            let f = col.f64().unwrap();
            if !f.validity.is_valid(row) {
                return false;
            }
            write_f64(f.values[row], out)
        }
        DataType::DateTime => {
            let f = col.datetime().unwrap();
            if !f.validity.is_valid(row) {
                return false;
            }
            write_iso8601_micros(f.values[row], out);
            true
        }
        DataType::Duration => {
            let f = col.duration().unwrap();
            if !f.validity.is_valid(row) {
                return false;
            }
            crate::ops::datetime::write_duration_micros_bare(f.values[row], out);
            true
        }
        DataType::Str => {
            let v = col.var().unwrap();
            if !v.validity.is_valid(row) {
                return false;
            }
            write_json_string(v.get(row), out);
            true
        }
        DataType::Bytes => {
            let v = col.var().unwrap();
            if !v.validity.is_valid(row) {
                return false;
            }
            write_base64_string(v.get(row), out);
            true
        }
        DataType::Array(elem_ty) => {
            let l = col.list().unwrap();
            if !l.validity.is_valid(row) {
                return false;
            }
            let (s, e) = (l.offsets[row] as usize, l.offsets[row + 1] as usize);
            out.push(b'[');
            for (i, idx) in (s..e).enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_value_or_null(l.child, elem_ty, idx, depth + 1, out);
            }
            out.push(b']');
            true
        }
        // A struct holding unclaimed fields is written from the row's whole object: its fields, then those keys.
        DataType::Struct(..) if col.unclaimed_fields().is_some() => match crate::format::tag::row_tag(col, row) {
            Some(tag) => write_variant(crate::format::tag::encoded(&tag).get(), out),
            None => false,
        },
        DataType::Struct(fields, _) => {
            let named = fields.iter().map(|(n, t)| (n.as_str(), col.field(n).unwrap(), t));
            write_object_fields(named, row, depth + 1, out)
        }
        DataType::Variant => {
            let v = col.variant().unwrap();
            v.validity.is_valid(row) && write_variant(v.get(row), out)
        }
    }
}

/// One value as JSON, the way `write_value` writes a row of its type. `false` for a float JSON cannot hold.
pub(crate) fn write_scalar(value: &Scalar, out: &mut Vec<u8>) -> bool {
    match value {
        Scalar::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Scalar::I64(x) => out.extend_from_slice(itoa::Buffer::new().format(*x).as_bytes()),
        Scalar::F64(x) => return write_f64(*x, out),
        Scalar::DateTime(x) => write_iso8601_micros(*x, out),
        Scalar::Duration(x) => crate::ops::datetime::write_duration_micros_bare(*x, out),
        Scalar::Str(s) => write_json_string(s.as_bytes(), out),
        Scalar::Bytes(b) => write_base64_string(b, out),
        Scalar::Variant(v) => return write_variant(v.get(), out),
    }
    true
}

/// One scalar's text: the string (`as_string`) of the JSON this row writes for it. For a field used as an identity (an
/// Elasticsearch `_id`): a `DateTime` renders as its ISO-8601 text, not a micros count. `None` for null, unbound, and
/// an array or object.
pub fn scalar_text(col: &Column, row: usize) -> Option<String> {
    scalar(|out| write_value(col, &col.data_type(), row, out))
}

/// The string (`as_string`) of the JSON `write` writes for one value; `None` when `write` writes nothing, or writes
/// an array or an object.
fn scalar(write: impl FnOnce(&mut Vec<u8>) -> bool) -> Option<String> {
    let mut doc = Vec::new();
    (write(&mut doc) && !matches!(doc.first(), Some(b'[' | b'{'))).then(|| as_string(&doc).into_owned())
}

/// `doc`, one value's JSON, as its string: a JSON string as the string itself, and any other value as its JSON.
pub(crate) fn as_string(doc: &[u8]) -> Cow<'_, str> {
    let json = std::str::from_utf8(doc).expect("JSON is UTF-8");
    match json.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        Some(text) if !text.contains('\\') => Cow::Borrowed(text),
        Some(_) => (super::json_scan::Reader::of_str(json).string().ok().flatten()).expect("a JSON string"),
        None => Cow::Borrowed(json),
    }
}

/// `write_value_at`, but a null value writes `null`.
#[inline(always)]
fn write_value_or_null(col: &Column, ty: &DataType, row: usize, depth: usize, out: &mut Vec<u8>) {
    if !write_value_at(col, ty, row, depth, out) {
        out.extend_from_slice(b"null");
    }
}

/// A float as the shortest text that reads back as the same float, always with a decimal point or an exponent, so
/// `6.0` is not read back as an integer, which would make the first document it appears in set an Elasticsearch
/// field's type to integer. Returns `false`, having written nothing, for NaN and the infinities, which JSON cannot
/// hold: a dropped field beats invalid output.
fn write_f64(v: f64, out: &mut Vec<u8>) -> bool {
    if !v.is_finite() {
        return false;
    }
    out.extend_from_slice(zmij::Buffer::new().format_finite(v).as_bytes());
    true
}

/// `bytes` as a JSON string: base64 ([`BytesForm`]), quoted. The base64 alphabet needs no escape.
pub(crate) fn write_base64_string(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    BytesForm::Base64.write(bytes, out);
    out.push(b'"');
}

/// `s` must be valid UTF-8. `pub(crate)` so `metrics` shares one escaper.
pub(crate) fn write_json_string(s: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    write_json_chars(s, out);
    out.push(b'"');
}

/// The length of what [`write_json_string`] writes for `s`, quotes included.
pub(crate) fn json_string_len(s: &str) -> usize {
    let escaped = |b: u8| short_escape(b).map_or(if b < 0x20 { 6 } else { 1 }, |_| 2);
    2 + s.bytes().map(escaped).sum::<usize>()
}

/// The byte JSON writes after a backslash to escape `b` in two bytes, as `n` for `\n`; `None` for any other byte.
fn short_escape(b: u8) -> Option<u8> {
    Some(match b {
        b'"' | b'\\' => b,
        0x08 => b'b',
        0x0C => b'f',
        b'\n' => b'n',
        b'\r' => b'r',
        b'\t' => b't',
        _ => return None,
    })
}

/// `s`'s characters as a JSON string holds them, escaped, without the quotes.
fn write_json_chars(s: &[u8], out: &mut Vec<u8>) {
    let mut clean = 0; // start of the run of bytes that need no escape
    let mut i = 0;
    while i < s.len() {
        // Eight bytes at a time. A word with no byte to escape is written whole. In a word with one, the lowest flagged
        // byte is the first byte to escape, so writing resumes there.
        if i + 8 <= s.len() {
            let flagged = needing_escape(u64::from_le_bytes(s[i..i + 8].try_into().expect("eight bytes")));
            if flagged == 0 {
                i += 8;
                continue;
            }
            i += (flagged.trailing_zeros() / 8) as usize;
        }
        let b = s[i];
        match short_escape(b) {
            Some(byte) => {
                out.extend_from_slice(&s[clean..i]);
                out.extend_from_slice(&[b'\\', byte]);
            }
            None if b < 0x20 => {
                out.extend_from_slice(&s[clean..i]);
                write!(out, "\\u{b:04x}").unwrap();
            }
            None => {
                i += 1;
                continue;
            }
        }
        i += 1;
        clean = i;
    }
    out.extend_from_slice(&s[clean..]);
}

/// Whether no row of `v` holds a byte JSON escapes.
pub(crate) fn needs_no_escape(v: &VarLen) -> bool {
    let (Some(first), Some(last)) = (v.offsets.first(), v.offsets.last()) else {
        return true;
    };
    let bytes = &v.data[*first as usize..*last as usize];
    let (words, rest) = bytes.as_chunks::<8>();
    let clean = words.iter().all(|w| needing_escape(u64::from_le_bytes(*w)) == 0);
    clean && rest.iter().all(|&b| b >= 0x20 && b != b'"' && b != b'\\')
}

/// Returns the top bit of each byte of `word` that is `"`, `\` or below 0x20, and, when a borrow reaches it, of a byte
/// above such a byte, as a false positive. The classic word-at-a-time test: a byte equal to `x` is found as a zero in
/// `word ^ x`, and a zero byte in `v` sets the top bit of that byte in `(v - 0x01..) & !v & 0x80..`; a byte below 0x20
/// sets the top bit of `(v - 0x20..)` when `v`'s own top bit is clear.
///
/// The error is one-sided, which is what makes it safe to skip eight bytes on `0`. A borrow out of one byte can light
/// the byte above it, so a byte that needs no escape is sometimes flagged, but only above one that does: the lowest
/// flagged byte always needs one. A byte needing an escape always sets its own top bit, and the test for bytes below
/// `x` holds for any `x` up to 0x80, so 0x20 is safe.
#[inline(always)]
fn needing_escape(word: u64) -> u64 {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGHS: u64 = 0x8080_8080_8080_8080;
    let zeros = |v: u64| v.wrapping_sub(ONES) & !v & HIGHS;
    let below_space = word.wrapping_sub(0x2020_2020_2020_2020) & !word & HIGHS;
    below_space | zeros(word ^ (ONES * u64::from(b'"'))) | zeros(word ^ (ONES * u64::from(b'\\')))
}

// ---------------------------------------------------------------------------
// Timestamps
// ---------------------------------------------------------------------------

/// Epoch microseconds → `"YYYY-MM-DDTHH:MM:SS.ffffffZ"`. The text is `ops::datetime`'s; the quotes are JSON's.
fn write_iso8601_micros(micros: i64, out: &mut Vec<u8>) {
    out.push(b'"');
    crate::ops::datetime::write_iso8601_micros_bare(micros, out);
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::buffer::BufferPool;
    use crate::core::column::{Column, StrBuilder, VarType};
    use crate::core::id::{SlotId, Slots};
    use crate::format::tag::Tag;
    use crate::plan::tree::{self, Node};

    /// The escaper writes what escaping one byte at a time writes, for any bytes, wherever in a word the bytes to
    /// escape fall.
    #[test]
    fn escaping_a_word_at_a_time_writes_what_a_byte_at_a_time_writes() {
        let one_at_a_time = |s: &[u8]| {
            let mut out = Vec::new();
            for &b in s {
                match short_escape(b) {
                    Some(byte) => out.extend_from_slice(&[b'\\', byte]),
                    None if b < 0x20 => write!(out, "\\u{b:04x}").unwrap(),
                    None => out.push(b),
                }
            }
            out
        };
        crate::fuzz::run(0..20_000, |seed| {
            let mut rng = crate::fuzz::Rng::seeded(seed);
            let s: Vec<u8> = (0..rng.below(40))
                .map(|_| *rng.pick(b"ab \"\\\n\x01\x1f\x7f\xc3\xa9"))
                .collect();
            let mut out = Vec::new();
            write_json_chars(&s, &mut out);
            match out == one_at_a_time(&s) {
                true => Ok(()),
                false => Err(format!("{s:?} wrote {:?}", String::from_utf8_lossy(&out))),
            }
        });
    }

    /// `json_string_len` is the length `write_json_string` writes, for every ASCII byte and one non-ASCII character.
    #[test]
    fn a_json_string_is_as_long_as_its_length_says() {
        for c in (0u8..0x80).map(char::from).chain(['é']) {
            let s = format!("a{c}b");
            let mut out = Vec::new();
            write_json_string(s.as_bytes(), &mut out);
            assert_eq!(json_string_len(&s), out.len(), "{c:?}");
        }
    }

    fn i64_col(pool: &mut BufferPool, vals: &[Option<i64>]) -> Column {
        let mut c = Column::alloc(pool, &DataType::I64, vals.len());
        {
            let f = c.i64_mut().unwrap();
            for (i, v) in vals.iter().enumerate() {
                match v {
                    Some(x) => f.values[i] = *x,
                    None => f.validity.set_valid(i, false),
                }
            }
        }
        c
    }

    fn str_col(pool: &mut BufferPool, vals: &[Option<&str>]) -> Column {
        let mut sb = StrBuilder::new(pool, VarType::Str, vals.len());
        sb.reserve(pool, vals.iter().flatten().map(|s| s.len()).sum());
        for v in vals {
            match v {
                Some(s) => sb.push(s.as_bytes()),
                None => sb.push_null(),
            }
        }
        sb.finish()
    }

    fn bool_col(pool: &mut BufferPool, vals: &[bool]) -> Column {
        let mut c = Column::alloc(pool, &DataType::Bool, vals.len());
        {
            let b = c.bool_mut().unwrap();
            for (i, v) in vals.iter().enumerate() {
                crate::core::bits::set_row(b.values, i, *v);
            }
        }
        c
    }

    // -- JSON string escaping ------------------------------------------------

    #[test]
    fn string_escaping_covers_the_json_special_set() {
        let mut out = Vec::new();
        write_json_string(b"a\"b\\c\nd\te", &mut out);
        assert_eq!(out, br#""a\"b\\c\nd\te""#);
    }

    /// The byte-at-a-time loop `write_json_string` replaced. The oracle it is checked against, so it carries every
    /// escape the real one does.
    fn escape_one_at_a_time(s: &[u8]) -> Vec<u8> {
        let mut out = vec![b'"'];
        for &b in s {
            match b {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0C => out.extend_from_slice(b"\\f"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                0x00..=0x1F => out.extend_from_slice(format!("\\u{b:04x}").as_bytes()),
                _ => out.push(b),
            }
        }
        out.push(b'"');
        out
    }

    /// The word-at-a-time escaper writes what the byte-at-a-time loop writes. Eight-byte steps mean a byte needing an
    /// escape can fall anywhere in a word, or beside another one, so both are swept: every byte value at every
    /// position, then random strings over the whole byte range.
    #[test]
    fn escaping_is_the_same_at_every_offset() {
        let mut fast = Vec::new();
        for len in 0..25 {
            for pos in 0..len {
                for byte in 0..=u8::MAX {
                    let mut input = vec![b'a'; len];
                    input[pos] = byte;
                    fast.clear();
                    write_json_string(&input, &mut fast);
                    assert_eq!(fast, escape_one_at_a_time(&input), "len {len} pos {pos} byte {byte:#x}");
                }
            }
        }

        // One seeded byte never puts two escapes in a word, nor one next to a byte above 0x7F. These do.
        let mut seed = 0x243f_6a88_85a3_08d3u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..20_000 {
            let len = usize::from(next().to_le_bytes()[0]) % 41;
            let input: Vec<u8> = (0..len).map(|_| next().to_le_bytes()[0]).collect();
            fast.clear();
            write_json_string(&input, &mut fast);
            assert_eq!(fast, escape_one_at_a_time(&input), "{input:x?}");
        }

        let mut out = Vec::new();
        write_json_string("héllo wörld ✓ and a tab\there".as_bytes(), &mut out);
        assert_eq!(out, b"\"h\xc3\xa9llo w\xc3\xb6rld \xe2\x9c\x93 and a tab\\there\"");
    }

    #[test]
    fn control_characters_use_u_escapes() {
        let mut out = Vec::new();
        write_json_string(&[0x01], &mut out);
        assert_eq!(out, b"\"\\u0001\"");
    }

    // -- object shape / null omission ----------------------------------------

    #[test]
    fn flat_field_round_trips() {
        let mut pool = BufferPool::new();
        let name = i64_col(&mut pool, &[Some(1), Some(2)]);
        let s = RecordView::from_named([("id", &name)]);
        assert_eq!(s.row(0), br#"{"id":1}"#);
        assert_eq!(s.row(1), br#"{"id":2}"#);
        name.reclaim(&mut pool);
    }

    #[test]
    fn dotted_names_nest() {
        let mut pool = BufferPool::new();
        let ip = str_col(&mut pool, &[Some("1.2.3.4")]);
        let port = i64_col(&mut pool, &[Some(443)]);
        let s = RecordView::from_named([("source.ip", &ip), ("source.port", &port)]);
        assert_eq!(s.row(0), br#"{"source":{"ip":"1.2.3.4","port":443}}"#);
        let s = RecordView::from_named([(r#"labels["app.kubernetes.io/name"]"#, &ip), (r#"["a.b"]"#, &port)]);
        assert_eq!(
            s.row(0),
            br#"{"labels":{"app.kubernetes.io/name":"1.2.3.4"},"a.b":443}"#
        );
        ip.reclaim(&mut pool);
        port.reclaim(&mut pool);
    }

    #[test]
    fn double_underscore_fields_are_hidden_by_default() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1)]);
        let topic = str_col(&mut pool, &[Some("urgent")]);
        let s = over_tree(&[("a", &a), ("__destination.topic", &topic)], None, false);
        assert_eq!(s.row(0), br#"{"a":1}"#);
        a.reclaim(&mut pool);
        topic.reclaim(&mut pool);
    }

    #[test]
    fn a_single_underscore_field_is_ordinary_output_not_internal() {
        let mut pool = BufferPool::new();
        let a = str_col(&mut pool, &[Some("x")]);
        let s = RecordView::from_named([("_a", &a)]);
        assert_eq!(s.row(0), br#"{"_a":"x"}"#);
        a.reclaim(&mut pool);
    }

    #[test]
    fn new_with_internal_serializes_double_underscore_fields_too() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1)]);
        let topic = str_col(&mut pool, &[Some("urgent")]);
        let s = over_tree(&[("a", &a), ("__destination.topic", &topic)], None, true);
        assert_eq!(s.row(0), br#"{"__destination":{"topic":"urgent"},"a":1}"#);
        a.reclaim(&mut pool);
        topic.reclaim(&mut pool);
    }

    #[test]
    fn null_field_is_omitted_not_written_as_null() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1)]);
        let b = i64_col(&mut pool, &[None]);
        let s = RecordView::from_named([("a", &a), ("b", &b)]);
        assert_eq!(s.row(0), br#"{"a":1}"#);
        a.reclaim(&mut pool);
        b.reclaim(&mut pool);
    }

    #[test]
    fn object_with_every_field_null_disappears_entirely() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[None]);
        let s = RecordView::from_named([("outer.a", &a)]);
        assert_eq!(s.row(0), b"{}");
        a.reclaim(&mut pool);
    }

    #[test]
    fn empty_row_is_an_empty_object() {
        let s = RecordView::from_named(std::iter::empty());
        assert_eq!(s.row(0), b"{}");
    }

    #[test]
    fn bool_values() {
        let mut pool = BufferPool::new();
        let b = bool_col(&mut pool, &[true, false]);
        let s = RecordView::from_named([("ok", &b)]);
        assert_eq!(s.row(0), br#"{"ok":true}"#);
        assert_eq!(s.row(1), br#"{"ok":false}"#);
        b.reclaim(&mut pool);
    }

    /// A span writes as its microsecond count, a JSON number: zero is `0`, and a negative keeps its sign.
    #[test]
    fn duration_writes_its_microsecond_count() {
        let mut pool = BufferPool::new();
        let cases = [
            (5i64, "5"),
            (0, "0"),
            (-5, "-5"),
            (i64::MAX, "9223372036854775807"),
            (i64::MIN, "-9223372036854775808"),
        ];
        let mut c = Column::alloc(&mut pool, &DataType::Duration, cases.len());
        for (i, (micros, _)) in cases.iter().enumerate() {
            c.duration_mut().unwrap().values[i] = *micros;
        }
        let s = RecordView::from_named([("event.duration", &c)]);
        for (row, (micros, want)) in cases.iter().enumerate() {
            let want = format!(r#"{{"event":{{"duration":{want}}}}}"#);
            assert_eq!(s.row(row), want.as_bytes(), "{micros} micros");
        }
        c.reclaim(&mut pool);
    }

    /// An `F64` always carries a decimal point or an exponent. A whole float written as `6` is indistinguishable from
    /// an `I64`, and the first document decides an Elasticsearch mapping for every one after it.
    #[test]
    fn a_float_always_writes_a_decimal_point_or_an_exponent() {
        let mut pool = BufferPool::new();
        let cases = [
            (6.0, "6.0"),
            (1.5, "1.5"),
            (-0.0, "-0.0"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e300, "1e+300"),
            (1e-7, "1e-7"),
            (1e-5, "0.00001"),
        ];
        let mut c = Column::alloc(&mut pool, &DataType::F64, cases.len());
        for (i, (v, _)) in cases.iter().enumerate() {
            c.f64_mut().unwrap().values[i] = *v;
        }
        let s = RecordView::from_named([("v", &c)]);
        for (row, (v, want)) in cases.iter().enumerate() {
            assert_eq!(s.row(row), format!(r#"{{"v":{want}}}"#).as_bytes(), "{v}");
        }
        c.reclaim(&mut pool);
    }

    #[test]
    fn a_variant_float_writes_as_an_f64_column_does() {
        let mut pool = BufferPool::new();
        let floats = [6.0, 1e300, 1e-5, f64::NAN, f64::INFINITY];
        let values: Vec<Option<Tag<'_>>> = floats.iter().map(|v| Some(Tag::F64(*v))).collect();
        let variants = crate::format::tag::encode_column(&values, &mut pool);
        let mut column = Column::alloc(&mut pool, &DataType::F64, floats.len());
        column.f64_mut().unwrap().values.copy_from_slice(&floats);
        let (a, b) = (
            RecordView::from_named([("v", &variants)]),
            RecordView::from_named([("v", &column)]),
        );
        let written: Vec<Vec<u8>> = (0..floats.len()).map(|row| a.row(row)).collect();
        assert_eq!(written, (0..floats.len()).map(|row| b.row(row)).collect::<Vec<_>>());
        assert_eq!(written[2], br#"{"v":0.00001}"#);
        assert_eq!(written[3], b"{}", "NaN is dropped");
        assert_eq!(written[4], b"{}", "infinity is dropped");
        variants.reclaim(&mut pool);
        column.reclaim(&mut pool);
    }

    /// A constant column writes as its rows would, without building them.
    #[test]
    fn a_constant_column_writes_its_value() {
        let mut pool = BufferPool::new();
        let cases: Vec<(Scalar, &str)> = vec![
            (Scalar::Str("a\"b".into()), r#""a\"b""#),
            (Scalar::I64(-42), "-42"),
            (Scalar::F64(6.0), "6.0"),
            (Scalar::Bool(false), "false"),
            (Scalar::DateTime(0), r#""1970-01-01T00:00:00.000000Z""#),
            (Scalar::Duration(1_500), "1500"),
        ];
        for (value, want) in cases {
            let c = Column::constant(value.clone(), 2);
            let s = RecordView::from_named([("v", &c)]);
            assert_eq!(s.row(1), format!(r#"{{"v":{want}}}"#).as_bytes(), "{value:?}");
            let rows = Column::filled(&mut pool, &value, 2);
            let s = RecordView::from_named([("v", &rows)]);
            assert_eq!(s.row(1), format!(r#"{{"v":{want}}}"#).as_bytes(), "{value:?} as rows");
            rows.reclaim(&mut pool);
            c.reclaim(&mut pool);
        }
        let nan = Column::constant(Scalar::F64(f64::NAN), 1);
        assert_eq!(RecordView::from_named([("v", &nan)]).row(0), b"{}");
        nan.reclaim(&mut pool);
    }

    /// A struct's field name is one key, dots and all; a name nests a record to the serializer's bound.
    #[test]
    fn a_struct_field_is_one_key_and_a_name_nests_to_the_bound() {
        let mut pool = BufferPool::new();
        let deep = vec!["k"; 300].join(".");
        let one = Column::filled(&mut pool, &Scalar::I64(1), 1);
        let s = Column::struct_from_parts(vec![(deep.clone(), one.deep_copy(&mut pool))], 1);
        let objects = |doc: &[u8]| doc.iter().filter(|b| **b == b'{').count();

        let mut standalone = Vec::new();
        assert!(write_value(&s, &s.data_type(), 0, &mut standalone));
        assert_eq!(objects(&standalone), 1);

        let mut in_row = Vec::new();
        RecordView::from_named([(deep.as_str(), &one)]).write_row(0, &mut in_row);
        assert_eq!(objects(&in_row), MAX_NESTING);
        s.reclaim(&mut pool);
        one.reclaim(&mut pool);
    }

    // -- the tree and its unclaimed fields ------------------------------------------

    /// A serializer over a record of `fields` at their names, slot `i` holding the `i`th, and `unclaimed` as the
    /// unclaimed fields of the object `at`.
    fn over_tree<'a>(
        fields: &[(&str, &'a Column)],
        unclaimed: Option<(&str, &'a Column)>,
        show_internal: bool,
    ) -> RecordView<'a> {
        let mut tree = tree::Object::default();
        let mut cols: Slots<&'a Column> = Slots::new();
        for (name, col) in fields {
            tree.put(name, Node::Leaf(cols.push(col)));
        }
        if let Some((at, col)) = unclaimed {
            if tree.object(at).is_none() {
                tree.put(at, Node::Object(tree::Object::default()));
            }
            tree.object_mut(at).unwrap().unclaimed = Some(cols.push(col));
        }
        if show_internal {
            RecordView::new_with_internal(&tree, move |s| cols[s])
        } else {
            RecordView::new(&tree, move |s| cols[s])
        }
    }

    /// One object per row, a variant column.
    fn objects(pool: &mut BufferPool, rows: &[&[(&str, i64)]]) -> Column {
        let values: Vec<Option<Tag<'_>>> = rows
            .iter()
            .map(|keys| {
                Some(Tag::Object(
                    keys.iter().map(|(k, v)| ((*k).into(), Tag::I64(*v))).collect(),
                ))
            })
            .collect();
        crate::format::tag::encode_column(&values, pool)
    }

    /// At every object the fields come first, then the unclaimed fields' keys no field claims. A field claims its key
    /// on every row, null or not.
    #[test]
    fn the_unclaimed_fields_follow_the_fields_less_the_keys_they_claim() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1), None]);
        let b = i64_col(&mut pool, &[Some(2), Some(2)]);
        let rest = objects(&mut pool, &[&[("a", 7), ("z", 8)], &[("a", 7), ("y", 9)]]);
        let s = over_tree(&[("a", &a), ("o.b", &b)], Some(("", &rest)), false);
        assert_eq!(s.row(0), br#"{"a":1,"o":{"b":2},"z":8}"#);
        assert_eq!(s.row(1), br#"{"o":{"b":2},"y":9}"#);
        let s = over_tree(&[("o.b", &b)], Some(("o", &rest)), false);
        assert_eq!(s.row(0), br#"{"o":{"b":2,"a":7,"z":8}}"#);
        for c in [a, b, rest] {
            c.reclaim(&mut pool);
        }
    }

    /// A `__` key among the record's unclaimed fields is the engine's too, wherever it came from; one deeper is data.
    #[test]
    fn a_double_underscore_unclaimed_key_is_hidden_at_the_record_alone() {
        let mut pool = BufferPool::new();
        let rest = objects(&mut pool, &[&[("__secret", 1), ("k", 3)]]);
        let s = over_tree(&[], Some(("", &rest)), false);
        assert_eq!(s.row(0), br#"{"k":3}"#);
        let s = over_tree(&[], Some(("p", &rest)), false);
        assert_eq!(s.row(0), br#"{"p":{"__secret":1,"k":3}}"#);
        rest.reclaim(&mut pool);
    }

    /// An object `with_field` makes on the way to its name holds the record's own key there beneath the field.
    #[test]
    fn an_object_a_field_makes_holds_the_records_key_beneath_it() {
        let mut pool = BufferPool::new();
        let flag = bool_col(&mut pool, &[true, false]);
        let tag = Tag::Object(vec![("tag".into(), Tag::Object(vec![("n".into(), Tag::I64(1))]))]);
        let record = crate::format::tag::encode_column(&[Some(tag.clone()), Some(tag)], &mut pool);
        let s = over_tree(&[], Some(("", &record)), false).with_field("tag.failed", &flag);
        assert_eq!(s.row(0), br#"{"tag":{"failed":true,"n":1}}"#);
        assert_eq!(s.row(1), br#"{"tag":{"failed":false,"n":1}}"#);
        flag.reclaim(&mut pool);
        record.reclaim(&mut pool);
    }

    /// An object is skipped on a row where all its leaves are null; a leaf with no bitmap, such as a constant, is valid
    /// on every row.
    #[test]
    fn an_object_whose_leaves_are_null_on_a_row_is_skipped_there() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1), None]);
        let b = Column::constant(Scalar::I64(2), 2);
        let s = over_tree(&[("o.a", &a), ("p.b", &b)], None, false);
        assert_eq!(s.row(0), br#"{"o":{"a":1},"p":{"b":2}}"#);
        assert_eq!(s.row(1), br#"{"p":{"b":2}}"#);
        a.reclaim(&mut pool);
        b.reclaim(&mut pool);
    }

    /// An object that inherits its unclaimed fields is skipped on the rows where its parent's unclaimed fields are null.
    #[test]
    fn an_inheriting_object_is_skipped_where_its_parents_unclaimed_fields_are_null() {
        let mut pool = BufferPool::new();
        let b = i64_col(&mut pool, &[None, None]);
        let inner = Tag::Object(vec![("k".into(), Tag::I64(1))]);
        let rest = crate::format::tag::encode_column(&[Some(Tag::Object(vec![("o".into(), inner)])), None], &mut pool);
        let s = RecordView::from_places([
            (tree::Place::Unclaimed(String::new()), &rest),
            (tree::Place::Leaf("o.b".into()), &b),
        ]);
        assert_eq!(s.row(0), br#"{"o":{"k":1}}"#);
        assert_eq!(s.row(1), b"{}");
        b.reclaim(&mut pool);
        rest.reclaim(&mut pool);
    }

    /// A writer makes one program for each pattern, on the first row it meets of that pattern, and every row of the
    /// pattern runs it.
    #[test]
    fn a_writer_makes_one_program_per_pattern() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1), None, Some(3), None]);
        let b = str_col(&mut pool, &[Some("x"), Some("y"), Some("z"), None]);
        let inner = Tag::Object(vec![("k".into(), Tag::I64(7))]);
        let rest = crate::format::tag::encode_column(
            &[
                None,
                Some(Tag::Object(vec![("o".into(), inner)])),
                None,
                Some(Tag::Str("bare".into())),
            ],
            &mut pool,
        );
        let s = RecordView::from_places([
            (tree::Place::Unclaimed(String::new()), &rest),
            (tree::Place::Leaf("a".into()), &a),
            (tree::Place::Leaf("o.b".into()), &b),
        ]);
        let mut writer = Writer::new(&s, 4);
        let mut out = Vec::new();
        for row in 0..4 {
            writer.write_row(row, &mut out);
        }
        assert_eq!(writer.programs.len(), 3, "rows 0 and 2 share a pattern");
        assert_eq!(
            written(&s, 4),
            [
                br#"{"a":1,"o":{"b":"x"}}"#.to_vec(),
                br#"{"o":{"b":"y","k":7}}"#.to_vec(),
                br#"{"a":3,"o":{"b":"z"}}"#.to_vec(),
                br#""bare""#.to_vec(),
            ]
        );
        a.reclaim(&mut pool);
        b.reclaim(&mut pool);
        rest.reclaim(&mut pool);
    }

    /// A row with the same pattern as the last row written runs that row's program, and a row with another pattern runs
    /// its own program, whatever the order rows are written in: in runs, alternating, skipping rows, backwards.
    #[test]
    fn a_row_runs_its_own_patterns_program_whatever_row_came_before() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1), Some(2), None, None, Some(5), None, Some(7)]);
        let b = str_col(&mut pool, &[Some("x"); 7]);
        let s = RecordView::from_places([(tree::Place::Leaf("a".into()), &a), (tree::Place::Leaf("b".into()), &b)]);
        let mut writer = Writer::new(&s, 7);
        let mut out = Vec::new();
        for row in [0, 1, 2, 3, 4, 5, 6, 6, 3, 5, 0, 2, 4] {
            writer.write_row(row, &mut out);
            assert_eq!(out, s.row(row), "row {row} writes as it does alone");
        }
        assert_eq!(writer.programs.len(), 2, "one program for each of the two patterns");
        a.reclaim(&mut pool);
        b.reclaim(&mut pool);
    }

    /// Each row as a batch's writer writes it, checked against the row written alone.
    fn written(s: &RecordView, rows: usize) -> Vec<Vec<u8>> {
        let mut writer = Writer::new(s, rows);
        let mut out = Vec::new();
        (0..rows)
            .map(|row| {
                writer.write_row(row, &mut out);
                assert_eq!(
                    out,
                    s.row(row),
                    "row {row} writes alone as the batch's writer writes it"
                );
                out.clone()
            })
            .collect()
    }

    /// A string column none of whose rows holds a byte JSON escapes is copied as it is; a column where any row holds
    /// one is escaped on every row, wherever in the 8 bytes the escaper reads at once the byte falls.
    #[test]
    fn a_string_column_is_escaped_where_any_row_needs_it() {
        let mut pool = BufferPool::new();
        let plain = str_col(&mut pool, &[Some("abc"), None, Some("defghijkl")]);
        let tail = str_col(&mut pool, &[Some("abcdefgh"), None, Some("x\"y")]);
        let word = str_col(&mut pool, &[Some("a\nbcdefghij"), None, Some("k")]);
        assert!(needs_no_escape(&plain.var().unwrap()));
        assert!(!needs_no_escape(&tail.var().unwrap()));
        assert!(!needs_no_escape(&word.var().unwrap()));
        let s = RecordView::from_named([("p", &plain), ("t", &tail), ("w", &word)]);
        assert_eq!(
            written(&s, 3),
            [
                br#"{"p":"abc","t":"abcdefgh","w":"a\nbcdefghij"}"#.to_vec(),
                b"{}".to_vec(),
                br#"{"p":"defghijkl","t":"x\"y","w":"k"}"#.to_vec(),
            ]
        );
        for c in [plain, tail, word] {
            c.reclaim(&mut pool);
        }
    }

    /// A member that can write nothing, here a float JSON cannot hold, is left out with its comma wherever it falls:
    /// first, between two members, last, or alone in an object, which is then left out too.
    #[test]
    fn a_member_that_writes_nothing_leaves_the_commas_around_it_right() {
        let mut pool = BufferPool::new();
        let floats = |pool: &mut BufferPool, v: &[f64]| {
            let mut c = Column::alloc(pool, &DataType::F64, v.len());
            c.f64_mut().unwrap().values.copy_from_slice(v);
            c
        };
        let a = i64_col(&mut pool, &[Some(1), Some(1), None]);
        let f = floats(&mut pool, &[f64::NAN, 2.5, f64::NAN]);
        let b = str_col(&mut pool, &[Some("x"), Some("y"), Some("z")]);
        let of = floats(&mut pool, &[f64::NAN, 2.5, f64::INFINITY]);
        let pf = floats(&mut pool, &[f64::NAN, 3.5, f64::NAN]);
        let s = RecordView::from_named([("a", &a), ("f", &f), ("b", &b), ("o.a", &a), ("o.f", &of), ("p.f", &pf)]);
        assert_eq!(
            written(&s, 3),
            [
                br#"{"a":1,"b":"x","o":{"a":1}}"#.to_vec(),
                br#"{"a":1,"f":2.5,"b":"y","o":{"a":1,"f":2.5},"p":{"f":3.5}}"#.to_vec(),
                br#"{"b":"z"}"#.to_vec(),
            ]
        );
        for c in [a, f, b, of, pf] {
            c.reclaim(&mut pool);
        }
    }

    /// A field put after a write makes its object present on the field's own rows, as `with_field` puts the exception
    /// tag field (`tag_field`) in an object of null fields.
    #[test]
    fn a_field_put_after_a_write_is_written_on_its_rows() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[None, None]);
        let flag = bool_col(&mut pool, &[true, false]);
        let s = over_tree(&[("o.a", &a)], None, false);
        assert_eq!(s.row(0), b"{}");
        let s = s.with_field("o.failed", &flag);
        assert_eq!(s.row(0), br#"{"o":{"failed":true}}"#);
        assert_eq!(s.row(1), br#"{"o":{"failed":false}}"#);
        a.reclaim(&mut pool);
        flag.reclaim(&mut pool);
    }

    /// `text` reads a field, or a key of the unclaimed fields of the deepest object on the way.
    #[test]
    fn text_reads_a_field_or_an_unclaimed_key() {
        let mut pool = BufferPool::new();
        let b = str_col(&mut pool, &[Some("x")]);
        let rest = objects(&mut pool, &[&[("id", 5)]]);
        let s = over_tree(&[("o.b", &b)], Some(("o", &rest)), false);
        assert_eq!(s.text("o.b", 0).as_deref(), Some("x"));
        assert_eq!(s.text("o.id", 0).as_deref(), Some("5"));
        assert_eq!(s.text("o.none", 0), None);
        assert_eq!(s.text("o", 0), None);
        b.reclaim(&mut pool);
        rest.reclaim(&mut pool);
    }

    /// `text` leaves out a key a rename took away, as the document does (rule 6).
    #[test]
    fn text_leaves_out_a_key_a_rename_took_away() {
        let mut pool = BufferPool::new();
        let rest = objects(&mut pool, &[&[("id", 5), ("k", 1)]]);
        let tree = tree::Object {
            unclaimed: Some(SlotId::new(0)),
            removed: vec!["id".into()],
            ..Default::default()
        };
        let s = RecordView::new(&tree, |_| &rest);
        assert_eq!(s.text("id", 0), None);
        assert_eq!(s.text("k", 0).as_deref(), Some("1"));
        assert_eq!(s.row(0), br#"{"k":1}"#);
        rest.reclaim(&mut pool);
    }

    /// A value's JSON as a string: a JSON string as the string itself, escapes read back, and any other value as its
    /// JSON.
    #[test]
    fn as_string_takes_a_json_string_as_the_string_itself() {
        for (json, text) in [
            (r#""us""#, "us"),
            (r#""""#, ""),
            (r#""a \"b\"\n""#, "a \"b\"\n"),
            ("5", "5"),
            ("null", "null"),
            (r#"{"k":"v"}"#, r#"{"k":"v"}"#),
        ] {
            assert_eq!(as_string(json.as_bytes()), text, "{json}");
        }
    }

    /// `scalar_text` gives a variant's scalar as a string, a datetime as its ISO-8601 text, and nothing for an array or
    /// an object.
    #[test]
    fn scalar_text_gives_a_variant_scalar_as_a_string() {
        use crate::format::tag::{self, Tag};
        let mut pool = BufferPool::new();
        let values = [
            Some(Tag::Str("a\"b".into())),
            Some(Tag::DateTime(0)),
            Some(Tag::I64(5)),
            Some(Tag::Array(vec![Some(Tag::I64(1))])),
            Some(Tag::Object(vec![("k".into(), Tag::I64(1))])),
            None,
        ];
        let v = tag::encode_column(&values, &mut pool);
        let texts: Vec<Option<String>> = (0..values.len()).map(|row| scalar_text(&v, row)).collect();
        assert_eq!(
            texts,
            [
                Some("a\"b".into()),
                Some("1970-01-01T00:00:00.000000Z".into()),
                Some("5".into()),
                None,
                None,
                None
            ]
        );
        v.reclaim(&mut pool);
    }

    /// `scalar_text` gives a declared datetime as its ISO-8601 text, with no quotes, and a null as `None`.
    #[test]
    fn scalar_text_gives_a_datetime_as_its_iso_8601_text() {
        let mut pool = BufferPool::new();
        let mut t = Column::alloc(&mut pool, &DataType::DateTime, 2);
        {
            let f = t.datetime_mut().unwrap();
            f.values[0] = 0;
            f.validity.set_valid(1, false);
        }
        assert_eq!(scalar_text(&t, 0).as_deref(), Some("1970-01-01T00:00:00.000000Z"));
        assert_eq!(scalar_text(&t, 1), None);
        t.reclaim(&mut pool);
    }

    // -- arrays ----------------------------------------------------------------

    #[test]
    fn array_elements_use_null_not_omission() {
        let mut pool = BufferPool::new();
        let child = i64_col(&mut pool, &[Some(1), None, Some(3)]);
        let mut offsets = pool.take(2 * 4);
        offsets.as_mut_slice::<u32>().copy_from_slice(&[0, 3]);
        let validity = crate::core::column::Validity::alloc(&mut pool, 1);
        let arr = Column::list_from_parts(offsets, child, validity, 1);
        let s = RecordView::from_named([("nums", &arr)]);
        assert_eq!(s.row(0), br#"{"nums":[1,null,3]}"#);
        arr.reclaim(&mut pool);
    }

    #[test]
    fn write_row_clears_the_buffer_first() {
        let mut pool = BufferPool::new();
        let a = i64_col(&mut pool, &[Some(1), Some(2), Some(3)]);
        let s = RecordView::from_named([("a", &a)]);
        let mut out = Vec::new();
        for row in 0..3 {
            s.write_row(row, &mut out);
            assert!(out.starts_with(b"{\"a\":"));
        }
        a.reclaim(&mut pool);
    }
}
