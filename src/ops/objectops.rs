//! Functions over an object's keys. An object is its fields, which the compiler knows, and its unclaimed fields, one
//! variant object per row (`core::variant`), which only the row knows. The compiler types each call
//! (`plan::resolve`), so a kernel that builds values is handed their type.
//!
//! A key holding a dot is a path, as a name is: `a.b` is the key `b` inside the object at `a`.

use std::borrow::Cow;

use crate::core::buffer;
use crate::core::column::{Column, DataType, Scalar, StrBuilder, VarType};
use crate::core::ctx::Ctx;
use crate::core::variant::{self, Encoded};
use crate::format::row_value::{Read, RowValue};
use crate::format::tag::{self, Tag};
use crate::plan::tree;

/// A function over an object's keys, as `IrKind::ObjectOp` carries it.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum ObjectOp {
    /// `keys(o)`: the object's keys on each row, in the order the serializer writes them: each field that has a value,
    /// then the key of each unclaimed field that has a value and that no field names.
    Keys,
    /// `entries(o)`: each key `keys` gives, with its value, as `{key, value}`.
    Entries,
    /// `entries(o, true)`: each value in `o` at any depth that is neither an object nor an array, as `{key, value}`.
    /// The key is the value's path from `o`, spelled as a name, which is not always how code writes it
    /// (`content-type`). The value is a variant.
    NestedEntries,
    /// `fromEntries(pairs)`: an open object with no fields, of the pairs' keys and values, a later pair of a key
    /// replacing an earlier one's. A pair with a null key is left out.
    FromEntries,
    /// `omit(o, k, ...)`: `o` without those keys. The compiler lowers it to an object whose unclaimed fields are a
    /// merge, so no kernel runs it.
    Omit,
    /// `declared(o)`: `o`'s fields, without its unclaimed fields. The compiler lowers it to an object, as `omit`.
    Declared,
    /// `undeclared(o)`: `o`'s unclaimed fields, without its fields. The compiler lowers it to an object, as `omit`.
    Undeclared,
    /// The value at the key argument 1 gives in unclaimed fields, argument 0: a variant, null where the row's object
    /// has no such key.
    Get,
    /// Argument 1 laid over argument 0, two variants: where both are objects, their keys merged, else the last of them
    /// that is not null.
    Lay,
}

impl ObjectOp {
    /// The ones a pipeline calls by name.
    pub const NAMED: [ObjectOp; 6] = [
        ObjectOp::Keys,
        ObjectOp::Entries,
        ObjectOp::FromEntries,
        ObjectOp::Omit,
        ObjectOp::Declared,
        ObjectOp::Undeclared,
    ];

    /// The name a pipeline calls it by, where it has one.
    pub const fn name(self) -> Option<&'static str> {
        match self {
            ObjectOp::Keys => Some("keys"),
            ObjectOp::Entries => Some("entries"),
            ObjectOp::FromEntries => Some("fromEntries"),
            ObjectOp::Omit => Some("omit"),
            ObjectOp::Declared => Some("declared"),
            ObjectOp::Undeclared => Some("undeclared"),
            ObjectOp::NestedEntries | ObjectOp::Get | ObjectOp::Lay => None,
        }
    }

    /// The call `name` is, where it is one of these.
    pub(crate) fn by_name(name: &str) -> Option<ObjectOp> {
        ObjectOp::NAMED.into_iter().find(|op| op.name() == Some(name))
    }

    /// The type of a call given arguments of the types `args`, `None` where it takes none of these types. The compiler
    /// lowers `omit`, `declared` and `undeclared` to objects, so no call of one is left to type.
    pub(crate) fn result_type(self, args: &[&DataType]) -> Option<DataType> {
        let value = match (self, args) {
            (ObjectOp::Keys, [DataType::Struct(..)]) => return Some(DataType::Array(Box::new(DataType::Str))),
            (ObjectOp::FromEntries, [pairs]) if self.accepts(pairs) => return Some(DataType::Struct(Vec::new(), true)),
            (ObjectOp::Get, [DataType::Variant, DataType::Str | DataType::Null])
            | (ObjectOp::Lay, [DataType::Variant, DataType::Variant]) => return Some(DataType::Variant),
            (ObjectOp::NestedEntries, [DataType::Struct(..)]) => DataType::Variant,
            (ObjectOp::Entries, [DataType::Struct(fields, open)]) => {
                let start = if *open { DataType::Variant } else { DataType::Null };
                fields.iter().fold(start, |value, (_, ty)| value.unify(ty))
            }
            _ => return None,
        };
        let pair = [("key".to_string(), DataType::Str), ("value".to_string(), value)];
        Some(DataType::Array(Box::new(DataType::Struct(pair.into(), false))))
    }

    /// What its first argument must be, as a type error spells it.
    pub(crate) const fn takes(self) -> &'static str {
        match self {
            ObjectOp::FromEntries => "array",
            _ => "object",
        }
    }

    /// Whether its first argument may be of type `ty`: an object, an open one for `undeclared`, or for `fromEntries` an
    /// array of `{key, value}` objects whose keys are strings. Null is a `fromEntries` of nothing.
    pub(crate) fn accepts(self, ty: &DataType) -> bool {
        let entry = |e: &DataType| match e {
            DataType::Null => true,
            DataType::Struct(fields, _) => {
                let of = |n: &str| fields.iter().find(|(k, _)| k == n).map(|(_, t)| t);
                matches!(
                    (of("key"), of("value")),
                    (Some(DataType::Str | DataType::Null), Some(_))
                )
            }
            _ => false,
        };
        match self {
            ObjectOp::FromEntries => match ty {
                DataType::Null => true,
                DataType::Array(e) => entry(e),
                _ => false,
            },
            ObjectOp::Undeclared => matches!(ty, DataType::Struct(_, true)),
            _ => matches!(ty, DataType::Struct(..)),
        }
    }
}

/// `keys(o)` over `object`, a struct column: an `array<str>` per row, its unclaimed fields' keys among them where
/// the column holds any.
pub(crate) fn keys(ctx: &mut Ctx, object: &Column) -> Column {
    entry_list(ctx, object, each_entry, |_, keys, _| keys)
}

/// `entries(o)` over `object`, a struct column: an `array<{key: str, value: T}>` per row, `value_ty` being `T`. The
/// compiler met every value's type as `T` (`DataType::unify`), so each fits it.
pub(crate) fn entries(ctx: &mut Ctx, object: &Column, value_ty: &DataType, recursive: bool) -> Column {
    let each = if recursive { each_nested_entry } else { each_entry };
    entry_list(ctx, object, each, |ctx, keys, values| {
        let total = keys.len();
        let value_col = column_of(ctx, &values, value_ty);
        Column::struct_from_parts(vec![("key".to_string(), keys), ("value".to_string(), value_col)], total)
    })
}

/// The keys and values of an object's row.
type Entries<'a> = Vec<(Cow<'a, str>, Tag<'a>)>;

/// A list per row of `object`'s entries, as `each` gives them. `child` makes the list's child from the keys, a string
/// column, and the values beside them.
fn entry_list<'a>(
    ctx: &mut Ctx,
    object: &'a Column,
    each: fn(&'a Column, usize) -> Entries<'a>,
    child: impl FnOnce(&mut Ctx, Column, Vec<Option<Tag<'a>>>) -> Column,
) -> Column {
    let rows = object.len();
    let per_row: Vec<Entries<'_>> = (0..rows).map(|row| each(object, row)).collect();
    let validity = valid_where(ctx, rows, |row| object.is_valid(row) || !per_row[row].is_empty());
    let total: usize = per_row.iter().map(Vec::len).sum();
    let mut keys = StrBuilder::new(ctx.pool, VarType::Str, total);
    let mut values: Vec<Option<Tag<'_>>> = Vec::with_capacity(total);
    let mut offsets = ctx.pool.take((rows + 1) * 4);
    {
        let o = offsets.as_mut_slice::<u32>();
        o[0] = 0;
        let mut at = 0u32;
        for (row, pairs) in per_row.into_iter().enumerate() {
            at += pairs.len() as u32;
            o[row + 1] = at;
            for (k, v) in pairs {
                keys.push_grow(ctx.pool, k.as_bytes());
                values.push(Some(v));
            }
        }
    }
    let child = child(ctx, keys.finish(), values);
    Column::list_from_parts(offsets, child, validity, rows)
}

/// `fromEntries(pairs)` over `pairs`, an array of `{key: str, value: T}`: a struct column with no fields and the
/// pairs as its unclaimed fields.
pub(crate) fn from_entries(ctx: &mut Ctx, pairs: &Column) -> Column {
    let rows = pairs.len();
    let objects: Vec<Option<Tag<'_>>> = match pairs.list() {
        Ok(list) => {
            let (keys, values) = (list.child.field("key"), list.child.field("value"));
            (0..rows)
                .map(|row| {
                    if !list.validity.is_valid(row) {
                        return None;
                    }
                    let writes = (list.offsets[row] as usize..list.offsets[row + 1] as usize)
                        .filter_map(|i| match keys.and_then(|k| tag::row_tag(k, i)) {
                            Some(Tag::Str(key)) => Some((key, values.and_then(|v| tag::row_tag(v, i)))),
                            _ => None,
                        })
                        .collect();
                    Some(Tag::Object(tag::write_each(writes)))
                })
                .collect()
        }
        Err(_) => vec![None; rows],
    };
    let unclaimed = tag::encode_column(&objects, ctx.pool);
    Column::struct_with_unclaimed_fields(Vec::new(), Some(unclaimed), rows)
}

/// `ObjectOp::Lay`: `over` laid over `beneath` on every row, a variant column.
pub(crate) fn lay(ctx: &mut Ctx, beneath: &Column, over: &Column) -> Column {
    let mut b = StrBuilder::new(ctx.pool, VarType::Variant, beneath.len());
    let mut buf = Vec::new();
    for row in 0..beneath.len() {
        match (tag::row_encoded(beneath, row), tag::row_encoded(over, row)) {
            (Some(beneath), Some(over)) if variant::is_object(beneath) && variant::is_object(over) => {
                variant::lay(beneath, over, &mut buf);
                // SAFETY: `lay` copies whole keys and values out of two `Encoded` objects.
                b.push_encoded(ctx.pool, unsafe { Encoded::unchecked(&buf) });
            }
            (beneath, over) => match over.or(beneath) {
                Some(value) => b.push_encoded(ctx.pool, value),
                None => b.push_null(),
            },
        }
    }
    b.finish()
}

/// The value at `key` in `objects`, unclaimed fields, on every row: a variant column.
pub(crate) fn get(ctx: &mut Ctx, objects: &Column, key: &Column) -> Column {
    let rows = objects.len();
    let mut b = StrBuilder::new(ctx.pool, VarType::Variant, rows);
    // A variant's member is read in place, with no copy of its object.
    if let Ok(v) = objects.variant() {
        // A key named in the step is one text on every row, read once.
        let one = match key.constant_value() {
            Some(Scalar::Str(k)) => Some(k.as_str()),
            _ => None,
        };
        for row in 0..rows {
            let member = match (one, v.validity.is_valid(row)) {
                (_, false) => None,
                (Some(k), true) => variant::member(v.get(row), k),
                (None, true) => match tag::row_tag(key, row) {
                    Some(Tag::Str(key)) => variant::member(v.get(row), &key),
                    _ => None,
                },
            };
            match member {
                Some(m) => b.push_encoded(ctx.pool, m),
                None => b.push_null(),
            }
        }
        return b.finish();
    }
    let mut buf = Vec::new();
    for row in 0..rows {
        let found = match (tag::row_tag(objects, row), tag::row_tag(key, row)) {
            (Some(Tag::Object(fields)), Some(Tag::Str(key))) => {
                fields.iter().rev().find(|(k, _)| *k == key).map(|(_, v)| v.clone())
            }
            _ => None,
        };
        match found {
            Some(v) => {
                buf.clear();
                tag::encode(&v, &mut buf);
                b.push_grow(ctx.pool, &buf);
            }
            None => b.push_null(),
        }
    }
    b.finish()
}

/// The keys and values of `object`'s row `row`, in `keys`' order.
fn each_entry(object: &Column, row: usize) -> Entries<'_> {
    match tag::row_tag(object, row) {
        Some(Tag::Object(entries)) => entries,
        _ => Vec::new(),
    }
}

/// The path and value of each of `object`'s values on row `row`, at any depth, that is neither an object nor an array.
fn each_nested_entry(object: &Column, row: usize) -> Entries<'_> {
    let mut entries = Vec::new();
    push_nested(&mut String::new(), RowValue::Cell { col: object, row }, &mut entries);
    entries
}

/// Append `value`, which is at `path`, to `entries`. Where it is an object or an array, append each value in it
/// instead.
fn push_nested<'a>(path: &mut String, value: RowValue<'a>, entries: &mut Entries<'a>) {
    buffer::check();
    let end = path.len();
    match value.read() {
        Read::Object(members) => {
            for (key, member) in members {
                tree::push_key(path, &key);
                push_nested(path, member, entries);
                path.truncate(end);
            }
        }
        Read::Array(items) => {
            for (i, item) in items.into_iter().enumerate() {
                path.push_str(&format!("[{i}]"));
                push_nested(path, item, entries);
                path.truncate(end);
            }
        }
        Read::Null => {}
        _ => entries.extend(tag::member_tag(value).map(|tag| (Cow::Owned(path.clone()), tag))),
    }
}

/// A column of `ty` holding `values`, each of which fits it.
fn column_of(ctx: &mut Ctx, values: &[Option<Tag<'_>>], ty: &DataType) -> Column {
    match ty {
        DataType::Variant => tag::encode_column(values, ctx.pool),
        DataType::Null => Column::empty(DataType::Null, values.len()),
        ty => {
            let cells = values.iter().map(|v| v.as_ref().map(crate::format::typed::Cell::Tag));
            crate::format::typed::build(cells, values.len(), ty, None, ctx.now.as_micros(), ctx.pool).0
        }
    }
}

/// A validity of `rows` rows, set where `valid` says.
fn valid_where(ctx: &mut Ctx, rows: usize, valid: impl Fn(usize) -> bool) -> crate::core::column::Validity {
    let mut v = crate::core::column::Validity::alloc_null(ctx.pool, rows);
    for row in (0..rows).filter(|&r| valid(r)) {
        v.set_valid(row, true);
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::buffer::{BufferPool, MemoryBudget, Scratch};
    use crate::core::error::ErrorSink;
    use crate::format::row_value::variants_of;

    /// Listing nested values checks the memory budget as it reads, so an object whose paths take far more than the
    /// budget is refused before they are all made.
    #[test]
    fn nested_entries_are_held_to_the_budget_as_they_are_read() {
        let mut pool = BufferPool::new();
        // A 4 KB key over 16,384 numbers: 64 MB of paths from a small object.
        let numbers = Tag::Array(vec![Some(Tag::I64(1)); 16 << 10]);
        let object = Some(Tag::Object(vec![(Cow::Owned("k".repeat(4 << 10)), numbers)]));
        let object = tag::encode_column(&[object], &mut pool);
        let budget = MemoryBudget::new(4 << 20);
        let refused = buffer::catch_over_budget(|| {
            let _scratch = Scratch::begin(&budget);
            each_nested_entry(&object, 0).len()
        });
        assert!(refused.is_err(), "{refused:?}");
        object.reclaim(&mut pool);
    }

    /// Two objects merge key by key, and any other pair is the value on top, else the one beneath.
    #[test]
    fn a_value_laid_over_another_merges_only_objects() {
        let (mut pool, mut errors) = (BufferPool::new(), ErrorSink::new());
        let object = r#"{"a":{"x":1},"b":2}"#;
        let beneath = variants_of(&[object, object, object, "5", "null", "{}"], &mut pool);
        let over = variants_of(&[r#"{"a":{"y":3}}"#, "7", "null", object, "null", "{}"], &mut pool);
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        let out = lay(&mut ctx, &beneath, &over);
        let got: Vec<_> = (0..6)
            .map(|row| tag::row_encoded(&out, row).map(tag::json_text))
            .collect();
        let merged = r#"{"a":{"x":1,"y":3},"b":2}"#;
        let want = [Some(merged), Some("7"), Some(object), Some(object), None, Some("{}")];
        assert_eq!(got, want.map(|w| w.map(str::to_string)));
        for c in [beneath, over, out] {
            c.reclaim(ctx.pool);
        }
    }

    /// A key named in the step reads the same members as the same key given as a value on every row, and a null
    /// object or a missing key is null.
    #[test]
    fn a_constant_key_reads_what_a_key_per_row_reads() {
        let mut pool = BufferPool::new();
        let mut errors = ErrorSink::new();
        let object = |k: &'static str, v: i64| Some(Tag::Object(vec![(Cow::Borrowed(k), Tag::I64(v))]));
        let objects = tag::encode_column(&[object("a", 1), None, object("b", 2)], &mut pool);
        let one = Column::constant(Scalar::Str("a".into()), 3);
        let mut each = StrBuilder::new(&mut pool, VarType::Str, 3);
        each.reserve(&mut pool, 3);
        for _ in 0..3 {
            each.push(b"a");
        }
        let each = each.finish();
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        let (by_one, by_each) = (get(&mut ctx, &objects, &one), get(&mut ctx, &objects, &each));
        for got in [&by_one, &by_each] {
            let rows: Vec<Option<Tag<'_>>> = (0..3).map(|row| tag::row_tag(got, row)).collect();
            assert_eq!(rows, [Some(Tag::I64(1)), None, None]);
        }
        for c in [objects, one, each, by_one, by_each] {
            c.reclaim(ctx.pool);
        }
    }
}
