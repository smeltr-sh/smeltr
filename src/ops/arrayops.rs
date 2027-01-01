//! Array kernels: `length`, `split` (by string or regex), `match`, `push`, the JS `Array` surface (`slice`, `at`,
//! `includes`, `indexOf`, `join`, `concat`).
//!
//! `push` reads a null array as zero elements, so a guarded `x = push(x, v)` works on the first assignment.

use super::helpers::{Operand, clamped, i64_values, side};
use super::pieces::{Piece, build_from_pieces};
use crate::core::bits;
use crate::core::column::{Column, DataType, List, Scalar, StrBuilder, Validity, VarLen, VarType};
use crate::core::ctx::{CompiledPattern, Ctx};

pub fn array_length(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let l = ins[0].list().unwrap();
    let mut out = Column::alloc(ctx.pool, &DataType::I64, len);
    {
        let o = out.i64_mut().unwrap();
        for i in 0..len {
            o.values[i] = (l.offsets[i + 1] - l.offsets[i]) as i64;
        }
        o.validity.bits_mut().copy_from_slice(l.validity.bits());
        o.validity.recount();
    }
    out
}

/// `split(value, delimiter)` -> `Array(Str)`. An empty delimiter splits into characters, as in JS. Null propagates.
pub fn str_split(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let _out_ty = DataType::Array(Box::new(DataType::Str));
    let v = ins[0].str().unwrap();
    let d = side::str(ins[1]).unwrap();
    let mut rows = ListRows::new(ctx, v.rows(), len);
    for i in 0..len {
        if !v.validity.is_valid(i) || !d.is_valid(i) {
            rows.null_row();
            continue;
        }
        let text = v.get(i);
        let delim = d.get(i);
        if delim.is_empty() {
            rows.row(text, |t| {
                t.char_indices().map(|(at, c)| Some(&t[at..at + c.len_utf8()]))
            });
        } else {
            rows.row(text, |t| t.split(delim).map(Some));
        }
    }
    rows.finish(ctx)
}

/// `split(value, /pattern/)`: a piece between every match.
pub fn regex_split(ctx: &mut Ctx, value: &Column, pattern: &CompiledPattern) -> Column {
    let len = value.len();
    let Ok(v) = value.str() else {
        return Column::empty(DataType::Array(Box::new(DataType::Str)), len);
    };
    let mut rows = ListRows::new(ctx, v.rows(), len);
    for i in 0..len {
        if !v.validity.is_valid(i) {
            rows.null_row();
            continue;
        }
        let text = v.get(i);
        rows.row(text, |t| {
            let pieces = pattern.matching(|regex| {
                let pieces: Vec<&str> = regex.split(t).collect();
                let allocated = pieces.capacity() * size_of::<&str>();
                (pieces, allocated)
            });
            pieces.into_iter().map(Some)
        });
    }
    rows.finish(ctx)
}

/// `match(value, /pattern/)`: JS's -- the whole match at `[0]` and each group after it, an unmatched group a null
/// element, and a null row when nothing matches.
pub fn regex_match(ctx: &mut Ctx, value: &Column, pattern: &CompiledPattern) -> Column {
    let len = value.len();
    let Ok(v) = value.str() else {
        return Column::empty(DataType::Array(Box::new(DataType::Str)), len);
    };
    // One set of capture slots for the batch, not one per row.
    let mut locs = pattern.compiled().capture_locations();
    let mut rows = ListRows::new(ctx, v.rows(), len);
    for i in 0..len {
        if !v.validity.is_valid(i) {
            rows.null_row();
            continue;
        }
        let text = v.get(i);
        if !pattern.matching(|regex| (regex.captures_read(&mut locs, text).is_some(), 0)) {
            rows.null_row();
            continue;
        }
        rows.row(text, |t| (0..locs.len()).map(|g| locs.get(g).map(|(s, e)| &t[s..e])));
    }
    rows.finish(ctx)
}

/// Builds an `Array(Str)` column one row at a time from pieces of the input column's rows. The piece count is only
/// known at the end, and `StrBuilder` needs it up front, so a piece is held as a span until `finish`, when each is
/// copied once into the child.
struct ListRows<'a> {
    data: &'a [u8],
    validity: Validity,
    offsets: Vec<u32>,
    parts: Vec<Span>,
    len: usize,
}

#[derive(Clone, Copy)]
enum Span {
    Null,
    Data(u32, u32),
}

impl<'a> ListRows<'a> {
    fn new(ctx: &mut Ctx, input: &VarLen<'a>, len: usize) -> ListRows<'a> {
        ListRows {
            data: input.data,
            validity: Validity::alloc_null(ctx.pool, len),
            offsets: Vec::with_capacity(len + 1),
            parts: Vec::with_capacity(len),
            len,
        }
    }

    /// The next row: `pieces(text)`, each a slice of `text`, a row of the input column, or a null element.
    fn row<'t, I>(&mut self, text: &'t str, pieces: impl FnOnce(&'t str) -> I)
    where
        I: Iterator<Item = Option<&'t str>>,
    {
        let i = self.offsets.len();
        if i == 0 {
            self.offsets.push(0);
        }
        self.validity.set_valid(i - usize::from(i > 0), true);
        let base = self.data.as_ptr() as usize;
        let end = base + self.data.len();
        for piece in pieces(text) {
            self.parts.push(match piece {
                Some(p) => {
                    let start = p.as_ptr() as usize - base;
                    debug_assert!(start + p.len() <= end - base, "a piece of the input column's row");
                    Span::Data(start as u32, (start + p.len()) as u32)
                }
                None => Span::Null,
            });
        }
        debug_assert!(
            self.parts.len() <= u32::MAX as usize,
            "more pieces than an offset addresses"
        );
        self.offsets.push(self.parts.len() as u32);
    }

    fn null_row(&mut self) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.offsets.push(self.parts.len() as u32);
    }

    fn finish(mut self, ctx: &mut Ctx) -> Column {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        debug_assert_eq!(self.offsets.len(), self.len + 1);
        let total_bytes: usize = self
            .parts
            .iter()
            .map(|p| match *p {
                Span::Null => 0,
                Span::Data(s, e) => (e - s) as usize,
            })
            .sum();
        let mut b = StrBuilder::new(ctx.pool, VarType::Str, self.parts.len());
        b.reserve(ctx.pool, total_bytes);
        for p in &self.parts {
            match *p {
                Span::Null => b.push_null(),
                Span::Data(s, e) => b.push(&self.data[s as usize..e as usize]),
            }
        }
        let child = b.finish();
        let mut offsets_buf = ctx.pool.take((self.len + 1) * 4);
        offsets_buf.as_mut_slice::<u32>().copy_from_slice(&self.offsets);
        Column::list_from_parts(offsets_buf, child, self.validity, self.len)
    }
}

/// `row`'s element span in `list`; `None` for an absent array or a null row.
fn span_of(list: &Option<List>, row: usize) -> Option<(usize, usize)> {
    match list {
        Some(l) if l.validity.is_valid(row) => Some((l.offsets[row] as usize, l.offsets[row + 1] as usize)),
        _ => None,
    }
}

/// `push(array, value, ..)` -> `Array(T)`, and `insert(array, index, value, ..)`, which is the same write with the
/// split somewhere other than the end. A null value is a position, holding nothing.
///
/// `split(row, len)` is where the values go: `Some(i)` to put them before element `i`, `None` to null the row. Every
/// row is one pass and the whole column one allocation -- the reason `push` takes every value at once rather than
/// leaving an author to loop, which reallocates and copies the array on each turn.
fn insert_at<'a>(
    ctx: &mut Ctx,
    array: &'a Column,
    values: &[&'a Column],
    split: impl Fn(usize, usize) -> Option<usize>,
) -> Column {
    let len = array.len();
    let old = array.list().ok();
    // The builder is chosen by element type, as `stdfuncs::Ret::Pushed` decides it at compile time: the array's own
    // element type (when it is a real list) meets every value's. An unbound value (a literal `null`, or the unbound
    // array in a guarded `x = push(x, v)`) never enters the meet: skipped on binding, not on validity, since a value
    // column with no valid row in this batch is still bound and still has its say.
    let elem_ty = {
        let declared = match array.data_type() {
            DataType::Array(elem) => Some(*elem),
            _ => None,
        };
        // An unbound array holds no value to have a say beside a bound one, and stands only where no input carries
        // one. `[]`'s element type is `null`, which takes the values' type.
        let mut ty = if array.is_unbound() { None } else { declared.clone() };
        for v in values {
            if !v.is_unbound() {
                let vt = v.data_type();
                ty = Some(match &ty {
                    Some(t) => t.unify(&vt),
                    None => vt,
                });
            }
        }
        ty.or(declared).unwrap_or(DataType::Null)
    };

    let mut validity = Validity::alloc(ctx.pool, len);
    let mut offsets = vec![0u32; len + 1];
    let mut cuts: Vec<Option<usize>> = Vec::with_capacity(len);
    let mut total = 0usize;
    for row in 0..len {
        let (base, n) = span_of(&old, row).map_or((0, 0), |(s, e)| (s, e - s));
        match split(row, n) {
            Some(at) => {
                cuts.push(Some(base + at));
                total += n + values.len();
            }
            None => {
                cuts.push(None);
                validity.set_valid(row, false);
            }
        }
        offsets[row + 1] = total as u32;
    }

    let old_child = old.as_ref().map(|l| l.child);
    let pieces = |row: usize, out: &mut Vec<Piece<'a>>| {
        let Some(cut) = cuts[row] else { return };
        let (base, end) = span_of(&old, row).unwrap_or((0, 0));
        if let Some(child) = old_child {
            out.push(Piece::Span(child, base, cut));
        }
        out.extend(values.iter().map(|v| Piece::One(v, row)));
        if let Some(child) = old_child {
            out.push(Piece::Span(child, cut, end));
        }
    };
    let child = build_from_pieces(ctx, &elem_ty, len, total, &pieces);

    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, child, validity, len)
}

/// `push(array, value, ..)`: every value at the end. Every output row is a valid array, so a null array is an empty
/// one rather than a null result.
pub(crate) fn array_push(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    // No row has an array, so each row's new array has only its value. The value column is then the column of
    // elements. It is copied because the caller keeps the value.
    if let [array, value] = ins
        && array.is_unbound()
        && !value.is_unbound()
    {
        let len = array.len();
        let mut offsets = ctx.pool.take((len + 1) * 4);
        for (row, offset) in offsets.as_mut_slice::<u32>()[..=len].iter_mut().enumerate() {
            *offset = row as u32;
        }
        let (child, validity) = (value.deep_copy(ctx.pool), Validity::alloc(ctx.pool, len));
        return Column::list_from_parts(offsets, child, validity, len);
    }
    insert_at(ctx, ins[0], &ins[1..], |_, n| Some(n))
}

/// `insert(array, index, value, ..)`: every value before `index`, which counts from the end when negative and clamps
/// to the array at either end. A null index has no position to mean, so that row is null.
///
/// `-1` is the last element, as it is for `at` and `slice`, so `insert(xs, -1, v)` puts `v` *before* the last element.
/// Appending is `push`, which is this with the split at the end -- no negative index names the gap past it.
pub(crate) fn array_insert(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    // An index column with nothing in it is null on every row, so no row has a position.
    let Some(idx) = side::i64(ins[1]) else {
        return insert_at(ctx, ins[0], &ins[2..], |_, _| None);
    };
    let at = |row: usize, n: usize| idx.is_valid(row).then(|| crate::ops::helpers::clamped(idx.at(row), n));
    insert_at(ctx, ins[0], &ins[2..], at)
}

/// `remove(array, index)`: the array without element `index`, which counts from the end when negative, as it does for
/// `at` and `insert`. An index outside the array removes nothing. A null array or index is a null row.
pub(crate) fn array_remove(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let out_ty = ins[0].data_type();
    let (Ok(list), DataType::Array(elem_ty)) = (ins[0].list(), out_ty.clone()) else {
        return Column::empty(out_ty, len);
    };
    let idx = side::i64(ins[1]).unwrap();
    let mut validity = Validity::alloc_null(ctx.pool, len);
    // Per row: the array's span, and the element it drops there.
    let mut kept: Vec<Option<(usize, usize, Option<usize>)>> = Vec::with_capacity(len);
    let mut offsets = vec![0u32; len + 1];
    for row in 0..len {
        if !list.validity.is_valid(row) || !idx.is_valid(row) {
            kept.push(None);
            offsets[row + 1] = offsets[row];
            continue;
        }
        let (base, end) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
        let cut = crate::ops::helpers::position(idx.at(row), end - base).map(|i| base + i);
        validity.set_valid(row, true);
        kept.push(Some((base, end, cut)));
        offsets[row + 1] = offsets[row] + (end - base - usize::from(cut.is_some())) as u32;
    }
    let total = offsets[len] as usize;
    let child = list.child;
    let built = build_from_pieces(
        ctx,
        &elem_ty,
        len,
        total,
        &|row, out: &mut Vec<Piece<'_>>| match kept[row] {
            Some((base, end, Some(cut))) => {
                out.push(Piece::Span(child, base, cut));
                out.push(Piece::Span(child, cut + 1, end));
            }
            Some((base, end, None)) => out.push(Piece::Span(child, base, end)),
            None => {}
        },
    );
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

/// `array` with position `index` set to `value`, per row: what `a[i] = x` writes. A negative index counts from the
/// end. A null value clears the position, which stays. An index outside the array writes nothing, and the row carries
/// an `IndexOutOfRange` warning; a null index writes nothing. A null array stays null. `ty` is the result's array type.
pub(crate) fn array_set(ctx: &mut Ctx, array: &Column, index: &Column, value: &Column, ty: &DataType) -> Column {
    let len = array.len();
    let Ok(list) = array.list() else {
        return Column::empty(ty.clone(), len);
    };
    let idx = side::i64(index);
    let index_valid = |row: usize| idx.as_ref().is_some_and(|i| i.is_valid(row));
    // The element type is the array's own met with the value's, as a push meets them: an unbound value has no say.
    let elem_ty = {
        let own = match array.data_type() {
            DataType::Array(e) => *e,
            _ => DataType::Null,
        };
        if value.is_unbound() {
            own
        } else {
            own.unify(&value.data_type())
        }
    };
    let cuts: Vec<Option<usize>> = (0..len)
        .map(|row| {
            let (base, end) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
            if !list.validity.is_valid(row) || !index_valid(row) {
                return None;
            }
            crate::ops::helpers::position(idx.as_ref().expect("valid").at(row), end - base).map(|i| base + i)
        })
        .collect();
    raise_outside(ctx, list.validity, index_valid, |row| cuts[row].is_none(), len);
    // A null row holds no elements, whatever span its offsets leave.
    let mut offsets = vec![0u32; len + 1];
    for row in 0..len {
        let n = if list.validity.is_valid(row) {
            list.offsets[row + 1] - list.offsets[row]
        } else {
            0
        };
        offsets[row + 1] = offsets[row] + n;
    }
    let child = list.child;
    let total = offsets[len] as usize;
    let built = build_from_pieces(ctx, &elem_ty, len, total, &|row, out: &mut Vec<Piece<'_>>| {
        let (base, end) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
        match cuts[row] {
            Some(cut) => {
                out.push(Piece::Span(child, base, cut));
                out.push(if value.is_valid(row) {
                    Piece::One(value, row)
                } else {
                    Piece::Null(1)
                });
                out.push(Piece::Span(child, cut + 1, end));
            }
            None if list.validity.is_valid(row) => out.push(Piece::Span(child, base, end)),
            None => {}
        }
    });
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    let validity = list.validity.deep_copy(ctx.pool);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

/// `resize(array, size)`: the array with exactly `size` positions -- its first `size` where it has more, and after its
/// own, positions that hold nothing where it has fewer. A negative size names no array, so that row is null, as is a
/// null array or size. More positions than a column can count is refused as an allocation over the memory budget.
pub(crate) fn array_resize(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let out_ty = ins[0].data_type();
    let (Ok(list), DataType::Array(elem_ty)) = (ins[0].list(), out_ty.clone()) else {
        return Column::empty(out_ty, len);
    };
    let sizes = side::i64(ins[1]).unwrap();
    let mut validity = Validity::alloc_null(ctx.pool, len);
    // Per row: the run of the array it keeps, and how many positions that hold nothing follow it.
    let mut kept: Vec<Option<(usize, usize, usize)>> = Vec::with_capacity(len);
    let mut offsets = vec![0u32; len + 1];
    let mut total = 0u64;
    for row in 0..len {
        let size = sizes.at(row);
        if !list.validity.is_valid(row) || !sizes.is_valid(row) || size < 0 {
            kept.push(None);
            offsets[row + 1] = total as u32;
            continue;
        }
        let (base, end) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
        let size = size as u64;
        let keep = size.min((end - base) as u64) as usize;
        total += size;
        if total > u64::from(u32::MAX) {
            ctx.pool
                .refuse(usize::try_from(total.saturating_mul(4)).unwrap_or(usize::MAX));
        }
        validity.set_valid(row, true);
        kept.push(Some((base, base + keep, (size - keep as u64) as usize)));
        offsets[row + 1] = total as u32;
    }
    let child = list.child;
    let built = build_from_pieces(ctx, &elem_ty, len, total as usize, &|row, out: &mut Vec<Piece<'_>>| {
        if let Some((start, end, nothing)) = kept[row] {
            out.push(Piece::Span(child, start, end));
            if nothing > 0 {
                out.push(Piece::Null(nothing));
            }
        }
    });
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

// -- the JS Array surface -----------------------------------------------------

/// `slice(array, start[, end])`: JS `Array.slice`, a negative index counting from the end, both clamped.
pub fn array_slice(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let out_ty = ins[0].data_type();
    let (Ok(list), DataType::Array(elem_ty)) = (ins[0].list(), out_ty.clone()) else {
        return Column::empty(out_ty, len);
    };
    let starts = side::i64(ins[1]).unwrap();
    let ends = ins.get(2).and_then(|c| side::i64(c));
    let mut validity = Validity::alloc_null(ctx.pool, len);
    let mut ranges: Vec<Option<(usize, usize)>> = Vec::with_capacity(len);
    let mut offsets = vec![0u32; len + 1];
    for row in 0..len {
        let end_ok = ins.len() < 3 || ends.as_ref().is_some_and(|e| e.is_valid(row));
        if !list.validity.is_valid(row) || !starts.is_valid(row) || !end_ok {
            ranges.push(None);
            offsets[row + 1] = offsets[row];
            continue;
        }
        let base = list.offsets[row] as usize;
        let n = (list.offsets[row + 1] - list.offsets[row]) as usize;
        let s = crate::ops::helpers::clamped(starts.at(row), n);
        let e = ends.as_ref().map_or(n, |e| crate::ops::helpers::clamped(e.at(row), n));
        let (s, e) = if s < e { (base + s, base + e) } else { (base, base) };
        validity.set_valid(row, true);
        ranges.push(Some((s, e)));
        offsets[row + 1] = offsets[row] + (e - s) as u32;
    }
    let total = offsets[len] as usize;
    let child = list.child;
    let built = build_from_pieces(ctx, &elem_ty, len, total, &|row, out: &mut Vec<Piece<'_>>| {
        out.extend(ranges[row].map(|(s, e)| Piece::Span(child, s, e)))
    });
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

/// `concat(a, b)`: one array after the other. A null on either side is a null row.
pub fn array_concat<'a>(ctx: &mut Ctx, ins: &[&'a Column]) -> Column {
    let len = ins[0].len();
    // Every input's elements meet as one type: an `I64` array beside an `F64` one as `F64`, `[]` beside any as that.
    let out_ty = ins
        .iter()
        .map(|c| c.data_type())
        .reduce(|a, b| a.unify(&b))
        .expect("concat takes an array");
    let DataType::Array(elem_ty) = out_ty.clone() else {
        return Column::empty(out_ty, len);
    };
    let Ok(lists) = ins.iter().map(|c| c.list()).collect::<Result<Vec<_>, _>>() else {
        return Column::empty(out_ty, len);
    };

    // A row is the concatenation of every input's span, or null if any input is null -- so the total is known before
    // a byte is written, whatever the number of inputs.
    let mut validity = Validity::alloc_null(ctx.pool, len);
    let mut offsets = vec![0u32; len + 1];
    for row in 0..len {
        let all = lists.iter().all(|l| l.validity.is_valid(row));
        let n = if all {
            lists.iter().map(|l| l.offsets[row + 1] - l.offsets[row]).sum()
        } else {
            0
        };
        if all {
            validity.set_valid(row, true);
        }
        offsets[row + 1] = offsets[row] + n;
    }
    let total = offsets[len] as usize;
    let spans = |row: usize, out: &mut Vec<Piece<'a>>| {
        if lists.iter().all(|l| l.validity.is_valid(row)) {
            out.extend(
                lists
                    .iter()
                    .map(|l| Piece::Span(l.child, l.offsets[row] as usize, l.offsets[row + 1] as usize)),
            );
        }
    };
    let built = build_from_pieces(ctx, &elem_ty, len, total, &spans);
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

/// `at(array, index)`: the element, a negative index counting from the end; out of range is null.
pub fn array_at(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let elem_ty = match ins[0].data_type() {
        DataType::Array(e) => *e,
        other => return Column::empty(other, len),
    };
    let Ok(list) = ins[0].list() else {
        return Column::empty(elem_ty, len);
    };
    let idx = side::i64(ins[1]).unwrap();
    let targets: Vec<Option<u32>> = (0..len)
        .map(|row| {
            if !list.validity.is_valid(row) || !idx.is_valid(row) {
                return None;
            }
            let n = (list.offsets[row + 1] - list.offsets[row]) as usize;
            crate::ops::helpers::position(idx.at(row), n).map(|i| list.offsets[row] + i as u32)
        })
        .collect();
    raise_outside(
        ctx,
        list.validity,
        |row| idx.is_valid(row),
        |row| targets[row].is_none(),
        len,
    );
    if list.child.is_empty() || targets.iter().all(Option::is_none) {
        return Column::empty(elem_ty, len);
    }
    let indices: Vec<u32> = targets.iter().map(|t| t.unwrap_or(0)).collect();
    let missing: Vec<bool> = targets.iter().map(Option::is_none).collect();
    gather_or_null(list.child, &indices, &missing, ctx)
}

/// An `IndexOutOfRange` warning on each of `rows` whose array and index hold a value and whose index names no position.
pub(crate) fn raise_outside(
    ctx: &mut Ctx,
    arrays: &Validity,
    index_valid: impl Fn(usize) -> bool,
    outside: impl Fn(usize) -> bool,
    rows: usize,
) {
    for row in (0..rows).filter(|&r| arrays.is_valid(r) && index_valid(r) && outside(r)) {
        ctx.raise(row, crate::core::error::ExceptionKind::IndexOutOfRange);
    }
}

/// `child` gathered at `indices`, null on every row `missing` marks. A struct carries no validity of its own, so a
/// missing row is null in each of its leaves; a value of a type that carries none is nothing.
fn gather_or_null(child: &Column, indices: &[u32], missing: &[bool], ctx: &mut Ctx) -> Column {
    let rows = indices.len();
    if let DataType::Struct(fields, _) = child.data_type() {
        let parts = fields
            .iter()
            .map(|(name, _)| {
                let field = child.field(name).expect("listed from the struct's own type");
                (name.clone(), gather_or_null(field, indices, missing, ctx))
            })
            .collect();
        let unclaimed_fields = child
            .unclaimed_fields()
            .map(|u| gather_or_null(u, indices, missing, ctx));
        return Column::struct_with_unclaimed_fields(parts, unclaimed_fields, rows);
    }
    let mut out = child.gather(ctx.pool, indices);
    let Some(v) = out.validity_mut() else {
        let ty = out.data_type();
        out.reclaim(ctx.pool);
        return Column::empty(ty, rows);
    };
    for (row, gone) in missing.iter().enumerate() {
        if *gone {
            v.set_valid(row, false);
        }
    }
    out
}

/// The value an element is compared against: one row of a column, or the one value a constant holds.
pub(crate) enum Elem<'a> {
    Text(&'a [u8]),
    Bool(bool),
    F64(f64),
    Int(i64),
}

/// Row `row` of `value`, or its one value. `None` for a null row, and for a type no element has.
pub(crate) fn elem_at(value: &Column, row: usize) -> Option<Elem<'_>> {
    if let Some(s) = value.constant_value() {
        return Some(match s {
            Scalar::Str(t) => Elem::Text(t.as_bytes()),
            Scalar::Bytes(b) => Elem::Text(b),
            Scalar::Bool(b) => Elem::Bool(*b),
            Scalar::F64(x) => Elem::F64(*x),
            Scalar::I64(x) | Scalar::DateTime(x) | Scalar::Duration(x) => Elem::Int(*x),
            Scalar::Variant(_) => return None,
        });
    }
    if !value.is_valid(row) {
        return None;
    }
    Some(match value.data_type() {
        DataType::Str | DataType::Bytes => Elem::Text(value.var().ok()?.get(row)),
        DataType::Bool => Elem::Bool(bits::get_row(value.bool().ok()?.values, row)),
        DataType::F64 => Elem::F64(value.f64().ok()?.values[row]),
        DataType::I64 | DataType::DateTime | DataType::Duration => Elem::Int(i64_values(value)?.0[row]),
        DataType::Null | DataType::Array(_) | DataType::Struct(..) | DataType::Variant => {
            return None;
        }
    })
}

/// The needle for `row`: `None` when the array row is null, or the needle has no value there.
fn needle_at<'a>(list: &List<'_>, needle: &'a Column, row: usize) -> Option<Elem<'a>> {
    list.validity.is_valid(row).then(|| elem_at(needle, row)).flatten()
}

/// Whether element `i` of `child` equals `value`; a null element is never equal. `F64` compares with `==`, so `NaN`
/// matches nothing, as JS `indexOf` (though not `includes`) has it.
fn element_eq(child: &Column, i: usize, value: &Elem<'_>) -> bool {
    if !child.is_valid(i) {
        return false;
    }
    match (child.data_type(), value) {
        (DataType::Str | DataType::Bytes, Elem::Text(v)) => child.var().is_ok_and(|c| c.get(i) == *v),
        (DataType::Bool, Elem::Bool(v)) => child.bool().is_ok_and(|c| bits::get_row(c.values, i) == *v),
        (DataType::F64, Elem::F64(v)) => child.f64().is_ok_and(|c| c.values[i] == *v),
        (DataType::I64 | DataType::DateTime | DataType::Duration, Elem::Int(v)) => {
            i64_values(child).is_some_and(|(vals, _)| vals[i] == *v)
        }
        // An `I64` array and an `F64` needle, or the reverse, meet by value.
        (DataType::F64, Elem::Int(v)) => child.f64().is_ok_and(|c| c.values[i] == *v as f64),
        (DataType::I64, Elem::F64(v)) => child.i64().is_ok_and(|c| c.values[i] as f64 == *v),
        _ => false,
    }
}

/// `sort(array)` and `sort(array, descending)`: the elements in order, text by its bytes, numbers by value and `false`
/// before `true`. Equal elements keep their order, and null elements go last either way. A null array or `descending`
/// is a null row.
pub(crate) fn array_sort(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let out_ty = ins[0].data_type();
    let (Ok(list), DataType::Array(elem_ty)) = (ins[0].list(), out_ty.clone()) else {
        return Column::empty(out_ty, len);
    };
    let child = list.child;
    let mut order: Vec<Option<Vec<usize>>> = Vec::with_capacity(len);
    for row in 0..len {
        let descending = match ins.get(1) {
            Some(d) => match elem_at(d, row) {
                Some(Elem::Bool(b)) => b,
                _ => {
                    order.push(None);
                    continue;
                }
            },
            None => false,
        };
        if !list.validity.is_valid(row) {
            order.push(None);
            continue;
        }
        let mut idx: Vec<usize> = (list.offsets[row] as usize..list.offsets[row + 1] as usize).collect();
        idx.sort_by(|&a, &b| match (elem_at(child, a), elem_at(child, b)) {
            (Some(x), Some(y)) if descending => elem_cmp(&y, &x),
            (Some(x), Some(y)) => elem_cmp(&x, &y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        });
        order.push(Some(idx));
    }
    let mut validity = Validity::alloc_null(ctx.pool, len);
    let mut offsets = vec![0u32; len + 1];
    for (row, idx) in order.iter().enumerate() {
        let n = idx.as_ref().map_or(0, Vec::len);
        if idx.is_some() {
            validity.set_valid(row, true);
        }
        offsets[row + 1] = offsets[row] + n as u32;
    }
    let total = offsets[len] as usize;
    let built = build_from_pieces(ctx, &elem_ty, len, total, &|row, out: &mut Vec<Piece<'_>>| {
        if let Some(idx) = &order[row] {
            out.extend(idx.iter().map(|&i| Piece::One(child, i)));
        }
    });
    let mut offsets_buf = ctx.pool.take((len + 1) * 4);
    offsets_buf.as_mut_slice::<u32>().copy_from_slice(&offsets);
    Column::list_from_parts(offsets_buf, built, validity, len)
}

/// How two elements of one array order. Elements of one array share a type, but for `I64` beside `F64`, which meet
/// by value.
pub(crate) fn elem_cmp(a: &Elem<'_>, b: &Elem<'_>) -> std::cmp::Ordering {
    match (a, b) {
        (Elem::Text(x), Elem::Text(y)) => x.cmp(y),
        (Elem::Bool(x), Elem::Bool(y)) => x.cmp(y),
        (Elem::Int(x), Elem::Int(y)) => x.cmp(y),
        (Elem::F64(x), Elem::F64(y)) => x.total_cmp(y),
        (Elem::Int(x), Elem::F64(y)) => (*x as f64).total_cmp(y),
        (Elem::F64(x), Elem::Int(y)) => x.total_cmp(&(*y as f64)),
        _ => std::cmp::Ordering::Equal,
    }
}

/// The position in `row`'s array of the first element equal to `value`, or the last with `from_end`, or `None`. The
/// one search behind `indexOf`, `lastIndexOf` and `includes`, so the three agree on what equal means.
///
/// `from` is read as JavaScript reads it on an array: a negative one counts from the end. From the start, the element
/// is at or after it; from the end, at or before it.
fn element_pos(list: &List<'_>, row: usize, value: &Elem<'_>, from_end: bool, from: Option<i64>) -> Option<usize> {
    let (s, e) = (list.offsets[row] as usize, list.offsets[row + 1] as usize);
    let n = e - s;
    let hit = |i: &usize| element_eq(list.child, s + i, value);
    if from_end {
        let last = match from {
            None => n.checked_sub(1)?,
            Some(p) if p >= 0 => (p as usize).min(n.checked_sub(1)?),
            Some(p) => usize::try_from(n as i64 + p).ok()?,
        };
        (0..=last).rev().find(hit)
    } else {
        let first = from.map_or(0, |p| clamped(p, n));
        (first..n).find(hit)
    }
}

/// The search behind all three on an array: the position from [`element_pos`], or `-1`; `includes` reads it as
/// `>= 0`. A null array, value or `from` is a null answer.
fn search(ctx: &mut Ctx, ins: &[&Column], from_end: bool, to: DataType) -> Column {
    let len = ins[0].len();
    let list = ins[0].list().unwrap();
    let from = ins.get(2).map(|c| side::i64(c).unwrap());
    let mut out = Column::alloc(ctx.pool, &to, len);
    {
        let found = |row: usize| {
            let from = match &from {
                None => None,
                Some(f) if f.is_valid(row) => Some(f.at(row)),
                Some(_) => return None,
            };
            let value = needle_at(&list, ins[1], row)?;
            Some(element_pos(&list, row, &value, from_end, from))
        };
        match to {
            DataType::Bool => {
                let o = out.bool_mut().unwrap();
                for row in 0..len {
                    let pos = found(row);
                    bits::set_row(o.values, row, pos.flatten().is_some());
                    o.validity.set_valid(row, pos.is_some());
                }
                o.validity.recount();
            }
            _ => {
                let o = out.i64_mut().unwrap();
                for row in 0..len {
                    let pos = found(row);
                    o.values[row] = pos.flatten().map_or(-1, |p| p as i64);
                    o.validity.set_valid(row, pos.is_some());
                }
                o.validity.recount();
            }
        }
    }
    out
}

/// `indexOf(array, value[, from])`: the first equal element's position, or `-1`.
pub fn array_index_of(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    search(ctx, ins, false, DataType::I64)
}

/// `lastIndexOf(array, value[, from])`: the last equal element's position, or `-1`.
pub(crate) fn array_last_index_of(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    search(ctx, ins, true, DataType::I64)
}

/// `includes(array, value[, from])`: whether an element equals `value`.
pub fn array_includes(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    search(ctx, ins, false, DataType::Bool)
}

/// `join(array, separator)`: every element rendered as `toString` would, a null element as nothing, as JS has it.
pub fn array_join(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let list = ins[0].list().unwrap();
    let sep = side::var(ins[1]).unwrap();
    let child = list.child;
    let mut b = StrBuilder::new(ctx.pool, VarType::Str, len);
    let mut buf: Vec<u8> = Vec::new();
    for row in 0..len {
        if !list.validity.is_valid(row) || !sep.is_valid(row) {
            b.push_null();
            continue;
        }
        buf.clear();
        for i in list.offsets[row] as usize..list.offsets[row + 1] as usize {
            if i > list.offsets[row] as usize {
                buf.extend_from_slice(sep.at(row));
            }
            render_element(child, i, &mut buf);
        }
        b.push_grow(ctx.pool, &buf);
    }
    b.finish()
}

/// `toString`'s rendering of one element; a null element renders as nothing.
fn render_element(child: &Column, i: usize, out: &mut Vec<u8>) {
    use std::io::Write;
    if !child.is_valid(i) {
        return;
    }
    match child.data_type() {
        DataType::Str => out.extend_from_slice(child.var().unwrap().get(i)),
        DataType::Bytes => crate::format::bytes_text::BytesForm::Base64.write(child.var().unwrap().get(i), out),
        DataType::Bool => out.extend_from_slice(if bits::get_row(child.bool().unwrap().values, i) {
            b"true"
        } else {
            b"false"
        }),
        DataType::I64 => write!(out, "{}", child.i64().unwrap().values[i]).unwrap(),
        DataType::F64 => write!(out, "{}", child.f64().unwrap().values[i]).unwrap(),
        DataType::DateTime => super::datetime::write_iso8601_micros_bare(child.datetime().unwrap().values[i], out),
        DataType::Duration => super::datetime::write_duration_micros_bare(child.duration().unwrap().values[i], out),
        DataType::Null | DataType::Array(_) | DataType::Struct(..) | DataType::Variant => {}
    }
}
