//! Logical kernels, in n-ary form, and the operators that read null as a value rather than propagating it.
//!
//! `&&`, `||` and `!` read null as false (design doc, Language), so none of them yields null. `??` takes the first non-null operand per row. None of these may use `short_circuit_empty`.
//! Each reads a literal operand as one value.

use super::helpers::{self, One, Operand, Side, side};
use super::pieces::{self, Piece};
use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType, Scalar, SealedRows, StrBuilder, VarType};
use crate::core::ctx::Ctx;
use crate::core::variant;

/// A Bool column's `(values, validity)` words; an unbound operand reads as all-null (`zero` for both).
fn bool_words<'a>(c: &'a Column, zero: &'a [u64]) -> (&'a [u64], &'a [u64]) {
    match c.bool() {
        Ok(b) => (b.values, b.validity.bits()),
        Err(_) => (zero, zero),
    }
}

/// The value a literal operand of `&&` or `||` holds. `None` is rows.
fn one_bool(c: &Column) -> Option<bool> {
    match c.constant_value() {
        Some(Scalar::Bool(b)) => Some(*b),
        _ => None,
    }
}

/// True where every operand is true. A null operand reads as false. Never null.
pub fn and_n(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    logic_n(ctx, ins, false)
}

/// True where some operand is true. A null operand reads as false. Never null.
pub fn or_n(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    logic_n(ctx, ins, true)
}

/// `&&` and `||` are one shape. One value decides a row wherever it appears: `false` for `&&`, `true` for `||`. A
/// null is false, so it decides a row of `&&` and nothing in `||`.
///
/// A literal is read before any row: a deciding one decides every row, and the other kind drops out.
fn logic_n(ctx: &mut Ctx, ins: &[&Column], deciding: bool) -> Column {
    let len = ins[0].len();
    if ins.iter().any(|c| one_bool(c) == Some(deciding)) {
        return Column::filled(ctx.pool, &Scalar::Bool(deciding), len);
    }
    let rows: Vec<&Column> = ins.iter().copied().filter(|c| one_bool(c).is_none()).collect();
    if rows.is_empty() {
        return Column::filled(ctx.pool, &Scalar::Bool(!deciding), len);
    }

    let words = bits::words_for(len);
    let zero = vec![0u64; words];
    let mut out = Column::alloc(ctx.pool, &DataType::Bool, len);
    {
        let o = out.bool_mut().unwrap();
        o.values.fill(if deciding { 0 } else { !0u64 });
        for c in rows {
            let (v, valid) = bool_words(c, &zero);
            for w in 0..words {
                let truth = v[w] & valid[w];
                if deciding {
                    o.values[w] |= truth;
                } else {
                    o.values[w] &= truth;
                }
            }
        }
        bits::mask_tail(o.values, len);
        bits::fill_valid(o.validity.bits_mut(), len);
        o.validity.recount();
    }
    out
}

/// `!x`, true where `x` is null. Never null.
pub fn not_bool(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let Ok(a) = ins[0].bool() else {
        return Column::filled(ctx.pool, &Scalar::Bool(true), len);
    };
    let mut out = Column::alloc(ctx.pool, &DataType::Bool, len);
    {
        let o = out.bool_mut().unwrap();
        for w in 0..o.values.len() {
            o.values[w] = !(a.values[w] & a.validity.bits()[w]);
        }
        bits::mask_tail(o.values, len);
        bits::fill_valid(o.validity.bits_mut(), len);
        o.validity.recount();
    }
    out
}

/// `a ?? b ?? c`: the first non-null operand per row. `winners` decides who takes each row, reading operands until
/// every row is taken, so a rarely-null `a` barely reads `b`; `take_met` then copies, at the type the operands meet at.
/// A literal holds a value in every row, so it takes every row still open and ends the read.
pub fn coalesce_n(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let takes = winners(ins, len);
    let takes: Vec<&[u64]> = takes.iter().map(Vec::as_slice).collect();
    take_met(ctx, ins, &takes, len)
}

/// The source that already is the column `take_met` would make: a column of `ty` whose every value is on a row it wins,
/// and no other source has a value on a row that source wins. The caller uses it as it is and copies nothing. The same
/// column may be two of the sources.
pub(crate) fn whole(ins: &[&Column], takes: &[&[u64]], ty: &DataType, len: usize) -> Option<usize> {
    let held = |c: &Column, w: usize| match c.validity() {
        Some(v) => v.bits()[w],
        None if c.is_unbound() => 0,
        None => !0,
    };
    ins.iter().position(|&c| {
        let unchanged = |w: usize| {
            let (mut won, mut others) = (0, 0);
            for (&source, take) in ins.iter().zip(takes) {
                match std::ptr::eq(source, c) {
                    true => won |= take[w],
                    false => others |= take[w] & held(source, w),
                }
            }
            others == 0 && held(c, w) & !won == 0
        };
        c.validity().is_some() && c.data_type() == *ty && (0..bits::words_for(len)).all(unchanged)
    })
}

/// Which operand takes each row: the first, in order, that holds a value there. One mask per operand; a row is in at
/// most one. Operands after the one that takes the last open row are not read.
pub(crate) fn winners(ins: &[&Column], len: usize) -> Vec<Vec<u64>> {
    let words = bits::words_for(len);
    let mut resolved = vec![0u64; words];
    let mut takes = vec![vec![0u64; words]; ins.len()];
    for (c, mask) in ins.iter().zip(takes.iter_mut()) {
        if bits::all_set(&resolved, len) {
            break;
        }
        c.mark_present(mask);
        for w in 0..words {
            mask[w] &= !resolved[w];
            resolved[w] |= mask[w];
        }
    }
    takes
}

/// The one row picker: row `i` of a column of `ty` comes from the source whose mask holds `i`, and is null where none
/// does or where that source holds no value there. `c ? a : b` is `take([a, b], [c, !c])`; `a ?? b` is
/// `take([a, b], [has(a), !has(a)])`. The masks are disjoint.
///
/// A struct is taken per field, under the same masks, so a row is one source's whole struct row. Its fields are every
/// field any source has; a field a source lacks is null on the rows that source wins. Each field meets at the type its
/// columns hold (`meet`), so a field held as text beside one held as a variant is taken as a variant, each value as
/// it is.
fn take(ctx: &mut Ctx, ins: &[&Column], takes: &[&[u64]], ty: &DataType, len: usize) -> Column {
    match ty {
        // A `null` type holds no value: its column is `Empty`, as `build`'s is.
        DataType::Null => Column::empty(DataType::Null, len),
        DataType::Str | DataType::Bytes | DataType::Variant => take_varlen(ctx, ins, takes, ty, len),
        // Each run of rows one source wins is one `Piece` for `build`.
        DataType::Array(_) => {
            let taker = bits::index_of_set(takes, len);
            let mut pieces = Vec::new();
            let mut start = 0;
            for row in 1..=len {
                if row == len || taker[row] != taker[start] {
                    pieces.push(match taker[start] {
                        Some(k) => Piece::Span(ins[k as usize], start, row),
                        None => Piece::Null(row - start),
                    });
                    start = row;
                }
            }
            pieces::build(ctx.pool, ty, &pieces, len)
        }
        DataType::Struct(_, open) => {
            // An unbound struct has no fields to read, and the rows it wins are null.
            let (cols, takes): (Vec<&Column>, Vec<&[u64]>) = ins
                .iter()
                .copied()
                .zip(takes.iter().copied())
                .filter(|(c, _)| !c.is_unbound())
                .unzip();
            let mut names: Vec<String> = Vec::new();
            for c in &cols {
                if let DataType::Struct(fields, _) = c.data_type() {
                    for (name, _) in fields {
                        if !names.contains(&name) {
                            names.push(name);
                        }
                    }
                }
            }
            let out = names
                .into_iter()
                .map(|name| {
                    let held = cols.iter().find_map(|c| c.field(&name)).expect("listed from a source");
                    let missing = Column::empty(held.data_type(), len);
                    let parts: Vec<&Column> = cols.iter().map(|c| c.field(&name).unwrap_or(&missing)).collect();
                    let field = take_met(ctx, &parts, &takes, len);
                    (name, field)
                })
                .collect();
            let unclaimed_fields = open.then(|| {
                let missing = Column::empty(DataType::Variant, len);
                let parts: Vec<&Column> = cols.iter().map(|c| c.unclaimed_fields().unwrap_or(&missing)).collect();
                match parts.iter().any(|c| !c.is_unbound()) {
                    true => take(ctx, &parts, &takes, &DataType::Variant, len),
                    false => missing,
                }
            });
            Column::struct_with_unclaimed_fields(out, unclaimed_fields, len)
        }
        DataType::Bool => take_bool(ctx.pool, ins, takes, len),
        _ => take_masked(ctx.pool, ty, ins, takes, len),
    }
}

/// `take` at the type `ins` meet at, each source not already a variant held as one first where they meet as a
/// variant.
pub(crate) fn take_met(ctx: &mut Ctx, ins: &[&Column], takes: &[&[u64]], len: usize) -> Column {
    let ty = meet(ins);
    let rendered: Vec<Option<Column>> = ins
        .iter()
        .map(|c| {
            (ty == DataType::Variant && !c.is_unbound() && c.data_type() != DataType::Variant)
                .then(|| crate::format::tag::to_variant(c, ctx.pool))
        })
        .collect();
    let sources: Vec<&Column> = ins
        .iter()
        .zip(&rendered)
        .map(|(c, r)| r.as_ref().unwrap_or(c))
        .collect();
    let out = take(ctx, &sources, takes, &ty, len);
    drop(sources);
    for c in rendered.into_iter().flatten() {
        c.reclaim(ctx.pool);
    }
    out
}

/// The type the columns meet at, from what they hold. Structs meet as a struct, their own fields
/// met one by one, whatever an unbound column beside them declares. Otherwise a variant anywhere makes a variant, the
/// bound columns blend, and an unbound column's declared type widens the blend where the two unify. With nothing
/// bound, the declared types unified.
fn meet(ins: &[&Column]) -> DataType {
    let types: Vec<(bool, DataType)> = ins.iter().map(|c| (c.is_unbound(), c.data_type())).collect();
    let mut bound = types.iter().filter(|(unbound, _)| !unbound).map(|(_, t)| t);
    if bound.clone().next().is_some() && bound.all(|t| matches!(t, DataType::Struct(..))) {
        let open = types.iter().any(|(_, t)| matches!(t, DataType::Struct(_, true)));
        return DataType::Struct(Vec::new(), open);
    }
    if types.iter().any(|(_, t)| *t == DataType::Variant) {
        return DataType::Variant;
    }
    let Some(mut ty) = helpers::blend_types(types.iter().filter(|(unbound, _)| !unbound).map(|(_, t)| t.clone()))
    else {
        // A `null` literal declares nothing: an unbound array beside it is still an array. Types that do not unify
        // meet as a variant, as bound ones do.
        let mut declared = types.iter().map(|(_, t)| t.clone());
        let first = declared.next().unwrap_or(DataType::Null);
        return declared.fold(first, |ty, t| t.unify(&ty).unwrap_or(DataType::Variant));
    };
    for (_, declared) in types.iter().filter(|(unbound, _)| *unbound) {
        ty = declared.unify(&ty).unwrap_or(ty);
    }
    ty
}

/// A constant `take_varlen` writes in each row it wins. Text is pushed as text, so the column need not check it again.
enum Constant<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
}

/// A varlen column cannot be patched in place, so text is a rebuild. The reserve is what every source holds, read
/// off its offsets, rather than a pass over the rows to find each winner's length first.
fn take_varlen(ctx: &mut Ctx, ins: &[&Column], takes: &[&[u64]], ty: &DataType, len: usize) -> Column {
    let var_type = match ty {
        DataType::Bytes => VarType::Bytes,
        DataType::Variant => VarType::Variant,
        _ => VarType::Str,
    };
    // A source's rows are copied as they are; a constant's text is pushed in each row it wins.
    let readers: Vec<Option<Side<'_, SealedRows<'_>, Constant<'_>>>> = ins
        .iter()
        .map(|c| match (c.sealed_rows(), c.constant_value()) {
            (Ok(_), _) if (var_type == VarType::Variant) != (c.data_type() == DataType::Variant) => None,
            (Ok(r), _) => {
                let validity = r.rows.validity;
                Some(Side::Rows(r, validity))
            }
            (Err(_), Some(Scalar::Str(s))) if var_type != VarType::Variant => Some(Side::One(Constant::Text(s))),
            (Err(_), Some(Scalar::Bytes(b))) if var_type != VarType::Variant => Some(Side::One(Constant::Bytes(b))),
            (Err(_), _) => None,
        })
        .collect();
    let total: usize = (readers.iter().flatten())
        .map(|r| match r {
            Side::Rows(r, _) => r.rows.total_bytes(),
            Side::One(Constant::Text(s)) => s.len() * len,
            Side::One(Constant::Bytes(s)) => s.len() * len,
        })
        .sum();
    let mut b = StrBuilder::new(ctx.pool, var_type, len);
    b.reserve(ctx.pool, total);
    // A word at a time: which source holds a value under its mask, for 64 rows at once.
    let mut held = vec![0u64; ins.len()];
    for w in 0..bits::words_for(len) {
        let mut any = 0u64;
        for ((h, reader), take) in held.iter_mut().zip(&readers).zip(takes) {
            *h = reader
                .as_ref()
                .map_or(0, |r| take[w] & r.validity().map_or(!0, |v| v.bits()[w]));
            any |= *h;
        }
        let end = (len - w * 64).min(64);
        let mut bit = 0;
        while bit < end {
            // The run of rows that no source holds a value for, up to the next row some source does, is pushed as nulls at
            // once.
            let nulls = ((any >> bit).trailing_zeros() as usize).min(end - bit);
            if nulls > 0 {
                b.push_nulls(nulls);
                bit += nulls;
                continue;
            }
            let k = held
                .iter()
                .position(|h| h >> bit & 1 != 0)
                .expect("a source holds this row");
            match readers[k].as_ref().expect("held") {
                Side::Rows(r, _) => b.push_row(r, w * 64 + bit),
                Side::One(Constant::Text(s)) => b.push_text(s),
                Side::One(Constant::Bytes(s)) => b.push(s),
            }
            bit += 1;
        }
    }
    b.finish()
}

/// `take` for a fixed-width column (`I64`, `F64`, `DateTime`, `Duration`): each source's rows copied under its mask,
/// one source at a time. A source is a bound column or a constant of `ty`.
fn take_masked(pool: &mut BufferPool, ty: &DataType, sources: &[&Column], masks: &[&[u64]], len: usize) -> Column {
    let words = bits::words_for(len);
    let mut out = Column::alloc(pool, ty, len);
    let mut valid = vec![0u64; words];
    let mut held = vec![0u64; words];
    for (src, mask) in sources.iter().zip(masks) {
        held.copy_from_slice(&mask[..words]);
        match (src.constant_value(), src.validity()) {
            (Some(_), _) => {}
            (None, Some(v)) => {
                for (h, &b) in held.iter_mut().zip(v.bits()) {
                    *h &= b;
                }
            }
            (None, None) => continue,
        }
        if !bits::any_set(&held, len) {
            continue;
        }
        copy_rows(&mut out, src, &held, len);
        for (v, &h) in valid.iter_mut().zip(&held) {
            *v |= h;
        }
    }
    let v = out.validity_mut().unwrap();
    v.bits_mut().copy_from_slice(&valid);
    v.recount();
    out
}

/// `take` for Bool: all words, one pass per source, a word's values and validity at once.
fn take_bool(pool: &mut BufferPool, sources: &[&Column], masks: &[&[u64]], len: usize) -> Column {
    let words = bits::words_for(len);
    let mut out = Column::alloc(pool, &DataType::Bool, len);
    {
        let o = out.bool_mut().unwrap();
        o.values.fill(0);
        let valid = o.validity.bits_mut();
        valid.fill(0);
        for (src, mask) in sources.iter().zip(masks) {
            match (src.bool(), src.constant_value()) {
                (Ok(s), _) => {
                    let held = s.validity.bits();
                    for w in 0..words {
                        o.values[w] |= s.values[w] & mask[w];
                        valid[w] |= held[w] & mask[w];
                    }
                }
                (Err(_), Some(Scalar::Bool(x))) => {
                    for w in 0..words {
                        if *x {
                            o.values[w] |= mask[w];
                        }
                        valid[w] |= mask[w];
                    }
                }
                _ => {}
            }
        }
        o.validity.recount();
    }
    out
}

/// Copy the rows `mask` selects from `src` into `dst`.
fn copy_rows(dst: &mut Column, src: &Column, mask: &[u64], len: usize) {
    const UNIFIED: &str = "a source unifies with the column built";
    match dst.data_type() {
        DataType::I64 => {
            let d = dst.i64_mut().unwrap();
            write_side(d.values, side::i64(src).expect(UNIFIED), mask, len);
        }
        DataType::DateTime => {
            let d = dst.datetime_mut().unwrap();
            write_side(d.values, side::datetime(src).expect(UNIFIED), mask, len);
        }
        DataType::Duration => {
            let d = dst.duration_mut().unwrap();
            write_side(d.values, side::duration(src).expect(UNIFIED), mask, len);
        }
        DataType::F64 => {
            let d = dst.f64_mut().unwrap();
            write_side(d.values, side::f64(src).expect(UNIFIED), mask, len);
        }
        _ => unreachable!("take_masked takes only fixed-width types"),
    }
}

/// `write_rows` with the operand's shape matched once, not per row.
fn write_side<T: Copy>(d: &mut [T], s: Side<'_, &[T], T>, mask: &[u64], len: usize) {
    match s {
        Side::Rows(v, _) => write_rows(d, &v, mask, len),
        Side::One(x) => write_rows(d, &One(x), mask, len),
    }
}

/// `d[i] = s.at(i)` for every row `mask` selects.
fn write_rows<T: Copy>(d: &mut [T], s: &impl Operand<T>, mask: &[u64], len: usize) {
    bits::for_each_set(mask, len, |i| d[i] = s.at(i));
}

/// `isNull(x)`. Never null itself. A `Struct` row is null when every leaf is null (design doc, Language: a
/// null struct and a struct of all-null fields are one thing).
pub fn is_null(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let mut out = Column::alloc(ctx.pool, &DataType::Bool, len);
    {
        let o = out.bool_mut().unwrap();
        let mut held = vec![0u64; bits::words_for(len)];
        ins[0].mark_present(&mut held);
        bits::not_into(o.values, &held, len);
        o.validity.set_all_valid();
    }
    out
}

/// `typeOf(x)`: the name of each row's type, which a variant's value carries and any other column's type gives. `null` on
/// a null row, so it is never null itself.
pub fn type_of(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let (col, len) = (ins[0], ins[0].len());
    let mut held = vec![0u64; bits::words_for(len)];
    col.mark_present(&mut held);
    let column_type = match col.data_type() {
        DataType::Array(_) => "array".to_string(),
        DataType::Struct(..) => "object".to_string(),
        ty => ty.to_string(),
    };
    let variants = col.variant().ok();
    let mut b = StrBuilder::new(ctx.pool, VarType::Str, len);
    b.reserve(ctx.pool, len * "datetime".len());
    for row in 0..len {
        b.push_text(match &variants {
            _ if !bits::get_row(&held, row) => "null",
            Some(v) => variant::read(v.get(row)).type_name(),
            None => &column_type,
        });
    }
    b.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::error::ErrorSink;

    /// `??` over text keeps each row's first non-null value, and a row where no operand holds one is null and empty,
    /// wherever the null rows start and end against the 64-row words.
    #[test]
    fn text_rows_no_operand_holds_are_null_across_words() {
        const ROWS: usize = 150;
        let mut pool = BufferPool::new();
        let mut errors = ErrorSink::new();
        let text = |pool: &mut BufferPool, held: &[usize]| {
            let mut b = StrBuilder::new(pool, VarType::Str, ROWS);
            b.reserve(pool, ROWS * 4);
            for row in 0..ROWS {
                if held.contains(&row) {
                    b.push(row.to_string().as_bytes())
                } else {
                    b.push_null()
                }
            }
            b.finish()
        };
        let a = text(&mut pool, &[0, 63, 64, 100]);
        let b = text(&mut pool, &[64, 130, 149]);
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        let out = coalesce_n(&mut ctx, &[&a, &b]);
        let v = out.str().unwrap();
        for row in 0..ROWS {
            let held = [0, 63, 64, 100, 130, 149].contains(&row);
            assert_eq!(out.is_valid(row), held, "row {row}");
            assert_eq!(
                v.get(row),
                if held { row.to_string() } else { String::new() },
                "row {row}"
            );
        }
        for c in [a, b, out] {
            c.reclaim(ctx.pool);
        }
    }

    /// `whole` names an operand only where `take_met` would make that operand's column, whichever of the 64-row words
    /// has the row that differs.
    #[test]
    fn whole_names_the_operand_take_met_would_copy() {
        const ROWS: usize = 150;
        let (mut pool, mut errors) = (BufferPool::new(), ErrorSink::new());
        let ints = |pool: &mut BufferPool, held: &dyn Fn(usize) -> bool| {
            let mut col = Column::alloc(pool, &DataType::I64, ROWS);
            let c = col.i64_mut().unwrap();
            for row in 0..ROWS {
                c.values[row] = row as i64;
                c.validity.set_valid(row, held(row));
            }
            col
        };
        let mut ctx = Ctx::new(&mut pool, &mut errors);
        let full = ints(ctx.pool, &|_| true);
        let none = ints(ctx.pool, &|_| false);
        let unbound = Column::empty(DataType::I64, ROWS);
        let text = Column::constant(Scalar::I64(7), ROWS);
        for lone in [0, 63, 64, 127, 128, 149] {
            let but = ints(ctx.pool, &|row| row != lone);
            let only = ints(ctx.pool, &|row| row == lone);
            let cases: [(&[&Column], Option<usize>); 9] = [
                (&[&full, &only], Some(0)),
                (&[&but, &only], None),
                (&[&but, &none], Some(0)),
                (&[&none, &but], Some(1)),
                (&[&unbound, &but], Some(1)),
                (&[&but, &unbound, &none], Some(0)),
                (&[&but, &but], Some(0)),
                (&[&full, &text], Some(0)),
                (&[&but, &text], None),
            ];
            for (at, (ins, want)) in cases.into_iter().enumerate() {
                let takes = winners(ins, ROWS);
                let takes: Vec<&[u64]> = takes.iter().map(Vec::as_slice).collect();
                let got = whole(ins, &takes, &DataType::I64, ROWS);
                assert_eq!(got, want, "case {at}, row {lone}");
                if let Some(at) = got {
                    let made = take_met(&mut ctx, ins, &takes, ROWS);
                    for row in 0..ROWS {
                        let value = |c: &Column| c.is_valid(row).then(|| c.i64().unwrap().values[row]);
                        assert_eq!(value(&made), value(ins[at]), "row {row}");
                    }
                    made.reclaim(ctx.pool);
                }
            }
            for c in [but, only] {
                c.reclaim(ctx.pool);
            }
        }
        for c in [full, none, unbound, text] {
            c.reclaim(ctx.pool);
        }
    }
}
