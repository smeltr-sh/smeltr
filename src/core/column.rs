//! Columns: typed, validity-tracked, pool-backed arrays of one field's values.
//!
//! Arrow-shaped layout (typed buffer + validity bitmap), hand-rolled.
//!
//! Three rules govern everything here:
//!
//! 1. **Reclaim is explicit.** `Column::reclaim(self, pool)` returns buffers to the pool. `Drop` cannot reach the pool,
//!    so it only asserts that reclaim already happened.
//!
//! 2. **`Empty` is the fifth state.** Zero buffers, all null. Every slot of a new `Batch` holds one until it is
//!    written, a kernel returns one for a value null on every row, and it is the sentinel `Batch::take_dead` leaves
//!    behind.
//!
//! 3. **Buffers from the pool are dirty.** Nothing is zeroed on `alloc`. A kernel must write every row or clear its
//!    validity bit. The one exception is a bitmap's tail past `len`, which `alloc` zeroes so the `bits` invariant holds
//!    for value bitmaps too.

mod str_builder;
mod types;
mod validity;

#[cfg(test)]
mod tests;

pub use str_builder::StrBuilder;
pub(crate) use types::key_type;
pub use types::{DataType, FixedType, TypeError, VarType};
pub use validity::Validity;

use std::sync::Arc;

use crate::core::{
    bits,
    buffer::{Buffer, BufferPool},
    variant::{self, Encoded, EncodedBuf},
};

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

enum Storage {
    /// Zero buffers, every row null.
    Empty(DataType),

    /// One value, every row. A literal assigned to a field is this, and a reader that can use the value -- the
    /// serializer -- never asks for more. A reader that needs rows calls `expand` and pays the pool, once.
    Constant(Scalar),

    /// One 8-byte-wide buffer.
    Fixed {
        fixed_type: FixedType,
        buffer: Buffer,
        validity: Validity,
    },

    /// Bool. Values are a bitmap, same shape as validity.
    Bits { values: Buffer, validity: Validity },

    /// Str/Bytes: u32 offsets (len + 1) into a flat data buffer.
    VarLen {
        var_type: VarType,
        offsets: Buffer,
        data: Buffer,
        validity: Validity,
        /// True when every byte is < 0x80, so `.length`/`.slice`/`.indexOf` are O(1) byte ops instead of a character scan.
        ascii: bool,
    },

    /// Array: u32 offsets (len + 1) into a flattened child column.
    List {
        offsets: Buffer,
        child: Box<Column>,
        validity: Validity,
    },

    /// Named child columns, each the parent's length, and the unclaimed fields: a variant column of the keys the
    /// object does not name, one object per row. An open object always has that column, unbound where no row holds
    /// such a key, and a closed object never does. No validity of its own: a row is null when every field and the
    /// unclaimed fields are.
    Struct(Vec<(String, Column)>, Option<Box<Column>>),
}

// ---------------------------------------------------------------------------
// Column
// ---------------------------------------------------------------------------

/// One value of a scalar type, as a constant column holds it. Null is not one: an all-null column is `Empty`.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Bool(bool),
    I64(i64),
    F64(f64),
    DateTime(i64),
    Duration(i64),
    Str(String),
    Bytes(Vec<u8>),
    /// One variant value, in its encoded form.
    Variant(EncodedBuf),
}

/// A variable-length value's bytes, or `None` for a fixed-width one.
fn scalar_bytes(value: &Scalar) -> Option<&[u8]> {
    match value {
        Scalar::Str(s) => Some(s.as_bytes()),
        Scalar::Bytes(b) => Some(b),
        Scalar::Variant(v) => Some(v.get().bytes()),
        _ => None,
    }
}

impl Scalar {
    fn data_type(&self) -> DataType {
        match self {
            Scalar::Bool(_) => DataType::Bool,
            Scalar::I64(_) => DataType::I64,
            Scalar::F64(_) => DataType::F64,
            Scalar::DateTime(_) => DataType::DateTime,
            Scalar::Duration(_) => DataType::Duration,
            Scalar::Str(_) => DataType::Str,
            Scalar::Bytes(_) => DataType::Bytes,
            Scalar::Variant(_) => DataType::Variant,
        }
    }
}

pub struct Column {
    len: usize,
    storage: Storage,
}

impl std::fmt::Debug for Column {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "Column({:?} x{}{})",
            self.data_type(),
            self.len,
            if self.is_unbound() { ", unbound" } else { "" }
        )
    }
}

/// Values and validity of a fixed-width column, bundled so a kernel cannot read one column's values against another's
/// validity.
#[derive(Debug)]
pub struct Fixed<'a, T> {
    pub values: &'a [T],
    pub validity: &'a Validity,
}

#[derive(Debug)]
pub struct FixedMut<'a, T> {
    pub values: &'a mut [T],
    pub validity: &'a mut Validity,
}

#[derive(Debug)]
pub struct Bits<'a> {
    pub values: &'a [u64],
    pub validity: &'a Validity,
}

#[derive(Debug)]
pub struct BitsMut<'a> {
    pub values: &'a mut [u64],
    pub validity: &'a mut Validity,
}

#[derive(Debug, Clone, Copy)]
pub struct VarLen<'a> {
    pub offsets: &'a [u32],
    pub(crate) data: &'a [u8],
    pub validity: &'a Validity,
    pub ascii: bool,
}

impl<'a> VarLen<'a> {
    #[inline]
    pub fn get(&self, row: usize) -> &'a [u8] {
        let s = self.offsets[row] as usize;
        let e = self.offsets[row + 1] as usize;
        &self.data[s..e]
    }

    #[inline]
    pub(crate) fn row_len(&self, row: usize) -> usize {
        (self.offsets[row + 1] - self.offsets[row]) as usize
    }

    /// Total bytes across all rows, from the offsets alone.
    #[inline]
    pub(crate) fn total_bytes(&self) -> usize {
        let n = self.offsets.len();
        if n == 0 {
            0
        } else {
            (self.offsets[n - 1] - self.offsets[0]) as usize
        }
    }
}

/// A `Str` column's rows. Its bytes were checked as UTF-8 once, when the column was sealed (`StrBuilder`'s `finish`
/// or `finish_growing`), so a row is read as text with no check of its own.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StrRows<'a> {
    rows: VarLen<'a>,
    pub(crate) validity: &'a Validity,
}

impl<'a> StrRows<'a> {
    #[inline]
    pub(crate) fn get(&self, row: usize) -> &'a str {
        // SAFETY: only a sealed `Str` column makes a `StrRows`. Sealing one checked that its whole buffer is UTF-8 and
        // that each row starts on a character boundary, so each row is UTF-8 too.
        unsafe { std::str::from_utf8_unchecked(self.rows.get(row)) }
    }

    /// The rows as bytes, with their validity.
    #[inline]
    pub(crate) fn rows(&self) -> &VarLen<'a> {
        &self.rows
    }
}

/// A variant column's rows. Their strings and keys were checked as UTF-8 once, when the column was sealed
/// (`StrBuilder`'s `finish` or `finish_growing`), so a row is read with no check of its own.
#[derive(Debug)]
pub struct VariantRows<'a> {
    rows: VarLen<'a>,
    pub validity: &'a Validity,
}

impl<'a> VariantRows<'a> {
    /// A valid row's value. A null row has no bytes, and reading it panics.
    #[inline]
    pub fn get(&self, row: usize) -> Encoded<'a> {
        // SAFETY: only a sealed variant column makes a `VariantRows`, and sealing one checked each row's strings and
        // keys.
        unsafe { Encoded::unchecked(self.rows.get(row)) }
    }
}

/// A sealed column's rows as bytes, with the type of the column they came from, so a builder of that type copies them
/// with no check of their text.
#[derive(Debug)]
pub(crate) struct SealedRows<'a> {
    var_type: VarType,
    pub(crate) rows: VarLen<'a>,
}

#[derive(Clone, Debug)]
pub struct List<'a> {
    pub offsets: &'a [u32],
    pub child: &'a Column,
    pub validity: &'a Validity,
}

impl Column {
    // -- construction --------------------------------------------------------

    /// A zero-buffer, all-null column.
    pub fn empty(data_type: DataType, len: usize) -> Column {
        Column {
            len,
            storage: Storage::Empty(data_type),
        }
    }

    /// `len` rows of one `value`, held as the value. No buffers until someone calls `expand`.
    pub fn constant(value: Scalar, len: usize) -> Column {
        Column {
            len,
            storage: Storage::Constant(value),
        }
    }

    /// The one value every row holds, when this is a constant column. A reader that can use it, such as the
    /// serializer or a kernel with a scalar-operand path, need not ask for rows at all.
    pub fn constant_value(&self) -> Option<&Scalar> {
        match &self.storage {
            Storage::Constant(value) => Some(value),
            _ => None,
        }
    }

    /// `len` rows of `value` as buffers: what a constant column becomes when a kernel asks for rows.
    pub(crate) fn filled(pool: &mut BufferPool, value: &Scalar, len: usize) -> Column {
        match value {
            Scalar::I64(x) => {
                let mut c = Column::alloc(pool, &DataType::I64, len);
                c.i64_mut().unwrap().values.fill(*x);
                c
            }
            Scalar::F64(x) => {
                let mut c = Column::alloc(pool, &DataType::F64, len);
                c.f64_mut().unwrap().values.fill(*x);
                c
            }
            Scalar::DateTime(x) => {
                let mut c = Column::alloc(pool, &DataType::DateTime, len);
                c.datetime_mut().unwrap().values.fill(*x);
                c
            }
            Scalar::Duration(x) => {
                let mut c = Column::alloc(pool, &DataType::Duration, len);
                c.duration_mut().unwrap().values.fill(*x);
                c
            }
            Scalar::Bool(x) => {
                let mut c = Column::alloc(pool, &DataType::Bool, len);
                {
                    let b = c.bool_mut().unwrap();
                    if *x {
                        bits::fill_valid(b.values, len);
                    } else {
                        bits::fill_invalid(b.values);
                    }
                }
                c
            }
            Scalar::Str(text) => Column::repeated(pool, VarType::Str, text.len(), len, |b, _| b.push_text(text)),
            Scalar::Bytes(bytes) => Column::repeated(pool, VarType::Bytes, bytes.len(), len, |b, _| b.push(bytes)),
            Scalar::Variant(value) => {
                let v = value.get();
                Column::repeated(pool, VarType::Variant, v.bytes().len(), len, |b, pool| {
                    b.push_encoded(pool, v)
                })
            }
        }
    }

    /// `len` rows of `row_bytes` bytes each, each written by `push`.
    fn repeated(
        pool: &mut BufferPool,
        var_type: VarType,
        row_bytes: usize,
        len: usize,
        push: impl Fn(&mut StrBuilder, &mut BufferPool),
    ) -> Column {
        let mut b = StrBuilder::new(pool, var_type, len);
        b.reserve(pool, row_bytes * len);
        for _ in 0..len {
            push(&mut b, pool);
        }
        b.finish()
    }

    /// Turn a constant column into its rows, from `pool`. A no-op for any other column.
    ///
    /// Every accessor refuses an unexpanded constant, the way it refuses an `Empty`: a reader either uses
    /// `constant_value` or calls this first. That is what keeps the rows pooled. Built from a pool of its own they
    /// would be a fresh allocation, zeroed, where `take` hands back a recycled buffer for nothing.
    pub(crate) fn expand(&mut self, pool: &mut BufferPool) {
        let Storage::Constant(value) = &self.storage else {
            return;
        };
        let mut rows = Column::filled(pool, value, self.len);
        self.storage = std::mem::replace(&mut rows.storage, Storage::Empty(DataType::Bool));
    }

    /// Allocate real buffers from the pool. Values are dirty; validity starts all-valid. A Str/Bytes data buffer starts
    /// at zero capacity — `StrBuilder` measures and reserves the exact total.
    pub fn alloc(pool: &mut BufferPool, data_type: &DataType, len: usize) -> Column {
        let storage = match data_type {
            // No row of a `null` column has a value to write.
            DataType::Null => return Column::empty(DataType::Null, len),
            DataType::Bool => {
                let mut values = pool.take(bits::bytes_for(len));
                bits::mask_tail(values.as_mut_slice::<u64>(), len);
                Storage::Bits {
                    values,
                    validity: Validity::alloc(pool, len),
                }
            }
            DataType::I64 => Self::alloc_fixed(pool, FixedType::I64, len),
            DataType::F64 => Self::alloc_fixed(pool, FixedType::F64, len),
            DataType::DateTime => Self::alloc_fixed(pool, FixedType::DateTime, len),
            DataType::Duration => Self::alloc_fixed(pool, FixedType::Duration, len),
            DataType::Str => Self::alloc_varlen(pool, VarType::Str, len),
            DataType::Bytes => Self::alloc_varlen(pool, VarType::Bytes, len),
            DataType::Variant => Self::alloc_varlen(pool, VarType::Variant, len),
            DataType::Struct(fields, open) => Storage::Struct(
                fields
                    .iter()
                    .map(|(n, t)| (n.clone(), Column::alloc(pool, t, len)))
                    .collect(),
                open.then(|| Box::new(Column::empty(DataType::Variant, len))),
            ),
            DataType::Array(child) => return Self::alloc_list(pool, child, len),
        };
        Column { len, storage }
    }

    fn alloc_fixed(pool: &mut BufferPool, fixed_type: FixedType, len: usize) -> Storage {
        let validity = Validity::alloc(pool, len);
        Storage::Fixed {
            fixed_type,
            buffer: pool.take(len * fixed_type.size_of()),
            validity,
        }
    }

    fn alloc_varlen(pool: &mut BufferPool, var_type: VarType, len: usize) -> Storage {
        let validity = Validity::alloc(pool, len);
        let mut offsets = pool.take((len + 1) * 4);
        offsets.as_mut_slice::<u32>().fill(0u32);
        Storage::VarLen {
            var_type,
            offsets,
            data: pool.take(0),
            validity,
            ascii: true,
        }
    }

    /// `len` rows, all zero-length, with an empty child.
    fn alloc_list(pool: &mut BufferPool, child_type: &DataType, len: usize) -> Column {
        let validity = Validity::alloc(pool, len);
        let mut offsets = pool.take((len + 1) * 4);
        offsets.as_mut_slice::<u32>().fill(0u32);
        Column {
            len,
            storage: Storage::List {
                offsets,
                child: Box::new(Column::empty(child_type.clone(), 0)),
                validity,
            },
        }
    }

    /// Build a list column from a fully-populated child and its offsets.
    pub fn list_from_parts(offsets: Buffer, child: Column, validity: Validity, len: usize) -> Column {
        Column {
            len,
            storage: Storage::List {
                offsets,
                child: Box::new(child),
                validity,
            },
        }
    }

    /// Takes the column of elements out of a list column. The list's other buffers go back to `pool`.
    pub(crate) fn into_elements(mut self, pool: &mut BufferPool) -> Column {
        // `mem::replace`, because a field cannot be moved out of a `Drop` type.
        match std::mem::replace(&mut self.storage, Storage::Empty(DataType::Null)) {
            Storage::List {
                offsets,
                child,
                validity,
            } => {
                pool.give(offsets);
                validity.reclaim(pool);
                *child
            }
            _ => unreachable!("only a list has elements"),
        }
    }

    /// Build a struct column from its field columns, each `len` rows.
    pub fn struct_from_parts(fields: Vec<(String, Column)>, len: usize) -> Column {
        Column {
            len,
            storage: Storage::Struct(fields, None),
        }
    }

    // -- inspection ----------------------------------------------------------

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// True when this column has no buffers.
    #[inline]
    pub fn is_unbound(&self) -> bool {
        matches!(self.storage, Storage::Empty(_))
    }

    /// The logical type. Allocates for Array and Struct; hot paths should take the type from the instruction instead.
    pub fn data_type(&self) -> DataType {
        match &self.storage {
            Storage::Empty(t) => t.clone(),
            Storage::Constant(value) => value.data_type(),
            Storage::Fixed { fixed_type, .. } => (*fixed_type).into(),
            Storage::Bits { .. } => DataType::Bool,
            Storage::VarLen { var_type, .. } => (*var_type).into(),
            Storage::List { child, .. } => DataType::Array(Box::new(child.data_type())),
            Storage::Struct(fields, unclaimed) => DataType::Struct(
                fields.iter().map(|(n, c)| (n.clone(), c.data_type())).collect(),
                unclaimed.is_some(),
            ),
        }
    }

    /// `None` for a column that carries no bitmap: `Empty` (every row null), `Struct` (each field carries its own),
    /// and an unexpanded `Constant` (every row valid). `has_nulls` and `is_valid` answer for all three without one.
    pub(crate) fn validity(&self) -> Option<&Validity> {
        match &self.storage {
            Storage::Empty(_) | Storage::Struct(..) | Storage::Constant(_) => None,
            Storage::Fixed { validity, .. }
            | Storage::Bits { validity, .. }
            | Storage::VarLen { validity, .. }
            | Storage::List { validity, .. } => Some(validity),
        }
    }

    /// Set the bit of each row that has a value. An object has one where any of its fields does, and so does an object
    /// inside a variant.
    pub(crate) fn mark_present(&self, rows: &mut [u64]) {
        match &self.storage {
            Storage::Empty(_) => {}
            Storage::Constant(_) => bits::fill_valid(rows, self.len),
            Storage::Struct(fields, unclaimed) => {
                let unclaimed = unclaimed.as_deref();
                fields
                    .iter()
                    .map(|(_, f)| f)
                    .chain(unclaimed)
                    .for_each(|f| f.mark_present(rows));
            }
            Storage::VarLen { validity, .. } if let Ok(variants) = self.variant() => {
                bits::for_each_set(validity.bits(), self.len, |row| {
                    if variant::holds_a_value(variants.get(row)) {
                        bits::set_row(rows, row, true);
                    }
                })
            }
            Storage::Fixed { validity, .. }
            | Storage::Bits { validity, .. }
            | Storage::VarLen { validity, .. }
            | Storage::List { validity, .. } => rows.iter_mut().zip(validity.bits()).for_each(|(r, v)| *r |= v),
        }
    }

    pub fn validity_mut(&mut self) -> Option<&mut Validity> {
        match &mut self.storage {
            Storage::Empty(_) | Storage::Struct(..) | Storage::Constant(_) => None,
            Storage::Fixed { validity, .. }
            | Storage::Bits { validity, .. }
            | Storage::VarLen { validity, .. }
            | Storage::List { validity, .. } => Some(validity),
        }
    }

    #[inline]
    pub fn has_nulls(&self) -> bool {
        match &self.storage {
            Storage::Empty(_) => true,
            Storage::Struct(..) | Storage::Constant(_) => false,
            _ => self.validity().unwrap().has_nulls(),
        }
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        match &self.storage {
            Storage::Empty(_) => false,
            Storage::Struct(..) | Storage::Constant(_) => true,
            _ => self.validity().unwrap().is_valid(row),
        }
    }

    // -- typed accessors -----------------------------------------------------
    //
    // Err for the wrong type AND for Empty: a kernel that reaches an accessor with an Empty input has skipped its
    // prologue.

    fn wrong(&self, expected: &'static str) -> TypeError {
        TypeError {
            expected,
            found: self.data_type(),
        }
    }

    fn fixed_slice<T: bytemuck::AnyBitPattern>(
        &self,
        want: FixedType,
        name: &'static str,
    ) -> Result<Fixed<'_, T>, TypeError> {
        match &self.storage {
            Storage::Fixed {
                fixed_type,
                buffer,
                validity,
            } if *fixed_type == want => Ok(Fixed {
                values: &buffer.as_slice::<T>()[..self.len],
                validity,
            }),
            _ => Err(self.wrong(name)),
        }
    }

    fn fixed_slice_mut<T: bytemuck::NoUninit + bytemuck::AnyBitPattern>(
        &mut self,
        want: FixedType,
        name: &'static str,
    ) -> Result<FixedMut<'_, T>, TypeError> {
        let len = self.len;
        let found = self.data_type();
        match &mut self.storage {
            Storage::Fixed {
                fixed_type,
                buffer,
                validity,
            } if *fixed_type == want => Ok(FixedMut {
                values: &mut buffer.as_mut_slice::<T>()[..len],
                validity,
            }),
            _ => Err(TypeError { expected: name, found }),
        }
    }

    pub fn i64(&self) -> Result<Fixed<'_, i64>, TypeError> {
        self.fixed_slice(FixedType::I64, "I64")
    }
    pub fn i64_mut(&mut self) -> Result<FixedMut<'_, i64>, TypeError> {
        self.fixed_slice_mut(FixedType::I64, "I64")
    }
    pub fn f64(&self) -> Result<Fixed<'_, f64>, TypeError> {
        self.fixed_slice(FixedType::F64, "F64")
    }
    pub fn f64_mut(&mut self) -> Result<FixedMut<'_, f64>, TypeError> {
        self.fixed_slice_mut(FixedType::F64, "F64")
    }
    pub fn datetime(&self) -> Result<Fixed<'_, i64>, TypeError> {
        self.fixed_slice(FixedType::DateTime, "DateTime")
    }
    pub fn datetime_mut(&mut self) -> Result<FixedMut<'_, i64>, TypeError> {
        self.fixed_slice_mut(FixedType::DateTime, "DateTime")
    }
    pub fn duration(&self) -> Result<Fixed<'_, i64>, TypeError> {
        self.fixed_slice(FixedType::Duration, "Duration")
    }
    pub fn duration_mut(&mut self) -> Result<FixedMut<'_, i64>, TypeError> {
        self.fixed_slice_mut(FixedType::Duration, "Duration")
    }

    pub fn bool(&self) -> Result<Bits<'_>, TypeError> {
        match &self.storage {
            Storage::Bits { values, validity } => Ok(Bits {
                values: &values.as_slice::<u64>()[..bits::words_for(self.len)],
                validity,
            }),
            _ => Err(self.wrong("Bool")),
        }
    }

    pub fn bool_mut(&mut self) -> Result<BitsMut<'_>, TypeError> {
        let words = bits::words_for(self.len);
        let found = self.data_type();
        match &mut self.storage {
            Storage::Bits { values, validity } => Ok(BitsMut {
                values: &mut values.as_mut_slice::<u64>()[..words],
                validity,
            }),
            _ => Err(TypeError {
                expected: "Bool",
                found,
            }),
        }
    }

    /// A `Str` or `Bytes` column's rows. A variant column is refused: its bytes are no text.
    pub fn var(&self) -> Result<VarLen<'_>, TypeError> {
        match &self.storage {
            Storage::VarLen { var_type, .. } if *var_type != VarType::Variant => self.varlen(),
            _ => Err(self.wrong("Str or Bytes")),
        }
    }

    /// A `Str` column's rows, as text.
    pub(crate) fn str(&self) -> Result<StrRows<'_>, TypeError> {
        match &self.storage {
            Storage::VarLen {
                var_type: VarType::Str, ..
            } => self.varlen().map(|rows| StrRows {
                validity: rows.validity,
                rows,
            }),
            _ => Err(self.wrong("Str")),
        }
    }

    /// A variant column's rows, each one encoded value (`core::variant`).
    pub fn variant(&self) -> Result<VariantRows<'_>, TypeError> {
        match &self.storage {
            Storage::VarLen {
                var_type: VarType::Variant,
                ..
            } => self.varlen().map(|rows| VariantRows {
                validity: rows.validity,
                rows,
            }),
            _ => Err(self.wrong("Variant")),
        }
    }

    /// Adds the bytes each row holds to its entry of `sizes`, one per row: a variable-length value's bytes, a
    /// constant's value, an array's items, an object's fields and unclaimed fields, and eight for any other value.
    pub(crate) fn add_row_sizes(&self, sizes: &mut [u32]) {
        fn spans(offsets: &Buffer, len: usize) -> std::slice::Windows<'_, u32> {
            offsets.as_slice::<u32>()[..len + 1].windows(2)
        }
        match &self.storage {
            Storage::VarLen { offsets, .. } => {
                for (size, span) in sizes.iter_mut().zip(spans(offsets, self.len)) {
                    *size = size.saturating_add(span[1] - span[0]);
                }
            }
            Storage::List { offsets, child, .. } => {
                let mut items = vec![0; child.len()];
                child.add_row_sizes(&mut items);
                for (size, span) in sizes.iter_mut().zip(spans(offsets, self.len)) {
                    let held = &items[span[0] as usize..span[1] as usize];
                    *size = held.iter().fold(*size, |s, &i| s.saturating_add(i));
                }
            }
            Storage::Struct(fields, unclaimed) => {
                for column in fields.iter().map(|(_, c)| c).chain(unclaimed.as_deref()) {
                    column.add_row_sizes(sizes);
                }
            }
            // A constant counts as its value in each row, since gathering it with other columns' rows copies the value
            // into each.
            Storage::Constant(value) => {
                let held = u32::try_from(scalar_bytes(value).map_or(8, <[u8]>::len)).unwrap_or(u32::MAX);
                sizes.iter_mut().for_each(|size| *size = size.saturating_add(held));
            }
            Storage::Empty(_) | Storage::Fixed { .. } | Storage::Bits { .. } => {
                sizes.iter_mut().for_each(|size| *size = size.saturating_add(8));
            }
        }
    }

    /// The rows of any variable-length column, to copy into a builder (`StrBuilder::push_row`).
    pub(crate) fn sealed_rows(&self) -> Result<SealedRows<'_>, TypeError> {
        match &self.storage {
            Storage::VarLen { var_type, .. } => self.varlen().map(|rows| SealedRows {
                var_type: *var_type,
                rows,
            }),
            _ => Err(self.wrong("Str, Bytes or Variant")),
        }
    }

    /// The rows of any variable-length column, whatever its bytes mean. For code that moves rows and reads none.
    pub(crate) fn varlen(&self) -> Result<VarLen<'_>, TypeError> {
        match &self.storage {
            Storage::VarLen {
                offsets,
                data,
                validity,
                ascii,
                ..
            } => {
                let o = &offsets.as_slice::<u32>()[..self.len + 1];
                Ok(VarLen {
                    offsets: o,
                    data: &data.as_slice::<u8>()[..o[self.len] as usize],
                    validity,
                    ascii: *ascii,
                })
            }
            _ => Err(self.wrong("a variable-length column")),
        }
    }

    pub fn list(&self) -> Result<List<'_>, TypeError> {
        match &self.storage {
            Storage::List {
                offsets,
                child,
                validity,
            } => Ok(List {
                offsets: &offsets.as_slice::<u32>()[..self.len + 1],
                child,
                validity,
            }),
            _ => Err(self.wrong("Array")),
        }
    }

    pub fn field(&self, name: &str) -> Option<&Column> {
        self.fields()?.iter().find(|(n, _)| n == name).map(|(_, c)| c)
    }

    /// An object's fields, each with its column. `None` for any other column.
    pub(crate) fn fields(&self) -> Option<&[(String, Column)]> {
        match &self.storage {
            Storage::Struct(fields, _) => Some(fields),
            _ => None,
        }
    }

    /// An open object's unclaimed fields: the keys it does not name, a variant object per row, unbound where no row has
    /// any. `None` for a closed object, and for any other column.
    pub(crate) fn unclaimed_fields(&self) -> Option<&Column> {
        match &self.storage {
            Storage::Struct(_, unclaimed_fields) => unclaimed_fields.as_deref(),
            _ => None,
        }
    }

    /// Build a struct column from its field columns and its unclaimed fields, each `len` rows.
    pub(crate) fn struct_with_unclaimed_fields(
        fields: Vec<(String, Column)>,
        unclaimed_fields: Option<Column>,
        len: usize,
    ) -> Column {
        Column {
            len,
            storage: Storage::Struct(fields, unclaimed_fields.map(Box::new)),
        }
    }

    // -- reclaim -------------------------------------------------------------

    /// Return every buffer to the pool.
    pub fn reclaim(mut self, pool: &mut BufferPool) {
        self.reclaim_in_place(pool);
    }

    /// Drops one reference to a column that slots may share. The last drop gives its buffers back.
    pub(crate) fn release(shared: Arc<Column>, pool: &mut BufferPool) {
        if let Some(col) = Arc::into_inner(shared) {
            col.reclaim(pool);
        }
    }

    /// The column itself where nothing else refers to it, else a copy.
    pub(crate) fn owned(shared: Arc<Column>, pool: &mut BufferPool) -> Column {
        Arc::try_unwrap(shared).unwrap_or_else(|shared| {
            let copy = shared.deep_copy(pool);
            Column::release(shared, pool);
            copy
        })
    }

    /// Give buffers back and leave `Empty` of the same type. Idempotent.
    fn reclaim_in_place(&mut self, pool: &mut BufferPool) {
        let ty = self.data_type();
        // `mem::replace`, because a field cannot be moved out of a `Drop` type.
        let old = std::mem::replace(&mut self.storage, Storage::Empty(ty));
        match old {
            Storage::Empty(_) => {}
            Storage::Constant(_) => {}
            Storage::Fixed { buffer, validity, .. } => {
                pool.give(buffer);
                validity.reclaim(pool);
            }
            Storage::Bits { values, validity } => {
                pool.give(values);
                validity.reclaim(pool);
            }
            Storage::VarLen {
                offsets,
                data,
                validity,
                ..
            } => {
                pool.give(offsets);
                pool.give(data);
                validity.reclaim(pool);
            }
            Storage::List {
                offsets,
                child,
                validity,
            } => {
                pool.give(offsets);
                (*child).reclaim(pool);
                validity.reclaim(pool);
            }
            Storage::Struct(fields, unclaimed_fields) => {
                for (_, c) in fields {
                    c.reclaim(pool);
                }
                if let Some(unclaimed_fields) = unclaimed_fields {
                    unclaimed_fields.reclaim(pool);
                }
            }
        }
    }
}

/// A `Column` dropped with buffers has leaked them past the pool. Debug-only; in release the buffers are freed
/// normally.
impl Drop for Column {
    fn drop(&mut self) {
        // While unwinding, a second panic here would abort and destroy the first panic's message.
        if std::thread::panicking() {
            return;
        }
        debug_assert!(
            matches!(self.storage, Storage::Empty(_)),
            "Column dropped without reclaim() — its buffers leaked past the pool"
        );
    }
}

impl Column {
    /// Deep copy into pool-backed buffers: an owned column where the caller only has a borrow.
    pub(crate) fn deep_copy(&self, pool: &mut BufferPool) -> Column {
        match &self.storage {
            Storage::Empty(t) => Column::empty(t.clone(), self.len),
            Storage::Constant(value) => Column::constant(value.clone(), self.len),
            Storage::Fixed {
                fixed_type,
                buffer,
                validity,
            } => {
                let mut b = pool.take(self.len * fixed_type.size_of());
                b.as_mut_slice::<u8>()[..self.len * 8].copy_from_slice(&buffer.as_slice::<u8>()[..self.len * 8]);
                Column {
                    len: self.len,
                    storage: Storage::Fixed {
                        fixed_type: *fixed_type,
                        buffer: b,
                        validity: validity.deep_copy(pool),
                    },
                }
            }
            Storage::Bits { values, validity } => {
                let words = bits::words_for(self.len);
                let mut b = pool.take(bits::bytes_for(self.len));
                b.as_mut_slice::<u64>()[..words].copy_from_slice(&values.as_slice::<u64>()[..words]);
                Column {
                    len: self.len,
                    storage: Storage::Bits {
                        values: b,
                        validity: validity.deep_copy(pool),
                    },
                }
            }
            Storage::VarLen {
                var_type,
                offsets,
                data,
                validity,
                ascii,
            } => {
                let o = &offsets.as_slice::<u32>()[..self.len + 1];
                let nbytes = o[self.len] as usize;
                let mut no = pool.take((self.len + 1) * 4);
                no.as_mut_slice::<u32>()[..self.len + 1].copy_from_slice(o);
                let mut nd = pool.take(nbytes);
                if nbytes > 0 {
                    nd.as_mut_slice::<u8>()[..nbytes].copy_from_slice(&data.as_slice::<u8>()[..nbytes]);
                }
                Column {
                    len: self.len,
                    storage: Storage::VarLen {
                        var_type: *var_type,
                        offsets: no,
                        data: nd,
                        validity: validity.deep_copy(pool),
                        ascii: *ascii,
                    },
                }
            }
            Storage::List {
                offsets,
                child,
                validity,
            } => {
                let o = &offsets.as_slice::<u32>()[..self.len + 1];
                let mut no = pool.take((self.len + 1) * 4);
                no.as_mut_slice::<u32>()[..self.len + 1].copy_from_slice(o);
                Column {
                    len: self.len,
                    storage: Storage::List {
                        offsets: no,
                        child: Box::new(child.deep_copy(pool)),
                        validity: validity.deep_copy(pool),
                    },
                }
            }
            Storage::Struct(fields, unclaimed_fields) => Column {
                len: self.len,
                storage: Storage::Struct(
                    fields.iter().map(|(n, c)| (n.clone(), c.deep_copy(pool))).collect(),
                    unclaimed_fields.as_ref().map(|u| Box::new(u.deep_copy(pool))),
                ),
            },
        }
    }

    /// What its buffers' allocations hold, which is what a memory account is charged for it. A constant holds its one
    /// value.
    pub(crate) fn charged(&self) -> usize {
        match &self.storage {
            Storage::Empty(_) => 0,
            Storage::Constant(value) => std::mem::size_of::<Scalar>() + scalar_bytes(value).map_or(0, <[u8]>::len),
            Storage::Fixed { buffer, validity, .. } => buffer.charged() + validity.charged(),
            Storage::Bits { values, validity } => values.charged() + validity.charged(),
            Storage::VarLen {
                offsets,
                data,
                validity,
                ..
            } => offsets.charged() + data.charged() + validity.charged(),
            Storage::List {
                offsets,
                child,
                validity,
            } => offsets.charged() + child.charged() + validity.charged(),
            Storage::Struct(fields, unclaimed) => {
                let fields = fields
                    .iter()
                    .map(|(name, c)| name.capacity() + c.charged())
                    .sum::<usize>();
                fields + unclaimed.as_deref().map_or(0, Column::charged)
            }
        }
    }

    /// Row `row` of an integer or time column, or `None` when it is null or the column holds neither.
    pub(crate) fn int_at(&self, row: usize) -> Option<i64> {
        match &self.storage {
            Storage::Constant(Scalar::I64(n) | Scalar::DateTime(n)) => Some(*n),
            Storage::Fixed {
                fixed_type: FixedType::I64 | FixedType::DateTime,
                buffer,
                validity,
            } if validity.is_valid(row) => Some(buffer.as_slice::<i64>()[row]),
            _ => None,
        }
    }

    /// Row `row` of a variable-length column, or `None` when it is null or the column holds no such values.
    pub(crate) fn bytes_at(&self, row: usize) -> Option<&[u8]> {
        match &self.storage {
            Storage::Constant(value) => scalar_bytes(value),
            _ if !self.is_valid(row) => None,
            _ => self.varlen().ok().map(|v| v.get(row)),
        }
    }

    /// Row selection: a new column of `indices.len()` rows, row `i` copied from row `indices[i]`. Every index must be
    /// in bounds. The building block of `Batch::gather`, and handles every storage variant.
    pub(crate) fn gather(&self, pool: &mut BufferPool, indices: &[u32]) -> Column {
        let n = indices.len();
        match &self.storage {
            Storage::Empty(t) => Column::empty(t.clone(), n),
            Storage::Constant(value) => Column::constant(value.clone(), n),

            Storage::Fixed {
                fixed_type,
                buffer,
                validity,
            } => {
                // Every `FixedType` is 8 bytes; a `u64` view copies the bit pattern regardless of which one this is.
                let src = &buffer.as_slice::<u64>()[..self.len];
                let mut buf = pool.take(n * 8);
                let mut new_validity = Validity::alloc(pool, n);
                {
                    let dst = &mut buf.as_mut_slice::<u64>()[..n];
                    for (i, &r) in indices.iter().enumerate() {
                        let r = r as usize;
                        dst[i] = src[r];
                        if !validity.is_valid(r) {
                            new_validity.set_valid(i, false);
                        }
                    }
                }
                new_validity.recount();
                Column {
                    len: n,
                    storage: Storage::Fixed {
                        fixed_type: *fixed_type,
                        buffer: buf,
                        validity: new_validity,
                    },
                }
            }

            Storage::Bits { values, validity } => {
                let src = &values.as_slice::<u64>()[..bits::words_for(self.len)];
                let mut buf = pool.take(bits::bytes_for(n));
                let mut new_validity = Validity::alloc(pool, n);
                {
                    let dst = &mut buf.as_mut_slice::<u64>()[..bits::words_for(n)];
                    bits::mask_tail(dst, n);
                    for (i, &r) in indices.iter().enumerate() {
                        let r = r as usize;
                        bits::set_row(dst, i, bits::get_row(src, r));
                        if !validity.is_valid(r) {
                            new_validity.set_valid(i, false);
                        }
                    }
                }
                new_validity.recount();
                Column {
                    len: n,
                    storage: Storage::Bits {
                        values: buf,
                        validity: new_validity,
                    },
                }
            }

            Storage::VarLen { var_type, .. } => {
                let v = self.sealed_rows().expect("VarLen storage matched sealed_rows()");
                let total: usize = indices.iter().map(|&r| v.rows.row_len(r as usize)).sum();
                let mut b = StrBuilder::new(pool, *var_type, n);
                b.reserve(pool, total);
                for &r in indices {
                    let r = r as usize;
                    if v.rows.validity.is_valid(r) {
                        b.push_row(&v, r);
                    } else {
                        b.push_null();
                    }
                }
                b.finish()
            }

            Storage::List { .. } => {
                let l = self.list().expect("List storage matched list()");
                let mut child_indices = Vec::new();
                let mut new_offsets = Vec::with_capacity(n + 1);
                new_offsets.push(0u32);
                let mut running = 0u32;
                let mut new_validity = Validity::alloc(pool, n);
                for (i, &r) in indices.iter().enumerate() {
                    let r = r as usize;
                    if !l.validity.is_valid(r) {
                        new_validity.set_valid(i, false);
                    }
                    let (s, e) = (l.offsets[r], l.offsets[r + 1]);
                    child_indices.extend(s..e);
                    running += e - s;
                    new_offsets.push(running);
                }
                new_validity.recount();
                // The selected rows' element spans, concatenated, are a row-selection out of `child`.
                let new_child = l.child.gather(pool, &child_indices);
                let mut offsets_buf = pool.take((n + 1) * 4);
                offsets_buf.as_mut_slice::<u32>()[..n + 1].copy_from_slice(&new_offsets);
                Column::list_from_parts(offsets_buf, new_child, new_validity, n)
            }

            Storage::Struct(fields, unclaimed_fields) => Column::struct_with_unclaimed_fields(
                fields
                    .iter()
                    .map(|(name, c)| (name.clone(), c.gather(pool, indices)))
                    .collect(),
                unclaimed_fields.as_ref().map(|u| u.gather(pool, indices)),
                n,
            ),
        }
    }
}
