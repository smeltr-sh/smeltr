//! Null tracking: one bit per row.

use crate::core::{
    bits,
    buffer::{Buffer, BufferPool},
};

// ---------------------------------------------------------------------------
// Validity
// ---------------------------------------------------------------------------

/// Null tracking. One bit per row, 1 = present.
///
/// `valid_count` is maintained by `set_valid`. A kernel that writes `bits_mut()` directly must call `recount()` before
/// finishing.
pub struct Validity {
    bitmap: Buffer,
    len: usize,
    valid_count: usize,
}

impl Validity {
    /// The bytes its bitmap's allocation holds.
    pub(crate) fn charged(&self) -> usize {
        self.bitmap.charged()
    }

    pub(crate) fn alloc_null(pool: &mut BufferPool, len: usize) -> Self {
        let mut bitmap = pool.take(bits::bytes_for(len));
        bits::fill_invalid(bitmap.as_mut_slice::<u64>());
        Validity {
            bitmap,
            len,
            valid_count: 0,
        }
    }

    pub fn alloc(pool: &mut BufferPool, len: usize) -> Self {
        let mut bitmap = pool.take(bits::bytes_for(len));
        bits::fill_valid(bitmap.as_mut_slice::<u64>(), len);
        Validity {
            bitmap,
            len,
            valid_count: len,
        }
    }

    pub fn valid_count(&self) -> usize {
        self.valid_count
    }

    /// The fast-path gate: when false, a kernel can skip validity entirely.
    #[inline]
    pub(crate) fn has_nulls(&self) -> bool {
        debug_assert!(self.valid_count <= self.len);
        self.valid_count < self.len
    }

    pub(crate) fn recount(&mut self) -> usize {
        self.valid_count = bits::popcount(self.bits());
        self.valid_count
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        debug_assert!(row < self.len);
        if self.valid_count == self.len {
            return true;
        }
        bits::get_row(self.bits(), row)
    }

    #[inline]
    pub fn set_valid(&mut self, row: usize, valid: bool) {
        debug_assert!(row < self.len);
        let bit = 1u64 << (row % 64);
        let word = &mut self.bitmap.as_mut_slice::<u64>()[row / 64];
        if (*word & bit != 0) != valid {
            *word ^= bit;
            if valid {
                self.valid_count += 1;
            } else {
                self.valid_count -= 1;
            }
        }
    }

    /// Grows to `len` rows: the rows it had are kept, and the rows added are valid.
    pub(crate) fn grow(&mut self, pool: &mut BufferPool, len: usize) {
        debug_assert!(len >= self.len);
        let old = self.len;
        self.bitmap.grow(pool, bits::bytes_for(len));
        let b = &mut self.bitmap.as_mut_slice::<u64>()[..bits::words_for(len)];
        // The bits past the old length in its last word are 0, and the words after that word come from the pool as
        // they were left, so both are set valid here.
        if !old.is_multiple_of(64) {
            b[old / 64] |= !0u64 << (old % 64);
        }
        b[old.div_ceil(64)..].fill(!0u64);
        bits::mask_tail(b, len);
        self.valid_count += len - old;
        self.len = len;
    }

    /// Keeps only the first `len` rows.
    pub(crate) fn truncate(&mut self, len: usize) {
        debug_assert!(len <= self.len);
        self.len = len;
        bits::mask_tail(self.bits_mut(), len);
        self.recount();
    }

    pub(crate) fn set_all_valid(&mut self) {
        let len = self.len;
        let words = bits::words_for(len);
        bits::fill_valid(&mut self.bitmap.as_mut_slice::<u64>()[..words], len);
        self.valid_count = len;
    }

    pub(crate) fn set_all_null(&mut self) {
        let words = bits::words_for(self.len);
        bits::fill_invalid(&mut self.bitmap.as_mut_slice::<u64>()[..words]);
        self.valid_count = 0;
    }

    /// Raw bitmap. Bits past `len` are always 0.
    #[inline]
    pub(crate) fn bits(&self) -> &[u64] {
        &self.bitmap.as_slice::<u64>()[..bits::words_for(self.len)]
    }

    /// Raw mutable bitmap. Writing here bypasses `valid_count`; call `recount()` afterward.
    #[inline]
    pub(crate) fn bits_mut(&mut self) -> &mut [u64] {
        let words = bits::words_for(self.len);
        &mut self.bitmap.as_mut_slice::<u64>()[..words]
    }

    pub(crate) fn reclaim(self, pool: &mut BufferPool) {
        pool.give(self.bitmap);
    }

    pub(crate) fn deep_copy(&self, pool: &mut BufferPool) -> Validity {
        let mut b = pool.take(bits::bytes_for(self.len));
        let words = bits::words_for(self.len);
        b.as_mut_slice::<u64>()[..words].copy_from_slice(self.bits());
        Validity {
            bitmap: b,
            len: self.len,
            valid_count: self.valid_count,
        }
    }
}

impl std::fmt::Debug for Validity {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Validity({}/{} valid)", self.valid_count, self.len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The valid count follows each change of a row, in every word of the bitmap: setting a row to what it already is
    /// changes nothing, and each change moves the count by one.
    #[test]
    fn the_valid_count_follows_each_change_of_a_row() {
        let mut pool = BufferPool::new();
        let mut v = Validity::alloc(&mut pool, 130);
        for row in [0, 63, 64, 129] {
            v.set_valid(row, false);
            v.set_valid(row, false);
            assert!(!v.is_valid(row));
        }
        assert_eq!(v.valid_count(), 126);
        assert_eq!(v.recount(), 126);
        v.set_valid(64, true);
        v.set_valid(64, true);
        assert!(v.is_valid(64));
        assert_eq!(v.valid_count(), 127);
        assert_eq!(v.recount(), 127);
        v.reclaim(&mut pool);
    }
}
