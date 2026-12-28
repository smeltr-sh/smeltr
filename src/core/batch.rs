//! A batch: the slot arena for one homogeneous run of rows.
//!
//! `SlotId` is a column index fixed by the compiler before any data arrives. Every column in a batch has exactly `rows`
//! rows; a cardinality change produces a new batch through `gather`.

use std::sync::Arc;

use super::id::{SlotId, Slots};
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType};

/// The prefix every plan's layout begins with, so `gather` and `Leave` need no special case for it: one column, the
/// pipeline's mask. The record follows it -- whatever fields the source declares (`plan::fields::SourceMeta`) -- and
/// the source's `__source` fields follow the record.
///
/// No name in a pipeline reaches the prefix: the runtime alone writes it. A record's fields are a pipeline's to drop
/// or replace.
pub const SLOT_LIVE: SlotId = SlotId::new(0); // Bool — row liveness, written by routing (`topology::route_masks`) and by `Drop`
pub(crate) const PREFIX_SLOTS: usize = 1;

/// A byte source's record is one field, `_raw`, so it takes the first slot after the prefix.
///
/// `_raw` is `Str`, not `Bytes`: each record is decoded before routing, from the encoding its source declares
/// (`format::encoding`), so everything downstream reads valid UTF-8 without revalidating or repairing.
pub const SLOT_RAW: SlotId = SlotId::new(1); // Str  — the unparsed message, decoded
pub const RAW_SLOTS: usize = PREFIX_SLOTS + 1;

/// The prefix every plan's slot layout must begin with.
pub(crate) fn prefix_layout() -> Vec<DataType> {
    vec![DataType::Bool]
}

/// The prefix and a byte source's record: what every layout of a byte source begins with.
pub fn raw_layout() -> Vec<DataType> {
    vec![DataType::Bool, DataType::Str]
}

pub struct Batch {
    /// Fixed length = plan.slot_count. Unbound slots hold `Empty`, not `None`. Slots with the same values may share one
    /// column (`share`).
    slots: Slots<Arc<Column>>,
    rows: usize,
    partition: i32,

    /// Debug-only: which slots have been written. Reading an unwritten slot is a compiler bug (it resolved a read to a
    /// slot no instruction writes), and the design says assert, not fall back.
    #[cfg(debug_assertions)]
    bound: Slots<bool>,
}

impl Batch {
    /// Every slot starts `Empty`: zero buffers, `rows` rows.
    pub fn new(layout: &[DataType], rows: usize, partition: i32) -> Batch {
        debug_assert!(layout.len() >= PREFIX_SLOTS, "layout must begin with the prefix");
        // A loop makes a batch on every trip, so the unbound slots of one type share one column.
        let mut unbound: Vec<(&DataType, Arc<Column>)> = Vec::new();
        let mut empty = |ty| {
            let at = unbound.iter().position(|(held, _)| *held == ty).unwrap_or_else(|| {
                unbound.push((ty, Column::empty(ty.clone(), rows).into()));
                unbound.len() - 1
            });
            unbound[at].1.clone()
        };
        Batch {
            slots: layout.iter().map(&mut empty).collect(),
            rows,
            partition,
            #[cfg(debug_assertions)]
            bound: layout.iter().map(|_| false).collect(),
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn partition(&self) -> i32 {
        self.partition
    }

    #[cfg(test)]
    pub(crate) fn slot_count(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub fn get(&self, slot: SlotId) -> &Column {
        #[cfg(debug_assertions)]
        debug_assert!(
            self.bound[slot],
            "slot {slot} read before it was ever written — the compiler resolved a \
             read to a slot nothing produces"
        );
        &self.slots[slot]
    }

    /// Read without the bound check, for the serializer and for kernels that tolerate an unbound slot as null.
    #[inline]
    pub fn peek(&self, slot: SlotId) -> &Column {
        &self.slots[slot]
    }

    /// `slot`'s column, for another slot to share.
    #[inline]
    pub(crate) fn share(&self, slot: SlotId) -> &Arc<Column> {
        &self.slots[slot]
    }

    /// Write a bound column in place: a region's mask, whose bits clear as rows leave it. A slot that shares its column
    /// takes a copy first, so no other slot sees the write.
    pub(crate) fn get_mut<'b>(&'b mut self, slot: SlotId, pool: &mut BufferPool) -> &'b mut Column {
        if Arc::get_mut(&mut self.slots[slot]).is_none() {
            let copy = self.slots[slot].deep_copy(pool);
            self.put(slot, copy, pool);
        }
        Arc::get_mut(&mut self.slots[slot]).expect("the slot alone holds it")
    }

    /// Turn a constant in `slot` into its rows, for a reader that takes only rows.
    pub(crate) fn expand(&mut self, slot: SlotId, pool: &mut BufferPool) {
        if self.slots[slot].constant_value().is_some() {
            self.get_mut(slot, pool).expand(pool);
        }
    }

    /// Bind `col` to `slot`, reclaiming whatever was there. `col` must have exactly `rows` rows.
    #[inline]
    pub fn put(&mut self, slot: SlotId, col: impl Into<Arc<Column>>, pool: &mut BufferPool) {
        let col = col.into();
        assert_eq!(
            col.len(),
            self.rows,
            "every column in a batch must have exactly `rows` rows"
        );
        let old = std::mem::replace(&mut self.slots[slot], col);
        Column::release(old, pool);
        #[cfg(debug_assertions)]
        {
            self.bound[slot] = true;
        }
    }

    /// Move a column out, leaving `Empty` behind. Only legal once liveness has proven the slot dead.
    #[inline]
    pub(crate) fn take_dead(&mut self, slot: SlotId) -> Arc<Column> {
        let ty = self.slots[slot].data_type();
        #[cfg(debug_assertions)]
        {
            self.bound[slot] = false;
        }
        std::mem::replace(&mut self.slots[slot], Column::empty(ty, self.rows).into())
    }

    // -- cardinality ---------------------------------------------------------

    /// A new batch containing only `indices`: row `i` of the result is row `indices[i]` of `self`, across every slot. Consuming, because `rows` is fixed for a batch's lifetime.
    pub(crate) fn gather(self, pool: &mut BufferPool, indices: &[u32]) -> Batch {
        let new_slots: Slots<Arc<Column>> = self.slots.iter().map(|c| c.gather(pool, indices).into()).collect();
        let partition = self.partition;
        #[cfg(debug_assertions)]
        let bound = self.bound.clone();
        self.reclaim(pool);
        Batch {
            slots: new_slots,
            rows: indices.len(),
            partition,
            #[cfg(debug_assertions)]
            bound,
        }
    }

    /// Return every buffer to the pool.
    pub fn reclaim(self, pool: &mut BufferPool) {
        for col in self.slots {
            Column::release(col, pool);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::column::Column;
    use crate::core::id::Id;

    const EXTRA_I64: SlotId = SlotId::new(2);
    const EXTRA_STR: SlotId = SlotId::new(3);
    const EXTRA_I64_B: SlotId = SlotId::new(4);

    fn layout() -> Vec<DataType> {
        let mut l = raw_layout();
        l.push(DataType::I64); // EXTRA_I64
        l.push(DataType::Str); // EXTRA_STR
        l.push(DataType::I64); // EXTRA_I64_B
        l
    }

    /// `PREFIX_SLOTS` and `prefix_layout()` state the same fact twice, as `RAW_SLOTS` and `raw_layout()` do.
    #[test]
    fn each_layout_is_exactly_its_slot_count_long() {
        assert_eq!(prefix_layout().len(), PREFIX_SLOTS);
        assert_eq!(raw_layout().len(), RAW_SLOTS);
        assert_eq!(raw_layout()[..PREFIX_SLOTS], prefix_layout()[..]);
        assert_eq!(SLOT_RAW.index(), PREFIX_SLOTS);
        assert_eq!(EXTRA_I64.index(), RAW_SLOTS);
    }

    #[test]
    fn each_raw_index_names_its_own_declared_type() {
        let l = raw_layout();
        assert_eq!(l[SLOT_LIVE.index()], DataType::Bool);
        assert_eq!(l[SLOT_RAW.index()], DataType::Str);
    }

    #[test]
    fn new_allocates_no_buffers() {
        let b = Batch::new(&layout(), 100, 0);
        assert_eq!(b.rows(), 100);
        assert_eq!(b.slot_count(), RAW_SLOTS + 3);
        for s in b.slots.ids() {
            assert!(b.peek(s).is_unbound());
            assert_eq!(b.peek(s).len(), 100);
        }
        b.reclaim(&mut BufferPool::new());
    }

    #[test]
    fn empty_slots_keep_their_declared_type() {
        let b = Batch::new(&layout(), 10, 0);
        assert_eq!(b.peek(SLOT_LIVE).data_type(), DataType::Bool);
        assert_eq!(b.peek(SLOT_RAW).data_type(), DataType::Str);
        assert_eq!(b.peek(EXTRA_STR).data_type(), DataType::Str);
        b.reclaim(&mut BufferPool::new());
    }

    #[test]
    fn put_then_get() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 8, 0);
        let col = Column::alloc(&mut p, &DataType::I64, 8);
        b.put(EXTRA_I64, col, &mut p);
        assert!(!b.get(EXTRA_I64).is_unbound());
        assert_eq!(b.get(EXTRA_I64).len(), 8);
        b.reclaim(&mut p);
    }

    #[test]
    fn put_reclaims_the_previous_occupant() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 8, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 8), &mut p);
        let ptr = b.get(EXTRA_I64).i64().unwrap().values.as_ptr();
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 8), &mut p);
        // Taken before the batch is reclaimed, which would give the second column's buffer back on top of it.
        assert_eq!(p.take(64).as_slice::<i64>().as_ptr(), ptr);
        b.reclaim(&mut p);
    }

    #[test]
    fn take_dead_leaves_empty_of_the_same_type() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 8, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 8), &mut p);
        let taken = b.take_dead(EXTRA_I64);
        assert!(!taken.is_unbound());
        assert!(b.peek(EXTRA_I64).is_unbound());
        assert_eq!(b.peek(EXTRA_I64).data_type(), DataType::I64);
        assert_eq!(b.peek(EXTRA_I64).len(), 8);
        Column::release(taken, &mut p);
        b.reclaim(&mut p);
    }

    #[test]
    fn a_write_to_a_shared_column_leaves_the_other_slot_as_it_was() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 2, 0);
        let mut col = Column::alloc(&mut p, &DataType::I64, 2);
        col.i64_mut().unwrap().values.copy_from_slice(&[1, 2]);
        b.put(EXTRA_I64, col, &mut p);
        let shared = b.share(EXTRA_I64).clone();
        b.put(EXTRA_I64_B, shared, &mut p);
        assert!(std::ptr::eq(b.get(EXTRA_I64), b.get(EXTRA_I64_B)));

        b.get_mut(EXTRA_I64_B, &mut p).i64_mut().unwrap().values[0] = 9;
        assert_eq!(b.get(EXTRA_I64).i64().unwrap().values, &[1, 2]);
        assert_eq!(b.get(EXTRA_I64_B).i64().unwrap().values, &[9, 2]);
        b.reclaim(&mut p);
    }

    #[test]
    fn a_shared_column_goes_back_to_the_pool_with_its_last_slot() {
        let budget = crate::core::buffer::MemoryBudget::new(1 << 20);
        let mut p = BufferPool::with_budget(budget.clone());
        let mut b = Batch::new(&layout(), 8, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 8), &mut p);
        let shared = b.share(EXTRA_I64).clone();
        b.put(EXTRA_I64_B, shared, &mut p);
        Column::release(b.take_dead(EXTRA_I64), &mut p);
        assert!(!p.holds_idle(), "the other slot still reads it");
        b.reclaim(&mut p);
        assert!(p.holds_idle());
        drop(p);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    #[should_panic(expected = "read before it was ever written")]
    fn get_on_unbound_slot_panics_in_debug() {
        let b = Batch::new(&layout(), 4, 0);
        let _ = b.get(EXTRA_I64);
    }

    #[test]
    #[should_panic(expected = "exactly `rows` rows")]
    fn put_with_wrong_row_count_panics() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 8, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 7), &mut p);
    }

    #[test]
    fn reclaim_returns_buffers_to_the_pool() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 64, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 64), &mut p);
        let ptr = b.get(EXTRA_I64).i64().unwrap().values.as_ptr();
        b.reclaim(&mut p);
        let reused = p.take(512);
        assert_eq!(reused.as_slice::<i64>().as_ptr(), ptr);
    }

    // --- gather ---------------------------------------------------------

    #[test]
    fn gather_selects_rows_across_every_slot() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 4, 0);
        let mut offset = Column::alloc(&mut p, &DataType::I64, 4);
        offset.i64_mut().unwrap().values.copy_from_slice(&[100, 200, 300, 400]);
        b.put(EXTRA_I64_B, offset, &mut p);
        let mut extra = Column::alloc(&mut p, &DataType::I64, 4);
        extra.i64_mut().unwrap().values.copy_from_slice(&[1, 2, 3, 4]);
        b.put(EXTRA_I64, extra, &mut p);

        let g = b.gather(&mut p, &[2, 0]);
        assert_eq!(g.rows(), 2);
        assert_eq!(g.get(EXTRA_I64_B).i64().unwrap().values, &[300, 100]);
        assert_eq!(g.get(EXTRA_I64).i64().unwrap().values, &[3, 1]);
        g.reclaim(&mut p);
    }

    #[test]
    fn gather_leaves_an_unbound_slot_unbound() {
        let mut p = BufferPool::new();
        let b = Batch::new(&layout(), 4, 0);
        let g = b.gather(&mut p, &[1, 0]);
        assert!(g.peek(EXTRA_I64).is_unbound());
        assert_eq!(g.peek(EXTRA_I64).len(), 2);
        g.reclaim(&mut p);
    }

    #[test]
    #[should_panic(expected = "read before it was ever written")]
    fn gather_does_not_launder_a_never_written_slot_into_a_bound_one() {
        let mut p = BufferPool::new();
        let b = Batch::new(&layout(), 4, 0);
        let g = b.gather(&mut p, &[0, 1]);
        let _ = g.get(EXTRA_I64);
    }

    #[test]
    fn gather_to_zero_rows_is_a_valid_empty_batch() {
        let mut p = BufferPool::new();
        let mut b = Batch::new(&layout(), 3, 0);
        b.put(EXTRA_I64, Column::alloc(&mut p, &DataType::I64, 3), &mut p);
        let g = b.gather(&mut p, &[]);
        assert_eq!(g.rows(), 0);
        g.reclaim(&mut p);
    }
}
