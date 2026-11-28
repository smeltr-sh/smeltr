use crate::core::batch::{Batch, SLOT_LIVE};
use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::{Column, DataType};
use crate::core::error::ExceptionKind;
use crate::core::id::{Id, SlotId};
use crate::io::SourceRecord;
use crate::plan::topology::SourceMeta;

use super::encode::RawText;

/// The columns of a batch's records, built once: routing reads them, then each route's batch takes its own.
pub(crate) struct Seeded {
    /// The prefix column `__live`, primed all-true, a column for each field of the record, and every `__source` field
    /// the source declares.
    pub(crate) batch: Batch,
    /// What `SourceMeta::ingest` noted while building them.
    noted: Vec<(u32, SlotId, ExceptionKind, Option<String>)>,
}

impl Seeded {
    /// Puts the record's fields and each `__source` field `wanted` names into `batch`, a route's. They are copied, or
    /// moved when `last` says no later route reads them. Returns what was noted against the slots it put.
    pub(crate) fn give(
        &mut self,
        batch: &mut Batch,
        meta: &SourceMeta,
        wanted: impl Fn(usize) -> bool,
        last: bool,
        pool: &mut BufferPool,
    ) -> Vec<(u32, SlotId, ExceptionKind, Option<String>)> {
        let record = (0..meta.record_len()).map(|field| SlotId::at(crate::core::batch::PREFIX_SLOTS + field));
        let source = (0..meta.source_fields().len())
            .filter(|field| wanted(*field))
            .map(|field| meta.source_slot(field));
        let slots: Vec<SlotId> = record.chain(source).collect();
        for &slot in &slots {
            let column = if last {
                self.batch.take_dead(slot)
            } else {
                self.batch.peek(slot).deep_copy(pool)
            };
            batch.put(slot, column, pool);
        }
        let put = |note: &&(u32, SlotId, ExceptionKind, Option<String>)| slots.contains(&note.1);
        self.noted.iter().filter(put).cloned().collect()
    }
}

/// `records` as [`Seeded`] columns, for route evaluation.
pub(crate) fn seed_ingest_batch(
    pool: &mut BufferPool,
    records: &[SourceRecord],
    raw: &RawText<'_>,
    meta: &SourceMeta,
    source: Option<&str>,
) -> Seeded {
    let rows = records.len();
    let layout: Vec<DataType> = crate::plan::compile::ingest_fields(meta)
        .into_iter()
        .map(|(_, t)| t)
        .collect();
    let mut batch = Batch::new(&layout, rows, 0);

    let mut live = Column::alloc(pool, &DataType::Bool, rows);
    bits::fill_valid(live.bool_mut().unwrap().values, rows);
    batch.put(SLOT_LIVE, live, pool);

    // Every declared field, not just what one plan reads: a route condition may test any of them before a pipeline is
    // chosen.
    let noted = meta.ingest(&mut batch, records, &raw.text, source, |_| true, pool);

    Seeded { batch, noted }
}
